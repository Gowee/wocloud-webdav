import asyncio
from collections import Counter, OrderedDict, deque
import contextlib
from datetime import datetime, timedelta, timezone
import email.utils
import hashlib
import json
import logging
import mimetypes
import os
import signal
import sys
import tempfile
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Optional

import aiohttp
from aiohttp import web

from wocloud import WoCloudAPIError, WoCloudClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("wocloud-webdav")

DAV_NS = "DAV:"
ET.register_namespace("D", DAV_NS)
ROOT_MTIME_MS = 1700000000000
TEMP_PREFIXES = (".wctmp-", ".wcmv-", ".wcbak-")
MAX_CACHED_DIRS = 2048
MAX_DL_CACHE = 4096
MAX_NAME_LEN = 100
DASHBOARD_HTML_PATH = Path(__file__).with_name("dashboard.html")
DASHBOARD_HTML = DASHBOARD_HTML_PATH.read_text(encoding="utf-8") if DASHBOARD_HTML_PATH.exists() else ""


def is_internal_temp(name: str) -> bool:
    return name.startswith(TEMP_PREFIXES)


def validate_remote_name(name: str) -> None:
    if not name or name in (".", "..") or len(name) > MAX_NAME_LEN:
        raise ValueError(f"Invalid or overlong name (len={len(name)}, max={MAX_NAME_LEN}): {name!r}")


def now_utc8_str() -> str:
    return datetime.now(timezone(timedelta(hours=8))).strftime("%Y%m%d%H%M%S")


def http_date(ts_ms: Any) -> str:
    if isinstance(ts_ms, str) and len(ts_ms) == 14 and ts_ms.isdigit():
        dt = datetime.strptime(ts_ms, "%Y%m%d%H%M%S").replace(tzinfo=timezone(timedelta(hours=8))).astimezone(timezone.utc)
        return email.utils.format_datetime(dt, usegmt=True)
    try:
        sec = float(ts_ms) / 1000.0 if float(ts_ms) > 1e11 else float(ts_ms)
    except Exception:
        sec = ROOT_MTIME_MS / 1000.0
    return email.utils.formatdate(sec, usegmt=True)


def make_etag(item: dict[str, Any], size: Optional[int] = None) -> str:
    sz = size if size is not None else item.get("size", 0)
    mtime = item.get("modifyTime") or item.get("createTime") or ROOT_MTIME_MS
    raw_id = str(item.get("id", "0"))
    if raw_id.startswith("zero:") or not raw_id.isascii() or '"' in raw_id:
        safe_id = "z-" + hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:16]
    else:
        safe_id = raw_id
    fid = str(item.get("fid") or "")
    fid_tag = hashlib.sha256(fid.encode("utf-8")).hexdigest()[:8] if fid else "0"
    return f'"{safe_id}:{sz}:{mtime}:{fid_tag}"'


def split_raw_path(raw_path: str) -> list[str]:
    clean = raw_path.split("?", 1)[0]
    out = []
    for seg in clean.split("/"):
        if not seg:
            continue
        decoded = urllib.parse.unquote(seg)
        if "\x00" in decoded or "/" in decoded or "\\" in decoded or decoded == "..":
            raise ValueError("Invalid path segment")
        if decoded == ".":
            continue
        out.append(decoded)
    return out


def _fsync_dir(dir_path: Path) -> None:
    try:
        dfd = os.open(dir_path, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass


class WoCloudWebDAV:
    def __init__(
        self,
        client: WoCloudClient,
        tmp_dir: Path,
        zero_path: Path,
        root_dir_id: str = "0",
        cache_ttl: float = 60.0,
    ):
        self.client = client
        self.tmp_dir = tmp_dir
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        for stale in self.tmp_dir.glob("put_*"):
            stale.unlink(missing_ok=True)
        self.zero_path = zero_path
        self.root_dir_id = root_dir_id
        self.cache_ttl = cache_ttl
        # dir_id -> (fetched_at, generation, dict[name, item])
        self._dir_cache: OrderedDict[str, tuple[float, int, dict[str, dict[str, Any]]]] = OrderedDict()
        self._dir_gen: dict[str, int] = {}
        # parent_id -> {name: ts_ms}
        self._zero_by_parent: dict[str, dict[str, int]] = {}
        self._dl_cache: OrderedDict[str, tuple[float, str]] = OrderedDict()
        self._dir_locks: dict[str, asyncio.Lock] = {}
        self._dl_locks: dict[str, asyncio.Lock] = {}
        self._active_tmps: set[Path] = set()
        self._storage_cache: Optional[tuple[float, int, int]] = None
        self._blocked_4444: OrderedDict[str, None] = OrderedDict()
        self._cache_epoch: int = 0
        self._started_at: float = time.time()
        self._req_counts: Counter[str] = Counter()
        self._error_counts: Counter[str] = Counter()
        self._cache_hits: int = 0
        self._cache_misses: int = 0
        self._bytes_in: int = 0
        self._bytes_out: int = 0
        self._active_requests: dict[str, dict[str, Any]] = {}
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=60)
        self.purge_trash_on_delete = os.environ.get("WOCLOUD_PURGE_TRASH_ON_DELETE", "").strip().lower() in (
            "1",
            "true",
            "yes",
        )
        self._load_zero_files()

    def _record_event(
        self,
        level: str,
        op: str,
        path: str,
        detail: str = "",
        elapsed_ms: Optional[int] = None,
    ) -> None:
        self._recent_events.append(
            {
                "ts": round(time.time(), 3),
                "level": level,
                "op": op,
                "path": path[:200],
                "detail": detail[:200],
                "elapsed_ms": elapsed_ms,
            }
        )

    def _note_put(self, request: web.Request, total: int, mode: str, t0: float) -> None:
        self._bytes_in += total
        self._record_event(
            "info",
            "PUT",
            request.path,
            f"{mode} {total} B",
            elapsed_ms=int((time.monotonic() - t0) * 1000),
        )

    def clear_caches(self) -> dict[str, int]:
        cleared = {
            "dir_cache_entries": len(self._dir_cache),
            "dl_cache_entries": len(self._dl_cache),
            "blocked_4444": len(self._blocked_4444),
            "storage_cache": 1 if self._storage_cache is not None else 0,
        }
        self._cache_epoch += 1
        self._dir_cache.clear()
        for k in list(self._dir_gen):
            lock = self._dir_locks.get(k)
            if lock is not None and lock.locked():
                self._dir_gen[k] += 1
            else:
                self._dir_gen.pop(k, None)
        self._dl_cache.clear()
        self._blocked_4444.clear()
        self._storage_cache = None
        self._record_event("info", "cache_clear", "/_wocloud/cache/clear", json.dumps(cleared))
        return cleared

    async def status_payload(self) -> dict[str, Any]:
        quota = await self._get_quota_bytes()
        snap_fn = getattr(self.client, "metrics_snapshot", None)
        client_snap = snap_fn() if callable(snap_fn) else {
            "has_access_token": bool(getattr(self.client, "access_token", "")),
            "has_refresh_token": bool(getattr(self.client, "refresh_token", "")),
            "session_updated_at": getattr(self.client, "session_updated_at", None),
            "stats": {},
            "active_uploads": [],
        }
        now = time.time()
        active_reqs = [
            {
                "method": r["method"],
                "path": r["path"],
                "elapsed_s": round(max(now - r["started_at"], 0.0), 1),
            }
            for r in self._active_requests.values()
        ]
        return {
            "service": {
                "now": round(now, 3),
                "uptime_s": round(max(now - self._started_at, 0.0), 1),
            },
            "quota": (
                {"used_bytes": quota[0], "avail_bytes": quota[1]}
                if quota is not None
                else None
            ),
            "client": client_snap,
            "webdav": {
                "requests": dict(self._req_counts),
                "errors": dict(self._error_counts),
                "bytes_in": self._bytes_in,
                "bytes_out": self._bytes_out,
                "cache_hits": self._cache_hits,
                "cache_misses": self._cache_misses,
                "dir_cache_entries": len(self._dir_cache),
                "dl_cache_entries": len(self._dl_cache),
                "zero_files": sum(len(v) for v in self._zero_by_parent.values()),
                "blocked_4444": len(self._blocked_4444),
                "active_tmps": len(self._active_tmps),
            },
            "active_requests": active_reqs,
            "recent_events": list(self._recent_events),
        }

    async def handle_dashboard(self, request: web.Request, path: str) -> web.Response:
        m = request.method.upper()
        no_store = {"Cache-Control": "no-store"}
        if path == "/_wocloud" and m in ("GET", "HEAD"):
            if not DASHBOARD_HTML:
                return web.Response(status=404, text="dashboard.html missing", headers=no_store)
            return web.Response(
                status=200,
                text="" if m == "HEAD" else DASHBOARD_HTML,
                content_type="text/html",
                charset="utf-8",
                headers=no_store,
            )
        if path == "/_wocloud/status.json" and m in ("GET", "HEAD"):
            if m == "HEAD":
                return web.Response(status=200, content_type="application/json", charset="utf-8", headers=no_store)
            return web.json_response(await self.status_payload(), headers=no_store)
        if path == "/_wocloud/healthz" and m in ("GET", "HEAD"):
            has_access = len(getattr(self.client, "access_token", "")) >= 16
            has_refresh = bool(getattr(self.client, "refresh_token", ""))
            ok = has_access or has_refresh
            status = 200 if ok else 503
            if m == "HEAD":
                return web.Response(status=status, content_type="application/json", charset="utf-8", headers=no_store)
            return web.json_response({"ok": ok, "has_refresh_token": has_refresh}, status=status, headers=no_store)
        if path == "/_wocloud/cache/clear" and m == "POST":
            if request.headers.get("X-Wocloud-Ops") != "1":
                return web.Response(status=403, text="Missing X-Wocloud-Ops header")
            origin = request.headers.get("Origin") or request.headers.get("Referer")
            if origin and request.host:
                if urllib.parse.urlsplit(origin).netloc.lower() != request.host.lower():
                    return web.Response(status=403, text="Cross-origin request rejected")
            cleared = self.clear_caches()
            return web.json_response({"ok": True, "cleared": cleared}, headers=no_store)
        return web.Response(status=404, headers=no_store)

    def _remember_4444(self, name: str) -> None:
        key = name.casefold()
        self._blocked_4444[key] = None
        self._blocked_4444.move_to_end(key)
        while len(self._blocked_4444) > 1024:
            self._blocked_4444.popitem(last=False)

    async def _purge_recycle_best_effort(self, item_ids: set[str]) -> None:
        if not item_ids:
            return
        purge_fn = getattr(self.client, "purge_recycle_items", None)
        if purge_fn is None:
            return
        try:
            await purge_fn(item_ids)
        except Exception as e:
            log.debug("Best-effort recycle purge skipped for %s: %s", item_ids, e)

    async def _get_quota_bytes(self) -> Optional[tuple[int, int]]:
        now = time.monotonic()
        if self._storage_cache and (now - self._storage_cache[0]) < 120.0:
            return self._storage_cache[1], self._storage_cache[2]
        get_info = getattr(self.client, "get_storage_info", None)
        if get_info is None:
            return None
        epoch_before = self._cache_epoch
        try:
            info = await get_info()
            used = int(info.get("usedSpace") or 0)
            total = int(info.get("allSpace") or 0)
            if total > 0:
                avail = max(0, total - used)
                if self._cache_epoch == epoch_before:
                    self._storage_cache = (now, used, avail)
                return used, avail
        except Exception as e:
            log.debug("Failed to query WoCloud storage quota: %s", e)
        return None

    def _load_zero_files(self) -> None:
        if not self.zero_path.exists():
            return
        try:
            raw = json.loads(self.zero_path.read_text(encoding="utf-8"))
            for item in raw:
                pid = str(item["pid"])
                name = str(item["name"])
                self._zero_by_parent.setdefault(pid, {})[name] = int(item["ts"])
        except Exception as e:
            log.warning("Failed to load zero_files: %s", e)

    def _save_zero_files(self) -> None:
        self.zero_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        records = [
            {"pid": pid, "name": name, "ts": ts}
            for pid, names in self._zero_by_parent.items()
            for name, ts in names.items()
        ]
        payload = json.dumps(records, ensure_ascii=False)
        fd, tmp_name = tempfile.mkstemp(dir=self.zero_path.parent, prefix=".zero.")
        tmp_p = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            os.chmod(tmp_p, 0o600)
            tmp_p.replace(self.zero_path)
            _fsync_dir(self.zero_path.parent)
        except Exception:
            tmp_p.unlink(missing_ok=True)
            raise

    def _has_zero(self, parent_id: str, name: str) -> bool:
        return name in self._zero_by_parent.get(str(parent_id), {})

    def _set_zero(self, parent_id: str, name: str, ts_ms: int) -> None:
        pid = str(parent_id)
        prev = self._zero_by_parent.get(pid, {}).get(name)
        self._zero_by_parent.setdefault(pid, {})[name] = ts_ms
        try:
            self._save_zero_files()
        except Exception:
            if prev is None:
                bucket = self._zero_by_parent.get(pid)
                if bucket:
                    bucket.pop(name, None)
                    if not bucket:
                        self._zero_by_parent.pop(pid, None)
            else:
                self._zero_by_parent[pid][name] = prev
            raise

    def _pop_zero(self, parent_id: str, name: str) -> Optional[int]:
        pid = str(parent_id)
        bucket = self._zero_by_parent.get(pid)
        if not bucket or name not in bucket:
            return None
        ts_ms = bucket.pop(name)
        if not bucket:
            self._zero_by_parent.pop(pid, None)
        try:
            self._save_zero_files()
        except Exception:
            self._zero_by_parent.setdefault(pid, {})[name] = ts_ms
            raise
        return ts_ms

    def _replace_zero(self, parent_id: str, old_name: str, new_name: str, ts_ms: int) -> None:
        pid = str(parent_id)
        bucket = self._zero_by_parent.setdefault(pid, {})
        prev_old = bucket.get(old_name)
        prev_new = bucket.get(new_name)
        if old_name != new_name:
            bucket.pop(old_name, None)
        bucket[new_name] = ts_ms
        try:
            self._save_zero_files()
        except Exception:
            if prev_new is None:
                bucket.pop(new_name, None)
            else:
                bucket[new_name] = prev_new
            if prev_old is not None and old_name != new_name:
                bucket[old_name] = prev_old
            if not bucket:
                self._zero_by_parent.pop(pid, None)
            raise

    def _move_zero(
        self,
        src_parent_id: str,
        src_name: str,
        dst_parent_id: str,
        dst_name: str,
        overwrite_name: Optional[str] = None,
    ) -> int:
        spid = str(src_parent_id)
        dpid = str(dst_parent_id)
        src_bucket = self._zero_by_parent.get(spid, {})
        prev_src = src_bucket.get(src_name)
        ts_ms = prev_src if prev_src is not None else int(time.time() * 1000)
        dst_bucket = self._zero_by_parent.get(dpid, {})
        prev_overwrite = dst_bucket.get(overwrite_name) if overwrite_name else None
        prev_dst = dst_bucket.get(dst_name)

        if src_name in src_bucket:
            src_bucket.pop(src_name, None)
            if not src_bucket and spid != dpid:
                self._zero_by_parent.pop(spid, None)
        if overwrite_name and overwrite_name in dst_bucket:
            dst_bucket.pop(overwrite_name, None)
        self._zero_by_parent.setdefault(dpid, {})[dst_name] = ts_ms
        try:
            self._save_zero_files()
        except Exception:
            if prev_dst is None:
                db = self._zero_by_parent.get(dpid)
                if db is not None:
                    db.pop(dst_name, None)
            else:
                self._zero_by_parent.setdefault(dpid, {})[dst_name] = prev_dst
            if overwrite_name and prev_overwrite is not None:
                self._zero_by_parent.setdefault(dpid, {})[overwrite_name] = prev_overwrite
            db = self._zero_by_parent.get(dpid)
            if db is not None and not db:
                self._zero_by_parent.pop(dpid, None)
            if prev_src is not None:
                self._zero_by_parent.setdefault(spid, {})[src_name] = prev_src
            raise
        return ts_ms

    def cleanup_tmps(self) -> None:
        for p in list(self._active_tmps):
            try:
                p.unlink(missing_ok=True)
            except Exception:
                pass
        self._active_tmps.clear()

    def _get_dir_lock(self, dir_id: str) -> asyncio.Lock:
        dir_id = str(dir_id)
        lock = self._dir_locks.get(dir_id)
        if lock is None:
            if len(self._dir_locks) >= MAX_CACHED_DIRS:
                for k in list(self._dir_locks):
                    if k not in self._dir_cache and not self._dir_locks[k].locked():
                        self._dir_locks.pop(k, None)
            lock = asyncio.Lock()
            self._dir_locks[dir_id] = lock
        return lock

    def _get_dl_lock(self, fid: str) -> asyncio.Lock:
        lock = self._dl_locks.get(fid)
        if lock is None:
            if len(self._dl_locks) >= MAX_DL_CACHE:
                for k in list(self._dl_locks):
                    if k not in self._dl_cache and not self._dl_locks[k].locked():
                        self._dl_locks.pop(k, None)
            lock = asyncio.Lock()
            self._dl_locks[fid] = lock
        return lock

    def invalidate_dir(self, dir_id: str) -> None:
        dir_id = str(dir_id)
        self._dir_gen[dir_id] = self._dir_gen.get(dir_id, 0) + 1
        self._dir_cache.pop(dir_id, None)

    def _store_dir_cache(
        self,
        dir_id: str,
        gen: int,
        mapping: dict[str, dict[str, Any]],
        fetched_at: Optional[float] = None,
    ) -> None:
        dir_id = str(dir_id)
        ts = time.monotonic() if fetched_at is None else fetched_at
        self._dir_cache[dir_id] = (ts, gen, mapping)
        self._dir_cache.move_to_end(dir_id)
        while len(self._dir_cache) > MAX_CACHED_DIRS:
            oldest_key, _ = self._dir_cache.popitem(last=False)
            lock = self._dir_locks.get(oldest_key)
            if lock is None or not lock.locked():
                self._dir_gen.pop(oldest_key, None)

    def _cache_upsert_locked(self, dir_id: str, name: str, item: dict[str, Any]) -> None:
        dir_id = str(dir_id)
        new_gen = self._dir_gen.get(dir_id, 0) + 1
        self._dir_gen[dir_id] = new_gen
        cached = self._dir_cache.get(dir_id)
        if cached is not None:
            new_map = dict(cached[2])
            new_map[name] = item
            self._store_dir_cache(dir_id, new_gen, new_map, fetched_at=cached[0])

    def _cache_remove_locked(self, dir_id: str, name: str) -> None:
        dir_id = str(dir_id)
        new_gen = self._dir_gen.get(dir_id, 0) + 1
        self._dir_gen[dir_id] = new_gen
        cached = self._dir_cache.get(dir_id)
        if cached is not None:
            new_map = dict(cached[2])
            new_map.pop(name, None)
            self._store_dir_cache(dir_id, new_gen, new_map, fetched_at=cached[0])

    def _evict_subtree(self, dir_id: str, _save: bool = True) -> bool:
        dir_id = str(dir_id)
        cached = self._dir_cache.pop(dir_id, None)
        self._dir_gen[dir_id] = self._dir_gen.get(dir_id, 0) + 1
        changed = bool(self._zero_by_parent.pop(dir_id, None))
        if cached:
            for item in cached[2].values():
                if item.get("type") == 0:
                    if self._evict_subtree(str(item["id"]), _save=False):
                        changed = True
                elif item.get("fid"):
                    self._dl_cache.pop(item["fid"], None)
        if _save and changed:
            self._save_zero_files()
        return changed

    async def _delete_item(self, parent_id: str, item: dict[str, Any]) -> None:
        if item.get("_zero"):
            self._pop_zero(parent_id, item["name"])
        elif item.get("type") == 0:
            await self.client.delete_items(dir_ids=[str(item["id"])])
            self._evict_subtree(str(item["id"]))
        else:
            await self.client.delete_items(file_ids=[str(item["id"])])
            if item.get("fid"):
                self._dl_cache.pop(item["fid"], None)

    async def _rename_with_retry(self, item_id: str, new_name: str, is_dir: bool) -> None:
        try:
            await self.client.rename_item(item_id, new_name, is_dir=is_dir)
        except WoCloudAPIError:
            raise
        except Exception:
            await asyncio.sleep(0.5)
            await self.client.rename_item(item_id, new_name, is_dir=is_dir)

    def _zero_item(self, parent_id: str, name: str, ts_ms: int) -> dict[str, Any]:
        return {
            "id": f"zero:{parent_id}:{name}",
            "fid": "",
            "name": name,
            "size": 0,
            "type": 1,
            "modifyTime": ts_ms,
            "createTime": ts_ms,
            "_zero": True,
        }

    def _build_mapping(self, dir_id: str, res: dict[str, Any]) -> dict[str, dict[str, Any]]:
        mapping: dict[str, dict[str, Any]] = {}
        for d in res.get("dirs", []):
            name = d["name"]
            if is_internal_temp(name):
                continue
            d_copy = dict(d)
            d_copy["type"] = 0
            mapping[name] = d_copy
        for item in res.get("files", []):
            name = item["name"]
            if is_internal_temp(name):
                continue
            if name in mapping and mapping[name].get("type") == 0 and item.get("type") != 0:
                log.warning("Name collision in dir %s: file %s shadowed by directory", dir_id, name)
                continue
            mapping[name] = item
        remote_folded = {k.casefold() for k in mapping}
        for name, ts_ms in list(self._zero_by_parent.get(dir_id, {}).items()):
            if name not in mapping and name.casefold() not in remote_folded:
                mapping[name] = self._zero_item(dir_id, name, ts_ms)
        return mapping

    def _find_conflict(self, children: dict[str, dict[str, Any]], name: str) -> Optional[dict[str, Any]]:
        cur = children.get(name)
        if cur is not None:
            return cur
        folded = name.casefold()
        for k, v in children.items():
            if k.casefold() == folded:
                return v
        return None

    async def get_children(self, dir_id: str, bypass_cache: bool = False) -> dict[str, dict[str, Any]]:
        dir_id = str(dir_id)
        if not bypass_cache:
            cached = self._dir_cache.get(dir_id)
            if cached and (time.monotonic() - cached[0]) < self.cache_ttl:
                self._cache_hits += 1
                self._dir_cache.move_to_end(dir_id)
                return dict(cached[2])
        async with self._get_dir_lock(dir_id):
            return dict(await self._get_children_locked(dir_id, bypass_cache=bypass_cache))

    async def _get_children_locked(self, dir_id: str, bypass_cache: bool = False) -> dict[str, dict[str, Any]]:
        dir_id = str(dir_id)
        if not bypass_cache:
            cached = self._dir_cache.get(dir_id)
            if cached and (time.monotonic() - cached[0]) < self.cache_ttl:
                self._cache_hits += 1
                self._dir_cache.move_to_end(dir_id)
                return cached[2]
        self._cache_misses += 1
        epoch_before = self._cache_epoch
        gen_before = self._dir_gen.get(dir_id, 0)
        res = await self.client.list_dir(dir_id)
        mapping = self._build_mapping(dir_id, res)
        if self._cache_epoch == epoch_before and self._dir_gen.get(dir_id, 0) == gen_before:
            self._store_dir_cache(dir_id, gen_before, mapping)
        return mapping

    async def resolve(self, parts: list[str]) -> tuple[Optional[str], Optional[dict[str, Any]]]:
        if not parts:
            return None, {
                "id": self.root_dir_id,
                "name": "",
                "type": 0,
                "size": 0,
                "modifyTime": ROOT_MTIME_MS,
            }
        cur_id = self.root_dir_id
        for idx, name in enumerate(parts):
            if is_internal_temp(name):
                return (cur_id if idx == len(parts) - 1 else None), None
            children = await self.get_children(cur_id)
            item = children.get(name)
            if item is None:
                return (cur_id if idx == len(parts) - 1 else None), None
            if idx == len(parts) - 1:
                return cur_id, item
            if item.get("type") != 0:
                return None, None
            cur_id = str(item["id"])
        return None, None

    async def _resolve_parent_locked(self, parts: list[str]) -> Optional[str]:
        """Resolve parent directory ID without caching the leaf lookup."""
        if not parts:
            return None
        cur_id = self.root_dir_id
        for name in parts[:-1]:
            if is_internal_temp(name):
                return None
            children = await self.get_children(cur_id)
            item = children.get(name)
            if item is None or item.get("type") != 0:
                return None
            cur_id = str(item["id"])
        return cur_id

    async def get_download_url_cached(self, fid: str, failed_url: Optional[str] = None) -> str:
        now = time.monotonic()
        cached = self._dl_cache.get(fid)
        if cached and (now - cached[0]) < 300 and cached[1] != failed_url:
            self._dl_cache.move_to_end(fid)
            return cached[1]
        async with self._get_dl_lock(fid):
            cached = self._dl_cache.get(fid)
            if cached and (time.monotonic() - cached[0]) < 300 and cached[1] != failed_url:
                self._dl_cache.move_to_end(fid)
                return cached[1]
            epoch_before = self._cache_epoch
            url = await self.client.get_download_url(fid)
            if self._cache_epoch == epoch_before:
                self._dl_cache[fid] = (time.monotonic(), url)
                self._dl_cache.move_to_end(fid)
                while len(self._dl_cache) > MAX_DL_CACHE:
                    self._dl_cache.popitem(last=False)
            return url

    def _build_propfind_xml(
        self,
        entries: list[tuple[str, dict[str, Any]]],
        root_quota: Optional[tuple[int, int]] = None,
    ) -> bytes:
        multistatus = ET.Element(f"{{{DAV_NS}}}multistatus")
        for idx, (href_path, item) in enumerate(entries):
            resp = ET.SubElement(multistatus, f"{{{DAV_NS}}}response")
            href = ET.SubElement(resp, f"{{{DAV_NS}}}href")
            encoded = "/".join(urllib.parse.quote(seg, safe="") for seg in href_path.split("/") if seg)
            is_dir = item.get("type") == 0
            if not encoded:
                href.text = "/"
            else:
                href.text = f"/{encoded}/" if is_dir else f"/{encoded}"

            propstat = ET.SubElement(resp, f"{{{DAV_NS}}}propstat")
            prop = ET.SubElement(propstat, f"{{{DAV_NS}}}prop")
            rtype = ET.SubElement(prop, f"{{{DAV_NS}}}resourcetype")
            if is_dir:
                ET.SubElement(rtype, f"{{{DAV_NS}}}collection")
                if idx == 0 and root_quota is not None:
                    q_used = ET.SubElement(prop, f"{{{DAV_NS}}}quota-used-bytes")
                    q_used.text = str(root_quota[0])
                    q_avail = ET.SubElement(prop, f"{{{DAV_NS}}}quota-available-bytes")
                    q_avail.text = str(root_quota[1])
            else:
                clen = ET.SubElement(prop, f"{{{DAV_NS}}}getcontentlength")
                clen.text = str(item.get("size", 0))
                ctype, _ = mimetypes.guess_type(item.get("name", ""))
                if ctype:
                    ct = ET.SubElement(prop, f"{{{DAV_NS}}}getcontenttype")
                    ct.text = ctype
            mtime = item.get("modifyTime") or item.get("createTime") or ROOT_MTIME_MS
            lastmod = ET.SubElement(prop, f"{{{DAV_NS}}}getlastmodified")
            lastmod.text = http_date(mtime)
            etag = ET.SubElement(prop, f"{{{DAV_NS}}}getetag")
            etag.text = make_etag(item)

            status = ET.SubElement(propstat, f"{{{DAV_NS}}}status")
            status.text = "HTTP/1.1 200 OK"
        return b'<?xml version="1.0" encoding="utf-8"?>\n' + ET.tostring(multistatus, encoding="utf-8")

    async def handle_options(self, request: web.Request) -> web.Response:
        return web.Response(
            status=200,
            headers={
                "DAV": "1",
                "Allow": "OPTIONS, PROPFIND, GET, HEAD, PUT, DELETE, MKCOL, MOVE",
                "MS-Author-Via": "DAV",
            },
        )

    async def handle_propfind(self, request: web.Request) -> web.Response:
        parts = split_raw_path(request.rel_url.raw_path)
        depth = request.headers.get("Depth", "0").strip().lower()
        if depth not in ("0", "1", "infinity"):
            return web.Response(status=400, text="Invalid Depth")
        if depth == "infinity":
            return web.Response(
                status=403,
                body=b'<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:"><D:propfind-finite-depth/></D:error>',
                content_type="application/xml",
                charset="utf-8",
            )
        _, item = await self.resolve(parts)
        if item is None:
            return web.Response(status=404)

        base_href = "/".join(parts)
        entries: list[tuple[str, dict[str, Any]]] = [(base_href, item)]
        if item.get("type") == 0 and depth != "0":
            children = await self.get_children(str(item["id"]))
            for name, child in children.items():
                if is_internal_temp(name):
                    continue
                child_href = f"{base_href}/{name}" if base_href else name
                entries.append((child_href, child))

        root_quota = await self._get_quota_bytes() if not parts else None
        xml_bytes = self._build_propfind_xml(entries, root_quota=root_quota)
        return web.Response(
            status=207,
            body=xml_bytes,
            content_type="application/xml",
            charset="utf-8",
        )

    async def handle_get_head(self, request: web.Request) -> web.StreamResponse:
        parts = split_raw_path(request.rel_url.raw_path)
        parent_id, item = await self.resolve(parts)
        if item is None:
            return web.Response(status=404)
        if item.get("type") == 0:
            return web.Response(status=200, content_type="text/plain")

        size = int(item.get("size", 0))
        lastmod = http_date(item.get("modifyTime") or item.get("createTime"))
        etag = make_etag(item, size=size)
        inm = request.headers.get("If-None-Match")
        if inm and (inm.strip() == "*" or any(tok.strip() == etag for tok in inm.split(","))):
            return web.Response(status=304, headers={"ETag": etag, "Last-Modified": lastmod})

        ctype, _ = mimetypes.guess_type(item.get("name", ""))
        if item.get("_zero") or size == 0:
            if "Range" in request.headers:
                return web.Response(
                    status=416,
                    headers={"Content-Range": "bytes */0", "ETag": etag, "Last-Modified": lastmod},
                )
            zero_headers = {
                "Content-Length": "0",
                "Accept-Ranges": "bytes",
                "Last-Modified": lastmod,
                "ETag": etag,
            }
            if ctype:
                zero_headers["Content-Type"] = ctype
            return web.Response(status=200, body=b"", headers=zero_headers)

        if request.method == "HEAD":
            head_headers = {
                "Content-Length": str(size),
                "Accept-Ranges": "bytes",
                "Last-Modified": lastmod,
                "ETag": etag,
            }
            if ctype:
                head_headers["Content-Type"] = ctype
            return web.Response(status=200, headers=head_headers)

        fid = item.get("fid") or item["id"]
        dl_headers = {"Accept-Encoding": "identity"}
        if "Range" in request.headers:
            dl_headers["Range"] = request.headers["Range"]

        s = await self.client.download_http()
        url = await self.get_download_url_cached(str(fid))
        for attempt in range(2):
            try:
                async with s.get(url, headers=dl_headers) as upstream:
                    if upstream.status in (401, 403) and attempt == 0:
                        url = await self.get_download_url_cached(str(fid), failed_url=url)
                        continue
                    if upstream.status == 404:
                        self._dl_cache.pop(str(fid), None)
                        if parent_id is not None:
                            self.invalidate_dir(parent_id)
                    if upstream.status not in (200, 206):
                        fwd = {"ETag": etag, "Last-Modified": lastmod}
                        for h in ("Content-Range", "Retry-After"):
                            if h in upstream.headers:
                                fwd[h] = upstream.headers[h]
                        return web.Response(status=upstream.status, headers=fwd)
                    resp_headers = {
                        "Accept-Ranges": "bytes",
                        "Last-Modified": lastmod,
                        "ETag": etag,
                    }
                    if "Content-Type" in upstream.headers:
                        resp_headers["Content-Type"] = upstream.headers["Content-Type"]
                    elif ctype:
                        resp_headers["Content-Type"] = ctype
                    if "Content-Encoding" not in upstream.headers:
                        for h in ("Content-Length", "Content-Range"):
                            if h in upstream.headers:
                                resp_headers[h] = upstream.headers[h]
                    resp = web.StreamResponse(status=upstream.status, headers=resp_headers)
                    await resp.prepare(request)
                    try:
                        async for chunk in upstream.content.iter_chunked(256 * 1024):
                            await resp.write(chunk)
                            self._bytes_out += len(chunk)
                        await resp.write_eof()
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        log.debug("Stream aborted for %s: %s", request.path, e)
                        resp.force_close()
                    return resp
            except (aiohttp.ClientError, asyncio.TimeoutError):
                if attempt == 0:
                    await asyncio.sleep(0.3)
                    url = await self.get_download_url_cached(str(fid), failed_url=url)
                    continue
                return web.Response(status=502)
        return web.Response(status=502)

    async def handle_mkcol(self, request: web.Request) -> web.Response:
        if request.content_length and request.content_length > 0:
            return web.Response(status=415)
        if request.can_read_body:
            body = await request.content.read(1)
            if body:
                return web.Response(status=415)
        parts = split_raw_path(request.rel_url.raw_path)
        if not parts:
            return web.Response(status=405)
        name = parts[-1]
        validate_remote_name(name)
        if is_internal_temp(name):
            return web.Response(status=403)
        parent_id = await self._resolve_parent_locked(parts)
        if parent_id is None:
            return web.Response(status=409)
        async with self._get_dir_lock(parent_id):
            children = await self._get_children_locked(parent_id, bypass_cache=False)
            if self._find_conflict(children, name) is not None:
                return web.Response(status=405)
            try:
                new_id = await self.client.create_dir(parent_id, name)
            except WoCloudAPIError as e:
                if e.code in ("130007", "130012"):
                    children = await self._get_children_locked(parent_id, bypass_cache=True)
                    if self._find_conflict(children, name) is not None:
                        return web.Response(status=405)
                raise
            ts = now_utc8_str()
            self._cache_upsert_locked(
                parent_id, name, {"id": new_id, "name": name, "type": 0, "size": 0, "modifyTime": ts, "createTime": ts}
            )
        return web.Response(status=201)

    async def _find_uploaded_tmp(
        self,
        parent_id: str,
        tmp_remote: str,
        upload_res: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[dict[str, dict[str, Any]]]]:
        item = upload_res.get("_item")
        if item is not None:
            return item, None
        recent = await self.client.find_recent_item(parent_id, tmp_remote)
        if recent is not None:
            return recent, None
        children = await self._get_children_locked(parent_id, bypass_cache=True)
        found = children.get(tmp_remote)
        if found is None:
            raise RuntimeError("Uploaded temp file not found in listing")
        return found, children

    class _DirectUpload4444(Exception):
        def __init__(self, bak_id: Optional[str] = None, bak_name: Optional[str] = None):
            super().__init__("4444")
            self.bak_id = bak_id
            self.bak_name = bak_name

    async def _atomic_replace_file_locked(
        self,
        parent_id: str,
        tmp_item: dict[str, Any],
        name: str,
        cur: Optional[dict[str, Any]],
    ) -> None:
        """Replace `cur` with `tmp_item` without deleting `cur` prior to committing `tmp_item`."""
        tmp_id = str(tmp_item["id"])
        if cur is not None and not cur.get("_zero"):
            cur_id = str(cur["id"])
            cur_name = str(cur.get("name") or name)
            bak_name = f".wcbak-{uuid.uuid4().hex[:12]}"
            await self._rename_with_retry(cur_id, bak_name, is_dir=False)
            try:
                await self._rename_with_retry(tmp_id, name, is_dir=False)
            except Exception as err:
                if isinstance(err, WoCloudAPIError) and err.code == "4444":
                    # Renaming .wcbak-* back to cur_name would also hit 4444; keep .wcbak-* until upload2C commits.
                    raise self._DirectUpload4444(bak_id=cur_id, bak_name=bak_name) from err
                try:
                    await self._rename_with_retry(cur_id, cur_name, is_dir=False)
                except Exception:
                    log.error("Failed to roll back backup %s -> %s", bak_name, cur_name)
                raise
            try:
                await self.client.delete_items(file_ids=[cur_id])
            except Exception as e:
                log.warning("New file %s committed, but failed to delete old %s: %s", name, bak_name, e)
            if cur.get("fid"):
                self._dl_cache.pop(str(cur["fid"]), None)
            return
        try:
            await self._rename_with_retry(tmp_id, name, is_dir=False)
        except WoCloudAPIError as err:
            if err.code == "4444":
                raise self._DirectUpload4444() from err
            raise

    def _finalize_committed_file_locked(
        self,
        parent_id: str,
        item: dict[str, Any],
        target_name: str,
        total: int,
        prev: Optional[dict[str, Any]],
    ) -> None:
        if prev is not None and prev.get("name") and prev["name"] != target_name:
            self._cache_remove_locked(parent_id, str(prev["name"]))
        zero_to_pop: Optional[str] = None
        if prev is not None and prev.get("_zero"):
            zero_to_pop = str(prev["name"])
        elif self._has_zero(parent_id, target_name):
            zero_to_pop = target_name
        if zero_to_pop is not None:
            try:
                self._pop_zero(parent_id, zero_to_pop)
            except Exception as e:
                log.warning("File %s committed, but failed to prune zero marker %s: %s", target_name, zero_to_pop, e)
        committed = dict(item)
        committed["name"] = target_name
        committed["size"] = total
        committed["type"] = 1
        committed.setdefault("modifyTime", now_utc8_str())
        committed.setdefault("createTime", committed["modifyTime"])
        self._cache_upsert_locked(parent_id, target_name, committed)

    async def _resolve_direct_upload_item_locked(
        self,
        parent_id: str,
        name: str,
        upload_res: dict[str, Any],
        cur: Optional[dict[str, Any]],
    ) -> tuple[dict[str, Any], str]:
        """Resolve authoritative metadata (including case-preserved name on overwrite) after direct upload2C."""
        item = upload_res.get("_item")
        if item is not None:
            is_versioned_overwrite = int(item.get("fileVersion") or 1) > 1
            if is_versioned_overwrite or (cur is not None and not cur.get("_zero") and cur.get("name") and cur["name"] != name):
                get_detail = getattr(self.client, "get_item_detail", None)
                detail = await get_detail(str(item["id"]), is_dir=False) if get_detail else None
                if detail is not None:
                    return detail, str(detail.get("name") or name)
                children = await self._get_children_locked(parent_id, bypass_cache=True)
                found = self._find_conflict(children, name)
                if found is not None:
                    return found, str(found.get("name") or name)
            return item, str(item.get("name") or name)
        if cur is None or cur.get("_zero"):
            recent = await self.client.find_recent_item(parent_id, name)
            if recent is not None:
                return recent, str(recent.get("name") or name)
        children = await self._get_children_locked(parent_id, bypass_cache=True)
        found = self._find_conflict(children, name)
        if found is None:
            raise RuntimeError("Direct upload2C succeeded, but uploaded file not found in listing")
        return found, str(found.get("name") or name)

    async def handle_put(self, request: web.Request) -> web.Response:
        if "Content-Range" in request.headers:
            return web.Response(status=501)
        parts = split_raw_path(request.rel_url.raw_path)
        if not parts:
            return web.Response(status=405)
        name = parts[-1]
        validate_remote_name(name)
        if is_internal_temp(name):
            return web.Response(status=403)
        parent_id, pre_existing = await self.resolve(parts)
        if parent_id is None:
            return web.Response(status=409)
        if pre_existing is None:
            pre_existing = self._find_conflict(await self.get_children(parent_id), name)
        if pre_existing is not None and pre_existing.get("type") == 0:
            return web.Response(status=409)

        tmp_fd, tmp_name = tempfile.mkstemp(dir=self.tmp_dir, prefix="put_")
        tmp_path = Path(tmp_name)
        self._active_tmps.add(tmp_path)
        purge_ids: set[str] = set()
        t_put0 = time.monotonic()
        try:
            with os.fdopen(tmp_fd, "wb") as f:
                async for chunk in request.content.iter_chunked(1024 * 1024):
                    await asyncio.to_thread(f.write, chunk)
            total = tmp_path.stat().st_size
            if request.content_length is not None and total != request.content_length:
                return web.Response(status=400, text="Incomplete request body")

            if total == 0:
                async with self._get_dir_lock(parent_id):
                    children = await self._get_children_locked(parent_id, bypass_cache=False)
                    cur = self._find_conflict(children, name)
                    if cur is not None and cur.get("type") == 0:
                        return web.Response(status=409)
                    ts_ms = int(time.time() * 1000)
                    if cur is not None and not cur.get("_zero"):
                        cur_id = str(cur["id"])
                        cur_name = str(cur.get("name") or name)
                        # Persist zero marker first so a delete failure rolls back cleanly without renaming cur
                        self._set_zero(parent_id, name, ts_ms)
                        try:
                            await self.client.delete_items(file_ids=[cur_id])
                        except Exception:
                            try:
                                self._pop_zero(parent_id, name)
                            except Exception:
                                log.error("Failed to roll back zero marker %s after delete error", name)
                            raise
                        purge_ids.add(cur_id)
                        if cur.get("fid"):
                            self._dl_cache.pop(str(cur["fid"]), None)
                        if cur_name != name:
                            self._cache_remove_locked(parent_id, cur_name)
                    elif cur is not None and cur.get("_zero"):
                        old_name = str(cur.get("name") or name)
                        self._replace_zero(parent_id, old_name, name, ts_ms)
                        if old_name != name:
                            self._cache_remove_locked(parent_id, old_name)
                    else:
                        self._set_zero(parent_id, name, ts_ms)
                    self._cache_upsert_locked(parent_id, name, self._zero_item(parent_id, name, ts_ms))
                    status_code = 201 if cur is None else 204
                await self._purge_recycle_best_effort(purge_ids)
                self._note_put(request, 0, "zero", t_put0)
                return web.Response(status=status_code)

            # New files & known-4444 names go straight to upload2C (no .wctmp, no Rename, no 4444 check).
            # Non-4444 overwrites swap via .wctmp/.wcbak + recycle purge so replaced data doesn't lock quota in fileVersion.
            use_direct = (
                pre_existing is None
                or bool(pre_existing.get("_zero"))
                or name.casefold() in self._blocked_4444
            )
            if use_direct:
                direct_res = await self.client.upload_file(tmp_path, parent_id, remote_name=name)
                async with self._get_dir_lock(parent_id):
                    children = await self._get_children_locked(parent_id, bypass_cache=False)
                    cur = self._find_conflict(children, name)
                    found, actual_name = await self._resolve_direct_upload_item_locked(
                        parent_id, name, direct_res, cur
                    )
                    if cur is not None and cur.get("fid"):
                        self._dl_cache.pop(str(cur["fid"]), None)
                    is_overwrite = cur is not None or int(found.get("fileVersion") or 1) > 1
                    if not is_overwrite and self._has_zero(parent_id, name) and actual_name != name:
                        self._pop_zero(parent_id, name)
                    self._finalize_committed_file_locked(parent_id, found, actual_name, total, cur)
                    self._note_put(request, total, "direct", t_put0)
                    return web.Response(status=204 if is_overwrite else 201)

            tmp_remote = f".wctmp-{uuid.uuid4().hex[:12]}"
            upload_res = await self.client.upload_file(tmp_path, parent_id, remote_name=tmp_remote)

            need_direct_upload = False
            fallback_bak_id: Optional[str] = None
            fallback_bak_name: Optional[str] = None
            pre_cur: Optional[dict[str, Any]] = None
            async with self._get_dir_lock(parent_id):
                tmp_item: Optional[dict[str, Any]] = None
                committed_ok = False
                try:
                    tmp_item, fresh_children = await self._find_uploaded_tmp(parent_id, tmp_remote, upload_res)
                    children = (
                        fresh_children
                        if fresh_children is not None
                        else await self._get_children_locked(parent_id, bypass_cache=False)
                    )
                    cur = self._find_conflict(children, name)
                    if cur is not None and cur.get("type") == 0:
                        await self.client.delete_items(file_ids=[str(tmp_item["id"])])
                        purge_ids.add(str(tmp_item["id"]))
                        committed_ok = True
                        status_code = 409
                        cur = None  # marker to return below
                        return_409 = True
                    else:
                        return_409 = False

                    if not return_409:
                        try:
                            await self._atomic_replace_file_locked(parent_id, tmp_item, name, cur)
                        except self._DirectUpload4444 as fb:
                            self._remember_4444(name)
                            need_direct_upload = True
                            fallback_bak_id = fb.bak_id
                            fallback_bak_name = fb.bak_name
                            pre_cur = cur
                        except WoCloudAPIError as e:
                            if e.code == "130012" and (cur is None or cur.get("_zero")):
                                children = await self._get_children_locked(parent_id, bypass_cache=True)
                                cur = self._find_conflict(children, name)
                                if cur is not None and cur.get("type") == 0:
                                    await self.client.delete_items(file_ids=[str(tmp_item["id"])])
                                    purge_ids.add(str(tmp_item["id"]))
                                    committed_ok = True
                                    return_409 = True
                                if not return_409:
                                    try:
                                        await self._atomic_replace_file_locked(parent_id, tmp_item, name, cur)
                                    except self._DirectUpload4444 as fb2:
                                        self._remember_4444(name)
                                        need_direct_upload = True
                                        fallback_bak_id = fb2.bak_id
                                        fallback_bak_name = fb2.bak_name
                                        pre_cur = cur
                            else:
                                raise

                        if not return_409:
                            if need_direct_upload:
                                try:
                                    await self.client.delete_items(file_ids=[str(tmp_item["id"])])
                                    purge_ids.add(str(tmp_item["id"]))
                                except Exception as del_err:
                                    log.warning(
                                        "Failed to clean up remote temp %s before 4444 fallback: %s",
                                        tmp_remote,
                                        del_err,
                                    )
                                committed_ok = True
                            else:
                                committed_ok = True
                                if cur is not None and not cur.get("_zero"):
                                    purge_ids.add(str(cur["id"]))
                                self._finalize_committed_file_locked(parent_id, tmp_item, name, total, cur)
                                status_code = 201 if cur is None else 204
                except Exception:
                    if not committed_ok:
                        orphan = tmp_item
                        if orphan is None:
                            try:
                                orphan = await self.client.find_recent_item(parent_id, tmp_remote)
                            except Exception:
                                orphan = None
                        if orphan is not None:
                            try:
                                await self.client.delete_items(file_ids=[str(orphan["id"])])
                                purge_ids.add(str(orphan["id"]))
                            except Exception as del_err:
                                log.warning("Failed to clean up remote temp %s: %s", tmp_remote, del_err)
                    raise

            if return_409:
                await self._purge_recycle_best_effort(purge_ids)
                return web.Response(status=409)
            if not need_direct_upload:
                await self._purge_recycle_best_effort(purge_ids)
                self._note_put(request, total, "swap", t_put0)
                return web.Response(status=status_code)

            # Purge deleted .wctmp before fallback upload2C
            await self._purge_recycle_best_effort(purge_ids)
            purge_ids.clear()

            log.info("Rename hit WoCloud 4444 for %r; falling back to direct upload2C", name)
            self._record_event("warn", "PUT_4444", request.path, "fallback to direct upload2C")
            try:
                direct_res = await self.client.upload_file(tmp_path, parent_id, remote_name=name)
            except Exception:
                if fallback_bak_id is not None:
                    self.invalidate_dir(parent_id)
                raise
            async with self._get_dir_lock(parent_id):
                found, actual_name = await self._resolve_direct_upload_item_locked(
                    parent_id, name, direct_res, None if fallback_bak_id is not None else pre_cur
                )
                if fallback_bak_id is not None:
                    try:
                        await self.client.delete_items(file_ids=[fallback_bak_id])
                        purge_ids.add(fallback_bak_id)
                    except Exception as del_err:
                        log.warning(
                            "Direct upload %s committed, but failed to delete old %s: %s",
                            name,
                            fallback_bak_name,
                            del_err,
                        )
                if pre_cur is not None and pre_cur.get("fid"):
                    self._dl_cache.pop(str(pre_cur["fid"]), None)
                if pre_cur is None and self._has_zero(parent_id, name) and actual_name != name:
                    self._pop_zero(parent_id, name)
                self._finalize_committed_file_locked(parent_id, found, actual_name, total, pre_cur)
                status_code = 201 if pre_cur is None else 204
            await self._purge_recycle_best_effort(purge_ids)
            self._note_put(request, total, "direct_4444", t_put0)
            return web.Response(status=status_code)
        finally:
            if purge_ids:
                await self._purge_recycle_best_effort(purge_ids)
            self._active_tmps.discard(tmp_path)
            tmp_path.unlink(missing_ok=True)

    async def handle_delete(self, request: web.Request) -> web.Response:
        parts = split_raw_path(request.rel_url.raw_path)
        if not parts:
            return web.Response(status=403)
        name = parts[-1]
        if is_internal_temp(name):
            return web.Response(status=404)
        parent_id = await self._resolve_parent_locked(parts)
        if parent_id is None:
            return web.Response(status=404)
        purge_id: Optional[str] = None
        async with self._get_dir_lock(parent_id):
            children = await self._get_children_locked(parent_id, bypass_cache=False)
            item = children.get(name)
            if item is None:
                children = await self._get_children_locked(parent_id, bypass_cache=True)
                item = children.get(name)
                if item is None:
                    return web.Response(status=404)
            if item.get("_zero"):
                self._pop_zero(parent_id, item["name"])
                self._cache_remove_locked(parent_id, name)
            elif item.get("type") == 0:
                await self.client.delete_items(dir_ids=[str(item["id"])])
                purge_id = str(item["id"])
                self._cache_remove_locked(parent_id, name)
                self._evict_subtree(str(item["id"]))
            else:
                await self.client.delete_items(file_ids=[str(item["id"])])
                purge_id = str(item["id"])
                self._cache_remove_locked(parent_id, name)
                if item.get("fid"):
                    self._dl_cache.pop(str(item["fid"]), None)
        if purge_id and self.purge_trash_on_delete:
            await self._purge_recycle_best_effort({purge_id})
        return web.Response(status=204)

    async def handle_move(self, request: web.Request) -> web.Response:
        src_parts = split_raw_path(request.rel_url.raw_path)
        dest_header = request.headers.get("Destination", "")
        if not src_parts or not dest_header:
            return web.Response(status=400)
        dest_url = urllib.parse.urlsplit(dest_header)
        if dest_url.netloc and request.host and dest_url.netloc.lower() != request.host.lower():
            return web.Response(status=502)
        dst_parts = split_raw_path(dest_url.path)
        if not dst_parts:
            return web.Response(status=403)

        src_name = src_parts[-1]
        dst_name = dst_parts[-1]
        validate_remote_name(dst_name)
        if is_internal_temp(src_name) or is_internal_temp(dst_name):
            return web.Response(status=403)

        src_folded = [p.casefold() for p in src_parts]
        dst_folded = [p.casefold() for p in dst_parts]
        if len(dst_folded) > len(src_folded) and dst_folded[: len(src_folded)] == src_folded:
            return web.Response(status=403)
        if len(src_folded) > len(dst_folded) and src_folded[: len(dst_folded)] == dst_folded:
            return web.Response(status=403)

        src_parent_id = await self._resolve_parent_locked(src_parts)
        if src_parent_id is None:
            return web.Response(status=404)
        if src_parts == dst_parts:
            children = await self.get_children(src_parent_id)
            return web.Response(status=204 if src_name in children else 404)

        dst_parent_id = await self._resolve_parent_locked(dst_parts)
        if dst_parent_id is None:
            return web.Response(status=409)

        overwrite = request.headers.get("Overwrite", "T").upper() != "F"
        lock_ids = sorted({str(src_parent_id), str(dst_parent_id)})
        async with contextlib.AsyncExitStack() as stack:
            for lid in lock_ids:
                await stack.enter_async_context(self._get_dir_lock(lid))

            src_children = await self._get_children_locked(src_parent_id, bypass_cache=False)
            src_item = src_children.get(src_name)
            if src_item is None:
                src_children = await self._get_children_locked(src_parent_id, bypass_cache=True)
                src_item = src_children.get(src_name)
                if src_item is None:
                    return web.Response(status=404)

            dst_children = (
                src_children
                if dst_parent_id == src_parent_id
                else await self._get_children_locked(dst_parent_id, bypass_cache=False)
            )
            dst_existing = self._find_conflict(dst_children, dst_name)
            is_self_rename = (
                dst_existing is not None
                and str(dst_existing.get("id")) == str(src_item.get("id"))
                and bool(dst_existing.get("_zero")) == bool(src_item.get("_zero"))
            )
            if is_self_rename:
                dst_existing = None
            if dst_existing is not None and not overwrite:
                return web.Response(status=412)
            if dst_existing is not None and dst_existing.get("type") == 0 and src_item.get("type") != 0:
                return web.Response(status=409)

            is_dir = src_item.get("type") == 0
            bak_item: Optional[dict[str, Any]] = None
            bak_name: Optional[str] = None
            bak_is_dir = False
            if dst_existing is not None and not dst_existing.get("_zero"):
                bak_item = dst_existing
                bak_is_dir = bak_item.get("type") == 0
                bak_name = f".wcbak-{uuid.uuid4().hex[:12]}"
                await self._rename_with_retry(str(bak_item["id"]), bak_name, is_dir=bak_is_dir)

            try:
                if src_item.get("_zero"):
                    overwrite_zero = (
                        str(dst_existing["name"])
                        if (dst_existing is not None and dst_existing.get("_zero"))
                        else None
                    )
                    ts = self._move_zero(
                        src_parent_id, src_name, dst_parent_id, dst_name, overwrite_name=overwrite_zero
                    )
                    moved_item = self._zero_item(dst_parent_id, dst_name, ts)
                else:
                    item_id = str(src_item["id"])
                    if src_parent_id != dst_parent_id:
                        renamed_to_tmp = False
                        moved_to_dst = False
                        dst_src_conflict = self._find_conflict(dst_children, src_name) if src_name != dst_name else None
                        if dst_src_conflict is not None and dst_src_conflict is not bak_item:
                            tmp_name = f".wcmv-{uuid.uuid4().hex[:12]}"
                            await self.client.rename_item(item_id, tmp_name, is_dir=is_dir)
                            renamed_to_tmp = True
                        try:
                            await self.client.move_items(
                                dst_parent_id,
                                file_ids=[] if is_dir else [item_id],
                                dir_ids=[item_id] if is_dir else [],
                            )
                            moved_to_dst = True
                            if src_name != dst_name:
                                await self._rename_with_retry(item_id, dst_name, is_dir=is_dir)
                        except Exception as e:
                            if isinstance(e, WoCloudAPIError) and e.code == "130012":
                                self.invalidate_dir(dst_parent_id)
                                self.invalidate_dir(src_parent_id)
                            move_rolled_back = True
                            if moved_to_dst and src_name != dst_name:
                                try:
                                    await self.client.move_items(
                                        src_parent_id,
                                        file_ids=[] if is_dir else [item_id],
                                        dir_ids=[item_id] if is_dir else [],
                                    )
                                except Exception:
                                    move_rolled_back = False
                                    log.warning("Failed to roll back move for %s", item_id)
                            if renamed_to_tmp and move_rolled_back:
                                try:
                                    await self.client.rename_item(item_id, src_name, is_dir=is_dir)
                                except Exception:
                                    log.warning("Failed to roll back temp rename for %s", item_id)
                            raise
                    elif src_name != dst_name:
                        try:
                            await self._rename_with_retry(item_id, dst_name, is_dir=is_dir)
                        except WoCloudAPIError as e:
                            if e.code == "130012":
                                self.invalidate_dir(dst_parent_id)
                            raise

                    moved_item = dict(src_item)
                    moved_item["name"] = dst_name
            except Exception:
                if bak_item is not None and bak_name is not None:
                    bak_restore = str(bak_item.get("name") or dst_name)
                    try:
                        await self._rename_with_retry(str(bak_item["id"]), bak_restore, is_dir=bak_is_dir)
                    except Exception:
                        log.error("Failed to roll back destination backup %s", bak_name)
                raise

            if not src_item.get("_zero") and dst_existing is not None and dst_existing.get("_zero"):
                try:
                    self._pop_zero(dst_parent_id, str(dst_existing["name"]))
                except Exception as e:
                    log.warning("Move committed, but failed to prune zero marker %s: %s", dst_existing["name"], e)

            bak_deleted = False
            if bak_item is not None:
                try:
                    await self._delete_item(dst_parent_id, bak_item)
                    bak_deleted = True
                except Exception as e:
                    log.warning("Move committed, but failed to delete old %s: %s", bak_name, e)

            self._cache_remove_locked(src_parent_id, src_name)
            if dst_existing is not None and dst_existing.get("name") and dst_existing["name"] != dst_name:
                self._cache_remove_locked(dst_parent_id, str(dst_existing["name"]))
            self._cache_upsert_locked(dst_parent_id, dst_name, moved_item)
            resp_status = 204 if (dst_existing or is_self_rename) else 201

        if bak_deleted and bak_item is not None and not bak_item.get("_zero"):
            await self._purge_recycle_best_effort({str(bak_item["id"])})
        return web.Response(status=resp_status)

    async def dispatch(self, request: web.Request) -> web.StreamResponse:
        clean_path = "/" + "/".join(s for s in request.path.split("/") if s)
        if clean_path == "/_wocloud" or clean_path.startswith("/_wocloud/"):
            return await self.handle_dashboard(request, clean_path)
        m = request.method.upper()
        self._req_counts[m] += 1
        req_id = uuid.uuid4().hex[:8]
        t0 = time.monotonic()
        self._active_requests[req_id] = {
            "method": m,
            "path": request.path,
            "started_at": time.time(),
        }
        try:
            if m == "OPTIONS":
                resp = await self.handle_options(request)
            elif m == "PROPFIND":
                resp = await self.handle_propfind(request)
            elif m in ("GET", "HEAD"):
                resp = await self.handle_get_head(request)
            elif m == "MKCOL":
                resp = await self.handle_mkcol(request)
            elif m == "PUT":
                resp = await self.handle_put(request)
            elif m == "DELETE":
                resp = await self.handle_delete(request)
            elif m == "MOVE":
                resp = await self.handle_move(request)
            else:
                resp = web.Response(status=405)
            if resp.status >= 500:
                self._error_counts["http_5xx"] += 1
            elif resp.status >= 400 and resp.status not in (404, 405):
                self._error_counts["http_4xx"] += 1
            return resp
        except ValueError as e:
            self._error_counts["http_4xx"] += 1
            self._record_event("warn", m, request.path, type(e).__name__, int((time.monotonic() - t0) * 1000))
            return web.Response(status=400, text=str(e))
        except WoCloudAPIError as e:
            self._error_counts[f"api_{e.code}"] += 1
            if e.http_status >= 500:
                self._error_counts["http_5xx"] += 1
            else:
                self._error_counts["http_4xx"] += 1
            self._record_event("warn", m, request.path, f"{e.op}:{e.code}", int((time.monotonic() - t0) * 1000))
            log.warning("Upstream API error on %s %s: %s", m, request.path, e)
            return web.Response(status=e.http_status, text=str(e))
        except Exception as e:
            self._error_counts["http_5xx"] += 1
            self._record_event("error", m, request.path, type(e).__name__, int((time.monotonic() - t0) * 1000))
            log.exception("WebDAV error on %s %s", m, request.path)
            return web.Response(status=502, text="upstream error")
        finally:
            self._active_requests.pop(req_id, None)


async def main() -> None:
    host = os.environ.get("WOCLOUD_DAV_HOST", "127.0.0.1")
    port = int(os.environ.get("WOCLOUD_DAV_PORT", "18080"))
    base_dir = Path(os.environ.get("WOCLOUD_STATE_DIR", str(Path.home() / "wocloud-webdav")))
    tmp_dir = Path(os.environ.get("WOCLOUD_DAV_TMPDIR", str(base_dir / "tmp")))
    zero_path = base_dir / "zero_files.json"

    client = WoCloudClient(session_path=base_dir / "session.json")
    if not client.access_token and not client.refresh_token:
        log.error("No session.json found; login first.")
        sys.exit(2)

    dav = WoCloudWebDAV(client, tmp_dir=tmp_dir, zero_path=zero_path)
    app = web.Application(client_max_size=0)
    app.router.add_route("*", "/{tail:.*}", dav.dispatch)

    async def on_cleanup(_app: web.Application) -> None:
        dav.cleanup_tmps()
        await client.close()

    app.on_cleanup.append(on_cleanup)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    log.info("WoCloud WebDAV listening on http://%s:%d", host, port)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    await stop_event.wait()
    await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
