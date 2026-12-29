import asyncio
import base64
from collections import OrderedDict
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
ESC_PREFIX_A = ".wc4a"
ESC_PREFIX_B = ".wc4b"
_ESC_ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_-"
_ESC_IDX = {ch: i for i, ch in enumerate(_ESC_ALPHABET)}
MAX_CACHED_DIRS = 2048
MAX_DL_CACHE = 4096
MAX_NAME_LEN = 100


def is_internal_temp(name: str) -> bool:
    return name.startswith(TEMP_PREFIXES)


def is_escaped_4444(name: str) -> bool:
    return decode_4444(name) is not None


def encode_4444(name: str, attempt: int) -> Optional[str]:
    """Encode a name blocked by WoCloud's 4444 sensitive-word filter into a reversible <=100-char alias."""
    k = attempt % 10
    if name and all(ch in _ESC_IDX for ch in name):
        if 7 + len(name) > MAX_NAME_LEN:
            return None
        out = [
            _ESC_ALPHABET[(_ESC_IDX[ch] + 13 * (pos + 1) + 7 * (k + 1)) % 64]
            for pos, ch in enumerate(reversed(name))
        ]
        return f"{ESC_PREFIX_A}{k}.{''.join(out)}"
    raw = name.encode("utf-8")
    mask = (0x5A + k * 29) & 0xFF
    xored = bytes(b ^ mask for b in raw)
    b64 = base64.urlsafe_b64encode(xored).decode("ascii").rstrip("=")
    if 7 + len(b64) > MAX_NAME_LEN:
        return None
    return f"{ESC_PREFIX_B}{k}.{b64}"


def decode_4444(remote_name: str) -> Optional[str]:
    """Decode an escaped .wc4a<k>./.wc4b<k>. remote name back to its logical filename."""
    if len(remote_name) <= 7 or not remote_name[5].isdigit() or remote_name[6] != ".":
        return None
    k = int(remote_name[5])
    body = remote_name[7:]
    if remote_name.startswith(ESC_PREFIX_A):
        if not all(ch in _ESC_IDX for ch in body):
            return None
        chars = [
            _ESC_ALPHABET[(_ESC_IDX[ch] - 13 * (pos + 1) - 7 * (k + 1)) % 64]
            for pos, ch in enumerate(body)
        ]
        return "".join(reversed(chars))
    if remote_name.startswith(ESC_PREFIX_B):
        try:
            padded = body + ("=" * (-len(body) % 4))
            raw = base64.urlsafe_b64decode(padded.encode("ascii"))
            mask = (0x5A + k * 29) & 0xFF
            return bytes(b ^ mask for b in raw).decode("utf-8")
        except Exception:
            return None
    return None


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
    return f'"{safe_id}:{sz}:{mtime}"'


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
        self._load_zero_files()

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
            if db := self._zero_by_parent.get(dpid):
                if not db:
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

    async def _rename_target_with_4444(
        self, item_id: str, logical_name: str, is_dir: bool
    ) -> Optional[str]:
        """Rename to `logical_name`, transparently falling back to encode_4444 on code 4444."""
        try:
            await self._rename_with_retry(item_id, logical_name, is_dir=is_dir)
            return None
        except WoCloudAPIError as first_err:
            if first_err.code != "4444":
                raise
            for attempt in range(10):
                cand = encode_4444(logical_name, attempt)
                if cand is None:
                    raise
                try:
                    await self._rename_with_retry(item_id, cand, is_dir=is_dir)
                    log.info("Bypassed WoCloud 4444 sensitive-word check via %s for %r", cand, logical_name)
                    return cand
                except WoCloudAPIError as next_err:
                    if next_err.code == "4444":
                        continue
                    raise
            raise first_err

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
            raw_name = d["name"]
            if is_internal_temp(raw_name):
                continue
            logical_name = decode_4444(raw_name) or raw_name
            d_copy = dict(d)
            d_copy["type"] = 0
            if logical_name != raw_name:
                d_copy["_remote_name"] = raw_name
                d_copy["name"] = logical_name
            mapping[logical_name] = d_copy
        for item in res.get("files", []):
            raw_name = item["name"]
            if is_internal_temp(raw_name):
                continue
            logical_name = decode_4444(raw_name) or raw_name
            item_copy = dict(item)
            if logical_name != raw_name:
                item_copy["_remote_name"] = raw_name
                item_copy["name"] = logical_name
            if logical_name in mapping and mapping[logical_name].get("type") != item_copy.get("type"):
                log.warning("Name collision in dir %s: %s", dir_id, logical_name)
            mapping[logical_name] = item_copy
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
                self._dir_cache.move_to_end(dir_id)
                return dict(cached[2])
        async with self._get_dir_lock(dir_id):
            return dict(await self._get_children_locked(dir_id, bypass_cache=bypass_cache))

    async def _get_children_locked(self, dir_id: str, bypass_cache: bool = False) -> dict[str, dict[str, Any]]:
        dir_id = str(dir_id)
        if not bypass_cache:
            cached = self._dir_cache.get(dir_id)
            if cached and (time.monotonic() - cached[0]) < self.cache_ttl:
                self._dir_cache.move_to_end(dir_id)
                return cached[2]
        gen_before = self._dir_gen.get(dir_id, 0)
        res = await self.client.list_dir(dir_id)
        mapping = self._build_mapping(dir_id, res)
        if self._dir_gen.get(dir_id, 0) == gen_before:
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
            url = await self.client.get_download_url(fid)
            self._dl_cache[fid] = (time.monotonic(), url)
            self._dl_cache.move_to_end(fid)
            while len(self._dl_cache) > MAX_DL_CACHE:
                self._dl_cache.popitem(last=False)
            return url

    def _build_propfind_xml(self, entries: list[tuple[str, dict[str, Any]]]) -> bytes:
        multistatus = ET.Element(f"{{{DAV_NS}}}multistatus")
        for href_path, item in entries:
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

        xml_bytes = self._build_propfind_xml(entries)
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
        if is_internal_temp(name) or is_escaped_4444(name):
            return web.Response(status=403)
        parent_id = await self._resolve_parent_locked(parts)
        if parent_id is None:
            return web.Response(status=409)
        async with self._get_dir_lock(parent_id):
            children = await self._get_children_locked(parent_id, bypass_cache=False)
            if self._find_conflict(children, name) is not None:
                return web.Response(status=405)
            remote_name: Optional[str] = None
            try:
                new_id = await self.client.create_dir(parent_id, name)
            except WoCloudAPIError as e:
                if e.code == "4444":
                    new_id = ""
                    for attempt in range(10):
                        cand = encode_4444(name, attempt)
                        if cand is None:
                            raise
                        try:
                            new_id = await self.client.create_dir(parent_id, cand)
                            remote_name = cand
                            log.info("Bypassed WoCloud 4444 dir check via %s for %r", cand, name)
                            break
                        except WoCloudAPIError as e2:
                            if e2.code == "4444":
                                continue
                            if e2.code == "130012":
                                children = await self._get_children_locked(parent_id, bypass_cache=True)
                                if self._find_conflict(children, name) is not None:
                                    return web.Response(status=405)
                            raise
                    if not new_id:
                        raise
                elif e.code == "130012":
                    children = await self._get_children_locked(parent_id, bypass_cache=True)
                    if self._find_conflict(children, name) is not None:
                        return web.Response(status=405)
                    raise
                else:
                    raise
            ts = now_utc8_str()
            entry: dict[str, Any] = {"id": new_id, "name": name, "type": 0, "size": 0, "modifyTime": ts, "createTime": ts}
            if remote_name is not None:
                entry["_remote_name"] = remote_name
            self._cache_upsert_locked(parent_id, name, entry)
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

    async def _atomic_replace_file_locked(
        self,
        parent_id: str,
        tmp_item: dict[str, Any],
        name: str,
        cur: Optional[dict[str, Any]],
    ) -> Optional[str]:
        """Replace `cur` with `tmp_item` without deleting `cur` prior to committing `tmp_item`."""
        tmp_id = str(tmp_item["id"])
        if cur is not None and not cur.get("_zero"):
            cur_id = str(cur["id"])
            cur_remote = str(cur.get("_remote_name") or cur.get("name") or name)
            bak_name = f".wcbak-{uuid.uuid4().hex[:12]}"
            await self._rename_with_retry(cur_id, bak_name, is_dir=False)
            try:
                remote_name = await self._rename_target_with_4444(tmp_id, name, is_dir=False)
            except Exception:
                try:
                    await self._rename_with_retry(cur_id, cur_remote, is_dir=False)
                except Exception:
                    log.error("Failed to roll back backup %s -> %s", bak_name, cur_remote)
                raise
            try:
                await self.client.delete_items(file_ids=[cur_id])
            except Exception as e:
                log.warning("New file %s committed, but failed to delete old %s: %s", name, bak_name, e)
            if cur.get("fid"):
                self._dl_cache.pop(str(cur["fid"]), None)
            return remote_name
        return await self._rename_target_with_4444(tmp_id, name, is_dir=False)

    async def handle_put(self, request: web.Request) -> web.Response:
        if "Content-Range" in request.headers:
            return web.Response(status=501)
        parts = split_raw_path(request.rel_url.raw_path)
        if not parts:
            return web.Response(status=405)
        name = parts[-1]
        validate_remote_name(name)
        if is_internal_temp(name) or is_escaped_4444(name):
            return web.Response(status=403)
        parent_id, pre_existing = await self.resolve(parts)
        if parent_id is None:
            return web.Response(status=409)
        if pre_existing is not None and pre_existing.get("type") == 0:
            return web.Response(status=409)

        tmp_fd, tmp_name = tempfile.mkstemp(dir=self.tmp_dir, prefix="put_")
        tmp_path = Path(tmp_name)
        self._active_tmps.add(tmp_path)
        try:
            with os.fdopen(tmp_fd, "wb") as f:
                async for chunk in request.content.iter_chunked(1024 * 1024):
                    await asyncio.to_thread(f.write, chunk)
            total = tmp_path.stat().st_size

            if total == 0:
                async with self._get_dir_lock(parent_id):
                    children = await self._get_children_locked(parent_id, bypass_cache=False)
                    cur = self._find_conflict(children, name)
                    if cur is not None and cur.get("type") == 0:
                        return web.Response(status=409)
                    ts_ms = int(time.time() * 1000)
                    if cur is not None and not cur.get("_zero"):
                        # Keep existing remote file via .wcbak-* until zero marker is durably saved
                        cur_id = str(cur["id"])
                        cur_name = str(cur.get("name") or name)
                        cur_remote = str(cur.get("_remote_name") or cur_name)
                        bak_name = f".wcbak-{uuid.uuid4().hex[:12]}"
                        await self._rename_with_retry(cur_id, bak_name, is_dir=False)
                        try:
                            self._set_zero(parent_id, name, ts_ms)
                        except Exception:
                            try:
                                await self._rename_with_retry(cur_id, cur_remote, is_dir=False)
                            except Exception:
                                log.error("Failed to roll back backup %s -> %s", bak_name, cur_remote)
                            raise
                        try:
                            await self.client.delete_items(file_ids=[cur_id])
                        except Exception as e:
                            log.warning("Zero file %s persisted, but failed to delete old %s: %s", name, bak_name, e)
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
                    return web.Response(status=201 if cur is None else 204)

            # Upload outside dir lock using a short collision-free temp remote name
            tmp_remote = f".wctmp-{uuid.uuid4().hex[:12]}"
            upload_res = await self.client.upload_file(tmp_path, parent_id, remote_name=tmp_remote)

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
                        return web.Response(status=409)

                    remote_name: Optional[str] = None
                    try:
                        remote_name = await self._atomic_replace_file_locked(parent_id, tmp_item, name, cur)
                    except WoCloudAPIError as e:
                        if e.code == "130012" and (cur is None or cur.get("_zero")):
                            # Stale cache missed an external file; refresh and re-try atomic swap
                            children = await self._get_children_locked(parent_id, bypass_cache=True)
                            cur = self._find_conflict(children, name)
                            if cur is not None and cur.get("type") == 0:
                                await self.client.delete_items(file_ids=[str(tmp_item["id"])])
                                return web.Response(status=409)
                            remote_name = await self._atomic_replace_file_locked(parent_id, tmp_item, name, cur)
                        else:
                            raise
                    committed_ok = True

                    if cur is not None and cur.get("name") and cur["name"] != name:
                        self._cache_remove_locked(parent_id, str(cur["name"]))
                    zero_to_pop: Optional[str] = None
                    if cur is not None and cur.get("_zero"):
                        zero_to_pop = str(cur["name"])
                    elif self._has_zero(parent_id, name):
                        zero_to_pop = name
                    if zero_to_pop is not None:
                        try:
                            self._pop_zero(parent_id, zero_to_pop)
                        except Exception as e:
                            log.warning("File %s committed, but failed to prune zero marker %s: %s", name, zero_to_pop, e)

                    committed = dict(tmp_item)
                    committed["name"] = name
                    if remote_name is not None:
                        committed["_remote_name"] = remote_name
                    else:
                        committed.pop("_remote_name", None)
                    committed["size"] = total
                    committed["type"] = 1
                    committed.setdefault("modifyTime", now_utc8_str())
                    committed.setdefault("createTime", committed["modifyTime"])
                    self._cache_upsert_locked(parent_id, name, committed)
                    return web.Response(status=201 if cur is None else 204)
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
                            except Exception as del_err:
                                log.warning("Failed to clean up remote temp %s: %s", tmp_remote, del_err)
                    raise
        finally:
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
                self._cache_remove_locked(parent_id, name)
                self._evict_subtree(str(item["id"]))
            else:
                await self.client.delete_items(file_ids=[str(item["id"])])
                self._cache_remove_locked(parent_id, name)
                if item.get("fid"):
                    self._dl_cache.pop(str(item["fid"]), None)
        return web.Response(status=204)

    async def handle_move(self, request: web.Request) -> web.Response:
        src_parts = split_raw_path(request.rel_url.raw_path)
        dest_header = request.headers.get("Destination", "")
        if not src_parts or not dest_header:
            return web.Response(status=400)
        dest_url = urllib.parse.urlsplit(dest_header)
        if dest_url.netloc and request.host and dest_url.netloc != request.host:
            return web.Response(status=502)
        dst_parts = split_raw_path(dest_url.path)
        if not dst_parts:
            return web.Response(status=403)

        src_name = src_parts[-1]
        dst_name = dst_parts[-1]
        validate_remote_name(dst_name)
        if is_internal_temp(src_name) or is_internal_temp(dst_name) or is_escaped_4444(dst_name):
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
                    src_remote = str(src_item.get("_remote_name") or src_name)
                    new_remote: Optional[str] = src_item.get("_remote_name")
                    if src_parent_id != dst_parent_id:
                        renamed_to_tmp = False
                        moved_to_dst = False
                        dst_src_conflict = self._find_conflict(dst_children, src_name) if src_name != dst_name else None
                        remote_conflict = (
                            any(
                                str(v.get("_remote_name") or v.get("name")).casefold() == src_remote.casefold()
                                and v is not bak_item
                                for v in dst_children.values()
                            )
                            if src_remote != src_name
                            else False
                        )
                        if (dst_src_conflict is not None and dst_src_conflict is not bak_item) or remote_conflict:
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
                                new_remote = await self._rename_target_with_4444(item_id, dst_name, is_dir=is_dir)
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
                                    await self.client.rename_item(item_id, src_remote, is_dir=is_dir)
                                except Exception:
                                    log.warning("Failed to roll back temp rename for %s", item_id)
                            raise
                    elif src_name != dst_name:
                        try:
                            new_remote = await self._rename_target_with_4444(item_id, dst_name, is_dir=is_dir)
                        except WoCloudAPIError as e:
                            if e.code == "130012":
                                self.invalidate_dir(dst_parent_id)
                            raise

                    moved_item = dict(src_item)
                    moved_item["name"] = dst_name
                    if new_remote is not None:
                        moved_item["_remote_name"] = new_remote
                    else:
                        moved_item.pop("_remote_name", None)
            except Exception:
                if bak_item is not None and bak_name is not None:
                    bak_restore = str(bak_item.get("_remote_name") or bak_item.get("name") or dst_name)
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

            if bak_item is not None:
                try:
                    await self._delete_item(dst_parent_id, bak_item)
                except Exception as e:
                    log.warning("Move committed, but failed to delete old %s: %s", bak_name, e)

            self._cache_remove_locked(src_parent_id, src_name)
            if dst_existing is not None and dst_existing.get("name") and dst_existing["name"] != dst_name:
                self._cache_remove_locked(dst_parent_id, str(dst_existing["name"]))
            self._cache_upsert_locked(dst_parent_id, dst_name, moved_item)

            return web.Response(status=204 if (dst_existing or is_self_rename) else 201)

    async def dispatch(self, request: web.Request) -> web.StreamResponse:
        m = request.method.upper()
        try:
            if m == "OPTIONS":
                return await self.handle_options(request)
            if m == "PROPFIND":
                return await self.handle_propfind(request)
            if m in ("GET", "HEAD"):
                return await self.handle_get_head(request)
            if m == "MKCOL":
                return await self.handle_mkcol(request)
            if m == "PUT":
                return await self.handle_put(request)
            if m == "DELETE":
                return await self.handle_delete(request)
            if m == "MOVE":
                return await self.handle_move(request)
            return web.Response(status=405)
        except ValueError as e:
            return web.Response(status=400, text=str(e))
        except WoCloudAPIError as e:
            log.warning("Upstream API error on %s %s: %s", m, request.path, e)
            return web.Response(status=e.http_status, text=str(e))
        except Exception:
            log.exception("WebDAV error on %s %s", m, request.path)
            return web.Response(status=502, text="upstream error")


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


def unescape_dir(root_dir: Path) -> int:
    """Restore any offline .wc4a* / .wc4b* files/directories back to their decoded names."""
    count = 0
    for dirpath, dirnames, filenames in os.walk(root_dir, topdown=False):
        base = Path(dirpath)
        for name in filenames + dirnames:
            decoded = decode_4444(name)
            if decoded is not None:
                src = base / name
                dst = base / decoded
                if dst.exists():
                    raise FileExistsError(f"Cannot unescape {src} -> {dst}: destination already exists")
                src.rename(dst)
                count += 1
    return count


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--unescape-dir":
        restored = unescape_dir(Path(sys.argv[2]))
        print(f"Restored {restored} escaped entry(s).")
    else:
        asyncio.run(main())
