import asyncio
import contextlib
from datetime import datetime, timedelta, timezone
import email.utils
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

from wocloud import WoCloudClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("wocloud-webdav")

DAV_NS = "DAV:"
ET.register_namespace("D", DAV_NS)
ROOT_MTIME_MS = 1700000000000


def http_date(ts_ms: Any) -> str:
    if isinstance(ts_ms, str) and len(ts_ms) == 14 and ts_ms.isdigit():
        dt = datetime.strptime(ts_ms, "%Y%m%d%H%M%S").replace(tzinfo=timezone(timedelta(hours=8))).astimezone(timezone.utc)
        return email.utils.format_datetime(dt, usegmt=True)
    try:
        sec = float(ts_ms) / 1000.0 if float(ts_ms) > 1e11 else float(ts_ms)
    except Exception:
        sec = ROOT_MTIME_MS / 1000.0
    return email.utils.formatdate(sec, usegmt=True)


def split_raw_path(raw_path: str) -> list[str]:
    clean = raw_path.split("?", 1)[0]
    out = []
    for seg in clean.split("/"):
        if not seg:
            continue
        decoded = urllib.parse.unquote(seg)
        if "\x00" in decoded or "/" in decoded or decoded == "..":
            raise ValueError("Invalid path segment")
        if decoded == ".":
            continue
        out.append(decoded)
    return out


class WoCloudWebDAV:
    def __init__(
        self,
        client: WoCloudClient,
        tmp_dir: Path,
        zero_path: Path,
        root_dir_id: str = "0",
        cache_ttl: float = 15.0,
    ):
        self.client = client
        self.tmp_dir = tmp_dir
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        for stale in self.tmp_dir.glob("put_*"):
            stale.unlink(missing_ok=True)
        self.zero_path = zero_path
        self.root_dir_id = root_dir_id
        self.cache_ttl = cache_ttl
        # dir_id -> (timestamp, generation, dict[name, item])
        self._dir_cache: dict[str, tuple[float, int, dict[str, dict[str, Any]]]] = {}
        self._dir_gen: dict[str, int] = {}
        # (parent_id, name) -> mtime_ms
        self._zero_files: dict[tuple[str, str], int] = {}
        self._dl_cache: dict[str, tuple[float, str]] = {}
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
                self._zero_files[(str(item["pid"]), str(item["name"]))] = int(item["ts"])
        except Exception as e:
            log.warning("Failed to load zero_files: %s", e)

    def _save_zero_files(self) -> None:
        self.zero_path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(
            [{"pid": pid, "name": name, "ts": ts} for (pid, name), ts in self._zero_files.items()],
            ensure_ascii=False,
        )
        fd, tmp_name = tempfile.mkstemp(dir=self.zero_path.parent, prefix=".zero.")
        tmp_p = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(payload)
            tmp_p.replace(self.zero_path)
        except Exception as e:
            tmp_p.unlink(missing_ok=True)
            log.warning("Failed to save zero_files: %s", e)

    def cleanup_tmps(self) -> None:
        for p in list(self._active_tmps):
            try:
                p.unlink(missing_ok=True)
            except Exception:
                pass
        self._active_tmps.clear()

    def _get_dir_lock(self, dir_id: str) -> asyncio.Lock:
        dir_id = str(dir_id)
        if dir_id not in self._dir_locks:
            self._dir_locks[dir_id] = asyncio.Lock()
        return self._dir_locks[dir_id]

    def _get_dl_lock(self, fid: str) -> asyncio.Lock:
        if fid not in self._dl_locks:
            self._dl_locks[fid] = asyncio.Lock()
        return self._dl_locks[fid]

    def invalidate_dir(self, dir_id: str) -> None:
        dir_id = str(dir_id)
        self._dir_gen[dir_id] = self._dir_gen.get(dir_id, 0) + 1
        self._dir_cache.pop(dir_id, None)

    def _evict_subtree(self, dir_id: str, _save: bool = True) -> bool:
        dir_id = str(dir_id)
        cached = self._dir_cache.pop(dir_id, None)
        self._dir_gen[dir_id] = self._dir_gen.get(dir_id, 0) + 1
        removed_zero = [k for k in self._zero_files if k[0] == dir_id]
        for k in removed_zero:
            self._zero_files.pop(k, None)
        changed = bool(removed_zero)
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
            self._zero_files.pop((parent_id, item["name"]), None)
            self._save_zero_files()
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
        except Exception:
            await asyncio.sleep(0.5)
            await self.client.rename_item(item_id, new_name, is_dir=is_dir)

    def _build_mapping(self, dir_id: str, res: dict[str, Any]) -> dict[str, dict[str, Any]]:
        mapping: dict[str, dict[str, Any]] = {}
        for d in res.get("dirs", []):
            d_copy = dict(d)
            d_copy["type"] = 0
            mapping[d_copy["name"]] = d_copy
        for item in res.get("files", []):
            name = item["name"]
            if name in mapping and mapping[name].get("type") != item.get("type"):
                log.warning("Name collision in dir %s: %s", dir_id, name)
            mapping[name] = item
        for (pid, name), ts_ms in list(self._zero_files.items()):
            if pid == dir_id and name not in mapping:
                mapping[name] = {
                    "id": f"zero:{pid}:{name}",
                    "fid": "",
                    "name": name,
                    "size": 0,
                    "type": 1,
                    "modifyTime": ts_ms,
                    "createTime": ts_ms,
                    "_zero": True,
                }
        return mapping

    async def get_children(self, dir_id: str, bypass_cache: bool = False) -> dict[str, dict[str, Any]]:
        dir_id = str(dir_id)
        if not bypass_cache:
            cached = self._dir_cache.get(dir_id)
            if cached and (time.monotonic() - cached[0]) < self.cache_ttl:
                return cached[2]
        async with self._get_dir_lock(dir_id):
            return await self._get_children_locked(dir_id, bypass_cache=bypass_cache)

    async def _get_children_locked(self, dir_id: str, bypass_cache: bool = False) -> dict[str, dict[str, Any]]:
        dir_id = str(dir_id)
        if not bypass_cache:
            cached = self._dir_cache.get(dir_id)
            if cached and (time.monotonic() - cached[0]) < self.cache_ttl:
                return cached[2]
        gen_before = self._dir_gen.get(dir_id, 0)
        res = await self.client.list_dir(dir_id)
        mapping = self._build_mapping(dir_id, res)
        if self._dir_gen.get(dir_id, 0) == gen_before:
            self._dir_cache[dir_id] = (time.monotonic(), gen_before, mapping)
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

    async def get_download_url_cached(self, fid: str, failed_url: Optional[str] = None) -> str:
        now = time.monotonic()
        cached = self._dl_cache.get(fid)
        if cached and (now - cached[0]) < 300 and cached[1] != failed_url:
            return cached[1]
        async with self._get_dl_lock(fid):
            cached = self._dl_cache.get(fid)
            if cached and (time.monotonic() - cached[0]) < 300 and cached[1] != failed_url:
                return cached[1]
            url = await self.client.get_download_url(fid)
            self._dl_cache[fid] = (time.monotonic(), url)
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
            etag.text = f'"{item.get("id", "0")}:{item.get("size", 0)}:{mtime}"'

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
        depth = request.headers.get("Depth", "0").lower()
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
        _, item = await self.resolve(parts)
        if item is None:
            return web.Response(status=404)
        if item.get("type") == 0:
            return web.Response(status=200, content_type="text/plain")

        size = int(item.get("size", 0))
        lastmod = http_date(item.get("modifyTime") or item.get("createTime"))
        if item.get("_zero") or size == 0:
            return web.Response(
                status=200,
                body=b"",
                headers={
                    "Accept-Ranges": "bytes",
                    "Last-Modified": lastmod,
                },
            )

        if request.method == "HEAD":
            return web.Response(
                status=200,
                headers={
                    "Content-Length": str(size),
                    "Accept-Ranges": "bytes",
                    "Last-Modified": lastmod,
                },
            )

        fid = item["fid"]
        dl_headers = {"Accept-Encoding": "identity"}
        if "Range" in request.headers:
            dl_headers["Range"] = request.headers["Range"]

        s = await self.client.http()
        url = await self.get_download_url_cached(fid)
        for attempt in range(2):
            async with s.get(url, headers=dl_headers) as upstream:
                if upstream.status in (401, 403) and attempt == 0:
                    url = await self.get_download_url_cached(fid, failed_url=url)
                    continue
                if upstream.status == 404:
                    self._dl_cache.pop(fid, None)
                if upstream.status not in (200, 206):
                    fwd = {}
                    for h in ("Content-Range", "Retry-After"):
                        if h in upstream.headers:
                            fwd[h] = upstream.headers[h]
                    return web.Response(status=upstream.status, headers=fwd)
                resp_headers = {"Accept-Ranges": "bytes", "Last-Modified": lastmod}
                if "Content-Type" in upstream.headers:
                    resp_headers["Content-Type"] = upstream.headers["Content-Type"]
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
        return web.Response(status=502)

    async def handle_mkcol(self, request: web.Request) -> web.Response:
        if request.can_read_body:
            body = await request.read()
            if body:
                return web.Response(status=415)
        parts = split_raw_path(request.rel_url.raw_path)
        if not parts:
            return web.Response(status=405)
        parent_id, _ = await self.resolve(parts)
        if parent_id is None:
            return web.Response(status=409)
        async with self._get_dir_lock(parent_id):
            children = await self._get_children_locked(parent_id, bypass_cache=True)
            if parts[-1] in children:
                return web.Response(status=405)
            try:
                await self.client.create_dir(parent_id, parts[-1])
            finally:
                self.invalidate_dir(parent_id)
        return web.Response(status=201)

    async def handle_put(self, request: web.Request) -> web.Response:
        if "Content-Range" in request.headers:
            return web.Response(status=501)
        parts = split_raw_path(request.rel_url.raw_path)
        if not parts:
            return web.Response(status=405)
        parent_id, pre_existing = await self.resolve(parts)
        if parent_id is None:
            return web.Response(status=409)
        if pre_existing is not None and pre_existing.get("type") == 0:
            return web.Response(status=409)

        name = parts[-1]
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
                    try:
                        children = await self._get_children_locked(parent_id, bypass_cache=True)
                        cur = children.get(name)
                        if cur is not None and cur.get("type") == 0:
                            return web.Response(status=409)
                        if cur is not None and not cur.get("_zero"):
                            await self._delete_item(parent_id, cur)
                        self._zero_files[(parent_id, name)] = int(time.time() * 1000)
                        self._save_zero_files()
                        return web.Response(status=201 if cur is None else 204)
                    finally:
                        self.invalidate_dir(parent_id)

            # Upload outside dir lock using a short collision-free temp remote name
            tmp_remote = f".wctmp-{uuid.uuid4().hex[:12]}"
            await self.client.upload_file(tmp_path, parent_id, remote_name=tmp_remote)

            async with self._get_dir_lock(parent_id):
                deleted_old = False
                tmp_item = None
                try:
                    children = await self._get_children_locked(parent_id, bypass_cache=True)
                    tmp_item = children.get(tmp_remote)
                    if tmp_item is None:
                        raise RuntimeError("Uploaded temp file not found in listing")
                    cur = children.get(name)
                    if cur is not None and cur.get("type") == 0:
                        await self.client.delete_items(file_ids=[str(tmp_item["id"])])
                        return web.Response(status=409)
                    if cur is not None and not cur.get("_zero"):
                        await self._delete_item(parent_id, cur)
                        deleted_old = True
                    await self._rename_with_retry(str(tmp_item["id"]), name, is_dir=False)
                    if (parent_id, name) in self._zero_files:
                        self._zero_files.pop((parent_id, name), None)
                        self._save_zero_files()
                    return web.Response(status=201 if cur is None else 204)
                except Exception:
                    if tmp_item is not None and not deleted_old:
                        try:
                            await self.client.delete_items(file_ids=[str(tmp_item["id"])])
                        except Exception:
                            log.warning("Failed to clean up remote temp %s", tmp_remote)
                    elif deleted_old:
                        log.error("Old file %s deleted but rename of %s failed", name, tmp_remote)
                    raise
                finally:
                    self.invalidate_dir(parent_id)
        finally:
            self._active_tmps.discard(tmp_path)
            tmp_path.unlink(missing_ok=True)

    async def handle_delete(self, request: web.Request) -> web.Response:
        parts = split_raw_path(request.rel_url.raw_path)
        if not parts:
            return web.Response(status=403)
        parent_id, _ = await self.resolve(parts)
        if parent_id is None:
            return web.Response(status=404)
        async with self._get_dir_lock(parent_id):
            try:
                children = await self._get_children_locked(parent_id, bypass_cache=True)
                item = children.get(parts[-1])
                if item is None:
                    return web.Response(status=404)
                await self._delete_item(parent_id, item)
            finally:
                self.invalidate_dir(parent_id)
        return web.Response(status=204)

    async def handle_move(self, request: web.Request) -> web.Response:
        src_parts = split_raw_path(request.rel_url.raw_path)
        dest_header = request.headers.get("Destination", "")
        if not src_parts or not dest_header:
            return web.Response(status=400)
        dest_url = urllib.parse.urlsplit(dest_header)
        dst_parts = split_raw_path(dest_url.path)
        if not dst_parts:
            return web.Response(status=403)

        if src_parts == dst_parts:
            return web.Response(status=204)
        if len(dst_parts) > len(src_parts) and dst_parts[: len(src_parts)] == src_parts:
            return web.Response(status=403)
        if len(src_parts) > len(dst_parts) and src_parts[: len(dst_parts)] == dst_parts:
            return web.Response(status=403)

        src_parent_id, _ = await self.resolve(src_parts)
        if src_parent_id is None:
            return web.Response(status=404)

        dst_parent_id, _ = await self.resolve(dst_parts)
        if dst_parent_id is None:
            return web.Response(status=409)

        overwrite = request.headers.get("Overwrite", "T").upper() != "F"
        lock_ids = sorted({str(src_parent_id), str(dst_parent_id)})

        async with contextlib.AsyncExitStack() as stack:
            for lid in lock_ids:
                await stack.enter_async_context(self._get_dir_lock(lid))
            try:
                src_children = await self._get_children_locked(src_parent_id, bypass_cache=True)
                src_item = src_children.get(src_parts[-1])
                if src_item is None:
                    return web.Response(status=404)

                dst_children = (
                    src_children
                    if dst_parent_id == src_parent_id
                    else await self._get_children_locked(dst_parent_id, bypass_cache=True)
                )
                dst_existing = dst_children.get(dst_parts[-1])
                if dst_existing is not None and not overwrite:
                    return web.Response(status=412)

                if dst_existing is not None:
                    await self._delete_item(dst_parent_id, dst_existing)

                is_dir = src_item.get("type") == 0
                src_name = src_parts[-1]
                dst_name = dst_parts[-1]

                if src_item.get("_zero"):
                    ts = self._zero_files.pop((src_parent_id, src_name), int(time.time() * 1000))
                    self._zero_files[(dst_parent_id, dst_name)] = ts
                    self._save_zero_files()
                else:
                    item_id = str(src_item["id"])
                    if src_parent_id != dst_parent_id:
                        renamed_to_tmp = False
                        if src_name != dst_name and src_name in dst_children:
                            tmp_name = f".wcmv-{uuid.uuid4().hex[:12]}"
                            await self.client.rename_item(item_id, tmp_name, is_dir=is_dir)
                            renamed_to_tmp = True
                        try:
                            await self.client.move_items(
                                dst_parent_id,
                                file_ids=[] if is_dir else [item_id],
                                dir_ids=[item_id] if is_dir else [],
                            )
                        except Exception:
                            if renamed_to_tmp:
                                try:
                                    await self.client.rename_item(item_id, src_name, is_dir=is_dir)
                                except Exception:
                                    log.warning("Failed to roll back temp rename for %s", item_id)
                            raise
                        if src_name != dst_name:
                            await self._rename_with_retry(item_id, dst_name, is_dir=is_dir)
                    elif src_name != dst_name:
                        await self._rename_with_retry(item_id, dst_name, is_dir=is_dir)
                return web.Response(status=204 if dst_existing else 201)
            finally:
                self.invalidate_dir(src_parent_id)
                self.invalidate_dir(dst_parent_id)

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
        except Exception:
            log.exception("WebDAV error on %s %s", m, request.path)
            return web.Response(status=502, text="upstream error")


async def main() -> None:
    host = os.environ.get("WOCLOUD_DAV_HOST", "127.0.0.1")
    port = int(os.environ.get("WOCLOUD_DAV_PORT", "18080"))
    base_dir = Path(os.environ.get("WOCLOUD_STATE_DIR", str(Path.home() / "wocloud-webdav")))
    tmp_dir = Path(os.environ.get("WOCLOUD_DAV_TMPDIR", str(base_dir / "tmp")))
    zero_path = base_dir / "zero_files.json"

    client = WoCloudClient()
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
    log.info("WoCloud WebDAV listening on http://%s:%d (tmp=%s)", host, port, tmp_dir)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)

    try:
        await stop_event.wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
