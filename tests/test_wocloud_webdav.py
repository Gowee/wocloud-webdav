import asyncio
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import aiohttp
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, TestClient, TestServer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import wocloud  # noqa: E402
from webdav_server import WoCloudWebDAV  # noqa: E402
from wocloud import WoCloudAPIError, WoCloudClient  # noqa: E402


class FakeWoCloudClient:
    def __init__(self, *, return_upload_item: bool = False, fail_rename_to: set[str] | None = None):
        self.return_upload_item = return_upload_item
        self.fail_rename_to = fail_rename_to or set()
        self.next_id = 100
        self.dirs: dict[str, dict[str, dict]] = {"0": {}}
        self.contents: dict[str, bytes] = {}
        self.recycle: dict[str, dict] = {}
        self.purged_ids: list[str] = []
        self.list_dir_calls = 0
        self.find_recent_calls = 0
        self.rename_calls: list[tuple[str, str, bool]] = []
        self.delete_calls: list[tuple[list[str], list[str]]] = []
        self.injected_external: dict[str, dict[str, dict]] = {}

    def _alloc_id(self) -> str:
        self.next_id += 1
        return str(self.next_id)

    def _find_by_id(self, item_id: str) -> tuple[str, str, dict] | None:
        for pid, children in self.dirs.items():
            for name, item in children.items():
                if str(item["id"]) == str(item_id):
                    return pid, name, item
        return None

    async def list_dir(self, dir_id: str = "0", space_type: str = "0") -> dict:
        self.list_dir_calls += 1
        dir_id = str(dir_id)
        if dir_id in self.injected_external:
            self.dirs.setdefault(dir_id, {}).update(self.injected_external.pop(dir_id))
        dirs, files = [], []
        for item in self.dirs.get(dir_id, {}).values():
            if item.get("type") == 0:
                dirs.append(dict(item))
            else:
                files.append(dict(item))
        return {"dirs": dirs, "files": files}

    async def find_recent_item(self, dir_id: str, name: str, page_size: int = 50, space_type: str = "0"):
        self.find_recent_calls += 1
        item = self.dirs.get(str(dir_id), {}).get(name)
        return dict(item) if item else None

    async def create_dir(self, parent_id: str, name: str, space_type: str = "0") -> str:
        if "ucCI_a".casefold() in name.casefold() or "uccirseh_n".casefold() in name.casefold():
            raise WoCloudAPIError("CreateDirectory", "4444", "sensitive", 400)
        parent_id = str(parent_id)
        bucket = self.dirs.setdefault(parent_id, {})
        # Live CreateDirectory is case-sensitive and returns 130007 on exact-case match
        if name in bucket:
            raise WoCloudAPIError("CreateDirectory", "130007", "exists", 409)
        nid = self._alloc_id()
        bucket[name] = {"id": nid, "name": name, "type": 0, "size": 0, "modifyTime": "20261229120000"}
        self.dirs[nid] = {}
        return nid

    async def upload_file(self, local_path: Path, directory_id: str, remote_name: str | None = None, space_type: str = "0") -> dict:
        name = remote_name or local_path.name
        data = local_path.read_bytes()
        directory_id = str(directory_id)
        bucket = self.dirs.setdefault(directory_id, {})
        existing_key = None
        for existing in bucket:
            if existing.casefold() == name.casefold():
                existing_key = existing
                break
        if existing_key is not None:
            # Real upload2C versions/overwrites existing files in place and bypasses 4444
            item = bucket[existing_key]
            nid = self._alloc_id()
            old_fid = item["fid"]
            new_fid = f"fid-{nid}"
            item["fid"] = new_fid
            item["size"] = len(data)
            item["modifyTime"] = "20261229120001"
            item["fileVersion"] = str(int(item.get("fileVersion", "1")) + 1)
            self.contents.pop(old_fid, None)
            self.contents[new_fid] = data
        else:
            nid = self._alloc_id()
            item = {
                "id": nid,
                "fid": f"fid-{nid}",
                "name": name,
                "size": len(data),
                "type": 1,
                "fileVersion": "1",
                "modifyTime": "20261229120000",
                "createTime": "20261229120000",
            }
            bucket[name] = item
            self.contents[f"fid-{nid}"] = data
        res = {"code": "0000"}
        if self.return_upload_item:
            res["_item"] = dict(item)
        return res

    async def rename_item(self, item_id: str, new_name: str, is_dir: bool, space_type: str = "0") -> dict:
        self.rename_calls.append((str(item_id), new_name, is_dir))
        if new_name in self.fail_rename_to:
            raise WoCloudAPIError("RenameFileOrDirectory", "1009", "rejected", 400)
        if "ucCI_a".casefold() in new_name.casefold() or "uccirseh_n".casefold() in new_name.casefold():
            raise WoCloudAPIError("RenameFileOrDirectory", "4444", "sensitive", 400)
        found = self._find_by_id(item_id)
        if not found:
            raise WoCloudAPIError("RenameFileOrDirectory", "404", "missing", 404)
        pid, old_name, item = found
        bucket = self.dirs[pid]
        for existing in bucket:
            if existing != old_name and existing.casefold() == new_name.casefold():
                raise WoCloudAPIError("RenameFileOrDirectory", "130012", "conflict", 409)
        del bucket[old_name]
        item["name"] = new_name
        bucket[new_name] = item
        return {"RSP": {"RSP_CODE": "0000"}}

    async def delete_items(self, file_ids=None, dir_ids=None, space_type: str = "0") -> dict:
        file_ids = [str(x) for x in (file_ids or [])]
        dir_ids = [str(x) for x in (dir_ids or [])]
        self.delete_calls.append((file_ids, dir_ids))
        for iid in file_ids + dir_ids:
            found = self._find_by_id(iid)
            if found:
                pid, name, item = found
                del self.dirs[pid][name]
                self.recycle[iid] = dict(item)
        return {"meta": {"code": "200"}}

    async def purge_recycle_items(self, item_ids: set[str]) -> int:
        purged = 0
        for iid in list(item_ids):
            if str(iid) in self.recycle:
                self.recycle.pop(str(iid), None)
                self.purged_ids.append(str(iid))
                purged += 1
        return purged

    async def get_item_detail(self, item_id: str, is_dir: bool = False) -> dict | None:
        found = self._find_by_id(item_id)
        return dict(found[2]) if found else None

    async def get_storage_info(self) -> dict:
        used = sum(len(v) for v in self.contents.values())
        return {"usedSpace": used, "allSpace": 10 * 1024 * 1024 * 1024}

    async def move_items(self, target_dir_id: str, file_ids=None, dir_ids=None, space_type: str = "0") -> dict:
        target_dir_id = str(target_dir_id)
        for iid in [str(x) for x in (file_ids or []) + (dir_ids or [])]:
            found = self._find_by_id(iid)
            if not found:
                raise RuntimeError("missing item to move")
            src_pid, name, item = found
            dst_bucket = self.dirs.setdefault(target_dir_id, {})
            for existing in dst_bucket:
                if existing.casefold() == name.casefold():
                    raise RuntimeError("collision in move_items")
            del self.dirs[src_pid][name]
            dst_bucket[name] = item
        return {"meta": {"code": "200"}}

    async def get_download_url(self, fid: str, space_type: str = "0") -> str:
        return f"http://dl.local/{fid}"

    async def download_http(self):
        raise RuntimeError("not used in unit mock unless patched")


class WebDAVTests(AioHTTPTestCase):
    async def get_application(self) -> web.Application:
        self.tmpdir_obj = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmpdir_obj.name)
        self.fake = FakeWoCloudClient(return_upload_item=False)
        self.dav = WoCloudWebDAV(
            self.fake,  # type: ignore[arg-type]
            tmp_dir=self.state_dir / "tmp",
            zero_path=self.state_dir / "zero_files.json",
            cache_ttl=60.0,
        )
        app = web.Application(client_max_size=0)
        app.router.add_route("*", "/{tail:.*}", self.dav.dispatch)
        return app

    async def asyncTearDown(self) -> None:
        await super().asyncTearDown()
        self.tmpdir_obj.cleanup()

    async def test_put_updates_cache_in_place_and_hides_temps(self):
        # Prime root listing (1 call)
        r = await self.client.request("PROPFIND", "/", headers={"Depth": "1"})
        self.assertEqual(r.status, 207)
        calls_before = self.fake.list_dir_calls

        # Put 3 files -> should use find_recent_item (or _item), 0 extra full list_dir calls
        for i in range(3):
            resp = await self.client.put(f"/file-{i}.txt", data=f"hello-{i}".encode())
            self.assertEqual(resp.status, 201)

        # Follow-up PROPFIND should hit in-place updated cache (still 0 extra list_dir calls!)
        r2 = await self.client.request("PROPFIND", "/", headers={"Depth": "1"})
        self.assertEqual(r2.status, 207)
        body = await r2.text()
        for i in range(3):
            self.assertIn(f"file-{i}.txt", body)
        self.assertNotIn(".wctmp-", body)
        self.assertNotIn(".wcbak-", body)
        self.assertEqual(self.fake.list_dir_calls, calls_before)
        self.assertEqual(self.fake.find_recent_calls, 3)

    async def test_put_overwrite_atomic_rollback_preserves_old_file(self):
        resp = await self.client.put("/doc.bin", data=b"original-content")
        self.assertEqual(resp.status, 201)
        orig_id = self.fake.dirs["0"]["doc.bin"]["id"]

        # Force failure on renaming tmp -> doc.bin AFTER cur was renamed to .wcbak-*
        orig_rename = self.fake.rename_item

        async def flaky_rename(item_id: str, new_name: str, is_dir: bool, space_type: str = "0"):
            if new_name == "doc.bin" and str(item_id) != str(orig_id):
                raise WoCloudAPIError("RenameFileOrDirectory", "1009", "simulated failure", 400)
            return await orig_rename(item_id, new_name, is_dir, space_type)

        self.fake.rename_item = flaky_rename  # type: ignore[method-assign]
        resp2 = await self.client.put("/doc.bin", data=b"new-content")
        self.assertEqual(resp2.status, 400)

        # Original file must still exist intact under "doc.bin", and temp must be cleaned up
        self.assertIn("doc.bin", self.fake.dirs["0"])
        self.assertEqual(self.fake.dirs["0"]["doc.bin"]["id"], orig_id)
        self.assertEqual(len(self.fake.dirs["0"]), 1)

    async def test_put_overwrite_stale_cache_case_conflict_recovers(self):
        # Prime empty root cache
        await self.client.request("PROPFIND", "/", headers={"Depth": "1"})
        # Inject external file "Abc.txt" behind cache's back
        ext_id = self.fake._alloc_id()
        self.fake.dirs["0"]["Abc.txt"] = {
            "id": ext_id,
            "fid": f"fid-{ext_id}",
            "name": "Abc.txt",
            "size": 3,
            "type": 1,
        }
        # Stale cache direct upload2C overwrites case-insensitively & preserves server casing
        with mock.patch.object(self.fake, "return_upload_item", True):
            resp = await self.client.put("/abc.txt", data=b"new-data")
        self.assertEqual(resp.status, 204)
        self.assertIn("Abc.txt", self.fake.dirs["0"])
        self.assertEqual(self.fake.dirs["0"]["Abc.txt"]["fileVersion"], "2")

        # Subsequent cached overwrite uses .wctmp/.wcbak swap, renames to requested case, and purges trash
        resp2 = await self.client.put("/abc.txt", data=b"v3-renamed")
        self.assertEqual(resp2.status, 204)
        self.assertIn("abc.txt", self.fake.dirs["0"])
        self.assertNotIn("Abc.txt", self.fake.dirs["0"])
        self.assertEqual(self.fake.recycle, {})

    async def test_zero_byte_file_lifecycle_and_save_error_propagation(self):
        resp = await self.client.put("/empty.txt", data=b"")
        self.assertEqual(resp.status, 201)
        head = await self.client.head("/empty.txt")
        self.assertEqual(head.status, 200)
        self.assertEqual(head.headers["Content-Length"], "0")
        self.assertIn("ETag", head.headers)

        bad_range = await self.client.get("/empty.txt", headers={"Range": "bytes=0-10"})
        self.assertEqual(bad_range.status, 416)
        self.assertEqual(bad_range.headers["Content-Range"], "bytes */0")

        # Persistence failure must not return 201/204 and must roll back in-memory state
        with mock.patch.object(self.dav, "_save_zero_files", side_effect=OSError("disk full")):
            fail_resp = await self.client.put("/empty2.txt", data=b"")
            self.assertEqual(fail_resp.status, 502)
        self.assertFalse(self.dav._has_zero("0", "empty2.txt"))

    async def test_mkcol_move_and_delete(self):
        self.assertEqual((await self.client.request("MKCOL", "/a")).status, 201)
        self.assertEqual((await self.client.request("MKCOL", "/b")).status, 201)
        self.assertEqual((await self.client.put("/a/f.txt", data=b"one")).status, 201)
        self.assertEqual((await self.client.put("/b/target.txt", data=b"two")).status, 201)

        # Overwrite: F -> 412
        r_no = await self.client.request("MOVE", "/a/f.txt", headers={"Destination": "/b/target.txt", "Overwrite": "F"})
        self.assertEqual(r_no.status, 412)

        # Host mismatch -> 502
        r_host = await self.client.request("MOVE", "/a/f.txt", headers={"Destination": "http://evil.example/b/target.txt"})
        self.assertEqual(r_host.status, 502)

        # Missing src == dst -> 404
        r_self = await self.client.request("MOVE", "/a/missing.txt", headers={"Destination": "/a/missing.txt"})
        self.assertEqual(r_self.status, 404)

        # Overwrite: T -> 204
        r_ok = await self.client.request("MOVE", "/a/f.txt", headers={"Destination": "/b/target.txt"})
        self.assertEqual(r_ok.status, 204)
        self.assertNotIn("f.txt", self.fake.dirs[self.fake.dirs["0"]["a"]["id"]])
        b_id = self.fake.dirs["0"]["b"]["id"]
        self.assertEqual(self.fake.contents[self.fake.dirs[b_id]["target.txt"]["fid"]], b"one")

        # Delete
        self.assertEqual((await self.client.delete("/b/target.txt")).status, 204)
        self.assertNotIn("target.txt", self.fake.dirs[b_id])

    async def test_same_parent_case_only_move_preserves_file_and_dir(self):
        self.assertEqual((await self.client.put("/foo.txt", data=b"keep-me")).status, 201)
        orig_fid = self.fake.dirs["0"]["foo.txt"]["fid"]

        # Both Overwrite: F and Overwrite: T must treat self case-rename as valid rename, NOT delete src!
        r1 = await self.client.request("MOVE", "/foo.txt", headers={"Destination": "/Foo.txt", "Overwrite": "F"})
        self.assertEqual(r1.status, 204)
        self.assertIn("Foo.txt", self.fake.dirs["0"])
        self.assertNotIn("foo.txt", self.fake.dirs["0"])
        self.assertEqual(self.fake.contents[orig_fid], b"keep-me")

        r2 = await self.client.request("MOVE", "/Foo.txt", headers={"Destination": "/FOO.TXT", "Overwrite": "T"})
        self.assertEqual(r2.status, 204)
        self.assertIn("FOO.TXT", self.fake.dirs["0"])
        self.assertEqual(self.fake.contents[orig_fid], b"keep-me")

        self.assertEqual((await self.client.request("MKCOL", "/DirA")).status, 201)
        self.assertEqual((await self.client.put("/DirA/sub.txt", data=b"sub")).status, 201)
        r3 = await self.client.request("MOVE", "/DirA", headers={"Destination": "/dira", "Overwrite": "T"})
        self.assertEqual(r3.status, 204)
        self.assertIn("dira", self.fake.dirs["0"])

    async def test_cross_dir_move_preserves_zero_byte_files(self):
        self.assertEqual((await self.client.request("MKCOL", "/src")).status, 201)
        self.assertEqual((await self.client.put("/src/empty.txt", data=b"")).status, 201)
        r = await self.client.request("MOVE", "/src", headers={"Destination": "/dst"})
        self.assertEqual(r.status, 201)

        prop = await self.client.request("PROPFIND", "/dst", headers={"Depth": "1"})
        self.assertEqual(prop.status, 207)
        self.assertIn("empty.txt", await prop.text())
        head = await self.client.head("/dst/empty.txt")
        self.assertEqual(head.status, 200)
        self.assertEqual(head.headers["Content-Length"], "0")

    async def test_put_post_commit_pop_zero_error_keeps_committed_file(self):
        self.assertEqual((await self.client.put("/z.bin", data=b"")).status, 201)
        with mock.patch.object(self.dav, "_save_zero_files", side_effect=OSError("disk full")):
            resp = await self.client.put("/Z.bin", data=b"real-payload")
        self.assertEqual(resp.status, 204)
        self.assertIn("Z.bin", self.fake.dirs["0"])
        fid = self.fake.dirs["0"]["Z.bin"]["fid"]
        self.assertEqual(self.fake.contents[fid], b"real-payload")

    async def test_zero_put_overwrite_real_file_save_error_rolls_back(self):
        self.assertEqual((await self.client.put("/keep.bin", data=b"important")).status, 201)
        orig_id = self.fake.dirs["0"]["keep.bin"]["id"]
        with mock.patch.object(self.dav, "_save_zero_files", side_effect=OSError("disk full")):
            resp = await self.client.put("/keep.bin", data=b"")
        self.assertEqual(resp.status, 502)
        self.assertIn("keep.bin", self.fake.dirs["0"])
        self.assertEqual(self.fake.dirs["0"]["keep.bin"]["id"], orig_id)
        self.assertEqual(len(self.fake.dirs["0"]), 1)

    async def test_non_ascii_zero_etag_head_range_and_304(self):
        self.assertEqual((await self.client.put("/中文.txt", data=b"")).status, 201)
        head = await self.client.head("/中文.txt")
        self.assertEqual(head.status, 200)
        etag = head.headers["ETag"]
        self.assertTrue(etag.isascii())

        head_range = await self.client.head("/中文.txt", headers={"Range": "bytes=0-0"})
        self.assertEqual(head_range.status, 416)
        self.assertEqual(head_range.headers["Content-Range"], "bytes */0")

        not_mod = await self.client.get("/中文.txt", headers={"If-None-Match": etag})
        self.assertEqual(not_mod.status, 304)

    async def test_overlong_names_and_case_insensitive_descendant_move_rejected(self):
        self.assertEqual((await self.client.put("/" + "a" * 101, data=b"x")).status, 400)
        self.assertEqual((await self.client.request("MKCOL", "/" + "b" * 101)).status, 400)
        self.assertEqual((await self.client.put("/" + "a" * 100, data=b"ok")).status, 201)

        self.assertEqual((await self.client.request("MKCOL", "/Dir")).status, 201)
        r = await self.client.request("MOVE", "/Dir", headers={"Destination": "/dir/sub"})
        self.assertEqual(r.status, 403)

    async def test_download_proxy_range_403_refresh_and_304(self):
        self.assertEqual((await self.client.put("/video.bin", data=b"0123456789")).status, 201)
        head = await self.client.head("/video.bin")
        etag = head.headers["ETag"]

        self.assertEqual((await self.client.get("/video.bin", headers={"If-None-Match": etag})).status, 304)

        calls = 0

        async def handle_dl(request: web.Request) -> web.Response:
            nonlocal calls
            calls += 1
            if calls == 1:
                return web.Response(status=403)
            rng = request.headers.get("Range")
            if rng == "bytes=2-5":
                return web.Response(
                    status=206,
                    body=b"2345",
                    headers={"Content-Range": "bytes 2-5/10", "Content-Length": "4"},
                )
            return web.Response(status=200, body=b"0123456789", headers={"Content-Length": "10"})

        dl_app = web.Application()
        dl_app.router.add_get("/dl/{fid}", handle_dl)
        async with TestServer(dl_app) as dl_srv, aiohttp.ClientSession(auto_decompress=False) as dl_sess:
            url_calls = 0

            async def get_url(fid: str, space_type: str = "0") -> str:
                nonlocal url_calls
                url_calls += 1
                return str(dl_srv.make_url(f"/dl/{fid}?v={url_calls}"))

            self.fake.get_download_url = get_url  # type: ignore[method-assign]
            self.fake.download_http = mock.AsyncMock(return_value=dl_sess)  # type: ignore[method-assign]

            r = await self.client.get("/video.bin", headers={"Range": "bytes=2-5"})
            self.assertEqual(r.status, 206)
            self.assertEqual(await r.read(), b"2345")
            self.assertEqual(r.headers["Content-Range"], "bytes 2-5/10")
            self.assertEqual(url_calls, 2)


class ClientUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_parallel_upload_retry_and_token_refresh_keeps_unique_id(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            session_path = td_path / "session.json"
            session_path.write_text(
                json.dumps({"access_token": "tok_initial_1234567890", "refresh_token": "ref_initial_1234567890"})
            )
            payload_file = td_path / "big.bin"
            # 20 MiB -> 3 parts (8 + 8 + 4 MiB) with CHUNK_SIZE=8 MiB
            payload_file.write_bytes(b"A" * (8 * 1024 * 1024) + b"B" * (8 * 1024 * 1024) + b"C" * (4 * 1024 * 1024))

            received_parts: list[tuple[int, str, str, int]] = []
            unique_ids: set[str] = set()
            part2_calls = 0

            async def handle_upload(request: web.Request) -> web.Response:
                nonlocal part2_calls
                reader = await request.multipart()
                fields = {}
                file_len = 0
                while True:
                    part = await reader.next()
                    if part is None:
                        break
                    if part.name == "file":
                        data = await part.read(decode=False)
                        file_len = len(data)
                    else:
                        fields[part.name] = await part.text()
                pidx = int(fields["partIndex"])
                unique_ids.add(fields["uniqueId"])
                received_parts.append((pidx, fields["accessToken"], fields["fileName"], file_len))
                if pidx == 2:
                    part2_calls += 1
                    if part2_calls == 1:
                        return web.json_response({"code": "1001", "msg": "token expired"})
                    if part2_calls == 2:
                        return web.Response(status=503, text="busy")
                if pidx == 3:
                    return web.json_response({"code": "0000", "data": {"id": "999", "fid": "fid-999"}})
                return web.json_response({"code": "0000"})

            app = web.Application(client_max_size=64 * 1024 * 1024)
            app.router.add_post("/openapi/client/upload2C", handle_upload)
            async with TestServer(app) as server:
                client = WoCloudClient(session_path=session_path)
                try:
                    async def fake_refresh(failed_token=None):
                        client.access_token = "tok_refreshed_1234567890"
                        return True

                    with (
                        mock.patch.object(wocloud, "UPLOAD_URL", str(server.make_url("/openapi/client/upload2C"))),
                        mock.patch.object(client, "refresh_access_token", side_effect=fake_refresh),
                    ):
                        res = await client.upload_file(payload_file, "42", remote_name="final.bin")
                finally:
                    await client.close()

            # Exactly 1 uniqueId across all attempts; part 3 ran last and extracted _item!
            self.assertEqual(len(unique_ids), 1)
            self.assertEqual(res["_item"]["id"], "999")
            self.assertEqual(received_parts[-1][0], 3)
            self.assertEqual(received_parts[-1][3], 4 * 1024 * 1024)
            # Only part 2 retried (1001 -> refresh, 503 -> retry, 0000), parts 1 and 3 ran once each
            self.assertEqual(sorted(p[0] for p in received_parts), [1, 2, 2, 2, 3])

    async def test_http_500_retries_on_upload_and_idempotent_calls_only(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            session_path = td_path / "session.json"
            session_path.write_text(json.dumps({"access_token": "tok_500_test_1234567890"}))
            payload_file = td_path / "small.bin"
            payload_file.write_bytes(b"hello500")

            up_calls = 0
            disp_calls = 0
            post_calls = 0

            async def handle_upload(request: web.Request) -> web.Response:
                nonlocal up_calls
                up_calls += 1
                if up_calls <= 2:
                    return web.Response(status=500, text="transient upstream 500")
                return web.json_response({"code": "0000", "data": {"id": "501", "fid": "fid-501"}})

            async def handle_disp(request: web.Request) -> web.Response:
                nonlocal disp_calls
                disp_calls += 1
                if disp_calls == 1:
                    return web.Response(status=500, text="transient disp 500")
                return web.json_response({"RSP": {"RSP_CODE": "0000", "DATA": {"files": []}}})

            async def handle_post(request: web.Request) -> web.Response:
                nonlocal post_calls
                post_calls += 1
                return web.Response(status=500, text="mutating 500")

            app = web.Application()
            app.router.add_post("/openapi/client/upload2C", handle_upload)
            app.router.add_post("/wohome/dispatcher", handle_disp)
            app.router.add_post("/mutating", handle_post)
            async with TestServer(app) as srv:
                client = WoCloudClient(session_path=session_path)
                try:
                    with (
                        mock.patch.object(wocloud, "UPLOAD_URL", str(srv.make_url("/openapi/client/upload2C"))),
                        mock.patch.object(wocloud, "BASE_API", str(srv.make_url("")).rstrip("/")),
                    ):
                        res = await client.upload_file(payload_file, "42", remote_name="ok.bin")
                        self.assertEqual(res["_item"]["id"], "501")
                        self.assertEqual(up_calls, 3)

                        listing = await client.list_dir("42")
                        self.assertEqual(listing["files"], [])
                        self.assertEqual(disp_calls, 2)

                        with self.assertRaisesRegex(RuntimeError, "HTTP 500"):
                            await client.post_json("/mutating", {"x": 1}, idempotent=False)
                        self.assertEqual(post_calls, 1)
                finally:
                    await client.close()

    async def test_list_dir_stable_pagination_does_not_stop_on_duplicates(self):
        with tempfile.TemporaryDirectory() as td:
            session_path = Path(td) / "session.json"
            session_path.write_text(
                json.dumps({"access_token": "tok_initial_1234567890", "refresh_token": "ref_initial_1234567890"})
            )
            client = WoCloudClient(session_path=session_path)
            pages = {
                0: {"files": [{"id": "1", "name": "a.txt", "type": 1, "size": 1}], "dirs": []},
                # Page 1 has only duplicate id="1" (would previously trigger `added == 0: break`!)
                1: {"files": [{"id": "1", "name": "a.txt", "type": 1, "size": 1}], "dirs": []},
                2: {"files": [{"id": "2", "name": "b.txt", "type": 1, "size": 2}], "dirs": []},
                3: {"files": [], "dirs": []},
            }
            seen_sort_rules: list[int] = []

            async def fake_page(dir_id="0", page=0, page_size=200, sort_rule=1, space_type="0"):
                seen_sort_rules.append(sort_rule)
                return pages[page]

            with mock.patch.object(client, "list_dir_page", side_effect=fake_page):
                res = await client.list_dir("0")
            await client.close()

            self.assertTrue(all(sr == 1 for sr in seen_sort_rules))
            self.assertEqual([f["name"] for f in res["files"]], ["a.txt", "b.txt"])

    async def test_list_dir_stops_on_repeated_identical_pages(self):
        with tempfile.TemporaryDirectory() as td:
            session_path = Path(td) / "session.json"
            session_path.write_text(json.dumps({"access_token": "tok_initial_1234567890"}))
            client = WoCloudClient(session_path=session_path)
            calls = 0

            async def stuck_page(dir_id="0", page=0, page_size=200, sort_rule=1, space_type="0"):
                nonlocal calls
                calls += 1
                return {"files": [{"id": "1", "name": "same.txt", "type": 1, "size": 1}], "dirs": []}

            with mock.patch.object(client, "list_dir_page", side_effect=stuck_page):
                res = await client.list_dir("0")
            await client.close()
            self.assertEqual(calls, 3)
            self.assertEqual(len(res["files"]), 1)

    async def test_extract_upload_item_requires_fid(self):
        self.assertIsNone(wocloud._extract_upload_item({"data": {"id": "123"}}, "a.txt", 10, "0"))
        item = wocloud._extract_upload_item({"data": {"id": "123", "fid": "real-fid"}}, "a.txt", 10, "0")
        self.assertIsNotNone(item)
        self.assertEqual(item["fid"], "real-fid")

    async def test_parallel_upload_cancels_siblings_before_closing_fd(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            session_path = td_path / "session.json"
            session_path.write_text(json.dumps({"access_token": "tok_initial_1234567890"}))
            payload_file = td_path / "big3.bin"
            payload_file.write_bytes(b"X" * (24 * 1024 * 1024))

            part2_cancelled = False

            async def fake_part(fd, fd_lock, file_size, name, directory_id, space_type, unique_id, batch_no, idx, total_part):
                nonlocal part2_cancelled
                if idx == 0:
                    raise RuntimeError("upload2C HTTP 403 at part 1/3")
                try:
                    await asyncio.sleep(5.0)
                except asyncio.CancelledError:
                    part2_cancelled = True
                    raise
                return {"code": "0000"}

            client = WoCloudClient(session_path=session_path)
            try:
                with mock.patch.object(client, "_upload_part", side_effect=fake_part):
                    with self.assertRaises(RuntimeError):
                        await client.upload_file(payload_file, "0", remote_name="big3.bin")
            finally:
                await client.close()
            self.assertTrue(part2_cancelled)

    async def test_wohome_dispatch_signing_aes_and_1001_refresh(self):
        with tempfile.TemporaryDirectory() as td:
            session_path = Path(td) / "session.json"
            session_path.write_text(
                json.dumps({"access_token": "old_token_12345678", "refresh_token": "old_refresh_123456"})
            )

            async def handle_api(request: web.Request) -> web.Response:
                body = await request.json()
                hdr = body["header"]
                if request.path == "/wohome/dispatcher":
                    tok = hdr["accessToken"]
                    dec = json.loads(wocloud.aes_decrypt(body["body"]["param"], tok))
                    if tok == "old_token_12345678":
                        return web.json_response({"RSP": {"RSP_CODE": "1001", "RSP_DESC": "expired"}})
                    resp_enc = wocloud.aes_encrypt(json.dumps({"echo": dec["foo"]}), tok)
                    return web.json_response({"RSP": {"RSP_CODE": "0000", "DATA": resp_enc}})
                if request.path == "/api-user/dispatcher":
                    tok_enc = wocloud.aes_encrypt(
                        json.dumps({"access_token": "new_token_87654321", "refresh_token": "new_refresh_654321"}),
                        wocloud.CLIENT_SECRET,
                    )
                    return web.json_response({"RSP": {"RSP_CODE": "0000", "DATA": tok_enc}})
                return web.Response(status=404)

            app = web.Application()
            app.router.add_post("/wohome/dispatcher", handle_api)
            app.router.add_post("/api-user/dispatcher", handle_api)
            async with TestServer(app) as srv:
                client = WoCloudClient(session_path=session_path)
                try:
                    with mock.patch.object(wocloud, "BASE_API", str(srv.make_url("")).rstrip("/")):
                        res = await client.wohome_dispatch("TestOp", {"foo": "bar"})
                finally:
                    await client.close()

            self.assertEqual(res["RSP"]["RSP_CODE"], "0000")
            self.assertEqual(res["RSP"]["DATA"], {"echo": "bar"})
            saved = json.loads(session_path.read_text())
            self.assertEqual(saved["access_token"], "new_token_87654321")
            self.assertEqual(saved["refresh_token"], "new_refresh_654321")

    async def test_batch_create_task_sends_required_pc_headers(self):
        with tempfile.TemporaryDirectory() as td:
            session_path = Path(td) / "session.json"
            session_path.write_text(json.dumps({"access_token": "tok_batch_1234567890"}))
            seen_raw: list[tuple[bytes, bytes]] = []

            async def handle_batch(request: web.Request) -> web.Response:
                seen_raw.extend(request.raw_headers)
                return web.json_response({"meta": {"code": "200"}})

            app = web.Application()
            app.router.add_post("/wohome/pass/file/batch/createTask", handle_batch)
            async with TestServer(app) as srv:
                client = WoCloudClient(session_path=session_path)
                try:
                    with mock.patch.object(wocloud, "BASE_API", str(srv.make_url("")).rstrip("/")):
                        await client.delete_items(file_ids=["42"])
                finally:
                    await client.close()

            hdr_lower = {k.decode().lower(): v.decode() for k, v in seen_raw}
            for req_hdr in ("platform", "pc-os", "pc-version", "client-id", "x-yp-client-id", "accesstoken", "x-yp-access-token"):
                self.assertIn(req_hdr, hdr_lower)
            self.assertEqual(hdr_lower["accesstoken"], "tok_batch_1234567890")
            self.assertEqual(wocloud._map_code_to_http("4444"), 400)

    async def test_4444_sensitive_name_direct_upload2c_fallback(self):
        fake = FakeWoCloudClient()
        with tempfile.TemporaryDirectory() as td:
            dav = WoCloudWebDAV(
                fake,  # type: ignore[arg-type]
                tmp_dir=Path(td) / "tmp",
                zero_path=Path(td) / "zero.json",
                cache_ttl=60.0,
            )
            app = web.Application(client_max_size=0)
            app.router.add_route("*", "/{tail:.*}", dav.dispatch)
            async with TestServer(app) as srv, aiohttp.ClientSession() as sess:
                base = str(srv.make_url("")).rstrip("/")
                bad_file = "ucCIrsEH_N5iv-WDrhDBIQ"

                # MKCOL with a 4444 name still fails cleanly (no upload2C equivalent for dirs)
                async with sess.request("MKCOL", f"{base}/ucCI_a_dir") as r:
                    self.assertEqual(r.status, 400)

                # PUT creates natively via direct upload2C (0 rename/delete RPCs, exact filename)
                async with sess.put(f"{base}/{bad_file}", data=b"v1-direct") as r:
                    self.assertEqual(r.status, 201)
                self.assertEqual(fake.rename_calls, [])
                self.assertIn(bad_file, fake.dirs["0"])
                self.assertEqual(len(fake.dirs["0"]), 1)
                self.assertEqual(fake.contents[fake.dirs["0"][bad_file]["fid"]], b"v1-direct")
                async with sess.head(f"{base}/{bad_file}") as r:
                    self.assertEqual(r.status, 200)
                    self.assertEqual(r.headers["Content-Length"], "9")

                # Overwrite PUT hits 4444 on rename, cleans up tmps/recycle, and remembers 4444 for future overwrites
                async with sess.put(f"{base}/{bad_file}", data=b"v2-updated") as r:
                    self.assertEqual(r.status, 204)
                self.assertEqual(list(fake.dirs["0"].keys()), [bad_file])
                self.assertEqual(fake.recycle, {})
                self.assertEqual(fake.contents[fake.dirs["0"][bad_file]["fid"]], b"v2-updated")
                async with sess.head(f"{base}/{bad_file}") as r:
                    self.assertEqual(r.status, 200)
                    self.assertEqual(r.headers["Content-Length"], "10")

                # Repeat overwrite goes straight to upload2C without touching RenameFileOrDirectory
                renames_before = len(fake.rename_calls)
                async with sess.put(f"{base}/{bad_file}", data=b"v2b-direct") as r:
                    self.assertEqual(r.status, 204)
                self.assertEqual(len(fake.rename_calls), renames_before)
                self.assertEqual(fake.contents[fake.dirs["0"][bad_file]["fid"]], b"v2b-direct")

                # Cache invalidation + PROPFIND lists exact native name & root quota properties
                dav.invalidate_dir("0")
                async with sess.request("PROPFIND", f"{base}/", headers={"Depth": "1"}) as r:
                    self.assertEqual(r.status, 207)
                    txt = await r.text()
                    self.assertIn(bad_file, txt)
                    self.assertIn("quota-used-bytes", txt)
                    self.assertIn("quota-available-bytes", txt)

                # Zero-byte overwrite followed by non-zero overwrite on 4444 name
                async with sess.put(f"{base}/{bad_file}", data=b"") as r:
                    self.assertEqual(r.status, 204)
                self.assertEqual(fake.recycle, {})
                async with sess.put(f"{base}/{bad_file}", data=b"v3-after-zero") as r:
                    self.assertEqual(r.status, 204)
                self.assertEqual(fake.contents[fake.dirs["0"][bad_file]["fid"]], b"v3-after-zero")

    async def test_mkcol_130007_stale_cache_and_client_batch_task_parity(self):
        fake = FakeWoCloudClient()
        with tempfile.TemporaryDirectory() as td:
            dav = WoCloudWebDAV(
                fake,  # type: ignore[arg-type]
                tmp_dir=Path(td) / "tmp",
                zero_path=Path(td) / "zero.json",
                cache_ttl=60.0,
            )
            app = web.Application(client_max_size=0)
            app.router.add_route("*", "/{tail:.*}", dav.dispatch)
            async with TestServer(app) as srv, aiohttp.ClientSession() as sess:
                base = str(srv.make_url("")).rstrip("/")
                # Prime empty root cache, then inject external dir to force 130007
                async with sess.request("PROPFIND", f"{base}/", headers={"Depth": "1"}) as r:
                    self.assertEqual(r.status, 207)
                fake.dirs["0"]["extdir"] = {"id": "999", "name": "extdir", "type": 0, "size": 0}
                fake.dirs["999"] = {}
                async with sess.request("MKCOL", f"{base}/extdir") as r:
                    self.assertEqual(r.status, 405)

            # Verify client list_dir splits type==0 out of DATA.files and batch createTask omits clientType/notEmptyDir & retries 500010006
            with tempfile.TemporaryDirectory() as ctd:
                session_path = Path(ctd) / "session.json"
                session_path.write_text(json.dumps({"access_token": "tok_client_1234567890"}))
                task_bodies: list[dict] = []
                attempts = 0

                async def handle_task(request: web.Request) -> web.Response:
                    nonlocal attempts
                    attempts += 1
                    task_bodies.append(await request.json())
                    if attempts == 1:
                        return web.json_response({"meta": {"code": "500010006", "message": "busy"}})
                    return web.json_response({"meta": {"code": "200"}, "result": {"success": True}})

                async def handle_disp(request: web.Request) -> web.Response:
                    return web.json_response({
                        "RSP": {
                            "RSP_CODE": "0000",
                            "DATA": {
                                "files": [
                                    {"id": "d1", "name": "Sub", "type": 0},
                                    {"id": "f1", "fid": "ff1", "name": "Doc.pdf", "type": 1, "size": 5},
                                ]
                            },
                        }
                    })

                capp = web.Application()
                capp.router.add_post("/wohome/pass/file/batch/createTask", handle_task)
                capp.router.add_post("/wohome/dispatcher", handle_disp)
                async with TestServer(capp) as csrv:
                    client = WoCloudClient(session_path=session_path)
                    try:
                        with mock.patch.object(wocloud, "BASE_API", str(csrv.make_url("")).rstrip("/")):
                            await client.delete_items(dir_ids=["d1"])
                            listing = await client.list_dir("0")
                    finally:
                        await client.close()

                self.assertEqual(attempts, 2)
                self.assertNotIn("notEmptyDir", task_bodies[0])
                self.assertNotIn("clientType", task_bodies[0])
                self.assertEqual(wocloud._map_code_to_http("5056"), 409)
                self.assertEqual([x["id"] for x in listing["dirs"]], ["d1"])
                self.assertEqual([x["id"] for x in listing["files"]], ["f1"])

                extracted = wocloud._extract_upload_item(
                    {"code": "0000", "data": {"fid": "F1", "fileVersion": "2", "wcFileId": "W1"}},
                    "x.bin",
                    12,
                    "0",
                )
                self.assertIsNotNone(extracted)
                self.assertEqual(extracted["id"], "W1")
                self.assertEqual(extracted["fileVersion"], "2")

    async def test_observability_dashboard_healthz_and_cache_clear(self):
        fake = FakeWoCloudClient()
        fake.dirs["0"]["existing.txt"] = {
            "id": "ex1",
            "fid": "fid-ex1",
            "name": "existing.txt",
            "size": 5,
            "type": 1,
        }
        fake.contents["fid-ex1"] = b"hello"

        with tempfile.TemporaryDirectory() as td:
            dav = WoCloudWebDAV(
                fake,  # type: ignore[arg-type]
                tmp_dir=Path(td) / "tmp",
                zero_path=Path(td) / "zero.json",
                cache_ttl=60.0,
            )
            app = web.Application(client_max_size=0)
            app.router.add_route("*", "/{tail:.*}", dav.dispatch)
            async with TestServer(app) as srv, aiohttp.ClientSession() as sess:
                base = str(srv.make_url("")).rstrip("/")
                async with sess.get(f"{base}/_wocloud") as r:
                    self.assertEqual(r.status, 200)
                    html = await r.text()
                    self.assertIn("WoCloud WebDAV Bridge", html)
                    self.assertIn("/_wocloud/status.json", html)
                async with sess.head(f"{base}/_wocloud") as r:
                    self.assertEqual(r.status, 200)
                async with sess.get(f"{base}//_wocloud/") as r:
                    self.assertEqual(r.status, 200)
                async with sess.get(f"{base}/_wocloud/healthz") as r:
                    self.assertEqual(r.status, 503)
                    self.assertFalse((await r.json())["ok"])
                # Short/corrupt access token must still report 503 to match _ensure_token()
                fake.access_token = "short"
                async with sess.get(f"{base}/_wocloud/healthz") as r:
                    self.assertEqual(r.status, 503)
                fake.access_token = "fake_tok_1234567890"
                async with sess.get(f"{base}/_wocloud/healthz") as r:
                    self.assertEqual(r.status, 200)
                    self.assertTrue((await r.json())["ok"])

                # Perform WebDAV ops (including zero-byte PUT) to populate metrics, cache, and recent_events
                async with sess.request("PROPFIND", f"{base}/", headers={"Depth": "1"}) as r:
                    self.assertEqual(r.status, 207)
                async with sess.put(f"{base}/zero.txt", data=b"") as r:
                    self.assertEqual(r.status, 201)
                async with sess.put(f"{base}/up.bin", data=b"abc123") as r:
                    self.assertEqual(r.status, 201)

                dl_app = web.Application()

                async def serve_dl(req: web.Request) -> web.Response:
                    fid = req.match_info["fid"]
                    return web.Response(body=fake.contents[fid])

                dl_app.router.add_get("/{fid}", serve_dl)
                async with TestServer(dl_app) as dl_srv, aiohttp.ClientSession() as dl_sess:
                    fake.get_download_url = mock.AsyncMock(side_effect=lambda fid, space_type="0": str(dl_srv.make_url(f"/{fid}")))  # type: ignore[method-assign]
                    fake.download_http = mock.AsyncMock(return_value=dl_sess)  # type: ignore[method-assign]
                    async with sess.get(f"{base}/up.bin") as r:
                        self.assertEqual(r.status, 200)
                        self.assertEqual(await r.read(), b"abc123")
                # Reserved path must not pass through to MKCOL/PROPFIND
                async with sess.request("MKCOL", f"{base}//_wocloud") as r:
                    self.assertEqual(r.status, 404)

                async with sess.get(f"{base}/_wocloud/status.json") as r:
                    self.assertEqual(r.status, 200)
                    raw_text = await r.text()
                    self.assertNotIn("fake_tok_1234567890", raw_text)
                    data = json.loads(raw_text)
                    self.assertGreaterEqual(data["webdav"]["bytes_in"], 6)
                    self.assertGreaterEqual(data["webdav"]["bytes_out"], 6)
                    self.assertGreaterEqual(data["webdav"]["dir_cache_entries"], 1)
                    self.assertEqual(data["quota"]["used_bytes"], 5)
                    self.assertTrue(any(ev["op"] == "PUT" and ev["path"] == "/up.bin" for ev in data["recent_events"]))
                    self.assertTrue(any(ev["op"] == "PUT" and ev["path"] == "/zero.txt" for ev in data["recent_events"]))

                # Missing X-Wocloud-Ops header or cross-origin Referer/Origin must be blocked
                async with sess.post(f"{base}/_wocloud/cache/clear") as r:
                    self.assertEqual(r.status, 403)
                async with sess.post(
                    f"{base}/_wocloud/cache/clear",
                    headers={"X-Wocloud-Ops": "1", "Referer": "http://evil.example/page"},
                ) as r:
                    self.assertEqual(r.status, 403)

                # In-flight list_dir when clear_caches() runs must NOT repopulate _dir_cache
                entered = asyncio.Event()
                proceed = asyncio.Event()
                orig_list_dir = fake.list_dir

                async def slow_list_dir(dir_id="0", space_type="0"):
                    if str(dir_id) == "0":
                        entered.set()
                        await proceed.wait()
                    return await orig_list_dir(dir_id, space_type)

                fake.list_dir = slow_list_dir  # type: ignore[method-assign]
                bypass_task = asyncio.create_task(dav.get_children("0", bypass_cache=True))
                await entered.wait()
                async with sess.post(
                    f"{base}/_wocloud/cache/clear",
                    headers={"X-Wocloud-Ops": "1"},
                ) as r:
                    self.assertEqual(r.status, 200)
                    clr = await r.json()
                    self.assertTrue(clr["ok"])
                    self.assertGreaterEqual(clr["cleared"]["dir_cache_entries"], 1)
                proceed.set()
                await bypass_task
                fake.list_dir = orig_list_dir  # type: ignore[method-assign]
                self.assertNotIn("0", dav._dir_cache)

                # Zero-byte marker must survive clear_caches()
                async with sess.request("HEAD", f"{base}/zero.txt") as r:
                    self.assertEqual(r.status, 200)
                async with sess.get(f"{base}/_wocloud/status.json") as r:
                    self.assertEqual((await r.json())["quota"]["used_bytes"], 11)

                # Client metrics_snapshot tracks in-flight upload2C progress cleanly and leaks no secrets
                with tempfile.TemporaryDirectory() as ctd:
                    sp = Path(ctd) / "session.json"
                    sp.write_text(json.dumps({"access_token": "tok_secret_abc", "refresh_token": "ref_secret_xyz"}))
                    c = WoCloudClient(session_path=sp)
                    try:
                        c.active_uploads["u1"] = {
                            "id": "u1",
                            "remote_name": "big.tar.zst",
                            "directory_id": "0",
                            "file_size": 1000,
                            "parts_done": 1,
                            "total_parts": 4,
                            "bytes_sent": 250,
                            "retries": 1,
                            "started_at": time.time() - 5.0,
                        }
                        snap = c.metrics_snapshot()
                        snap_json = json.dumps(snap)
                        self.assertNotIn("tok_secret_abc", snap_json)
                        self.assertNotIn("ref_secret_xyz", snap_json)
                        self.assertTrue(snap["has_access_token"])
                        self.assertEqual(snap["active_uploads"][0]["parts_done"], 1)
                    finally:
                        await c.close()


if __name__ == "__main__":
    unittest.main()
