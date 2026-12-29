import asyncio
import base64
import hashlib
import json
import logging
import os
import random
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Optional

import aiohttp
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad

log = logging.getLogger("wocloud")

BASE_API = "https://panservice.mail.wo.cn"
UPLOAD_URL = "https://tjupload.pan.wo.cn/openapi/client/upload2C"

# Windows PC Client (2.8.16) credentials
CLIENT_ID = "1001000209"
CLIENT_SECRET = "s72g2VY46ahlK588"
SMS_SECRET = "XFmi9GS2hzk98jGX"
AES_IV = b"wNSOYIB1k1DjY5lA"
PC_VERSION = "2.8.16"
PC_OS = "win"

CHUNK_SIZE = 16 * 1024 * 1024  # 16 MiB
API_TIMEOUT = aiohttp.ClientTimeout(total=30, connect=15)
UPLOAD_CHUNK_TIMEOUT = aiohttp.ClientTimeout(total=600, connect=30, sock_read=120)


def aes_encrypt(plaintext: str, key: str) -> str:
    if len(key) < 16:
        raise ValueError("AES key must be at least 16 characters")
    k = key[:16].encode("utf-8")
    cipher = AES.new(k, AES.MODE_CBC, AES_IV)
    ct = cipher.encrypt(pad(plaintext.encode("utf-8"), AES.block_size))
    return base64.b64encode(ct).decode("ascii")


def aes_decrypt(ciphertext_b64: str, key: str) -> str:
    if len(key) < 16:
        raise ValueError("AES key must be at least 16 characters")
    k = key[:16].encode("utf-8")
    cipher = AES.new(k, AES.MODE_CBC, AES_IV)
    pt = unpad(cipher.decrypt(base64.b64decode(ciphertext_b64)), AES.block_size)
    return pt.decode("utf-8")


class WoCloudClient:
    def __init__(self, session_path: Optional[Path] = None):
        state_dir = Path(os.environ.get("WOCLOUD_STATE_DIR", str(Path.home() / "wocloud-webdav")))
        self.session_path = session_path or state_dir / "session.json"
        self.access_token: str = ""
        self.refresh_token: str = ""
        self.device_no: str = str(uuid.uuid4())
        self.user_info: dict[str, Any] = {}
        self._refresh_lock = asyncio.Lock()
        self._http: Optional[aiohttp.ClientSession] = None
        self.load_session()

    def load_session(self) -> None:
        if not self.session_path.exists():
            return
        try:
            data = json.loads(self.session_path.read_text(encoding="utf-8"))
            self.access_token = data.get("access_token", "")
            self.refresh_token = data.get("refresh_token", "")
            self.device_no = data.get("device_no") or self.device_no
            self.user_info = data.get("user_info", {})
        except Exception as e:
            log.warning("Failed to load %s: %s", self.session_path, e)

    def save_session(self) -> None:
        self.session_path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(
            {
                "access_token": self.access_token,
                "refresh_token": self.refresh_token,
                "device_no": self.device_no,
                "user_info": self.user_info,
                "updated_at": int(time.time()),
            },
            ensure_ascii=False,
            indent=2,
        )
        fd, tmp_name = tempfile.mkstemp(dir=self.session_path.parent, prefix=".session.")
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(payload)
            tmp_path.replace(self.session_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

    async def http(self) -> aiohttp.ClientSession:
        if self._http is None or self._http.closed:
            timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_connect=30, sock_read=120)
            self._http = aiohttp.ClientSession(timeout=timeout)
        return self._http

    async def close(self) -> None:
        if self._http and not self._http.closed:
            await self._http.close()

    def _base_headers(self, token: Optional[str] = None) -> dict[str, str]:
        tok = self.access_token if token is None else token
        h = {
            "Content-Type": "application/json",
            "platform": "4",
            "pc-os": PC_OS,
            "pc-version": PC_VERSION,
            "Client-Id": CLIENT_ID,
            "X-YP-Client-Id": CLIENT_ID,
        }
        if tok:
            h["accessToken"] = tok
            h["accesstoken"] = tok
            h["Access-Token"] = tok
            h["X-YP-Access-Token"] = tok
        return h

    def _sign_dispatcher(self, key: str, channel: str, version: str = "") -> tuple[int, int, str]:
        res_time = int(time.time() * 1000)
        req_seq = random.randint(100000, 189998)
        raw = f"{key}{res_time}{req_seq}{channel}{version}"
        sign = hashlib.md5(raw.encode("utf-8")).hexdigest()
        return res_time, req_seq, sign

    async def _ensure_token(self) -> str:
        if len(self.access_token) < 16 and self.refresh_token:
            await self.refresh_access_token(failed_token=self.access_token)
        if len(self.access_token) < 16:
            raise RuntimeError("Missing or invalid access_token")
        return self.access_token

    async def send_sms_code(self, phone: str, uuid_str: str = "", verify_code: str = "") -> dict[str, Any]:
        payload = {
            "phone": phone,
            "operateType": 1,
            "uuid": uuid_str,
            "verifyCode": verify_code,
        }
        enc = aes_encrypt(json.dumps(payload, separators=(",", ":")), SMS_SECRET)
        s = await self.http()
        async with s.post(
            f"{BASE_API}/api-user/sendMessageCodeForPC",
            data=enc,
            headers=self._base_headers(""),
            timeout=API_TIMEOUT,
        ) as resp:
            resp.raise_for_status()
            return await resp.json(content_type=None)

    async def login_sms(self, phone: str, sms_code: str) -> dict[str, Any]:
        biz_sign = aes_encrypt(
            json.dumps({"phone": phone, "smsCode": sms_code}, separators=(",", ":")),
            CLIENT_SECRET,
        )
        body = {
            "bizKey": "yHAndYpPcLoginPipeline",
            "bizObject": {"bizSign": biz_sign},
        }
        s = await self.http()
        async with s.post(
            f"{BASE_API}/api-user/free/v1/login/yHAndYpPcLogin",
            json=body,
            headers=self._base_headers(""),
            timeout=API_TIMEOUT,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json(content_type=None)
        if data.get("meta", {}).get("code") == 0:
            yun_pan = data.get("result", {}).get("yunPanRsp", {})
            if yun_pan.get("RSP_CODE") == "0000":
                tok = yun_pan["DATA"]
                self.access_token = tok["access_token"]
                self.refresh_token = tok["refresh_token"]
                self.save_session()
        return data

    async def refresh_access_token(self, failed_token: Optional[str] = None) -> bool:
        async with self._refresh_lock:
            if failed_token is not None and len(self.access_token) >= 16 and self.access_token != failed_token:
                return True
            if not self.refresh_token:
                return False
            payload = {
                "clientId": CLIENT_ID,
                "clientSecret": CLIENT_SECRET,
                "refreshToken": self.refresh_token,
            }
            enc = aes_encrypt(json.dumps(payload, separators=(",", ":")), CLIENT_SECRET)
            res_time, req_seq, sign = self._sign_dispatcher("AppRefreshToken", "api-user")
            envelope = {
                "header": {
                    "key": "AppRefreshToken",
                    "resTime": res_time,
                    "reqSeq": req_seq,
                    "channel": "api-user",
                    "sign": sign,
                    "version": "",
                },
                "body": {
                    "param": enc,
                    "clientId": CLIENT_ID,
                    "secret": True,
                },
            }
            s = await self.http()
            async with s.post(
                f"{BASE_API}/api-user/dispatcher",
                json=envelope,
                headers=self._base_headers(""),
                timeout=API_TIMEOUT,
            ) as resp:
                resp.raise_for_status()
                data = await resp.json(content_type=None)
            rsp = data.get("RSP", {})
            if rsp.get("RSP_CODE") == "0000" and rsp.get("DATA"):
                tok = rsp["DATA"]
                if isinstance(tok, str):
                    tok = json.loads(aes_decrypt(tok, CLIENT_SECRET))
                self.access_token = tok["access_token"]
                self.refresh_token = tok["refresh_token"]
                self.save_session()
                log.info("Access token refreshed successfully")
                return True
            log.error("AppRefreshToken failed: %s", rsp.get("RSP_CODE"))
            return False

    async def wohome_dispatch(
        self, key: str, params: dict[str, Any], secret: bool = True, _retry: bool = True
    ) -> dict[str, Any]:
        token = await self._ensure_token()
        payload = dict(params)
        payload.setdefault("clientId", CLIENT_ID)
        res_time, req_seq, sign = self._sign_dispatcher(key, "wohome")
        body: Any = (
            {"param": aes_encrypt(json.dumps(payload, separators=(",", ":")), token), "secret": True}
            if secret
            else payload
        )
        envelope = {
            "header": {
                "key": key,
                "accessToken": token,
                "resTime": res_time,
                "reqSeq": req_seq,
                "channel": "wohome",
                "version": "",
                "sign": sign,
            },
            "body": body,
        }
        s = await self.http()
        need_refresh = False
        async with s.post(
            f"{BASE_API}/wohome/dispatcher",
            json=envelope,
            headers=self._base_headers(token),
            timeout=API_TIMEOUT,
        ) as resp:
            if resp.status == 401 and _retry:
                need_refresh = True
            elif resp.status >= 400:
                raise RuntimeError(f"wohome_dispatch {key} HTTP {resp.status}")
            else:
                data = await resp.json(content_type=None)
        if need_refresh and await self.refresh_access_token(failed_token=token):
            return await self.wohome_dispatch(key, params, secret=secret, _retry=False)
        if need_refresh:
            raise RuntimeError(f"wohome_dispatch {key} HTTP 401 after refresh")

        rsp = data.get("RSP", {})
        if rsp.get("RSP_CODE") == "1001" and _retry:
            if await self.refresh_access_token(failed_token=token):
                return await self.wohome_dispatch(key, params, secret=secret, _retry=False)
        if secret and rsp.get("RSP_CODE") == "0000" and isinstance(rsp.get("DATA"), str) and rsp["DATA"]:
            rsp["DATA"] = json.loads(aes_decrypt(rsp["DATA"], token))
        return data

    async def post_json(self, path: str, body: dict[str, Any], _retry: bool = True) -> dict[str, Any]:
        token = await self._ensure_token()
        s = await self.http()
        need_refresh = False
        async with s.post(
            f"{BASE_API}{path}",
            json=body,
            headers=self._base_headers(token),
            timeout=API_TIMEOUT,
        ) as resp:
            if resp.status == 401 and _retry:
                need_refresh = True
            elif resp.status >= 400:
                raise RuntimeError(f"post_json {path} HTTP {resp.status}")
            else:
                data = await resp.json(content_type=None)
        if need_refresh and await self.refresh_access_token(failed_token=token):
            return await self.post_json(path, body, _retry=False)
        if need_refresh:
            raise RuntimeError(f"post_json {path} HTTP 401 after refresh")

        meta = data.get("meta", {})
        if str(meta.get("code")) == "1001" and _retry:
            if await self.refresh_access_token(failed_token=token):
                return await self.post_json(path, body, _retry=False)
        return data

    async def list_dir(self, dir_id: str = "0", space_type: str = "0") -> dict[str, Any]:
        files: list[dict[str, Any]] = []
        dirs: list[dict[str, Any]] = []
        seen_dir_ids: set[str] = set()
        seen_file_ids: set[str] = set()
        page = 0
        max_pages = 10000
        while page < max_pages:
            res = await self.wohome_dispatch(
                "QueryAllFiles",
                {
                    "spaceType": space_type,
                    "parentDirectoryId": str(dir_id),
                    "pageNum": page,
                    "pageSize": 200,
                    "sortRule": 0,
                },
            )
            rsp = res.get("RSP", {})
            if rsp.get("RSP_CODE") != "0000":
                raise RuntimeError(f"QueryAllFiles failed: {rsp.get('RSP_CODE')}")
            d = rsp.get("DATA") or {}
            batch_files = d.get("files") or []
            batch_dirs = d.get("directorys") or d.get("directories") or []
            if not batch_files and not batch_dirs:
                break
            added = 0
            for item in batch_dirs:
                iid = str(item.get("id", ""))
                if iid not in seen_dir_ids:
                    seen_dir_ids.add(iid)
                    dirs.append(item)
                    added += 1
            for item in batch_files:
                iid = str(item.get("id", ""))
                if iid not in seen_file_ids:
                    seen_file_ids.add(iid)
                    files.append(item)
                    added += 1
            if added == 0:
                break
            page += 1
        return {"dirs": dirs, "files": files}

    async def create_dir(self, parent_id: str, name: str, space_type: str = "0") -> str:
        res = await self.wohome_dispatch(
            "CreateDirectory",
            {
                "spaceType": space_type,
                "parentDirectoryId": str(parent_id),
                "directoryName": name,
                "deviceNo": self.device_no,
            },
        )
        rsp = res.get("RSP", {})
        if rsp.get("RSP_CODE") != "0000":
            raise RuntimeError(f"CreateDirectory failed: {rsp.get('RSP_CODE')}")
        return str(rsp["DATA"]["id"])

    async def get_download_url(self, fid: str, space_type: str = "0") -> str:
        res = await self.wohome_dispatch(
            "GetDownloadUrlV2",
            {"type": "1", "fidList": [fid], "spaceType": space_type},
        )
        rsp = res.get("RSP", {})
        if rsp.get("RSP_CODE") != "0000":
            raise RuntimeError(f"GetDownloadUrlV2 failed: {rsp.get('RSP_CODE')}")
        items = (rsp.get("DATA") or {}).get("list") or []
        if not items or not items[0].get("downloadUrl"):
            raise RuntimeError("GetDownloadUrlV2 returned empty downloadUrl")
        return items[0]["downloadUrl"]

    async def delete_items(
        self, file_ids: list[str] | None = None, dir_ids: list[str] | None = None, space_type: str = "0"
    ) -> dict[str, Any]:
        res = await self.post_json(
            "/wohome/pass/file/batch/createTask",
            {
                "taskType": "DELETE",
                "sourceSpaceType": space_type,
                "sourceFileIds": file_ids or [],
                "sourceDirectoryIds": dir_ids or [],
                "deviceNo": self.device_no,
            },
        )
        if str(res.get("meta", {}).get("code")) != "200":
            raise RuntimeError(f"delete_items failed: {res.get('meta')}")
        return res

    async def move_items(
        self,
        target_dir_id: str,
        file_ids: list[str] | None = None,
        dir_ids: list[str] | None = None,
        space_type: str = "0",
    ) -> dict[str, Any]:
        res = await self.post_json(
            "/wohome/pass/file/batch/createTask",
            {
                "taskType": "MOVE",
                "sourceSpaceType": space_type,
                "targetSpaceType": space_type,
                "sourceFileIds": file_ids or [],
                "sourceDirectoryIds": dir_ids or [],
                "targetDirectoryId": str(target_dir_id),
                "targetFamilyId": "",
                "sourceFamilyId": "",
                "deviceNo": self.device_no,
            },
        )
        if str(res.get("meta", {}).get("code")) != "200":
            raise RuntimeError(f"move_items failed: {res.get('meta')}")
        return res

    async def rename_item(
        self, item_id: str, new_name: str, is_dir: bool, space_type: str = "0"
    ) -> dict[str, Any]:
        res = await self.wohome_dispatch(
            "RenameFileOrDirectory",
            {
                "type": 0 if is_dir else 1,
                "id": str(item_id),
                "name": new_name,
                "spaceType": space_type,
            },
        )
        rsp = res.get("RSP", {})
        if rsp.get("RSP_CODE") != "0000":
            raise RuntimeError(f"rename_item failed: {rsp.get('RSP_CODE')}")
        return res

    async def upload_file(
        self,
        local_path: Path,
        directory_id: str,
        remote_name: str | None = None,
        space_type: str = "0",
    ) -> dict[str, Any]:
        name = remote_name or local_path.name
        s = await self.http()

        for attempt in range(2):
            token = await self._ensure_token()
            need_retry = False
            last_res: dict[str, Any] = {}

            with local_path.open("rb") as f:
                file_size = os.fstat(f.fileno()).st_size
                if file_size == 0:
                    raise ValueError("WoCloud upload2C does not support 0-byte files")

                unique_id = f"{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
                total_part = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
                batch_no = f"{int(time.time() * 1000)}{random.randint(100, 999)}"
                file_info_obj = {
                    "batchNo": batch_no,
                    "fileName": name,
                    "fileSize": file_size,
                    "fileType": "5",
                    "directoryId": str(directory_id),
                    "spaceType": space_type,
                    "deviceNo": self.device_no,
                }
                file_info_enc = aes_encrypt(
                    json.dumps(file_info_obj, separators=(",", ":")), token
                )

                for idx in range(total_part):
                    data_bytes = await asyncio.to_thread(f.read, CHUNK_SIZE)
                    form = aiohttp.FormData()
                    form.add_field("accessToken", token)
                    form.add_field("uniqueId", unique_id)
                    form.add_field("fileName", name)
                    form.add_field("fileSize", str(file_size))
                    form.add_field("totalPart", str(total_part))
                    form.add_field("partSize", str(len(data_bytes)))
                    form.add_field("partIndex", str(idx + 1))
                    form.add_field("channel", "wocloud")
                    form.add_field("directoryId", str(directory_id))
                    form.add_field("fileInfo", file_info_enc)
                    form.add_field("file", data_bytes, filename=name, content_type="application/octet-stream")
                    async with s.post(UPLOAD_URL, data=form, timeout=UPLOAD_CHUNK_TIMEOUT) as resp:
                        if resp.status == 401 and attempt == 0:
                            if await self.refresh_access_token(failed_token=token):
                                need_retry = True
                                break
                        if resp.status >= 400:
                            raise RuntimeError(f"upload2C HTTP {resp.status} at part {idx + 1}/{total_part}")
                        last_res = await resp.json(content_type=None)
                    code = str(last_res.get("code", ""))
                    if code == "1001" and attempt == 0:
                        if await self.refresh_access_token(failed_token=token):
                            need_retry = True
                            break
                    if code != "0000":
                        raise RuntimeError(f"upload2C failed at part {idx + 1}/{total_part}: code={code}")

            if not need_retry:
                return last_res

        raise RuntimeError("upload2C failed after token refresh retry")


async def _cli_login(phone: str) -> None:
    c = WoCloudClient()
    try:
        res = await c.send_sms_code(phone)
        if res.get("RSP", {}).get("RSP_CODE") != "0000":
            raise SystemExit(f"Failed to send SMS: {res}")
        code = input("Enter 6-digit SMS code: ").strip()
        login_res = await c.login_sms(phone, code)
        yp = login_res.get("result", {}).get("yunPanRsp", {})
        if yp.get("RSP_CODE") != "0000":
            raise SystemExit(f"Login failed: {login_res}")
        print(f"Login succeeded. Session saved to {c.session_path}")
    finally:
        await c.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="WoCloud PC API client")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_login = sub.add_parser("login", help="Sign in with SMS code and save session.json")
    p_login.add_argument("--phone", required=True, help="Mobile phone number")
    args = parser.parse_args()
    if args.cmd == "login":
        asyncio.run(_cli_login(args.phone))
