import asyncio
import base64
import hashlib
import io
import json
import logging
import os
import random
import tempfile
import threading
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

# 8 MiB chunks, 3 concurrent parts (official client uses 16 MiB x 3)
CHUNK_SIZE = 8 * 1024 * 1024  # 8 MiB
UPLOAD_CONCURRENCY = 3
MAX_UPLOAD_PART_ATTEMPTS = 4
MAX_READ_ATTEMPTS = 3

API_TIMEOUT = aiohttp.ClientTimeout(total=30, connect=15)
UPLOAD_CHUNK_TIMEOUT = aiohttp.ClientTimeout(total=600, connect=30, sock_read=120)
DOWNLOAD_TIMEOUT = aiohttp.ClientTimeout(total=None, connect=30, sock_connect=30, sock_read=120)

TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
PERMANENT_UPLOAD_HTTP_STATUSES = frozenset({400, 403, 404, 413, 415, 501})


class WoCloudAPIError(RuntimeError):
    """Typed error for WoCloud API error codes mapped to HTTP statuses."""

    def __init__(self, op: str, code: str, message: str = "", http_status: int = 502):
        self.op = op
        self.code = str(code)
        self.message = message
        self.http_status = http_status
        detail = f"{op} failed: {self.code}"
        if message:
            detail = f"{detail} ({message})"
        super().__init__(detail)


def _map_code_to_http(code: str) -> int:
    code = str(code)
    if code == "1001":
        return 401  # Unauthorized / expired session
    if code == "2001":
        return 507  # Insufficient Storage
    if code in ("130007", "130012", "130027", "5056", "5057"):
        return 409  # Name/state conflict / non-empty constraint / already exists
    if code in ("1009", "4444"):
        return 400  # Invalid name / length / sensitive-word rejected
    if code in ("500010001", "500010006", "500010007", "500010008"):
        return 423  # Locked / temporarily busy
    return 502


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


def _fsync_dir(dir_path: Path) -> None:
    try:
        dfd = os.open(dir_path, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass


def _pread_slice(fd: int, lock: threading.Lock, offset: int, size: int) -> bytes:
    buf = bytearray()
    if hasattr(os, "pread"):
        while len(buf) < size:
            chunk = os.pread(fd, size - len(buf), offset + len(buf))
            if not chunk:
                break
            buf.extend(chunk)
        return bytes(buf)
    with lock:
        os.lseek(fd, offset, os.SEEK_SET)
        while len(buf) < size:
            chunk = os.read(fd, size - len(buf))
            if not chunk:
                break
            buf.extend(chunk)
        return bytes(buf)


def _retry_delay(attempt: int, retry_after: Optional[str] = None) -> float:
    if retry_after:
        try:
            return min(max(float(retry_after), 0.2), 30.0)
        except ValueError:
            pass
    return min(0.5 * (2**attempt) + random.uniform(0.0, 0.3), 10.0)


def _extract_upload_item(res: dict[str, Any], name: str, file_size: int, parent_id: str) -> Optional[dict[str, Any]]:
    """Best-effort extraction of item metadata from an upload2C response."""
    data = res.get("data") or res.get("DATA")
    if not isinstance(data, dict):
        return None
    item_id = data.get("id") or data.get("fileId") or data.get("wcFileId")
    fid = data.get("fid")
    if not item_id or not fid:
        return None
    now_ms = int(time.time() * 1000)
    return {
        "id": str(item_id),
        "fid": str(fid),
        "name": str(data.get("fileName") or data.get("name") or name),
        "size": int(data.get("fileSize") or file_size),
        "type": 1,
        "fileVersion": data.get("fileVersion") or 1,
        "parentDirectoryId": str(parent_id),
        "modifyTime": data.get("modifyTime") or now_ms,
        "createTime": data.get("createTime") or now_ms,
    }


class WoCloudClient:
    def __init__(self, session_path: Optional[Path] = None):
        state_dir = Path(os.environ.get("WOCLOUD_STATE_DIR", str(Path.home() / "wocloud-webdav")))
        self.session_path = session_path or state_dir / "session.json"
        self.access_token: str = ""
        self.refresh_token: str = ""
        self.device_no: str = str(uuid.uuid4())
        self.user_info: dict[str, Any] = {}
        self.session_updated_at: Optional[int] = None
        self.stats: dict[str, int] = {
            "api_calls": 0,
            "token_refreshes": 0,
            "token_refresh_failures": 0,
            "upload_parts_ok": 0,
            "upload_part_retries": 0,
            "upload_bytes_sent": 0,
            "recycle_purged": 0,
        }
        self.active_uploads: dict[str, dict[str, Any]] = {}
        self._refresh_lock = asyncio.Lock()
        self._session_lock = asyncio.Lock()
        self._http: Optional[aiohttp.ClientSession] = None
        self._dl_http: Optional[aiohttp.ClientSession] = None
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
            updated_at = data.get("updated_at")
            self.session_updated_at = int(updated_at) if updated_at is not None else None
        except Exception as e:
            log.warning("Failed to load %s: %s", self.session_path, e)

    def save_session(self) -> None:
        self.session_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        now_ts = int(time.time())
        self.session_updated_at = now_ts
        payload = json.dumps(
            {
                "access_token": self.access_token,
                "refresh_token": self.refresh_token,
                "device_no": self.device_no,
                "user_info": self.user_info,
                "updated_at": now_ts,
            },
            ensure_ascii=False,
            indent=2,
        )
        fd, tmp_name = tempfile.mkstemp(dir=self.session_path.parent, prefix=".session.")
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            os.chmod(tmp_path, 0o600)
            tmp_path.replace(self.session_path)
            _fsync_dir(self.session_path.parent)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

    async def http(self) -> aiohttp.ClientSession:
        if self._http is not None and not self._http.closed:
            return self._http
        async with self._session_lock:
            if self._http is None or self._http.closed:
                connector = aiohttp.TCPConnector(limit=64, limit_per_host=32)
                self._http = aiohttp.ClientSession(connector=connector, timeout=API_TIMEOUT)
            return self._http

    async def download_http(self) -> aiohttp.ClientSession:
        """Separate HTTP pool for long-lived GET streams so control/upload calls are never starved."""
        if self._dl_http is not None and not self._dl_http.closed:
            return self._dl_http
        async with self._session_lock:
            if self._dl_http is None or self._dl_http.closed:
                connector = aiohttp.TCPConnector(limit=32, limit_per_host=16)
                self._dl_http = aiohttp.ClientSession(
                    connector=connector, timeout=DOWNLOAD_TIMEOUT, auto_decompress=False
                )
            return self._dl_http

    async def close(self) -> None:
        async with self._session_lock:
            if self._http and not self._http.closed:
                await self._http.close()
            if self._dl_http and not self._dl_http.closed:
                await self._dl_http.close()

    def _base_headers(self, token: Optional[str] = None) -> dict[str, str]:
        tok = self.access_token if token is None else token
        h = {
            "User-Agent": f"WoCloudPC/{PC_VERSION} ({PC_OS})",
            "Accept": "application/json, text/plain, */*",
            "platform": "4",
            "pc-os": PC_OS,
            "pc-version": PC_VERSION,
            "Client-Id": CLIENT_ID,
            "X-YP-Client-Id": CLIENT_ID,
            "X-YP-App-Version": PC_VERSION,
            "X-YP-Client-OS": PC_OS,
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
                self.stats["token_refreshes"] += 1
                log.info("Access token refreshed successfully")
                return True
            self.stats["token_refresh_failures"] += 1
            log.error("AppRefreshToken failed: %s", rsp.get("RSP_CODE"))
            return False

    async def wohome_dispatch(
        self,
        key: str,
        params: dict[str, Any],
        secret: bool = True,
        _retry: bool = True,
        idempotent: bool = False,
    ) -> dict[str, Any]:
        max_attempts = MAX_READ_ATTEMPTS if idempotent else 1
        s = await self.http()
        for attempt in range(max_attempts):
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
            need_refresh = False
            retry_after: Optional[str] = None
            data: Optional[dict[str, Any]] = None
            try:
                self.stats["api_calls"] += 1
                async with s.post(
                    f"{BASE_API}/wohome/dispatcher",
                    json=envelope,
                    headers=self._base_headers(token),
                    timeout=API_TIMEOUT,
                ) as resp:
                    if resp.status == 401 and _retry:
                        need_refresh = True
                    elif resp.status in TRANSIENT_HTTP_STATUSES and attempt + 1 < max_attempts:
                        retry_after = resp.headers.get("Retry-After")
                    elif resp.status >= 400:
                        raise RuntimeError(f"wohome_dispatch {key} HTTP {resp.status}")
                    else:
                        data = await resp.json(content_type=None)
            except (aiohttp.ClientError, aiohttp.ContentTypeError, asyncio.TimeoutError, json.JSONDecodeError):
                if attempt + 1 >= max_attempts:
                    raise
                await asyncio.sleep(_retry_delay(attempt))
                continue

            if need_refresh:
                if await self.refresh_access_token(failed_token=token):
                    return await self.wohome_dispatch(
                        key, params, secret=secret, _retry=False, idempotent=idempotent
                    )
                raise RuntimeError(f"wohome_dispatch {key} HTTP 401 after refresh")

            if data is not None:
                rsp = data.get("RSP", {})
                if str(rsp.get("RSP_CODE", "")) == "1001" and _retry:
                    if await self.refresh_access_token(failed_token=token):
                        return await self.wohome_dispatch(
                            key, params, secret=secret, _retry=False, idempotent=idempotent
                        )
                if (
                    secret
                    and str(rsp.get("RSP_CODE", "")) == "0000"
                    and isinstance(rsp.get("DATA"), str)
                    and rsp["DATA"]
                ):
                    rsp["DATA"] = json.loads(aes_decrypt(rsp["DATA"], token))
                return data

            await asyncio.sleep(_retry_delay(attempt, retry_after))

        raise RuntimeError(f"wohome_dispatch {key} exhausted retries")

    async def post_json(
        self, path: str, body: dict[str, Any], _retry: bool = True, idempotent: bool = False
    ) -> dict[str, Any]:
        max_attempts = MAX_READ_ATTEMPTS if idempotent else 1
        s = await self.http()
        for attempt in range(max_attempts):
            token = await self._ensure_token()
            need_refresh = False
            retry_after: Optional[str] = None
            data: Any = None
            try:
                self.stats["api_calls"] += 1
                async with s.post(
                    f"{BASE_API}{path}",
                    json=body,
                    headers=self._base_headers(token),
                    timeout=API_TIMEOUT,
                ) as resp:
                    if resp.status == 401 and _retry:
                        need_refresh = True
                    elif resp.status in TRANSIENT_HTTP_STATUSES and attempt + 1 < max_attempts:
                        retry_after = resp.headers.get("Retry-After")
                    elif resp.status >= 400:
                        raise RuntimeError(f"post_json {path} HTTP {resp.status}")
                    else:
                        data = await resp.json(content_type=None)
            except (aiohttp.ClientError, aiohttp.ContentTypeError, asyncio.TimeoutError, json.JSONDecodeError):
                if attempt + 1 >= max_attempts:
                    raise
                await asyncio.sleep(_retry_delay(attempt))
                continue

            if need_refresh:
                if await self.refresh_access_token(failed_token=token):
                    return await self.post_json(path, body, _retry=False, idempotent=idempotent)
                raise RuntimeError(f"post_json {path} HTTP 401 after refresh")

            if data is not None:
                if not isinstance(data, dict):
                    raise RuntimeError(f"post_json {path} returned unexpected payload")
                meta = data.get("meta")
                if isinstance(meta, dict) and str(meta.get("code")) == "1001" and _retry:
                    if await self.refresh_access_token(failed_token=token):
                        return await self.post_json(path, body, _retry=False, idempotent=idempotent)
                return data

            await asyncio.sleep(_retry_delay(attempt, retry_after))

        raise RuntimeError(f"post_json {path} exhausted retries")

    async def list_dir_page(
        self,
        dir_id: str = "0",
        page: int = 0,
        page_size: int = 200,
        sort_rule: int = 1,
        space_type: str = "0",
    ) -> dict[str, Any]:
        res = await self.wohome_dispatch(
            "QueryAllFiles",
            {
                "spaceType": space_type,
                "parentDirectoryId": str(dir_id),
                "pageNum": page,
                "pageSize": page_size,
                "sortRule": sort_rule,
            },
            idempotent=True,
        )
        rsp = res.get("RSP", {})
        code = str(rsp.get("RSP_CODE", ""))
        if code != "0000":
            raise WoCloudAPIError("QueryAllFiles", code, str(rsp.get("RSP_DESC", "")), _map_code_to_http(code))
        return rsp.get("DATA") or {}

    async def find_recent_item(
        self,
        dir_id: str,
        name: str,
        page_size: int = 50,
        space_type: str = "0",
    ) -> Optional[dict[str, Any]]:
        """Fast 1-page lookup using sortRule=0 (createTime descending) for newly created items."""
        d = await self.list_dir_page(dir_id=dir_id, page=0, page_size=page_size, sort_rule=0, space_type=space_type)
        for item in d.get("files") or []:
            if item.get("name") == name:
                return dict(item)
        for item in d.get("directorys") or d.get("directories") or []:
            if item.get("name") == name:
                item_copy = dict(item)
                item_copy["type"] = 0
                return item_copy
        return None

    async def list_dir(self, dir_id: str = "0", space_type: str = "0") -> dict[str, Any]:
        files: list[dict[str, Any]] = []
        dirs: list[dict[str, Any]] = []
        seen_dir_ids: set[str] = set()
        seen_file_ids: set[str] = set()
        page = 0
        max_pages = 10000
        prev_sig: Optional[tuple[tuple[str, ...], tuple[str, ...]]] = None
        repeat_count = 0
        # sortRule=1 (name ascending) keeps offset pagination stable during concurrent inserts
        while page < max_pages:
            d = await self.list_dir_page(dir_id=dir_id, page=page, page_size=200, sort_rule=1, space_type=space_type)
            batch_files = d.get("files") or []
            batch_dirs = d.get("directorys") or d.get("directories") or []
            if not batch_files and not batch_dirs:
                break
            dir_sig = tuple(str(item.get("id") or item.get("name", "")) for item in batch_dirs)
            file_sig = tuple(str(item.get("id") or item.get("fid") or item.get("name", "")) for item in batch_files)
            sig = (dir_sig, file_sig)
            if sig == prev_sig:
                repeat_count += 1
                if repeat_count >= 2:
                    log.warning("Stopping pagination for dir %s after repeated identical pages", dir_id)
                    break
            else:
                prev_sig = sig
                repeat_count = 0
            for idx, item in enumerate(batch_dirs):
                iid = str(item.get("id") or f"dir:{item.get('name', '')}:{page}:{idx}")
                if iid not in seen_dir_ids:
                    seen_dir_ids.add(iid)
                    d_item = dict(item)
                    d_item["type"] = 0
                    dirs.append(d_item)
            # QueryAllFiles returns both dirs (type=0) and files (type=1) inside DATA.files
            for idx, item in enumerate(batch_files):
                if item.get("type") == 0:
                    iid = str(item.get("id") or f"dir:{item.get('name', '')}:{page}:{idx}")
                    if iid not in seen_dir_ids:
                        seen_dir_ids.add(iid)
                        dirs.append(dict(item))
                else:
                    iid = str(item.get("id") or item.get("fid") or f"file:{item.get('name', '')}:{page}:{idx}")
                    if iid not in seen_file_ids:
                        seen_file_ids.add(iid)
                        files.append(item)
            page += 1
        return {"dirs": dirs, "files": files}

    async def get_item_detail(self, item_id: str, is_dir: bool = False) -> Optional[dict[str, Any]]:
        res = await self.wohome_dispatch(
            "QueryMappedDiskFileById",
            {"id": str(item_id), "type": 0 if is_dir else 1},
            idempotent=True,
        )
        rsp = res.get("RSP", {})
        if str(rsp.get("RSP_CODE", "")) != "0000":
            return None
        data = rsp.get("DATA")
        return dict(data) if isinstance(data, dict) else None

    async def get_storage_info(self) -> dict[str, Any]:
        res = await self.post_json("/api/bff/member/info/card/storage", {}, idempotent=True)
        meta = res.get("meta") if isinstance(res.get("meta"), dict) else {}
        if str(meta.get("code", "")) != "200":
            code = str(meta.get("code", ""))
            raise WoCloudAPIError("storage", code, str(meta.get("message", "")), _map_code_to_http(code))
        result = res.get("result")
        return dict(result) if isinstance(result, dict) else {}

    async def create_dir(self, parent_id: str, name: str, space_type: str = "0") -> str:
        res = await self.wohome_dispatch(
            "CreateDirectory",
            {
                "spaceType": space_type,
                "parentDirectoryId": str(parent_id),
                "directoryName": name,
                "deviceNo": self.device_no,
                "clientType": 1,
            },
        )
        rsp = res.get("RSP", {})
        code = str(rsp.get("RSP_CODE", ""))
        if code != "0000":
            raise WoCloudAPIError("CreateDirectory", code, str(rsp.get("RSP_DESC", "")), _map_code_to_http(code))
        return str(rsp["DATA"]["id"])

    async def get_download_url(self, fid: str, space_type: str = "0") -> str:
        res = await self.wohome_dispatch(
            "GetDownloadUrlV2",
            {"type": "1", "fidList": [fid], "spaceType": space_type},
            idempotent=True,
        )
        rsp = res.get("RSP", {})
        code = str(rsp.get("RSP_CODE", ""))
        if code != "0000":
            raise WoCloudAPIError("GetDownloadUrlV2", code, str(rsp.get("RSP_DESC", "")), _map_code_to_http(code))
        items = (rsp.get("DATA") or {}).get("list") or []
        if not items or not items[0].get("downloadUrl"):
            raise RuntimeError("GetDownloadUrlV2 returned empty downloadUrl")
        return items[0]["downloadUrl"]

    async def _run_batch_task(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(3):
            res = await self.post_json("/wohome/pass/file/batch/createTask", body)
            meta = res.get("meta") if isinstance(res.get("meta"), dict) else {}
            code = str(meta.get("code", ""))
            msg = str(meta.get("message") or meta.get("msg") or "")
            if code == "500010006" and attempt < 2:
                await asyncio.sleep(0.5 * (attempt + 1))
                continue
            if code != "200":
                raise WoCloudAPIError(op, code, msg, _map_code_to_http(code))
            result = res.get("result")
            if isinstance(result, dict) and result.get("success") is False:
                raise WoCloudAPIError(op, "task_failed", str(result.get("failMessage") or msg), 502)
            return res
        raise RuntimeError(f"{op} exhausted retries")

    async def delete_items(
        self, file_ids: list[str] | None = None, dir_ids: list[str] | None = None, space_type: str = "0"
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "taskType": "DELETE",
            "sourceSpaceType": space_type,
            "targetSpaceType": space_type,
            "sourceFileIds": file_ids or [],
            "sourceDirectoryIds": dir_ids or [],
            "targetDirectoryId": "",
            "targetFamilyId": "",
            "sourceFamilyId": "",
            "deviceNo": self.device_no,
        }
        return await self._run_batch_task("delete_items", body)

    async def purge_recycle_items(self, item_ids: set[str]) -> int:
        """Best-effort permanent purge from WoCloud recycle bin by original item IDs."""
        if not item_ids:
            return 0
        target_ids = {str(x) for x in item_ids}
        res = await self.wohome_dispatch(
            "QueryRecycleData",
            {"pageNo": 1, "pageSize": 50, "sortRule": 0},
            idempotent=True,
        )
        rsp = res.get("RSP", {})
        if str(rsp.get("RSP_CODE", "")) != "0000":
            return 0
        data = rsp.get("DATA") or []
        delete_nos = [
            str(entry["deleteNo"])
            for entry in data
            if isinstance(entry, dict)
            and str(entry.get("id", "")) in target_ids
            and entry.get("deleteNo")
        ]
        if not delete_nos:
            return 0
        del_res = await self.wohome_dispatch("DeleteRecycleData", {"deleteNos": delete_nos})
        del_rsp = del_res.get("RSP", {})
        if str(del_rsp.get("RSP_CODE", "")) != "0000":
            log.warning("DeleteRecycleData returned %s", del_rsp.get("RSP_CODE"))
            return 0
        self.stats["recycle_purged"] += len(delete_nos)
        return len(delete_nos)

    async def move_items(
        self,
        target_dir_id: str,
        file_ids: list[str] | None = None,
        dir_ids: list[str] | None = None,
        space_type: str = "0",
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "taskType": "MOVE",
            "sourceSpaceType": space_type,
            "targetSpaceType": space_type,
            "sourceFileIds": file_ids or [],
            "sourceDirectoryIds": dir_ids or [],
            "targetDirectoryId": str(target_dir_id),
            "targetFamilyId": "",
            "sourceFamilyId": "",
            "deviceNo": self.device_no,
        }
        return await self._run_batch_task("move_items", body)

    async def rename_item(
        self, item_id: str, new_name: str, is_dir: bool, space_type: str = "0"
    ) -> dict[str, Any]:
        for attempt in range(3):
            res = await self.wohome_dispatch(
                "RenameFileOrDirectory",
                {
                    "type": 0 if is_dir else 1,
                    "id": str(item_id),
                    "name": new_name,
                    "spaceType": space_type,
                    "deviceNo": self.device_no,
                    "clientType": 1,
                },
            )
            rsp = res.get("RSP", {})
            code = str(rsp.get("RSP_CODE", ""))
            if code == "500010006" and attempt < 2:
                await asyncio.sleep(0.5 * (attempt + 1))
                continue
            if code != "0000":
                raise WoCloudAPIError(
                    "RenameFileOrDirectory", code, str(rsp.get("RSP_DESC", "")), _map_code_to_http(code)
                )
            return res
        raise RuntimeError("RenameFileOrDirectory exhausted retries")

    async def _upload_part(
        self,
        fd: int,
        fd_lock: threading.Lock,
        file_size: int,
        name: str,
        directory_id: str,
        space_type: str,
        unique_id: str,
        batch_no: str,
        idx: int,
        total_part: int,
    ) -> dict[str, Any]:
        offset = idx * CHUNK_SIZE
        part_size = min(CHUNK_SIZE, file_size - offset)
        data_bytes = await asyncio.to_thread(_pread_slice, fd, fd_lock, offset, part_size)
        s = await self.http()
        cached_token = ""
        file_info_enc = ""

        for attempt in range(MAX_UPLOAD_PART_ATTEMPTS):
            token = await self._ensure_token()
            if token != cached_token:
                file_info_obj = {
                    "batchNo": batch_no,
                    "fileName": name,
                    "fileSize": file_size,
                    "fileType": "5",
                    "directoryId": str(directory_id),
                    "spaceType": space_type,
                    "deviceNo": self.device_no,
                }
                file_info_enc = aes_encrypt(json.dumps(file_info_obj, separators=(",", ":")), token)
                cached_token = token

            form = aiohttp.FormData()
            form.add_field("accessToken", token)
            form.add_field("uniqueId", unique_id)
            form.add_field("fileName", name)
            form.add_field("psToken", "")
            form.add_field("fileSize", str(file_size))
            form.add_field("totalPart", str(total_part))
            form.add_field("partSize", str(len(data_bytes)))
            form.add_field("partIndex", str(idx + 1))
            form.add_field("channel", "wocloud")
            form.add_field("directoryId", str(directory_id))
            form.add_field("fileInfo", file_info_enc)
            form.add_field("file", io.BytesIO(data_bytes), filename=name, content_type="application/octet-stream")

            need_refresh = False
            retry_after: Optional[str] = None
            try:
                async with s.post(UPLOAD_URL, data=form, timeout=UPLOAD_CHUNK_TIMEOUT) as resp:
                    if resp.status == 401 and attempt + 1 < MAX_UPLOAD_PART_ATTEMPTS:
                        need_refresh = True
                    elif resp.status in PERMANENT_UPLOAD_HTTP_STATUSES:
                        raise RuntimeError(f"upload2C HTTP {resp.status} at part {idx + 1}/{total_part}")
                    elif resp.status in TRANSIENT_HTTP_STATUSES and attempt + 1 < MAX_UPLOAD_PART_ATTEMPTS:
                        retry_after = resp.headers.get("Retry-After")
                        self.stats["upload_part_retries"] += 1
                        active = self.active_uploads.get(unique_id)
                        if active is not None:
                            active["retries"] += 1
                        log.warning(
                            "Transient upload2C HTTP %s at part %d/%d (attempt %d/%d); retrying",
                            resp.status,
                            idx + 1,
                            total_part,
                            attempt + 1,
                            MAX_UPLOAD_PART_ATTEMPTS,
                        )
                    elif resp.status >= 400:
                        raise RuntimeError(f"upload2C HTTP {resp.status} at part {idx + 1}/{total_part}")
                    else:
                        part_res = await resp.json(content_type=None)
                        code = str(part_res.get("code", ""))
                        if code == "1001" and attempt + 1 < MAX_UPLOAD_PART_ATTEMPTS:
                            need_refresh = True
                        elif code != "0000":
                            raise WoCloudAPIError(
                                "upload2C",
                                code,
                                str(part_res.get("msg", "")),
                                _map_code_to_http(code),
                            )
                        else:
                            self.stats["upload_parts_ok"] += 1
                            self.stats["upload_bytes_sent"] += len(data_bytes)
                            active = self.active_uploads.get(unique_id)
                            if active is not None:
                                active["parts_done"] += 1
                                active["bytes_sent"] += len(data_bytes)
                            return part_res
            except (aiohttp.ClientError, aiohttp.ContentTypeError, asyncio.TimeoutError, json.JSONDecodeError) as e:
                if attempt + 1 >= MAX_UPLOAD_PART_ATTEMPTS:
                    raise
                self.stats["upload_part_retries"] += 1
                active = self.active_uploads.get(unique_id)
                if active is not None:
                    active["retries"] += 1
                log.warning(
                    "Transient upload2C error (%s) at part %d/%d (attempt %d/%d); retrying",
                    type(e).__name__,
                    idx + 1,
                    total_part,
                    attempt + 1,
                    MAX_UPLOAD_PART_ATTEMPTS,
                )
                await asyncio.sleep(_retry_delay(attempt))
                continue

            if need_refresh:
                if not await self.refresh_access_token(failed_token=token):
                    raise RuntimeError(f"upload2C token refresh failed at part {idx + 1}/{total_part}")
                continue

            await asyncio.sleep(_retry_delay(attempt, retry_after))

        raise RuntimeError(f"upload2C failed at part {idx + 1}/{total_part} after retries")

    async def upload_file(
        self,
        local_path: Path,
        directory_id: str,
        remote_name: str | None = None,
        space_type: str = "0",
    ) -> dict[str, Any]:
        name = remote_name or local_path.name
        await self._ensure_token()
        unique_id = f"{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
        batch_no = f"{int(time.time() * 1000)}{random.randint(100, 999)}"
        fd_lock = threading.Lock()
        sem = asyncio.Semaphore(UPLOAD_CONCURRENCY)

        with local_path.open("rb") as f:
            fd = f.fileno()
            file_size = os.fstat(fd).st_size
            if file_size == 0:
                raise ValueError("WoCloud upload2C does not support 0-byte files")

            total_part = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
            self.active_uploads[unique_id] = {
                "id": unique_id,
                "remote_name": name,
                "directory_id": str(directory_id),
                "file_size": file_size,
                "parts_done": 0,
                "total_parts": total_part,
                "bytes_sent": 0,
                "retries": 0,
                "started_at": time.time(),
            }

            async def run_part(idx: int) -> dict[str, Any]:
                async with sem:
                    return await self._upload_part(
                        fd,
                        fd_lock,
                        file_size,
                        name,
                        directory_id,
                        space_type,
                        unique_id,
                        batch_no,
                        idx,
                        total_part,
                    )

            try:
                # Upload parts 1..N-1 concurrently (3-way like official client), then final part N last
                # so server-side assembly sees all prior parts and returns the authoritative completion response.
                if total_part > 1:
                    tasks = [asyncio.create_task(run_part(idx)) for idx in range(total_part - 1)]
                    try:
                        await asyncio.gather(*tasks)
                    except BaseException:
                        for t in tasks:
                            if not t.done():
                                t.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                        raise
                last_res = await run_part(total_part - 1)
            finally:
                self.active_uploads.pop(unique_id, None)

        out = dict(last_res)
        item = _extract_upload_item(last_res, name=name, file_size=file_size, parent_id=str(directory_id))
        if item is not None:
            out["_item"] = item
        return out

    def metrics_snapshot(self) -> dict[str, Any]:
        """Return sanitized client telemetry and active upload progress (never exposes credentials)."""
        now = time.time()
        uploads = []
        for entry in self.active_uploads.values():
            elapsed = max(now - entry["started_at"], 0.001)
            uploads.append(
                {
                    "id": entry["id"],
                    "remote_name": entry["remote_name"],
                    "file_size": entry["file_size"],
                    "parts_done": entry["parts_done"],
                    "total_parts": entry["total_parts"],
                    "bytes_sent": entry["bytes_sent"],
                    "retries": entry["retries"],
                    "elapsed_s": round(elapsed, 1),
                    "rate_bps": int(entry["bytes_sent"] / elapsed),
                }
            )
        return {
            "has_access_token": bool(self.access_token),
            "has_refresh_token": bool(self.refresh_token),
            "session_updated_at": self.session_updated_at,
            "stats": dict(self.stats),
            "active_uploads": uploads,
        }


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
