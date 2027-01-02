# AGENTS.md

Guidelines and non-obvious protocol/deployment invariants for working on `wocloud-webdav`.

## Architecture

- `wocloud.py`: Async WoCloud PC client (`2.8.16` protocol) — AES-128-CBC (`wNSOYIB1k1DjY5lA`), MD5 dispatcher signing, `AppRefreshToken` singleflight refresh, 8 MiB 3-way parallel `upload2C`, `GetDownloadUrlV2`, and `sortRule=1` stable `QueryAllFiles` pagination.
- `webdav_server.py`: Local `aiohttp` WebDAV bridge (`127.0.0.1:18080`) designed for `rclone` (`type = webdav` + optional `crypt`/`chunker`).
- `deploy/`: Sanitized systemd system units, `wait-dav.sh`, and `rclone.conf.example`.

## Critical Invariants (Do Not Break)

1. **Single instance per `session.json`**: `AppRefreshToken` rotates `refresh_token`. Never run multiple `wocloud-webdav` processes sharing the same account/session. Always snapshot `token` before `await` and pass `failed_token` to `refresh_access_token()`.
2. **100-character name limit, mixed case-sensitivity, & censor restrictions**: WoCloud silently truncates directory names > 100 characters and rejects certain symbol-block Unicode characters (e.g., `base32768`) with `RSP_CODE 1009` (`CreateDirectory`) or HTTP `500` (`upload2C`). `CreateDirectory` is **case-sensitive** and returns `130007` on exact-case collision; `RenameFileOrDirectory` (`130012`) and `upload2C` (in-place `fileVersion` bump) are **case-insensitive but case-preserving**. `RenameFileOrDirectory` and `CreateDirectory` enforce the `4444` sensitive-word filter, whereas `upload2C` bypasses it.
   - Keep remote temp names short and fixed-length (`.wctmp-<12hex>`, `.wcmv-<12hex>`, `.wcbak-<12hex>`), and filter them out of `PROPFIND`.
   - `handle_mkcol` keeps a case-insensitive pre-check so `SubA`/`suba` pairs aren't created (which break `RenameFileOrDirectory`), and maps `130007`/`130012` -> `409` (`405` on `MKCOL`).
   - Keep PC REST headers (`platform`, `pc-os`, `pc-version`, `Client-Id`, `X-YP-Client-Id`, `accessToken`, `accesstoken`, `Access-Token`, `X-YP-Access-Token`) in `_base_headers()` — `/wohome/pass/file/batch/createTask` rejects requests with bare HTTP 400 when omitted. **Do not** send `clientType: 1` (or `notEmptyDir`) on `batch/createTask` (`DELETE`/`MOVE`), as `clientType: 1` triggers `5056` ("当前文件夹下级存在文件不支持删除") on recursive non-empty directory deletion.
   - Recommend `filename_encoding = base64` for `rclone crypt` (safe up to 63 UTF-8 plaintext bytes, or 39 bytes behind `chunker`; safe on case-preserving storage due to negligible AES-EME case-fold collision risk).
3. **Timestamps are `YYYYMMDDHHMMSS` (UTC+8)**: `QueryAllFiles` returns 14-digit strings (`DATA.files` mixes `type=0` dirs and `type=1` files), not Unix epoch timestamps. Convert to UTC before `email.utils.format_datetime(..., usegmt=True)`.
4. **0-byte file limitation**: WoCloud `upload2C` rejects 0-byte uploads (`"文件大小为0"`). `webdav_server.py` tracks 0-byte files in `zero_files.json` under `WOCLOUD_STATE_DIR` and must propagate write errors rather than faking success.
5. **Locking, caching, quota & recycle-bin cleanup**: Never hold `_get_dir_lock(parent_id)` across `upload_file()`. New files upload directly via `upload2C(remote_name=name)`; overwrites swap via `.wctmp-*` -> `.wcbak-*` -> `name` and purge replaced `.wcbak-*`/`.wctmp-*` IDs from `QueryRecycleData`/`DeleteRecycleData` outside the lock so old `fileVersion`s and trash entries do not leak `usedSpace` quota. Known `4444` filenames fall back cleanly to direct `upload2C`. Update `_dir_cache` in place under lock instead of invalidating on every write. Always use `AsyncExitStack` when acquiring multiple directory locks in `handle_move` (sorted by `dir_id`). Keep `/_wocloud` and `/_wocloud/*` reserved in `dispatch()` for read-only observability, `healthz`, and safe `cache/clear` (never expose tokens or credentials there, and preserve `_zero_by_parent` on cache clear).
6. **Systemd FUSE unit sandboxing**: Keep `NoNewPrivileges=yes`, `ProtectSystem=strict`, `ProtectHome=yes`, etc. on `wocloud-webdav.service`. **Do not** add `PrivateTmp=`, `ProtectSystem=`, `ProtectHome=`, or `NoNewPrivileges=yes` to `wocloud-mount*.service` when running as a non-root user—systemd's mount-namespace sandboxing implies `NoNewPrivileges`, which blocks setuid `/usr/bin/fusermount3`.
7. **Privacy**: Never commit `session.json`, `zero_files.json`, `rclone.conf`, phone numbers, tokens, or environment-specific paths/hostnames.
