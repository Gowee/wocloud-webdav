# AGENTS.md

Guidelines and non-obvious protocol/deployment invariants for working on `wocloud-webdav`.

## Architecture

- `wocloud.py`: Async WoCloud PC client (`2.8.16` protocol) — AES-128-CBC (`wNSOYIB1k1DjY5lA`), MD5 dispatcher signing, `AppRefreshToken` singleflight refresh, 8 MiB 3-way parallel `upload2C`, `GetDownloadUrlV2`, and `sortRule=1` stable `QueryAllFiles` pagination.
- `webdav_server.py`: Local `aiohttp` WebDAV bridge (`127.0.0.1:18080`) designed for `rclone` (`type = webdav` + optional `crypt`/`chunker`).
- `deploy/`: Sanitized systemd system units, `wait-dav.sh`, and `rclone.conf.example`.

## Critical Invariants (Do Not Break)

1. **Single instance per `session.json`**: `AppRefreshToken` rotates `refresh_token`. Never run multiple `wocloud-webdav` processes sharing the same account/session. Always snapshot `token` before `await` and pass `failed_token` to `refresh_access_token()`.
2. **100-character name limit & character/censor restrictions**: WoCloud silently truncates directory names > 100 characters, rejects certain non-CJK symbol-block Unicode characters (e.g. from `base32768`) with `RSP_CODE 1009`, and occasionally rejects arbitrary strings matching server-side sensitive-word filters with `RSP_CODE 4444` (which can even happen to deterministic `base64` crypt filenames). WoCloud is case-preserving, case-insensitive (`130012` on case collision).
   - Keep remote temp names short and fixed-length (`.wctmp-<12hex>`, `.wcmv-<12hex>`, `.wcbak-<12hex>`), and filter them out of `PROPFIND`.
   - WoCloud `RenameFileOrDirectory` / `CreateDirectory` enforce the `4444` sensitive-word filter, whereas `upload2C` bypasses it and versions/overwrites existing files in place. `handle_put` handles `RSP_CODE 4444` on `.wctmp-*` rename by cleaning up the temp file, releasing the dir lock, uploading directly via `upload_file(..., remote_name=name)`, and refreshing the entry—keeping remote filenames 100% native without custom escaping or client coupling.
   - Keep PC REST headers (`platform`, `pc-os`, `pc-version`, `Client-Id`, `X-YP-Client-Id`, `accessToken`, `accesstoken`, `Access-Token`, `X-YP-Access-Token`) in `_base_headers()` — `/wohome/pass/file/batch/createTask` rejects requests with bare HTTP 400 when omitted.
   - Recommend `filename_encoding = base64` for `rclone crypt` (safe up to 63 UTF-8 plaintext bytes, or 39 bytes behind `chunker` temp files).
3. **Timestamps are `YYYYMMDDHHMMSS` (UTC+8)**: `QueryAllFiles` returns 14-digit strings, not Unix epoch timestamps. Convert to UTC before `email.utils.format_datetime(..., usegmt=True)`.
4. **0-byte file limitation**: WoCloud `upload2C` rejects 0-byte uploads (`"文件大小为0"`). `webdav_server.py` tracks 0-byte files in `zero_files.json` under `WOCLOUD_STATE_DIR` and must propagate write errors rather than faking success.
5. **Locking, caching & atomic overwrites**: Never hold `_get_dir_lock(parent_id)` across `upload_file()`. Upload to `.wctmp-*` outside the lock, then acquire the lock only for commit. Never delete an existing target before committing its replacement: rename existing target to `.wcbak-*`, rename `.wctmp-*` into place (rolling back `.wcbak-*` on failure), then delete `.wcbak-*`. Update `_dir_cache` in place under lock instead of invalidating on every write. Always use `AsyncExitStack` when acquiring multiple directory locks in `handle_move` (sorted by `dir_id`).
6. **Systemd FUSE unit sandboxing**: Keep `NoNewPrivileges=yes`, `ProtectSystem=strict`, `ProtectHome=yes`, etc. on `wocloud-webdav.service`. **Do not** add `PrivateTmp=`, `ProtectSystem=`, `ProtectHome=`, or `NoNewPrivileges=yes` to `wocloud-mount*.service` when running as a non-root user—systemd's mount-namespace sandboxing implies `NoNewPrivileges`, which blocks setuid `/usr/bin/fusermount3`.
7. **Privacy**: Never commit `session.json`, `zero_files.json`, `rclone.conf`, phone numbers, tokens, or environment-specific paths/hostnames.
