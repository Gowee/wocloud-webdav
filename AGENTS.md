# AGENTS.md

Guidelines and non-obvious protocol/deployment invariants for working on `wocloud-webdav`.

## Architecture

- `wocloud.py`: Async WoCloud PC client (`2.8.16` protocol) — AES-128-CBC (`wNSOYIB1k1DjY5lA`), MD5 dispatcher signing, `AppRefreshToken` singleflight refresh, 16 MiB chunked `upload2C`, `GetDownloadUrlV2`.
- `webdav_server.py`: Local `aiohttp` WebDAV bridge (`127.0.0.1:18080`) designed for `rclone` (`type = webdav` + optional `crypt`).
- `deploy/`: Sanitized systemd system units, `wait-dav.sh`, and `rclone.conf.example`.

## Critical Invariants (Do Not Break)

1. **Single instance per `session.json`**: `AppRefreshToken` rotates `refresh_token`. Never run multiple `wocloud-webdav` processes sharing the same account/session. Always snapshot `token` before `await` and pass `failed_token` to `refresh_access_token()`.
2. **100-character directory name limit**: WoCloud silently truncates directory names longer than 100 characters.
   - Keep remote temp names short and fixed-length (`.wctmp-<12hex>`, `.wcmv-<12hex>`).
   - Recommend `filename_encoding = base32768` for `rclone crypt`, especially when re-exported over Samba/CIFS (which creates ~74-char `.::TMPNAME:D:...` dirs during `MKCOL`).
3. **Timestamps are `YYYYMMDDHHMMSS` (UTC+8)**: `QueryAllFiles` returns 14-digit strings, not Unix epoch timestamps. Convert to UTC before `email.utils.format_datetime(..., usegmt=True)`.
4. **0-byte file limitation**: WoCloud `upload2C` rejects 0-byte uploads (`"文件大小为0"`). `webdav_server.py` tracks 0-byte files in `zero_files.json` under `WOCLOUD_STATE_DIR`.
5. **Locking & overwrites**: Never hold `_get_dir_lock(parent_id)` across `upload_file()`. Upload to `.wctmp-*` outside the lock, then acquire the lock only for checking, deleting the old target, and renaming. Always use `AsyncExitStack` when acquiring multiple directory locks in `handle_move` (sorted by `dir_id`).
6. **Systemd FUSE unit sandboxing**: Keep `NoNewPrivileges=yes`, `ProtectSystem=strict`, `ProtectHome=yes`, etc. on `wocloud-webdav.service`. **Do not** add `PrivateTmp=`, `ProtectSystem=`, `ProtectHome=`, or `NoNewPrivileges=yes` to `wocloud-mount*.service` when running as a non-root user—systemd's mount-namespace sandboxing implies `NoNewPrivileges`, which blocks setuid `/usr/bin/fusermount3`.
7. **Privacy**: Never commit `session.json`, `zero_files.json`, `rclone.conf`, phone numbers, tokens, or environment-specific paths/hostnames.
