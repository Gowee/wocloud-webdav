# wocloud-webdav

A lightweight local WebDAV bridge for China Unicom WoCloud (联通云盘) using the PC desktop client protocol, designed to pair with `rclone mount` (and optional `rclone crypt` client-side encryption).

## Why the PC Client Protocol?

Compared to the Web SPA (`pan.wo.cn`), the PC desktop client protocol provides:
- **Persistent sessions with silent refresh**: `AppRefreshToken` rotates `access_token` and `refresh_token` automatically on `1001` / `401` (the Web SPA has no refresh token).
- **No 500 MB Web upload cap**: `tjupload.pan.wo.cn/openapi/client/upload2C` supports 8 MiB 3-way concurrent chunked uploads (up to 4 GB per file).
- **Range-capable download URLs**: `GetDownloadUrlV2` returns direct URLs supporting HTTP `206 Partial Content` for seeking and `rclone` VFS chunked reads.

## Features

- **Singleflight token refresh** with atomic `0600` `session.json` persistence.
- **Safe `PUT` overwrites**: uploads to a short collision-free temporary name (`.wctmp-...`) outside the directory lock, swaps existing targets via `.wcbak-...` with rollback on failure, hides temp names from `PROPFIND`, and updates the directory cache in place.
- **Zero-byte file support**: WoCloud `upload2C` rejects 0-byte uploads; `webdav_server.py` persists 0-byte placeholders locally in `zero_files.json`.
- **Correct timestamps**: parses WoCloud's `YYYYMMDDHHMMSS` (UTC+8) timestamps into RFC 1123 GMT dates.
- **Streamed `GET`/`HEAD` proxy**: forwards `Range` requests with `Accept-Encoding: identity` to avoid CDN compression/offset mismatches.
- **Dual-view ready**: mount `wocloud-dav:` (plain) and `wocloud-crypt:` (encrypted subfolder) simultaneously against one WebDAV instance.
- **Automatic `4444` sensitive-word bypass**: WoCloud's `RenameFileOrDirectory` censor filter (`RSP_CODE 4444`) can falsely reject arbitrary filenames (including random `base64` crypt names), whereas `upload2C` skips that check and natively versions conflicts in place. On `4444`, `PUT` automatically falls back to direct `upload2C` with the target filename—zero custom prefixes, preserving full native offline `rclone copy --crypt-remote` compatibility.

## Quick Start

1. **Install dependencies**
   ```bash
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   ```

2. **Sign in via SMS**
   ```bash
   WOCLOUD_STATE_DIR=/var/lib/wocloud-webdav .venv/bin/python wocloud.py login --phone <YOUR_PHONE>
   ```

3. **Run the WebDAV bridge** (listens on `127.0.0.1:18080` by default; do not bind `WOCLOUD_DAV_HOST` to a public interface without an authenticating TLS reverse proxy, as the bridge has no built-in HTTP auth)
   ```bash
   WOCLOUD_STATE_DIR=/var/lib/wocloud-webdav .venv/bin/python webdav_server.py
   ```

4. **Configure `rclone`** (see [`deploy/rclone.conf.example`](deploy/rclone.conf.example))
   > **Tip**: Set `filename_encoding = base64` on `crypt` remotes (safe up to 63 UTF-8 plaintext bytes under WoCloud's 100-character limit; WoCloud is case-preserving). Avoid `base32768`, as WoCloud rejects certain symbol-block codepoints with `RSP_CODE 1009`. For files > 3.5 GiB or filenames > 63 bytes, wrap or archive into `.tar.zst` (optionally with `rclone chunker` at `3.5Gi`).

## Systemd Deployment

Sanitized system-level unit templates are provided in [`deploy/`](deploy/):

- Code: `/opt/wocloud-webdav/` (`root:root 0755`)
- State & temp uploads: `/var/lib/wocloud-webdav/` (`wocloud:wocloud 0700`)
- Rclone config: `/etc/rclone/wocloud.conf` (`wocloud:wocloud 0600`)
- Mount points: `/mnt/wocloud` (plain) and `/mnt/wocloud-crypt` (encrypted)
- If exporting FUSE mounts (e.g., over Samba), enable `user_allow_other` in `/etc/fuse.conf`.
