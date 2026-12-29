# wocloud-webdav

A lightweight local WebDAV bridge for China Unicom WoCloud (联通云盘) using the PC desktop client protocol, designed to pair with `rclone mount` (and optional `rclone crypt` client-side encryption).

## Why the PC Client Protocol?

Compared to the Web SPA (`pan.wo.cn`), the PC desktop client protocol provides:
- **Persistent sessions with silent refresh**: `AppRefreshToken` rotates `access_token` and `refresh_token` automatically on `1001` / `401` (the Web SPA has no refresh token).
- **No 500 MB Web upload cap**: `tjupload.pan.wo.cn/openapi/client/upload2C` supports 16 MiB chunked uploads.
- **Range-capable download URLs**: `GetDownloadUrlV2` returns direct URLs supporting HTTP `206 Partial Content` for seeking and `rclone` VFS chunked reads.

## Features

- **Singleflight token refresh** with atomic `0600` `session.json` persistence.
- **Safe `PUT` overwrites**: uploads to a short collision-free temporary name (`.wctmp-...`) outside the directory lock before replacing the target.
- **Zero-byte file support**: WoCloud `upload2C` rejects 0-byte uploads; `webdav_server.py` persists 0-byte placeholders locally in `zero_files.json`.
- **Correct timestamps**: parses WoCloud's `YYYYMMDDHHMMSS` (UTC+8) timestamps into RFC 1123 GMT dates.
- **Streamed `GET`/`HEAD` proxy**: forwards `Range` requests with `Accept-Encoding: identity` to avoid CDN compression/offset mismatches.
- **Dual-view ready**: mount `wocloud-dav:` (plain) and `wocloud-crypt:` (encrypted subfolder) simultaneously against one WebDAV instance.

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

3. **Run the WebDAV bridge** (listens on `127.0.0.1:18080` by default)
   ```bash
   WOCLOUD_STATE_DIR=/var/lib/wocloud-webdav .venv/bin/python webdav_server.py
   ```

4. **Configure `rclone`** (see [`deploy/rclone.conf.example`](deploy/rclone.conf.example))
   > **Tip**: Set `filename_encoding = base32768` on `crypt` remotes. WoCloud silently truncates directory names longer than 100 characters, which default `base32` encryption can easily exceed (especially when re-exported over Samba/CIFS).

## Systemd Deployment

Sanitized system-level unit templates are provided in [`deploy/`](deploy/):

- Code: `/opt/wocloud-webdav/` (`root:root 0755`)
- State & temp uploads: `/var/lib/wocloud-webdav/` (`wocloud:wocloud 0700`)
- Rclone config: `/etc/rclone/wocloud.conf` (`wocloud:wocloud 0600`)
- Mount points: `/mnt/wocloud` (plain) and `/mnt/wocloud-crypt` (encrypted)
- If exporting FUSE mounts (e.g., over Samba), enable `user_allow_other` in `/etc/fuse.conf`.
