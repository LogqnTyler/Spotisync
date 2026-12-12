"""Google Drive connection and incremental uploads of verified playback files."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import tempfile
from urllib.parse import urlencode, urlsplit

import requests

from .formats import EXTENSIONS


REDIRECT_URI = "http://127.0.0.1:8000/api/drive/callback"
API = "https://www.googleapis.com/drive/v3"
UPLOAD = "https://www.googleapis.com/upload/drive/v3"
TOKEN = "https://oauth2.googleapis.com/token"
FOLDER = "application/vnd.google-apps.folder"
FIELDS = "id,name,mimeType,md5Checksum,version,appProperties,webViewLink"
UPLOAD_CHUNK_SIZE = 1024 * 1024  # A multiple of Google's required 256 KiB chunk size.


class DriveError(RuntimeError):
    def __init__(self, message, *, status=0, retry_after=300):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


async def blocking(function, *args, **kwargs):
    from .core import protected
    return await protected(asyncio.to_thread(function, *args, **kwargs))


def request(method, url, **kwargs):
    try:
        with requests.request(method, url, timeout=(10, 120), allow_redirects=False, **kwargs) as response:
            try:
                data = response.json() if response.content else {}
            except ValueError:
                data = {}
            return response.status_code, dict(response.headers), data
    except requests.RequestException:
        raise DriveError("Cannot reach Google Drive. Try syncing again later.") from None


def copy_audio(fd, target, expected_hash):
    with os.fdopen(os.dup(fd), "rb") as source:
        source.seek(0)
        shutil.copyfileobj(source, target, 1024 * 1024)
    target.seek(0)
    if hashlib.file_digest(target, "sha256").hexdigest() != expected_hash:
        raise OSError("Local audio changed while preparing the Drive upload.")
    target.seek(0)
    checksum = hashlib.file_digest(target, "md5").hexdigest()
    size = target.seek(0, os.SEEK_END)
    target.seek(0)
    return checksum, size


def valid_upload_url(value):
    parsed = urlsplit(value)
    return (parsed.scheme == "https" and parsed.netloc == "www.googleapis.com"
            and (parsed.path == "/upload/drive/v3/files" or parsed.path.startswith("/upload/drive/v3/files/"))
            and not parsed.fragment)


class DriveSync:
    def __init__(self, service):
        self.service = service
        self.credentials_path = service.state_dir / "drive-credentials.json"
        try:
            self.credentials = json.loads(self.credentials_path.read_text())
            self.credentials_path.chmod(0o600)
        except FileNotFoundError:
            self.credentials = {}
        self.pending_auth = None
        self.exchanging = False
        self.auth_epoch = 0
        self.upload_task = None
        self.stop_task = None
        self.status = {"running": False, "completed": 0, "total": 0, "uploaded": 0,
                       "unchanged": 0, "failed": 0, "current_file": None,
                       "message": None, "errors": []}
        service.db.execute("""CREATE TABLE IF NOT EXISTS drive_uploads (
            account_id TEXT NOT NULL, root_id TEXT NOT NULL, path TEXT NOT NULL,
            file_id TEXT NOT NULL, checksum TEXT NOT NULL,
            PRIMARY KEY(account_id,root_id,path))""")

    @property
    def connected(self):
        return bool(self.credentials.get("enabled") and self.credentials.get("refresh_token"))

    @property
    def stopped(self):
        return self.credentials.get("sync_stopped", False)

    @property
    def stopping(self):
        return self.stop_task is not None and not self.stop_task.done()

    def save(self):
        fd, temporary = tempfile.mkstemp(prefix=".drive-", dir=self.service.state_dir)
        try:
            with os.fdopen(fd, "w") as stream:
                json.dump(self.credentials, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.credentials_path)
        finally:
            Path(temporary).unlink(missing_ok=True)

    def expire_auth(self):
        if self.pending_auth and self.pending_auth[1] <= self.service.clock():
            self.pending_auth = None
            self.status["message"] = "Google authorization expired. Click Connect Drive again."

    def snapshot(self):
        self.expire_auth()
        return dict(self.status, errors=list(self.status["errors"]), connected=self.connected,
                    stopped=self.stopped, stopping=self.stopping,
                    connecting=bool(self.pending_auth or self.exchanging),
                    exchanging=self.exchanging,
                    auth_url=self.pending_auth[2] if self.pending_auth else None,
                    configured=bool(self.credentials.get("client_id") and self.credentials.get("client_secret")),
                    client_id=self.credentials.get("client_id", ""),
                    auto_sync=self.credentials.get("auto_sync", True),
                    username=self.credentials.get("username"), redirect_uri=REDIRECT_URI,
                    folder_url=self.credentials.get("folder_url"), last_sync=self.service.setting("drive_last_sync"))

    def configure(self, client_id, client_secret="", auto_sync=True):
        if self.status["running"] or self.stopping or self.exchanging:
            raise RuntimeError("Wait for the current Drive operation to finish.")
        client_id, client_secret = client_id.strip(), client_secret.strip()
        if not re.fullmatch(r"[A-Za-z0-9_.-]+\.apps\.googleusercontent\.com", client_id):
            raise ValueError("Enter a Google OAuth client ID, or import a Desktop app credentials JSON file.")
        if not client_secret and (client_id != self.credentials.get("client_id") or not self.credentials.get("client_secret")):
            raise ValueError("Enter the Google app client secret.")
        if (client_id != self.credentials.get("client_id") or
                (client_secret and client_secret != self.credentials.get("client_secret"))):
            self.credentials = {"client_id": client_id, "client_secret": client_secret,
                                "sync_stopped": self.stopped}
            self.service.set_setting("drive_last_sync", None)
            self.service.set_setting("drive_last_day", None)
            self.service.set_setting("drive_next_attempt", 0)
        self.credentials["auto_sync"] = auto_sync
        self.pending_auth = None
        self.save()
        self.queue()

    def authorize(self):
        if not self.credentials.get("client_id") or not self.credentials.get("client_secret"):
            raise ValueError("Import Google OAuth app credentials in Connection settings first.")
        state = secrets.token_urlsafe(32)
        url = "https://accounts.google.com/o/oauth2/v2/auth?" + urlencode({
            "response_type": "code", "client_id": self.credentials["client_id"],
            "redirect_uri": REDIRECT_URI, "state": state, "access_type": "offline",
            "prompt": "consent select_account", "scope": "https://www.googleapis.com/auth/drive.file"})
        self.pending_auth = (state, self.service.clock() + 600, url)
        self.status["message"] = "Choose your Google account in the authorization tab."
        return url

    def start_connect(self, *, new_account=False):
        if (self.status["running"] or self.stopping or self.exchanging or self.service._closing
                or (not new_account and self.service.busy)):
            raise RuntimeError("Stop syncing and wait for the current Drive operation before connecting.")
        if new_account:
            # Forget the old account before opening Google so a declined or abandoned
            # switch cannot resume uploads into the previous account.
            self.clear_account()
        if not new_account and self.credentials.get("refresh_token"):
            self.exchanging = True
            self.service.task = asyncio.create_task(self.connect_saved())
            return {"status": "connecting"}
        return {"url": self.authorize()}

    async def identify(self):
        epoch = self.auth_epoch
        data = await self.api("GET", "/about", params={"fields": "user(displayName,emailAddress,permissionId)"})
        if epoch != self.auth_epoch:
            raise DriveError("Drive syncing stopped. Connect again when ready.")
        user = data["user"]
        if self.credentials.get("account_id") != user["permissionId"]:
            for key in ("root_id", "root_account", "folder_url"):
                self.credentials.pop(key, None)
            self.service.set_setting("drive_last_sync", None)
            self.service.set_setting("drive_last_day", None)
        self.credentials.update(account_id=user["permissionId"], username=user.get("emailAddress") or user.get("displayName"),
                                enabled=True, sync_stopped=False)
        self.save()
        self.service.set_setting("drive_next_attempt", 0)
        self.status["message"] = "Google Drive connected. Music uploads are ready."
        self.queue()

    async def connect_saved(self):
        try:
            await self.identify()
        except DriveError as exc:
            self.status["message"] = str(exc)
            if exc.status == 401:
                self.authorize()
        finally:
            self.exchanging = False

    async def import_account(self, client_id, client_secret, token, auto_sync=True):
        self.configure(client_id, client_secret, auto_sync)
        if not isinstance(token.get("refresh_token"), str) or not token["refresh_token"]:
            raise ValueError("The saved Google connection has no refresh token. Connect Drive to authorize it.")
        self.credentials.update(access_token=token.get("access_token", ""), refresh_token=token["refresh_token"],
                                expires_at=0, enabled=False)
        self.save()
        self.exchanging = True
        try:
            await self.identify()
        finally:
            self.exchanging = False

    async def token(self, **values):
        from .core import protected
        await protected(self.exchange_token(values))

    async def exchange_token(self, values):
        status, _, data = await blocking(request, "POST", TOKEN, data={
            "client_id": self.credentials["client_id"], "client_secret": self.credentials["client_secret"], **values})
        if status != 200:
            if isinstance(data, dict) and data.get("error") == "invalid_grant":
                self.credentials.pop("refresh_token", None)
                self.credentials.pop("access_token", None)
                self.credentials["enabled"] = False
                self.save()
                raise DriveError("Google authorization expired. Reconnect Drive.", status=401)
            raise DriveError("Google authorization failed. Check app credentials and reconnect.", status=status)
        if not isinstance(data, dict) or not isinstance(data.get("access_token"), str):
            raise DriveError("Google returned an invalid token response. Reconnect Drive.")
        if values.get("grant_type") == "authorization_code" and not data.get("refresh_token"):
            raise DriveError("Google did not grant offline access. Reconnect Drive and grant access again.")
        self.credentials.update(access_token=data["access_token"],
                                expires_at=self.service.clock() + float(data.get("expires_in", 3600)))
        if data.get("refresh_token"):
            self.credentials["refresh_token"] = data["refresh_token"]
        self.save()

    async def callback(self, state, code=None, error=None):
        pending = self.pending_auth
        if (not pending or pending[1] <= self.service.clock() or not state
                or not hmac.compare_digest(pending[0].encode(), state.encode())):
            raise ValueError("Google authorization expired or state did not match. Start Connect Drive again.")
        self.pending_auth = None
        if error or not code:
            self.status["message"] = "Google authorization was declined. Connect again when ready."
            return
        self.exchanging = True
        epoch = self.auth_epoch
        try:
            await self.token(grant_type="authorization_code", code=code, redirect_uri=REDIRECT_URI)
            if epoch != self.auth_epoch:
                raise DriveError("Drive syncing stopped. Connect again when ready.")
            await self.identify()
        except DriveError as exc:
            self.status["message"] = str(exc)
        finally:
            self.exchanging = False

    async def api(self, method, path, *, upload=False, **kwargs):
        if not self.credentials.get("refresh_token"):
            raise DriveError("Connect Google Drive before uploading music.", status=401)
        if path.startswith("https://"):
            if not valid_upload_url(path):
                raise DriveError("Google returned an unexpected upload URL.")
            url = path
        else:
            url = (UPLOAD if upload else API) + path
        for attempt in range(2):
            if self.stopped and self.status["running"]:
                raise asyncio.CancelledError
            if self.service.clock() >= self.credentials.get("expires_at", 0) - 60:
                await self.token(grant_type="refresh_token", refresh_token=self.credentials["refresh_token"])
            if self.stopped and self.status["running"]:
                raise asyncio.CancelledError
            if hasattr(kwargs.get("data"), "seek"):
                kwargs["data"].seek(0)
            headers = dict(kwargs.get("headers", {}), Authorization="Bearer " + self.credentials["access_token"])
            status, response_headers, data = await blocking(request, method, url, **dict(kwargs, headers=headers))
            response_headers = {key.lower(): value for key, value in response_headers.items()}
            if status == 308 and method == "PUT" and valid_upload_url(url):
                return {"_range": response_headers.get("range")}
            if status == 401 and not attempt:
                self.credentials["expires_at"] = 0
                continue
            if 200 <= status < 300:
                if isinstance(data, dict):
                    if response_headers.get("location"):
                        data["_upload_url"] = response_headers["location"]
                    if response_headers.get("etag"):
                        data["_etag"] = response_headers["etag"]
                return data
            error = data.get("error") if isinstance(data, dict) else None
            reasons = [entry.get("reason") for entry in error.get("errors", [])] if isinstance(error, dict) else []
            if status == 429 or any(reason in {"rateLimitExceeded", "userRateLimitExceeded", "dailyLimitExceeded"} for reason in reasons):
                try:
                    delay = max(60, float(response_headers.get("retry-after", 300)))
                    if not math.isfinite(delay):
                        delay = 300
                except (ValueError, TypeError):
                    delay = 300
                raise DriveError("Google Drive rate limit reached. Uploads will retry later.", status=429, retry_after=delay)
            messages = {401: "Google session was rejected. Reconnect Drive.",
                        403: "Google Drive denied access. Check account permissions and available storage.",
                        404: "Google Drive file or folder is missing. Retry syncing to recreate missing files.",
                        412: "Drive file changed during sync. Remote changes were preserved."}
            raise DriveError(messages.get(status, f"Google Drive request failed (HTTP {status}). Try syncing again later."), status=status)

    async def entries(self, parent):
        items, page_token, seen = {}, None, set()
        while True:
            params = {"q": f"'{parent}' in parents and trashed = false", "pageSize": 1000,
                      "fields": "nextPageToken,files(" + FIELDS + ")"}
            if page_token:
                params["pageToken"] = page_token
            page = await self.api("GET", "/files", params=params)
            for item in page["files"]:
                if item["name"] in items:
                    raise DriveError("Duplicate names found in the Drive destination. Rename duplicates and retry.", status=409)
                items[item["name"]] = item
            page_token = page.get("nextPageToken")
            if not page_token:
                return items
            if page_token in seen:
                raise DriveError("Google Drive returned an incomplete listing. Retry later.")
            seen.add(page_token)

    async def root(self):
        account_id = self.credentials["account_id"]
        saved = self.credentials.get("root_id")
        if saved and self.credentials.get("root_account") == account_id:
            return saved
        page = await self.api("GET", "/files", params={"q": "'root' in parents and trashed = false and "
            "mimeType = 'application/vnd.google-apps.folder' and appProperties has { key='spotisync_root' and value='true' }",
            "fields": "nextPageToken,files(" + FIELDS + ")", "pageSize": 1000})
        if len(page["files"]) > 1 or page.get("nextPageToken"):
            raise DriveError("Multiple SpotiSync folders found in Drive. Keep one destination and reconnect.", status=409)
        item = page["files"][0] if page["files"] else await self.api("POST", "/files", params={"fields": FIELDS},
            json={"name": "SpotiSync", "mimeType": FOLDER, "parents": ["root"], "appProperties": {"spotisync_root": "true"}})
        self.credentials.update(root_id=item["id"], root_account=account_id,
                                folder_url="https://drive.google.com/drive/folders/" + item["id"])
        self.save()
        return item["id"]

    async def folder(self, parent, name, cache):
        if parent not in cache:
            cache[parent] = await self.entries(parent)
        item = cache[parent].get(name)
        if item is None:
            item = await self.api("POST", "/files", params={"fields": FIELDS},
                                  json={"name": name, "mimeType": FOLDER, "parents": [parent]})
            cache[parent][name] = item
        if item.get("mimeType") != FOLDER:
            raise DriveError("A Drive file conflicts with a music folder name. Rename it and retry.", status=409)
        return item["id"]

    async def upload(self, source, size, checksum, parent, name, remote):
        metadata = {} if remote else {"name": name, "parents": [parent]}
        headers = {"X-Upload-Content-Type": "application/octet-stream", "X-Upload-Content-Length": str(size)}
        if remote and remote.get("_etag"):
            headers["If-Match"] = remote["_etag"]
        session = await self.api("PATCH" if remote else "POST", "/files" + ("/" + remote["id"] if remote else ""),
            upload=True, params={"uploadType": "resumable", "fields": FIELDS}, json=metadata, headers=headers)
        url = session.get("_upload_url", "")
        if not valid_upload_url(url):
            raise DriveError("Google Drive did not provide a valid resumable upload URL.")
        offset = 0
        while offset < size:
            chunk = source.read(min(UPLOAD_CHUNK_SIZE, size - offset))
            if not chunk:
                raise OSError("Local audio ended before the Drive upload was complete.")
            end = offset + len(chunk) - 1
            result = await self.api("PUT", url, data=chunk, headers={"Content-Length": str(len(chunk)),
                "Content-Type": "application/octet-stream", "Content-Range": f"bytes {offset}-{end}/{size}"})
            if end + 1 < size and result.get("_range") != f"bytes=0-{end}":
                raise DriveError("Google Drive did not confirm the uploaded chunk. Retry sync.")
            offset = end + 1
            # Give stop requests a cancellation point between bounded transfers.
            await asyncio.sleep(0)
        if not size:
            raise OSError("Empty audio cannot be uploaded to Drive.")
        if result.get("md5Checksum") != checksum:
            raise DriveError("Google Drive did not confirm the uploaded audio checksum. Retry sync.")
        return result

    def queue(self):
        if self.connected and not self.stopped and self.credentials.get("auto_sync", True):
            self.service.set_setting("drive_pending", True)

    def tick(self):
        self.expire_auth()
        now = self.service.now()
        if (not self.connected or self.stopped or self.stopping or self.exchanging or self.pending_auth or not self.credentials.get("auto_sync", True)
                or self.service.clock() < self.service.setting("drive_next_attempt", 0)):
            return
        nightly = 3 <= now.hour < 8 and self.service.setting("drive_last_day") != now.date().isoformat()
        if nightly or self.service.setting("drive_pending", False):
            self.start()

    def start(self, *, resume=False):
        if self.service.busy or self.stopping or self.exchanging or self.pending_auth:
            raise RuntimeError("Wait for the current job to finish before syncing Drive.")
        if not self.connected:
            raise ValueError("Connect Google Drive before uploading music.")
        if self.stopped and not resume:
            raise RuntimeError("Drive syncing is stopped. Click Resume syncing to upload again.")
        if self.service.clock() < self.service.setting("drive_next_attempt", 0):
            raise RuntimeError("Drive uploads are cooling down after an error. Try again later.")
        if resume:
            self.credentials["sync_stopped"] = False
            self.save()
        self.status.update(running=True, completed=0, total=0, uploaded=0, unchanged=0,
                           failed=0, current_file=None, errors=[], message="Preparing Google Drive sync.")
        self.service.set_setting("drive_pending", True)
        self.upload_task = self.service.task = asyncio.create_task(self.run())

    def stop(self):
        self.auth_epoch += 1
        self.pending_auth = None
        self.credentials["sync_stopped"] = True
        self.save()
        self.service.set_setting("drive_pending", False)
        self.service.set_setting("drive_next_attempt", 0)
        if self.stopping:
            return
        if self.upload_task is not None and not self.upload_task.done():
            task = self.upload_task
            task.cancel()

            async def finish():
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                finally:
                    self.status.update(running=False, current_file=None,
                                       message="Drive syncing stopped. You can disconnect or choose another Google account.")
                    self.service.set_setting("drive_pending", False)
                    self.service.set_setting("drive_next_attempt", 0)

            self.stop_task = asyncio.create_task(finish())
            self.status["message"] = "Stopping Drive uploads; waiting for the current request to finish."
        else:
            self.status["message"] = "Drive syncing stopped. You can disconnect or choose another Google account."

    async def run(self):
        service, cache, retry_delay = self.service, {}, 300
        try:
            root = await self.root()
            account_id = self.credentials["account_id"]
            rows = list(service.db.execute("""SELECT DISTINCT path,hash FROM tracks
                WHERE status='downloaded' AND path IS NOT NULL AND hash IS NOT NULL ORDER BY path"""))
            self.status["total"] = len(rows)
            for row in rows:
                relative, expected = row["path"], row["hash"]
                self.status["current_file"] = relative
                try:
                    path = Path(relative)
                    if (len(path.parts) != 3 or path.parts[0] not in {"Playlists", "Albums", "Songs"}
                            or path.suffix not in EXTENSIONS.values()):
                        raise OSError("Only managed playback music can be uploaded to Drive.")
                    with tempfile.TemporaryFile() as source:
                        with service.verified_file(relative, expected) as fd:
                            checksum, size = await blocking(copy_audio, fd, source, expected)
                        parent = root
                        for component in path.parts[:-1]:
                            parent = await self.folder(parent, component, cache)
                        if parent not in cache:
                            cache[parent] = await self.entries(parent)
                        remote = cache[parent].get(path.name)
                        if remote and (remote.get("mimeType") == FOLDER or remote.get("md5Checksum") != checksum):
                            saved = service.db.execute("SELECT * FROM drive_uploads WHERE account_id=? AND root_id=? AND path=?",
                                (account_id, root, relative)).fetchone()
                            current = await self.api("GET", "/files/" + remote["id"], params={"fields": FIELDS})
                            if (not saved or current["id"] != saved["file_id"] or current.get("md5Checksum") != saved["checksum"]):
                                raise DriveError("A different or edited file exists in Drive. Remote file preserved.", status=409)
                            remote = current
                        if remote and remote.get("md5Checksum") == checksum:
                            self.status["unchanged"] += 1
                        else:
                            remote = await self.upload(source, size, checksum, parent, path.name, remote)
                            cache[parent][path.name] = remote
                            self.status["uploaded"] += 1
                        service.db.execute("""INSERT INTO drive_uploads VALUES (?,?,?,?,?)
                            ON CONFLICT(account_id,root_id,path) DO UPDATE SET file_id=excluded.file_id,checksum=excluded.checksum""",
                            (account_id, root, relative, remote["id"], checksum))
                except (DriveError, OSError) as exc:
                    self.status["failed"] += 1
                    self.status["errors"].append({"name": relative, "message": str(exc)})
                    if isinstance(exc, DriveError) and (exc.status in {401, 403, 429} or exc.status >= 500 or not exc.status):
                        retry_delay = exc.retry_after
                        break
                finally:
                    self.status["completed"] += 1
            success = not self.status["failed"]
            if success:
                service.set_setting("drive_last_sync", service.now().isoformat())
                service.set_setting("drive_last_day", service.now().date().isoformat())
            service.set_setting("drive_pending", not success)
            self.status["message"] = ("Google Drive sync finished." if success else
                "Drive sync finished with errors; automatic sync will retry." if self.credentials.get("auto_sync", True)
                else "Drive sync finished with errors. Check details and sync again.")
        except DriveError as exc:
            retry_delay = exc.retry_after
            self.status.update(failed=max(1, self.status["failed"]), message=str(exc))
            if exc.status == 404:
                self.credentials.pop("root_id", None)
                self.save()
            service.set_setting("drive_pending", True)
        except asyncio.CancelledError:
            service.set_setting("drive_pending", not self.stopped)
            self.status["message"] = ("Drive syncing stopped." if self.stopped else
                                      "Drive sync paused; automatic sync resumes after restart.")
            raise
        except (OSError, ValueError, KeyError, TypeError):
            self.status.update(failed=max(1, self.status["failed"]), message="Drive sync failed. Check local storage and connection settings.")
            service.set_setting("drive_pending", True)
        finally:
            if self.stopped:
                service.set_setting("drive_pending", False)
            service.set_setting("drive_next_attempt", service.clock() + retry_delay if self.status["failed"] and not self.stopped else 0)
            self.status.update(running=False, current_file=None)

    def clear_account(self):
        self.auth_epoch += 1
        self.pending_auth = None
        for key in ("access_token", "refresh_token", "expires_at", "username", "account_id", "root_id", "root_account", "folder_url"):
            self.credentials.pop(key, None)
        self.credentials["enabled"] = False
        self.credentials["sync_stopped"] = True
        self.save()
        self.service.set_setting("drive_pending", False)
        self.service.set_setting("drive_next_attempt", 0)
        self.service.set_setting("drive_last_sync", None)
        self.service.set_setting("drive_last_day", None)
        self.status.update(completed=0, total=0, uploaded=0, unchanged=0, failed=0, errors=[])

    async def disconnect(self):
        if self.status["running"] or self.stopping or self.exchanging:
            raise RuntimeError("Stop syncing and wait for the current Drive request before disconnecting.")
        self.clear_account()
        self.status["message"] = "Google Drive disconnected. Uploaded music stays in Drive."
