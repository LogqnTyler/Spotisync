"""Offline Drive integration tests; no real Spotify or Google requests."""

import asyncio
import hashlib
import io
import json
import os
import threading
from datetime import datetime, timezone
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from spotisync import drive as module
from spotisync.drive import API, TOKEN, UPLOAD, DriveError, REDIRECT_URI, FOLDER
from spotisync.core import SyncService
from spotisync.web import create_app


CLIENT = "123-test.apps.googleusercontent.com"


@pytest.fixture
def service(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Tests must not contact Google")

    monkeypatch.setattr(module, "request", forbidden)
    now = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)
    service = SyncService(tmp_path / "state", tmp_path / "music", runner=AsyncMock(),
                          now=lambda: now, clock=lambda: now.timestamp())
    service.ready = True
    yield service
    if not service._closed:
        asyncio.run(service.close())


def connect(service, *, auto=True):
    service.drive.configure(CLIENT, "client-secret", auto)
    service.drive.credentials.update(access_token="access-token", refresh_token="refresh-token",
        expires_at=service.clock() + 3600, account_id="user-1", enabled=True)
    service.drive.save()


def music(service, content=b"verified audio", fmt="ogg"):
    item = service.add("spotify:playlist:" + "1" * 22)
    relative = "Playlists/Test [playlist]/song." + fmt
    path = service.music_dir / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    service.db.execute("""INSERT INTO tracks(item_id,key,uri,name,artist,position,status,path,hash,format)
        VALUES (?,?,?,?,?,0,'downloaded',?,?,?)""",
        (item["id"], "track", "spotify:track:" + "2" * 22, "Song", "Artist", relative, hashlib.sha256(content).hexdigest(), fmt))
    return relative, path


class FakeDrive:
    def __init__(self):
        self.items = {"root": {}}
        self.calls, self.uploads = [], []
        self.sessions = {}
        self.parts = {}
        self.counter = 0

    def __call__(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        assert kwargs["headers"]["Authorization"] == "Bearer access-token"
        if url == API + "/about":
            return 200, {}, {"user": {"permissionId": "user-1", "emailAddress": "music@example.test"}}
        path = url.removeprefix(API).removeprefix(UPLOAD)
        if method == "GET" and path == "/files":
            query = kwargs["params"]["q"]
            parent = query.split("'")[1]
            files = list(self.items[parent].values())
            if "appProperties" in query:
                files = [item for item in files if item.get("appProperties", {}).get("spotisync_root") == "true"]
            return 200, {}, {"files": files}
        if method == "GET" and path.startswith("/files/"):
            ident = path.split("/")[2]
            item = next(item for entries in self.items.values() for item in entries.values() if item["id"] == ident)
            return 200, {"ETag": "etag-" + item["id"]}, dict(item)
        if method == "POST" and path == "/files" and not url.startswith(UPLOAD):
            self.counter += 1
            value = kwargs["json"]
            item = dict(value, id=str(self.counter))
            self.items[value["parents"][0]][item["name"]] = item
            self.items[item["id"]] = {}
            return 200, {}, item
        if method in {"POST", "PATCH"} and url.startswith(UPLOAD) and "uploadType" in kwargs.get("params", {}):
            metadata = kwargs["json"]
            ident = path.split("/")[2] if method == "PATCH" else None
            if ident:
                parent = next(parent for parent, entries in self.items.items() if any(item["id"] == ident for item in entries.values()))
                metadata = next(item for item in self.items[parent].values() if item["id"] == ident)
                assert kwargs["headers"]["If-Match"] == "etag-" + ident
            else:
                parent = metadata["parents"][0]
                self.counter += 1
                ident = str(self.counter)
            location = UPLOAD + "/files?upload_id=" + ident
            self.sessions[location] = (ident, parent, metadata["name"])
            return 200, {"location": location}, {}
        if method == "PUT" and url in self.sessions:
            ident, parent, name = self.sessions[url]
            chunk = kwargs["data"]
            content_range = kwargs["headers"]["Content-Range"]
            bounds, total = content_range.removeprefix("bytes ").split("/")
            start, end = map(int, bounds.split("-"))
            assert start == len(self.parts.get(url, b""))
            assert end == start + len(chunk) - 1
            self.parts[url] = self.parts.get(url, b"") + chunk
            if end + 1 < int(total):
                return 308, {"Range": f"bytes=0-{end}"}, {}
            content = self.parts.pop(url)
            self.uploads.append(content)
            item = {"id": ident, "name": name, "mimeType": "audio/ogg",
                    "md5Checksum": hashlib.md5(content).hexdigest(), "version": str(len(self.uploads))}
            self.items[parent][name] = item
            return 200, {}, item
        pytest.fail(f"Unexpected Drive request: {method} {path}")


def test_google_oauth_state_and_secrets(service, monkeypatch):
    drive = service.drive
    drive.configure(CLIENT, "client-secret", True)
    query = parse_qs(urlsplit(drive.authorize()).query)
    assert query["redirect_uri"] == [REDIRECT_URI]
    assert query["scope"] == ["https://www.googleapis.com/auth/drive.file"]
    assert query["access_type"] == ["offline"]
    assert query["prompt"] == ["consent select_account"]
    assert os.stat(drive.credentials_path).st_mode & 0o777 == 0o600
    assert "client-secret" not in json.dumps(service.snapshot())

    def respond(method, url, **kwargs):
        if url == TOKEN:
            assert kwargs["data"]["code"] == "code"
            return 200, {}, {"access_token": "access-token", "refresh_token": "refresh-token"}
        return 200, {}, {"user": {"permissionId": "user-1", "emailAddress": "me@example.test"}}

    monkeypatch.setattr(module, "request", respond)

    async def finish():
        for invalid in ("wrong", "☃"):
            with pytest.raises(ValueError, match="state"):
                await drive.callback(invalid, "code")
        await drive.callback(query["state"][0], "code")
        assert drive.connected and service.setting("drive_pending")
        assert drive.snapshot()["username"] == "me@example.test"
        with pytest.raises(ValueError):
            await drive.callback(query["state"][0], "replay")
        assert "refresh-token" not in json.dumps(service.snapshot())

    asyncio.run(finish())


def test_token_refresh_keeps_existing_refresh_token(service, monkeypatch):
    connect(service)
    service.drive.credentials["expires_at"] = 0

    def respond(method, url, **kwargs):
        if url == TOKEN:
            assert kwargs["data"]["refresh_token"] == "refresh-token"
            return 200, {}, {"access_token": "new-access", "expires_in": 3600}
        assert kwargs["headers"]["Authorization"] == "Bearer new-access"
        return 200, {}, {"user": {"permissionId": "user-1"}}

    monkeypatch.setattr(module, "request", respond)
    asyncio.run(service.drive.api("GET", "/about"))
    assert service.drive.credentials["refresh_token"] == "refresh-token"
    assert json.loads(service.drive.credentials_path.read_text())["access_token"] == "new-access"


def test_token_rotation_persists_during_cancellation(service, monkeypatch):
    connect(service)
    entered, release = threading.Event(), threading.Event()

    def refresh(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return 200, {}, {"access_token": "new", "refresh_token": "replacement"}

    monkeypatch.setattr(module, "request", refresh)

    async def cancel():
        task = asyncio.create_task(service.drive.token(grant_type="refresh_token", refresh_token="refresh-token"))
        assert await asyncio.to_thread(entered.wait, 3)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert json.loads(service.drive.credentials_path.read_text())["refresh_token"] == "replacement"

    asyncio.run(cancel())


def test_invalid_grant_disconnects_and_switching_account_requests_google_chooser(service, monkeypatch):
    connect(service)
    result = service.drive.start_connect(new_account=True)
    assert "select_account" in result["url"]
    service.drive.pending_auth = None
    connect(service)
    service.drive.credentials["expires_at"] = 0
    monkeypatch.setattr(module, "request", lambda *a, **kw: (400, {}, {"error": "invalid_grant"}))
    with pytest.raises(DriveError, match="Reconnect"):
        asyncio.run(service.drive.api("GET", "/about"))
    assert not service.drive.connected


def test_rclone_import_identifies_account_and_never_exposes_tokens(service, monkeypatch):
    calls = []

    def respond(method, url, **kwargs):
        calls.append(url)
        if url == TOKEN:
            return 200, {}, {"access_token": "fresh-access"}
        return 200, {}, {"user": {"permissionId": "user-1", "emailAddress": "music@example.test"}}

    monkeypatch.setattr(module, "request", respond)
    asyncio.run(service.drive.import_account(CLIENT, "client-secret", {"refresh_token": "rclone-refresh"}))
    assert service.drive.connected and service.drive.snapshot()["username"] == "music@example.test"
    assert service.setting("drive_pending")
    assert "rclone-refresh" not in json.dumps(service.snapshot())
    assert calls == [TOKEN, API + "/about"]


@pytest.mark.parametrize("fmt", ["ogg", "wav", "flac"])
def test_incremental_sync_updates_owned_files_and_keeps_remote_edits(service, monkeypatch, fmt):
    connect(service)
    relative, path = music(service, fmt=fmt)
    fake = FakeDrive()
    monkeypatch.setattr(module, "request", fake)
    (service.music_dir / ".spotisync-credentials.json").write_text("private credentials")
    (service.music_dir / "unmanaged.mp3").write_bytes(b"unmanaged")
    asyncio.run(service.drive.run())
    assert fake.uploads == [b"verified audio"]
    assert service.setting("drive_last_sync") and service.drive.snapshot()["folder_url"]
    assert service.db.execute("SELECT path FROM drive_uploads").fetchone()[0] == relative
    service.drive.status.update(uploaded=0, unchanged=0, failed=0, completed=0)
    asyncio.run(service.drive.run())
    assert len(fake.uploads) == 1 and service.drive.status["unchanged"] == 1
    path.write_bytes(b"new verified output")
    service.db.execute("UPDATE tracks SET hash=?", (hashlib.sha256(path.read_bytes()).hexdigest(),))
    asyncio.run(service.drive.run())
    assert fake.uploads[-1] == b"new verified output" and len(fake.uploads) == 2
    remote = next(item for entries in fake.items.values() for item in entries.values() if item["mimeType"] != FOLDER)
    remote["md5Checksum"] = "edited remotely"
    asyncio.run(service.drive.run())
    assert len(fake.uploads) == 2 and service.drive.status["failed"] == 1
    assert "preserved" in service.drive.status["errors"][0]["message"]
    assert all(call[0] != "DELETE" for call in fake.calls)


@pytest.mark.parametrize("change", ["modified", "symlink", "private-path"])
def test_private_and_modified_files_are_never_uploaded(service, monkeypatch, change):
    connect(service)
    _, path = music(service)
    if change == "modified":
        path.write_bytes(b"modified")
    elif change == "symlink":
        path.unlink()
        private = service.state_dir / "private"
        private.write_bytes(b"verified audio")
        path.symlink_to(private)
    else:
        service.db.execute("UPDATE tracks SET path='.spotisync-credentials.json'")
    fake = FakeDrive()
    monkeypatch.setattr(module, "request", fake)
    asyncio.run(service.drive.run())
    assert not fake.uploads and service.drive.status["failed"] == 1


def test_rate_limit_cooldown_restart_and_manual_only_setting(service, monkeypatch):
    connect(service)
    monkeypatch.setattr(module, "request", lambda *a, **kw: (403, {"Retry-After": "900"},
        {"error": {"errors": [{"reason": "userRateLimitExceeded"}]}}))

    async def run():
        service.drive.queue()
        await service.tick()
        assert service.drive.status["running"] and service.busy
        with pytest.raises(RuntimeError):
            service.start_conversion()
        await service.task
        assert service.setting("drive_next_attempt") == service.clock() + 900
        assert service.setting("drive_pending")
        state_dir, music_dir = service.state_dir, service.music_dir
        await service.close()
        restarted = SyncService(state_dir, music_dir, runner=AsyncMock(), now=service.now, clock=service.clock)
        try:
            restarted.ready = True
            assert restarted.drive.connected
            restarted.drive.tick()
            assert restarted.task is None
            restarted.set_setting("drive_next_attempt", 0)
            restarted.drive.credentials["auto_sync"] = False
            restarted.drive.tick()
            assert restarted.task is None
            restarted.drive.start()
            await restarted.task
        finally:
            await restarted.close()

    asyncio.run(run())


def test_daily_schedule_and_post_spotify_conversion_queue(service, monkeypatch):
    connect(service)
    service.now = lambda: datetime(2026, 12, 5, 3, tzinfo=timezone.utc)
    monkeypatch.setattr(module, "request", FakeDrive())

    async def run():
        await service.tick()
        await service.task
        assert service.setting("drive_last_day") == "2026-12-05"
        prior = service.task
        await service.tick()
        assert service.task is prior
        job = {"id": "pass", "date": "2026-12-05", "phase": "first_pass", "item_ids": [], "retry": False}
        service.set_setting("job", job)
        service.begin_sync_progress(job)
        await service.run_job(job)
        assert service.setting("drive_pending")
        service.set_setting("drive_pending", False)
        service.start_conversion()
        await service.task
        assert service.setting("drive_pending")

    asyncio.run(run())


def test_upload_rejects_untrusted_session_url_and_duplicate_names(service, monkeypatch):
    connect(service)
    monkeypatch.setattr(module, "request", lambda *a, **kw: (200, {"Location": "https://evil.test/upload"}, {}))
    with pytest.raises(DriveError, match="valid resumable"):
        asyncio.run(service.drive.upload(io.BytesIO(b"music"), 5, "checksum", "root", "song.ogg", None))
    monkeypatch.setattr(module, "request", lambda *a, **kw: (200, {}, {"files": [
        {"id": "1", "name": "same"}, {"id": "2", "name": "same"}]}))
    with pytest.raises(DriveError, match="Duplicate"):
        asyncio.run(service.drive.entries("root"))


def test_disconnect_removes_local_tokens_without_revoking_shared_rclone_login(service):
    connect(service)
    asyncio.run(service.drive.disconnect())
    saved = json.loads(service.drive.credentials_path.read_text())
    assert "refresh_token" not in saved and "access_token" not in saved
    assert saved["client_secret"] == "client-secret"
    assert not service.setting("drive_pending")


def test_stop_during_upload_drains_only_current_chunk_then_allows_account_switch(service, monkeypatch):
    connect(service)
    music(service, content=b"x" * (module.UPLOAD_CHUNK_SIZE * 2 + 123))
    fake = FakeDrive()
    entered, release = threading.Event(), threading.Event()

    def respond(method, url, **kwargs):
        if method == "PUT":
            entered.set()
            assert release.wait(5)
        return fake(method, url, **kwargs)

    monkeypatch.setattr(module, "request", respond)

    async def run():
        drive = service.drive
        drive.start()
        assert await asyncio.to_thread(entered.wait, 3)
        drive.stop()
        drive.stop()  # Repeated clicks must not interrupt protected request cleanup.
        assert drive.stopped and drive.stopping and service.busy
        assert not service.setting("drive_pending")
        with pytest.raises(RuntimeError, match="Stop syncing"):
            await drive.disconnect()
        with pytest.raises(RuntimeError):
            drive.start_connect(new_account=True)
        release.set()
        await drive.stop_task
        assert not drive.status["running"] and not drive.stopping
        assert not service.setting("drive_pending")
        assert not fake.uploads
        assert len(next(iter(fake.parts.values()))) == module.UPLOAD_CHUNK_SIZE
        assert len([call for call in fake.calls if call[0] == "PUT"]) == 1
        await drive.disconnect()
        result = drive.start_connect(new_account=True)
        assert "select_account" in result["url"]
        assert not drive.connected and not drive.credentials.get("refresh_token")

    asyncio.run(run())


def test_stopped_sync_survives_restart_and_all_triggers_until_explicit_resume(service, monkeypatch):
    connect(service)
    music(service)
    fake = FakeDrive()
    monkeypatch.setattr(module, "request", fake)

    async def run():
        service.drive.queue()
        service.drive.stop()
        service.drive.queue()
        service.drive.tick()
        assert not service.setting("drive_pending") and service.task is None
        await service.close()
        restarted = SyncService(service.state_dir, service.music_dir, runner=AsyncMock(),
            now=lambda: datetime(2026, 12, 6, 3, tzinfo=timezone.utc), clock=service.clock)
        try:
            restarted.ready = True
            assert restarted.drive.connected and restarted.drive.stopped
            restarted.drive.queue()
            await restarted.tick()
            assert not fake.calls and restarted.task is None
            with pytest.raises(RuntimeError, match="Resume syncing"):
                restarted.drive.start()
            restarted.drive.configure(CLIENT, auto_sync=True)
            assert restarted.drive.stopped and not restarted.setting("drive_pending")
            restarted.drive.start(resume=True)
            await restarted.task
            assert fake.uploads == [b"verified audio"]
            assert not restarted.drive.stopped
        finally:
            await restarted.close()

    asyncio.run(run())


def test_stop_before_worker_starts_and_during_spotify_work(service):
    connect(service)

    async def run():
        service.drive.start()
        service.drive.stop()
        await service.drive.stop_task
        assert not service.drive.status["running"] and not service.busy
        spotify = service.task = asyncio.create_task(asyncio.sleep(10))
        service.drive.stop()
        assert not spotify.cancelling()
        result = service.drive.start_connect(new_account=True)
        assert "select_account" in result["url"] and service.task is spotify
        spotify.cancel()
        with pytest.raises(asyncio.CancelledError):
            await spotify

    asyncio.run(run())


def test_account_switch_forgets_previous_account_even_if_google_declined(service):
    connect(service)
    service.drive.credentials.update(root_id="old-folder", folder_url="https://drive.google.com/drive/folders/old")
    service.set_setting("drive_last_sync", "previous upload")
    service.drive.queue()
    result = service.drive.start_connect(new_account=True)
    query = parse_qs(urlsplit(result["url"]).query)
    asyncio.run(service.drive.callback(query["state"][0], error="access_denied"))
    assert not service.drive.connected and service.drive.stopped
    assert not service.drive.credentials.get("root_id")
    assert not service.drive.credentials.get("refresh_token")
    assert service.drive.credentials["client_id"] == CLIENT
    assert not service.setting("drive_pending") and not service.setting("drive_last_sync")


def test_new_account_uses_new_identity_and_destination(service, monkeypatch):
    connect(service)
    drive = service.drive
    drive.credentials.update(root_id="old-folder", root_account="user-1")
    result = drive.start_connect(new_account=True)
    state = parse_qs(urlsplit(result["url"]).query)["state"][0]

    def respond(method, url, **kwargs):
        if url == TOKEN:
            return 200, {}, {"access_token": "new-access", "refresh_token": "new-refresh"}
        assert url == API + "/about"
        assert kwargs["headers"]["Authorization"] == "Bearer new-access"
        return 200, {}, {"user": {"permissionId": "user-2", "emailAddress": "new@example.test"}}

    monkeypatch.setattr(module, "request", respond)
    asyncio.run(drive.callback(state, code="new-account-code"))
    assert drive.connected and not drive.stopped
    assert drive.credentials["account_id"] == "user-2"
    assert drive.snapshot()["username"] == "new@example.test"
    assert not drive.credentials.get("root_id")
    assert service.setting("drive_pending")


def test_stop_during_authorization_cannot_reenable_uploads(service, monkeypatch):
    service.drive.configure(CLIENT, "secret")
    state = parse_qs(urlsplit(service.drive.authorize()).query)["state"][0]
    entered, release = threading.Event(), threading.Event()

    def respond(method, url, **kwargs):
        assert url == TOKEN
        entered.set()
        assert release.wait(5)
        return 200, {}, {"access_token": "new-access", "refresh_token": "new-refresh"}

    monkeypatch.setattr(module, "request", respond)

    async def run():
        callback = asyncio.create_task(service.drive.callback(state, code="code"))
        assert await asyncio.to_thread(entered.wait, 3)
        service.drive.stop()
        release.set()
        await callback
        assert service.drive.stopped and not service.drive.connected
        assert not service.setting("drive_pending")

    asyncio.run(run())


def test_large_audio_uses_confirmed_resumable_chunks(service, monkeypatch):
    connect(service)
    content = b"x" * (module.UPLOAD_CHUNK_SIZE * 2 + 123)
    music(service, content=content)
    fake = FakeDrive()
    monkeypatch.setattr(module, "request", fake)
    asyncio.run(service.drive.run())
    assert fake.uploads == [content]
    chunks = [call[2]["data"] for call in fake.calls if call[0] == "PUT"]
    assert list(map(len, chunks)) == [module.UPLOAD_CHUNK_SIZE, module.UPLOAD_CHUNK_SIZE, 123]


def test_http_contract_and_cross_origin_protection(service, monkeypatch):
    async def startup():
        service.ready = True

    monkeypatch.setattr(service, "startup", startup)
    with TestClient(create_app(service=service), base_url="http://127.0.0.1:8000") as client:
        assert client.post("/api/drive/connect", json={}).status_code == 400
        result = client.put("/api/drive/settings", json={"client_id": CLIENT, "client_secret": "private-secret"})
        assert result.status_code == 200 and "private-secret" not in result.text
        assert result.json()["configured"]
        assert client.post("/api/drive/connect", data={"client_id": CLIENT}).status_code == 415
        assert client.post("/api/drive/connect", json={}, headers={"Origin": "https://evil.test"}).status_code == 403
        url = client.post("/api/drive/connect", json={}).json()["url"]
        state = parse_qs(urlsplit(url).query)["state"][0]
        assert client.get("/api/drive/callback?state=wrong&code=code").status_code == 400
        response = client.get("/api/drive/callback", params={"state": state, "error": "access_denied"}, follow_redirects=False)
        assert response.status_code == 303 and response.headers["location"] == "/"
        assert response.headers["cache-control"] == "no-store"
        assert client.post("/api/drive/sync", json={}).status_code == 400
        assert client.post("/api/drive/stop", json={}, headers={"Origin": "https://evil.test"}).status_code == 403
        assert client.post("/api/drive/stop", content="{}").status_code == 415
        assert client.post("/api/drive/stop", json={}).json()["stopped"]
        assert client.post("/api/drive/resume", json={}).status_code == 400
        assert client.post("/api/box/connect", json={}).status_code == 404
