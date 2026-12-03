import importlib.util
import os
import sqlite3
import sys

import httpx
import pytest
import pytest_asyncio
import respx
from httpx import ASGITransport, AsyncClient

from shared.problems import EVENT_NOT_PUBLISHED

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load_app(service="registration-service"):
    path = os.path.join(ROOT, "services", service, "app", "main.py")
    name = service.replace("-", "_") + "_under_test"
    if name in sys.modules:
        del sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.asyncio
@respx.mock
async def test_saga_happy_path(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "reg.db"))
    monkeypatch.setenv("EVENT_SERVICE_URL", "http://event.test")
    monkeypatch.setenv("PROFILE_SERVICE_URL", "http://profile.test")

    # Мокаем ответы других сервисов
    respx.get("http://profile.test/internal/v1/students/u1").mock(
        return_value=httpx.Response(200, json={"id": "u1", "status": "ACTIVE", "email": "u1@dstu.ru"}))
    respx.post("http://event.test/internal/v1/events/e1/seats/reserve").mock(
        return_value=httpx.Response(200, json={"ok": True}))
    respx.post("http://event.test/internal/v1/events/e1/seats/release").mock(
        return_value=httpx.Response(200, json={"ok": True}))

    mod = _load_app()

    class FakeBus:
        async def publish(self, *a, **kw): pass
        async def connect(self, *a, **kw): pass
        async def subscribe(self, *a, **kw): pass
        async def close(self): pass

    mod.bus = FakeBus()

    async with AsyncClient(transport=ASGITransport(app=mod.app), base_url="http://test") as c:
        r = await c.post("/api/v1/registrations",
                         headers={"X-Student-Id": "u1", "Idempotency-Key": "reg-1"},
                         json={"eventId": "e1"})
        assert r.status_code == 201, r.text
        assert r.json()["status"] == "CONFIRMED"


@pytest.mark.asyncio
@respx.mock
async def test_saga_banned_student(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "reg.db"))
    monkeypatch.setenv("EVENT_SERVICE_URL", "http://event.test")
    monkeypatch.setenv("PROFILE_SERVICE_URL", "http://profile.test")

    respx.get("http://profile.test/internal/v1/students/u-banned").mock(
        return_value=httpx.Response(200, json={"id": "u-banned", "status": "BANNED", "email": "b@dstu.ru"}))

    mod = _load_app()
    class FakeBus:
        async def publish(self, *a, **kw): pass
        async def connect(self, *a, **kw): pass
        async def subscribe(self, *a, **kw): pass
        async def close(self): pass
    mod.bus = FakeBus()

    async with AsyncClient(transport=ASGITransport(app=mod.app), base_url="http://test") as c:
        r = await c.post("/api/v1/registrations",
                         headers={"X-Student-Id": "u-banned", "Idempotency-Key": "reg-2"},
                         json={"eventId": "e1"})
        assert r.status_code == 403


class RecordingBus:
    def __init__(self):
        self.messages = []

    async def publish(self, topic, envelope):
        self.messages.append((topic, envelope))


@pytest_asyncio.fixture
async def reservation_services(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "event.db"))
    event = _load_app("event-service")
    reg_db = tmp_path / "registration.db"
    # Exercise the migration from the previous release's unique index.
    legacy_db = sqlite3.connect(reg_db)
    legacy_db.executescript("""
        CREATE TABLE registrations (
            id TEXT PRIMARY KEY, event_id TEXT NOT NULL, student_id TEXT NOT NULL,
            status TEXT NOT NULL, qr_token TEXT, waitlist_position INTEGER,
            created_at TEXT NOT NULL, expires_at TEXT
        );
        CREATE UNIQUE INDEX uq_reg_event_student ON registrations(event_id, student_id);
    """)
    legacy_db.close()
    monkeypatch.setenv("DB_PATH", str(reg_db))
    monkeypatch.setenv("EVENT_SERVICE_URL", "http://event.test")
    monkeypatch.setenv("PROFILE_SERVICE_URL", "http://profile.test")
    registration = _load_app()
    event.bus, registration.bus = RecordingBus(), RecordingBus()

    try:
        async with (
            AsyncClient(transport=ASGITransport(app=event.app), base_url="http://event.test") as events,
            AsyncClient(transport=ASGITransport(app=registration.app), base_url="http://registration.test") as regs,
        ):
            async def event_request(request):
                return await events.request(request.method, request.url, headers=request.headers, content=request.content)

            with respx.mock(assert_all_called=False) as router:
                router.route(host="event.test").mock(side_effect=event_request)
                router.route(host="profile.test").mock(
                    return_value=httpx.Response(200, json={"status": "ACTIVE", "email": "test@dstu.ru"}),
                )
                yield events, regs, event, registration
    finally:
        event.conn.close()
        registration.conn.close()


async def _event_id(events, seats=1, publish=True):
    headers = {"X-Roles": "admin", "Idempotency-Key": "create-event"}
    event = await events.post("/api/v1/admin/events", headers=headers, json={
        "title": "Test event", "type": "CONFERENCE", "venueId": 12, "seatLimit": seats,
        "startsAt": "2027-01-01T10:00:00Z", "endsAt": "2027-01-01T11:00:00Z",
    })
    assert event.status_code == 201, event.text
    event_id = event.json()["id"]
    if publish:
        response = await events.post(f"/api/v1/admin/events/{event_id}/publish", headers=headers)
        assert response.status_code == 200, response.text
    return event_id


async def _register(regs, event_id, key, student="u1"):
    return await regs.post("/api/v1/registrations", json={"eventId": event_id}, headers={
        "X-Student-Id": student, "Idempotency-Key": key,
    })


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True], ids=["draft", "cancelled"])
async def test_unpublished_event_rejects_registration(reservation_services, cancelled):
    events, regs, _, registration = reservation_services
    event_id = await _event_id(events, publish=cancelled)
    if cancelled:
        response = await events.delete(f"/api/v1/admin/events/{event_id}", headers={"X-Roles": "admin"})
        assert response.status_code == 204
    response = await _register(regs, event_id, "initial")
    assert response.status_code == 409, response.text
    assert response.json()["type"] == EVENT_NOT_PUBLISHED
    assert not registration.bus.messages
    assert registration.conn.execute("SELECT count(*) FROM registrations").fetchone()[0] == 0


@pytest.mark.asyncio
async def test_full_event_still_accepts_waitlist(reservation_services):
    events, regs, _, _ = reservation_services
    event_id = await _event_id(events)
    assert (await _register(regs, event_id, "first")).status_code == 201
    waiting = await _register(regs, event_id, "second", student="u2")
    assert waiting.status_code == 202, waiting.text
    assert waiting.json()["status"] == "WAITLISTED"


@pytest.mark.asyncio
async def test_cancellation_between_reservation_and_registration(reservation_services, monkeypatch):
    events, regs, event, registration = reservation_services
    event_id = await _event_id(events)
    reserve = registration._reserve_with_retry

    async def reserve_then_cancel(*args):
        result = await reserve(*args)
        cancelled = await events.delete(f"/api/v1/admin/events/{event_id}", headers={"X-Roles": "admin"})
        assert cancelled.status_code == 204
        topic, envelope = event.bus.messages[-1]
        await registration.handle_event_cancelled(topic, envelope)
        return result

    monkeypatch.setattr(registration, "_reserve_with_retry", reserve_then_cancel)
    response = await _register(regs, event_id, "initial")
    assert response.status_code == 409, response.text
    assert registration.conn.execute("SELECT count(*) FROM registrations").fetchone()[0] == 0


@pytest.mark.asyncio
async def test_cancelled_event_revokes_replay_and_qr(reservation_services):
    events, regs, event, registration = reservation_services
    event_id = await _event_id(events)
    first = await _register(regs, event_id, "same")
    assert first.status_code == 201
    assert (await _register(regs, event_id, "same")).json() == first.json()

    headers = {"X-Roles": "admin"}
    assert (await events.delete(f"/api/v1/admin/events/{event_id}", headers=headers)).status_code == 204
    # Verify the replay while delivery of the cancellation message is still pending.
    assert (await _register(regs, event_id, "same")).status_code == 409
    assert (await regs.get(f"/internal/v1/registrations/by-qr/{first.json()['qrToken']}")).status_code == 410
    topic, envelope = event.bus.messages[-1]
    await registration.handle_event_cancelled(topic, envelope)
    await registration.handle_event_cancelled(topic, envelope)
    assert (await _register(regs, event_id, "same")).status_code == 409
    assert (await regs.get(f"/internal/v1/registrations/by-qr/{first.json()['qrToken']}")).status_code == 410
    assert (await events.post(f"/api/v1/admin/events/{event_id}/publish", headers=headers)).status_code == 409
    assert event.conn.execute("SELECT count(*) FROM seat_reservations").fetchone()[0] == 0


@pytest.mark.asyncio
async def test_can_register_again_after_student_cancels(reservation_services):
    events, regs, event, registration = reservation_services
    event_id = await _event_id(events, seats=2)
    first = await _register(regs, event_id, "first")
    assert first.status_code == 201
    assert (await _register(regs, event_id, "duplicate")).status_code == 409
    assert event.conn.execute("SELECT seats_reserved FROM events WHERE id=?", (event_id,)).fetchone()[0] == 1

    cancelled = await regs.delete(f"/api/v1/registrations/{first.json()['id']}", headers={"X-Student-Id": "u1"})
    assert cancelled.status_code == 204
    assert (await _register(regs, event_id, "first")).status_code == 409
    second = await _register(regs, event_id, "second")
    assert second.status_code == 201, second.text
    assert first.json()["id"] != second.json()["id"]
    assert first.json()["qrToken"] != second.json()["qrToken"]
    assert [r[0] for r in registration.conn.execute("SELECT status FROM registrations ORDER BY rowid")] == [
        "CANCELLED", "CONFIRMED",
    ]


@pytest.mark.asyncio
async def test_attendance_checks_event_and_rejects_duplicate_no_show(monkeypatch, tmp_path):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "attendance.db"))
    monkeypatch.setenv("REGISTRATION_SERVICE_URL", "http://registration.test")
    attendance = _load_app("attendance-service")
    attendance.bus = RecordingBus()
    reg = {"id": "r1", "eventId": "e1", "studentId": "u1", "status": "CONFIRMED"}

    try:
        async with AsyncClient(transport=ASGITransport(app=attendance.app), base_url="http://attendance.test") as client:
            with respx.mock(assert_all_called=False) as router:
                router.route(host="registration.test").mock(return_value=httpx.Response(200, json=reg))
                scan = await client.post("/api/v1/attendance/scan", headers={"Idempotency-Key": "scan"}, json={
                    "eventId": "e2", "qrToken": "qr1", "scannedBy": "volunteer",
                })
                assert scan.status_code == 409
                no_show = {"eventId": "e1", "registrationId": "r1", "markedBy": "volunteer"}
                wrong_event = await client.post("/api/v1/attendance/no-show", headers={"Idempotency-Key": "wrong"},
                                                json={**no_show, "eventId": "e2"})
                assert wrong_event.status_code == 409
                first = await client.post("/api/v1/attendance/no-show", headers={"Idempotency-Key": "first"}, json=no_show)
                assert first.status_code == 201, first.text
                replay = await client.post("/api/v1/attendance/no-show", headers={"Idempotency-Key": "first"}, json=no_show)
                assert replay.json() == first.json()
                duplicate = await client.post("/api/v1/attendance/no-show", headers={"Idempotency-Key": "second"}, json=no_show)
                assert duplicate.status_code == 409
        assert len(attendance.bus.messages) == 1
    finally:
        attendance.conn.close()
