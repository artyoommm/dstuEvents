import asyncio
import json
import logging
import os
import sqlite3
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from typing import Optional

import httpx
from fastapi import FastAPI, Header, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from shared.database import connect
from shared.events import (
    TOPIC_EVENT_CANCELLED, TOPIC_REGISTRATION_CANCELLED,
    TOPIC_REGISTRATION_CONFIRMED, TOPIC_REGISTRATION_WAITLISTED, make_envelope,
)
from shared.idempotency import ensure_table, get_cached, save, request_hash
from shared.logging import configure_logging
from shared.problems import EVENT_NOT_PUBLISHED, NO_SEATS_AVAILABLE, ProblemException, install_problem_handlers
from shared.rabbit import RabbitBus

configure_logging("registration-service")
log = logging.getLogger(__name__)

DB_PATH = os.getenv("DB_PATH", "registration.db")
EVENT_URL = os.getenv("EVENT_SERVICE_URL", "http://localhost:8001")
PROFILE_URL = os.getenv("PROFILE_SERVICE_URL", "http://localhost:8004")

conn = connect(DB_PATH)
conn.executescript("""
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS registrations (
    id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    student_id TEXT NOT NULL,
    status TEXT NOT NULL,
    qr_token TEXT,
    waitlist_position INTEGER,
    created_at TEXT NOT NULL,
    expires_at TEXT
);
DROP INDEX IF EXISTS uq_reg_event_student;
CREATE UNIQUE INDEX IF NOT EXISTS uq_active_reg_event_student ON registrations(event_id, student_id)
    WHERE status IN ('PENDING','CONFIRMED','WAITLISTED');
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    processed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cancelled_events (event_id TEXT PRIMARY KEY);
COMMIT;
""")
ensure_table(conn)

bus = RabbitBus()


# --- Вспомогательные функции для HTTP-вызовов ---
async def _upstream(method: str, url: str, **kwargs):
    async with httpx.AsyncClient(timeout=5) as c:
        try:
            r = await c.request(method, url, **kwargs)
        except httpx.RequestError as e:
            raise ProblemException(503, "Upstream unavailable", str(e),
                                   "https://dstu-events.local/errors/service-unavailable")
        if r.status_code >= 400:
            try:
                b = r.json()
            except ValueError:
                b = None
            if not isinstance(b, dict):
                raise ProblemException(r.status_code, "Upstream error", r.text[:200])
            raise ProblemException(r.status_code, b.get("title", "Upstream error"),
                                   b.get("detail"), b.get("type", "about:blank"))
        return r.json()


async def _reserve_with_retry(event_id: str, student_id: str, reg_id: str):
    """Пытаемся зарезервировать место с 3 повторами (Circuit Breaker)"""
    last_err = None
    for attempt, delay in enumerate([0.0, 0.2, 0.5, 1.0]):
        if delay:
            await asyncio.sleep(delay)
        try:
            return await _upstream(
                "POST", f"{EVENT_URL}/internal/v1/events/{event_id}/seats/reserve",
                headers={"Idempotency-Key": f"reserve-{reg_id}"},
                json={"studentId": student_id, "registrationId": reg_id},
            )
        except ProblemException as e:
            # An older event-service identifies the same condition by its title.
            if e.problem.status == 409 and (e.problem.type == NO_SEATS_AVAILABLE or (
                    e.problem.type == "about:blank" and e.problem.title == "No seats available")):
                return None
            if e.problem.status < 500:
                raise
            last_err = e
            log.warning("reserve attempt %d failed: %s", attempt + 1, e.problem.title)
    raise last_err


async def _release_seat(event_id: str, student_id: str, reg_id: str, reason: str):
    """Компенсация: освобождение места при сбое"""
    try:
        await _upstream(
            "POST", f"{EVENT_URL}/internal/v1/events/{event_id}/seats/release",
            headers={"Idempotency-Key": f"release-{reg_id}-{reason}"},
            json={"studentId": student_id, "registrationId": reg_id, "reason": reason},
        )
        log.info("Компенсация: место для %s освобождено", reg_id)
    except Exception:
        log.exception("seat release failed for %s", reg_id)


# --- Асинхронные обработчики (Слушаем event.cancelled) ---
async def handle_event_cancelled(topic: str, envelope: dict):
    env_id = envelope.get("eventId")
    event_id = envelope["payload"]["eventId"]
    now = datetime.now(timezone.utc).isoformat()
    with conn:
        processed = conn.execute("INSERT OR IGNORE INTO processed_events VALUES (?,?)", (env_id, now))
        if processed.rowcount == 0:
            return
        conn.execute("INSERT OR IGNORE INTO cancelled_events VALUES (?)", (event_id,))
        rows = conn.execute(
            "UPDATE registrations SET status='CANCELLED' "
            "WHERE event_id=? AND status IN ('CONFIRMED','PENDING','WAITLISTED') RETURNING *",
            (event_id,),
        ).fetchall()

    for r in rows:
        try:
            await bus.publish(TOPIC_REGISTRATION_CANCELLED,
                              make_envelope(TOPIC_REGISTRATION_CANCELLED, {
                                  "registrationId": r["id"], "studentId": r["student_id"],
                                  "eventId": r["event_id"], "reason": "EVENT_CANCELLED",
                              }, envelope.get("correlationId", "")))
        except Exception:
            log.exception("publish registration.cancelled failed")

    log.info("event.cancelled processed: %d registrations cancelled", len(rows))


# --- Фоновая задача для протухания PENDING-заявок (TTL) ---
async def _ttl_loop():
    while True:
        await asyncio.sleep(30)
        try:
            now = datetime.now(timezone.utc).isoformat()
            rows = conn.execute(
                "SELECT * FROM registrations WHERE status='PENDING' AND expires_at < ?", (now,)
            ).fetchall()
            for r in rows:
                with conn:
                    updated = conn.execute(
                        "UPDATE registrations SET status='EXPIRED' WHERE id=? AND status='PENDING'", (r["id"],),
                    )
                if updated.rowcount:
                    await _release_seat(r["event_id"], r["student_id"], r["id"], "EXPIRED")
        except Exception:
            log.exception("ttl loop error")


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        await bus.connect()
        await bus.subscribe("registration-service", [TOPIC_EVENT_CANCELLED], handle_event_cancelled)
    except Exception:
        log.exception("rabbit connect failed")
    ttl_task = asyncio.create_task(_ttl_loop())
    yield
    ttl_task.cancel()
    await bus.close()


app = FastAPI(title="registration-service", lifespan=lifespan)
install_problem_handlers(app)


# --- Схемы данных ---
class CreateRegistrationRequest(BaseModel):
    eventId: str


class ConfirmRegistrationRequest(BaseModel):
    correlationId: str


# --- Вспомогательные функции ---
def _reg_dict(row) -> dict:
    return {
        "id": row["id"], "eventId": row["event_id"], "studentId": row["student_id"],
        "status": row["status"], "qrToken": row["qr_token"],
        "waitlistPosition": row["waitlist_position"], "createdAt": row["created_at"],
        "expiresAt": row["expires_at"],
    }


def _paginate(items, page, size):
    total = len(items)
    total_pages = (total + size - 1) // size if total else 0
    return {"content": items[page * size: (page + 1) * size], "page": page, "size": size,
            "totalElements": total, "totalPages": total_pages}


def _ensure_event_not_cancelled(event_id: str):
    if conn.execute("SELECT 1 FROM cancelled_events WHERE event_id=?", (event_id,)).fetchone():
        raise ProblemException(409, "Event is not published", "Status is CANCELLED", EVENT_NOT_PUBLISHED)


def _cached_registration(idempotency_key: str, request_digest: str):
    cached = get_cached(conn, idempotency_key, request_digest)
    if cached is None:
        return None
    body, code = cached
    registration = json.loads(body)
    row = conn.execute("SELECT status FROM registrations WHERE id=?", (registration["id"],)).fetchone()
    if row is None or row["status"] in ("CANCELLED", "EXPIRED", "REJECTED"):
        raise ProblemException(409, "Registration is no longer active")
    return JSONResponse(content=registration, status_code=code)


# --- Публичные эндпоинты ---
@app.post("/api/v1/registrations", status_code=201)
async def create_registration(
        req: CreateRegistrationRequest,
        x_student_id: str = Header(..., alias="X-Student-Id"),
        idempotency_key: str = Header(..., alias="Idempotency-Key"),
        x_correlation_id: Optional[str] = Header(None, alias="X-Correlation-Id"),
):
    r_hash = request_hash({**req.model_dump(), "studentId": x_student_id})
    _ensure_event_not_cancelled(req.eventId)
    cached = _cached_registration(idempotency_key, r_hash)
    if cached:
        event = await _upstream("GET", f"{EVENT_URL}/api/v1/events/{req.eventId}")
        if event["status"] != "PUBLISHED":
            raise ProblemException(409, "Event is not published", f"Status is {event['status']}", EVENT_NOT_PUBLISHED)
        return _cached_registration(idempotency_key, r_hash)

    # ШАГ 1: Проверяем статус студента (profile-service)
    profile = await _upstream("GET", f"{PROFILE_URL}/internal/v1/students/{x_student_id}")
    if profile["status"] != "ACTIVE":
        raise ProblemException(403, "Student cannot register", f"Status is {profile['status']}")

    # ШАГ 2: Резервируем место (event-service)
    reg_id = str(uuid.uuid4())
    reserve = await _reserve_with_retry(req.eventId, x_student_id, reg_id)
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()
    result = {"id": reg_id, "eventId": req.eventId, "studentId": x_student_id, "createdAt": now_iso}
    payload = {"registrationId": reg_id, "studentId": x_student_id, "eventId": req.eventId}
    try:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            _ensure_event_not_cancelled(req.eventId)
            cached = _cached_registration(idempotency_key, r_hash)
            if cached is None:
                position = qr_token = expires_at = None
                if reserve is None:
                    position = conn.execute(
                        "SELECT COALESCE(MAX(waitlist_position), 0) + 1 FROM registrations "
                        "WHERE event_id=? AND status='WAITLISTED'", (req.eventId,),
                    ).fetchone()[0]
                    status, code, topic = "WAITLISTED", 202, TOPIC_REGISTRATION_WAITLISTED
                    result.update(status=status, waitlistPosition=position)
                    payload["position"] = position
                else:
                    qr_token = f"QR-{req.eventId[:8]}-{uuid.uuid4().hex[:8]}"
                    expires_at = (now + timedelta(minutes=15)).isoformat()
                    status, code, topic = "CONFIRMED", 201, TOPIC_REGISTRATION_CONFIRMED
                    result.update(status=status, qrToken=qr_token)
                    payload.update(qrToken=qr_token, studentEmail=profile.get("email"))
                conn.execute(
                    "INSERT INTO registrations (id, event_id, student_id, status, qr_token, waitlist_position, "
                    "created_at, expires_at) VALUES (?,?,?,?,?,?,?,?)",
                    (reg_id, req.eventId, x_student_id, status, qr_token, position, now_iso, expires_at),
                )
                save(conn, idempotency_key, r_hash, json.dumps(result), code)
    except sqlite3.IntegrityError as exc:
        if reserve is not None:
            await _release_seat(req.eventId, x_student_id, reg_id, "CANCELLED_BY_STUDENT")
        raise ProblemException(409, "Already registered for this event") from exc
    except Exception:
        if reserve is not None:
            await _release_seat(req.eventId, x_student_id, reg_id, "CANCELLED_BY_STUDENT")
        raise
    if cached is not None:
        if reserve is not None:
            await _release_seat(req.eventId, x_student_id, reg_id, "CANCELLED_BY_STUDENT")
        return cached

    await bus.publish(topic, make_envelope(topic, payload, x_correlation_id or ""))
    return JSONResponse(content=result, status_code=code)


@app.get("/api/v1/registrations/my")
async def list_my_registrations(
        x_student_id: str = Header(..., alias="X-Student-Id"),
        status: Optional[str] = Query(None),
        page: int = Query(0, ge=0),
        size: int = Query(20, ge=1, le=100),
):
    q = "SELECT * FROM registrations WHERE student_id=?"
    args = [x_student_id]
    if status: q += " AND status=?"; args.append(status)
    q += " ORDER BY created_at DESC"
    rows = conn.execute(q, args).fetchall()
    return _paginate([_reg_dict(r) for r in rows], page, size)


@app.delete("/api/v1/registrations/{reg_id}", status_code=204)
async def cancel_registration(reg_id: str, x_student_id: str = Header(..., alias="X-Student-Id")):
    row = conn.execute("SELECT * FROM registrations WHERE id=?", (reg_id,)).fetchone()
    if not row: raise ProblemException(404, "Registration not found")
    if row["student_id"] != x_student_id: raise ProblemException(403, "Forbidden")
    if row["status"] in ("CANCELLED", "EXPIRED", "REJECTED"):
        raise ProblemException(409, "Registration in final state")

    conn.execute("UPDATE registrations SET status='CANCELLED' WHERE id=?", (reg_id,))
    conn.commit()
    if row["status"] in ("CONFIRMED", "PENDING"):
        await _release_seat(row["event_id"], row["student_id"], reg_id, "CANCELLED_BY_STUDENT")
    await bus.publish(TOPIC_REGISTRATION_CANCELLED, make_envelope(TOPIC_REGISTRATION_CANCELLED, {
        "registrationId": reg_id, "studentId": row["student_id"],
        "eventId": row["event_id"], "reason": "STUDENT_CANCELLED",
    }, ""))
    return None


# --- Внутренние эндпоинты ---
@app.get("/internal/v1/registrations/by-qr/{token}")
async def get_by_qr(token: str):
    row = conn.execute("SELECT * FROM registrations WHERE qr_token=?", (token,)).fetchone()
    if not row:
        raise ProblemException(404, "Registration not found by QR")
    if row["status"] == "CANCELLED":
        raise ProblemException(410, "QR token revoked")
    event = await _upstream("GET", f"{EVENT_URL}/api/v1/events/{row['event_id']}")
    current = conn.execute("SELECT * FROM registrations WHERE id=?", (row["id"],)).fetchone()
    if event["status"] == "CANCELLED" or current["status"] == "CANCELLED":
        raise ProblemException(410, "QR token revoked")
    return _reg_dict(current)


@app.get("/internal/v1/registrations/{reg_id}")
async def get_reg_internal(reg_id: str):
    row = conn.execute("SELECT * FROM registrations WHERE id=?", (reg_id,)).fetchone()
    if not row: raise ProblemException(404, "Registration not found")
    return _reg_dict(row)
