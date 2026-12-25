"""The life of a deletion request, as rows in governance.deletion_requests.

    AWAITING_NOTICE -> APPROVED -> ERASING -> ERASED -> VERIFIED

`erasure` does the work. This module only records what was asked, what was decided and how late it is.
"""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime, timedelta

from lakegov.engine import Engine, timestamp

ANSWER_WITHIN = timedelta(days=90)
WARN_AFTER = timedelta(days=60)
NOTICE_PERIOD = timedelta(hours=48)


class ErasureBlocked(RuntimeError):
    """The request may not be carried out now. The message is safe to log."""


def request_erasure(engine: Engine, customer_id: int, requester: str = "SELF", reason: str = "USER_REQUEST") -> str:
    """Record a request. USER_REQUEST is ready to run; INACTIVITY first needs a notice to the person."""
    if reason not in ("USER_REQUEST", "INACTIVITY"):
        raise ValueError(f"Unknown reason {reason!r}")
    if isinstance(customer_id, bool) or not isinstance(customer_id, int) or customer_id <= 0:
        raise ValueError("customer_id must be a positive integer")
    if not isinstance(requester, str) or not requester.strip():
        raise ValueError("requester must be non-empty")
    requester = requester.strip()
    engine.view("subject", "customer_id BIGINT", [(customer_id,)])
    existing = engine.sql(
        "SELECT request_id, status FROM ${catalog}.governance.deletion_requests "
        "WHERE status <> 'VERIFIED' AND customer_id IN (SELECT customer_id FROM subject)"
    )
    if existing:
        raise ErasureBlocked(
            f"Customer {customer_id} already has open request {existing[0]['request_id']} ({existing[0]['status']})"
        )
    now, request_id = engine.now(), f"DR-{uuid.uuid4().hex[:12]}"
    status = "APPROVED" if reason == "USER_REQUEST" else "AWAITING_NOTICE"
    engine.view(
        "new_request",
        "request_id STRING, customer_id BIGINT, requester STRING, reason STRING, status STRING, "
        "requested_at TIMESTAMP, due_date DATE, notice_sent_at TIMESTAMP, hold_until DATE, "
        "erased_at TIMESTAMP, verified_at TIMESTAMP",
        [
            (
                request_id, customer_id, requester, reason, status, now,
                (now + ANSWER_WITHIN).date(), None, None, None, None,
            )
        ],
    )  # fmt: skip
    engine.sql("INSERT INTO ${catalog}.governance.deletion_requests SELECT * FROM new_request")
    return request_id


def record_notice(engine: Engine, request_id: str) -> None:
    request = get_request(engine, request_id)
    if request["status"] != "AWAITING_NOTICE":
        raise ErasureBlocked(f"{request_id}: cannot record notice when status is {request['status']}")
    update_request(engine, request_id, f"status = 'APPROVED', notice_sent_at = {timestamp(engine.now())}")


def set_hold(engine: Engine, request_id: str, until: str | None) -> None:
    request = get_request(engine, request_id)
    if request["status"] == "VERIFIED":
        raise ErasureBlocked(f"{request_id}: cannot change hold on a VERIFIED request")
    if until is None:
        value = "CAST(NULL AS DATE)"
    else:
        if not isinstance(until, str) or not until.strip():
            raise ValueError("hold date must be an ISO date/timestamp string or None to clear")
        parsed = datetime.fromisoformat(until.strip())
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(UTC)
        value = f"DATE '{parsed.date()}'"
    update_request(engine, request_id, f"hold_until = {value}")


def get_request(engine: Engine, request_id: str) -> dict:
    rows = engine.sql(
        f"SELECT * FROM ${{catalog}}.governance.deletion_requests WHERE request_id = '{safe_id(request_id)}'"
    )
    if not rows:
        raise LookupError(f"No deletion request {request_id}")
    return rows[0]


def overdue(engine: Engine) -> list[dict]:
    """Open requests older than 60 days, which leaves 30 days to meet the 90-day limit."""
    limit = timestamp(engine.now() - WARN_AFTER)
    return engine.sql(
        "SELECT request_id, status, due_date FROM ${catalog}.governance.deletion_requests "
        f"WHERE status <> 'VERIFIED' AND requested_at <= {limit} ORDER BY due_date"
    )


def has_active_holds(engine: Engine) -> bool:
    """A legal hold means evidence must be kept, so while one is active nothing is vacuumed or expired."""
    return bool(
        engine.sql(
            "SELECT COUNT(*) AS n FROM ${catalog}.governance.deletion_requests "
            f"WHERE status <> 'VERIFIED' AND hold_until >= DATE '{engine.now().date()}'"
        )[0]["n"]
    )


def check_allowed(engine: Engine, request: dict) -> None:
    now, request_id = engine.now(), request["request_id"]
    if request["hold_until"] and request["hold_until"] >= now.date():
        raise ErasureBlocked(f"{request_id}: on legal hold until {request['hold_until']}")
    if request["reason"] == "INACTIVITY":
        sent = request["notice_sent_at"]
        if not sent or now - sent < NOTICE_PERIOD:
            raise ErasureBlocked(f"{request_id}: the person must get 48 hours' notice first")
    if request["status"] not in ("APPROVED", "ERASING"):
        raise ErasureBlocked(f"{request_id}: status is {request['status']}")


def update_request(engine: Engine, request_id: str, assignments: str) -> None:
    engine.sql(
        f"UPDATE ${{catalog}}.governance.deletion_requests SET {assignments} WHERE request_id = '{safe_id(request_id)}'"
    )


def safe_id(request_id: str) -> str:
    if not re.fullmatch(r"DR-[0-9a-f]{12}", request_id):
        raise ValueError("Malformed request id")
    return request_id
