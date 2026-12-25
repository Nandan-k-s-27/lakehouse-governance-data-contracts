"""Erases a person from every layer, then proves it once old table versions have expired.

    APPROVED -> ERASING -> ERASED -> (deleted files expire) -> VERIFIED

Two rules shape this module. SQL never contains an email or phone number, because Delta and the query
history keep statement text long after the rows are gone: identifiers reach SQL only through temporary
views. And the identifiers are saved to a file before anything is deleted, so a run that dies half way
can finish the job even though the tables it would have looked them up in are already empty.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import cached_property
from pathlib import Path

from lakegov.engine import Engine
from lakegov.pipeline import SOURCES, build_gold

log = logging.getLogger(__name__)

RAW_TABLES = {**{f"bronze.{s}_raw": s for s in SOURCES}, "quarantine.rejected_records": None}
SILVER_TABLES = ("silver.customers", "silver.orders", "silver.support_tickets", "silver.consents")
GOLD_TABLES = ("gold.fact_orders", "gold.daily_sales")
PERSONAL_TABLES = (*RAW_TABLES, *SILVER_TABLES, "gold.fact_orders")
ALL_TABLES = (*RAW_TABLES, *SILVER_TABLES, *GOLD_TABLES)

DELETED_FILES_KEPT = timedelta(days=7)  # delta.deletedFileRetentionDuration in 02_tables.sql
ANSWER_WITHIN = timedelta(days=90)
WARN_AFTER = timedelta(days=60)
NOTICE_PERIOD = timedelta(hours=48)
ERASED_TEXT = "[erased]"
# What Databricks says when an old version can no longer be read, which is the result we want.
GONE = ("FILE_NOT_FOUND", "FILE_NOT_EXIST", "VERSION_NOT_FOUND", "BEYOND_DELETED_FILE_RETENTION")


class ErasureBlocked(RuntimeError):
    """The request may not be carried out now. The message is safe to log."""


# ---------------------------------------------------------------- requests


def request_erasure(engine: Engine, customer_id: int, requester: str = "SELF", reason: str = "USER_REQUEST") -> str:
    """Record a request. USER_REQUEST is ready to run; INACTIVITY first needs a notice to the person."""
    if reason not in ("USER_REQUEST", "INACTIVITY"):
        raise ValueError(f"Unknown reason {reason!r}")
    now, request_id = engine.now(), f"DR-{uuid.uuid4().hex[:12]}"
    status = "APPROVED" if reason == "USER_REQUEST" else "AWAITING_NOTICE"
    engine.view(
        "new_request",
        "request_id STRING, customer_id BIGINT, requester STRING, reason STRING, status STRING, "
        "requested_at TIMESTAMP, due_date DATE, notice_sent_at TIMESTAMP, hold_until DATE, "
        "erased_at TIMESTAMP, verified_at TIMESTAMP",
        [
            (
                request_id, int(customer_id), requester, reason, status, now,
                (now + ANSWER_WITHIN).date(), None, None, None, None,
            )
        ],
    )  # fmt: skip
    engine.sql("INSERT INTO ${catalog}.governance.deletion_requests SELECT * FROM new_request")
    return request_id


def record_notice(engine: Engine, request_id: str) -> None:
    _update(engine, request_id, f"status = 'APPROVED', notice_sent_at = {_timestamp(engine.now())}")


def set_hold(engine: Engine, request_id: str, until: str | None) -> None:
    value = f"DATE '{datetime.fromisoformat(until).date()}'" if until else "CAST(NULL AS DATE)"
    _update(engine, request_id, f"hold_until = {value}")


def get_request(engine: Engine, request_id: str) -> dict:
    rows = engine.sql(
        f"SELECT * FROM ${{catalog}}.governance.deletion_requests WHERE request_id = '{_safe(request_id)}'"
    )
    if not rows:
        raise LookupError(f"No deletion request {request_id}")
    return rows[0]


def overdue(engine: Engine) -> list[dict]:
    """Open requests older than 60 days, which leaves 30 days to meet the 90-day limit."""
    limit = _timestamp(engine.now() - WARN_AFTER)
    return engine.sql(
        "SELECT request_id, status, due_date FROM ${catalog}.governance.deletion_requests "
        f"WHERE status <> 'VERIFIED' AND requested_at <= {limit} ORDER BY due_date"
    )


def _update(engine: Engine, request_id: str, assignments: str) -> None:
    engine.sql(
        f"UPDATE ${{catalog}}.governance.deletion_requests SET {assignments} WHERE request_id = '{_safe(request_id)}'"
    )


def _safe(request_id: str) -> str:
    if not re.fullmatch(r"DR-[0-9a-f]{12}", request_id):
        raise ValueError("Malformed request id")
    return request_id


def _timestamp(moment: datetime) -> str:
    return f"TIMESTAMP '{moment.isoformat(sep=' ', timespec='seconds')}'"


# ---------------------------------------------------------------- who we are looking for


@dataclass(frozen=True)
class Subject:
    """Everything that identifies one person, including addresses they no longer use."""

    customer_id: int
    emails: frozenset[str]
    phones: frozenset[str]  # last ten digits

    @cached_property
    def _patterns(self) -> list[re.Pattern]:
        emails = [rf"(?<![\w.+-]){re.escape(e)}(?![\w-])" for e in sorted(self.emails)]
        phones = [r"(?<!\d)(?:\+?91[\s.()-]*|0)?" + r"[\s.()-]*".join(p) + r"(?!\d)" for p in sorted(self.phones)]
        return [re.compile(p, re.IGNORECASE) for p in emails + phones]

    def is_mentioned(self, text: str | None) -> bool:
        return any(p.search(text or "") for p in self._patterns)

    def scrub(self, text: str | None) -> str | None:
        for pattern in self._patterns:
            text = pattern.sub(ERASED_TEXT, text) if text else text
        return text

    def owns(self, record: dict) -> bool:
        """True when a whole field is theirs. Checks every field, since quarantined rows have wrong names."""
        if str(record.get("customer_id")) == str(self.customer_id):
            return True
        # A phone number sent as a JSON number counts as well.
        texts = [str(v) for v in record.values() if isinstance(v, str | int)]
        return any(t.strip().lower() in self.emails or _phone_key(t) in self.phones for t in texts)

    def triage(self, payload: str) -> str | None:
        """The payload to keep: unchanged, with mentions removed, or None to delete the record."""
        try:
            record = json.loads(payload)
        except json.JSONDecodeError:
            record = None
        if not isinstance(record, dict):
            own_id = re.search(rf'"customer_id"\s*:\s*"?{self.customer_id}\b', payload)
            return None if own_id or self.is_mentioned(payload) else payload
        if self.owns(record):
            return None
        scrubbed = self._scrub_strings(record)
        return payload if scrubbed == record else json.dumps(scrubbed)

    def _scrub_strings(self, value: object) -> object:
        """Works on parsed values, because replacing text inside raw JSON could make it invalid."""
        if isinstance(value, str):
            return self.scrub(value)
        if isinstance(value, dict):
            return {k: self._scrub_strings(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self._scrub_strings(v) for v in value]
        return value


def _phone_key(text: str) -> str | None:
    digits = re.sub(r"\D", "", text)
    looks_like_phone = re.fullmatch(r"[\d\s.()+-]+", text.strip()) and 10 <= len(digits) <= 13
    return digits[-10:] if looks_like_phone else None


def _work_file(engine: Engine, request_id: str) -> Path:
    return engine.volume("governance", "erasure_work") / f"{_safe(request_id)}.json"


def _save_subject(engine: Engine, request_id: str, subject: Subject) -> None:
    path = _work_file(engine, request_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    content = {
        "customer_id": subject.customer_id,
        "emails": sorted(subject.emails),
        "phones": sorted(subject.phones),
    }
    _replace(path, json.dumps(content))


def load_subject(engine: Engine, request_id: str) -> Subject:
    saved = json.loads(_work_file(engine, request_id).read_text(encoding="utf-8"))
    return Subject(saved["customer_id"], frozenset(saved["emails"]), frozenset(saved["phones"]))


def _landing_files(engine: Engine) -> Iterator[Path]:
    yield from sorted(engine.volume("landing", "files").glob("*/*.jsonl"))


def find_identifiers(engine: Engine, customer_id: int) -> Subject:
    """Collect every email and phone the person has had, from Silver, Bronze, quarantine and landing."""
    emails: set[str] = set()
    phones: set[str] = set()

    def note(record: object) -> None:
        if isinstance(record, dict) and str(record.get("customer_id")) == str(customer_id):
            if isinstance(email := record.get("email"), str):
                emails.add(email.strip().lower())
            if isinstance(phone := record.get("phone"), str) and (key := _phone_key(phone)):
                phones.add(key)

    for row in engine.sql(
        f"SELECT customer_id, email, phone FROM ${{catalog}}.silver.customers WHERE customer_id = {int(customer_id)}"
    ):
        note(row)
    payloads = [
        row["payload"]
        for table in ("bronze.customers_raw", "quarantine.rejected_records")
        for row in engine.sql(f"SELECT payload FROM ${{catalog}}.{table} WHERE contains(payload, '{int(customer_id)}')")
    ]
    for path in _landing_files(engine):
        if path.parent.name == "customers":
            payloads += path.read_text(encoding="utf-8").splitlines()
    for payload in payloads:
        try:
            note(json.loads(payload))
        except json.JSONDecodeError:
            continue
    return Subject(int(customer_id), frozenset(emails), frozenset(phones))


# ---------------------------------------------------------------- searching


def _publish_keys(engine: Engine, subject: Subject) -> None:
    keys = [(str(subject.customer_id),), *((e,) for e in subject.emails), *((p,) for p in subject.phones)]
    engine.view("subject_keys", "value STRING", keys)
    engine.view("subject", "customer_id BIGINT", [(subject.customer_id,)])


def _text_hits(engine: Engine, table: str, key: str, column: str, at: str = "") -> list[dict]:
    """Rows whose text might mention the person. Broad on purpose; Subject makes the final decision."""
    return engine.sql(
        f"SELECT DISTINCT r.{key}, r.{column} FROM ${{catalog}}.{table}{at} AS r JOIN subject_keys AS k "
        f"ON contains(lower(r.{column}), k.value) OR contains(regexp_replace(r.{column}, '[^0-9]', ''), k.value)"
    )


def count_traces(engine: Engine, table: str, subject: Subject, version: int | None = None) -> int:
    """How many records in a table, or in an old version of it, still belong to or mention the person."""
    at = "" if version is None else f" VERSION AS OF {int(version)}"
    if table in RAW_TABLES:
        hits = _text_hits(engine, table, "record_id", "payload", at)
        return sum(subject.triage(r["payload"]) != r["payload"] for r in hits)
    owned = engine.sql(
        f"SELECT COUNT(*) AS n FROM ${{catalog}}.{table}{at} AS r "
        "WHERE r.customer_id IN (SELECT customer_id FROM subject)"
    )[0]["n"]
    if table == "silver.orders":
        owned += engine.sql(
            f"SELECT COUNT(*) AS n FROM ${{catalog}}.{table}{at} AS r WHERE r.customer_id IS NULL "
            "AND lower(r.customer_email) IN (SELECT value FROM subject_keys)"
        )[0]["n"]
    if table == "silver.support_tickets":
        hits = _text_hits(engine, table, "ticket_id", "body", at)
        owned += sum(subject.is_mentioned(r["body"]) for r in hits)
    return owned


def find_person(engine: Engine, subject: Subject) -> dict[str, int]:
    """Traces per place in the current data. All zeros means the person cannot be found."""
    _publish_keys(engine, subject)
    found = {"landing files": _scrub_landing(engine, subject, write=False)}
    return found | {table: count_traces(engine, table, subject) for table in PERSONAL_TABLES}


# ---------------------------------------------------------------- erasing


def erase(engine: Engine, request_id: str) -> dict[str, int]:
    """Remove the person from the live data. Safe to run again after a failure."""
    request = get_request(engine, request_id)
    _check_allowed(engine, request)
    subject = find_identifiers(engine, request["customer_id"])
    if _work_file(engine, request_id).exists():
        earlier = load_subject(engine, request_id)
        subject = Subject(subject.customer_id, subject.emails | earlier.emails, subject.phones | earlier.phones)
    _publish_keys(engine, subject)
    _refuse_shared_identifiers(engine)
    _save_subject(engine, request_id, subject)
    _update(engine, request_id, "status = 'ERASING'")

    # Sources first. If Silver were cleaned before Bronze, the next pipeline run would bring the person back.
    removed = {"landing files": _scrub_landing(engine, subject, write=True)}
    for table in RAW_TABLES:
        removed[table] = _erase_raw(engine, table, subject)
    for table in SILVER_TABLES:
        removed[table] = _erase_silver(engine, table, subject)
    removed["gold.fact_orders"] = count_traces(engine, "gold.fact_orders", subject)
    build_gold(engine)
    for table in ALL_TABLES:
        engine.sql(f"REORG TABLE ${{catalog}}.{table} APPLY (PURGE)")

    left = {place: n for place, n in find_person(engine, subject).items() if n}
    run_id = uuid.uuid4().hex[:12]
    _record(
        engine,
        request_id,
        run_id,
        "ERASE",
        [
            (
                place,
                n,
                "FOUND" if place in left else "REMOVED" if n else "CLEAN",
                f"{left.get(place, 0)} left",
            )
            for place, n in removed.items()
        ],
    )
    if left:
        raise RuntimeError(f"{request_id}: traces remain in {', '.join(left)}")
    _update(engine, request_id, f"status = 'ERASED', erased_at = {_timestamp(engine.now())}")
    return removed


def _check_allowed(engine: Engine, request: dict) -> None:
    now, request_id = engine.now(), request["request_id"]
    if request["hold_until"] and request["hold_until"] >= now.date():
        raise ErasureBlocked(f"{request_id}: on legal hold until {request['hold_until']}")
    if request["reason"] == "INACTIVITY":
        sent = request["notice_sent_at"]
        if not sent or now - sent < NOTICE_PERIOD:
            raise ErasureBlocked(f"{request_id}: the person must get 48 hours' notice first")
    if request["status"] not in ("APPROVED", "ERASING"):
        raise ErasureBlocked(f"{request_id}: status is {request['status']}")


def _refuse_shared_identifiers(engine: Engine) -> None:
    shared = engine.sql(
        "SELECT COUNT(*) AS n FROM ${catalog}.silver.customers AS c "
        "JOIN subject_keys AS k ON lower(c.email) = k.value "
        "OR right(regexp_replace(c.phone, '[^0-9]', ''), 10) = k.value "
        "WHERE c.customer_id NOT IN (SELECT customer_id FROM subject)"
    )[0]["n"]
    if shared:
        raise ErasureBlocked("An email or phone is shared with another customer. A person has to decide.")


def _replace(path: Path, text: str) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(text, encoding="utf-8", newline="\n")
    temporary.replace(path)


def _scrub_landing(engine: Engine, subject: Subject, *, write: bool) -> int:
    changed = 0
    for path in _landing_files(engine):
        lines = path.read_text(encoding="utf-8").splitlines()
        # An erased record leaves an empty line, so the record ids of the lines after it do not shift.
        kept = [(subject.triage(line) or "") if line.strip() else line for line in lines]
        differences = sum(a != b for a, b in zip(lines, kept, strict=True))
        if differences and write:
            _replace(path, "\n".join(kept) + "\n")
        changed += differences
    return changed


def _erase_raw(engine: Engine, table: str, subject: Subject) -> int:
    verdicts = [
        (r["record_id"], r["payload"], subject.triage(r["payload"]))
        for r in _text_hits(engine, table, "record_id", "payload")
    ]
    delete = [(record_id,) for record_id, _, after in verdicts if after is None]
    rewrite = [(record_id, after) for record_id, before, after in verdicts if after not in (None, before)]
    if delete:
        engine.view("records_to_erase", "record_id STRING", delete)
        engine.sql(f"DELETE FROM ${{catalog}}.{table} WHERE record_id IN (SELECT record_id FROM records_to_erase)")
    if rewrite:
        engine.view("records_to_scrub", "record_id STRING, payload STRING", rewrite)
        engine.sql(
            f"MERGE INTO ${{catalog}}.{table} AS t USING records_to_scrub AS s ON t.record_id = s.record_id "
            "WHEN MATCHED THEN UPDATE SET payload = s.payload"
        )
    return len(delete) + len(rewrite)


def _erase_silver(engine: Engine, table: str, subject: Subject) -> int:
    removed = count_traces(engine, table, subject)
    engine.sql(f"DELETE FROM ${{catalog}}.{table} WHERE customer_id IN (SELECT customer_id FROM subject)")
    if table == "silver.orders":
        engine.sql(
            f"DELETE FROM ${{catalog}}.{table} WHERE customer_id IS NULL "
            "AND lower(customer_email) IN (SELECT value FROM subject_keys)"
        )
    if table == "silver.support_tickets":
        # Other people's tickets stay, without the erased person's number or address in them.
        hits = [r for r in _text_hits(engine, table, "ticket_id", "body") if subject.is_mentioned(r["body"])]
        if hits:
            engine.view("mentions", "ticket_id STRING", [(r["ticket_id"],) for r in hits])
            tickets = engine.sql(
                f"SELECT ticket_id, body, body_redacted FROM ${{catalog}}.{table} "
                "WHERE ticket_id IN (SELECT ticket_id FROM mentions)"
            )
            rows = [(t["ticket_id"], subject.scrub(t["body"]), subject.scrub(t["body_redacted"])) for t in tickets]
            engine.view("tickets_to_scrub", "ticket_id STRING, body STRING, body_redacted STRING", rows)
            engine.sql(
                f"MERGE INTO ${{catalog}}.{table} AS t USING tickets_to_scrub AS s ON t.ticket_id = s.ticket_id "
                "WHEN MATCHED THEN UPDATE SET body = s.body, body_redacted = s.body_redacted"
            )
    return removed


# ---------------------------------------------------------------- proving it


def verify(engine: Engine, request_id: str) -> bool:
    """After deleted files have expired, remove them and look for the person in every readable version."""
    request = get_request(engine, request_id)
    if request["status"] != "ERASED":
        raise ErasureBlocked(f"{request_id}: status is {request['status']}, not ERASED")
    if engine.now() < request["erased_at"] + DELETED_FILES_KEPT:
        ready = (request["erased_at"] + DELETED_FILES_KEPT).date()
        raise ErasureBlocked(f"{request_id}: old versions stay readable until {ready}")
    subject = load_subject(engine, request_id)
    _publish_keys(engine, subject)

    landing = _scrub_landing(engine, subject, write=False)
    evidence = [("landing files", landing, "FOUND" if landing else "CLEAN", "current files")]
    for table in PERSONAL_TABLES:
        vacuum(engine, table)
        evidence.append((table, *_check_versions(engine, table, subject)))
    _record(engine, request_id, uuid.uuid4().hex[:12], "VERIFY", evidence)
    if any(result != "CLEAN" for _, _, result, _ in evidence):
        log.error("%s: not verified, see governance.deletion_evidence", request_id)
        return False
    _work_file(engine, request_id).unlink()
    _update(engine, request_id, f"status = 'VERIFIED', verified_at = {_timestamp(engine.now())}")
    return True


def vacuum(engine: Engine, table: str) -> None:
    engine.sql(f"VACUUM ${{catalog}}.{table}")


def _check_versions(engine: Engine, table: str, subject: Subject) -> tuple[int, str, str]:
    traces = count_traces(engine, table, subject)
    versions = [r["version"] for r in engine.sql(f"DESCRIBE HISTORY ${{catalog}}.{table}")]
    readable, expired, unknown = 0, 0, set()
    for version in sorted(versions)[:-1]:
        try:
            traces += count_traces(engine, table, subject, version)
            readable += 1
        except Exception as error:
            if any(code in str(error) for code in GONE):
                expired += 1
            else:
                # Only the error code is kept, since a message could quote data.
                code = re.search(r"\[([A-Z][A-Z_.]+)\]", str(error))
                unknown.add(code.group(1) if code else type(error).__name__)
    # A version that needs one missing file fails as a whole and could hide a file that is still there.
    # After VACUUM nothing may be left waiting for removal.
    waiting = len(engine.sql(f"VACUUM ${{catalog}}.{table} DRY RUN"))
    detail = f"{readable} old versions searched, {expired} expired, {waiting} files waiting"
    if traces:
        return traces, "FOUND", detail
    if unknown or waiting:
        return 0, "NOT_CHECKABLE", f"{detail} {' '.join(sorted(unknown))}".strip()
    return 0, "CLEAN", detail


def _record(engine: Engine, request_id: str, run_id: str, phase: str, rows: list[tuple[str, int, str, str]]) -> None:
    now = engine.now()
    engine.view(
        "new_evidence",
        "request_id STRING, run_id STRING, phase STRING, object_name STRING, records_affected BIGINT, "
        "result STRING, detail STRING, recorded_at TIMESTAMP",
        [(request_id, run_id, phase, name, count, result, detail, now) for name, count, result, detail in rows],
    )
    engine.sql("INSERT INTO ${catalog}.governance.deletion_evidence SELECT * FROM new_evidence")


# ---------------------------------------------------------------- the daily job


def process(engine: Engine, status: str, action: Callable[[Engine, str], object]) -> dict[str, str]:
    """Run an action on every request in a status. One failure does not stop the others."""
    outcome = {}
    for row in engine.sql(
        "SELECT request_id FROM ${catalog}.governance.deletion_requests "
        f"WHERE status IN ({status}) ORDER BY requested_at"
    ):
        request_id = row["request_id"]
        try:
            outcome[request_id] = "FAILED" if action(engine, request_id) is False else "DONE"
        except ErasureBlocked as reason:
            outcome[request_id] = f"WAITING {reason}"
        except Exception:
            log.exception("%s failed", request_id)
            outcome[request_id] = "FAILED"
    return outcome


def erase_all(engine: Engine) -> dict[str, str]:
    return process(engine, "'APPROVED', 'ERASING'", erase)


def verify_all(engine: Engine) -> dict[str, str]:
    return process(engine, "'ERASED'", verify)
