"""Erases a person from every layer, then proves it once old table versions have expired.

    APPROVED -> ERASING -> ERASED -> (deleted files expire) -> VERIFIED

Two rules shape this module. SQL never contains an email, phone number, or customer id, because Delta and the query
history keep statement text long after the rows are gone: identifiers reach SQL only through temporary views. And the
identifiers are saved to a file before anything is deleted, so a run that dies half way can finish the job even though
the tables it would have looked them up in are already empty.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
# What Databricks (and the local stand-in) say when an old version can no longer be read, which is the result we want.
GONE = frozenset(
    {
        "FILE_NOT_FOUND",
        "FILE_NOT_EXIST",
        "VERSION_NOT_FOUND",
        "BEYOND_DELETED_FILE_RETENTION",
        "DELTA_FILE_NOT_FOUND",
        "DELTA_FILE_NOT_FOUND_DETAILED",
        "DELTA_VERSION_NOT_FOUND",
        "DELTA_BEYOND_DELETED_FILE_RETENTION",
    }
)
_PHONE_SEPARATORS = r"[\s.()/\u2013\u2014\u200b\u200c\u200d\ufeff-]*"
_ORPHAN_ORDER_PREDICATE = (
    "customer_id IS NULL AND trim(lower(customer_email)) IN (SELECT value FROM subject_keys WHERE kind = 'email')"
)
_ERROR_CODE = re.compile(r"\[([A-Z][A-Z0-9_.]+)\]")
# Two backslashes: the pattern has to match a literal one, and `\u` on its own is an invalid regular expression.
_BACKSLASH_U_RE_SQL = "concat(chr(92), chr(92), 'u[0-9a-fA-F]{4}')"


class ErasureBlocked(RuntimeError):
    """The request may not be carried out now. The message is safe to log."""


# ---------------------------------------------------------------- requests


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
    _update(engine, request_id, f"status = 'APPROVED', notice_sent_at = {_timestamp(engine.now())}")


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
    return f"TIMESTAMP '{moment.isoformat(sep=' ')}'"


def _error_code(error: Exception) -> str | None:
    match = _ERROR_CODE.search(str(error))
    return match.group(1) if match else None


def _split_lines(text: str) -> list[str]:
    if not text:
        return []
    lines = re.split(r"\r?\n", text)
    if lines and lines[-1] == "":
        lines.pop()
    return lines


def _decode_json_escapes(text: str) -> str:
    if "\\u" not in text:
        return text

    def replace(match: re.Match[str]) -> str:
        try:
            return json.loads(f'"{match.group(0)}"')
        except json.JSONDecodeError:
            return match.group(0)

    return re.sub(r"(?:\\u[0-9a-fA-F]{4})+", replace, text)


def _normalize_id(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        stripped = value.strip()
        if re.fullmatch(r"-?\d+", stripped):
            return int(stripped)
        if re.fullmatch(r"-?\d+\.0+", stripped):
            return int(stripped.split(".", 1)[0])
    return None


# ---------------------------------------------------------------- who we are looking for


@dataclass(frozen=True)
class Subject:
    """Everything that identifies one person, including addresses they no longer use."""

    customer_id: int
    emails: frozenset[str]
    phones: frozenset[str]  # last ten digits

    def __post_init__(self) -> None:
        object.__setattr__(self, "emails", frozenset(cleaned for e in self.emails if (cleaned := e.strip().lower())))
        object.__setattr__(self, "phones", frozenset(p.strip() for p in self.phones if p and p.strip()))

    @cached_property
    def _patterns(self) -> list[re.Pattern]:
        emails = [rf"(?<![\w.+-]){re.escape(e)}(?![A-Za-z0-9-]|\.\w)" for e in sorted(self.emails)]
        prefix = rf"(?:(?:\(\s*(?:\+|00)?91\s*\)|(?:\+|00|0)?91|0){_PHONE_SEPARATORS})?"
        phones = [r"(?<!\d)" + prefix + _PHONE_SEPARATORS.join(p) + r"(?!\d)" for p in sorted(self.phones)]
        return [re.compile(p, re.IGNORECASE) for p in emails + phones]

    def is_mentioned(self, text: str | None) -> bool:
        return any(p.search(text or "") for p in self._patterns)

    def scrub(self, text: str | None) -> str | None:
        if not text:
            return text
        for pattern in self._patterns:
            text = pattern.sub(ERASED_TEXT, text)
        return text

    def owns(self, record: dict) -> bool:
        """True when a whole field is theirs. Checks every field, since quarantined rows have wrong names."""
        if _normalize_id(record.get("customer_id")) == self.customer_id:
            return True
        skip_body = record.get("customer_id") is not None
        return any(
            t.strip().lower() in self.emails or _phone_key(t) in self.phones
            for t in self._iter_values(record, skip_body=skip_body)
        )

    def _iter_values(self, value: object, *, skip_body: bool = False) -> Iterator[str]:
        if isinstance(value, str):
            yield value
        elif isinstance(value, int) and not isinstance(value, bool):
            # A phone number sent as a JSON number counts as well.
            yield str(value)
        elif isinstance(value, dict):
            for k, v in value.items():
                if skip_body and k == "body":
                    continue
                yield from self._iter_values(v, skip_body=False)
        elif isinstance(value, list):
            for item in value:
                yield from self._iter_values(item, skip_body=False)

    def triage(self, payload: str) -> str | None:
        """The payload to keep: unchanged, with mentions removed, or None to delete the record."""
        try:
            record = json.loads(payload)
        except json.JSONDecodeError:
            record = None
        if not isinstance(record, dict):
            decoded = _decode_json_escapes(payload)
            own_id = re.search(rf'"customer_id"\s*:\s*"?\s*{self.customer_id}(?:[^\d]|$)', decoded)
            return None if own_id or self.is_mentioned(decoded) else payload
        if self.owns(record):
            return None
        scrubbed = self._scrub_strings(record)
        if scrubbed == record:
            return payload
        dumped = json.dumps(scrubbed, ensure_ascii=False)
        try:
            dumped.encode("utf-8")
        except UnicodeEncodeError:
            return json.dumps(scrubbed, ensure_ascii=True)
        return dumped

    def _scrub_strings(self, value: object) -> object:
        """Works on parsed values, because replacing text inside raw JSON could make it invalid."""
        if isinstance(value, str):
            return self.scrub(value)
        if isinstance(value, dict):
            return {(self.scrub(k) if isinstance(k, str) else k): self._scrub_strings(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self._scrub_strings(v) for v in value]
        return value


def _phone_key(text: str) -> str | None:
    stripped = text.strip()
    if not stripped or not re.fullmatch(r"[\d\s.()/+\u2013\u2014\u200b\u200c\u200d\ufeff-]+", stripped):
        return None
    compact = re.sub(r"[\s.()/\u2013\u2014\u200b\u200c\u200d\ufeff-]+", "", stripped)
    match = re.fullmatch(r"(?:\+91|0091|091|91|0)?([6-9]\d{9})", compact)
    return match.group(1) if match else None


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
    _replace(path, json.dumps(content, ensure_ascii=False))


def load_subject(engine: Engine, request_id: str) -> Subject:
    saved = json.loads(_work_file(engine, request_id).read_text(encoding="utf-8"))
    return Subject(saved["customer_id"], frozenset(saved["emails"]), frozenset(saved["phones"]))


def _landing_files(engine: Engine) -> Iterator[Path]:
    root = engine.volume("landing", "files")
    for path in sorted(root.glob("*/*.jsonl")):
        if path.is_symlink() or path.parent.is_symlink():
            continue
        yield path


def _read_landing_lines(path: Path, *, fallback: bool = False) -> tuple[list[str] | None, bool]:
    try:
        with path.open(encoding="utf-8-sig", newline="\n") as handle:
            return _split_lines(handle.read()), False
    except UnicodeDecodeError as error:
        log.warning("Landing file %s is not valid UTF-8: %s", path.name, type(error).__name__)
        if not fallback:
            return None, True
        return _split_lines(path.read_bytes().decode("utf-8-sig", errors="replace")), True


def find_identifiers(engine: Engine, customer_id: int) -> Subject:
    """Collect every email and phone the person has had, from Silver, Bronze, quarantine and landing."""
    target_id = int(customer_id)
    emails: set[str] = set()
    phones: set[str] = set()

    def note(record: object) -> None:
        if isinstance(record, dict) and _normalize_id(record.get("customer_id")) == target_id:
            if isinstance(email := record.get("email"), str) and (cleaned := email.strip().lower()):
                emails.add(cleaned)
            phone = record.get("phone")
            if isinstance(phone, str | int) and not isinstance(phone, bool) and (key := _phone_key(str(phone))):
                phones.add(key)

    engine.view("subject", "customer_id BIGINT", [(target_id,)])
    for row in engine.sql(
        "SELECT customer_id, email, phone FROM ${catalog}.silver.customers "
        "WHERE customer_id IN (SELECT customer_id FROM subject)"
    ):
        note(row)
    payloads = [
        row["payload"]
        for table in ("bronze.customers_raw", "quarantine.rejected_records")
        for row in engine.sql(
            f"SELECT r.payload FROM ${{catalog}}.{table} AS r JOIN subject AS s ON true "
            f"WHERE regexp_like(r.payload, {_BACKSLASH_U_RE_SQL}) "
            "OR regexp_like(r.payload, concat('\"customer_id\"', chr(92), 's*:', chr(92), 's*\"?', "
            "chr(92), 's*', CAST(s.customer_id AS STRING), '([^0-9]|$)'))"
        )
    ]
    for path in _landing_files(engine):
        if path.parent.name == "customers":
            lines, _ = _read_landing_lines(path)
            if lines is not None:
                payloads += lines
    for payload in payloads:
        try:
            note(json.loads(payload))
        except json.JSONDecodeError:
            continue
    return Subject(target_id, frozenset(emails), frozenset(phones))


def _collect_subject(engine: Engine, request_id: str, customer_id: int) -> Subject:
    """What the tables say now, plus what an earlier run saved before it deleted anything."""
    subject = find_identifiers(engine, customer_id)
    if _work_file(engine, request_id).exists():
        earlier = load_subject(engine, request_id)
        subject = Subject(subject.customer_id, subject.emails | earlier.emails, subject.phones | earlier.phones)
    return subject


# ---------------------------------------------------------------- searching


def _publish_keys(engine: Engine, subject: Subject) -> None:
    keys = [
        (str(subject.customer_id), "customer_id"),
        *((cleaned, "email") for e in sorted(subject.emails) if (cleaned := e.strip().lower())),
        *((p.strip(), "phone") for p in sorted(subject.phones) if p and p.strip()),
    ]
    engine.view("subject_keys", "value STRING, kind STRING", keys)
    engine.view("subject", "customer_id BIGINT", [(subject.customer_id,)])


def _text_hits(
    engine: Engine,
    table: str,
    key: str,
    column: str,
    at: str = "",
    *,
    include_id: bool = True,
    check_escapes: bool = False,
) -> list[dict]:
    """Rows whose text might mention the person. Broad on purpose; Subject makes the final decision."""
    predicates = [
        f"(k.kind = 'email' AND contains(lower(r.{column}), k.value))",
        f"(k.kind = 'phone' AND contains(regexp_replace(r.{column}, '[^0-9]', ''), k.value))",
    ]
    if include_id:
        predicates.append(
            "(k.kind = 'customer_id' AND regexp_like("
            f"r.{column}, concat('\"customer_id\"', chr(92), 's*:', chr(92), 's*\"?', "
            "chr(92), 's*', k.value, '([^0-9]|$)')))"
        )
    join_sql = (
        f"SELECT DISTINCT r.{key}, r.{column} FROM ${{catalog}}.{table}{at} AS r "
        f"JOIN subject_keys AS k ON {' OR '.join(predicates)}"
    )
    if not check_escapes:
        return engine.sql(join_sql)
    escape_sql = (
        f"SELECT DISTINCT r.{key}, r.{column} FROM ${{catalog}}.{table}{at} AS r "
        f"WHERE regexp_like(r.{column}, {_BACKSLASH_U_RE_SQL})"
    )
    return engine.sql(f"{join_sql} UNION {escape_sql}")


def count_traces(engine: Engine, table: str, subject: Subject, version: int | None = None) -> int:
    """How many records in a table, or in an old version of it, still belong to or mention the person."""
    at = "" if version is None else f" VERSION AS OF {int(version)}"
    if table in RAW_TABLES:
        hits = _text_hits(engine, table, "record_id", "payload", at, include_id=True, check_escapes=True)
        return sum(subject.triage(r["payload"]) != r["payload"] for r in hits)
    if table == "silver.orders":
        return engine.sql(
            f"SELECT COUNT(*) AS n FROM ${{catalog}}.{table}{at} "
            f"WHERE customer_id IN (SELECT customer_id FROM subject) OR ({_ORPHAN_ORDER_PREDICATE})"
        )[0]["n"]
    if table == "silver.support_tickets":
        owned_ids = {
            r["ticket_id"]
            for r in engine.sql(
                f"SELECT ticket_id FROM ${{catalog}}.{table}{at} WHERE customer_id IN (SELECT customer_id FROM subject)"
            )
        }
        body_hits = _text_hits(engine, table, "ticket_id", "body", at, include_id=False)
        redacted_hits = _text_hits(engine, table, "ticket_id", "body_redacted", at, include_id=False)
        mentioned_ids = {r["ticket_id"] for r in body_hits if subject.is_mentioned(r["body"])} | {
            r["ticket_id"] for r in redacted_hits if subject.is_mentioned(r["body_redacted"])
        }
        return len(owned_ids | mentioned_ids)
    return engine.sql(
        f"SELECT COUNT(*) AS n FROM ${{catalog}}.{table}{at} WHERE customer_id IN (SELECT customer_id FROM subject)"
    )[0]["n"]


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
    work_file = _work_file(engine, request_id)
    if request["status"] == "ERASING" and not work_file.exists():
        raise ErasureBlocked(f"{request_id}: status is ERASING but work file is missing")
    subject = _collect_subject(engine, request_id, request["customer_id"])
    _publish_keys(engine, subject)
    _refuse_shared_identifiers(engine, subject)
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


def _has_active_holds(engine: Engine) -> bool:
    today = engine.now().date()
    return bool(
        engine.sql(
            "SELECT COUNT(*) AS n FROM ${catalog}.governance.deletion_requests "
            f"WHERE status <> 'VERIFIED' AND hold_until >= DATE '{today}'"
        )[0]["n"]
    )


def _refuse_shared_identifiers(engine: Engine, subject: Subject | None = None) -> None:
    """Stop when another customer uses the same email or phone, unless that customer is being erased as well.

    Erasing one of the two also removes records the other could have been found by, so the other's identifiers
    are saved first.
    """
    if subject is None:
        subject_id = int(engine.sql("SELECT customer_id FROM subject LIMIT 1")[0]["customer_id"])
        key_rows = engine.sql("SELECT value, kind FROM subject_keys")
        emails = frozenset(r["value"] for r in key_rows if r["kind"] == "email")
        phones = frozenset(r["value"] for r in key_rows if r["kind"] == "phone")
        subject = Subject(subject_id, emails, phones)
    subject_id, emails, phones = subject.customer_id, subject.emails, subject.phones
    if not emails and not phones:
        return

    now = engine.now()
    today = now.date()
    notice_cutoff = _timestamp(now - NOTICE_PERIOD)
    active_rows = engine.sql(
        "SELECT request_id, customer_id, status FROM ${catalog}.governance.deletion_requests "
        "WHERE status IN ('APPROVED', 'ERASING') "
        f"AND (hold_until IS NULL OR hold_until < DATE '{today}') "
        f"AND (reason <> 'INACTIVITY' OR (notice_sent_at IS NOT NULL AND notice_sent_at <= {notice_cutoff}))"
    )
    # An ERASING request without its work file has lost its identifiers, so it does not count.
    also_erased = {
        int(r["customer_id"]): r
        for r in active_rows
        if r["status"] == "APPROVED" or _work_file(engine, r["request_id"]).exists()
    }

    def sharer(record: object) -> int | None:
        """The other customer this record belongs to, if it holds one of the subject's identifiers."""
        if not isinstance(record, dict):
            return None
        other_id = _normalize_id(record.get("customer_id"))
        if other_id is None or other_id == subject_id:
            return None
        email = record.get("email")
        if isinstance(email, str) and email.strip().lower() in emails:
            return other_id
        phone = record.get("phone")
        is_phone = isinstance(phone, str | int) and not isinstance(phone, bool)
        return other_id if is_phone and _phone_key(str(phone)) in phones else None

    silver_rows = engine.sql(
        "SELECT DISTINCT c.customer_id, c.email, c.phone FROM ${catalog}.silver.customers AS c "
        "JOIN subject_keys AS k ON (k.kind = 'email' AND trim(lower(c.email)) = k.value) "
        "OR (k.kind = 'phone' AND right(regexp_replace(c.phone, '[^0-9]', ''), 10) = k.value) "
        "WHERE c.customer_id NOT IN (SELECT customer_id FROM subject)"
    )
    bronze_hits = _text_hits(
        engine, "bronze.customers_raw", "record_id", "payload", include_id=False, check_escapes=True
    )
    candidates: list[object] = list(silver_rows)
    for row in bronze_hits:
        try:
            candidates.append(json.loads(row["payload"]))
        except json.JSONDecodeError:
            continue
    for path in _landing_files(engine):
        if path.parent.name == "customers":
            lines, _ = _read_landing_lines(path)
            if lines is None:
                continue
            for line in lines:
                if not line.strip():
                    continue
                try:
                    candidates.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    sharers = {other_id for record in candidates if (other_id := sharer(record)) is not None}
    if sharers - also_erased.keys():
        raise ErasureBlocked("An email or phone is shared with another customer. A person has to decide.")
    unsaved = [also_erased[i] for i in sorted(sharers) if also_erased[i]["status"] == "APPROVED"]
    for other in unsaved:
        other_subject = _collect_subject(engine, other["request_id"], int(other["customer_id"]))
        _save_subject(engine, other["request_id"], other_subject)
    if unsaved:
        _publish_keys(engine, subject)  # looking up the others replaced the temporary views


def _replace(path: Path, text: str) -> None:
    temporary = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        temporary.write_text(text, encoding="utf-8", newline="\n")
        temporary.replace(path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _scrub_landing(engine: Engine, subject: Subject, *, write: bool) -> int:
    changed = 0
    for path in _landing_files(engine):
        lines, unreadable = _read_landing_lines(path, fallback=True)
        assert lines is not None
        # An erased record leaves an empty line, so the record ids of the lines after it do not shift.
        kept = [(subject.triage(line) or "") if line.strip() else line for line in lines]
        differences = sum(a != b for a, b in zip(lines, kept, strict=True))
        if differences and write and not unreadable:
            _replace(path, "\n".join(kept) + "\n")
        changed += differences
    return changed


def _erase_raw(engine: Engine, table: str, subject: Subject) -> int:
    verdicts = [
        (r["record_id"], r["payload"], subject.triage(r["payload"]))
        for r in _text_hits(engine, table, "record_id", "payload", include_id=True, check_escapes=True)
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
    if table == "silver.orders":
        engine.sql(
            f"DELETE FROM ${{catalog}}.{table} "
            f"WHERE customer_id IN (SELECT customer_id FROM subject) OR ({_ORPHAN_ORDER_PREDICATE})"
        )
    else:
        engine.sql(f"DELETE FROM ${{catalog}}.{table} WHERE customer_id IN (SELECT customer_id FROM subject)")
    if table == "silver.support_tickets":
        # Other people's tickets stay, without the erased person's number or address in them.
        body_hits = _text_hits(engine, table, "ticket_id", "body", include_id=False)
        redacted_hits = _text_hits(engine, table, "ticket_id", "body_redacted", include_id=False)
        hit_ids = sorted(
            {r["ticket_id"] for r in body_hits if subject.is_mentioned(r["body"])}
            | {r["ticket_id"] for r in redacted_hits if subject.is_mentioned(r["body_redacted"])}
        )
        if hit_ids:
            engine.view("mentions", "ticket_id STRING", [(ticket_id,) for ticket_id in hit_ids])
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
    today = engine.now().date()
    if request["hold_until"] and request["hold_until"] >= today:
        raise ErasureBlocked(f"{request_id}: on legal hold until {request['hold_until']}")
    if request["erased_at"] is None:
        raise ErasureBlocked(f"{request_id}: erased_at is missing")
    if engine.now() < request["erased_at"] + DELETED_FILES_KEPT:
        ready = (request["erased_at"] + DELETED_FILES_KEPT).date()
        raise ErasureBlocked(f"{request_id}: old versions stay readable until {ready}")
    if _has_active_holds(engine):
        raise ErasureBlocked(f"{request_id}: an active legal hold pauses VACUUM")
    subject = load_subject(engine, request_id)
    _publish_keys(engine, subject)

    landing = _scrub_landing(engine, subject, write=False)
    evidence = [("landing files", landing, "FOUND" if landing else "CLEAN", "current files")]
    for table in PERSONAL_TABLES:
        if _has_active_holds(engine):
            raise ErasureBlocked(f"{request_id}: an active legal hold pauses VACUUM")
        vacuum(engine, table)
        evidence.append((table, *_check_versions(engine, table, subject)))
    _record(engine, request_id, uuid.uuid4().hex[:12], "VERIFY", evidence)
    if any(result != "CLEAN" for _, _, result, _ in evidence):
        log.error("%s: not verified, see governance.deletion_evidence", request_id)
        return False
    _update(engine, request_id, f"status = 'VERIFIED', verified_at = {_timestamp(engine.now())}")
    _work_file(engine, request_id).unlink(missing_ok=True)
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
            code = _error_code(error)
            if code in GONE:
                expired += 1
            else:
                # Only the error code is kept, since a message could quote data.
                unknown.add(code or type(error).__name__)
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
        except Exception as error:
            code = _error_code(error)
            log.error("%s failed: %s%s", request_id, type(error).__name__, f" [{code}]" if code else "")
            outcome[request_id] = "FAILED"
    return outcome


def erase_all(engine: Engine) -> dict[str, str]:
    return process(engine, "'APPROVED', 'ERASING'", erase)


def verify_all(engine: Engine) -> dict[str, str]:
    return process(engine, "'ERASED'", verify)
