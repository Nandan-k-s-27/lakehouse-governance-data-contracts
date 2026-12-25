"""Landing files to Bronze, Silver and Gold."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from lakegov.contract import MAX_FUTURE_SKEW, TYPES, Contract
from lakegov.engine import Engine, timestamp
from lakegov.redact import redact

log = logging.getLogger(__name__)

SOURCES = {
    "customers": "customer_id",
    "orders": "order_id",
    "support_tickets": "ticket_id",
    "consents": "consent_id",
}
SOURCE_TYPES: dict[str, dict[str, str]] = {
    "customers": {"customer_id": "integer", "birth_date": "date", "updated_at": "timestamp"},
    "support_tickets": {"customer_id": "integer", "created_at": "timestamp"},
    "consents": {"customer_id": "integer", "given_at": "timestamp", "withdrawn_at": "timestamp"},
}
FILE_NAME_RE = re.compile(r"[a-z_]+/[\w.-]+")
RAW_SCHEMA = "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP"
REJECT_SCHEMA = (
    "record_id STRING, source STRING, payload STRING, reasons STRING, source_file STRING, rejected_at TIMESTAMP"
)


class _DuplicateKeyError(ValueError):
    """Raised when a JSON object repeats a key."""


def _no_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    obj: dict[str, object] = {}
    for key, value in pairs:
        if key in obj:
            raise _DuplicateKeyError(key)
        obj[key] = value
    return obj


@dataclass(frozen=True)
class FileResult:
    source_file: str
    accepted: int
    rejected: int
    is_fresh: bool | None

    @property
    def status(self) -> str:
        if not self.rejected:
            return "OK"
        return "PARTIAL" if self.accepted else "REJECTED"


def ingest(engine: Engine, contract: Contract, replay: frozenset[str] = frozenset()) -> list[FileResult]:
    """Load landing files that have not been loaded yet, plus any named in `replay`."""
    loaded = {r["source_file"] for r in engine.sql("SELECT source_file FROM ${catalog}.governance.ingestion_log")}
    found = list(_landing_files(engine))
    if missing := sorted(replay - {name for _, name, _ in found}):
        raise FileNotFoundError(f"Unknown replay file(s): {', '.join(missing)}")
    results = []
    for source, source_file, path in found:
        if source_file in loaded and source_file not in replay:
            continue
        if not FILE_NAME_RE.fullmatch(source_file):
            # Names end up in SQL. The file stays where it is, and is reported on every run until it is renamed.
            log.error("%r: not loaded, a file name may only hold letters, digits, dots, hyphens and _", source_file)
            results.append(FileResult(source_file, 0, 1, None))
            continue
        results.append(_ingest_file(engine, contract, source, source_file, path, source_file in loaded))
    return results


def _landing_files(engine: Engine) -> Iterator[tuple[str, str, Path]]:
    for source in SOURCES:
        for path in sorted((engine.volume("landing", "files") / source).glob("*.jsonl")):
            if path.is_symlink():
                log.warning("Skipping symlink landing file: %s/%s", source, path.name)
            else:
                yield source, f"{source}/{path.name}", path


@dataclass
class _Batch:
    """One file, sorted into rows for Bronze and rows for quarantine."""

    good: list[tuple] = field(default_factory=list)
    bad: list[tuple] = field(default_factory=list)
    event_times: list[datetime] = field(default_factory=list)


def _parse(line: str) -> tuple[object, list[str]]:
    try:
        return json.loads(line, object_pairs_hook=_no_duplicate_keys), []
    except _DuplicateKeyError:
        return None, ["record contains duplicate JSON keys"]
    except (ValueError, RecursionError):
        # Also raised for numbers with thousands of digits and for very deep nesting.
        return None, ["record is not valid JSON"]


def _read_batch(contract: Contract, source: str, source_file: str, path: Path, now: datetime) -> _Batch:
    batch, seen = _Batch(), set()
    try:
        # Split strictly on \n (stripping optional \r) so \u2028/\u2029/\x85 stay inside JSON strings;
        # utf-8-sig strips an optional UTF-8 BOM on line 1.
        with path.open(encoding="utf-8-sig", newline="\n") as handle:
            for number, raw in enumerate(handle, start=1):
                line = raw.removesuffix("\n").removesuffix("\r")
                if not line.strip():
                    continue
                record_id = f"{source_file}#{number}"
                record, reasons = _parse(line)
                reasons = reasons or _problems(contract, source, record, seen)
                if reasons:
                    batch.bad.append((record_id, source, line, "; ".join(reasons), source_file, now))
                    continue
                batch.good.append((record_id, line, source_file, now))
                if source == "orders" and contract.freshness_column:
                    batch.event_times.append(datetime.fromisoformat(record[contract.freshness_column]))
    except UnicodeDecodeError:
        return _Batch(bad=[(f"{source_file}#0", source, "", "file is not valid UTF-8", source_file, now)])
    return batch


def _clear_earlier_load(engine: Engine, source: str, source_file: str, batch: _Batch, already_loaded: bool) -> None:
    """Remove what an earlier load of this file left behind, so loading it twice changes nothing."""
    where = f"WHERE source_file = '{source_file}'"
    earlier = {r["record_id"] for r in engine.sql(f"SELECT record_id FROM ${{catalog}}.bronze.{source}_raw {where}")}
    rejected = engine.sql(f"SELECT 1 FROM ${{catalog}}.quarantine.rejected_records {where} LIMIT 1")
    if not (already_loaded or earlier or rejected):
        return
    if already_loaded and (removed := earlier - {row[0] for row in batch.good}):
        log.warning(
            "%s: replay removed %d previously accepted row(s); Silver/Gold may retain stale rows",
            source_file,
            len(removed),
        )
    for table in (f"bronze.{source}_raw", "quarantine.rejected_records", "governance.ingestion_log"):
        engine.sql(f"DELETE FROM ${{catalog}}.{table} {where}")


def _ingest_file(
    engine: Engine, contract: Contract, source: str, source_file: str, path: Path, already_loaded: bool
) -> FileResult:
    now = engine.now()
    batch = _read_batch(contract, source, source_file, path, now)
    _clear_earlier_load(engine, source, source_file, batch, already_loaded)
    if batch.good:
        engine.view("incoming", RAW_SCHEMA, batch.good)
        engine.sql(f"INSERT INTO ${{catalog}}.bronze.{source}_raw SELECT * FROM incoming")
    if batch.bad:
        engine.view("incoming_rejects", REJECT_SCHEMA, batch.bad)
        engine.sql("INSERT INTO ${catalog}.quarantine.rejected_records SELECT * FROM incoming_rejects")
    is_fresh = contract.is_fresh(batch.event_times, now)
    result = FileResult(source_file, len(batch.good), len(batch.bad), is_fresh)
    engine.view(
        "ingested",
        "source_file STRING, source STRING, rows_accepted BIGINT, rows_rejected BIGINT, "
        "status STRING, is_fresh BOOLEAN, ingested_at TIMESTAMP",
        [(source_file, source, result.accepted, result.rejected, result.status, is_fresh, now)],
    )
    # The log row goes in last: a file without one is loaded again.
    engine.sql("INSERT INTO ${catalog}.governance.ingestion_log SELECT * FROM ingested")
    if batch.bad or is_fresh is False:
        log.warning("%s: %d rejected, %d accepted, fresh=%s", source_file, result.rejected, result.accepted, is_fresh)
    return result


def late_feed(engine: Engine, contract: Contract) -> str | None:
    """Why the orders feed breaks the freshness its contract promises, or None. Catches a feed that just stops."""
    if not contract.freshness:
        return None
    now = engine.now()
    newest = engine.sql(
        f"SELECT MAX({contract.freshness_column}) AS newest FROM ${{catalog}}.silver.orders "
        f"WHERE {contract.freshness_column} <= {timestamp(now + MAX_FUTURE_SKEW)}"
    )[0]["newest"]
    if newest is None or contract.is_fresh([newest], now):
        return None
    return f"newest order is from {newest:%Y-%m-%d %H:%M} UTC, the contract allows {contract.freshness}"


def _problems(contract: Contract, source: str, record: object, seen: set) -> list[str]:
    if source != "orders":
        return _type_problems(source, record)
    reasons = contract.violations(record)
    if reasons:
        return reasons
    for column in contract.unique:
        value = record.get(column)
        if value is None:
            continue
        if (column, value) in seen:
            reasons.append(f"{column}: repeated in this file")
        seen.add((column, value))
    return reasons


def _type_problems(source: str, record: object) -> list[str]:
    """Sources without a contract: the key must be there, and typed columns must survive the cast to Silver."""
    if not isinstance(record, dict):
        return ["record is not a JSON object"]
    key, reasons = SOURCES[source], []
    value = record.get(key)
    if value is None:
        reasons.append(f"{key}: required")
    elif key not in SOURCE_TYPES[source] and not isinstance(value, str):
        reasons.append(f"{key}: not a string")
    elif isinstance(value, str) and not value.strip():
        reasons.append(f"{key}: blank")
    reasons += [
        f"{name}: not a {kind}"
        for name, kind in SOURCE_TYPES[source].items()
        if record.get(name) is not None and not TYPES[kind](record[name])
    ]
    return reasons


def _latest(source: str, columns: dict[str, str], newest_by: str) -> str:
    """The newest payload for each key in Bronze, with typed columns."""
    picked = ", ".join(
        f"CAST(get_json_object(payload, '$.{name}') AS {kind}) AS {name}" for name, kind in columns.items()
    )
    return (
        f"SELECT {', '.join(columns)} FROM (SELECT {', '.join(columns)}, "
        f"ROW_NUMBER() OVER (PARTITION BY {SOURCES[source]} ORDER BY {newest_by}) AS position "
        f"FROM (SELECT record_id, {RECORD_LINE} AS record_line, ingested_at, {picked} "
        f"FROM ${{catalog}}.bronze.{source}_raw)) WHERE position = 1"
    )


def _merge(engine: Engine, table: str, key: str, columns: list[str], select: str) -> None:
    changed = " OR ".join(f"t.{c} IS DISTINCT FROM s.{c}" for c in columns if c != key)
    engine.sql(
        f"MERGE INTO ${{catalog}}.{table} AS t USING ({select}) AS s ON t.{key} = s.{key} "
        f"WHEN MATCHED AND ({changed}) THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


CUSTOMERS = {
    "customer_id": "BIGINT",
    "full_name": "STRING",
    "email": "STRING",
    "phone": "STRING",
    "birth_date": "DATE",
    "address": "STRING",
    "city": "STRING",
    "updated_at": "TIMESTAMP",
}
ORDERS = {
    "order_id": "STRING",
    "customer_email": "STRING",
    "city": "STRING",
    "amount": "DECIMAL(12,2)",
    "order_ts": "TIMESTAMP",
}
TICKETS = {"ticket_id": "STRING", "customer_id": "BIGINT", "body": "STRING", "created_at": "TIMESTAMP"}
CONSENTS = {
    "consent_id": "STRING",
    "customer_id": "BIGINT",
    "purpose": "STRING",
    "given_at": "TIMESTAMP",
    "withdrawn_at": "TIMESTAMP",
}
RECORD_LINE = "TRY_CAST(NULLIF(regexp_extract(record_id, '#([0-9]+)$', 1), '') AS BIGINT)"
BY_ARRIVAL = "ingested_at DESC, record_line DESC, record_id DESC"


def build_silver(engine: Engine) -> None:
    _merge(
        engine,
        "silver.customers",
        "customer_id",
        [*CUSTOMERS, "region"],
        "SELECT c.customer_id, c.full_name, c.email, c.phone, c.birth_date, c.address, c.city, "
        "COALESCE(r.region, 'UNKNOWN') AS region, c.updated_at "
        f"FROM ({_latest('customers', CUSTOMERS, 'updated_at DESC, ' + BY_ARRIVAL)}) AS c "
        "LEFT JOIN ${catalog}.governance.city_regions AS r ON TRIM(LOWER(r.city)) = TRIM(LOWER(c.city))",
    )
    # Partners send an email, not our customer number. Every address a customer has ever had is used, so
    # that old orders stay linked to people who changed their email, and are found if they ask to be erased.
    # Falls back to silver.customers so customers older than Bronze retention stay linked.
    # Follow-up: replace with a durable email-history table with effective dates to handle reused emails.
    owners = (
        "SELECT email, customer_id FROM (SELECT email, customer_id, "
        "ROW_NUMBER() OVER (PARTITION BY email ORDER BY updated_at DESC, customer_id DESC) AS position FROM ("
        "SELECT TRIM(LOWER(get_json_object(payload, '$.email'))) AS email, "
        "CAST(get_json_object(payload, '$.customer_id') AS BIGINT) AS customer_id, "
        "CAST(get_json_object(payload, '$.updated_at') AS TIMESTAMP) AS updated_at "
        "FROM ${catalog}.bronze.customers_raw "
        "UNION ALL "
        "SELECT TRIM(LOWER(email)) AS email, customer_id, updated_at "
        "FROM ${catalog}.silver.customers"
        ") WHERE email IS NOT NULL AND email <> '') WHERE position = 1"
    )
    # Policy note (V-PC-03): silver.orders.region reflects delivery city rather than customer home region.
    _merge(
        engine,
        "silver.orders",
        "order_id",
        [*ORDERS, "customer_id", "region"],
        "SELECT o.order_id, w.customer_id, o.customer_email, o.city, COALESCE(r.region, 'UNKNOWN') AS region, "
        f"o.amount, o.order_ts FROM ({_latest('orders', ORDERS, 'order_ts DESC, ' + BY_ARRIVAL)}) AS o "
        f"LEFT JOIN ({owners}) AS w ON w.email = TRIM(LOWER(o.customer_email)) "
        "LEFT JOIN ${catalog}.governance.city_regions AS r ON TRIM(LOWER(r.city)) = TRIM(LOWER(o.city))",
    )
    _merge(
        engine,
        "silver.consents",
        "consent_id",
        list(CONSENTS),
        _latest("consents", CONSENTS, "given_at DESC, " + BY_ARRIVAL),
    )
    _build_tickets(engine)


def _build_tickets(engine: Engine) -> None:
    # The region is compared too: when a customer moves, analysts of the old region must lose the ticket.
    incoming = (
        "SELECT b.ticket_id, b.customer_id, COALESCE(c.region, 'UNKNOWN') AS region, b.body, b.created_at "
        f"FROM ({_latest('support_tickets', TICKETS, 'created_at DESC, ' + BY_ARRIVAL)}) AS b "
        "LEFT JOIN ${catalog}.silver.customers AS c ON c.customer_id = b.customer_id"
    )
    changed = engine.sql(
        f"SELECT i.ticket_id, i.body FROM ({incoming}) AS i WHERE NOT EXISTS ("
        "SELECT 1 FROM ${catalog}.silver.support_tickets AS t WHERE t.ticket_id = i.ticket_id "
        "AND t.body IS NOT DISTINCT FROM i.body AND t.region IS NOT DISTINCT FROM i.region "
        "AND t.customer_id IS NOT DISTINCT FROM i.customer_id "
        "AND t.created_at IS NOT DISTINCT FROM i.created_at)"
    )
    if not changed:
        return
    rows = [(r["ticket_id"], redact(r["body"])) for r in changed]
    engine.view("redacted_tickets", "ticket_id STRING, body_redacted STRING", rows)
    # Only the redacted text comes from this process. The rest is read from Bronze again, which keeps the
    # link between the two tables visible in the platform's lineage.
    _merge(
        engine,
        "silver.support_tickets",
        "ticket_id",
        [*TICKETS, "region", "body_redacted"],
        "SELECT i.ticket_id, i.customer_id, i.region, i.body, r.body_redacted, i.created_at "
        f"FROM ({incoming}) AS i JOIN redacted_tickets AS r ON r.ticket_id = i.ticket_id",
    )


# In build order: daily_sales reads fact_orders.
GOLD = {
    "gold.fact_orders": (
        "SELECT order_id, customer_id, city, region, amount, CAST(order_ts AS DATE) AS order_date "
        "FROM ${catalog}.silver.orders"
    ),
    "gold.daily_sales": (
        "SELECT order_date, region, COUNT(*) AS orders, CAST(SUM(amount) AS DECIMAL(18,2)) AS revenue "
        "FROM ${catalog}.gold.fact_orders GROUP BY order_date, region"
    ),
}


def build_gold(engine: Engine) -> None:
    """Gold is always rebuilt from Silver, so an erased customer leaves the totals as well."""
    for table, select in GOLD.items():
        engine.sql(f"INSERT OVERWRITE ${{catalog}}.{table} {select}")


def _orders_version(engine: Engine) -> int | None:
    rows = engine.sql("DESCRIBE HISTORY ${catalog}.silver.orders")
    return max((r["version"] for r in rows), default=None)


def transform(engine: Engine) -> None:
    before = _orders_version(engine)
    build_silver(engine)
    if _orders_version(engine) != before or _gold_out_of_sync(engine):
        build_gold(engine)


def _gold_out_of_sync(engine: Engine) -> bool:
    """Whether an earlier run stopped before Gold was finished. Row counts alone would miss changed values."""
    for table, select in GOLD.items():
        expected = engine.sql(f"SELECT COUNT(*) AS n FROM ({select}) AS e")[0]["n"]
        actual = engine.sql(f"SELECT COUNT(*) AS n FROM ${{catalog}}.{table}")[0]["n"]
        if expected != actual:
            return True
        missing = f"SELECT * FROM ({select}) AS e EXCEPT SELECT * FROM ${{catalog}}.{table}"
        if engine.sql(f"SELECT COUNT(*) AS n FROM ({missing}) AS m")[0]["n"]:
            return True
    return False
