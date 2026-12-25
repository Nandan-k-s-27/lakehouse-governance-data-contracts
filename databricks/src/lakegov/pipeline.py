"""Landing files to Bronze, Silver and Gold."""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path

from lakegov.contract import Contract
from lakegov.engine import Engine
from lakegov.redact import redact

log = logging.getLogger(__name__)

SOURCES = {
    "customers": "customer_id",
    "orders": "order_id",
    "support_tickets": "ticket_id",
    "consents": "consent_id",
}
RAW_SCHEMA = "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP"
REJECT_SCHEMA = (
    "record_id STRING, source STRING, payload STRING, reasons STRING, source_file STRING, rejected_at TIMESTAMP"
)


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
    results = []
    for source in SOURCES:
        for path in sorted((engine.volume("landing", "files") / source).glob("*.jsonl")):
            source_file = f"{source}/{path.name}"
            if source_file not in loaded or source_file in replay:
                results.append(_ingest_file(engine, contract, source, source_file, path))
    return results


def _ingest_file(engine: Engine, contract: Contract, source: str, source_file: str, path: Path) -> FileResult:
    if not re.fullmatch(r"[a-z_]+/[\w.-]+", source_file):
        raise ValueError(f"Unexpected landing file name: {source_file!r}")
    now = engine.now()
    good, bad, records, seen = [], [], [], set()
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        record_id = f"{source_file}#{number}"
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            record, reasons = None, ["record is not valid JSON"]
        else:
            reasons = _problems(contract, source, record, seen)
        if reasons:
            bad.append((record_id, source, line, "; ".join(reasons), source_file, now))
        else:
            good.append((record_id, line, source_file, now))
            records.append(record)

    # Clear anything a crashed or earlier load left behind, so loading a file twice changes nothing.
    # The log row goes in last: a file without one is loaded again.
    for table in (f"bronze.{source}_raw", "quarantine.rejected_records", "governance.ingestion_log"):
        engine.sql(f"DELETE FROM ${{catalog}}.{table} WHERE source_file = '{source_file}'")
    if good:
        engine.view("incoming", RAW_SCHEMA, good)
        engine.sql(f"INSERT INTO ${{catalog}}.bronze.{source}_raw SELECT * FROM incoming")
    if bad:
        engine.view("incoming_rejects", REJECT_SCHEMA, bad)
        engine.sql("INSERT INTO ${catalog}.quarantine.rejected_records SELECT * FROM incoming_rejects")
    is_fresh = contract.is_fresh(records, now) if source == "orders" else None
    result = FileResult(source_file, len(good), len(bad), is_fresh)
    engine.view(
        "ingested",
        "source_file STRING, source STRING, rows_accepted BIGINT, rows_rejected BIGINT, "
        "status STRING, is_fresh BOOLEAN, ingested_at TIMESTAMP",
        [(source_file, source, len(good), len(bad), result.status, is_fresh, now)],
    )
    engine.sql("INSERT INTO ${catalog}.governance.ingestion_log SELECT * FROM ingested")
    if bad or is_fresh is False:
        log.warning("%s: %d rejected, %d accepted, fresh=%s", source_file, len(bad), len(good), is_fresh)
    return result


def _problems(contract: Contract, source: str, record: object, seen: set) -> list[str]:
    if source != "orders":
        key = SOURCES[source]
        has_key = isinstance(record, dict) and record.get(key) is not None
        return [] if has_key else [f"{key}: required"]
    reasons = contract.violations(record)
    if not reasons:
        for column in contract.unique:
            if (column, record[column]) in seen:
                reasons.append(f"{column}: repeated in this file")
            seen.add((column, record[column]))
    return reasons


def _latest(source: str, columns: dict[str, str], newest_by: str) -> str:
    """The newest payload for each key in Bronze, with typed columns."""
    picked = ", ".join(
        f"CAST(get_json_object(payload, '$.{name}') AS {kind}) AS {name}" for name, kind in columns.items()
    )
    return (
        f"SELECT {', '.join(columns)} FROM (SELECT {', '.join(columns)}, "
        f"ROW_NUMBER() OVER (PARTITION BY {SOURCES[source]} ORDER BY {newest_by}) AS position "
        f"FROM (SELECT record_id, ingested_at, {picked} FROM ${{catalog}}.bronze.{source}_raw)) WHERE position = 1"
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
BY_ARRIVAL = "ingested_at DESC, record_id DESC"


def build_silver(engine: Engine) -> None:
    _merge(
        engine,
        "silver.customers",
        "customer_id",
        [*CUSTOMERS, "region"],
        "SELECT c.customer_id, c.full_name, c.email, c.phone, c.birth_date, c.address, c.city, "
        "COALESCE(r.region, 'UNKNOWN') AS region, c.updated_at "
        f"FROM ({_latest('customers', CUSTOMERS, 'updated_at DESC, ' + BY_ARRIVAL)}) AS c "
        "LEFT JOIN ${catalog}.governance.city_regions AS r ON r.city = c.city",
    )
    # Partners send an email, not our customer number. Every address a customer has ever had is used, so
    # that old orders stay linked to people who changed their email, and are found if they ask to be erased.
    owners = (
        "SELECT email, customer_id FROM (SELECT email, customer_id, "
        "ROW_NUMBER() OVER (PARTITION BY email ORDER BY updated_at DESC, customer_id DESC) AS position FROM ("
        "SELECT LOWER(get_json_object(payload, '$.email')) AS email, "
        "CAST(get_json_object(payload, '$.customer_id') AS BIGINT) AS customer_id, "
        "CAST(get_json_object(payload, '$.updated_at') AS TIMESTAMP) AS updated_at "
        "FROM ${catalog}.bronze.customers_raw)) WHERE position = 1"
    )
    _merge(
        engine,
        "silver.orders",
        "order_id",
        [*ORDERS, "customer_id", "region"],
        "SELECT o.order_id, w.customer_id, o.customer_email, o.city, COALESCE(r.region, 'UNKNOWN') AS region, "
        f"o.amount, o.order_ts FROM ({_latest('orders', ORDERS, BY_ARRIVAL)}) AS o "
        f"LEFT JOIN ({owners}) AS w ON w.email = LOWER(o.customer_email) "
        "LEFT JOIN ${catalog}.governance.city_regions AS r ON r.city = o.city",
    )
    _merge(
        engine,
        "silver.consents",
        "consent_id",
        list(CONSENTS),
        _latest("consents", CONSENTS, BY_ARRIVAL),
    )
    _build_tickets(engine)


def _build_tickets(engine: Engine) -> None:
    # The region is compared too: when a customer moves, analysts of the old region must lose the ticket.
    incoming = (
        "SELECT b.ticket_id, b.customer_id, COALESCE(c.region, 'UNKNOWN') AS region, b.body, b.created_at "
        f"FROM ({_latest('support_tickets', TICKETS, BY_ARRIVAL)}) AS b "
        "LEFT JOIN ${catalog}.silver.customers AS c ON c.customer_id = b.customer_id"
    )
    changed = engine.sql(
        f"SELECT i.ticket_id, i.body FROM ({incoming}) AS i WHERE NOT EXISTS ("
        "SELECT 1 FROM ${catalog}.silver.support_tickets AS t WHERE t.ticket_id = i.ticket_id "
        "AND t.body = i.body AND t.region = i.region)"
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


def build_gold(engine: Engine) -> None:
    """Gold is always rebuilt from Silver, so an erased customer leaves the totals as well."""
    engine.sql(
        "INSERT OVERWRITE ${catalog}.gold.fact_orders "
        "SELECT order_id, customer_id, city, region, amount, CAST(order_ts AS DATE) AS order_date "
        "FROM ${catalog}.silver.orders"
    )
    engine.sql(
        "INSERT OVERWRITE ${catalog}.gold.daily_sales "
        "SELECT order_date, region, COUNT(*) AS orders, CAST(SUM(amount) AS DECIMAL(18,2)) AS revenue "
        "FROM ${catalog}.gold.fact_orders GROUP BY order_date, region"
    )


def transform(engine: Engine) -> None:
    build_silver(engine)
    build_gold(engine)
