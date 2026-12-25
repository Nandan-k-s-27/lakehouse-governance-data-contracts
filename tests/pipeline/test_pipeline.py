from datetime import timedelta

import pytest

from generator.data import land
from lakegov import jobs, pipeline
from lakegov.engine import SparkEngine
from tests.conftest import ROOT, Asha

COUNTS = (
    "silver.customers",
    "silver.orders",
    "silver.support_tickets",
    "silver.consents",
    "gold.fact_orders",
)


def count(lake, table):
    return lake.sql(f"SELECT COUNT(*) AS n FROM ${{catalog}}.{table}")[0]["n"]


def test_no_order_is_lost(lake):
    logged = lake.sql(
        "SELECT SUM(rows_accepted) AS ok, SUM(rows_rejected) AS bad FROM ${catalog}.governance.ingestion_log "
        "WHERE source = 'orders'"
    )[0]
    assert count(lake, "bronze.orders_raw") == logged["ok"] == count(lake, "silver.orders")
    assert count(lake, "quarantine.rejected_records") == logged["bad"] == 4


@pytest.mark.parametrize(
    "damage",
    [
        "UPDATE ${catalog}.gold.fact_orders SET amount = amount + 1",
        "DELETE FROM ${catalog}.gold.daily_sales WHERE region = 'SOUTH'",
    ],
)
def test_stale_gold_is_rebuilt_when_silver_has_not_changed(lake, damage):
    """What a run leaves behind when it stops between Silver and Gold, or between the two Gold tables."""
    query = "SELECT * FROM ${catalog}.gold.daily_sales ORDER BY order_date, region"
    total = "SELECT SUM(amount) AS n FROM ${catalog}.gold.fact_orders"
    before = lake.sql(query), lake.sql(total)
    lake.sql(damage)
    assert (lake.sql(query), lake.sql(total)) != before
    pipeline.transform(lake)
    assert (lake.sql(query), lake.sql(total)) == before


def test_running_twice_changes_nothing(lake, contract):
    before = {t: count(lake, t) for t in COUNTS}
    versions = {
        t: lake.sql(f"DESCRIBE HISTORY ${{catalog}}.{t}")[0]["version"]
        for t in ("silver.orders", "gold.fact_orders", "gold.daily_sales")
    }
    assert pipeline.ingest(lake, contract) == []
    pipeline.transform(lake)
    assert {t: count(lake, t) for t in COUNTS} == before
    assert {
        t: lake.sql(f"DESCRIBE HISTORY ${{catalog}}.{t}")[0]["version"]
        for t in ("silver.orders", "gold.fact_orders", "gold.daily_sales")
    } == versions


def test_replaying_a_file_changes_nothing(lake, contract):
    before = {t: count(lake, t) for t in (*COUNTS, "bronze.orders_raw", "quarantine.rejected_records")}
    pipeline.ingest(lake, contract, frozenset({"orders/orders_0002.jsonl", "orders/orders_0003.jsonl"}))
    pipeline.transform(lake)
    assert {t: count(lake, t) for t in before} == before


def test_orders_stay_linked_after_an_email_change(lake):
    rows = lake.sql("SELECT customer_id FROM ${catalog}.silver.orders WHERE order_id IN ('ASHA-1', 'ASHA-2')")
    assert [r["customer_id"] for r in rows] == [Asha.customer_id] * 2


def test_report_adds_up(lake):
    assert (
        lake.sql("SELECT SUM(revenue) AS total FROM ${catalog}.gold.daily_sales")[0]["total"]
        == lake.sql("SELECT SUM(amount) AS total FROM ${catalog}.silver.orders")[0]["total"]
    )


def test_a_customer_who_moves_takes_their_tickets_with_them(lake, contract):
    """Otherwise analysts of the old region could go on reading them."""
    query = "SELECT ticket_id FROM ${catalog}.silver.support_tickets WHERE ticket_id = 'ASHA-T1'"
    assert lake.sql_as("south_analyst", query)
    moved = {
        "customer_id": Asha.customer_id, "full_name": Asha.name, "email": Asha.new_email, "phone": f"+91{Asha.phone}",
        "birth_date": "1990-02-03", "address": "1 New Road", "city": "Delhi", "updated_at": lake.now().isoformat(),
    }  # fmt: skip
    land(lake.volume("landing", "files"), "customers", "customers_0005", [moved])
    pipeline.ingest(lake, contract)
    pipeline.transform(lake)
    assert lake.sql_as("south_analyst", query) == []


def test_lineage_reaches_from_the_report_to_bronze(lake):
    rows = lake.sql((ROOT / "queries" / "lineage.sql").read_text(encoding="utf-8"))
    hops = {r["table_name"]: r["hops"] for r in rows}
    assert hops["lake.gold.daily_sales"] == 0
    assert hops["lake.gold.fact_orders"] == 1
    assert hops["lake.silver.orders"] == 2
    assert hops["lake.bronze.orders_raw"] == 3 and hops["lake.bronze.customers_raw"] == 3


def test_column_lineage_shows_where_an_email_ends_up(lake):
    rows = lake.sql((ROOT / "queries" / "column_lineage.sql").read_text(encoding="utf-8"))
    columns = {r["column_name"] for r in rows}
    assert "lake.silver.customers.email" in columns
    assert not any(c.startswith("lake.gold.daily_sales.") and c.endswith("revenue") for c in columns)


def test_audit_lists_who_read_the_table(lake):
    lake.sql_as("fraud_investigator", "SELECT email FROM ${catalog}.silver.customers LIMIT 1")
    rows = lake.sql((ROOT / "queries" / "audit.sql").read_text(encoding="utf-8"))
    readers = {r["created_by"]: r for r in rows}
    assert readers["fraud_investigator"]["reads"] == 1
    assert readers["fraud_investigator"]["tables_written_from_it"] == 0


def test_brand_new_file_skips_deletes(empty_lake, contract):
    now = empty_lake.now().isoformat()
    land(
        empty_lake.volume("landing", "files"),
        "orders",
        "orders_new",
        [{"order_id": "N-1", "customer_email": "a@example.com", "city": "Pune", "amount": 25.0, "order_ts": now}],
    )
    start = len(empty_lake.statements)
    pipeline.ingest(empty_lake, contract)
    emitted = empty_lake.statements[start:]
    assert not any(stmt.upper().startswith("DELETE FROM") for stmt in emitted)


def test_numeric_record_id_tie_breaking_and_event_time_ordering(empty_lake, contract):
    now = empty_lake.now()
    ts_same = now.isoformat()
    ts_old = (now - timedelta(days=2)).isoformat()
    ts_new = (now - timedelta(hours=1)).isoformat()
    # Consents, because a repeated order_id in one file is rejected. Line 10 must beat line 9.
    rows = [
        {"consent_id": "C-TIE", "customer_id": 1, "purpose": f"purpose {n}", "given_at": ts_same} for n in range(1, 11)
    ]
    land(empty_lake.volume("landing", "files"), "consents", "consents_tie", rows)
    pipeline.ingest(empty_lake, contract)
    pipeline.transform(empty_lake)
    tied = empty_lake.sql("SELECT purpose FROM ${catalog}.silver.consents WHERE consent_id = 'C-TIE'")
    assert [r["purpose"] for r in tied] == ["purpose 10"]

    land(
        empty_lake.volume("landing", "files"),
        "orders",
        "orders_new",
        [{"order_id": "ORD-TS", "customer_email": "a@example.com", "city": "Pune", "amount": 200, "order_ts": ts_new}],
    )
    pipeline.ingest(empty_lake, contract)
    pipeline.transform(empty_lake)
    land(
        empty_lake.volume("landing", "files"),
        "orders",
        "orders_old_late",
        [{"order_id": "ORD-TS", "customer_email": "a@example.com", "city": "Pune", "amount": 100, "order_ts": ts_old}],
    )
    pipeline.ingest(empty_lake, contract)
    pipeline.transform(empty_lake)
    assert empty_lake.sql("SELECT amount FROM ${catalog}.silver.orders WHERE order_id = 'ORD-TS'")[0]["amount"] == 200


def test_trimmed_case_insensitive_owner_and_city_and_silver_fallback(empty_lake, contract):
    now = empty_lake.now().isoformat()
    land(
        empty_lake.volume("landing", "files"),
        "customers",
        "customers_0001",
        [
            {
                "customer_id": 42,
                "full_name": "Trim User",
                "email": "  Trim@Example.COM  ",
                "phone": "+919000000001",
                "birth_date": "1990-01-01",
                "address": "1 Main St",
                "city": "  bengaluru  ",
                "updated_at": now,
            }
        ],
    )
    pipeline.ingest(empty_lake, contract)
    pipeline.transform(empty_lake)
    # Simulate Bronze retention expiring the customer row while Silver keeps it.
    empty_lake.sql("DELETE FROM ${catalog}.bronze.customers_raw WHERE source_file = 'customers/customers_0001.jsonl'")
    land(
        empty_lake.volume("landing", "files"),
        "orders",
        "orders_0001",
        [
            {
                "order_id": "TRIM-1",
                "customer_email": "  trim@example.com ",
                "city": " bengaluru ",
                "amount": 50.0,
                "order_ts": now,
            }
        ],
    )
    pipeline.ingest(empty_lake, contract)
    pipeline.transform(empty_lake)
    row = empty_lake.sql("SELECT customer_id, region FROM ${catalog}.silver.orders WHERE order_id = 'TRIM-1'")[0]
    assert row == {"customer_id": 42, "region": "SOUTH"}


def test_tickets_null_body_idempotent_and_metadata_updates(empty_lake, contract):
    t1 = (empty_lake.now() - timedelta(hours=2)).isoformat()
    t2 = (empty_lake.now() - timedelta(hours=1)).isoformat()
    land(
        empty_lake.volume("landing", "files"),
        "support_tickets",
        "tickets_0001",
        [{"ticket_id": "TN-1", "customer_id": 1, "body": None, "created_at": t1}],
    )
    pipeline.ingest(empty_lake, contract)
    pipeline.transform(empty_lake)
    version = empty_lake.sql("DESCRIBE HISTORY ${catalog}.silver.support_tickets")[0]["version"]
    pipeline.transform(empty_lake)
    assert empty_lake.sql("DESCRIBE HISTORY ${catalog}.silver.support_tickets")[0]["version"] == version

    land(
        empty_lake.volume("landing", "files"),
        "support_tickets",
        "tickets_0002",
        [{"ticket_id": "TN-1", "customer_id": 2, "body": None, "created_at": t2}],
    )
    pipeline.ingest(empty_lake, contract)
    pipeline.transform(empty_lake)
    row = empty_lake.sql(
        "SELECT customer_id, created_at FROM ${catalog}.silver.support_tickets WHERE ticket_id = 'TN-1'"
    )[0]
    assert row["customer_id"] == 2


def test_unknown_replay_raises_and_replay_removal_warns(empty_lake, contract, caplog):
    with pytest.raises(FileNotFoundError, match="orders/missing.jsonl"):
        pipeline.ingest(empty_lake, contract, frozenset({"orders/missing.jsonl"}))
    now = empty_lake.now().isoformat()
    rows = [
        {"order_id": "R-1", "customer_email": "a@example.com", "city": "Pune", "amount": 10, "order_ts": now},
        {"order_id": "R-2", "customer_email": "a@example.com", "city": "Pune", "amount": 20, "order_ts": now},
    ]
    land(empty_lake.volume("landing", "files"), "orders", "orders_r", rows)
    pipeline.ingest(empty_lake, contract)
    land(empty_lake.volume("landing", "files"), "orders", "orders_r", rows[:1])
    with caplog.at_level("WARNING"):
        pipeline.ingest(empty_lake, contract, frozenset({"orders/orders_r.jsonl"}))
    assert "replay removed 1 previously accepted row(s)" in caplog.text


def test_invalid_catalog_is_rejected():
    with pytest.raises(SystemExit):
        jobs.parser().parse_args(["--catalog", "lake; DROP", "transform"])
    with pytest.raises(ValueError, match="Invalid catalog name"):
        SparkEngine(object(), "bad-catalog")
