from generator.data import land
from lakegov import pipeline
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


def test_running_twice_changes_nothing(lake, contract):
    before = {t: count(lake, t) for t in COUNTS}
    version = lake.sql("DESCRIBE HISTORY ${catalog}.silver.orders")[0]["version"]
    assert pipeline.ingest(lake, contract) == []
    pipeline.transform(lake)
    assert {t: count(lake, t) for t in COUNTS} == before
    assert lake.sql("DESCRIBE HISTORY ${catalog}.silver.orders")[0]["version"] == version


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
