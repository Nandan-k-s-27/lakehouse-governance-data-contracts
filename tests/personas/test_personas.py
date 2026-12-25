"""The access control, tested as the people it applies to. Also runs against a real workspace:

LAKEGOV_TARGET=databricks uv run pytest tests/personas/test_personas.py
"""

import pytest

from tests.personas.checks import CHECKS


@pytest.mark.parametrize("policy", CHECKS)
def test_analyst(run, policy):
    CHECKS[policy](run)


def test_south_analyst_sees_only_masked_southern_rows(run):
    rows = run(
        "south_analyst",
        "SELECT region, phone FROM ${catalog}.silver.customers ORDER BY customer_id LIMIT 500",
    )
    assert rows, "An empty result would make the checks below pass for the wrong reason"
    assert {r["region"] for r in rows} == {"SOUTH"}
    assert all(r["phone"].startswith("******") for r in rows)


def test_investigator_sees_clear_rows_from_every_region(run):
    rows = run(
        "fraud_investigator",
        "SELECT region, startswith(phone, '+91') AS has_phone, contains(email, '@') AS has_email, "
        "birth_date IS NOT NULL AS has_dob FROM ${catalog}.silver.customers ORDER BY customer_id LIMIT 100",
    )
    assert len({r["region"] for r in rows}) > 1
    assert all(r["has_phone"] and r["has_email"] and r["has_dob"] for r in rows)
    tickets = run(
        "fraud_investigator",
        "SELECT startswith(body, '******') AS masked FROM ${catalog}.silver.support_tickets LIMIT 50",
    )
    assert tickets and not any(r["masked"] for r in tickets)


def test_joins_do_not_leak(run):
    rows = run(
        "south_analyst",
        "SELECT c.region AS home, o.region AS delivered, c.phone FROM ${catalog}.silver.orders AS o "
        "JOIN ${catalog}.silver.customers AS c ON c.customer_id = o.customer_id LIMIT 100",
    )
    assert rows
    assert {(r["home"], r["delivered"]) for r in rows} == {("SOUTH", "SOUTH")}
    assert all(r["phone"].startswith("******") for r in rows)


def test_a_masked_column_cannot_be_searched(run):
    # Compare by SHA-256 hash so no live customer phone literal enters SQL text or query history.
    clear = run(
        "fraud_investigator",
        "SELECT sha2(phone, 256) AS phone_hash FROM ${catalog}.silver.customers WHERE region = 'SOUTH' LIMIT 1",
    )
    query = f"SELECT customer_id FROM ${{catalog}}.silver.customers WHERE sha2(phone, 256) = '{clear[0]['phone_hash']}'"
    assert run("fraud_investigator", query)
    assert run("south_analyst", query) == []


def test_totals_do_not_reveal_other_regions(run):
    query = "SELECT COUNT(*) AS n FROM ${catalog}.silver.customers"
    assert run("south_analyst", query)[0]["n"] < run("fraud_investigator", query)[0]["n"]


@pytest.mark.parametrize("user", ["south_analyst", "fraud_investigator"])
@pytest.mark.parametrize(
    "table",
    [
        "bronze.customers_raw",
        "bronze.orders_raw",
        "quarantine.rejected_records",
        "governance.deletion_requests",
    ],
)
def test_nobody_reads_raw_or_governance_tables(run, denied, user, table):
    with pytest.raises(denied):
        run(user, f"SELECT * FROM ${{catalog}}.{table} LIMIT 1")


def test_analyst_cannot_read_consents(run, denied):
    # The table has no region, so no row filter could apply. The missing grant is what protects it.
    with pytest.raises(denied):
        run("south_analyst", "SELECT * FROM ${catalog}.silver.consents LIMIT 1")


def test_newcomer_has_no_access(run, denied):
    with pytest.raises(denied):
        run("newcomer", "SELECT 1 AS x FROM ${catalog}.gold.daily_sales LIMIT 1")
