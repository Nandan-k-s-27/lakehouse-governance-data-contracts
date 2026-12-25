"""Removes each control in turn and expects a test to fail. A check that never fails protects nothing."""

import re

import pytest

from lakegov import governance
from tests.conftest import GOVERNANCE, Asha
from tests.personas.checks import CHECKS


def test_every_policy_has_a_check():
    text = (GOVERNANCE / "05_policies.sql").read_text(encoding="utf-8")
    assert set(re.findall(r"POLICY (\w+)", text)) == set(CHECKS) | {"deny_other_regions"}


@pytest.mark.parametrize("policy", CHECKS)
def test_removing_a_policy_turns_its_check_red(lake, policy):
    CHECKS[policy](lake.sql_as)
    lake.sql(f"DROP POLICY {policy} ON CATALOG ${{catalog}}")
    with pytest.raises(AssertionError):
        CHECKS[policy](lake.sql_as)


@pytest.mark.parametrize("mode", ["abac", "manual"])
def test_unmapped_group_sees_no_rows_even_if_granted_select(make_lake, mode):
    lake = make_lake(mode)
    lake.sql("GRANT USE CATALOG ON CATALOG ${catalog} TO `account users`")
    lake.sql("GRANT USE SCHEMA ON SCHEMA ${catalog}.silver TO `account users`")
    lake.sql("GRANT SELECT ON TABLE ${catalog}.silver.customers TO `account users`")
    assert lake.sql_as("newcomer", "SELECT customer_id FROM ${catalog}.silver.customers") == []


def test_removing_deny_other_regions_turns_default_deny_red(lake):
    lake.sql("GRANT USE CATALOG ON CATALOG ${catalog} TO `account users`")
    lake.sql("GRANT USE SCHEMA ON SCHEMA ${catalog}.silver TO `account users`")
    lake.sql("GRANT SELECT ON TABLE ${catalog}.silver.customers TO `account users`")
    assert lake.sql_as("newcomer", "SELECT customer_id FROM ${catalog}.silver.customers") == []
    lake.sql("DROP POLICY deny_other_regions ON CATALOG ${catalog}")
    assert lake.sql_as("newcomer", "SELECT customer_id FROM ${catalog}.silver.customers") != []


def test_manual_mode_mutation_weakening_south_only_is_caught(make_lake):
    lake = make_lake("manual")
    CHECKS["south_rows_only"](lake.sql_as)
    lake.sql("CREATE OR REPLACE FUNCTION ${catalog}.governance.south_only(region STRING) RETURNS BOOLEAN RETURN TRUE")
    with pytest.raises(AssertionError):
        CHECKS["south_rows_only"](lake.sql_as)


def test_a_new_table_is_protected_by_its_tag_alone(lake):
    lake.sql(
        "CREATE TABLE IF NOT EXISTS ${catalog}.gold.vip (contact STRING, region STRING) "
        "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')"
    )
    lake.sql("INSERT INTO ${catalog}.gold.vip VALUES ('someone@example.com', 'SOUTH'), ('other@example.com', 'NORTH')")
    lake.sql("GRANT SELECT ON TABLE ${catalog}.gold.vip TO `south_analysts`")
    lake.sql("ALTER TABLE ${catalog}.gold.vip ALTER COLUMN contact SET TAGS ('pii' = 'email')")
    lake.sql("ALTER TABLE ${catalog}.gold.vip ALTER COLUMN region SET TAGS ('geo_scope' = 'region')")
    assert lake.sql_as("south_analyst", "SELECT * FROM ${catalog}.gold.vip") == [
        {"contact": "******.com", "region": "SOUTH"}
    ]


def test_raw_payloads_stay_masked_even_if_someone_grants_bronze(lake):
    lake.sql("GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog}.bronze TO `south_analysts`")
    rows = lake.sql_as("south_analyst", "SELECT DISTINCT payload FROM ${catalog}.bronze.customers_raw")
    assert rows == [{"payload": "******"}]


@pytest.mark.parametrize("mode", ["abac", "manual"])
def test_mask_tail_hides_short_values(make_lake, mode):
    lake = make_lake(mode)
    lake.sql(
        "CREATE TABLE IF NOT EXISTS ${catalog}.gold.short_contacts (email STRING, phone STRING, region STRING) "
        "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')"
    )
    lake.sql(
        "INSERT INTO ${catalog}.gold.short_contacts VALUES "
        "('a@b', '12', 'SOUTH'), ('a@b.c', '1234', 'SOUTH'), ('x@a.co', '+919876543210', 'SOUTH'), "
        "('a.b@example.com', NULL, 'SOUTH')"
    )
    lake.sql("GRANT SELECT ON TABLE ${catalog}.gold.short_contacts TO `south_analysts`")
    if mode == "abac":
        lake.sql("ALTER TABLE ${catalog}.gold.short_contacts ALTER COLUMN email SET TAGS ('pii' = 'email')")
        lake.sql("ALTER TABLE ${catalog}.gold.short_contacts ALTER COLUMN phone SET TAGS ('pii' = 'phone')")
        lake.sql("ALTER TABLE ${catalog}.gold.short_contacts ALTER COLUMN region SET TAGS ('geo_scope' = 'region')")
    else:
        lake.sql(
            "ALTER TABLE ${catalog}.gold.short_contacts ALTER COLUMN email "
            "SET MASK ${catalog}.governance.clear_or_tail USING COLUMNS (4)"
        )
        lake.sql(
            "ALTER TABLE ${catalog}.gold.short_contacts ALTER COLUMN phone "
            "SET MASK ${catalog}.governance.clear_or_tail USING COLUMNS (2)"
        )
        lake.sql(
            "ALTER TABLE ${catalog}.gold.short_contacts SET ROW FILTER ${catalog}.governance.south_only ON (region)"
        )
    rows = lake.sql_as("south_analyst", "SELECT email, phone FROM ${catalog}.gold.short_contacts")
    assert rows == [
        {"email": "******", "phone": "******"},
        {"email": "******", "phone": "******"},
        {"email": "******", "phone": "******10"},
        {"email": "******.com", "phone": None},
    ]


def test_workspace_runner_normalizes_host_and_reuses_connection(monkeypatch):
    import sys
    import types

    from tests.personas import conftest as personas_conftest

    assert personas_conftest._normalize_host("https://dbc.example.com/") == "dbc.example.com"
    assert personas_conftest._normalize_host("http://dbc.example.com///") == "dbc.example.com"

    connect_calls = []

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, _sql):
            return None

        def fetchall(self):
            return []

    class FakeConn:
        def __init__(self):
            self.closed = False

        def cursor(self):
            return FakeCursor()

        def close(self):
            self.closed = True

    def fake_connect(**kwargs):
        conn = FakeConn()
        connect_calls.append((kwargs["server_hostname"], conn))
        return conn

    monkeypatch.setenv("DATABRICKS_HOST", "https://dbc.example.com/")
    monkeypatch.setenv("DATABRICKS_HTTP_PATH", "/sql/1.0/warehouses/test")
    monkeypatch.setenv("SOUTH_ANALYST_CLIENT_ID", "id")
    monkeypatch.setenv("SOUTH_ANALYST_CLIENT_SECRET", "secret")
    fake_core = types.SimpleNamespace(Config=lambda **kw: kw, oauth_service_principal=lambda cfg: cfg)
    fake_sdk = types.SimpleNamespace(core=fake_core)
    fake_sql = types.SimpleNamespace(connect=fake_connect)
    monkeypatch.setitem(sys.modules, "databricks", types.SimpleNamespace(sql=fake_sql, sdk=fake_sdk))
    monkeypatch.setitem(sys.modules, "databricks.sdk", fake_sdk)
    monkeypatch.setitem(sys.modules, "databricks.sdk.core", fake_core)
    monkeypatch.setitem(sys.modules, "databricks.sql", fake_sql)

    runner = personas_conftest._workspace_runner()
    runner("south_analyst", "SELECT 1")
    runner("south_analyst", "SELECT 2")
    assert len(connect_calls) == 1
    assert connect_calls[0][0] == "dbc.example.com"
    runner.close()
    assert connect_calls[0][1].closed


def test_masking_the_pipeline_would_break_erasure(lake):
    """Why governance_pipeline is exempt: with masks on, the lookup finds no email to search for."""
    from lakegov.erasure import find_identifiers

    assert Asha.old_email in find_identifiers(lake, Asha.customer_id).emails
    all_statements = governance.statements(GOVERNANCE / "05_policies.sql")
    for policy in ("mask_email", "mask_free_text"):
        statement = next(s for s in all_statements if f"POLICY {policy}" in s)
        lake.sql(statement.replace(", `governance_pipeline`", ""))
    seen = lake.sql(f"SELECT email FROM ${{catalog}}.silver.customers WHERE customer_id = {Asha.customer_id}")
    assert seen == [{"email": "******.com"}]
