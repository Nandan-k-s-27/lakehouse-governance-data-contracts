"""Removes each control in turn and expects a test to fail. A check that never fails protects nothing."""

import re

import pytest

from tests.conftest import GOVERNANCE, Asha
from tests.personas.checks import CHECKS


def test_every_policy_has_a_check():
    text = (GOVERNANCE / "05_policies.sql").read_text(encoding="utf-8")
    assert set(re.findall(r"POLICY (\w+)", text)) == set(CHECKS)


@pytest.mark.parametrize("policy", CHECKS)
def test_removing_a_policy_turns_its_check_red(lake, policy):
    CHECKS[policy](lake.sql_as)
    lake.sql(f"DROP POLICY {policy} ON CATALOG ${{catalog}}")
    with pytest.raises(AssertionError):
        CHECKS[policy](lake.sql_as)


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


def test_masking_the_pipeline_would_break_erasure(lake):
    """Why governance_pipeline is exempt: with masks on, the lookup finds no email to search for."""
    from lakegov.erasure import find_identifiers

    assert Asha.old_email in find_identifiers(lake, Asha.customer_id).emails
    for policy in ("mask_email", "mask_free_text"):
        text = (GOVERNANCE / "05_policies.sql").read_text(encoding="utf-8")
        statement = next(s for s in text.split(";") if f"POLICY {policy}" in s)
        statement = statement[statement.index("CREATE") :]
        lake.sql(statement.replace(", `governance_pipeline`", ""))
    seen = lake.sql(f"SELECT email FROM ${{catalog}}.silver.customers WHERE customer_id = {Asha.customer_id}")
    assert seen == [{"email": "******.com"}]
