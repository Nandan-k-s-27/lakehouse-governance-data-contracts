"""The stand-in is only worth having if it is at least as strict as Unity Catalog."""

import pytest

from local_uc.lake import Lake
from local_uc.policies import LakeError

TABLE = (
    "CREATE TABLE IF NOT EXISTS ${catalog}.silver.t (id BIGINT, phone STRING, region STRING) "
    "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')"
)


@pytest.fixture
def small(tmp_path) -> Lake:
    lake = Lake(tmp_path / "lake")
    for statement in (
        TABLE,
        "INSERT INTO ${catalog}.silver.t VALUES (1, '9000000001', 'SOUTH'), (2, '9000000002', 'NORTH'), (3, NULL, NULL)",
        "CREATE GOVERNED TAG pii VALUES ('phone', 'email')",
        "ALTER TABLE ${catalog}.silver.t ALTER COLUMN phone SET TAGS ('pii' = 'phone')",
        "CREATE OR REPLACE FUNCTION ${catalog}.governance.tail(value STRING, keep INT) RETURNS STRING RETURN right(value, keep)",
        "CREATE OR REPLACE FUNCTION ${catalog}.governance.south(region STRING) RETURNS BOOLEAN RETURN region = 'SOUTH'",
        "GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG ${catalog} TO `south_analysts`",
    ):
        lake.sql(statement)
    return lake


def mask(name: str, keep: int, match: str = "has_tag_value('pii', 'phone')", tail: str = "") -> str:
    return (
        f"CREATE POLICY {name} ON SCHEMA ${{catalog}}.silver COLUMN MASK ${{catalog}}.governance.tail "
        f"TO `account users` EXCEPT `governance_pipeline` FOR TABLES MATCH COLUMNS {match} AS c{tail} "
        f"ON COLUMN c USING COLUMNS ({keep})"
    )


def phones(lake: Lake) -> list:
    return [r["phone"] for r in lake.sql_as("south_analyst", "SELECT phone FROM ${catalog}.silver.t ORDER BY id")]


def test_mask_applies_to_everyone_but_the_exempt(small):
    small.sql(mask("a", 2))
    assert phones(small) == ["01", "02", None]
    assert small.sql("SELECT phone FROM ${catalog}.silver.t WHERE id = 1") == [{"phone": "9000000001"}]


def test_a_policy_with_a_missing_column_does_not_apply(small):
    """The documented rule, and the reason every policy in this project matches one column only."""
    small.sql(mask("a", 2, tail=", has_tag_value('pii', 'email') AS other"))
    assert phones(small)[0] == "9000000001"


def test_two_different_masks_on_one_column_block_the_query(small):
    small.sql(mask("a", 2))
    small.sql(mask("b", 4))
    with pytest.raises(LakeError, match="MULTIPLE_POLICIES"):
        phones(small)


def test_rows_with_an_unknown_region_are_hidden(small):
    small.sql("ALTER TABLE ${catalog}.silver.t SET ROW FILTER ${catalog}.governance.south ON (region)")
    assert small.sql_as("south_analyst", "SELECT id FROM ${catalog}.silver.t") == [{"id": 1}]


def test_conditions_with_or_and_not(small):
    small.sql(mask("a", 2, match="has_tag('pii') AND NOT has_tag_value('pii', 'email')"))
    assert phones(small)[0] == "01"


def test_cte_and_subquery_cannot_go_around_a_mask(small):
    small.sql(mask("a", 2))
    for query in (
        "WITH x AS (SELECT * FROM ${catalog}.silver.t) SELECT max(phone) AS p FROM x",
        "SELECT (SELECT max(phone) FROM ${catalog}.silver.t) AS p",
        "SELECT phone AS p FROM ${catalog}.silver.t WHERE id = 2 UNION ALL SELECT phone FROM ${catalog}.silver.t WHERE id = 2",
    ):
        assert {r["p"] for r in small.sql_as("south_analyst", query)} == {"02"}


def test_only_the_owner_changes_policies_or_reads_history(small):
    for statement in (
        mask("a", 2),
        "GRANT SELECT ON TABLE ${catalog}.silver.t TO `newcomers`",
        "DESCRIBE HISTORY ${catalog}.silver.t",
        "DELETE FROM ${catalog}.silver.t WHERE id = 1",
    ):
        with pytest.raises(LakeError, match="INSUFFICIENT_PERMISSIONS"):
            small.sql_as("south_analyst", statement)


def test_unknown_policy_syntax_is_an_error(small):
    with pytest.raises(LakeError, match="Not understood"):
        small.sql("CREATE POLICY x ON METASTORE GRANT SELECT TO `someone`")


def test_a_tag_value_outside_the_list_is_refused(small):
    with pytest.raises(LakeError, match="INVALID_TAG_VALUE"):
        small.sql("ALTER TABLE ${catalog}.silver.t ALTER COLUMN phone SET TAGS ('pii' = 'fone')")


def test_state_survives_a_new_process(small):
    small.sql(mask("a", 2))
    assert phones(Lake(small.root)) == ["01", "02", None]


def test_vacuum_waits_for_the_retention_period(small):
    small.sql("DELETE FROM ${catalog}.silver.t WHERE id = 1")
    old = "SELECT COUNT(*) AS n FROM ${catalog}.silver.t VERSION AS OF 1"
    small.sql("VACUUM ${catalog}.silver.t")
    assert small.sql(old) == [{"n": 3}]
    small.advance(7.1)
    assert len(small.sql("VACUUM ${catalog}.silver.t DRY RUN")) == 1
    small.sql("VACUUM ${catalog}.silver.t")
    with pytest.raises(LakeError, match="FILE_NOT_FOUND"):
        small.sql(old)
    assert small.sql("SELECT COUNT(*) AS n FROM ${catalog}.silver.t") == [{"n": 2}]
