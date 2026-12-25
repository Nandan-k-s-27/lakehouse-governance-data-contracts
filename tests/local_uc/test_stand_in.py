"""The stand-in is only worth having if it is at least as strict as Unity Catalog."""

import json
import os
import shutil
import sys

import duckdb
import pyarrow as pa
import pytest

from generator.data import spoil
from lakegov import erasure
from local_uc import __main__ as cli
from local_uc.lake import Lake, _uri_to_path, arrow_schema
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


def test_duckdb_timezone_works_offline_without_autoload(small):
    assert small.sql("SELECT current_setting('TimeZone') AS tz") == [{"tz": "UTC"}]
    conn = duckdb.connect(config={"memory_limit": "1GB", "threads": 2, "autoload_known_extensions": False})
    try:
        conn.execute("SET TimeZone = 'UTC'")
        assert conn.execute("SELECT current_setting('TimeZone')").fetchone() == ("UTC",)
    finally:
        conn.close()


def test_recreated_lake_dir_never_returns_stale_cached_rows(tmp_path):
    root = tmp_path / "lake"
    with Lake(root) as first:
        first.sql(TABLE)
        first.sql("INSERT INTO ${catalog}.silver.t VALUES (1, '9000000001', 'SOUTH')")
        assert first.sql("SELECT id FROM ${catalog}.silver.t") == [{"id": 1}]
    shutil.rmtree(root)
    with Lake(root) as second:
        second.sql(TABLE)
        second.sql("INSERT INTO ${catalog}.silver.t VALUES (2, '9000000002', 'NORTH')")
        assert second.sql("SELECT id FROM ${catalog}.silver.t") == [{"id": 2}]


def test_context_manager_clears_cache(tmp_path):
    with Lake(tmp_path / "lake") as lake:
        lake.sql(TABLE)
        lake.sql("INSERT INTO ${catalog}.silver.t VALUES (1, '9000000001', 'SOUTH')")
        assert lake.sql("SELECT id FROM ${catalog}.silver.t") == [{"id": 1}]
        assert lake._cache
    assert not lake._cache


def test_cte_named_source_0_cannot_shadow_table(small):
    query = "WITH source_0 AS (SELECT 999 AS id) SELECT id FROM ${catalog}.silver.t WHERE id = 1"
    assert small.sql(query) == [{"id": 1}]


def test_non_owner_cannot_read_views_or_system_tables(small):
    small.view("tmp_secret", "id INT", [(1,)])
    for query in (
        "SELECT * FROM tmp_secret",
        "SELECT * FROM system.access.table_lineage",
        "SELECT * FROM system.access.column_lineage",
        "SELECT * FROM ${catalog}.information_schema.columns",
        "SELECT * FROM ${catalog}.information_schema.column_tags",
    ):
        for user in ("south_analyst", "newcomer"):
            with pytest.raises(LakeError, match="INSUFFICIENT_PERMISSIONS"):
                small.sql_as(user, query)


def test_tables_reads_metadata_only(small, monkeypatch):
    def fail_load(self, name, version=None):
        raise AssertionError(f"_load should not be called for {name}")

    monkeypatch.setattr(Lake, "_load", fail_load)
    rows = small.sql("SELECT table_name, column_name FROM ${catalog}.information_schema.columns")
    assert {r["column_name"] for r in rows if r["table_name"] == "t"} == {"id", "phone", "region"}


def test_concurrent_lake_instances_sync_catalog_jsonl(small):
    with Lake(small.root) as reader:
        assert phones(reader)[0] == "9000000001"
        small.sql(mask("a", 2))
        assert phones(reader)[0] == "01"


def test_disjoint_row_filter_policies_never_collide(small):
    small.sql("CREATE GOVERNED TAG geo_scope VALUES ('region')")
    small.sql("ALTER TABLE ${catalog}.silver.t ALTER COLUMN region SET TAGS ('geo_scope' = 'region')")
    small.sql(
        "CREATE OR REPLACE FUNCTION ${catalog}.governance.always_false(region STRING) RETURNS BOOLEAN RETURN FALSE"
    )
    small.sql(
        "CREATE POLICY south_rows_only ON CATALOG ${catalog} ROW FILTER ${catalog}.governance.south "
        "TO `south_analysts` FOR TABLES MATCH COLUMNS has_tag_value('geo_scope', 'region') AS region "
        "USING COLUMNS (region)"
    )
    small.sql(
        "CREATE POLICY deny_other_regions ON CATALOG ${catalog} ROW FILTER ${catalog}.governance.always_false "
        "TO `account users` EXCEPT `south_analysts`, `fraud_investigators`, `governance_pipeline` "
        "FOR TABLES MATCH COLUMNS has_tag_value('geo_scope', 'region') AS region USING COLUMNS (region)"
    )
    small.sql("GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG ${catalog} TO `account users`")
    assert [r["id"] for r in small.sql_as("south_analyst", "SELECT id FROM ${catalog}.silver.t")] == [1]
    assert [r["id"] for r in small.sql_as("fraud_investigator", "SELECT id FROM ${catalog}.silver.t ORDER BY id")] == [
        1,
        2,
        3,
    ]
    assert [r["id"] for r in small.sql("SELECT id FROM ${catalog}.silver.t ORDER BY id")] == [1, 2, 3]
    assert small.sql_as("newcomer", "SELECT id FROM ${catalog}.silver.t") == []


def test_policy_parser_edge_cases(small):
    with pytest.raises(LakeError, match="PARSE_SYNTAX_ERROR"):
        small.sql("CREATE OR REPLACE FUNCTION foo() RETURNS INT BEGIN SELECT 1 END")
    small.sql(
        "CREATE POLICY escaped_a ON SCHEMA ${catalog}.silver COMMENT 'it\\'s a mask' "
        "COLUMN MASK ${catalog}.governance.tail TO `account users` EXCEPT `governance_pipeline` "
        "FOR TABLES MATCH COLUMNS (not has_tag('pii') AND has_tag('missing') OR has_tag_value('pii', 'phone')) AS c "
        "ON COLUMN c USING COLUMNS (2)"
    )
    small.sql(
        "CREATE POLICY escaped_b ON SCHEMA ${catalog}.silver COMMENT 'it''s a mask' "
        "COLUMN MASK ${catalog}.governance.tail TO `south_analysts` "
        "FOR TABLES MATCH COLUMNS has_tag('missing') AS c ON COLUMN c USING COLUMNS (2)"
    )
    assert phones(small)[0] == "01"
    small.sql("GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG ${catalog} TO `group_a`, 'group_b'")
    assert ("group_a", "SELECT", "lake") in small.policies.grants
    assert ("group_b", "SELECT", "lake") in small.policies.grants
    small.sql("REVOKE SELECT ON CATALOG ${catalog} FROM `group_a`, 'group_b'")
    assert ("group_a", "SELECT", "lake") not in small.policies.grants
    assert ("group_b", "SELECT", "lake") not in small.policies.grants
    small.sql(
        "CREATE OR REPLACE FUNCTION ${catalog}.governance.cap(amount DECIMAL(12,2)) RETURNS DECIMAL(12,2) RETURN amount"
    )
    assert small.policies.functions["lake.governance.cap"].parameters == (("amount", "DECIMAL(12,2)"),)
    small.sql("DROP GOVERNED TAG pii")
    assert "pii" not in small.policies.tag_values
    small.sql("DROP GOVERNED TAG IF EXISTS missing_tag")
    with pytest.raises(LakeError, match="TAG_NOT_FOUND"):
        small.sql("DROP GOVERNED TAG missing_tag")


def test_case_insensitive_identifiers_and_time_travel_guard(small):
    small.sql(mask("a", 2))
    rows = small.sql_as("south_analyst", "SELECT phone FROM LAKE.SILVER.T WHERE id = 1")
    assert rows == [{"phone": "01"}]
    small.sql("ALTER TABLE ${catalog}.silver.t SET ROW FILTER ${catalog}.governance.south ON (region)")
    with pytest.raises(LakeError, match="UNSUPPORTED_FEATURE.TIME_TRAVEL"):
        small.sql("SELECT id FROM LAKE.SILVER.T VERSION AS OF 1")


def test_access_cache_invalidates_on_policy_mutation(small):
    columns = {"id": "BIGINT", "phone": "STRING", "region": "STRING"}
    groups = frozenset({"south_analysts"})
    first = small.policies.access("lake.silver.t", columns, groups)
    second = small.policies.access("lake.silver.t", columns, groups)
    assert first is second and not first.is_restricted
    small.sql(mask("a", 2))
    third = small.policies.access("lake.silver.t", columns, groups)
    assert third is not first and "phone" in third.masks


def test_uri_to_path_handles_rfc8089_and_percent_encoding():
    plain = _uri_to_path("/tmp/plain.parquet")
    assert plain.name == "plain.parquet"
    if os.name == "nt":
        rfc = _uri_to_path("file:///E:/tmp/my%20file.parquet")
        short = _uri_to_path("file://E:/tmp/my%20file.parquet")
        assert rfc.is_absolute() and str(rfc) == r"E:\tmp\my file.parquet"
        assert short.is_absolute() and str(short) == r"E:\tmp\my file.parquet"
    else:
        assert str(_uri_to_path("file:///tmp/my%20file.parquet")) == "/tmp/my file.parquet"


def test_arrow_schema_handles_lowercase_and_second_column():
    schema = arrow_schema("id INT, name string, amount decimal(12, 2)")
    assert schema.field("id").type == pa.int32()
    assert schema.field("name").type == pa.string()
    assert schema.field("amount").type == pa.decimal128(12, 2)


def test_vacuum_handles_missing_lake_clock_and_singular_day(tmp_path):
    with Lake(tmp_path / "lake") as lake:
        lake.sql(
            "CREATE TABLE IF NOT EXISTS ${catalog}.silver.v (id BIGINT) "
            "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '1 day')"
        )
        lake.sql("INSERT INTO ${catalog}.silver.v VALUES (1), (2)")
        lake.sql("DELETE FROM ${catalog}.silver.v WHERE id = 1")
        for entry in (lake.root / "tables" / "silver" / "v" / "_delta_log").glob("*.json"):
            lines = []
            for line in entry.read_text(encoding="utf-8").splitlines():
                payload = json.loads(line)
                if "commitInfo" in payload:
                    payload["commitInfo"].pop("lakeClock", None)
                lines.append(json.dumps(payload))
            entry.write_text("\n".join(lines) + "\n", encoding="utf-8")
        assert lake.sql("VACUUM ${catalog}.silver.v DRY RUN") == []


def test_generator_spoil_short_list():
    assert spoil([]) == []
    assert spoil([{"order_id": "1"}]) == []
    rows = [{"order_id": str(i), "order_ts": "2026-01-01T00:00:00Z"} for i in range(3)]
    assert [r["order_id"] for r in spoil(rows)] == ["P-BAD-1", "P-BAD-2", "P-BAD-3"]


def test_cli_verify_failure_and_negative_advance_and_demo_guard(small, monkeypatch):
    monkeypatch.setattr(erasure, "verify_all", lambda _: {"req-1": "FAILED"})
    small.sql(
        "CREATE TABLE IF NOT EXISTS ${catalog}.governance.deletion_evidence "
        "(request_id STRING, object_name STRING, result STRING, detail STRING, phase STRING, recorded_at TIMESTAMP) "
        "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')"
    )
    assert cli.verify(small) is False
    monkeypatch.setattr(cli, "DATA", small.root)
    monkeypatch.setattr(sys, "argv", ["local_uc", "verify"])
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 1
    monkeypatch.setattr(sys, "argv", ["local_uc", "advance", "-1"])
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 1
    small.sql(
        "CREATE TABLE IF NOT EXISTS ${catalog}.silver.orders (customer_id BIGINT) "
        "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')"
    )
    small.sql(
        "CREATE TABLE IF NOT EXISTS ${catalog}.silver.customers "
        "(customer_id BIGINT, full_name STRING, email STRING, phone STRING, birth_date DATE, region STRING) "
        "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')"
    )
    with pytest.raises(ValueError, match="new.%"):
        cli.demo(small)


def test_scanner_reuses_offline_email_recognizer():
    from lakegov.redact import MIN_SCORE, PHONE_REGIONS, OfflineEmailRecognizer
    from local_uc import scanner

    analyzer = scanner._analyzer()
    recognizers = analyzer.registry.recognizers
    assert any(isinstance(r, OfflineEmailRecognizer) for r in recognizers)
    phones = [r for r in recognizers if r.name == "PhoneRecognizer"]
    assert len(phones) == 1 and tuple(phones[0].supported_regions) == PHONE_REGIONS
    assert MIN_SCORE == 0.4
