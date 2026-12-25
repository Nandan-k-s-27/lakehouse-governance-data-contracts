import re

import pytest
import yaml

from lakegov import erasure, governance
from tests.conftest import CONTRACT, GOVERNANCE


def test_every_column_is_labelled_and_tagged(lake):
    assert governance.label_drift(lake, GOVERNANCE) == []


def test_a_new_column_without_a_label_fails(lake):
    lake.sql(
        "CREATE TABLE IF NOT EXISTS ${catalog}.silver.loyalty (card_holder STRING) "
        "USING DELTA TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')"
    )
    assert governance.label_drift(lake, GOVERNANCE) == ["silver.loyalty.card_holder: not in labels.yml"]


def test_a_changed_tag_is_reported(lake):
    lake.sql("ALTER TABLE ${catalog}.silver.customers ALTER COLUMN phone SET TAGS ('pii' = 'identifier')")
    assert [p.split(":")[0] for p in governance.label_drift(lake, GOVERNANCE)] == ["silver.customers.phone"]


def test_orphan_tag_in_label_drift_does_not_crash(tmp_path):
    (tmp_path / "labels.yml").write_text(
        "tables: {silver.customers: {customer_id: {level: restricted, pii: identifier}}}",
        encoding="utf-8",
    )

    class StubEngine:
        def sql(self, query):
            if "information_schema.columns" in query:
                return [{"table_schema": "silver", "table_name": "customers", "column_name": "customer_id"}]
            return [
                {
                    "schema_name": "silver",
                    "table_name": "customers",
                    "column_name": "customer_id",
                    "tag_name": "sensitivity",
                    "tag_value": "restricted",
                },
                {
                    "schema_name": "silver",
                    "table_name": "customers",
                    "column_name": "customer_id",
                    "tag_name": "pii",
                    "tag_value": "identifier",
                },
                {
                    "schema_name": "silver",
                    "table_name": "ghost",
                    "column_name": "col",
                    "tag_name": "pii",
                    "tag_value": "email",
                },
            ]

    assert governance.label_drift(StubEngine(), tmp_path) == ["silver.ghost.col: not in labels.yml"]


def test_generated_sql_is_up_to_date():
    for path, text in governance.generated_files(GOVERNANCE).items():
        assert path.read_text(encoding="utf-8") == text, f"{path.name}: run `uv run lakegov render-tags`"


def test_personal_data_must_be_restricted(tmp_path):
    (tmp_path / "labels.yml").write_text("tables: {t.x: {email: {level: internal, pii: email}}}", encoding="utf-8")
    with pytest.raises(ValueError, match="must be labelled restricted"):
        governance.load_labels(tmp_path)


@pytest.mark.parametrize(
    ("body", "match"),
    [
        ("tables: {t.x: {email: {level: public, pi: email}}}", "unknown label keys"),
        ("tables: {t.x: {ssn: {level: restricted, pii: ssn}}}", "unknown pii kind"),
        ("tables: {t.x: {country: {level: internal, geo_scope: country}}}", "geo_scope"),
        ('tables: {t.x: {email: {level: restricted, pii: "email\'); DROP TABLE x; --"}}}', "must match"),
        ("tables: {t.x: {BadCol: {level: internal}}}", "column name must match"),
        ("tables: {'t.x; DROP': {col: {level: internal}}}", "table name must match"),
    ],
)
def test_load_labels_rejects_unknown_or_unsafe_values(tmp_path, body, match):
    (tmp_path / "labels.yml").write_text(body, encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        governance.load_labels(tmp_path)


def test_render_tags_omits_empty_tag_definitions():
    rendered = governance.render_tags({"governance.sample": {"city": {"level": "public"}}})
    assert "VALUES ();" not in rendered
    assert "CREATE GOVERNED TAG sensitivity" in rendered
    assert "CREATE GOVERNED TAG pii" not in rendered
    assert "CREATE GOVERNED TAG geo_scope" not in rendered


def test_statements_splitter_handles_quotes_escapes_and_comments(tmp_path):
    sql_file = tmp_path / "sample.sql"
    sql_file.write_text(
        "INSERT INTO t VALUES ('a;\nb');\n"
        "SELECT 'it''s; ok', 'it\\'s; fine'; -- trailing; comment\n"
        "/* block; comment */ SELECT 1; SELECT 2;\n",
        encoding="utf-8",
    )
    assert governance.statements(sql_file) == [
        "INSERT INTO t VALUES ('a;\nb')",
        "SELECT 'it''s; ok', 'it\\'s; fine'",
        "SELECT 1",
        "SELECT 2",
    ]


def test_deploy_ignores_only_structured_already_exists_on_governed_tags(tmp_path):
    for name in ("01_schemas.sql", "02_tables.sql", "04_functions.sql", "05_policies.sql", "06_grants.sql"):
        (tmp_path / name).write_text("", encoding="utf-8")
    (tmp_path / "03_tags.sql").write_text(
        "CREATE GOVERNED TAG pii DESCRIPTION 'test' VALUES ('email');\n",
        encoding="utf-8",
    )

    class AlreadyExistsEngine:
        def sql(self, _text):
            raise RuntimeError("[TAG_ALREADY_EXISTS] Tag pii already exists")

    governance.deploy(AlreadyExistsEngine(), tmp_path, mode="abac")

    class LooseMatchEngine:
        def sql(self, _text):
            raise RuntimeError("permission denied near token ALREADY_EXISTS")

    with pytest.raises(RuntimeError, match="permission denied"):
        governance.deploy(LooseMatchEngine(), tmp_path, mode="abac")


def test_every_pii_table_is_registered_for_erasure():
    labels = governance.load_labels(GOVERNANCE)
    pii_tables = {
        table
        for table, columns in labels.items()
        if table != "governance.deletion_requests" and any("pii" in label for label in columns.values())
    }
    assert pii_tables <= set(erasure.PERSONAL_TABLES)


def test_table_deleted_file_retention_matches_erasure_constant():
    expected_days = erasure.DELETED_FILES_KEPT.days
    found = 0
    for statement in governance.statements(GOVERNANCE / "02_tables.sql"):
        if statement.startswith("CREATE TABLE"):
            found += 1
            table = re.search(r"\$\{catalog\}\.(\S+)", statement).group(1)
            match = re.search(r"deletedFileRetentionDuration' = 'interval (\d+) days'", statement)
            assert match, f"{table}: missing deletedFileRetentionDuration"
            assert int(match.group(1)) == expected_days, table
    assert found > 0


def test_orders_contract_classifications_match_labels():
    labels = governance.load_labels(GOVERNANCE)["silver.orders"]
    contract = yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))
    orders = next(table for table in contract["schema"] if table["name"] == "orders")
    for prop in orders["properties"]:
        name = prop["name"]
        assert prop["classification"] == labels[name]["level"], name


def test_every_table_an_analyst_can_read_has_a_region_tag():
    """A row filter does not apply to a table without the tag, so such a table must not be granted."""
    labels = governance.load_labels(GOVERNANCE)
    grants = governance.statements(GOVERNANCE / "06_grants.sql")
    tables = [
        g.split("${catalog}.")[1].split(" ")[0] for g in grants if "SELECT ON TABLE" in g and "south_analysts" in g
    ]
    assert tables
    for table in tables:
        assert any(label.get("geo_scope") == "region" for label in labels[table].values()), table


def test_personal_columns_stay_out_of_the_delta_log():
    """Statistics copy real values into the transaction log, which VACUUM does not clean."""
    labels = governance.load_labels(GOVERNANCE)
    for statement in governance.statements(GOVERNANCE / "02_tables.sql"):
        if statement.startswith("CREATE TABLE"):
            table = re.search(r"\$\{catalog\}\.(\S+)", statement).group(1)
            columns = re.search(r"dataSkippingStatsColumns' = '([^']+)'", statement).group(1).split(",")
            personal = [c for c in columns if labels[table][c].get("pii") not in (None, "identifier")]
            assert not personal, f"{table}: {personal}"
