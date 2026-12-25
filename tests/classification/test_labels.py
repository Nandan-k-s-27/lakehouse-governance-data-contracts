import pytest

from lakegov import governance
from tests.conftest import GOVERNANCE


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


def test_generated_sql_is_up_to_date():
    for path, text in governance.generated_files(GOVERNANCE).items():
        assert path.read_text(encoding="utf-8") == text, f"{path.name}: run `uv run lakegov render-tags`"


def test_personal_data_must_be_restricted(tmp_path):
    (tmp_path / "labels.yml").write_text("tables: {t.x: {email: {level: internal, pii: email}}}")
    with pytest.raises(ValueError, match="must be labelled restricted"):
        governance.load_labels(tmp_path)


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
    import re

    labels = governance.load_labels(GOVERNANCE)
    for statement in governance.statements(GOVERNANCE / "02_tables.sql"):
        if statement.startswith("CREATE TABLE"):
            table = re.search(r"\$\{catalog\}\.(\S+)", statement).group(1)
            columns = re.search(r"dataSkippingStatsColumns' = '([^']+)'", statement).group(1).split(",")
            personal = [c for c in columns if labels[table][c].get("pii") not in (None, "identifier")]
            assert not personal, f"{table}: {personal}"
