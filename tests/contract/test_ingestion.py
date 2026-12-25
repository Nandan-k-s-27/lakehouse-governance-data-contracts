"""The same contract, checked on every batch: what a partner changes without telling anyone."""

import pytest
import yaml

from generator.data import World, drift, land
from lakegov import pipeline
from lakegov.contract import Contract, ContractError
from tests.conftest import CONTRACT

GOOD = {
    "order_id": "1",
    "customer_email": "a@example.com",
    "city": "Pune",
    "amount": 10,
    "order_ts": "2026-12-01T10:00:00+05:30",
}


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, []),
        ({"extra": "ignored"}, []),
        ({"amount": 0}, []),
        ({"city": None}, ["city: required"]),
        ({"amount": "10"}, ["amount: not a number"]),
        ({"amount": True}, ["amount: not a number"]),
        ({"amount": float("nan")}, ["amount: not a number"]),
        ({"amount": -1}, ["amount: breaks minimum"]),
        ({"order_ts": "yesterday"}, ["order_ts: not a timestamp"]),
        ({"order_ts": "2026-12-01T10:00:00"}, ["order_ts: not a timestamp"]),
        ({"order_id": 7, "city": 3}, ["order_id: not a string", "city: not a string"]),
    ],
)
def test_violations(contract, change, expected):
    assert contract.violations(GOOD | change) == expected


def test_reasons_never_repeat_the_value(contract):
    assert "a@example.com" not in str(contract.violations(GOOD | {"amount": "a@example.com"}))


def test_a_rule_that_cannot_be_enforced_is_an_error(tmp_path):
    document = yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))
    document["schema"][0]["properties"][3]["logicalTypeOptions"]["multipleOf"] = 5
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(document))
    with pytest.raises(ContractError, match="multipleOf"):
        Contract.load(path)


@pytest.fixture
def deliver(empty_lake, contract):
    world = World()
    world.new_customers(5, empty_lake.now())

    def send(name: str, kind: str | None = None, rows: list | None = None, hours_late: float = 0):
        from datetime import timedelta

        rows = rows or world.orders(10, empty_lake.now() - timedelta(hours=hours_late))
        land(empty_lake.volume("landing", "files"), "orders", name, drift(rows, kind) if kind else rows)
        return pipeline.ingest(empty_lake, contract)[-1]

    send.lake = empty_lake
    return send


def test_renamed_column_goes_to_quarantine(deliver):
    assert deliver("a").status == "OK"
    result = deliver("b", "rename_column")
    assert (result.status, result.accepted, result.rejected) == ("REJECTED", 0, 10)
    rows = deliver.lake.sql("SELECT DISTINCT reasons FROM ${catalog}.quarantine.rejected_records")
    assert rows == [{"reasons": "city: required"}]
    assert deliver.lake.sql("SELECT COUNT(*) AS n FROM ${catalog}.bronze.orders_raw")[0]["n"] == 10


def test_amount_as_text_goes_to_quarantine(deliver):
    assert deliver("a", "amount_as_text").status == "REJECTED"


def test_a_new_optional_column_is_accepted(deliver):
    assert deliver("a", "extra_column").status == "OK"


def test_late_data_is_flagged_but_loaded(deliver):
    assert deliver("a").is_fresh is True
    late = deliver("b", hours_late=3)
    assert (late.is_fresh, late.status) == (False, "OK")


def test_repeated_order_id_in_one_file(deliver):
    row = GOOD | {"order_ts": deliver.lake.now().isoformat()}
    result = deliver("a", rows=[row, row])
    assert (result.accepted, result.rejected) == (1, 1)


def test_broken_json_is_quarantined(deliver):
    folder = deliver.lake.volume("landing", "files") / "orders"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "a.jsonl").write_text('{"order_id": "1", \n[1, 2]\n\n')
    result = pipeline.ingest(deliver.lake, Contract.load(CONTRACT))[-1]
    assert (result.accepted, result.rejected) == (0, 2)
