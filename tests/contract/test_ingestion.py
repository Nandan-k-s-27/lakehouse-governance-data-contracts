"""The same contract, checked on every batch: what a partner changes without telling anyone."""

from datetime import UTC, datetime, timedelta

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
        ({"amount": 9999999999.99}, []),
        ({"city": None}, ["city: required"]),
        ({"order_id": ""}, ["order_id: blank"]),
        ({"city": "   "}, ["city: blank"]),
        ({"customer_email": "not-an-email"}, ["customer_email: breaks pattern"]),
        ({"amount": "10"}, ["amount: not a number"]),
        ({"amount": True}, ["amount: not a number"]),
        ({"amount": float("nan")}, ["amount: not a number"]),
        ({"amount": -1}, ["amount: breaks minimum"]),
        ({"amount": 1e12}, ["amount: breaks maximum", "amount: breaks decimal precision/scale"]),
        ({"amount": 10.999}, ["amount: breaks decimal precision/scale"]),
        ({"amount": 9999999999.995}, ["amount: breaks maximum", "amount: breaks decimal precision/scale"]),
        ({"order_ts": "yesterday"}, ["order_ts: not a timestamp"]),
        ({"order_ts": "2026-12-01T10:00:00"}, ["order_ts: not a timestamp"]),
        ({"order_ts": "2026-W52-5T10:00:00Z"}, ["order_ts: not a timestamp"]),
        ({"order_ts": "20261225T100000+0530"}, ["order_ts: not a timestamp"]),
        ({"order_ts": "2026-12-01T10:00:00Z"}, []),
        ({"order_ts": "2026-12-01t10:00:00Z"}, ["order_ts: not a timestamp"]),
        ({"order_ts": "2026-12-01T10:00:00+19:00"}, ["order_ts: not a timestamp"]),
        ({"amount": 10**400}, ["amount: breaks maximum", "amount: breaks decimal precision/scale"]),
        ({"order_id": 7, "city": 3}, ["order_id: not a string", "city: not a string"]),
    ],
)
def test_violations(contract, change, expected):
    assert contract.violations(GOOD | change) == expected


def test_reasons_never_repeat_the_value(contract):
    assert "a@example.com" not in str(contract.violations(GOOD | {"amount": "a@example.com"}))


def test_future_timestamp_cannot_mask_stale_feed(contract):
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    far_future, stale = datetime(2099, 1, 1, tzinfo=UTC), now - timedelta(hours=3)
    assert contract.is_fresh([far_future], now) is False
    assert contract.is_fresh([stale, far_future], now) is False
    assert contract.is_fresh([stale, now], now) is True
    assert contract.is_fresh([], now) is None


def test_a_rule_that_cannot_be_enforced_is_an_error(tmp_path):
    document = yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))
    document["schema"][0]["properties"][3]["logicalTypeOptions"]["multipleOf"] = 5
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    with pytest.raises(ContractError, match="multipleOf"):
        Contract.load(path)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d.pop("version"),
        lambda d: d.__setitem__("version", 1.10),
        lambda d: d["schema"][0]["properties"][3].__setitem__("logicalTypeOptions", None),
        lambda d: d["schema"][0]["properties"][0].__setitem__("logicalTypeOptions", {"pattern": "[unclosed"}),
        lambda d: d["schema"][0]["properties"][0].__setitem__("logicalTypeOptions", {"minimum": 5}),
        lambda d: d["slaProperties"][0].__setitem__("unit", "min"),
        lambda d: d["slaProperties"][0].__setitem__("value", -1),
        lambda d: d["slaProperties"][0].__setitem__("element", "orders.missing"),
    ],
)
def test_malformed_contract_raises_contract_error(tmp_path, mutate):
    document = yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))
    mutate(document)
    path = tmp_path / "bad.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    with pytest.raises(ContractError):
        Contract.load(path)


def test_optional_unique_column_does_not_raise_key_error():
    contract = Contract(
        version="1.0.0",
        properties=[{"name": "order_id", "logicalType": "string", "required": False, "unique": True}],
        unique=["order_id"],
    )
    assert pipeline._problems(contract, "orders", {}, set()) == []
    assert pipeline._problems(contract, "orders", {"order_id": ["unhashable"]}, set()) == ["order_id: not a string"]


def test_non_orders_type_validation(contract):
    assert pipeline._problems(
        contract,
        "customers",
        {"customer_id": 2**63},
        set(),
    ) == ["customer_id: not a integer"]
    assert pipeline._problems(
        contract,
        "customers",
        {"customer_id": "abc", "birth_date": "2026-W52-5", "updated_at": "20261225T100000+0530"},
        set(),
    ) == [
        "customer_id: not a integer",
        "birth_date: not a date",
        "updated_at: not a timestamp",
    ]
    assert pipeline._problems(
        contract, "support_tickets", {"ticket_id": "   ", "customer_id": True, "created_at": "bad"}, set()
    ) == [
        "ticket_id: blank",
        "customer_id: not a integer",
        "created_at: not a timestamp",
    ]
    assert pipeline._problems(
        contract, "consents", {"consent_id": "C-1", "given_at": "2026-12-01", "withdrawn_at": "bad"}, set()
    ) == [
        "given_at: not a timestamp",
        "withdrawn_at: not a timestamp",
    ]


@pytest.fixture
def deliver(empty_lake, contract):
    world = World()
    world.new_customers(5, empty_lake.now())

    def send(name: str, kind: str | None = None, rows: list | None = None, hours_late: float = 0):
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
    (folder / "a.jsonl").write_text('{"order_id": "1", \n[1, 2]\n\n', encoding="utf-8")
    result = pipeline.ingest(deliver.lake, Contract.load(CONTRACT))[-1]
    assert (result.accepted, result.rejected) == (0, 2)


def test_jsonl_unicode_line_separator_and_bom(deliver):
    folder = deliver.lake.volume("landing", "files") / "orders"
    folder.mkdir(parents=True, exist_ok=True)
    now = deliver.lake.now().isoformat()
    payload = (
        '{"order_id": "U-1", "customer_email": "a@example.com", "city": "a\u2028b", "amount": 10, "order_ts": "'
        + now
        + '"}\n'
    )
    (folder / "bom.jsonl").write_bytes(b"\xef\xbb\xbf" + payload.encode("utf-8"))
    result = pipeline.ingest(deliver.lake, Contract.load(CONTRACT))[-1]
    assert (result.accepted, result.rejected, result.status) == (1, 0, "OK")


def test_duplicate_json_keys_and_invalid_utf8_are_rejected(deliver):
    folder = deliver.lake.volume("landing", "files") / "orders"
    folder.mkdir(parents=True, exist_ok=True)
    now = deliver.lake.now().isoformat()
    (folder / "dup.jsonl").write_text(
        '{"order_id": "D-1", "order_id": "D-2", "customer_email": "a@example.com", "city": "Pune", "amount": 10, "order_ts": "'
        + now
        + '"}\n',
        encoding="utf-8",
    )
    (folder / "bad_utf8.jsonl").write_bytes(b'{"order_id": "\xff"}\n')
    results = {r.source_file: r for r in pipeline.ingest(deliver.lake, Contract.load(CONTRACT))}
    assert results["orders/dup.jsonl"].status == "REJECTED"
    assert results["orders/bad_utf8.jsonl"].status == "REJECTED"
    reasons = {
        r["source_file"]: r["reasons"]
        for r in deliver.lake.sql("SELECT source_file, reasons FROM ${catalog}.quarantine.rejected_records")
    }
    assert reasons["orders/dup.jsonl"] == "record contains duplicate JSON keys"
    assert reasons["orders/bad_utf8.jsonl"] == "file is not valid UTF-8"


@pytest.mark.parametrize("line", ['{"order_id": ' + "9" * 5000 + "}", "[" * 100_000, '{"a":' * 100_000])
def test_a_hostile_line_is_quarantined_and_does_not_stop_the_run(deliver, line):
    folder = deliver.lake.volume("landing", "files") / "orders"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "a_hostile.jsonl").write_text(line + "\n", encoding="utf-8")
    result = deliver("orders_after")
    assert (result.source_file, result.status) == ("orders/orders_after.jsonl", "OK")
    pipeline.transform(deliver.lake)
    rejected = deliver.lake.sql("SELECT reasons FROM ${catalog}.quarantine.rejected_records")
    assert rejected == [{"reasons": "record is not valid JSON"}]


def test_a_badly_named_file_is_reported_and_does_not_stop_the_run(deliver, contract):
    deliver("orders_0001")
    folder = deliver.lake.volume("landing", "files") / "orders"
    (folder / "orders_0001.jsonl").rename(folder / "a copy (1)'.jsonl")
    assert deliver("orders_0002").status == "OK"
    again = pipeline.ingest(deliver.lake, contract)
    assert [(r.source_file, r.status) for r in again] == [("orders/a copy (1)'.jsonl", "REJECTED")]


def test_a_feed_that_stops_is_noticed(deliver, contract):
    assert pipeline.late_feed(deliver.lake, contract) is None  # nothing has ever arrived
    deliver("orders_0001")
    pipeline.transform(deliver.lake)
    assert pipeline.late_feed(deliver.lake, contract) is None
    deliver.lake.advance(1)
    assert "newest order is from" in pipeline.late_feed(deliver.lake, contract)
