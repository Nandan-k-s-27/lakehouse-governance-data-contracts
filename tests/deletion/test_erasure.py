"""A person who asked to be erased cannot be found: not in live data, old versions, files or logs."""

from __future__ import annotations

import re

import pyarrow.parquet as pq
import pytest

from lakegov import erasure, pipeline
from tests.conftest import Asha


def everything_stored(lake) -> str:
    """The content of every file under the lake, including data files no table version points to."""
    parts = []
    for path in lake.root.rglob("*"):
        if path.suffix == ".parquet":
            parts.append(str(pq.read_table(path).to_pydict()))
        elif path.is_file():
            parts.append(path.read_text(encoding="utf-8"))
    return "\n".join(parts)


def traces_on_disk(lake) -> list[str]:
    text = everything_stored(lake).lower()
    digits = re.sub(r"[\s.()-]", "", text)
    return [t for t in Asha.traces if t.lower() in text or t in digits]


@pytest.fixture
def erased(lake):
    request_id = erasure.request_erasure(lake, Asha.customer_id)
    lake.statements.clear()
    erasure.erase(lake, request_id)
    return lake, request_id


def test_seeded_person_is_everywhere_before_erasure(lake):
    person = erasure.find_identifiers(lake, Asha.customer_id)
    assert person.emails == {Asha.old_email, Asha.new_email}
    assert person.phones == {Asha.phone}
    found = erasure.find_person(lake, person)
    assert all(found.values()), f"The tests below need traces in every place: {found}"
    assert set(traces_on_disk(lake)) == set(Asha.traces)


def test_person_is_gone_from_every_layer(erased):
    lake, request_id = erased
    found = erasure.find_person(lake, erasure.load_subject(lake, request_id))
    assert set(found.values()) == {0}, found
    assert lake.sql("SELECT * FROM ${catalog}.silver.orders WHERE order_id LIKE 'ASHA%'") == []


def test_delete_alone_is_not_enough(erased):
    """Right after the delete, an old version still has the row. This is why VERIFIED comes later."""
    lake, request_id = erased
    subject = erasure.load_subject(lake, request_id)
    assert erasure.count_traces(lake, "silver.customers", subject, version=1) == 1
    with pytest.raises(erasure.ErasureBlocked, match="old versions stay readable until"):
        erasure.verify(lake, request_id)


def test_nothing_is_left_on_disk_after_retention(erased):
    lake, request_id = erased
    lake.advance(7.1)
    assert erasure.verify(lake, request_id)
    assert traces_on_disk(lake) == []
    request = erasure.get_request(lake, request_id)
    assert request["status"] == "VERIFIED" and request["verified_at"]


def test_identifiers_never_appear_in_sql(erased):
    """Delta history and the query log keep statement text long after the rows are gone."""
    lake, request_id = erased
    lake.advance(8)
    erasure.verify(lake, request_id)
    text = "\n".join(lake.statements).lower()
    assert lake.statements
    assert not [t for t in Asha.traces if t.lower() in text]


def test_other_people_keep_their_data(lake):
    query = "SELECT COUNT(*) AS n FROM ${catalog}.silver.%s WHERE customer_id <> 999001 OR customer_id IS NULL"
    before = {t: lake.sql(query % t)[0]["n"] for t in ("customers", "orders", "support_tickets", "consents")}
    erasure.erase(lake, erasure.request_erasure(lake, Asha.customer_id))
    assert {t: lake.sql(query % t)[0]["n"] for t in before} == before
    ticket = lake.sql("SELECT body, body_redacted FROM ${catalog}.silver.support_tickets WHERE ticket_id = 'RAVI-T1'")[
        0
    ]
    assert ticket["body"] == "Late again. Or try my sister on [erased] or [erased], thanks"


def test_the_next_pipeline_run_does_not_bring_them_back(erased, contract):
    lake, request_id = erased
    loaded = [r["source_file"] for r in lake.sql("SELECT source_file FROM ${catalog}.governance.ingestion_log")]
    pipeline.ingest(lake, contract, frozenset(loaded))
    pipeline.transform(lake)
    found = erasure.find_person(lake, erasure.load_subject(lake, request_id))
    assert set(found.values()) == {0}, found


def test_a_crash_half_way_can_be_finished(lake, monkeypatch):
    """The first run dies after Bronze is clean, when the old email can no longer be looked up."""
    request_id = erasure.request_erasure(lake, Asha.customer_id)
    with monkeypatch.context() as patch:
        patch.setattr(erasure, "_erase_silver", lambda *_: (_ for _ in ()).throw(OSError("cluster lost")))
        assert erasure.erase_all(lake) == {request_id: "FAILED"}
    assert Asha.old_email not in erasure.find_identifiers(lake, Asha.customer_id).emails
    assert erasure.erase_all(lake) == {request_id: "DONE"}
    lake.advance(8)
    assert erasure.verify_all(lake) == {request_id: "DONE"}
    assert traces_on_disk(lake) == []


def test_evidence_lists_every_place_without_personal_data(erased):
    lake, request_id = erased
    lake.advance(8)
    erasure.verify(lake, request_id)
    evidence = lake.sql("SELECT * FROM ${catalog}.governance.deletion_evidence")
    for phase in ("ERASE", "VERIFY"):
        places = {e["object_name"] for e in evidence if e["phase"] == phase}
        assert places == {"landing files", *erasure.PERSONAL_TABLES}
    assert {e["result"] for e in evidence if e["phase"] == "VERIFY"} == {"CLEAN"}
    assert not [t for t in Asha.traces if t.lower() in str(evidence).lower()]


def test_verify_fails_when_an_old_version_survives(erased, monkeypatch):
    """If VACUUM silently did nothing, the check must notice."""
    lake, request_id = erased
    lake.advance(8)
    monkeypatch.setattr(erasure, "vacuum", lambda *_: None)
    assert erasure.verify(lake, request_id) is False
    assert erasure.get_request(lake, request_id)["status"] == "ERASED"
    results = lake.sql("SELECT result FROM ${catalog}.governance.deletion_evidence WHERE phase = 'VERIFY'")
    assert "FOUND" in {r["result"] for r in results}


def test_manual_mode_never_claims_what_it_cannot_check(make_lake):
    """Databricks refuses time travel on tables with a table-level filter or mask, so proof is incomplete."""
    lake = make_lake("manual")
    request_id = erasure.request_erasure(lake, Asha.customer_id)
    erasure.erase(lake, request_id)
    lake.advance(8)
    assert erasure.verify(lake, request_id) is False
    rows = lake.sql("SELECT object_name, result FROM ${catalog}.governance.deletion_evidence WHERE phase = 'VERIFY'")
    results = {r["object_name"]: r["result"] for r in rows}
    assert results["silver.customers"] == "NOT_CHECKABLE"
    assert results["bronze.customers_raw"] == "NOT_CHECKABLE"
    assert results["silver.consents"] == results["landing files"] == "CLEAN"
