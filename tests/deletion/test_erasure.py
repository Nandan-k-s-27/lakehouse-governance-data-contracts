"""A person who asked to be erased cannot be found: not in live data, old versions, files or logs."""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from lakegov import deletion_requests, erasure, pipeline
from lakegov.engine import timestamp
from lakegov.identity import Subject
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
    digits = re.sub(r"[\s.()/\u2013\u2014\u200b+-]", "", text)
    return [t for t in Asha.traces if t.lower() in text or t in digits]


@pytest.fixture
def erased(lake):
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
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
    with pytest.raises(deletion_requests.ErasureBlocked, match="old versions stay readable until"):
        erasure.verify(lake, request_id)


def test_nothing_is_left_on_disk_after_retention(erased):
    lake, request_id = erased
    lake.advance(7.1)
    assert erasure.verify(lake, request_id)
    assert traces_on_disk(lake) == []
    request = deletion_requests.get_request(lake, request_id)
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
    erasure.erase(lake, deletion_requests.request_erasure(lake, Asha.customer_id))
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
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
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
    assert deletion_requests.get_request(lake, request_id)["status"] == "ERASED"
    results = lake.sql("SELECT result FROM ${catalog}.governance.deletion_evidence WHERE phase = 'VERIFY'")
    assert "FOUND" in {r["result"] for r in results}


def test_manual_mode_never_claims_what_it_cannot_check(make_lake):
    """Databricks refuses time travel on tables with a table-level filter or mask, so proof is incomplete."""
    lake = make_lake("manual")
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    erasure.erase(lake, request_id)
    lake.advance(8)
    assert erasure.verify(lake, request_id) is False
    rows = lake.sql("SELECT object_name, result FROM ${catalog}.governance.deletion_evidence WHERE phase = 'VERIFY'")
    results = {r["object_name"]: r["result"] for r in rows}
    assert results["silver.customers"] == "NOT_CHECKABLE"
    assert results["bronze.customers_raw"] == "NOT_CHECKABLE"
    assert results["silver.consents"] == results["landing files"] == "CLEAN"


def test_verify_blocked_by_self_hold_and_other_request_hold(erased, monkeypatch):
    lake, request_id = erased
    lake.advance(8)
    vacuums: list[str] = []
    monkeypatch.setattr(erasure, "vacuum", lambda _eng, table: vacuums.append(table))
    work_file = erasure._work_file(lake, request_id)

    # Self-hold blocks verify before any vacuum or unlink.
    deletion_requests.set_hold(lake, request_id, lake.now().date().isoformat())
    with pytest.raises(deletion_requests.ErasureBlocked, match="legal hold"):
        erasure.verify(lake, request_id)
    assert vacuums == []
    assert work_file.exists()
    assert deletion_requests.get_request(lake, request_id)["status"] == "ERASED"

    # Global active hold on another customer's request also pauses verify's VACUUM.
    deletion_requests.set_hold(lake, request_id, None)
    other_id = deletion_requests.request_erasure(lake, 100001)
    deletion_requests.set_hold(lake, other_id, "2099-01-01")
    with pytest.raises(deletion_requests.ErasureBlocked, match="active legal hold"):
        erasure.verify(lake, request_id)
    assert vacuums == []
    assert work_file.exists()
    assert deletion_requests.get_request(lake, request_id)["status"] == "ERASED"


def test_empty_email_does_not_corrupt_or_delete_unrelated_rows(lake):
    lake.sql(f"UPDATE ${{catalog}}.silver.customers SET email = '' WHERE customer_id = {Asha.customer_id}")
    lake.view(
        "blank_row",
        "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP",
        [
            (
                "blank-row",
                '{"order_id": "KEEP-1", "customer_id": 999999, "city": "", "note": "   "}',
                "orders/b.jsonl",
                lake.now(),
            )
        ],
    )
    lake.sql("INSERT INTO ${catalog}.bronze.orders_raw SELECT * FROM blank_row")
    subject = Subject(999888, frozenset({"", "   "}), frozenset())
    assert subject.scrub("hi, bob!") == "hi, bob!"
    assert subject.owns({"customer_id": 999999, "city": "   "}) is False
    assert subject.triage('{"customer_id": 999999, "city": ""}') == '{"customer_id": 999999, "city": ""}'
    erasure._publish_keys(lake, subject)
    assert erasure.count_traces(lake, "bronze.orders_raw", subject) == 0
    erasure.erase(lake, deletion_requests.request_erasure(lake, Asha.customer_id))
    assert lake.sql("SELECT record_id FROM ${catalog}.bronze.orders_raw WHERE record_id = 'blank-row'") == [
        {"record_id": "blank-row"}
    ]


def test_unicode_escapes_and_non_ascii_erase_cleanly(lake):
    # Non-ASCII ticket belonging to Ravi mentioning Asha should stay UTF-8 (not \u00e9) after scrubbing Asha.
    now = lake.now()
    ravi_payload = json.dumps(
        {
            "ticket_id": "RAVI-U1",
            "customer_id": Asha.relative_id,
            "body": f"My mail is josé@example.com, ask {Asha.old_email}",
        },
        ensure_ascii=False,
    )
    escaped_order = (
        '{"order_id": "ESC-1", "customer_email": "asha.probe\\u0040example.com", "note": "9812345\\u003670"}'
    )
    escaped_cust = '{"customer_id": "\\u0039\\u0039\\u0039001", "email": "esc.old@example.com"}'
    lake.view(
        "t_row",
        "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP",
        [("ravi-u1", ravi_payload, "support_tickets/u1.jsonl", now)],
    )
    lake.sql("INSERT INTO ${catalog}.bronze.support_tickets_raw SELECT * FROM t_row")
    lake.view(
        "o_row",
        "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP",
        [("esc-1", escaped_order, "orders/u1.jsonl", now)],
    )
    lake.sql("INSERT INTO ${catalog}.bronze.orders_raw SELECT * FROM o_row")
    lake.view(
        "c_row",
        "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP",
        [("esc-c1", escaped_cust, "customers/u1.jsonl", now)],
    )
    lake.sql("INSERT INTO ${catalog}.bronze.customers_raw SELECT * FROM c_row")

    found_ids = erasure.find_identifiers(lake, Asha.customer_id)
    assert "esc.old@example.com" in found_ids.emails

    req_asha = deletion_requests.request_erasure(lake, Asha.customer_id)
    erasure.erase(lake, req_asha)
    kept = lake.sql("SELECT payload FROM ${catalog}.bronze.support_tickets_raw WHERE record_id = 'ravi-u1'")
    assert len(kept) == 1
    assert "josé@example.com" in kept[0]["payload"]
    assert "\\u00e9" not in kept[0]["payload"]
    assert lake.sql("SELECT * FROM ${catalog}.bronze.orders_raw WHERE record_id = 'esc-1'") == []
    assert lake.sql("SELECT * FROM ${catalog}.bronze.customers_raw WHERE record_id = 'esc-c1'") == []

    # Ravi can now be erased cleanly because josé@example.com stayed literal UTF-8.
    lake.sql(
        f"UPDATE ${{catalog}}.silver.customers SET email = 'josé@example.com' WHERE customer_id = {Asha.relative_id}"
    )
    req_ravi = deletion_requests.request_erasure(lake, Asha.relative_id)
    erasure.erase(lake, req_ravi)
    assert lake.sql("SELECT * FROM ${catalog}.bronze.support_tickets_raw WHERE record_id = 'ravi-u1'") == []


def test_whitespace_padded_email_erased_and_blocks_share(lake):
    lake.sql(
        "INSERT INTO ${catalog}.silver.orders "
        f"VALUES ('ASHA-PAD', NULL, '  {Asha.old_email.upper()}  ', 'Kochi', 'SOUTH', 10.00, CURRENT_TIMESTAMP())"
    )
    subject = erasure.find_identifiers(lake, Asha.customer_id)
    erasure._publish_keys(lake, subject)
    assert erasure.count_traces(lake, "silver.orders", subject) >= 1
    req_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    erasure.erase(lake, req_id)
    assert lake.sql("SELECT * FROM ${catalog}.silver.orders WHERE order_id = 'ASHA-PAD'") == []


def test_verify_keeps_work_file_when_status_update_fails(erased, monkeypatch):
    lake, request_id = erased
    lake.advance(8)
    real_update = erasure.update_request
    calls = 0

    def fail_once(eng, rid, assignments):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("transient conflict")
        real_update(eng, rid, assignments)

    monkeypatch.setattr(erasure, "update_request", fail_once)
    with pytest.raises(RuntimeError, match="transient conflict"):
        erasure.verify(lake, request_id)
    assert erasure._work_file(lake, request_id).exists()
    assert deletion_requests.get_request(lake, request_id)["status"] == "ERASED"

    monkeypatch.setattr(erasure, "update_request", real_update)
    assert erasure.verify(lake, request_id) is True
    assert not erasure._work_file(lake, request_id).exists()
    assert deletion_requests.get_request(lake, request_id)["status"] == "VERIFIED"


def test_find_identifiers_handles_int_phone_and_normalized_customer_id(lake):
    now = lake.now()
    lake.view(
        "hist_rows",
        "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP",
        [
            (
                "int-phone",
                f'{{"customer_id": " {Asha.customer_id} ", "email": "space@example.com", "phone": 9800000088}}',
                "customers/h.jsonl",
                now,
            ),
            (
                "float-id",
                f'{{"customer_id": {Asha.customer_id}.0, "email": "flt@example.com", "phone": true}}',
                "customers/h.jsonl",
                now,
            ),
        ],
    )
    lake.sql("INSERT INTO ${catalog}.bronze.customers_raw SELECT * FROM hist_rows")
    subject = erasure.find_identifiers(lake, Asha.customer_id)
    assert "space@example.com" in subject.emails
    assert "flt@example.com" in subject.emails
    assert "9800000088" in subject.phones


def test_erasing_with_missing_work_file_refuses_to_wipe_identifiers(lake):
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    erasure.update_request(lake, request_id, "status = 'ERASING'")
    assert not erasure._work_file(lake, request_id).exists()
    with pytest.raises(deletion_requests.ErasureBlocked, match="work file is missing"):
        erasure.erase(lake, request_id)


def test_check_versions_requires_exact_gone_code_and_keeps_digits(erased, monkeypatch):
    lake, request_id = erased
    subject = erasure.load_subject(lake, request_id)
    erasure._publish_keys(lake, subject)
    real_count = erasure.count_traces

    def fake_substring(_eng, table, subj, version=None):
        if version is not None:
            raise RuntimeError("config FILE_NOT_FOUND in /etc/foo.yml")
        return real_count(_eng, table, subj, version)

    monkeypatch.setattr(erasure, "count_traces", fake_substring)
    _, result, detail = erasure._check_versions(lake, "silver.customers", subject)
    assert result == "NOT_CHECKABLE"
    assert "RuntimeError" in detail

    def fake_digit_code(_eng, table, subj, version=None):
        if version is not None:
            raise RuntimeError("[DELTA_V2_ERR] unexpected failure")
        return real_count(_eng, table, subj, version)

    monkeypatch.setattr(erasure, "count_traces", fake_digit_code)
    _, result, detail = erasure._check_versions(lake, "silver.customers", subject)
    assert result == "NOT_CHECKABLE"
    assert "DELTA_V2_ERR" in detail


def test_short_customer_id_does_not_match_unrelated_digits(lake):
    now = lake.now()
    lake.view(
        "noise_rows",
        "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP",
        [
            ("noise-1", '{"amount": 42}', "orders/n.jsonl", now),
            ("noise-2", '{"a": 4, "b": 2}', "orders/n.jsonl", now),
            ("noise-3", '{"customer_id": 999, "body": "order count 42"}', "orders/n.jsonl", now),
        ],
    )
    lake.sql("INSERT INTO ${catalog}.bronze.orders_raw SELECT * FROM noise_rows")
    subject = Subject(42, frozenset(), frozenset())
    erasure._publish_keys(lake, subject)
    hits = erasure._text_hits(lake, "bronze.orders_raw", "record_id", "payload", include_id=True, check_escapes=True)
    hit_ids = {r["record_id"] for r in hits}
    assert not ({"noise-1", "noise-2", "noise-3"} & hit_ids)


def test_landing_unicode_separators_bom_and_invalid_utf8(lake):
    landing = lake.volume("landing", "files")
    u2028_file = landing / "orders" / "orders_u2028.jsonl"
    u2028_line = '{"order_id": "U2028", "customer_id": 999999, "note": "a\u2028b"}\n'
    u2028_file.write_text(u2028_line, encoding="utf-8", newline="\n")

    bom_file = landing / "orders" / "orders_bom.jsonl"
    bom_line = '{"order_id": "BOM-1", "customer_id": 999999, "body": "call 9812345670"}\n'
    bom_file.write_bytes(b"\xef\xbb\xbf" + bom_line.encode("utf-8"))

    bad_utf8 = landing / "orders" / "orders_bad.jsonl"
    bad_utf8.write_bytes(b'{"order_id": "BAD-1", "note": "\xff"}\n')

    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    erasure.erase(lake, request_id)
    assert u2028_file.read_text(encoding="utf-8") == u2028_line
    # BOM file parsed cleanly, so customer 999999 was scrubbed rather than deleted.
    assert '"order_id": "BOM-1"' in bom_file.read_text(encoding="utf-8-sig")
    assert "[erased]" in bom_file.read_text(encoding="utf-8-sig")
    # Invalid UTF-8 unrelated file did not crash erasure or get rewritten.
    assert bad_utf8.read_bytes() == b'{"order_id": "BAD-1", "note": "\xff"}\n'


def test_replace_uses_unique_tmp_and_cleans_up_on_error(tmp_path, monkeypatch):
    target = tmp_path / "data.jsonl"
    target.write_text("original\n", encoding="utf-8")

    def boom(self, _dst):
        raise OSError("disk full")

    monkeypatch.setattr(Path, "replace", boom)
    with pytest.raises(OSError, match="disk full"):
        erasure._replace(target, "updated\n")
    assert target.read_text(encoding="utf-8") == "original\n"
    assert list(tmp_path.glob("*.tmp")) == []


def test_body_redacted_is_checked_and_scrubbed(lake):
    lake.sql(
        "INSERT INTO ${catalog}.silver.support_tickets VALUES "
        f"('RAVI-RED', {Asha.relative_id}, 'SOUTH', 'clean body', 'redacted leak {Asha.old_email}', "
        "CURRENT_TIMESTAMP())"
    )
    subject = erasure.find_identifiers(lake, Asha.customer_id)
    erasure._publish_keys(lake, subject)
    assert erasure.count_traces(lake, "silver.support_tickets", subject) >= 2
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    erasure.erase(lake, request_id)
    row = lake.sql("SELECT body, body_redacted FROM ${catalog}.silver.support_tickets WHERE ticket_id = 'RAVI-RED'")[0]
    assert row["body"] == "clean body"
    assert row["body_redacted"] == "redacted leak [erased]"


def test_process_does_not_log_exception_message_pii(lake, caplog):
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)

    def fail(_eng, _rid):
        raise RuntimeError("[DELTA_V2_ERR] leaked secret@example.com")

    with caplog.at_level(logging.ERROR):
        assert erasure.process(lake, "'APPROVED'", fail) == {request_id: "FAILED"}
    assert "RuntimeError" in caplog.text
    assert "DELTA_V2_ERR" in caplog.text
    assert "secret@example.com" not in caplog.text


def test_timestamp_preserves_microseconds():
    ts = timestamp(datetime(2026, 12, 25, 10, 20, 30, 123456, tzinfo=UTC))
    assert "123456" in ts
