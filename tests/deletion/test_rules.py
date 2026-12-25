"""When a request may run, and when it is late."""

import json
import os
from datetime import UTC, date, datetime, timedelta

import pytest

from lakegov import deletion_requests, erasure, retention
from lakegov.identity import Subject, phone_key
from tests.conftest import GOVERNANCE, Asha


def test_legal_hold_blocks_erasure_until_it_ends(lake):
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    deletion_requests.set_hold(lake, request_id, (lake.now().date()).isoformat())
    assert erasure.erase_all(lake)[request_id].startswith("WAITING")
    assert erasure.find_identifiers(lake, Asha.customer_id).emails
    lake.advance(1)
    assert erasure.erase_all(lake)[request_id] == "DONE"


def test_inactive_people_get_48_hours_notice(lake):
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id, "RETENTION_TEAM", "INACTIVITY")
    with pytest.raises(deletion_requests.ErasureBlocked, match="48 hours"):
        erasure.erase(lake, request_id)
    deletion_requests.record_notice(lake, request_id)
    lake.advance(1.9)
    with pytest.raises(deletion_requests.ErasureBlocked, match="48 hours"):
        erasure.erase(lake, request_id)
    lake.advance(0.2)
    erasure.erase(lake, request_id)


def test_requests_older_than_60_days_raise_an_alert(lake):
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    lake.advance(59.9)
    assert deletion_requests.overdue(lake) == []
    lake.advance(0.2)
    late = deletion_requests.overdue(lake)
    assert [r["request_id"] for r in late] == [request_id]
    assert (late[0]["due_date"] - lake.now().date()).days in (29, 30)


def test_shared_phone_needs_a_person_to_decide(lake):
    lake.sql(
        f"UPDATE ${{catalog}}.silver.customers SET phone = '+91 98123 45670' WHERE customer_id = {Asha.relative_id}"
    )
    with pytest.raises(deletion_requests.ErasureBlocked, match="shared with another customer"):
        erasure.erase(lake, deletion_requests.request_erasure(lake, Asha.customer_id))
    assert lake.sql(f"SELECT 1 AS x FROM ${{catalog}}.silver.customers WHERE customer_id = {Asha.customer_id}")


def test_unknown_or_malformed_request(lake):
    with pytest.raises(LookupError):
        erasure.erase(lake, "DR-000000000000")
    with pytest.raises(ValueError, match="Malformed"):
        erasure.erase(lake, "x' OR '1'='1")


SUBJECT = Subject(42, frozenset({"a.b@example.com"}), frozenset({"9812345670"}))


@pytest.mark.parametrize(
    ("payload", "outcome"),
    [
        ({"customer_id": 42}, "delete"),
        ({"customer_id": "42"}, "delete"),
        ({"customer_id": 421}, "keep"),
        ({"customer_email": "A.B@Example.com"}, "delete"),
        ({"buyer": " a.b@example.com "}, "delete"),
        ({"contact": "+91 98123-45670"}, "delete"),
        ({"phone": 9812345670}, "delete"),
        ({"amount": 981234567.0}, "keep"),
        ({"items": [{"note": "for a.b@example.com"}]}, "scrub"),
        ({"customer_email": "xa.b@example.com"}, "keep"),
        ({"customer_email": "a.b@example.community"}, "keep"),
        ({"body": "write to a.b@example.com."}, "scrub"),
        ({"body": "call 98 12 34 56 70 now"}, "scrub"),
        ({"body": "ref 19812345670123"}, "keep"),
    ],
)
def test_which_records_belong_to_a_person(payload, outcome):
    text = json.dumps(payload)
    after = SUBJECT.triage(text)
    actual = "delete" if after is None else "keep" if after == text else "scrub"
    assert actual == outcome
    if after:
        assert json.loads(after).keys() == payload.keys()


@pytest.mark.parametrize(
    ("line", "deleted"),
    [
        ('{"customer_id": 42, "bro', True),
        ("junk a.b@example.com", True),
        ('{"customer_id": 421, "bro', False),
    ],
)
def test_broken_lines_are_erased_too(line, deleted):
    assert (SUBJECT.triage(line) is None) is deleted


def test_retention_removes_only_what_has_expired(lake):
    assert not any(retention.apply_retention(lake, GOVERNANCE).values())
    lake.advance(31)
    removed = retention.apply_retention(lake, GOVERNANCE)
    assert removed["quarantine.rejected_records"] > 0 and removed["landing files"] > 0
    assert removed["bronze.orders_raw"] == 0
    assert not list(lake.volume("landing", "files").glob("*/*.jsonl"))


def test_a_legal_hold_pauses_retention(lake, monkeypatch):
    # Delete a row before applying the hold so pre-delete version 0 would expire if VACUUM ran.
    lake.sql("DELETE FROM ${catalog}.quarantine.rejected_records WHERE record_id IS NOT NULL")
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    deletion_requests.set_hold(lake, request_id, "2099-01-01")
    lake.advance(31)
    vacuums: list[str] = []
    monkeypatch.setattr(retention, "vacuum", lambda _eng, table: vacuums.append(table))
    assert retention.apply_retention(lake, GOVERNANCE) == {}
    assert vacuums == []
    assert lake.sql("SELECT COUNT(*) AS n FROM ${catalog}.quarantine.rejected_records VERSION AS OF 1")[0]["n"] > 0


def test_request_erasure_validates_inputs_and_blocks_duplicates(lake):
    for bad_id in (0, -5, True):
        with pytest.raises(ValueError, match="positive integer"):
            deletion_requests.request_erasure(lake, bad_id)
    for bad_requester in ("", "   "):
        with pytest.raises(ValueError, match="requester"):
            deletion_requests.request_erasure(lake, Asha.customer_id, requester=bad_requester)
    first = deletion_requests.request_erasure(lake, Asha.customer_id)
    with pytest.raises(deletion_requests.ErasureBlocked, match=first):
        deletion_requests.request_erasure(lake, Asha.customer_id)
    erasure.erase(lake, first)
    with pytest.raises(deletion_requests.ErasureBlocked, match="ERASED"):
        deletion_requests.request_erasure(lake, Asha.customer_id)


def test_record_notice_and_set_hold_guards(lake):
    with pytest.raises(LookupError):
        deletion_requests.record_notice(lake, "DR-000000000000")
    with pytest.raises(LookupError):
        deletion_requests.set_hold(lake, "DR-000000000000", "2099-01-01")

    req_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    with pytest.raises(deletion_requests.ErasureBlocked, match="APPROVED"):
        deletion_requests.record_notice(lake, req_id)

    deletion_requests.set_hold(lake, req_id, "2026-12-26T01:00:00+05:30")
    assert deletion_requests.get_request(lake, req_id)["hold_until"] == date(2026, 12, 25)
    for blank in ("", "   "):
        with pytest.raises(ValueError):
            deletion_requests.set_hold(lake, req_id, blank)
    assert deletion_requests.get_request(lake, req_id)["hold_until"] == date(2026, 12, 25)
    deletion_requests.set_hold(lake, req_id, None)
    assert deletion_requests.get_request(lake, req_id)["hold_until"] is None

    erasure.erase(lake, req_id)
    lake.advance(8)
    assert erasure.verify(lake, req_id) is True
    with pytest.raises(deletion_requests.ErasureBlocked, match="VERIFIED"):
        deletion_requests.set_hold(lake, req_id, "2099-01-01")


def test_shared_identifier_checks_bronze_landing_padding_and_dual_requests(lake):
    # Padded shared email in silver.customers blocks erasure.
    lake.sql(
        f"UPDATE ${{catalog}}.silver.customers SET email = '  {Asha.old_email.upper()}  ' "
        f"WHERE customer_id = {Asha.relative_id}"
    )
    req_asha = deletion_requests.request_erasure(lake, Asha.customer_id)
    with pytest.raises(deletion_requests.ErasureBlocked, match="shared with another customer"):
        erasure.erase(lake, req_asha)

    # Restore silver; shared email only in bronze.customers_raw still blocks.
    lake.sql(
        f"UPDATE ${{catalog}}.silver.customers SET email = 'ravi.other@example.com' "
        f"WHERE customer_id = {Asha.relative_id}"
    )
    lake.view(
        "share_b",
        "record_id STRING, payload STRING, source_file STRING, ingested_at TIMESTAMP",
        [
            (
                "share-b",
                json.dumps({"customer_id": Asha.relative_id, "email": Asha.old_email}),
                "customers/s.jsonl",
                lake.now(),
            )
        ],
    )
    lake.sql("INSERT INTO ${catalog}.bronze.customers_raw SELECT * FROM share_b")
    with pytest.raises(deletion_requests.ErasureBlocked, match="shared with another customer"):
        erasure.erase(lake, req_asha)

    # Clear bronze; shared email only in landing/customers still blocks.
    lake.sql("DELETE FROM ${catalog}.bronze.customers_raw WHERE record_id = 'share-b'")
    landing_share = lake.volume("landing", "files") / "customers" / "customers_share.jsonl"
    landing_share.write_text(
        json.dumps({"customer_id": Asha.relative_id, "email": Asha.old_email}) + "\n", encoding="utf-8"
    )
    with pytest.raises(deletion_requests.ErasureBlocked, match="shared with another customer"):
        erasure.erase(lake, req_asha)

    # If the other customer is held, erasure stays blocked.
    req_ravi = deletion_requests.request_erasure(lake, Asha.relative_id)
    deletion_requests.set_hold(lake, req_ravi, "2099-01-01")
    with pytest.raises(deletion_requests.ErasureBlocked, match="shared with another customer"):
        erasure.erase(lake, req_asha)

    # Once both requests are unheld APPROVED, they do not deadlock each other.
    deletion_requests.set_hold(lake, req_ravi, None)
    assert erasure.erase_all(lake) == {req_asha: "DONE", req_ravi: "DONE"}


def test_erasing_one_of_two_sharers_keeps_the_identifiers_of_the_other(lake):
    lake.sql(
        f"UPDATE ${{catalog}}.silver.customers SET email = '{Asha.old_email}' WHERE customer_id = {Asha.relative_id}"
    )
    first = deletion_requests.request_erasure(lake, Asha.customer_id)
    other = deletion_requests.request_erasure(lake, Asha.relative_id)
    before = erasure.find_identifiers(lake, Asha.relative_id)

    erasure.erase(lake, first)

    saved = erasure.load_subject(lake, other)
    assert Asha.old_email in saved.emails
    assert before.emails <= saved.emails and before.phones <= saved.phones
    assert deletion_requests.get_request(lake, other)["status"] == "APPROVED"


def test_ten_digit_customer_id_does_not_collide_with_phone(lake):
    subject = Subject(int(Asha.phone), frozenset(), frozenset())
    erasure._publish_keys(lake, subject)
    erasure._refuse_shared_identifiers(lake, subject)


@pytest.mark.parametrize(
    "phone_text",
    [
        "00919812345670",
        "98123/45670",
        "98123\u201345670",
        "98123\u201445670",
        "98123\u200b45670",
        "(+91)-98123-45670",
        "091-9812345670",
    ],
)
def test_subject_phone_formats_match_and_scrub(phone_text):
    assert phone_key(phone_text) == "9812345670"
    assert SUBJECT.is_mentioned(f"Call {phone_text} now")
    assert SUBJECT.scrub(f"Call {phone_text} now") == "Call [erased] now"


@pytest.mark.parametrize(
    "not_phone",
    ["+1-981-234-5670", "+44 9812345670", "1700000000123", "2026122510"],
)
def test_phone_key_rejects_foreign_and_non_phone_digits(not_phone):
    assert phone_key(not_phone) is None


def test_subject_email_lookahead_and_nested_ownership_and_utf8():
    assert SUBJECT.scrub("Write to a.b@example.com.in please") == "Write to a.b@example.com.in please"
    assert SUBJECT.scrub("Write to a.b@example.com.") == "Write to [erased]."
    # Third-party ticket whose body is solely subject's phone is scrubbed, not deleted.
    ticket = json.dumps({"customer_id": 999, "body": "9812345670"})
    assert json.loads(SUBJECT.triage(ticket)) == {"customer_id": 999, "body": "[erased]"}
    # Nested object ownership deletes the record.
    nested = json.dumps({"customer_id": 999, "meta": {"email": "a.b@example.com"}})
    assert SUBJECT.triage(nested) is None
    # Dict keys containing PII are scrubbed, and non-ASCII text stays literal UTF-8.
    keyed = json.dumps({"customer_id": 999, "a.b@example.com": "café"}, ensure_ascii=False)
    after = SUBJECT.triage(keyed)
    assert after is not None and "\\u00e9" not in after
    assert json.loads(after) == {"customer_id": 999, "[erased]": "café"}


def test_retention_validation_orphans_tmp_and_path_traversal(lake, tmp_path):
    bad_dir = tmp_path / "bad_rules"
    bad_dir.mkdir()
    (bad_dir / "retention.yml").write_text("landing_files: 0\ntables: {}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="landing_files"):
        retention.apply_retention(lake, bad_dir)
    (bad_dir / "retention.yml").write_text(
        "landing_files: 30\ntables:\n  evil.table: {column: ts, days: 10}\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="unknown table"):
        retention.apply_retention(lake, bad_dir)

    landing = lake.volume("landing", "files")
    orphan = landing / "orders" / "orphan.jsonl"
    orphan.write_text("{}\n", encoding="utf-8")
    stale_tmp = landing / "orders" / "stale.tmp"
    stale_tmp.write_text("old", encoding="utf-8")
    active_tmp = landing / "orders" / "active.tmp"
    active_tmp.write_text("new", encoding="utf-8")
    old_ts = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(orphan, (old_ts, old_ts))
    os.utime(stale_tmp, (old_ts, old_ts))

    outside = lake.root / "outside.txt"
    outside.write_text("keep", encoding="utf-8")
    lake.sql(
        "INSERT INTO ${catalog}.governance.ingestion_log "
        "VALUES ('../../outside.txt', 'orders', 0, 0, 'OK', true, TIMESTAMP '2020-01-01 00:00:00')"
    )

    removed = retention.apply_retention(lake, GOVERNANCE)
    assert removed["landing files"] == 2
    assert not orphan.exists()
    assert not stale_tmp.exists()
    assert active_tmp.exists()
    assert outside.exists()


def test_work_files_of_finished_requests_do_not_stay_behind(lake):
    """A run can die after a request is VERIFIED and before its file of emails and phones is removed."""
    done, waiting = (deletion_requests.request_erasure(lake, i) for i in (Asha.customer_id, Asha.relative_id))
    for request_id in (done, waiting):
        erasure._save_subject(lake, request_id, Subject(1, frozenset({"a@example.com"}), frozenset()))
    erasure.update_request(lake, done, "status = 'VERIFIED'")
    retention.apply_retention(lake, GOVERNANCE)
    assert not erasure._work_file(lake, done).exists()
    assert erasure._work_file(lake, waiting).exists()


def test_deeply_nested_payload_is_judged_as_text():
    subject = Subject(1, frozenset({"asha.probe@example.com"}), frozenset())
    deep = '{"a":' * 3000 + '"%s"' + "}" * 3000
    assert subject.triage(deep % "asha.probe@example.com") is None
    assert subject.triage(deep % "someone@example.com") == deep % "someone@example.com"
