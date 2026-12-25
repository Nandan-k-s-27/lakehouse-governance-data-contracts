"""When a request may run, and when it is late."""

import json

import pytest

from lakegov import erasure, retention
from lakegov.erasure import Subject
from tests.conftest import GOVERNANCE, Asha


def test_legal_hold_blocks_erasure_until_it_ends(lake):
    request_id = erasure.request_erasure(lake, Asha.customer_id)
    erasure.set_hold(lake, request_id, (lake.now().date()).isoformat())
    assert erasure.erase_all(lake)[request_id].startswith("WAITING")
    assert erasure.find_identifiers(lake, Asha.customer_id).emails
    lake.advance(1)
    assert erasure.erase_all(lake)[request_id] == "DONE"


def test_inactive_people_get_48_hours_notice(lake):
    request_id = erasure.request_erasure(lake, Asha.customer_id, "RETENTION_TEAM", "INACTIVITY")
    with pytest.raises(erasure.ErasureBlocked, match="48 hours"):
        erasure.erase(lake, request_id)
    erasure.record_notice(lake, request_id)
    lake.advance(1.9)
    with pytest.raises(erasure.ErasureBlocked, match="48 hours"):
        erasure.erase(lake, request_id)
    lake.advance(0.2)
    erasure.erase(lake, request_id)


def test_requests_older_than_60_days_raise_an_alert(lake):
    request_id = erasure.request_erasure(lake, Asha.customer_id)
    lake.advance(59.9)
    assert erasure.overdue(lake) == []
    lake.advance(0.2)
    late = erasure.overdue(lake)
    assert [r["request_id"] for r in late] == [request_id]
    assert (late[0]["due_date"] - lake.now().date()).days in (29, 30)


def test_shared_phone_needs_a_person_to_decide(lake):
    lake.sql(
        f"UPDATE ${{catalog}}.silver.customers SET phone = '+91 98123 45670' WHERE customer_id = {Asha.relative_id}"
    )
    with pytest.raises(erasure.ErasureBlocked, match="shared with another customer"):
        erasure.erase(lake, erasure.request_erasure(lake, Asha.customer_id))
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


def test_a_legal_hold_pauses_retention(lake):
    request_id = erasure.request_erasure(lake, Asha.customer_id)
    lake.advance(31)
    erasure.set_hold(lake, request_id, "2099-01-01")
    assert retention.apply_retention(lake, GOVERNANCE) == {}
    assert lake.sql("SELECT COUNT(*) AS n FROM ${catalog}.quarantine.rejected_records")[0]["n"] > 0
