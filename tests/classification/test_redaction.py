import json

import pytest

from lakegov.redact import redact


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Call +91 98765 43210 now", "Call <PHONE> now"),
        ("my number is 9876543210", "my number is <PHONE>"),
        ("reach 098765-43210.", "reach <PHONE>."),
        ("write to asha.rao@example.com please", "write to <EMAIL> please"),
        ("9876543210 or a.b@example.com", "<PHONE> or <EMAIL>"),
        ("PAN is ABCPE1234F", "PAN is <ID>"),
        ("Order 4412 arrived at 10:30, paid 2500", "Order 4412 arrived at 10:30, paid 2500"),
        ("", ""),
        (None, None),
    ],
)
def test_redact(text, expected):
    assert redact(text) == expected


def test_planted_contacts_are_redacted_in_silver(lake):
    """Common ways of writing a number must all be caught. The hard ones are measured, not promised."""
    planted = json.loads((lake.root / "planted.json").read_text())
    rows = lake.sql("SELECT ticket_id, body, body_redacted FROM ${catalog}.silver.support_tickets")
    tickets = {r["ticket_id"]: r for r in rows}
    common = [p for p in planted if not p["style"].startswith("hard")]
    assert len(common) >= 20
    assert all(p["text"] in tickets[p["ticket_id"]]["body"] for p in planted)
    leaked = [p["style"] for p in common if p["text"] in tickets[p["ticket_id"]]["body_redacted"]]
    assert leaked == []


def test_analyst_can_read_the_redacted_copy(lake):
    rows = lake.sql_as("south_analyst", "SELECT body_redacted FROM ${catalog}.silver.support_tickets")
    assert any("<PHONE>" in r["body_redacted"] for r in rows)
