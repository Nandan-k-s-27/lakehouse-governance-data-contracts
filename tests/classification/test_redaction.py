import json
import logging

import pytest

from lakegov import redact as redact_mod
from lakegov.redact import ENTITIES, MIN_SCORE, PHONE_REGIONS, OfflineEmailRecognizer, redact


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Call +91 98765 43210 now", "Call <PHONE> now"),
        ("my number is 9876543210", "my number is <PHONE>"),
        ("reach 098765-43210.", "reach <PHONE>."),
        ("write to asha.rao@example.com please", "write to <EMAIL> please"),
        ("9876543210 or a.b@example.com", "<PHONE> or <EMAIL>"),
        ("PAN is ABCPE1234F", "PAN is <ID>"),
        ("PAN: ABCDE1234F", "PAN: <ID>"),
        ("Code ABCDE1234F", "Code ABCDE1234F"),
        ("Aadhaar 4991 1866 5246", "Aadhaar <ID>"),
        ("Aadhaar 4991-1866-5246", "Aadhaar <ID>"),
        ("Aadhaar 499118665246", "Aadhaar <ID>"),
        ("Aadhaar 4991.1866.5246", "Aadhaar <ID>"),
        ("Aadhaar 4991/1866/5246", "Aadhaar <ID>"),
        ("Aadhaar 4991\u20131866\u20145246", "Aadhaar <ID>"),
        ("Aadhaar 4991\xa01866\xa05246", "Aadhaar <ID>"),
        ("Aadhaar 4991\u200b1866\u200b5246", "Aadhaar <ID>"),
        ("Card 4532 0151 1283 0366", "Card <CARD>"),
        ("mail john.doe\u200b@example.com", "mail <EMAIL>"),
        ("mail john\u200b.doe@example.com", "mail <EMAIL>"),
        ("\ufeff9876543210", "\ufeff<PHONE>"),
        ("98765\u200b43210", "<PHONE>"),
        ("contact asha@example.com_bar", "contact <EMAIL>_bar"),
        ("Order 4412 arrived at 10:30, paid 2500", "Order 4412 arrived at 10:30, paid 2500"),
        ("mail asha at example dot com", "mail asha at example dot com"),
        (
            "call nine eight seven six five four three two one zero",
            "call nine eight seven six five four three two one zero",
        ),
        ("", ""),
        (None, None),
    ],
)
def test_redact(text, expected):
    assert redact(text) == expected


def test_redact_exports():
    assert PHONE_REGIONS == ("IN",)
    assert MIN_SCORE == 0.4
    assert "IN_AADHAAR" in ENTITIES and "CREDIT_CARD" in ENTITIES
    assert OfflineEmailRecognizer().validate_result("asha@example.com")


def test_redact_fails_closed_without_logging_pii(monkeypatch, caplog):
    class BoomRecognizer:
        supported_entities = ["EMAIL_ADDRESS"]

        def analyze(self, *_args, **_kwargs):
            raise RuntimeError("boom 9876543210")

    monkeypatch.setattr(redact_mod, "_recognizers", lambda: [BoomRecognizer()])
    with caplog.at_level(logging.WARNING, logger="lakegov.redact"):
        result = redact("secret 9876543210")
    assert result == redact_mod.REDACTED_BODY
    assert "RuntimeError" in caplog.text
    assert "9876543210" not in caplog.text


def test_broken_setup_is_an_error_and_does_not_blank_every_ticket(monkeypatch):
    def broken():
        raise RuntimeError("cannot build")

    monkeypatch.setattr(redact_mod, "_recognizers", broken)
    with pytest.raises(RuntimeError, match="cannot build"):
        redact("Order 4412 arrived")


def test_redact_fails_closed_on_presidio_timeout_log(monkeypatch, caplog):
    from presidio_analyzer import pattern_recognizer

    class TimedOutRecognizer:
        supported_entities = ["IN_PAN"]

        def analyze(self, *_args, **_kwargs):
            pattern_recognizer.logger.warning("Regex pattern 'PAN' timed out after 60 seconds, skipping.")
            return []

    if not any(isinstance(h, redact_mod._TimeoutFlagHandler) for h in pattern_recognizer.logger.handlers):
        pattern_recognizer.logger.addHandler(redact_mod._TimeoutFlagHandler())
    monkeypatch.setattr(redact_mod, "_recognizers", lambda: [TimedOutRecognizer()])
    with caplog.at_level(logging.WARNING, logger="lakegov.redact"):
        assert redact("PAN ABCPE1234F") == redact_mod.REDACTED_BODY
    assert "regex timeout" in caplog.text
    assert "ABCPE1234F" not in caplog.text


def test_planted_contacts_are_redacted_in_silver(lake):
    """Common ways of writing a number must all be caught. The hard ones are measured, not promised."""
    planted = json.loads((lake.root / "planted.json").read_text(encoding="utf-8"))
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
