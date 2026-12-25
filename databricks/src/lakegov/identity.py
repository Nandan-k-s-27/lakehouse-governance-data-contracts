"""Who a person is in the data: their customer number, every email and every phone, and how to spot them in text.

Nothing here touches a table, so the rules can be read and tested on their own.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from dataclasses import dataclass
from functools import cached_property

ERASED_TEXT = "[erased]"
_PHONE_SEPARATORS = r"[\s.()/\u2013\u2014\u200b\u200c\u200d\ufeff-]*"


def load_json(text: str) -> object:
    """The parsed value, or None. Partner text can also be too deeply nested, or hold an absurdly long number."""
    try:
        return json.loads(text)
    except (ValueError, RecursionError):
        return None


def _decode_json_escapes(text: str) -> str:
    if "\\u" not in text:
        return text

    def replace(match: re.Match[str]) -> str:
        try:
            return json.loads(f'"{match.group(0)}"')
        except json.JSONDecodeError:
            return match.group(0)

    return re.sub(r"(?:\\u[0-9a-fA-F]{4})+", replace, text)


def normalize_id(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        stripped = value.strip()
        if re.fullmatch(r"-?\d+", stripped):
            return int(stripped)
        if re.fullmatch(r"-?\d+\.0+", stripped):
            return int(stripped.split(".", 1)[0])
    return None


def phone_key(text: str) -> str | None:
    stripped = text.strip()
    if not stripped or not re.fullmatch(r"[\d\s.()/+\u2013\u2014\u200b\u200c\u200d\ufeff-]+", stripped):
        return None
    compact = re.sub(r"[\s.()/\u2013\u2014\u200b\u200c\u200d\ufeff-]+", "", stripped)
    match = re.fullmatch(r"(?:\+91|0091|091|91|0)?([6-9]\d{9})", compact)
    return match.group(1) if match else None


@dataclass(frozen=True)
class Subject:
    """Everything that identifies one person, including addresses they no longer use."""

    customer_id: int
    emails: frozenset[str]
    phones: frozenset[str]  # last ten digits

    def __post_init__(self) -> None:
        object.__setattr__(self, "emails", frozenset(cleaned for e in self.emails if (cleaned := e.strip().lower())))
        object.__setattr__(self, "phones", frozenset(p.strip() for p in self.phones if p and p.strip()))

    @cached_property
    def _patterns(self) -> list[re.Pattern]:
        emails = [rf"(?<![\w.+-]){re.escape(e)}(?![A-Za-z0-9-]|\.\w)" for e in sorted(self.emails)]
        prefix = rf"(?:(?:\(\s*(?:\+|00)?91\s*\)|(?:\+|00|0)?91|0){_PHONE_SEPARATORS})?"
        phones = [r"(?<!\d)" + prefix + _PHONE_SEPARATORS.join(p) + r"(?!\d)" for p in sorted(self.phones)]
        return [re.compile(p, re.IGNORECASE) for p in emails + phones]

    def is_mentioned(self, text: str | None) -> bool:
        return any(p.search(text or "") for p in self._patterns)

    def scrub(self, text: str | None) -> str | None:
        if not text:
            return text
        for pattern in self._patterns:
            text = pattern.sub(ERASED_TEXT, text)
        return text

    def owns(self, record: dict) -> bool:
        """True when a whole field is theirs. Checks every field, since quarantined rows have wrong names."""
        if normalize_id(record.get("customer_id")) == self.customer_id:
            return True
        skip_body = record.get("customer_id") is not None
        return any(
            t.strip().lower() in self.emails or phone_key(t) in self.phones
            for t in self._iter_values(record, skip_body=skip_body)
        )

    def _iter_values(self, value: object, *, skip_body: bool = False) -> Iterator[str]:
        if isinstance(value, str):
            yield value
        elif isinstance(value, int) and not isinstance(value, bool):
            # A phone number sent as a JSON number counts as well.
            yield str(value)
        elif isinstance(value, dict):
            for k, v in value.items():
                if skip_body and k == "body":
                    continue
                yield from self._iter_values(v, skip_body=False)
        elif isinstance(value, list):
            for item in value:
                yield from self._iter_values(item, skip_body=False)

    def shares_contact(self, record: dict) -> bool:
        """True when a customer record holds one of the subject's emails or phones."""
        email, phone = record.get("email"), record.get("phone")
        if isinstance(email, str) and email.strip().lower() in self.emails:
            return True
        return isinstance(phone, str | int) and not isinstance(phone, bool) and phone_key(str(phone)) in self.phones

    def triage(self, payload: str) -> str | None:
        """The payload to keep: unchanged, with mentions removed, or None to delete the record."""
        record = load_json(payload)
        if isinstance(record, dict):
            try:
                return self._triage_record(record, payload)
            except RecursionError:
                pass  # nested too deeply to walk, so judge it as text
        decoded = _decode_json_escapes(payload)
        own_id = re.search(rf'"customer_id"\s*:\s*"?\s*{self.customer_id}(?:[^\d]|$)', decoded)
        return None if own_id or self.is_mentioned(decoded) else payload

    def _triage_record(self, record: dict, payload: str) -> str | None:
        if self.owns(record):
            return None
        scrubbed = self._scrub_strings(record)
        if scrubbed == record:
            return payload
        dumped = json.dumps(scrubbed, ensure_ascii=False)
        try:
            dumped.encode("utf-8")
        except UnicodeEncodeError:
            return json.dumps(scrubbed, ensure_ascii=True)
        return dumped

    def _scrub_strings(self, value: object) -> object:
        """Works on parsed values, because replacing text inside raw JSON could make it invalid."""
        if isinstance(value, str):
            return self.scrub(value)
        if isinstance(value, dict):
            return {(self.scrub(k) if isinstance(k, str) else k): self._scrub_strings(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self._scrub_strings(v) for v in value]
        return value
