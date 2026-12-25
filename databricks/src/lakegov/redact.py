"""Replaces phone numbers, emails and Indian id numbers in free text.

Only pattern recognizers are used. Names are left in place: finding them needs a language model that
misses and invents too many, so body_redacted is still labelled confidential and is not anonymous.
"""

from __future__ import annotations

import logging
import re
import threading
from functools import cache

log = logging.getLogger(__name__)

ENTITIES = {
    "EMAIL_ADDRESS": "<EMAIL>",
    "PHONE_NUMBER": "<PHONE>",
    "IN_PAN": "<ID>",
    "IN_AADHAAR": "<ID>",
    "CREDIT_CARD": "<CARD>",
}
MIN_SCORE = 0.4  # what Presidio gives a well-formed phone number with no word like "call" near it
PHONE_REGIONS = ("IN",)
REDACTED_BODY = "<REDACTED>"

__all__ = ["ENTITIES", "MIN_SCORE", "PHONE_REGIONS", "OfflineEmailRecognizer", "redact"]  # noqa: F822

_ZERO_WIDTH = frozenset("\u00ad\u200b\u200c\u200d\ufeff")
_CHAR_MAP = {"\xa0": " ", "\u2013": "-", "\u2014": "-"}
_DIGIT_GROUP_SEP_RE = re.compile(r"(?<=\d{4})[./](?=\d{4})")
_PAN_CONTEXT_RE = re.compile(r"\b(?:pan|permanent\s+account\s+number)\b", re.IGNORECASE)
_timeout_state = threading.local()


class _TimeoutFlagHandler(logging.Handler):
    """Detects regex timeouts swallowed inside Presidio's PatternRecognizer."""

    def emit(self, record: logging.LogRecord) -> None:
        if getattr(_timeout_state, "active", False) and "timed out" in record.getMessage().lower():
            _timeout_state.timed_out = True


def _normalize(text: str) -> tuple[str, list[int]]:
    """Strip zero-width chars and normalize whitespace/dashes/4-digit separators, keeping original indices."""
    chars: list[str] = []
    positions: list[int] = []
    for idx, ch in enumerate(text):
        if ch in _ZERO_WIDTH:
            continue
        chars.append(_CHAR_MAP.get(ch, ch))
        positions.append(idx)
    normalized = _DIGIT_GROUP_SEP_RE.sub(" ", "".join(chars))
    return normalized, positions


@cache
def _offline_email_recognizer_cls() -> type:
    from presidio_analyzer import Pattern
    from presidio_analyzer.predefined_recognizers import EmailRecognizer
    from tldextract import TLDExtract

    # The stock recognizer downloads a list of domain endings on first use. The list that ships with the
    # package is enough, and jobs should not depend on a site being reachable.
    domains = TLDExtract(suffix_list_urls=(), cache_dir=None)
    # Preserve Unicode/IDN domain labels while avoiding trailing \b so emails followed by '_' still match.
    domain = r"[@][^\W_]+(?:-+[^\W_]+)*(?:\.[^\W_]+(?:-+[^\W_]+)*)+)(?![^\W_]|-)"
    patterns = [
        Pattern(
            p.name,
            re.sub(
                r"\[@\]\\w\+\(\?:-\+\\w\+\)\*\(\?:\\\.\\w\+\(\?:-\+\\w\+\)\*\)\+\)\\b$",
                lambda _: domain,  # a plain string would be read as a template, where \W is an error
                p.regex,
            ),
            p.score,
        )
        for p in EmailRecognizer.PATTERNS
    ]

    class OfflineEmailRecognizer(EmailRecognizer):
        def __init__(self, **kwargs):
            kwargs.setdefault("patterns", patterns)
            super().__init__(**kwargs)

        def validate_result(self, pattern_text: str) -> bool:
            return domains(pattern_text).fqdn != ""

    return OfflineEmailRecognizer


def __getattr__(name: str):
    if name == "OfflineEmailRecognizer":
        return _offline_email_recognizer_cls()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


@cache
def _recognizers() -> list:
    # Imported on first use: loading Presidio takes seconds, and most commands do not need it.
    from presidio_analyzer import pattern_recognizer
    from presidio_analyzer.predefined_recognizers import (
        CreditCardRecognizer,
        InAadhaarRecognizer,
        InPanRecognizer,
        PhoneRecognizer,
    )

    if not any(isinstance(h, _TimeoutFlagHandler) for h in pattern_recognizer.logger.handlers):
        pattern_recognizer.logger.addHandler(_TimeoutFlagHandler())

    return [
        _offline_email_recognizer_cls()(),
        PhoneRecognizer(supported_regions=PHONE_REGIONS),
        InPanRecognizer(),
        InAadhaarRecognizer(),
        CreditCardRecognizer(),
    ]


def redact(text: str | None) -> str | None:
    if not text:
        return text
    norm, positions = _normalize(text)
    if not norm:
        return text
    hits = []
    # Outside the try: a recognizer that cannot be built must stop the job, not blank every ticket.
    recognizers = _recognizers()
    _timeout_state.active = True
    _timeout_state.timed_out = False
    try:
        for recognizer in recognizers:
            results = recognizer.analyze(norm, recognizer.supported_entities, None) or []
            if _timeout_state.timed_out:
                log.warning("Redaction failed closed: regex timeout in %s", type(recognizer).__name__)
                return REDACTED_BODY
            for r in results:
                if r.entity_type not in ENTITIES:
                    continue
                score = r.score
                if (
                    r.entity_type == "IN_PAN"
                    and 0.1 <= score < MIN_SCORE
                    and _PAN_CONTEXT_RE.search(norm[max(0, r.start - 40) : r.start])
                ):
                    score = round(score + 0.35, 2)
                if score >= MIN_SCORE:
                    hits.append(r)
    except Exception as error:
        log.warning("Redaction failed closed: %s", type(error).__name__)
        return REDACTED_BODY
    finally:
        _timeout_state.active = False
        _timeout_state.timed_out = False
    # Longest match first, so a phone number inside a longer hit does not split it.
    hits.sort(key=lambda r: (r.start - r.end, r.start))
    kept: list = []
    for hit in hits:
        if all(hit.end <= k.start or hit.start >= k.end for k in kept):
            kept.append(hit)
    for hit in sorted(kept, key=lambda r: r.start, reverse=True):
        orig_start = positions[hit.start]
        orig_end = positions[hit.end - 1] + 1
        text = text[:orig_start] + ENTITIES[hit.entity_type] + text[orig_end:]
    return text
