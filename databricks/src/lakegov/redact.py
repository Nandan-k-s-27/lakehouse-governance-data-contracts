"""Replaces phone numbers, emails and Indian id numbers in free text.

Only pattern recognizers are used. Names are left in place: finding them needs a language model that
misses and invents too many, so body_redacted is still labelled confidential and is not anonymous.
"""

from __future__ import annotations

from functools import cache

ENTITIES = {
    "EMAIL_ADDRESS": "<EMAIL>",
    "PHONE_NUMBER": "<PHONE>",
    "IN_PAN": "<ID>",
    "IN_AADHAAR": "<ID>",
    "CREDIT_CARD": "<CARD>",
}
MIN_SCORE = 0.4  # what Presidio gives a well-formed phone number with no word like "call" near it


@cache
def _recognizers() -> list:
    # Imported on first use: loading Presidio takes seconds, and most commands do not need it.
    from presidio_analyzer.predefined_recognizers import (
        CreditCardRecognizer,
        EmailRecognizer,
        InAadhaarRecognizer,
        InPanRecognizer,
        PhoneRecognizer,
    )
    from tldextract import TLDExtract

    # The stock recognizer downloads a list of domain endings on first use. The list that ships with the
    # package is enough, and jobs should not depend on a site being reachable.
    domains = TLDExtract(suffix_list_urls=(), cache_dir=None)

    class OfflineEmailRecognizer(EmailRecognizer):
        def validate_result(self, pattern_text: str) -> bool:
            return domains(pattern_text).fqdn != ""

    return [
        OfflineEmailRecognizer(),
        PhoneRecognizer(supported_regions=("IN",)),
        InPanRecognizer(),
        InAadhaarRecognizer(),
        CreditCardRecognizer(),
    ]


def redact(text: str | None) -> str | None:
    if not text:
        return text
    hits = []
    for recognizer in _recognizers():
        results = recognizer.analyze(text, recognizer.supported_entities, None) or []
        hits += [r for r in results if r.score >= MIN_SCORE and r.entity_type in ENTITIES]
    # Longest match first, so a phone number inside a longer hit does not split it.
    hits.sort(key=lambda r: (r.start - r.end, r.start))
    kept: list = []
    for hit in hits:
        if all(hit.end <= k.start or hit.start >= k.end for k in kept):
            kept.append(hit)
    for hit in sorted(kept, key=lambda r: r.start, reverse=True):
        text = text[: hit.start] + ENTITIES[hit.entity_type] + text[hit.end :]
    return text
