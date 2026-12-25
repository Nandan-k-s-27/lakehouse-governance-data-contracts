"""Guesses which columns hold personal data by looking at values, then scores the guesses.

This plays the part of Databricks Data Classification. It never sees the hand-written labels.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from functools import cache

from lakegov.governance import Labels
from lakegov.redact import MIN_SCORE, PHONE_REGIONS
from local_uc.lake import Lake

SAMPLE = 25
KINDS = {
    "PERSON": "name",
    "EMAIL_ADDRESS": "email",
    "PHONE_NUMBER": "phone",
    "DATE_TIME": "birth_date",
    "LOCATION": "address",
}
KIND_IN_LABELS = {"raw_payload": "free_text"}  # contact details inside longer text, either way
SCHEMAS = ("bronze", "quarantine", "silver", "gold")


@dataclass(frozen=True)
class Report:
    truth: dict[str, str]
    guessed: dict[str, str]
    scanned: int

    @property
    def found(self) -> list[str]:
        return sorted(self.truth.keys() & self.guessed.keys())

    @property
    def right_kind(self) -> list[str]:
        return [c for c in self.found if self.guessed[c] == KIND_IN_LABELS.get(self.truth[c], self.truth[c])]

    @property
    def missed(self) -> list[str]:
        return sorted(self.truth.keys() - self.guessed.keys())

    @property
    def wrong(self) -> list[str]:
        return sorted(self.guessed.keys() - self.truth.keys())

    @property
    def precision(self) -> float:
        return len(self.found) / len(self.guessed) if self.guessed else 0.0

    @property
    def recall(self) -> float:
        return len(self.found) / len(self.truth) if self.truth else 0.0


@cache
def _analyzer():
    from presidio_analyzer import AnalyzerEngine, RecognizerRegistry
    from presidio_analyzer.nlp_engine import NlpEngineProvider
    from presidio_analyzer.predefined_recognizers import PhoneRecognizer

    from lakegov.redact import OfflineEmailRecognizer

    nlp = NlpEngineProvider(
        nlp_configuration={
            "nlp_engine_name": "spacy",
            "models": [{"lang_code": "en", "model_name": "en_core_web_sm"}],
        }
    ).create_engine()
    registry = RecognizerRegistry()
    registry.load_predefined_recognizers(nlp_engine=nlp)
    registry.remove_recognizer("EmailRecognizer")
    registry.add_recognizer(OfflineEmailRecognizer())
    registry.remove_recognizer("PhoneRecognizer")
    registry.add_recognizer(PhoneRecognizer(supported_regions=PHONE_REGIONS))
    return AnalyzerEngine(registry=registry, nlp_engine=nlp, supported_languages=["en"])


def classify(values: list[str]) -> str | None:
    """The kind of personal data in most of these values, or free_text if it sits inside longer text."""
    whole, partial = Counter(), Counter()
    for value in values:
        kinds_whole, kinds_partial = set(), set()
        for hit in _analyzer().analyze(value, "en", entities=list(KINDS), score_threshold=MIN_SCORE):
            covers = (hit.end - hit.start) >= 0.7 * len(value)
            (kinds_whole if covers else kinds_partial).add(hit.entity_type)
        whole.update(kinds_whole)
        partial.update(kinds_partial)
    if whole and whole.most_common(1)[0][1] >= 0.5 * len(values):
        return KINDS[whole.most_common(1)[0][0]]
    if any(partial[kind] >= 0.2 * len(values) for kind in ("EMAIL_ADDRESS", "PHONE_NUMBER")):
        return "free_text"
    if partial["LOCATION"] >= 0.5 * len(values):
        return "address"
    return None


def scan(lake: Lake, labels: Labels) -> Report:
    tables = [t for t in labels if t.split(".")[0] in SCHEMAS]
    guessed, scanned = {}, 0
    for table in tables:
        for column in labels[table]:
            scanned += 1
            rows = lake.sql(
                f"SELECT DISTINCT CAST({column} AS STRING) AS value FROM ${{catalog}}.{table} "
                f"WHERE {column} IS NOT NULL ORDER BY value LIMIT {SAMPLE}"
            )
            values = [r["value"] for r in rows]
            if values and (kind := classify(values)):
                guessed[f"{table}.{column}"] = kind
    truth = {f"{t}.{c}": label["pii"] for t in tables for c, label in labels[t].items() if "pii" in label}
    return Report(truth, guessed, scanned)
