"""Checks records against an Open Data Contract Standard file.

CI compares two versions of the contract. This module catches the other failure: a partner who changes
the API without telling anyone.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def _is_timestamp(value: Any) -> bool:
    try:
        return isinstance(value, str) and datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _is_date(value: Any) -> bool:
    try:
        return isinstance(value, str) and bool(date.fromisoformat(value))
    except ValueError:
        return False


TYPES: dict[str, Callable[[Any], bool]] = {
    "string": lambda v: isinstance(v, str),
    "number": _is_number,
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "boolean": lambda v: isinstance(v, bool),
    "timestamp": _is_timestamp,
    "date": _is_date,
}
OPTIONS: dict[str, Callable[[Any, Any], bool]] = {
    "minimum": lambda v, limit: v >= limit,
    "maximum": lambda v, limit: v <= limit,
    "minLength": lambda v, limit: len(v) >= limit,
    "maxLength": lambda v, limit: len(v) <= limit,
    "pattern": lambda v, limit: re.fullmatch(limit, v) is not None,
}
UNITS = {"m": "minutes", "h": "hours", "d": "days"}


class ContractError(ValueError):
    """The contract itself cannot be enforced."""


@dataclass(frozen=True)
class Contract:
    version: str
    properties: list[dict[str, Any]]
    freshness: timedelta | None = None
    freshness_column: str | None = None
    unique: list[str] = field(default_factory=list)

    @classmethod
    def load(cls, path: Path, table: str = "orders") -> Contract:
        document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        schema = next((s for s in document["schema"] if s["name"] == table), None)
        if schema is None:
            raise ContractError(f"{path} has no schema called {table}")
        for prop in schema["properties"]:
            # A rule this module does not know would otherwise be skipped without anyone noticing.
            if prop["logicalType"] not in TYPES:
                raise ContractError(f"{prop['name']}: type {prop['logicalType']} is not enforced")
            if unknown := set(prop.get("logicalTypeOptions", {})) - set(OPTIONS):
                raise ContractError(f"{prop['name']}: options {sorted(unknown)} are not enforced")
        freshness = next((s for s in document.get("slaProperties", []) if s["property"] == "freshness"), None)
        return cls(
            version=document["version"],
            properties=schema["properties"],
            freshness=timedelta(**{UNITS[freshness["unit"]]: freshness["value"]}) if freshness else None,
            freshness_column=freshness["element"].split(".")[-1] if freshness else None,
            unique=[p["name"] for p in schema["properties"] if p.get("unique")],
        )

    def violations(self, record: Any) -> list[str]:
        """Reasons to reject a record. They name columns and never repeat values, which may be personal."""
        if not isinstance(record, dict):
            return ["record is not a JSON object"]
        found = []
        for prop in self.properties:
            name, value = prop["name"], record.get(prop["name"])
            if value is None:
                if prop.get("required"):
                    found.append(f"{name}: required")
            elif not TYPES[prop["logicalType"]](value):
                found.append(f"{name}: not a {prop['logicalType']}")
            else:
                options = prop.get("logicalTypeOptions", {})
                found += [f"{name}: breaks {o}" for o, limit in options.items() if not OPTIONS[o](value, limit)]
        return found

    def is_fresh(self, records: list[dict[str, Any]], received_at: datetime) -> bool | None:
        """Whether the newest accepted record is recent enough. None when there is nothing to judge."""
        if not self.freshness or not records:
            return None
        newest = max(datetime.fromisoformat(r[self.freshness_column]) for r in records)
        return received_at - newest <= self.freshness
