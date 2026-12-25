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
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

# These checks must be at least as strict as Spark's CAST. A value that passes here and fails there would stop every
# later run of the pipeline, because Bronze keeps the row.
TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$")
MAX_OFFSET = timedelta(hours=18)
BIGINT_MAX = 2**63 - 1
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DECIMAL_TYPE_RE = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$", re.IGNORECASE)
MAX_FUTURE_SKEW = timedelta(minutes=5)


def _is_number(value: Any) -> bool:
    if isinstance(value, float):
        return math.isfinite(value)
    return isinstance(value, int) and not isinstance(value, bool)


def _is_integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and -BIGINT_MAX - 1 <= value <= BIGINT_MAX


def _is_timestamp(value: Any) -> bool:
    if not isinstance(value, str) or not TIMESTAMP_RE.fullmatch(value):
        return False
    try:
        offset = datetime.fromisoformat(value).utcoffset()
    except ValueError:
        return False
    return offset is not None and abs(offset) <= MAX_OFFSET


def _is_date(value: Any) -> bool:
    if not isinstance(value, str) or not DATE_RE.fullmatch(value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _decimal_scale_ok(value: int | float, precision: int, scale: int) -> bool:
    try:
        parsed = Decimal(str(value))
    except InvalidOperation:
        return False
    exponent = parsed.as_tuple().exponent
    if not isinstance(exponent, int) or exponent < -scale:
        return False
    return abs(parsed) < Decimal(10) ** (precision - scale)


TYPES: dict[str, Callable[[Any], bool]] = {
    "string": lambda v: isinstance(v, str),
    "number": _is_number,
    "integer": _is_integer,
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


def _validate_property(prop: Any) -> None:
    if not isinstance(prop, dict):
        raise ContractError("each property must be a mapping")
    name = prop.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ContractError("property must have a non-empty string name")
    logical_type = prop.get("logicalType")
    # A rule this module does not know would otherwise be skipped without anyone noticing.
    if logical_type not in TYPES:
        raise ContractError(f"{name}: type {logical_type} is not enforced")
    if "logicalTypeOptions" in prop:
        options = prop["logicalTypeOptions"]
        if not isinstance(options, dict):
            raise ContractError(f"{name}: logicalTypeOptions must be a mapping")
        if unknown := set(options) - set(OPTIONS):
            raise ContractError(f"{name}: options {sorted(unknown)} are not enforced")
        _validate_options(name, logical_type, options)
    if (physical := prop.get("physicalType")) is not None:
        if not isinstance(physical, str):
            raise ContractError(f"{name}: physicalType must be a string")
        if match := DECIMAL_TYPE_RE.fullmatch(physical.strip()):
            precision, scale = int(match.group(1)), int(match.group(2))
            if precision <= 0 or scale < 0 or scale > precision:
                raise ContractError(f"{name}: invalid decimal precision/scale {physical!r}")


def _validate_options(name: str, logical_type: str, options: dict[str, Any]) -> None:
    for option, limit in options.items():
        if option in ("minimum", "maximum"):
            if logical_type not in ("number", "integer") or not _is_number(limit):
                raise ContractError(f"{name}: option {option} requires a finite number on numeric fields")
        elif option in ("minLength", "maxLength"):
            if logical_type != "string" or not isinstance(limit, int) or isinstance(limit, bool) or limit < 0:
                raise ContractError(f"{name}: option {option} requires a non-negative integer on string fields")
        elif option == "pattern":
            if logical_type != "string" or not isinstance(limit, str):
                raise ContractError(f"{name}: option pattern requires a string regex on string fields")
            try:
                re.compile(limit)
            except re.error as exc:
                raise ContractError(f"{name}: invalid regex pattern: {exc}") from exc
    if "minimum" in options and "maximum" in options and options["minimum"] > options["maximum"]:
        raise ContractError(f"{name}: minimum exceeds maximum")
    if "minLength" in options and "maxLength" in options and options["minLength"] > options["maxLength"]:
        raise ContractError(f"{name}: minLength exceeds maxLength")


def _parse_freshness(document: dict[str, Any], properties: list[dict[str, Any]]) -> tuple[timedelta | None, str | None]:
    sla_props = document.get("slaProperties", [])
    if not isinstance(sla_props, list):
        raise ContractError("slaProperties must be a list")
    freshness = next((s for s in sla_props if isinstance(s, dict) and s.get("property") == "freshness"), None)
    if freshness is None:
        return None, None
    unit = freshness.get("unit")
    if unit not in UNITS:
        raise ContractError(f"freshness unit {unit!r} is not supported")
    value = freshness.get("value")
    if not _is_number(value) or value < 0:
        raise ContractError("freshness value must be a non-negative finite number")
    element = freshness.get("element")
    if not isinstance(element, str) or not element.strip():
        raise ContractError("freshness element must be a non-empty string")
    column = element.split(".")[-1]
    prop_map = {p["name"]: p for p in properties}
    if column not in prop_map:
        raise ContractError(f"freshness element {column!r} is not in schema")
    if prop_map[column]["logicalType"] != "timestamp":
        raise ContractError(f"freshness element {column!r} must have logicalType timestamp")
    return timedelta(**{UNITS[unit]: value}), column


@dataclass(frozen=True)
class Contract:
    version: str
    properties: list[dict[str, Any]]
    freshness: timedelta | None = None
    freshness_column: str | None = None
    unique: list[str] = field(default_factory=list)

    @classmethod
    def load(cls, path: Path, table: str = "orders") -> Contract:
        try:
            document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            raise ContractError(f"{path}: invalid YAML: {exc}") from exc
        if not isinstance(document, dict):
            raise ContractError(f"{path}: contract document must be a mapping")
        version = document.get("version")
        if not isinstance(version, str) or not version.strip():
            raise ContractError(f"{path}: version must be a non-empty string")
        schemas = document.get("schema")
        if not isinstance(schemas, list):
            raise ContractError(f"{path}: schema must be a list")
        schema = next((s for s in schemas if isinstance(s, dict) and s.get("name") == table), None)
        if schema is None:
            raise ContractError(f"{path} has no schema called {table}")
        properties = schema.get("properties")
        if not isinstance(properties, list):
            raise ContractError(f"{path}: schema {table} properties must be a list")
        for prop in properties:
            _validate_property(prop)
        freshness, freshness_column = _parse_freshness(document, properties)
        return cls(
            version=version,
            properties=properties,
            freshness=freshness,
            freshness_column=freshness_column,
            unique=[p["name"] for p in properties if p.get("unique")],
        )

    def violations(self, record: Any) -> list[str]:
        """Reasons to reject a record. They name columns and never repeat values, which may be personal."""
        if not isinstance(record, dict):
            return ["record is not a JSON object"]
        found = []
        for prop in self.properties:
            name, value = prop["name"], record.get(prop["name"])
            logical_type = prop["logicalType"]
            if value is None:
                if prop.get("required"):
                    found.append(f"{name}: required")
            elif not TYPES[logical_type](value):
                found.append(f"{name}: not a {logical_type}")
            elif logical_type == "string" and prop.get("required") and not value.strip():
                found.append(f"{name}: blank")
            else:
                options = prop.get("logicalTypeOptions", {})
                found += [f"{name}: breaks {o}" for o, limit in options.items() if not OPTIONS[o](value, limit)]
                physical = prop.get("physicalType")
                if (
                    logical_type == "number"
                    and isinstance(physical, str)
                    and (match := DECIMAL_TYPE_RE.fullmatch(physical.strip()))
                    and not _decimal_scale_ok(value, int(match.group(1)), int(match.group(2)))
                ):
                    found.append(f"{name}: breaks decimal precision/scale")
        return found

    def is_fresh(self, moments: list[datetime], received_at: datetime) -> bool | None:
        """Whether the newest of these event times is recent enough. None when there is nothing to judge."""
        if not self.freshness or not moments:
            return None
        # A date in the far future would otherwise hide a feed that has stopped.
        plausible = [m for m in moments if m <= received_at + MAX_FUTURE_SKEW]
        return bool(plausible) and received_at - max(plausible) <= self.freshness
