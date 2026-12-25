"""The small surface the jobs need from a lakehouse, so the same code runs on Databricks and locally."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

Row = dict[str, Any]
ERROR_CODE_RE = re.compile(r"\[([A-Z][A-Z0-9_.]+)\]")
CATALOG_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_catalog(catalog: str) -> str:
    if not isinstance(catalog, str) or not CATALOG_RE.fullmatch(catalog):
        raise ValueError(f"Invalid catalog name: {catalog!r}")
    return catalog


def timestamp(moment: datetime) -> str:
    """A moment as a SQL literal."""
    return f"TIMESTAMP '{moment.isoformat(sep=' ')}'"


def error_code(error: Exception) -> str | None:
    """The code in a message such as `[DELTA_VERSION_NOT_FOUND] ...`. Safe to log, unlike the message."""
    match = ERROR_CODE_RE.search(str(error))
    return match.group(1) if match else None


class Engine(Protocol):
    catalog: str

    def sql(self, text: str) -> list[Row]:
        """Run one statement. `${catalog}` is replaced with the catalog name."""

    def view(self, name: str, schema: str, rows: list[tuple]) -> None:
        """Expose rows held in memory as a temporary view. Nothing is written to storage."""

    def volume(self, schema: str, name: str) -> Path: ...

    def now(self) -> datetime: ...


def _aware(value: Any) -> Any:
    # Classic PySpark returns timestamps without a zone, in the driver OS local time (assuming driver TZ == JVM TZ).
    # Caveat: Arrow-backed or UTC-naive timestamps shift by the OS offset if driver TZ is not UTC.
    return value.astimezone(UTC) if isinstance(value, datetime) else value


class SparkEngine:
    """Databricks serverless or any Spark session with Unity Catalog."""

    def __init__(self, spark: Any, catalog: str, volumes: str = "/Volumes") -> None:
        self.spark, self.catalog, self._volumes = spark, validate_catalog(catalog), Path(volumes)
        spark.conf.set("spark.sql.session.timeZone", "UTC")

    def sql(self, text: str) -> list[Row]:
        rows = self.spark.sql(text.replace("${catalog}", self.catalog)).collect()
        return [{k: _aware(v) for k, v in row.asDict().items()} for row in rows]

    def view(self, name: str, schema: str, rows: list[tuple]) -> None:
        self.spark.createDataFrame(rows, schema).createOrReplaceTempView(name)

    def volume(self, schema: str, name: str) -> Path:
        return self._volumes / self.catalog / schema / name

    def now(self) -> datetime:
        return datetime.now(UTC)
