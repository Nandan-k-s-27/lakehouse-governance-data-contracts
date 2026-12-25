"""Removes copies that have passed the age in retention.yml."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import yaml

from lakegov.engine import Engine
from lakegov.erasure import ALL_TABLES, vacuum


def apply_retention(engine: Engine, folder: Path) -> dict[str, int]:
    """Delete expired rows and files, then vacuum. Returns what was removed per place."""
    rules = yaml.safe_load((folder / "retention.yml").read_text(encoding="utf-8"))
    today = engine.now().date()
    holds = engine.sql(
        "SELECT COUNT(*) AS n FROM ${catalog}.governance.deletion_requests "
        f"WHERE status <> 'VERIFIED' AND hold_until >= DATE '{today}'"
    )[0]["n"]
    removed: dict[str, int] = {}
    # A legal hold means evidence must be kept, and raw rows cannot be sorted by person cheaply. So one
    # active hold pauses all routine deletion.
    if not holds:
        for table, rule in rules["tables"].items():
            cutoff = f"DATE '{today - timedelta(days=rule['days'])}'"
            where = f"FROM ${{catalog}}.{table} WHERE {rule['column']} < {cutoff}"
            removed[table] = engine.sql(f"SELECT COUNT(*) AS n {where}")[0]["n"]
            if removed[table]:
                engine.sql(f"DELETE {where}")
                engine.sql(f"REORG TABLE ${{catalog}}.{table} APPLY (PURGE)")
        removed["landing files"] = _expire_landing(engine, rules["landing_files"])
    for table in ALL_TABLES:
        vacuum(engine, table)
    return removed


def _expire_landing(engine: Engine, days: int) -> int:
    cutoff = engine.now() - timedelta(days=days)
    removed = 0
    for row in engine.sql("SELECT source_file, ingested_at FROM ${catalog}.governance.ingestion_log"):
        path = engine.volume("landing", "files") / row["source_file"]
        if row["ingested_at"] < cutoff and path.exists():
            path.unlink()
            removed += 1
    return removed
