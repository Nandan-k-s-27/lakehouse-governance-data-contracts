"""Removes copies that have passed the age in retention.yml."""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import yaml

from lakegov.engine import Engine
from lakegov.erasure import ALL_TABLES, vacuum

log = logging.getLogger(__name__)
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TMP_MAX_AGE = timedelta(days=1)


def _validate_rules(rules: object) -> tuple[int, dict[str, dict[str, object]]]:
    if not isinstance(rules, dict):
        raise ValueError("retention.yml must be a mapping")
    landing_days = rules.get("landing_files")
    if isinstance(landing_days, bool) or not isinstance(landing_days, int) or landing_days <= 0:
        raise ValueError("retention.yml: landing_files must be a positive integer")
    tables = rules.get("tables")
    if not isinstance(tables, dict):
        raise ValueError("retention.yml: tables must be a mapping")
    allowed = set(ALL_TABLES)
    for table, rule in tables.items():
        if table not in allowed:
            raise ValueError(f"retention.yml: unknown table {table!r}")
        if not isinstance(rule, dict):
            raise ValueError(f"retention.yml: rule for {table!r} must be a mapping")
        column = rule.get("column")
        days = rule.get("days")
        if not isinstance(column, str) or not _IDENTIFIER.fullmatch(column):
            raise ValueError(f"retention.yml: invalid column {column!r} for {table!r}")
        if isinstance(days, bool) or not isinstance(days, int) or days <= 0:
            raise ValueError(f"retention.yml: days for {table!r} must be a positive integer")
    return landing_days, tables


def _has_active_holds(engine: Engine) -> bool:
    today = engine.now().date()
    return bool(
        engine.sql(
            "SELECT COUNT(*) AS n FROM ${catalog}.governance.deletion_requests "
            f"WHERE status <> 'VERIFIED' AND hold_until >= DATE '{today}'"
        )[0]["n"]
    )


def _safe_landing_path(landing_root: Path, source_file: str) -> Path | None:
    if not source_file or not isinstance(source_file, str):
        return None
    relative = Path(source_file)
    if relative.is_absolute() or ".." in relative.parts:
        log.warning("Skipping unsafe source_file in ingestion_log")
        return None
    candidate = landing_root / relative
    if candidate.is_symlink() or any(
        parent.is_symlink()
        for parent in candidate.parents
        if parent != landing_root and parent.is_relative_to(landing_root)
    ):
        log.warning("Skipping symlink path in landing volume: %s", candidate.name)
        return None
    try:
        resolved = candidate.resolve(strict=False)
    except OSError:
        return None
    if not resolved.is_relative_to(landing_root):
        log.warning("Skipping out-of-root source_file in ingestion_log")
        return None
    return resolved


def apply_retention(engine: Engine, folder: Path) -> dict[str, int]:
    """Delete expired rows and files, then vacuum. Returns what was removed per place."""
    raw_rules = yaml.safe_load((folder / "retention.yml").read_text(encoding="utf-8"))
    landing_days, tables = _validate_rules(raw_rules)
    today = engine.now().date()
    removed: dict[str, int] = {}
    # A legal hold means evidence must be kept, and raw rows cannot be sorted by person cheaply. So one
    # active hold pauses all routine deletion, including VACUUM.
    if not _has_active_holds(engine):
        for table, rule in tables.items():
            if _has_active_holds(engine):
                break
            cutoff = f"DATE '{today - timedelta(days=int(rule['days']))}'"
            where = f"FROM ${{catalog}}.{table} WHERE {rule['column']} < {cutoff}"
            removed[table] = engine.sql(f"SELECT COUNT(*) AS n {where}")[0]["n"]
            if removed[table]:
                engine.sql(f"DELETE {where}")
                engine.sql(f"REORG TABLE ${{catalog}}.{table} APPLY (PURGE)")
        if not _has_active_holds(engine):
            removed["landing files"] = _expire_landing(engine, landing_days)
        for table in ALL_TABLES:
            if _has_active_holds(engine):
                break
            vacuum(engine, table)
    return removed


def _expire_landing(engine: Engine, days: int) -> int:
    landing_dir = engine.volume("landing", "files")
    if not landing_dir.exists():
        return 0
    landing_root = landing_dir.resolve()
    cutoff = engine.now() - timedelta(days=days)
    cutoff_sql = f"TIMESTAMP '{cutoff.isoformat(sep=' ')}'"
    removed = 0
    for row in engine.sql(
        f"SELECT source_file FROM ${{catalog}}.governance.ingestion_log WHERE ingested_at < {cutoff_sql}"
    ):
        path = _safe_landing_path(landing_root, row["source_file"])
        if path is not None and path.is_file():
            path.unlink()
            removed += 1

    # Expire un-ingested orphan files by mtime (excluding active *.tmp files).
    now = engine.now()
    wall_cutoff = now - timedelta(days=days)
    tmp_cutoff = now - _TMP_MAX_AGE
    candidates: dict[str, Path] = {}
    for path in sorted(landing_dir.glob("*/*")):
        if path.is_symlink() or path.parent.is_symlink() or not path.is_file():
            continue
        if not path.resolve(strict=False).is_relative_to(landing_root):
            continue
        try:
            mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
        except OSError:
            continue
        if path.suffix == ".tmp":
            if mtime < tmp_cutoff:
                path.unlink(missing_ok=True)
                removed += 1
            continue
        if mtime < wall_cutoff:
            candidates[path.relative_to(landing_dir).as_posix()] = path
    if candidates:
        engine.view("orphan_candidates", "source_file STRING", [(name,) for name in candidates])
        tracked = {
            r["source_file"]
            for r in engine.sql(
                "SELECT source_file FROM ${catalog}.governance.ingestion_log "
                "WHERE source_file IN (SELECT source_file FROM orphan_candidates)"
            )
        }
        for name, path in candidates.items():
            if name not in tracked and path.exists():
                path.unlink(missing_ok=True)
                removed += 1

    work_dir = engine.volume("governance", "erasure_work")
    if work_dir.exists() and not work_dir.is_symlink():
        work_root = work_dir.resolve()
        for tmp in work_dir.glob("*.tmp"):
            if tmp.is_symlink() or not tmp.is_file():
                continue
            if not tmp.resolve(strict=False).is_relative_to(work_root):
                continue
            try:
                if datetime.fromtimestamp(tmp.stat().st_mtime, tz=UTC) < tmp_cutoff:
                    tmp.unlink(missing_ok=True)
            except OSError:
                continue
    return removed
