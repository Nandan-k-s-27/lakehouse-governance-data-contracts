"""Removes copies that have passed the age in retention.yml."""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import yaml

from lakegov.deletion_requests import has_active_holds
from lakegov.engine import Engine, timestamp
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
    if not has_active_holds(engine):
        for table, rule in tables.items():
            if has_active_holds(engine):
                break
            cutoff = f"DATE '{today - timedelta(days=int(rule['days']))}'"
            where = f"FROM ${{catalog}}.{table} WHERE {rule['column']} < {cutoff}"
            removed[table] = engine.sql(f"SELECT COUNT(*) AS n {where}")[0]["n"]
            if removed[table]:
                engine.sql(f"DELETE {where}")
                engine.sql(f"REORG TABLE ${{catalog}}.{table} APPLY (PURGE)")
        if not has_active_holds(engine):
            removed["landing files"] = _expire_landing(engine, landing_days)
        for table in ALL_TABLES:
            if has_active_holds(engine):
                break
            vacuum(engine, table)
    return removed


def _expire_landing(engine: Engine, days: int) -> int:
    landing = engine.volume("landing", "files")
    removed = 0
    if landing.exists():
        cutoff = engine.now() - timedelta(days=days)
        removed = _expire_loaded(engine, landing.resolve(), cutoff) + _expire_never_loaded(engine, landing, cutoff)
    _clean_work_files(engine)
    return removed


def _expire_loaded(engine: Engine, landing_root: Path, cutoff: datetime) -> int:
    """Loaded files go by the day they were loaded. Erasure rewrites files, which changes their own date."""
    removed = 0
    for row in engine.sql(
        f"SELECT source_file FROM ${{catalog}}.governance.ingestion_log WHERE ingested_at < {timestamp(cutoff)}"
    ):
        path = _safe_landing_path(landing_root, row["source_file"])
        if path is not None and path.is_file():
            path.unlink()
            removed += 1
    return removed


def _expire_never_loaded(engine: Engine, landing: Path, cutoff: datetime) -> int:
    """Files that no run has loaded, and temporary files of a run that died."""
    removed, candidates = 0, {}
    for path in _plain_files(landing, "*/*"):
        if path.suffix == ".tmp":
            removed += _remove_if_older(path, engine.now() - _TMP_MAX_AGE)
        elif _modified(path) < cutoff:
            candidates[path.relative_to(landing).as_posix()] = path
    if not candidates:
        return removed
    engine.view("orphan_candidates", "source_file STRING", [(name,) for name in candidates])
    loaded = {
        r["source_file"]
        for r in engine.sql(
            "SELECT source_file FROM ${catalog}.governance.ingestion_log "
            "WHERE source_file IN (SELECT source_file FROM orphan_candidates)"
        )
    }
    for name in candidates.keys() - loaded:
        candidates[name].unlink(missing_ok=True)
        removed += 1
    return removed


def _clean_work_files(engine: Engine) -> None:
    """Work files hold emails and phones, so none may outlive its request, even if a run died before removing it."""
    folder = engine.volume("governance", "erasure_work")
    if not folder.exists() or folder.is_symlink():
        return
    for path in _plain_files(folder, "*.tmp"):
        _remove_if_older(path, engine.now() - _TMP_MAX_AGE)
    finished = engine.sql("SELECT request_id FROM ${catalog}.governance.deletion_requests WHERE status = 'VERIFIED'")
    names = {f"{r['request_id']}.json" for r in finished}
    for path in _plain_files(folder, "*.json"):
        if path.name in names:
            path.unlink(missing_ok=True)


def _plain_files(folder: Path, pattern: str) -> list[Path]:
    """Matching files, without anything that a symlink could point outside the folder."""
    root = folder.resolve()
    return [
        path
        for path in sorted(folder.glob(pattern))
        if not path.is_symlink()
        and not path.parent.is_symlink()
        and path.is_file()
        and path.resolve(strict=False).is_relative_to(root)
    ]


def _modified(path: Path) -> datetime:
    return datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)


def _remove_if_older(path: Path, limit: datetime) -> bool:
    if _modified(path) >= limit:
        return False
    path.unlink(missing_ok=True)
    return True
