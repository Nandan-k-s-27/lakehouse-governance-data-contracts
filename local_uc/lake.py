"""Runs Databricks SQL on local Delta tables: DuckDB computes, delta-rs stores, sqlglot translates."""

from __future__ import annotations

import json
import re
import uuid
from collections import OrderedDict
from contextlib import nullcontext
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

import duckdb
import pyarrow as pa
import sqlglot
from deltalake import CommitProperties, DeltaTable, write_deltalake
from filelock import FileLock
from sqlglot import exp
from sqlglot.lineage import lineage

from local_uc.policies import NAME, OWNER, LakeError, Policies

USERS = {
    "pipeline": frozenset({OWNER}),
    "south_analyst": frozenset({"south_analysts"}),
    "fraud_investigator": frozenset({"fraud_investigators"}),
    "newcomer": frozenset(),
}
TYPES = {
    "STRING": pa.string(),
    "BIGINT": pa.int64(),
    "INT": pa.int32(),
    "BOOLEAN": pa.bool_(),
    "DATE": pa.date32(),
    "TIMESTAMP": pa.timestamp("us", tz="UTC"),
}
WRITES = (exp.Insert, exp.Delete, exp.Update, exp.Merge)
_CACHE_SIZE = 64


def _uri_to_path(uri: str) -> Path:
    if not uri.startswith("file:"):
        return Path(uri)
    parsed = urlparse(uri)
    if parsed.netloc and parsed.netloc.lower() != "localhost":
        if re.fullmatch(r"[A-Za-z]:", parsed.netloc):
            return Path(url2pathname(f"{parsed.netloc}{parsed.path}"))
        return Path(unquote(f"//{parsed.netloc}{parsed.path}"))
    return Path(url2pathname(parsed.path))


def arrow_schema(text: str) -> pa.Schema:
    """`a STRING, b DECIMAL(12,2)` as an Arrow schema."""
    fields = []
    for part in re.split(r",\s*(?=\w+\s+[A-Za-z])", text.strip()):
        name, kind = part.split(maxsplit=1)
        kind_upper = kind.strip().upper()
        decimal = re.fullmatch(r"DECIMAL\((\d+),\s*(\d+)\)", kind_upper)
        fields.append((name, pa.decimal128(*map(int, decimal.groups())) if decimal else TYPES[kind_upper]))
    return pa.schema(fields)


def sql_type(kind: pa.DataType) -> str:
    if pa.types.is_decimal(kind):
        return f"DECIMAL({kind.precision},{kind.scale})"
    return next(name for name, known in TYPES.items() if known == kind)


class Lake:
    """One catalog in one folder. Commands from separate processes see the same state."""

    def __init__(self, root: Path, catalog: str = "lake", user: str = "pipeline") -> None:
        self.root, self.catalog, self.user = Path(root), catalog, user
        self.root.mkdir(parents=True, exist_ok=True)
        self.policies = Policies()
        self.views: dict[str, pa.Table] = {}
        self.statements: list[str] = []
        self._cache: OrderedDict[tuple[str, int, int, int, int, int], pa.Table] = OrderedDict()
        # Set TimeZone after connect so built-in icu is already registered even offline.
        self._db = duckdb.connect(config={"memory_limit": "1GB", "threads": 2})
        self._db.execute("SET TimeZone = 'UTC'")
        self._state = self.root / "catalog.jsonl"
        self._state_lock = FileLock(f"{self._state}.lock")
        self._state_size = 0
        self._state_sig: tuple[int, int] | None = None
        self._events = self.root / "lineage.jsonl"
        self._clock = self.root / "clock.json"
        self._sync_state()

    def close(self) -> None:
        self._cache.clear()
        self._db.close()

    def __enter__(self) -> Lake:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _sync_state(self, *, _locked: bool = False) -> None:
        if not self._state.exists():
            return
        stat = self._state.stat()
        sig = (stat.st_ino, stat.st_ctime_ns)
        if self._state_sig == sig and self._state_size == stat.st_size:
            return
        with nullcontext() if _locked else self._state_lock:
            if not self._state.exists():
                return
            stat = self._state.stat()
            sig = (stat.st_ino, stat.st_ctime_ns)
            if self._state_sig != sig or stat.st_size < self._state_size:
                self.policies = Policies()
                self._state_size = 0
            elif stat.st_size == self._state_size:
                return
            with self._state.open("rb") as handle:
                handle.seek(self._state_size)
                chunk = handle.read()
                self._state_size = handle.tell()
            self._state_sig = sig
            for line in chunk.decode("utf-8").splitlines():
                if line:
                    self.policies.execute(json.loads(line))

    # ------------------------------------------------------------ the Engine interface

    def sql(self, text: str) -> list[dict[str, Any]]:
        return self.sql_as(self.user, text)

    def view(self, name: str, schema: str, rows: list[tuple]) -> None:
        kinds = arrow_schema(schema)
        columns = list(zip(*rows, strict=True)) if rows else [[] for _ in kinds]
        self.views[name] = pa.Table.from_arrays(
            [pa.array(values, type=f.type) for values, f in zip(columns, kinds, strict=True)], schema=kinds
        )

    def volume(self, schema: str, name: str) -> Path:
        return self.root / "volumes" / schema / name

    def now(self) -> datetime:
        offset = json.loads(self._clock.read_text(encoding="utf-8"))["days"] if self._clock.exists() else 0
        return datetime.now(UTC) + timedelta(days=offset)

    def advance(self, days: float) -> None:
        """Move this lake's clock forward, to see what happens once retention has passed."""
        ahead = self.now() - datetime.now(UTC) + timedelta(days=days)
        self._clock.write_text(json.dumps({"days": ahead / timedelta(days=1)}), encoding="utf-8", newline="\n")

    # ------------------------------------------------------------ statements

    def sql_as(self, user: str, text: str) -> list[dict[str, Any]]:
        sql = text.replace("${catalog}", self.catalog).strip().rstrip(";")
        sql = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--")).strip()
        groups = USERS[user]
        self.statements.append(sql)
        commands = [
            (rf"CREATE\s+(SCHEMA|VOLUME)\s+IF\s+NOT\s+EXISTS\s+{NAME}", lambda: []),
            (
                rf"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+(?P<table>{NAME})\s*\((?P<columns>.*)\)\s*USING\s+DELTA"
                r"\s+TBLPROPERTIES\s*\((?P<properties>.*)\)",
                self._create_table,
            ),
            # Deletion vectors do not exist here: a delete already writes new files without the rows.
            (
                rf"REORG\s+TABLE\s+(?P<table>{NAME})\s+APPLY\s*\(PURGE\)",
                lambda table: self._path(table) and [],
            ),
            (rf"VACUUM\s+(?P<table>{NAME})(?P<dry_run>\s+DRY\s+RUN)?", self._vacuum),
            (rf"DESCRIBE\s+HISTORY\s+(?P<table>{NAME})", self._history),
        ]
        for pattern, handler in commands:
            if match := re.fullmatch(pattern, sql, re.IGNORECASE | re.DOTALL):
                if OWNER not in groups:
                    raise LakeError("INSUFFICIENT_PERMISSIONS", "Only the owner may do this")
                return handler(**match.groupdict())
        if re.match(r"(CREATE|ALTER|DROP|GRANT|REVOKE)\b", sql, re.IGNORECASE):
            if OWNER not in groups:
                raise LakeError("INSUFFICIENT_PERMISSIONS", "Only the owner may do this")
            with self._state_lock:
                self._sync_state(_locked=True)
                if self.policies.execute(sql):
                    self._append(self._state, sql)
                    stat = self._state.stat()
                    self._state_size, self._state_sig = stat.st_size, (stat.st_ino, stat.st_ctime_ns)
                    return []
        self._sync_state()
        return self._run(sqlglot.parse_one(sql, read="databricks"), user, sql)

    def _run(self, tree: exp.Expression, user: str, sql: str) -> list[dict[str, Any]]:
        groups = USERS[user]
        target = None
        if isinstance(tree, WRITES):
            target = tree.this.this if isinstance(tree.this, exp.Schema) else tree.this
        elif not isinstance(tree, exp.Query):
            raise LakeError("PARSE_SYNTAX_ERROR", f"Not understood by the local stand-in: {sql[:80]}")
        names = {cte.alias for cte in tree.find_all(exp.CTE)}
        db, registered, sources = self._db, [], []

        def register(name: str, rows: pa.Table) -> None:
            db.register(name, rows)
            registered.append(name)

        try:
            for number, table in enumerate(list(tree.find_all(exp.Table))):
                if table is target or (not table.db and table.name in names):
                    continue
                if not table.db:
                    if table.name not in self.views:
                        raise LakeError("TABLE_OR_VIEW_NOT_FOUND", table.name)
                    if OWNER not in groups:
                        raise LakeError("INSUFFICIENT_PERMISSIONS", f"Only the owner may read view {table.name}")
                    if table.name not in registered:
                        register(table.name, self.views[table.name])
                    continue
                name = self._full_name(table)
                name_key = name.lower()
                handle = f"__lake_src_{number}"
                if ".information_schema." in name_key or name_key.startswith("system."):
                    if OWNER not in groups:
                        raise LakeError("INSUFFICIENT_PERMISSIONS", f"Only the owner may read {name}")
                    register(handle, self._system_table(name_key))
                    selection = f"SELECT * FROM {handle}"
                else:
                    data, selection = self._guarded(name_key, table, handle, groups)
                    register(handle, data)
                    sources.append(name_key)
                alias = table.alias or table.name
                table.replace(exp.Subquery(this=sqlglot.parse_one(selection, read="duckdb"), alias=alias))
            if target is None:
                rows = db.sql(self._translate(tree)).to_arrow_table().to_pylist()
            else:
                rows = self._write(register, tree, target, groups)
            self._log_lineage(user, sources, self._full_name(target).lower() if target else None, sql)
            return rows
        finally:
            if target is not None:
                db.execute("DROP TABLE IF EXISTS target_rows")
            for name in registered:
                db.unregister(name)

    def _guarded(self, name: str, table: exp.Table, handle: str, groups: frozenset[str]) -> tuple[pa.Table, str]:
        """The table as this caller may see it: grants first, then the row filter and masks."""
        self.policies.require(groups, "SELECT", name)
        version = table.args.get("version")
        if version and self.policies.has_table_policy(name):
            raise LakeError("UNSUPPORTED_FEATURE.TIME_TRAVEL", f"{name} has a table-level filter or mask")
        data = self._load(name, int(version.expression.name) if version else None)
        columns = {f.name: sql_type(f.type) for f in data.schema}
        access = self.policies.access(name, columns, groups)
        if version and access.is_restricted:
            raise LakeError("UNSUPPORTED_FEATURE.TIME_TRAVEL", f"{name} has policies for this caller")
        picked = [f'{access.masks[c].sql("duckdb")} AS "{c}"' if c in access.masks else f'"{c}"' for c in columns]
        where = f" WHERE {access.row_filter.sql('duckdb')}" if access.row_filter is not None else ""
        return data, f"SELECT {', '.join(picked)} FROM {handle}{where}"

    def _write(self, register, tree: exp.Expression, target: exp.Table, groups: frozenset[str]) -> list:
        name = self._full_name(target)
        self.policies.require(groups, "MODIFY", name)
        current = self._load(name)
        if self.policies.access(name, {f.name: sql_type(f.type) for f in current.schema}, groups).is_restricted:
            raise LakeError("INSUFFICIENT_PERMISSIONS", f"Writing to {name} through a policy is not supported here")
        insert = isinstance(tree, exp.Insert)
        db = self._db
        register("current_rows", current.slice(0, 0) if insert else current)
        db.execute("CREATE TEMP TABLE target_rows AS SELECT * FROM current_rows")
        overwrite = insert and bool(tree.args.get("overwrite"))
        if insert:
            tree.set("overwrite", False)
        target.replace(exp.to_table("target_rows", alias=target.alias or None))
        changed = db.execute(self._translate(tree)).fetchone()[0]
        if not changed and not overwrite:
            return []  # Delta makes no commit either when nothing matched
        rows = db.sql("SELECT * FROM target_rows").to_arrow_table().cast(current.schema)
        mode = "append" if insert and not overwrite else "overwrite"
        self._commit(name, rows, mode)
        return []

    def _translate(self, tree: exp.Expression) -> str:
        now = self.now()

        def pin_clock(node: exp.Expression) -> exp.Expression:
            if isinstance(node, exp.CurrentDate):
                return exp.cast(exp.Literal.string(now.date().isoformat()), "DATE")
            if isinstance(node, exp.CurrentTimestamp):
                return exp.cast(exp.Literal.string(now.isoformat()), "TIMESTAMPTZ")
            return node

        return tree.transform(pin_clock).sql("duckdb")

    # ------------------------------------------------------------ storage

    def _full_name(self, table: exp.Table) -> str:
        return ".".join(part for part in (table.catalog or self.catalog, table.db, table.name) if part)

    def _path(self, name: str) -> Path:
        catalog, schema, table = name.split(".")
        path = self.root / "tables" / schema.lower() / table.lower()
        if catalog.lower() != self.catalog.lower() or not (path / "_delta_log").exists():
            raise LakeError("TABLE_OR_VIEW_NOT_FOUND", name)
        return path

    def _read_cached(self, path: Path, version: int) -> pa.Table:
        resolved = path.resolve()
        log_dir = resolved / "_delta_log"
        commit = log_dir / f"{version:020}.json"
        dir_stat = log_dir.stat()
        commit_stat = commit.stat()
        key = (
            str(resolved),
            version,
            dir_stat.st_ino,
            dir_stat.st_ctime_ns,
            commit_stat.st_mtime_ns,
            commit_stat.st_size,
        )
        if key in self._cache:
            self._cache.move_to_end(key)
            return self._cache[key]
        table = DeltaTable(str(resolved), version=version)
        rows = table.to_pyarrow_table(engine="datafusion").cast(pa.schema(table.schema().to_arrow()))
        self._cache[key] = rows
        if len(self._cache) > _CACHE_SIZE:
            self._cache.popitem(last=False)
        return rows

    def _load(self, name: str, version: int | None = None) -> pa.Table:
        path = self._path(name)
        if version is not None and not (path / "_delta_log" / f"{version:020}.json").exists():
            raise LakeError("DELTA_VERSION_NOT_FOUND", f"{name} version {version}")
        table = DeltaTable(str(path), version=version)
        # The cache could answer from memory after VACUUM removed the files, so check they exist.
        for uri in table.file_uris():
            if not _uri_to_path(uri).exists():
                raise LakeError("DELTA_FILE_NOT_FOUND_DETAILED", f"{name} version {table.version()}")
        return self._read_cached(path, table.version())

    def _commit(self, name: str, rows: pa.Table, mode: str) -> None:
        # The simulated time is stored so that VACUUM knows how old a removed file is.
        stamp = CommitProperties(custom_metadata={"lakeClock": self.now().isoformat()})
        write_deltalake(str(self._path(name)), rows, mode=mode, commit_properties=stamp)

    def _create_table(self, table: str, columns: str, properties: str) -> list:
        _, schema, name = table.split(".")
        path = self.root / "tables" / schema / name
        if not (path / "_delta_log").exists():
            settings = dict(re.findall(r"'([^']+)'\s*=\s*'([^']*)'", properties))
            settings.pop("delta.enableDeletionVectors", None)  # delta-rs cannot write them
            DeltaTable.create(str(path), schema=arrow_schema(columns), configuration=settings)
        return []

    def _history(self, table: str) -> list[dict[str, Any]]:
        history = DeltaTable(str(self._path(table))).history()
        return [{"version": h["version"], "operation": h.get("operation")} for h in history]

    def _vacuum(self, table: str, dry_run: str | None) -> list[dict[str, str]]:
        """Remove files that left the table longer ago than its retention setting, by this lake's clock.

        delta-rs has its own vacuum, but it only knows the real clock, so seven days cannot be simulated.
        """
        path = self._path(table)
        current = DeltaTable(str(path))
        retention = current.metadata().configuration.get("delta.deletedFileRetentionDuration", "")
        days = re.search(r"(\d+)\s+days?", retention, re.IGNORECASE)
        if days is None:
            raise LakeError("INVALID_PARAMETER_VALUE", f"Cannot parse retention duration: {retention!r}")
        live = {_uri_to_path(uri).name for uri in current.file_uris()}
        removed_at: dict[str, datetime] = {}
        for entry in sorted((path / "_delta_log").glob("*.json")):
            actions = [json.loads(line) for line in entry.read_text(encoding="utf-8").splitlines() if line]
            commit_info = next((a["commitInfo"] for a in actions if "commitInfo" in a), {})
            stamp = commit_info.get("lakeClock")
            if stamp is not None:
                moment = datetime.fromisoformat(stamp)
            elif (ts_ms := commit_info.get("timestamp")) is not None:
                moment = datetime.fromtimestamp(ts_ms / 1000, UTC)
            else:
                moment = datetime.fromtimestamp(entry.stat().st_mtime, UTC)
            for action in actions:
                if "remove" in action:
                    removed_at[action["remove"]["path"]] = moment
        limit = self.now() - timedelta(days=int(days.group(1)))
        expired = [
            path / name
            for name, moment in removed_at.items()
            if name not in live and moment <= limit and (path / name).exists()
        ]
        if not dry_run:
            for file in expired:
                file.unlink()
            return []
        return [{"path": str(file)} for file in expired]

    # ------------------------------------------------------------ system tables

    def _append(self, path: Path, value: Any) -> None:
        with path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(json.dumps(value) + "\n")

    def _log_lineage(self, user: str, sources: list[str], target: str | None, sql: str) -> None:
        if sources:
            event = {
                "at": self.now().isoformat(),
                "by": user,
                "sources": sorted(set(sources)),
                "target": target,
            }
            self._append(self._events, event | {"sql": sql if target else None})

    def _tables(self) -> dict[str, pa.Schema]:
        found = sorted((self.root / "tables").glob("*/*/_delta_log"))
        names = [f"{self.catalog}.{p.parent.parent.name}.{p.parent.name}" for p in found]
        return {name: pa.schema(DeltaTable(str(self._path(name))).schema().to_arrow()) for name in names}

    def _system_table(self, name: str) -> pa.Table:
        catalog_key = self.catalog.lower()
        builders = {
            f"{catalog_key}.information_schema.columns": self._columns,
            f"{catalog_key}.information_schema.column_tags": self._column_tags,
            "system.access.table_lineage": self._table_lineage,
            "system.access.column_lineage": self._column_lineage,
        }
        key = name.lower()
        if key not in builders:
            raise LakeError("TABLE_OR_VIEW_NOT_FOUND", name)
        schema, rows = builders[key]()
        columns = list(zip(*rows, strict=True)) if rows else [[] for _ in arrow_schema(schema)]
        kinds = arrow_schema(schema)
        arrays = [pa.array(values, type=f.type) for values, f in zip(columns, kinds, strict=True)]
        return pa.Table.from_arrays(arrays, schema=kinds)

    def _columns(self) -> tuple[str, list[tuple]]:
        rows = [(*n.split("."), f.name, sql_type(f.type)) for n, s in self._tables().items() for f in s]
        return (
            "table_catalog STRING, table_schema STRING, table_name STRING, column_name STRING, data_type STRING",
            rows,
        )

    def _column_tags(self) -> tuple[str, list[tuple]]:
        rows = [
            (*table.split("."), column, tag, value)
            for (table, column), tags in self.policies.column_tags.items()
            for tag, value in tags.items()
        ]
        schema = "catalog_name STRING, schema_name STRING, table_name STRING, column_name STRING, "
        return schema + "tag_name STRING, tag_value STRING", rows

    def _lineage_events(self) -> list[dict[str, Any]]:
        if not self._events.exists():
            return []
        return [json.loads(line) for line in self._events.read_text(encoding="utf-8").splitlines()]

    def _table_lineage(self) -> tuple[str, list[tuple]]:
        rows = []
        for event in self._lineage_events():
            at = datetime.fromisoformat(event["at"])
            rows += [(s, event["target"], event["by"], at, at.date(), uuid.uuid4().hex) for s in event["sources"]]
        return (
            "source_table_full_name STRING, target_table_full_name STRING, created_by STRING, "
            "event_time TIMESTAMP, event_date DATE, record_id STRING",
            rows,
        )

    def _column_lineage(self) -> tuple[str, list[tuple]]:
        schemas = self._tables()
        latest = {(e["target"], e["sql"]): e["at"] for e in self._lineage_events() if e["target"]}
        known: dict[tuple[str, str, str, str], date] = {}
        for (target, sql), at in latest.items():
            for edge in _column_edges(sql, target, schemas):
                known[edge] = datetime.fromisoformat(at).date()
        return (
            "source_table_full_name STRING, source_column_name STRING, target_table_full_name STRING, "
            "target_column_name STRING, event_date DATE",
            [(*edge, day) for edge, day in known.items()],
        )


@lru_cache(maxsize=256)
def _edges_of(sql: str, target: str, columns: tuple[str, ...], schema_json: str) -> frozenset[tuple[str, ...]]:
    tree = sqlglot.parse_one(sql, read="databricks")
    if isinstance(tree, exp.Merge):
        query = tree.args["using"].this
    elif isinstance(tree, exp.Insert):
        query = tree.expression
    else:
        return frozenset()
    if not isinstance(query, exp.Query):
        return frozenset()
    positional = isinstance(tree, exp.Insert)
    schema = json.loads(schema_json)
    edges = set()
    for position, output in enumerate(query.named_selects):
        if output == "*":
            continue
        column = columns[position] if positional else output
        root = lineage(output, query.copy(), schema=schema, dialect="databricks")
        for node in root.walk():
            if isinstance(node.expression, exp.Table) and node.expression.db:
                source = ".".join((node.expression.catalog, node.expression.db, node.expression.name))
                edges.add((source, node.name.split(".")[-1].strip("`"), target, column))
    return frozenset(edges)


def _column_edges(sql: str, target: str, schemas: dict[str, pa.Schema]) -> frozenset[tuple[str, ...]]:
    nested: dict[str, Any] = {}
    for name, schema in schemas.items():
        catalog, database, table = name.split(".")
        columns = {f.name: sql_type(f.type) for f in schema}
        nested.setdefault(catalog, {}).setdefault(database, {})[table] = columns
    return _edges_of(sql, target, tuple(schemas[target].names), json.dumps(nested, sort_keys=True))
