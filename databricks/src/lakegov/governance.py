"""Deploys tags, functions, policies and grants, and generates the SQL that follows from the labels."""

from __future__ import annotations

import logging
import re
from pathlib import Path

import yaml

from lakegov.engine import Engine

log = logging.getLogger(__name__)

LEVELS = ("public", "internal", "confidential", "restricted")
ALLOWED_KEYS = frozenset({"level", "pii", "geo_scope"})
ALLOWED_GEO_SCOPES = frozenset({"region"})
IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]*$")
TABLE_RE = re.compile(r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")
ALREADY_EXISTS_RE = re.compile(r"\[(?:[A-Z0-9_.]*ALREADY_EXISTS)\]")
SQL_TOKEN_RE = re.compile(
    r"""'(?:\\.|''|[^'\\])*' | "(?:""|[^"])*" | `(?:``|[^`])*` | --[^\n]* | /\*.*?\*/ | [^'"`;/-]+ | .""",
    re.DOTALL | re.VERBOSE,
)
TAG_HELP = {
    "sensitivity": "How far a column may travel. See docs/policy.md",
    "pii": "Kind of personal data in the column",
    "geo_scope": "Column that row filters use to limit people to a region",
}
Labels = dict[str, dict[str, dict[str, str]]]


def load_labels(folder: Path) -> Labels:
    raw = yaml.safe_load((folder / "labels.yml").read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or not isinstance(raw.get("tables"), dict):
        raise ValueError("labels.yml must define a top-level 'tables' mapping")
    labels: Labels = raw["tables"]
    for table, columns in labels.items():
        if not isinstance(table, str) or not TABLE_RE.fullmatch(table):
            raise ValueError(f"{table!r}: table name must match schema.table with [a-z0-9_]")
        if not isinstance(columns, dict):
            raise ValueError(f"{table}: columns must be a mapping")
        for column, label in columns.items():
            if not isinstance(column, str) or not IDENTIFIER_RE.fullmatch(column):
                raise ValueError(f"{table}.{column!r}: column name must match [a-z][a-z0-9_]*")
            if problem := _label_problem(label):
                raise ValueError(f"{table}.{column}{problem}")
    return labels


def _label_problem(label: object) -> str | None:
    """Names and values end up in SQL, so anything unexpected is refused."""
    if not isinstance(label, dict):
        return ": label must be a mapping"
    if unknown := set(label) - ALLOWED_KEYS:
        return f": unknown label keys: {', '.join(sorted(unknown))}"
    for key, value in label.items():
        if not isinstance(value, str) or not IDENTIFIER_RE.fullmatch(value):
            return f".{key}: value {value!r} must match [a-z][a-z0-9_]*"
    if label.get("level") not in LEVELS:
        return f": level must be one of {', '.join(LEVELS)}"
    if "pii" in label and label["level"] != "restricted":
        return ": personal data must be labelled restricted"
    if "pii" in label and label["pii"] not in ALLOWED_PII:
        return f": unknown pii kind {label['pii']!r}"
    if "geo_scope" in label and label["geo_scope"] not in ALLOWED_GEO_SCOPES:
        return f": geo_scope must be one of {', '.join(sorted(ALLOWED_GEO_SCOPES))}"
    return None


def tags_of(label: dict[str, str]) -> dict[str, str]:
    return {("sensitivity" if key == "level" else key): value for key, value in label.items()}


def render_tags(labels: Labels) -> str:
    lines = ["-- Generated from labels.yml by `lakegov render-tags`. Do not edit.", ""]
    everything = [tags_of(label) for columns in labels.values() for label in columns.values()]
    for tag, text in TAG_HELP.items():
        distinct = sorted({t[tag] for t in everything if tag in t})
        if not distinct:
            continue
        values = ", ".join(f"'{v}'" for v in distinct)
        lines.append(f"CREATE GOVERNED TAG {tag} DESCRIPTION '{text}' VALUES ({values});")
    for table, columns in labels.items():
        lines.append("")
        for column, label in columns.items():
            tags = ", ".join(f"'{k}' = '{v}'" for k, v in tags_of(label).items())
            lines.append(f"ALTER TABLE ${{catalog}}.{table} ALTER COLUMN {column} SET TAGS ({tags});")
    return "\n".join(lines) + "\n"


# For workspaces where governed tags are not available. The functions here check the caller themselves,
# because a mask attached to a column has no EXCEPT clause and would hide the data from everyone.
MANUAL_MASKS = {
    "name": "clear_or_hidden",
    "address": "clear_or_hidden",
    "free_text": "clear_or_hidden",
    "raw_payload": "clear_or_hidden",
    "email": "clear_or_tail:4",
    "phone": "clear_or_tail:2",
    "birth_date": "clear_or_no_date",
}
ALLOWED_PII = frozenset(MANUAL_MASKS) | {"identifier"}


def render_attachments(labels: Labels) -> str:
    lines = [
        "-- Generated from labels.yml by `lakegov render-tags`. Do not edit.",
        "-- Used instead of 05_policies.sql when governed tags are not available.",
    ]
    for table, columns in labels.items():
        name = f"${{catalog}}.{table}"
        lines.append("")
        for column, label in columns.items():
            if "geo_scope" in label:
                if label["geo_scope"] not in ALLOWED_GEO_SCOPES:
                    raise ValueError(f"{table}.{column}: unsupported geo_scope {label['geo_scope']!r}")
                lines.append(f"ALTER TABLE {name} SET ROW FILTER ${{catalog}}.governance.south_only ON ({column});")
            if "pii" in label:
                if label["pii"] not in ALLOWED_PII:
                    raise ValueError(f"{table}.{column}: unknown pii kind {label['pii']!r}")
                if label["pii"] in MANUAL_MASKS:
                    function, _, keep = MANUAL_MASKS[label["pii"]].partition(":")
                    using = f" USING COLUMNS ({keep})" if keep else ""
                    mask = f"SET MASK ${{catalog}}.governance.{function}{using}"
                    lines.append(f"ALTER TABLE {name} ALTER COLUMN {column} {mask};")
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).rstrip() + "\n"


def generated_files(folder: Path) -> dict[Path, str]:
    labels = load_labels(folder)
    return {
        folder / "03_tags.sql": render_tags(labels),
        folder / "fallback" / "05_attach.sql": render_attachments(labels),
    }


def _split_sql(text: str) -> list[str]:
    """Split SQL into statements. A semicolon inside quotes or a comment does not end one."""
    parts = [""]
    for token in SQL_TOKEN_RE.findall(text):
        if token == ";":
            parts.append("")
        elif token.startswith("/*"):
            parts[-1] += " "
        elif not token.startswith("--"):
            parts[-1] += token
    return [part.strip() for part in parts if part.strip()]


def statements(path: Path) -> list[str]:
    return _split_sql(path.read_text(encoding="utf-8"))


def _is_already_exists(error: Exception) -> bool:
    code = getattr(error, "error_class", None) or getattr(error, "code", None)
    if isinstance(code, str) and code:
        return code.endswith("ALREADY_EXISTS")
    return bool(ALREADY_EXISTS_RE.search(str(error)))


def deploy(engine: Engine, folder: Path, mode: str = "abac") -> None:
    """Run the governance files in an order that never leaves a readable table unprotected."""
    if mode not in ("abac", "manual"):
        raise ValueError(f"mode must be abac or manual, not {mode}")
    shared = ["01_schemas.sql", "02_tables.sql", "03_tags.sql", "04_functions.sql"]
    chosen = {
        "abac": ["05_policies.sql"],
        "manual": ["fallback/04_functions.sql", "fallback/05_attach.sql"],
    }
    for name in [*shared, *chosen[mode], "06_grants.sql"]:
        for statement in statements(folder / name):
            governed = statement.upper().startswith("CREATE GOVERNED TAG")
            if governed and mode == "manual":
                continue
            try:
                engine.sql(statement)
            except Exception as error:
                # There is no IF NOT EXISTS for governed tags, and a second deployment must succeed.
                if governed and _is_already_exists(error):
                    log.debug("Skipping existing governed tag statement: %s", statement.split(" DESCRIPTION", 1)[0])
                    continue
                raise


def label_drift(engine: Engine, folder: Path) -> list[str]:
    """Differences between labels.yml and live column tags.

    Live policy, mask, filter, and grant drift checks are left as a Databricks follow-up because the
    local stand-in exposes only information_schema.columns and information_schema.column_tags.
    """
    expected = {
        (table, column): tags_of(label)
        for table, columns in load_labels(folder).items()
        for column, label in columns.items()
    }
    live: dict[tuple[str, str], dict[str, str]] = {
        (f"{r['table_schema']}.{r['table_name']}", r["column_name"]): {}
        for r in engine.sql(
            "SELECT table_schema, table_name, column_name FROM ${catalog}.information_schema.columns "
            "WHERE table_schema <> 'information_schema'"
        )
    }
    for r in engine.sql(
        "SELECT schema_name, table_name, column_name, tag_name, tag_value "
        "FROM ${catalog}.information_schema.column_tags"
    ):
        if r["tag_name"] in TAG_HELP:
            live.setdefault((f"{r['schema_name']}.{r['table_name']}", r["column_name"]), {})[r["tag_name"]] = r[
                "tag_value"
            ]
    problems = [f"{t}.{c}: not in labels.yml" for t, c in live.keys() - expected.keys()]
    problems += [f"{t}.{c}: in labels.yml but not in the catalog" for t, c in expected.keys() - live.keys()]
    problems += [
        f"{t}.{c}: expected {expected[t, c]}, found {live[t, c]}"
        for t, c in expected.keys() & live.keys()
        if expected[t, c] != live[t, c]
    ]
    return sorted(problems)
