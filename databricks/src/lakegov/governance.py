"""Deploys tags, functions, policies and grants, and generates the SQL that follows from the labels."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

from lakegov.engine import Engine

LEVELS = ("public", "internal", "confidential", "restricted")
TAG_HELP = {
    "sensitivity": "How far a column may travel. See docs/policy.md",
    "pii": "Kind of personal data in the column",
    "geo_scope": "Column that row filters use to limit people to a region",
}
Labels = dict[str, dict[str, dict[str, str]]]


def load_labels(folder: Path) -> Labels:
    labels = yaml.safe_load((folder / "labels.yml").read_text(encoding="utf-8"))["tables"]
    for table, columns in labels.items():
        for column, label in columns.items():
            if label.get("level") not in LEVELS:
                raise ValueError(f"{table}.{column}: level must be one of {', '.join(LEVELS)}")
            if "pii" in label and label["level"] != "restricted":
                raise ValueError(f"{table}.{column}: personal data must be labelled restricted")
    return labels


def tags_of(label: dict[str, str]) -> dict[str, str]:
    return {("sensitivity" if key == "level" else key): value for key, value in label.items()}


def render_tags(labels: Labels) -> str:
    lines = ["-- Generated from labels.yml by `lakegov render-tags`. Do not edit.", ""]
    everything = [tags_of(label) for columns in labels.values() for label in columns.values()]
    for tag, text in TAG_HELP.items():
        values = ", ".join(f"'{v}'" for v in sorted({t[tag] for t in everything if tag in t}))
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


def render_attachments(labels: Labels) -> str:
    lines = [
        "-- Generated from labels.yml by `lakegov render-tags`. Do not edit.",
        "-- Used instead of 05_policies.sql when governed tags are not available.",
    ]
    for table, columns in labels.items():
        name = f"${{catalog}}.{table}"
        lines.append("")
        for column, label in columns.items():
            if label.get("geo_scope") == "region":
                lines.append(f"ALTER TABLE {name} SET ROW FILTER ${{catalog}}.governance.south_only ON ({column});")
            if label.get("pii") in MANUAL_MASKS:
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


def statements(path: Path) -> list[str]:
    text = "\n".join(
        line for line in path.read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("--")
    )
    return [part.strip() for part in re.split(r";[ \t]*(?:\n|$)", text) if part.strip()]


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
            governed = statement.startswith("CREATE GOVERNED TAG")
            if governed and mode == "manual":
                continue
            try:
                engine.sql(statement)
            except Exception as error:
                # There is no IF NOT EXISTS for governed tags, and a second deployment must succeed.
                if not (governed and "ALREADY_EXISTS" in str(error)):
                    raise


def label_drift(engine: Engine, folder: Path) -> list[str]:
    """Differences between labels.yml and the live catalog. An empty list means every column is labelled."""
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
            live[(f"{r['schema_name']}.{r['table_name']}", r["column_name"])][r["tag_name"]] = r["tag_value"]
    problems = [f"{t}.{c}: not in labels.yml" for t, c in live.keys() - expected.keys()]
    problems += [f"{t}.{c}: in labels.yml but not in the catalog" for t, c in expected.keys() - live.keys()]
    problems += [
        f"{t}.{c}: expected {expected[t, c]}, found {live[t, c]}"
        for t, c in expected.keys() & live.keys()
        if expected[t, c] != live[t, c]
    ]
    return sorted(problems)
