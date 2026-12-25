"""Measures the controls and writes docs/results.md. Takes one to three minutes, mostly loading the language model.

uv run python scripts/measure.py
"""

from __future__ import annotations

import platform
import statistics
import sys
import tempfile
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT)]

from lakegov import deletion_requests, erasure, governance  # noqa: E402
from local_uc.__main__ import GOVERNANCE, build  # noqa: E402
from local_uc.lake import Lake  # noqa: E402
from local_uc.scanner import scan  # noqa: E402

QUERY = "SELECT city, COUNT(*) AS n, MAX(phone) AS p FROM ${catalog}.silver.customers GROUP BY city"
RUNS = 7


def median_ms(action) -> float:
    action()  # the first run fills the file cache
    times = []
    for _ in range(RUNS):
        start = time.perf_counter()
        action()
        times.append((time.perf_counter() - start) * 1000)
    return statistics.median(times)


def redaction(lake: Lake, planted: list[dict]) -> dict[str, tuple[int, int]]:
    rows = lake.sql("SELECT ticket_id, body_redacted FROM ${catalog}.silver.support_tickets")
    redacted = {r["ticket_id"]: r["body_redacted"] for r in rows}
    score: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for item in planted:
        key = f"{item['kind']}, {item['style']}"
        score[key][1] += 1
        score[key][0] += item["text"] not in redacted[item["ticket_id"]]
    return {k: (v[0], v[1]) for k, v in sorted(score.items(), key=lambda x: ("hard" in x[0], x[0]))}


def main() -> None:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        lake, world = build(Path(folder) / "lake", customers=150, orders=300, tickets=250)
        report = scan(lake, governance.load_labels(GOVERNANCE))
        styles = redaction(lake, world.planted)
        masked = median_ms(lambda: lake.sql_as("south_analyst", QUERY))
        clear = median_ms(lambda: lake.sql(QUERY))
        audit = (ROOT / "queries" / "audit.sql").read_text(encoding="utf-8")
        audited = median_ms(lambda: lake.sql(audit))
        start = time.perf_counter()
        request_id = deletion_requests.request_erasure(lake, sorted(world.customers)[10])
        erasure.erase(lake, request_id)
        erased = time.perf_counter() - start
        lake.advance(7.1)
        start = time.perf_counter()
        if not erasure.verify(lake, request_id):
            raise SystemExit("The erasure could not be verified")
        verified = time.perf_counter() - start

    common = [v for k, v in styles.items() if "hard" not in k]
    every = list(styles.values())
    lucky = [f"`{c}` (called {report.guessed[c]})" for c in report.found if c not in report.right_kind]

    def share(pairs: list[tuple[int, int]]) -> str:
        done, total = sum(p[0] for p in pairs), sum(p[1] for p in pairs)
        return f"{done} of {total} ({done / total:.0%})" if total else "0 of 0 (n/a)"

    def listing(columns: list[str]) -> str:
        return ", ".join(f"`{c}`" for c in columns) or "none"

    text = f"""# Results

Written by `scripts/measure.py` on {datetime.now(UTC).date()}, on the local stand-in ({platform.system()}, Python \
{platform.python_version()}). Data is synthetic. Timings show the shape of the work and say nothing about Databricks.

| Measure | Value |
|---|---|
| Personal columns found by the scanner | {len(report.found)} of {len(report.truth)} (recall {report.recall:.0%}) |
| Of those, recognised as the right kind | {len(report.right_kind)} of {len(report.found)} |
| Columns it flagged wrongly | {len(report.wrong)} of {len(report.guessed)} flagged (precision {report.precision:.0%}) |
| Planted phone numbers and emails redacted, common formats | {share(common)} |
| Planted phone numbers and emails redacted, all formats | {share(every)} |
| Query time with policies / without (median of {RUNS}) | {masked:.0f} ms / {clear:.0f} ms |
| "Who read this table last week?" (median of {RUNS}) | {audited:.0f} ms |
| Work to erase one person from every layer | {erased:.0f} s |
| Work to verify every old version | {verified:.0f} s |
| Earliest time from request to complete evidence | 7 days, set by `delta.deletedFileRetentionDuration` |

## What the scanner got wrong

It looked at values in {report.scanned} columns and never saw the labels.

- **Missed:** {listing(report.missed)}.
- **Found for the wrong reason:** {", ".join(lucky) or "none"}.
- **Flagged wrongly:** {listing(report.wrong)}.

This is why the hand-written labels decide what gets a policy, and the scanner only gives a second opinion.

## Redaction by format

| Format | Redacted |
|---|---|
"""
    text += "\n".join(f"| {name} | {share([score])} |" for name, score in styles.items())
    text += """

Formats marked *hard* are ones that pattern matching is expected to miss. Because some get through, `body_redacted` is
labelled confidential and is still covered by the region filter.
"""
    (ROOT / "docs" / "results.md").write_text(text, encoding="utf-8", newline="\n")
    print(text)


if __name__ == "__main__":
    main()
