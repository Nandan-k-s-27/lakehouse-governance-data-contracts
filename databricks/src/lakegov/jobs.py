"""Command line used by the Databricks jobs. A non-zero exit fails the task, which sends the alert."""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable
from pathlib import Path

from lakegov import deletion_requests, erasure, governance, lock, pipeline, retention
from lakegov.contract import Contract
from lakegov.engine import Engine, SparkEngine, validate_catalog

log = logging.getLogger("lakegov")


def spark_engine(catalog: str) -> Engine:
    from pyspark.sql import SparkSession

    return SparkEngine(SparkSession.builder.getOrCreate(), catalog)


def _governance(args: argparse.Namespace) -> Path:
    return args.root / "databricks" / "governance"


def _contract(args: argparse.Namespace) -> Contract:
    return Contract.load(args.root / "contracts" / "orders.odcs.yaml")


def _check_labels(args: argparse.Namespace, engine: Engine) -> int:
    return _report(governance.label_drift(engine, _governance(args)), "label problems")


def _deploy(args: argparse.Namespace, engine: Engine) -> int:
    governance.deploy(engine, _governance(args), args.mode)
    return _check_labels(args, engine)


def _ingest(args: argparse.Namespace, engine: Engine) -> int:
    results = pipeline.ingest(engine, _contract(args), frozenset(args.replay))
    # Everything is already stored and quarantined; failing here only makes sure someone looks.
    return _report([r.source_file for r in results if r.status == "REJECTED"], "files rejected in full")


def _transform(_: argparse.Namespace, engine: Engine) -> int:
    pipeline.transform(engine)
    return 0


def _check_freshness(args: argparse.Namespace, engine: Engine) -> int:
    late = pipeline.late_feed(engine, _contract(args))
    return _report([late] if late else [], "orders feed is late")


def _request_erasure(args: argparse.Namespace, engine: Engine) -> int:
    print(deletion_requests.request_erasure(engine, args.customer_id, args.requester, args.reason))
    return 0


def _record_notice(args: argparse.Namespace, engine: Engine) -> int:
    deletion_requests.record_notice(engine, args.request_id)
    return 0


def _hold(args: argparse.Namespace, engine: Engine) -> int:
    deletion_requests.set_hold(engine, args.request_id, args.until)
    return 0


def _erase(_: argparse.Namespace, engine: Engine) -> int:
    return _report_requests(engine, erasure.erase_all(engine))


def _verify(_: argparse.Namespace, engine: Engine) -> int:
    return _report_requests(engine, erasure.verify_all(engine))


def _retention(args: argparse.Namespace, engine: Engine) -> int:
    log.info("Removed: %s", retention.apply_retention(engine, _governance(args)) or "nothing, a legal hold is active")
    return 0


COMMANDS: dict[str, Callable[[argparse.Namespace, Engine], int]] = {
    "deploy": _deploy,
    "check-labels": _check_labels,
    "ingest": _ingest,
    "transform": _transform,
    "check-freshness": _check_freshness,
    "request-erasure": _request_erasure,
    "record-notice": _record_notice,
    "hold": _hold,
    "erase": _erase,
    "verify": _verify,
    "retention": _retention,
}
# Commands that move or remove data. The others must work at any time: a legal hold cannot wait for a job.
EXCLUSIVE = frozenset({"ingest", "transform", "erase", "verify", "retention"})


def run(args: argparse.Namespace, engine: Engine) -> int:
    command = COMMANDS[args.command]
    if args.command not in EXCLUSIVE:
        return command(args, engine)
    try:
        with lock.exclusive(engine, args.command):
            return command(args, engine)
    except lock.LakeBusy as busy:
        return _report([str(busy)], "nothing was done")


def _report_requests(engine: Engine, outcome: dict[str, str]) -> int:
    for request_id, result in outcome.items():
        log.info("%s %s", request_id, result)
    late = [f"{r['request_id']} due {r['due_date']}" for r in deletion_requests.overdue(engine)]
    failed = [request_id for request_id, result in outcome.items() if result == "FAILED"]
    return max(_report(failed, "requests failed"), _report(late, "requests older than 60 days"))


def _report(problems: list[str], title: str) -> int:
    for problem in problems:
        log.error("%s: %s", title, problem)
    return 1 if problems else 0


def render(root: Path, check: bool) -> int:
    stale = []
    for path, text in governance.generated_files(root / "databricks" / "governance").items():
        if check:
            current = path.read_text(encoding="utf-8") if path.exists() else ""
            stale += [path.name] if current != text else []
        else:
            path.write_text(text, encoding="utf-8", newline="\n")
    return _report(stale, "out of date, run `lakegov render-tags`")


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser(prog="lakegov", description=__doc__)
    top.add_argument("--root", type=Path, default=Path(), help="folder that holds contracts/ and databricks/")
    top.add_argument("--catalog", default="lake", type=validate_catalog)
    commands = top.add_subparsers(dest="command", required=True)
    commands.add_parser("deploy").add_argument("--mode", choices=["abac", "manual"], default="abac")
    commands.add_parser("check-labels")
    commands.add_parser("render-tags").add_argument("--check", action="store_true")
    commands.add_parser("ingest").add_argument("--replay", nargs="*", default=[], metavar="SOURCE/FILE")
    commands.add_parser("transform")
    request = commands.add_parser("request-erasure")
    request.add_argument("customer_id", type=int)
    request.add_argument("--requester", default="SELF")
    request.add_argument("--reason", choices=["USER_REQUEST", "INACTIVITY"], default="USER_REQUEST")
    commands.add_parser("record-notice").add_argument("request_id")
    hold = commands.add_parser("hold")
    hold.add_argument("request_id")
    hold.add_argument("--until", help="YYYY-MM-DD. Leave out to lift the hold")
    for name in ("check-freshness", "erase", "verify", "retention"):
        commands.add_parser(name)
    return top


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parser().parse_args()
    code = render(args.root, args.check) if args.command == "render-tags" else run(args, spark_engine(args.catalog))
    # A Databricks wheel task reports any SystemExit as a failure, even exit code 0.
    if code:
        sys.exit(code)
