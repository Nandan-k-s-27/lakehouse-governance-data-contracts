"""Command line used by the Databricks jobs. A non-zero exit fails the task, which sends the alert."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from lakegov import erasure, governance, pipeline, retention
from lakegov.contract import Contract
from lakegov.engine import Engine, SparkEngine, validate_catalog

log = logging.getLogger("lakegov")


def spark_engine(catalog: str) -> Engine:
    from pyspark.sql import SparkSession

    return SparkEngine(SparkSession.builder.getOrCreate(), catalog)


def run(args: argparse.Namespace, engine: Engine) -> int:
    folder = args.root / "databricks" / "governance"
    if args.command == "deploy":
        governance.deploy(engine, folder, args.mode)
        return _report(governance.label_drift(engine, folder), "label problems")
    if args.command == "check-labels":
        return _report(governance.label_drift(engine, folder), "label problems")
    if args.command == "ingest":
        contract = Contract.load(args.root / "contracts" / "orders.odcs.yaml")
        results = pipeline.ingest(engine, contract, frozenset(args.replay))
        # Everything is already stored and quarantined; failing here only makes sure someone looks.
        return _report([r.source_file for r in results if r.status == "REJECTED"], "files rejected in full")
    if args.command == "transform":
        pipeline.transform(engine)
        return 0
    if args.command == "request-erasure":
        print(erasure.request_erasure(engine, args.customer_id, args.requester, args.reason))
        return 0
    if args.command == "record-notice":
        erasure.record_notice(engine, args.request_id)
        return 0
    if args.command == "hold":
        erasure.set_hold(engine, args.request_id, args.until)
        return 0
    if args.command in ("erase", "verify"):
        outcome = erasure.erase_all(engine) if args.command == "erase" else erasure.verify_all(engine)
        for request_id, result in outcome.items():
            log.info("%s %s", request_id, result)
        late = [f"{r['request_id']} due {r['due_date']}" for r in erasure.overdue(engine)]
        failed = [request_id for request_id, result in outcome.items() if result == "FAILED"]
        return max(_report(failed, "requests failed"), _report(late, "requests older than 60 days"))
    if args.command == "retention":
        log.info("Removed: %s", retention.apply_retention(engine, folder) or "nothing, a legal hold is active")
        return 0
    raise ValueError(args.command)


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
    for name in ("erase", "verify", "retention"):
        commands.add_parser(name)
    return top


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parser().parse_args()
    code = render(args.root, args.check) if args.command == "render-tags" else run(args, spark_engine(args.catalog))
    # A Databricks wheel task reports any SystemExit as a failure, even exit code 0.
    if code:
        sys.exit(code)
