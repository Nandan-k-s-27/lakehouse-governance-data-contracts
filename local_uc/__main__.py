"""Try the project on a laptop: `uv run python -m local_uc demo`."""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
from pathlib import Path

from generator.data import fill
from lakegov import deletion_requests, erasure, governance, pipeline
from lakegov.contract import Contract
from local_uc.lake import USERS, Lake
from local_uc.policies import LakeError

ROOT = Path(__file__).resolve().parent.parent
GOVERNANCE = ROOT / "databricks" / "governance"
DATA = ROOT / ".data" / "lake"
SAMPLE = (
    "SELECT customer_id, full_name, email, phone, birth_date, region "
    "FROM ${catalog}.silver.customers ORDER BY customer_id LIMIT 8"
)


def show(rows: list[dict]) -> None:
    if not rows:
        print("(no rows)")
        return
    table = [list(rows[0])] + [["" if v is None else str(v) for v in row.values()] for row in rows]
    widths = [max(len(row[i]) for row in table) for i in range(len(table[0]))]
    for number, row in enumerate(table):
        print("  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip())
        if number == 0:
            print("  ".join("-" * width for width in widths))


def build(root: Path, mode: str = "abac", **sizes: int):
    lake = Lake(root)
    governance.deploy(lake, GOVERNANCE, mode)
    world = fill(lake.volume("landing", "files"), lake.now(), **sizes)
    pipeline.ingest(lake, Contract.load(ROOT / "contracts" / "orders.odcs.yaml"))
    pipeline.transform(lake)
    return lake, world


def compare(lake: Lake, sql: str) -> None:
    for user in ("south_analyst", "fraud_investigator", "newcomer"):
        print(f"\n{user}")
        try:
            show(lake.sql_as(user, sql))
        except LakeError as error:
            print(error)


def erase(lake: Lake, customer_id: int) -> str:
    request_id = deletion_requests.request_erasure(lake, customer_id)
    removed = erasure.erase(lake, request_id)
    show([{"place": place, "records removed": n} for place, n in removed.items()])
    return request_id


def verify(lake: Lake) -> bool:
    results = erasure.verify_all(lake)
    for request_id, result in results.items():
        print(request_id, result)
    show(
        lake.sql(
            "SELECT request_id, object_name, result, detail FROM ${catalog}.governance.deletion_evidence "
            "WHERE phase = 'VERIFY' ORDER BY recorded_at, object_name"
        )
    )
    return "FAILED" not in results.values()


def demo(lake: Lake) -> None:
    print("1. The same query, run by three people")
    compare(lake, SAMPLE)
    row = lake.sql(
        "SELECT customer_id FROM ${catalog}.silver.orders WHERE customer_id IN ("
        "SELECT customer_id FROM ${catalog}.silver.customers WHERE email LIKE 'new.%') "
        "GROUP BY customer_id ORDER BY COUNT(*) DESC, customer_id LIMIT 1"
    )
    if not row:
        raise ValueError("No customer with a changed email (new.%) found in silver.orders.")
    customer_id = row[0]["customer_id"]
    person = erasure.find_identifiers(lake, customer_id)
    print(f"\n2. Erase customer {customer_id}, who once used another email. Traces before:")
    show([{"place": place, "traces": n} for place, n in erasure.find_person(lake, person).items()])
    print("\nErasing")
    erase(lake, customer_id)
    old = lake.sql("DESCRIBE HISTORY ${catalog}.silver.customers")[1]["version"]
    erasure._publish_keys(lake, person)
    left = erasure.count_traces(lake, "silver.customers", person, old)
    print(f"\nGone from the live tables, but version {old} of silver.customers still has {left} record of them.")
    print("\n3. Eight days later, after VACUUM, every old version is searched")
    lake.advance(8)
    verify(lake)


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    top = argparse.ArgumentParser(prog="python -m local_uc", description=__doc__)
    commands = top.add_subparsers(dest="command", required=True)
    up = commands.add_parser("up", help="build a fresh lake in .data/lake")
    up.add_argument("--mode", choices=["abac", "manual"], default="abac")
    commands.add_parser("demo", help="masking, erasure and proof, in one go")
    query = commands.add_parser("query", help="run SQL as one user")
    query.add_argument("sql")
    query.add_argument("--as", dest="user", choices=sorted(USERS), default="pipeline")
    commands.add_parser("compare", help="run SQL as three users").add_argument("sql", nargs="?", default=SAMPLE)
    commands.add_parser("file", help="run a file from queries/").add_argument("path", type=Path)
    commands.add_parser("erase").add_argument("customer_id", type=int)
    commands.add_parser("advance", help="move the clock").add_argument("days", type=float)
    commands.add_parser("verify")
    args = top.parse_args()

    if args.command == "up" or (args.command == "demo" and not DATA.exists()):
        if DATA.exists():
            shutil.rmtree(DATA)
        built_lake, _ = build(DATA, getattr(args, "mode", "abac"))
        built_lake.close()
        print(f"Built {DATA.relative_to(ROOT)}\n")
        if args.command == "up":
            return
    if not DATA.exists():
        top.exit(1, "Run `python -m local_uc up` first.\n")
    try:
        with Lake(DATA) as lake:
            if args.command == "demo":
                demo(lake)
            elif args.command == "query":
                show(lake.sql_as(args.user, args.sql))
            elif args.command == "compare":
                compare(lake, args.sql)
            elif args.command == "file":
                show(lake.sql(args.path.read_text(encoding="utf-8")))
            elif args.command == "erase":
                print(erase(lake, args.customer_id))
            elif args.command == "advance":
                if args.days < 0:
                    raise ValueError("Days must be non-negative.")
                lake.advance(args.days)
                print(f"It is now {lake.now():%Y-%m-%d} in this lake")
            elif args.command == "verify" and not verify(lake):
                top.exit(1)
    except (LakeError, deletion_requests.ErasureBlocked, LookupError, ValueError, FileNotFoundError) as error:
        top.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
