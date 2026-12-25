"""The command line that the Databricks jobs call, and the files that describe those jobs."""

from __future__ import annotations

from datetime import UTC, datetime

import yaml

from generator.data import World, drift, land
from lakegov import deletion_requests
from lakegov.engine import SparkEngine
from lakegov.jobs import parser, run
from tests.conftest import ROOT, Asha


def call(lake, *args: str) -> int:
    return run(parser().parse_args(["--root", str(ROOT), *args]), lake)


def test_a_day_in_the_life(lake, capsys):
    assert (
        call(lake, "ingest")
        == call(lake, "transform")
        == call(lake, "check-labels")
        == call(lake, "check-freshness")
        == 0
    )
    assert call(lake, "request-erasure", str(Asha.customer_id)) == 0
    request_id = capsys.readouterr().out.strip()
    assert call(lake, "hold", request_id, "--until", "2099-01-01") == 0
    assert call(lake, "erase") == 0
    assert deletion_requests.get_request(lake, request_id)["status"] == "APPROVED"
    assert call(lake, "hold", request_id) == 0
    assert call(lake, "erase") == call(lake, "verify") == 0
    assert deletion_requests.get_request(lake, request_id)["status"] == "ERASED"
    lake.advance(8)
    assert call(lake, "verify") == call(lake, "retention") == 0
    assert deletion_requests.get_request(lake, request_id)["status"] == "VERIFIED"


def test_deploying_twice_is_safe(lake):
    assert call(lake, "deploy") == 0


def test_jobs_fail_when_someone_should_look(lake):
    world = World()
    world.new_customers(2, lake.now())
    rows = drift(world.orders(3, lake.now()), "rename_column")
    land(lake.volume("landing", "files"), "orders", "orders_0009", rows)
    assert call(lake, "ingest") == 1
    request_id = deletion_requests.request_erasure(lake, Asha.customer_id)
    deletion_requests.set_hold(lake, request_id, "2099-01-01")
    lake.advance(61)
    assert call(lake, "erase") == 1


def test_every_job_uses_a_command_that_exists():
    document = yaml.safe_load((ROOT / "databricks" / "resources" / "jobs.yml").read_text(encoding="utf-8"))
    tasks = [t for job in document["resources"]["jobs"].values() for t in job["tasks"]]
    assert len(tasks) >= 6
    for task in tasks:
        words = [
            w.replace("${var.policy_mode}", "abac").replace("${var.catalog}", "lake")
            for w in task["python_wheel_task"]["parameters"]
        ]
        parser().parse_args(words)


def test_spark_engine_fills_in_the_catalog_and_time_zone():
    naive = datetime(2026, 1, 1, 12)

    class Row:
        def asDict(self):
            return {"at": naive, "n": 1}

    class Spark:
        def __init__(self):
            self.conf, self.seen = self, []

        def set(self, *_): ...

        def sql(self, text):
            self.seen.append(text)
            return self

        def collect(self):
            return [Row()]

    spark = Spark()
    engine = SparkEngine(spark, "dev_lake")
    row = engine.sql("SELECT * FROM ${catalog}.silver.orders")[0]
    assert spark.seen == ["SELECT * FROM dev_lake.silver.orders"]
    assert row["at"] == naive.astimezone(UTC) and row["at"].tzinfo is UTC and row["n"] == 1
    assert engine.volume("landing", "files").as_posix() == "/Volumes/dev_lake/landing/files"
