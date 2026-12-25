"""Two jobs must never change the lake at the same time."""

from __future__ import annotations

from datetime import timedelta

import pytest
import yaml

from lakegov import lock
from lakegov.jobs import EXCLUSIVE, parser, run
from tests.conftest import ROOT, Asha

HOLDER = "SELECT holder FROM ${catalog}.governance.job_lock"


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    monkeypatch.setattr(lock.time, "sleep", lambda _: None)
    monkeypatch.setattr(lock, "WAIT", lock.POLL * 2)


def call(lake, *args: str) -> int:
    return run(parser().parse_args(["--root", str(ROOT), *args]), lake)


def test_an_erasure_waits_for_the_pipeline(lake):
    assert call(lake, "request-erasure", str(Asha.customer_id)) == 0
    status = "SELECT status FROM ${catalog}.governance.deletion_requests"
    with lock.exclusive(lake, "transform"):
        assert call(lake, "erase") == 1
        assert lake.sql(status) == [{"status": "APPROVED"}]
        assert call(lake, "check-labels") == 0  # reading is always allowed
    assert call(lake, "erase") == 0
    assert lake.sql(status) == [{"status": "ERASED"}]


def test_the_lock_is_released_when_the_job_fails(empty_lake):
    with pytest.raises(ZeroDivisionError), lock.exclusive(empty_lake, "erase"):
        raise ZeroDivisionError
    assert empty_lake.sql(HOLDER) == [{"holder": None}]


def test_a_killed_job_blocks_the_others_only_until_its_lease_ends(empty_lake):
    assert lock._try_to_take(empty_lake, "killed")
    with pytest.raises(lock.LakeBusy, match="held by killed"), lock.exclusive(empty_lake, "ingest"):
        pass
    empty_lake.advance(lock.LEASE / timedelta(days=1))
    with lock.exclusive(empty_lake, "ingest"):
        lock._release(empty_lake, "killed")  # a late release must not free somebody else's lock
        assert empty_lake.sql(HOLDER)[0]["holder"].startswith("ingest-")


def test_a_deployment_does_not_take_the_lock_away(empty_lake):
    with lock.exclusive(empty_lake, "erase"):
        assert call(empty_lake, "deploy") == 0
        assert empty_lake.sql(HOLDER)[0]["holder"].startswith("erase-")


def test_losing_a_race_means_trying_again(empty_lake, monkeypatch):
    real, failures = empty_lake.sql, ["[DELTA_CONCURRENT_APPEND] someone was faster"]

    def sql(text: str):
        if text.startswith("UPDATE") and failures:
            raise RuntimeError(failures.pop())
        return real(text)

    monkeypatch.setattr(empty_lake, "sql", sql)
    with lock.exclusive(empty_lake, "ingest"):
        assert real(HOLDER)[0]["holder"].startswith("ingest-")
    failures.append("[TABLE_OR_VIEW_NOT_FOUND] job_lock")
    with pytest.raises(RuntimeError, match="TABLE_OR_VIEW_NOT_FOUND"), lock.exclusive(empty_lake, "ingest"):
        pass


def test_no_job_can_outlive_its_lease():
    document = yaml.safe_load((ROOT / "databricks" / "resources" / "jobs.yml").read_text(encoding="utf-8"))
    checked = set()
    for job in document["resources"]["jobs"].values():
        for task in job["tasks"]:
            command = parser().parse_args(
                [w.replace("${var.policy_mode}", "abac").replace("${var.catalog}", "lake")
                 for w in task["python_wheel_task"]["parameters"]]
            ).command  # fmt: skip
            if command in EXCLUSIVE:
                assert task["timeout_seconds"] < lock.LEASE.total_seconds()
                checked.add(command)
        attempts = sum(t["timeout_seconds"] * (1 + t["max_retries"]) for t in job["tasks"])
        assert attempts <= job["timeout_seconds"]
    assert checked == EXCLUSIVE
