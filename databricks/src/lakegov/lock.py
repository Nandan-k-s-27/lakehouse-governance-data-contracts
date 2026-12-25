"""Lets one job at a time change the lake.

`max_concurrent_runs: 1` stops a job from overlapping itself, not another job. An hourly pipeline run that read
Bronze just before an erasure could write the erased person back into Silver just after it.

The lock is one row in governance.job_lock. It is a lease: a job that is killed cannot release it, so it runs out.
The timeout of every task that takes the lock must therefore be shorter than LEASE, which a test checks.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta

from lakegov.engine import Engine, error_code, timestamp

log = logging.getLogger(__name__)

LEASE = timedelta(hours=1)
WAIT = timedelta(minutes=10)
POLL = timedelta(seconds=15)


class LakeBusy(RuntimeError):
    """Another job holds the lock."""


@contextmanager
def exclusive(engine: Engine, job: str) -> Iterator[None]:
    holder = f"{job}-{uuid.uuid4().hex[:12]}"
    attempts = max(1, WAIT // POLL)
    for attempt in range(attempts):
        if attempt:
            time.sleep(POLL.total_seconds())
        if _try_to_take(engine, holder):
            break
    else:
        raise LakeBusy(f"{job}: gave up after {WAIT}, the lake is held by {_holder(engine)}")
    try:
        yield
    finally:
        _release(engine, holder)


def _holder(engine: Engine) -> str | None:
    rows = engine.sql("SELECT holder FROM ${catalog}.governance.job_lock")
    if len(rows) != 1:
        raise RuntimeError(f"governance.job_lock has {len(rows)} rows instead of 1. Run the deploy job")
    return rows[0]["holder"]


def _try_to_take(engine: Engine, holder: str) -> bool:
    now = engine.now()
    try:
        engine.sql(
            f"UPDATE ${{catalog}}.governance.job_lock SET holder = '{holder}', expires_at = {timestamp(now + LEASE)} "
            f"WHERE holder IS NULL OR expires_at <= {timestamp(now)}"
        )
    except Exception as error:
        # Two jobs wrote at the same moment and Delta let only the other one through.
        if not (error_code(error) or "").startswith("DELTA_CONCURRENT"):
            raise
        return False
    return _holder(engine) == holder


def _release(engine: Engine, holder: str) -> None:
    try:
        engine.sql(
            "UPDATE ${catalog}.governance.job_lock SET holder = CAST(NULL AS STRING), "
            f"expires_at = CAST(NULL AS TIMESTAMP) WHERE holder = '{holder}'"
        )
    except Exception as error:
        # The work is done, and an error here would hide its result. The lease ends by itself.
        log.warning("Could not release the lock: %s", error_code(error) or type(error).__name__)
