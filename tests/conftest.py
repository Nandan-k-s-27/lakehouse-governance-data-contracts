"""Fixtures. One lake is built per test run and copied, so a test that changes data affects nobody else."""

from __future__ import annotations

import json
import os
import shutil
from datetime import timedelta
from pathlib import Path

import pytest
from filelock import FileLock

from generator.data import drift, fill, land
from lakegov import governance, pipeline
from lakegov.contract import Contract
from local_uc.lake import Lake

ROOT = Path(__file__).resolve().parent.parent
GOVERNANCE = ROOT / "databricks" / "governance"
CONTRACT = ROOT / "contracts" / "orders.odcs.yaml"
ON_DATABRICKS = os.environ.get("LAKEGOV_TARGET") == "databricks"


class Asha:
    """A made-up customer who is hard to erase: two emails, a rejected order, and a mention by a relative."""

    customer_id = 999_001
    old_email = "asha.probe@example.com"
    new_email = "asha.moved@example.com"
    phone = "9812345670"
    name = "Asha Probekumari"
    address = "7 Probe Lane"
    relative_id = 999_002
    traces = (old_email, new_email, phone, name, address)


def _seed_asha(landing: Path, lake: Lake) -> None:
    now = lake.now()
    earlier, later = (now - timedelta(days=2)).isoformat(), (now - timedelta(days=1)).isoformat()
    recent = (now - timedelta(minutes=5)).isoformat()
    person = {
        "customer_id": Asha.customer_id, "full_name": Asha.name, "email": Asha.old_email,
        "phone": f"+91{Asha.phone}", "birth_date": "1990-02-03", "address": Asha.address,
        "city": "Bengaluru", "updated_at": earlier,
    }  # fmt: skip
    relative = person | {
        "customer_id": Asha.relative_id, "full_name": "Ravi Other", "email": "ravi.other@example.com",
        "phone": "+919700000001", "address": "9 Other Road",
    }  # fmt: skip
    land(landing, "customers", "customers_0003", [person, relative])
    land(landing, "customers", "customers_0004", [person | {"email": Asha.new_email, "updated_at": later}])
    order = {"customer_email": Asha.old_email.upper(), "city": "Kochi", "amount": 500.5, "order_ts": recent}
    good = [order | {"order_id": "ASHA-1"}, order | {"order_id": "ASHA-2", "customer_email": Asha.new_email}]
    rejected = drift([order | {"order_id": "ASHA-3"}], "rename_column")[0]
    rejected["buyer"] = rejected.pop("customer_email")
    land(landing, "orders", "orders_0003", [*good, rejected])
    ticket = {"customer_id": Asha.customer_id, "body": f"Call {Asha.phone} please", "created_at": recent}
    mention = {
        "customer_id": Asha.relative_id,
        "body": f"Late again. Or try my sister on 98123-45670 or {Asha.old_email}, thanks",
        "created_at": recent,
    }
    land(
        landing,
        "support_tickets",
        "tickets_0002",
        [ticket | {"ticket_id": "ASHA-T1"}, mention | {"ticket_id": "RAVI-T1"}],
    )
    consent = {"consent_id": "ASHA-C1", "customer_id": Asha.customer_id, "purpose": "service"}
    land(landing, "consents", "consents_0002", [consent | {"given_at": earlier, "withdrawn_at": None}])


def _build(root: Path, mode: str) -> None:
    with Lake(root) as lake:
        if mode == "empty":
            governance.deploy(lake, GOVERNANCE)
            return
        governance.deploy(lake, GOVERNANCE, mode)
        landing = lake.volume("landing", "files")
        world = fill(landing, lake.now(), customers=60, orders=160, tickets=60)
        _seed_asha(landing, lake)
        (root / "planted.json").write_text(json.dumps(world.planted), encoding="utf-8")
        pipeline.ingest(lake, Contract.load(CONTRACT))
        pipeline.transform(lake)


@pytest.fixture(scope="session")
def baseline(tmp_path_factory, worker_id):
    """Path of a finished lake per mode, built once and shared by all pytest workers. Treat as read-only."""
    shared = tmp_path_factory.getbasetemp()
    shared = shared if worker_id == "master" else shared.parent

    def get(mode: str = "abac") -> Path:
        target = shared / f"baseline-{mode}"
        with FileLock(f"{target}.lock"):
            if not (target / ".done").exists():
                if target.exists():
                    shutil.rmtree(target)
                try:
                    _build(target, mode)
                except BaseException:
                    if target.exists():
                        shutil.rmtree(target)
                    raise
                (target / ".done").touch()
        return target

    return get


@pytest.fixture
def make_lake(baseline, tmp_path):
    def make(mode: str = "abac") -> Lake:
        target = tmp_path / f"lake-{mode}"
        shutil.copytree(baseline(mode), target)
        return Lake(target)

    return make


@pytest.fixture
def lake(make_lake) -> Lake:
    """A private copy that a test may change."""
    return make_lake()


@pytest.fixture
def empty_lake(make_lake) -> Lake:
    """Deployed, but with no data."""
    return make_lake("empty")


@pytest.fixture(scope="session")
def contract() -> Contract:
    return Contract.load(CONTRACT)
