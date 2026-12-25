# Governed by Design: PII Protection and Data Contracts for a Lakehouse

Many projects say they "implement governance". This one has a test that fails if you take the governance
away. A small lakehouse holds customers, orders and support tickets, and four controls protect them:

| Control | What it promises | The test that proves it |
|---|---|---|
| **Classification** | Every column has a label, and personal ones carry a tag | A new column without a label fails the build |
| **Access** | Two people run the same query and see different data | Each policy is removed in turn, and its check must go red |
| **Contract** | A partner's breaking change cannot be merged, or loaded if they skip the pull request | Renamed column and changed type are blocked; an optional column passes |
| **Deletion** | An erased person is gone from every layer, including old table versions | Every file on disk is opened and searched |

> **Status.** The code targets Databricks with Unity Catalog. It has been tested on a local stand-in that runs
> the same SQL files on real Delta tables, and **has not yet been run in a Databricks workspace**. The
> [setup guide](docs/databricks-setup.md) lists what to check first. The data is generated. This is a
> learning project and not legal advice.

## Architecture

```mermaid
flowchart LR
  API["Partner API"] --> V["Contract check<br/>on every file"]
  PR["Pull request that<br/>changes the contract"] --> G["CI gate<br/>datacontract breaking"]
  V -->|valid| BR["Bronze<br/>pipeline only"]
  V -->|invalid| Q["Quarantine<br/>pipeline only"]
  subgraph uc["Unity Catalog"]
    BR --> SI["Silver<br/>tagged columns"] --> GO["Gold"]
    T["Tags"] -.-> P["Policies<br/>masks and row filter"] -.-> SI & GO
  end
  SI & GO --> A["South analyst<br/>masked, one region"]
  SI & GO --> F["Fraud investigator<br/>clear, all regions"]
  D["Deletion job"] --> BR & SI & GO & Q
```

The reasons behind it are in [architecture](docs/architecture.md). The rules in plain words are in the
[one-page policy](docs/policy.md).

## Run it

You need [uv](https://docs.astral.sh/uv/) and Git. No cloud account, no Docker.

```bash
uv sync
uv run python -m local_uc demo
```

Add `--extra deploy` only when running the live Databricks persona tests (`tests/personas/conftest.py`).

The demo runs one query as three people, erases a customer who once changed their email, shows that an old
table version still has them, then moves the clock eight days and proves they are gone.

```text
south_analyst
customer_id  full_name  email       phone     birth_date  region
100002       ******     ******.com  ******86              SOUTH

fraud_investigator
customer_id  full_name         email                     phone          birth_date  region
100001       Ekiya Dora        ekiya.dora1@example.com   +918260181590  1972-11-04  EAST

newcomer
[INSUFFICIENT_PERMISSIONS] Needs USE CATALOG for lake.silver.customers
```

More to try:

```bash
uv run python -m local_uc up                                  # start again with a fresh lake
uv run python -m local_uc compare "SELECT * FROM lake.silver.orders LIMIT 5"
uv run python -m local_uc file queries/lineage.sql            # everything upstream of the report
uv run python -m local_uc file queries/audit.sql              # who read the customer table
```

### Tests

```bash
uv run pytest -n 2                       # everything; use more workers if you have the memory
uv run pytest tests/personas             # or one control at a time
```

To see the contract gate work, rename `city` in `contracts/orders.odcs.yaml` on a branch and run
`uv run python scripts/contract_gate.py origin/main`.

## What was measured

| Measure | Value |
|---|---|
| Personal columns found by the scanner | 15 of 17 (recall 88%) |
| Of those, recognised as the right kind | 10 of 15 |
| Columns it flagged wrongly | 4 of 19 flagged (precision 79%) |
| Planted phone numbers and emails redacted, common formats | 205 of 205 (100%) |
| Planted phone numbers and emails redacted, all formats | 205 of 257 (80%) |
| Earliest time from request to complete evidence | 7 days, set by `delta.deletedFileRetentionDuration` |

Full numbers, including what the scanner got wrong, are in [results](docs/results.md).

## What is in the repository

| Path | Contents |
|---|---|
| `contracts/` | The partner contract, in Open Data Contract Standard 3.2.0 |
| `databricks/governance/` | Tables, labels, tags, functions, policies, grants and retention rules |
| `databricks/src/lakegov/` | Pipeline, contract check, redaction, erasure and retention, built as one wheel |
| `databricks/resources/`, `databricks.yml` | Four scheduled jobs, as a Databricks bundle |
| `queries/` | Lineage, audit and classification reports on system tables |
| `local_uc/` | The local stand-in for Unity Catalog. Never deployed |
| `tests/` | One folder per control |

## What I would change next

- Run the persona tests in a real workspace. They are ready for it: set `LAKEGOV_TARGET=databricks`.
- Find names in ticket text. Today only phone numbers, emails and id numbers are redacted.
- Give each partner a way to test its own feed against the contract before sending it.
