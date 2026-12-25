# Governed by Design: PII Protection and Data Contracts for a Lakehouse

[![pull-request](https://github.com/Nandan-k-s-27/lakehouse-governance-data-contracts/actions/workflows/pull-request.yml/badge.svg?branch=main)](https://github.com/Nandan-k-s-27/lakehouse-governance-data-contracts/actions/workflows/pull-request.yml)
![Python 3.12 | 3.13](https://img.shields.io/badge/python-3.12%20%7C%203.13-blue)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-green)](LICENSE)

Many projects say they "implement governance". This one has a test that fails if you take the governance away.

A small lakehouse holds customers, orders and support tickets. Four controls protect them:

| Control | What it promises | The test that proves it |
|---|---|---|
| **Classification** | Every column has a label, and personal ones carry a tag | A new column without a label fails the build |
| **Access** | Two people run the same query and see different data | Each policy is removed in turn, and its check must go red |
| **Contract** | A partner's breaking change cannot be merged, or loaded if they skip the pull request | Renamed column and changed type are blocked; an optional column passes |
| **Deletion** | An erased person is gone from every layer, including old table versions | Every file on disk is opened and searched |

> **Status.** The code targets Databricks with Unity Catalog. It is tested on a local stand-in that runs the same SQL
> files on real Delta tables, and **has not yet been run in a Databricks workspace**. See
> [Before you go live](#before-you-go-live). The data is generated. This is a learning project and not legal advice.

**Contents:** [Quick start](#quick-start) · [Architecture](#architecture) · [How each control works](#how-each-control-works) ·
[Commands](#commands) · [Configuration](#configuration) · [Tests and CI](#tests-and-ci) ·
[Deploy to Databricks](#deploy-to-databricks) · [Operations](#operations) · [Results](#what-was-measured) ·
[Known limits](#known-limits) · [Repository](#what-is-in-the-repository) · [Contributing](#contributing)

## Quick start

You need [uv](https://docs.astral.sh/uv/) and Git. No cloud account, no Docker, no Java. uv installs Python itself.

```bash
git clone https://github.com/Nandan-k-s-27/lakehouse-governance-data-contracts.git
cd lakehouse-governance-data-contracts
uv sync
uv run python -m local_uc demo
```

The demo builds a lake in `.data/lake`, then:

1. runs one query as three people,
2. erases a customer who once changed their email,
3. shows that an old table version still has them,
4. moves the clock eight days and proves they are gone.

The same query, cut to one row per person:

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

| Layer | Holds | Who can read it |
|---|---|---|
| Landing | Files as they arrive, kept 30 days | Pipeline only |
| Bronze | Every accepted record, unchanged, kept 400 days | Pipeline only |
| Quarantine | Every rejected record and the reason, kept 30 days | Pipeline only |
| Silver | Typed customers, orders, tickets and consents | Analysts (masked, own region, not consents), fraud investigators (clear) |
| Gold | `fact_orders` and `daily_sales`, always rebuilt from Silver | Analysts (own region), fraud investigators |
| Governance | Load log, deletion requests, evidence, the job lock | Pipeline only |

The reasons behind the design are in [architecture](docs/architecture.md). The rules in plain words are in the
[one-page policy](docs/policy.md).

## How each control works

### Classification

[`labels.yml`](databricks/governance/labels.yml) lists every column with a level (`public`, `internal`,
`confidential`, `restricted`) and, for personal data, its kind. `lakegov render-tags` turns it into the SQL that sets
the tags. CI fails when the SQL is out of date, and the hourly job fails when the live catalog differs from the file.

### Access

Policies match **tags**, not column names, and sit on the catalog. A new table with a tagged `email` column is masked
without writing a policy. Everything is masked by default, and a group with no region policy sees no rows.

Where governed tags are not available, `policy_mode=manual` attaches masks and filters to each column instead. The
tests run both modes.

### Contract

[`orders.odcs.yaml`](contracts/orders.odcs.yaml) follows the
[Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/). It is enforced in two places:

- **On a pull request**, `scripts/contract_gate.py` blocks a breaking change, a removed contract, and any change
  without a higher version number.
- **On every file**, each record is checked before it reaches Bronze. Good records are loaded, bad ones go to
  quarantine with a reason that never repeats the value.

### Deletion

```text
APPROVED ──► ERASING ──► ERASED ──► (7 days: deleted files expire) ──► VERIFIED
```

The job collects every email and phone the person ever had, saves them, and then cleans landing files, Bronze,
quarantine and Silver, in that order, and rebuilds Gold. A week later it runs `VACUUM`, searches every version that can
still be read, and records the result. Other people's tickets stay, with the person's phone or email replaced by
`[erased]`.

SQL text never contains an email or a phone number, because query history outlives the rows.

## Commands

### Local lake

| Command | What it does |
|---|---|
| `uv run python -m local_uc demo` | The guided tour above |
| `uv run python -m local_uc up` | **Deletes** `.data/lake` and builds a fresh one. `--mode manual` for the fallback |
| `uv run python -m local_uc compare "SELECT …"` | One query as each of the three people |
| `uv run python -m local_uc file queries/lineage.sql` | Everything upstream of the sales report |
| `uv run python -m local_uc file queries/audit.sql` | Who read the customer table |
| `uv run python -m local_uc erase 100002` | Erase a customer |
| `uv run python -m local_uc advance 8` | Move the lake's clock forward, in days |
| `uv run python -m local_uc verify` | Prove earlier erasures |

After an update that adds a table, run `up` again.

### `lakegov`, on Databricks

These need a Spark session with access to the catalog, for example a one-off job run. `render-tags` works anywhere.

| Command | What it does | Takes the lock |
|---|---|---|
| `lakegov deploy --mode abac` | Schemas, tables, tags, policies and grants. Safe to repeat | |
| `lakegov check-labels` | Fails when the catalog differs from `labels.yml` | |
| `lakegov render-tags [--check]` | Generates the tag SQL, or checks that it is current | |
| `lakegov ingest [--replay orders/x.jsonl]` | Loads new landing files. Fails if a file is rejected in full | yes |
| `lakegov transform` | Bronze to Silver to Gold | yes |
| `lakegov check-freshness` | Fails when the newest order is older than the contract allows | |
| `lakegov request-erasure 100123` | Opens a deletion request and prints its number | |
| `lakegov record-notice DR-…` | Records that an inactive customer was told | |
| `lakegov hold DR-… --until 2027-06-30` | Legal hold. Without `--until`, lifts it | |
| `lakegov erase` / `lakegov verify` | Runs all requests that are ready | yes |
| `lakegov retention` | Removes copies past the age in `retention.yml` | yes |

A non-zero exit fails the job, which sends an email.

## Configuration

| File | Decides |
|---|---|
| [`databricks/governance/labels.yml`](databricks/governance/labels.yml) | The label and tag of every column |
| [`databricks/governance/retention.yml`](databricks/governance/retention.yml) | How long each copy is kept |
| [`contracts/orders.odcs.yaml`](contracts/orders.odcs.yaml) | What a partner's order must look like, and how fresh |
| [`databricks/governance/05_policies.sql`](databricks/governance/05_policies.sql) | Who sees what |
| [`databricks/resources/jobs.yml`](databricks/resources/jobs.yml) | Schedules, timeouts and retries |

| Bundle variable | Default | Meaning |
|---|---|---|
| `catalog` | `lake` in prod, `dev_lake` in dev | The catalog this project owns |
| `policy_mode` | `abac` | `manual` where governed tags are not available |
| `alert_email` | none, required | Who hears about failed jobs |
| `pipeline_principal` | none, required | Application id of the identity that runs the jobs |

No secret is stored in this repository. The deploy workflow reads them from the GitHub `production` environment.

## Tests and CI

```bash
uv run pytest -n 2                       # everything; use more workers if you have the memory
uv run pytest tests/personas             # or one control at a time
uv run ruff check . && uv run ruff format --check .
```

With 8 GB of memory, stay at two workers.

| Folder | Proves |
|---|---|
| `tests/classification` | Labels cover every column; redaction catches common formats and fails closed |
| `tests/personas` | What each person sees, in both policy modes, and that every policy matters |
| `tests/contract` | The gate and the check on every file, including hostile input |
| `tests/deletion` | Erasure, legal holds, crashes half way, evidence and retention |
| `tests/pipeline` | No order is lost, running twice changes nothing, lineage and audit queries |
| `tests/local_uc` | The job commands, the lock and the stand-in itself |

Every pull request runs:

| Check | What it does |
|---|---|
| `lint` | Ruff, formatting, and that generated SQL matches the labels |
| `controls` | Each test folder on Python 3.12 (what the Databricks jobs use) and 3.13 |
| `wheel` | Builds the wheel, installs it with only its own dependencies and uses it |
| `breaking-change` | The contract gate |

To see the gate work, rename `city` in `contracts/orders.odcs.yaml` on a branch and run
`uv run python scripts/contract_gate.py origin/main`.

## Deploy to Databricks

The full steps, identities and GitHub settings are in the [setup guide](docs/databricks-setup.md). In short, with the
Databricks CLI signed in:

```bash
databricks bundle deploy --target prod --var alert_email=you@example.com --var pipeline_principal=<application id>
databricks bundle run deploy_governance --target prod
```

Or start the `deploy` workflow by hand from `main`. It deploys, then signs in as each person to test their access.

### Before you go live

These cannot be settled without a workspace or without you:

- [ ] Run the [day one checks](docs/databricks-setup.md#day-one-checks). Time travel on tables with policies decides
      whether `verify` can prove a deletion.
- [ ] Run the persona tests as the real identities. An administrator's own query proves nothing.
- [ ] Erase a test customer and wait for `VERIFIED`, which takes seven days.
- [ ] Decide whether analysts are limited by delivery city or by the customer's home region
      ([why](docs/architecture.md#limits-to-know-about)).
- [ ] Protect `main`, make the CI checks required, and give the `production` environment a reviewer.
- [ ] Replace the example contacts in the contract and the policy.

## Operations

| Job | When (Asia/Kolkata) | Does |
|---|---|---|
| `pipeline` | Hourly, at :10 | `ingest`, `transform`, `check-freshness`, `check-labels` |
| `erasure` | Daily, 02:30 | `erase`, `verify` |
| `retention` | Sunday, 03:30 | `retention` |
| `deploy_governance` | After each deployment | `deploy` |

**One job at a time.** Commands that move or remove data take a lock in `governance.job_lock`, so a pipeline run cannot
write back a person who is being erased. A job waits up to ten minutes, then fails without doing anything. If a job is
killed, its lock ends after an hour.

**One bad input does not stop the rest.** A record that cannot be loaded goes to quarantine, and a file with an
unusable name is reported and skipped.

| The email says | Meaning | Do this |
|---|---|---|
| `files rejected in full` | No record in the file met the contract | Read `quarantine.rejected_records`, fix it with the partner, then `ingest --replay` |
| `orders feed is late` | No order newer than the contract allows (2 hours) | Ask the partner whether their feed stopped |
| `label problems` | A column has no label, or a tag was changed by hand | Update `labels.yml`, run `render-tags`, deploy |
| `nothing was done … held by` | Another job was still running, or was killed | Usually nothing, the next run succeeds |
| `requests failed` | A deletion stopped half way or found a trace | Follow the [deletion runbook](docs/deletion-runbook.md) |
| `requests older than 60 days` | 30 days are left to answer | Tell the data protection owner |

## What was measured

| Measure | Value |
|---|---|
| Personal columns found by the scanner | 15 of 17 (recall 88%) |
| Of those, recognised as the right kind | 10 of 15 |
| Columns it flagged wrongly | 2 of 17 flagged (precision 88%) |
| Planted phone numbers and emails redacted, common formats | 205 of 205 (100%) |
| Planted phone numbers and emails redacted, all formats | 205 of 257 (80%) |
| Earliest time from request to complete evidence | 7 days, set by `delta.deletedFileRetentionDuration` |

Full numbers, including what the scanner got wrong, are in [results](docs/results.md). Measured on the local stand-in
with synthetic data; repeat it with `uv run python scripts/measure.py`.

## Known limits

- **Names in ticket text are not redacted.** Phone numbers, emails and id numbers are. Numbers written as words and
  "name at example dot com" are missed too, so the redacted text is still treated as confidential.
- **Masking is not anonymity.** Analysts keep `customer_id` and `city`, and can count small groups.
- **Files pass through the driver**, one at a time. That suits hourly partner files, not very large ones.
- **Copies outside the lakehouse** (exports, dashboards, the partner's own data) must be deleted by hand.
- **Only orders have a contract.** The other sources are checked for a key and for types.

More in [architecture](docs/architecture.md#limits-to-know-about).

## What is in the repository

| Path | Contents |
|---|---|
| `contracts/` | The partner contract, in Open Data Contract Standard 3.2.0 |
| `databricks/governance/` | Tables, labels, tags, functions, policies, grants and retention rules |
| `databricks/src/lakegov/` | The code that is deployed, built as one wheel |
| `databricks/resources/`, `databricks.yml` | Four jobs, as a Databricks bundle |
| `queries/` | Lineage, audit and classification reports on system tables |
| `local_uc/`, `generator/` | The local stand-in for Unity Catalog, and made-up data. Never deployed |
| `scripts/` | The contract gate and the measurements |
| `tests/` | One folder per control |

| Module in `lakegov` | Job |
|---|---|
| `jobs` | The command line |
| `contract`, `pipeline`, `redact` | Check, load, transform, and redact ticket text |
| `identity` | Recognise one person in records and text |
| `deletion_requests`, `erasure`, `retention` | Track requests, erase and prove, expire old copies |
| `governance` | Deploy tags, policies and grants, and find drift |
| `lock`, `engine` | One job at a time; the small interface to Spark that the stand-in also implements |

## Contributing

1. `uv sync` and `uv run pre-commit install`.
2. A new column needs a label in `labels.yml`; then run `uv run lakegov render-tags`.
3. A new policy needs a check in `tests/personas/checks.py`.
4. A contract change needs a new version. See [changing the contract](docs/contract-changes.md).

Never put real personal data in an issue, a test or a commit.

## License

[Apache 2.0](LICENSE)
