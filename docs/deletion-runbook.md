# Deletion runbook

| Step | Who | Command (job in brackets) |
|---|---|---|
| Open a request | Support | `lakegov request-erasure 100123` |
| Account is inactive: send the notice, then record it | Support | `lakegov record-notice DR-…` |
| Stop or release for legal reasons | Data protection owner | `lakegov hold DR-… --until 2027-06-30`, or no `--until` to release |
| Erase | Daily job | `lakegov erase` (erasure) |
| Prove it, from seven days later | Daily job | `lakegov verify` (erasure) |

Locally, use `uv run python -m local_uc erase`, `advance` and `verify`.

## What the job does

1. Collects every email and phone number the person has had, and saves them in a file in
   `governance.erasure_work`. A volume keeps no old versions, so removing the file later really removes it.
2. Cleans landing files, then Bronze and quarantine, then Silver, and rebuilds Gold. In any other order the next
   pipeline run could bring the person back.
3. Keeps other people's tickets that mention the person, and replaces the phone or email with `[erased]`.
4. Runs `REORG ... APPLY (PURGE)`, because a delete on Databricks only marks rows.
5. After seven days runs `VACUUM`, searches every version that can still be read, removes the work file and sets
   the request to `VERIFIED`.

Evidence for each place is in `governance.deletion_evidence`. It holds counts, never values.

## When something goes wrong

| You see | Meaning | Do this |
|---|---|---|
| `WAITING ... legal hold` | Someone set a hold | Nothing. It runs after the date |
| `WAITING ... shared with another customer` | Two customers have the same phone or email | Decide whose records they are, correct the data, and let the job run again |
| `FAILED` in the erase step | The job stopped half way | Run it again. It continues from the saved identifiers |
| `FOUND` in the evidence | A trace is left | Look at `object_name`. Often a pipeline run overlapped; set the status back to `APPROVED` and run again |
| `NOT_CHECKABLE` | An old version could not be read for another reason | Read `detail`. In `manual` mode this is expected: Databricks has no time travel on tables with a filter or mask attached |
| `requests older than 60 days` | 30 days are left | Tell the data protection owner |

## Outside this job

Search indexes, exports, dashboards with stored results, cloud storage with versioning or soft delete, and the
partner's own copy. Check each by hand and note it on the request.

## Load a rejected file again

Fix the cause with the partner, or publish a new contract version. Then run
`lakegov ingest --replay orders/orders_0042.jsonl`. Loading a file twice does not create duplicates.
