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
5. After seven days (and when no legal hold is active) runs `VACUUM`, searches every version that can still be read,
   sets the request to `VERIFIED`, and then removes the work file.

Evidence for each place is in `governance.deletion_evidence`. It holds counts, never values. Dates (`due_date`,
`hold_until`) are evaluated in UTC, which can differ by a day from the IST schedule window.

## When something goes wrong

| You see | Meaning | Do this |
|---|---|---|
| `WAITING ... legal hold` | Someone set a hold (`hold_until` is inclusive in UTC) | Nothing. It runs starting the day after the hold date; any active hold also pauses `VACUUM` in `verify` and `retention` |
| `WAITING ... shared with another customer` | Two customers share a phone or email in Silver, Bronze, or landing | Decide whose records they are, correct the data, and let the job run again (if the other customer also has an approved request with no hold, both are erased without waiting: the other's identifiers are saved to its work file first, so none are lost) |
| `FAILED` in the erase step | The job stopped half way (or work file is missing while `ERASING`) | Run it again to continue from the saved identifiers. If the work file itself is missing in `ERASING`, investigate and restore it before retrying |
| `FOUND` in the evidence | A trace is left | Look at `object_name`. A partner may have sent the data again. If status is `ERASING`, re-run `erase` directly; if status is `ERASED`, resolve the source trace and update status to `APPROVED` via governed SQL (do not use `record-notice`, which only applies to `AWAITING_NOTICE`) |
| `NOT_CHECKABLE` | An old version could not be read for another reason | Read `detail`. In `manual` mode this is expected: Databricks has no time travel on tables with a filter or mask attached |
| `nothing was done: ... held by ...` | Another job was changing the lake | Nothing, unless it repeats. The lock of a killed job ends after one hour |
| `requests older than 60 days` | 30 days are left | Tell the data protection owner |

## Outside this job

Search indexes, exports, dashboards with stored results, cloud storage with versioning or soft delete, and the
partner's own copy. Also note pattern-matching limits for free-text tickets (spelled-out word phone numbers and
obfuscated emails such as "at" / "dot com" are not matched automatically; see `docs/results.md`). Check each by hand
and note it on the request.

## Load a rejected file again

If the job reports that a file name is not allowed, rename the file; it is then loaded by the next run.

Otherwise fix the cause with the partner, or publish a new contract version. Then run
`lakegov ingest --replay orders/orders_0042.jsonl`. Loading a file twice does not create duplicates.
