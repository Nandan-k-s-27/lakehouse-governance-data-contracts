# Architecture

## Decisions

| Decision | Why |
|---|---|
| Policies match **tags**, not columns | A new table with a tagged `email` column is masked without a new policy. A test creates one and checks |
| Policies sit on the **catalog** | Gold is covered too. A policy on Silver alone would leave the report tables open |
| Masked by default, clear by exception | Someone who joins tomorrow sees the safe version |
| Analysts are granted **named tables**, not schemas | A row filter does not apply to a table without the region tag. Granting tables one by one, with a test that each has the tag, closes that gap |
| Bronze and quarantine are closed to people | Raw payloads cannot be masked in part. They are also tagged, so a grant made by mistake shows `******` |
| Contract checked in CI **and** on every file | CI catches planned changes. A partner can also change the API without a pull request |
| Gold is always rebuilt as a whole from Silver | An erased customer leaves the totals, and there is no second deletion rule to maintain |
| One job at a time, with a lock in a Delta table | `max_concurrent_runs` stops a job from overlapping itself, not another job. A pipeline run that had already read Bronze could write an erased person back |
| Records are checked at least as strictly as Spark casts | A value that passes the check and then fails a `CAST` would stop every later run, because Bronze keeps it |

## Where this differs from the first plan

Checking the plan against the Databricks documentation (December 2026) and running it changed several things.

| Plan | What is built | Reason |
|---|---|---|
| Masks exempt only `fraud_investigators` | `governance_pipeline` is exempt as well | Policies also apply to the jobs. The deletion job would have looked up a masked email, found nothing and reported success |
| Ticket `body` is swapped for a redacted copy | `body` is hidden, and `body_redacted` is a separate column | A swap needs a policy that matches two columns, and such a policy switches off when one is missing |
| Fallback attaches "the same functions" to columns | The fallback has its own functions that check the caller | A mask attached to a column has no `EXCEPT`, so it would also hide the data from investigators |
| `SET TAG ON COLUMN` | `ALTER TABLE ... SET TAGS` | `SET TAG` raises an error if the tag is already there, so a second deployment would fail |
| Delete rows, then `VACUUM` | Statistics are limited to chosen columns as well | Delta copies the lowest and highest value of each column into its log, and `VACUUM` does not clean the log |
| Delete by `customer_id` | Every email and phone the person ever had | Partner orders only carry an email, and people change theirs |
| Gate runs only when `contracts/` changes | Gate always runs | A required check that never starts blocks unrelated pull requests |

## The local stand-in

`local_uc/` reads the same `.sql` files that are deployed. It parses tags, functions, policies and grants, and
rewrites each query so that every table is replaced by what that person may see. DuckDB runs the query and
delta-rs stores real Delta tables, so time travel and old files behave as they would in a lakehouse.

It refuses anything it does not understand. What it cannot show:

- **Deletion vectors.** Local deletes rewrite files straight away, so `REORG ... APPLY (PURGE)` is accepted and
  does nothing. On Databricks it is needed.
- **Permissions of the platform itself**, such as who may create governed tags.
- **Delay.** On Databricks a new tag can take a few minutes to have an effect.
- **Speed.** Local timings say nothing about a warehouse.

## Limits to know about

- **Masking is not anonymity.** Analysts keep `customer_id` and `city`, and can count small groups. They are
  staff with a business need, and every read is in the audit query.
- **Names inside ticket text are not redacted**, and are not searched for during erasure, because many people
  share a name.
- **Owners and admins can change policies.** Keep that group small and review its membership.
- **Files pass through the driver.** Landing files are checked in Python, one at a time. That suits hourly
  partner files, not very large ones.
- **A partner can send an erased person's order again.** It would be loaded as a new order. Tell the partner
  when a request is completed.
- **The job lock is a lease.** Nothing renews it, so a task that takes the lock must time out within the hour. A test
  checks the timeouts in `jobs.yml`. SQL that someone runs by hand does not take the lock.
- **UTC business dates vs `Asia/Kolkata` cron schedule.** Spark sessions and `engine.now()` run in UTC, while
  job schedules fire in `Asia/Kolkata` (`+05:30`), so `order_date`, `due_date` and `hold_until` follow UTC
  rather than IST midnight.
- **Order region scoping is an open policy decision.** `silver.orders.region` (and `gold.fact_orders`) currently
  uses the delivery city (`o.city`), while `silver.customers` and `silver.support_tickets` use the customer's
  home region. Confirm home-vs-delivery entitlement before production use.
- **Delta log retention.** Tables set `delta.logRetentionDuration = 'interval 30 days'`, keeping transaction
  log metadata for 30 days even though purged data files are removed after the 7-day
  `delta.deletedFileRetentionDuration` window.
