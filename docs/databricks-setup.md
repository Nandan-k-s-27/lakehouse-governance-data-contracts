# Running it on Databricks

Nothing here has been run in a workspace yet. Check the first table before anything else.

## Day one checks

| Check | How | If it fails |
|---|---|---|
| Governed tags | `CREATE GOVERNED TAG day_one VALUES ('x')`, then `DROP GOVERNED TAG day_one` | Set `policy_mode` to `manual` |
| System tables | `SELECT 1 FROM system.access.table_lineage LIMIT 1` | Use the Lineage tab in Catalog Explorer |
| Time travel on tables with policies | `SELECT 1 FROM … VERSION AS OF 0` as the pipeline identity, after deploying | Switch on the beta "Time Travel on UC Managed Tables with Attribute-Based Access Controls", which also requires `delta.columnMapping.mode = 'name'` and catalog-managed commits on the tables (not yet added to `02_tables.sql`). Check on day one before prod; without them, `verify` reports `NOT_CHECKABLE` |

`manual` mode gives the same access results. The one loss is proof: Databricks does not allow time travel on
tables with an attached filter or mask, so `verify` will not mark a request as verified.

## Set up

1. Create the catalog `lake`, and the account groups `governance_pipeline`, `south_analysts` and
   `fraud_investigators`.
2. Create four service principals: the pipeline, one per group for the other two, and `newcomer` in no group.
   Give the pipeline `MANAGE` and `CREATE SCHEMA` on the catalog, and the right to create governed tags. Give the
   other three `CAN USE` on a SQL warehouse.
3. Deploy:

   ```bash
   databricks bundle deploy --target prod --var alert_email=you@example.com --var pipeline_principal=<application id>
   databricks bundle run deploy_governance --target prod
   ```

4. Copy files to `/Volumes/lake/landing/files/<source>/` and run the `pipeline` job.
5. Test as the real identities. An administrator's own query proves nothing.

   ```bash
   export LAKEGOV_TARGET=databricks DATABRICKS_HOST=… DATABRICKS_HTTP_PATH=…
   export SOUTH_ANALYST_CLIENT_ID=… SOUTH_ANALYST_CLIENT_SECRET=…    # same for FRAUD_INVESTIGATOR and NEWCOMER
   uv run pytest tests/personas/test_personas.py
   ```

`.github/workflows/deploy.yml` does steps 3 and 5. Run it from `main` against a workspace with seeded data
(step 4), configure the `production` environment with a required reviewer and secrets, and set `LAKEGOV_CATALOG`
to match `BUNDLE_VAR_catalog` (the workflow derives both from `vars.CATALOG`, defaulting to `lake`, and passes
`BUNDLE_VAR_policy_mode` from `vars.POLICY_MODE`, defaulting to `abac`).

## Compare the scanner

Switch on Data Classification for the catalog, with automatic tagging. After a day, run
`queries/classification.sql` to see which columns it missed and which it flagged wrongly.
