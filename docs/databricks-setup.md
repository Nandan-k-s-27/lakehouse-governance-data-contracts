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

## Deploy from GitHub

`.github/workflows/deploy.yml` does steps 3 and 5. It is started by hand and only runs from `main`. The persona tests
need data, so do step 4 before the first run. Create an environment called `production` with a required reviewer and:

| Name | Kind | Value |
|---|---|---|
| `DATABRICKS_HOST` | Variable | Workspace address |
| `DATABRICKS_HTTP_PATH` | Variable | HTTP path of the SQL warehouse for the persona tests |
| `ALERT_EMAIL` | Variable | Who hears about failed jobs |
| `PIPELINE_CLIENT_ID`, `PIPELINE_CLIENT_SECRET` | Variable, secret | The pipeline's service principal |
| `SOUTH_ANALYST_CLIENT_ID`, `SOUTH_ANALYST_CLIENT_SECRET` | Variable, secret | Test identity in `south_analysts` |
| `FRAUD_INVESTIGATOR_CLIENT_ID`, `FRAUD_INVESTIGATOR_CLIENT_SECRET` | Variable, secret | Test identity in `fraud_investigators` |
| `NEWCOMER_CLIENT_ID`, `NEWCOMER_CLIENT_SECRET` | Variable, secret | Test identity in no group |
| `CATALOG`, `POLICY_MODE` | Variable, optional | Default to `lake` and `abac` |

Then protect `main` and make the checks of the `pull-request` and `contract-gate` workflows required.

## Compare the scanner

Switch on Data Classification for the catalog, with automatic tagging. After a day, run
`queries/classification.sql` to see which columns it missed and which it flagged wrongly.
