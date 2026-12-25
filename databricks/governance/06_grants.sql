-- Runs last. Nobody can read a table before its tags and policies exist.
-- Analysts get named tables, never a whole schema: a new table stays closed until someone reviews it.
-- Nobody but the pipeline is granted anything on landing, bronze, quarantine or governance.
GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, READ VOLUME, WRITE VOLUME ON CATALOG ${catalog} TO `governance_pipeline`;

GRANT USE CATALOG ON CATALOG ${catalog} TO `south_analysts`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.silver TO `south_analysts`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.gold TO `south_analysts`;
GRANT SELECT ON TABLE ${catalog}.silver.customers TO `south_analysts`;
GRANT SELECT ON TABLE ${catalog}.silver.orders TO `south_analysts`;
GRANT SELECT ON TABLE ${catalog}.silver.support_tickets TO `south_analysts`;
GRANT SELECT ON TABLE ${catalog}.gold.fact_orders TO `south_analysts`;
GRANT SELECT ON TABLE ${catalog}.gold.daily_sales TO `south_analysts`;

GRANT USE CATALOG ON CATALOG ${catalog} TO `fraud_investigators`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.silver TO `fraud_investigators`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.gold TO `fraud_investigators`;
GRANT SELECT ON TABLE ${catalog}.silver.customers TO `fraud_investigators`;
GRANT SELECT ON TABLE ${catalog}.silver.orders TO `fraud_investigators`;
GRANT SELECT ON TABLE ${catalog}.silver.support_tickets TO `fraud_investigators`;
GRANT SELECT ON TABLE ${catalog}.silver.consents TO `fraud_investigators`;
GRANT SELECT ON TABLE ${catalog}.gold.fact_orders TO `fraud_investigators`;
GRANT SELECT ON TABLE ${catalog}.gold.daily_sales TO `fraud_investigators`;
