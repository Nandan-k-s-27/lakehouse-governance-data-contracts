-- Generated from labels.yml by `lakegov render-tags`. Do not edit.
-- Used instead of 05_policies.sql when governed tags are not available.

ALTER TABLE ${catalog}.bronze.customers_raw ALTER COLUMN payload SET MASK ${catalog}.governance.clear_or_hidden;

ALTER TABLE ${catalog}.bronze.orders_raw ALTER COLUMN payload SET MASK ${catalog}.governance.clear_or_hidden;

ALTER TABLE ${catalog}.bronze.support_tickets_raw ALTER COLUMN payload SET MASK ${catalog}.governance.clear_or_hidden;

ALTER TABLE ${catalog}.bronze.consents_raw ALTER COLUMN payload SET MASK ${catalog}.governance.clear_or_hidden;

ALTER TABLE ${catalog}.quarantine.rejected_records ALTER COLUMN payload SET MASK ${catalog}.governance.clear_or_hidden;

ALTER TABLE ${catalog}.silver.customers ALTER COLUMN full_name SET MASK ${catalog}.governance.clear_or_hidden;
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN email SET MASK ${catalog}.governance.clear_or_tail USING COLUMNS (4);
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN phone SET MASK ${catalog}.governance.clear_or_tail USING COLUMNS (2);
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN birth_date SET MASK ${catalog}.governance.clear_or_no_date;
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN address SET MASK ${catalog}.governance.clear_or_hidden;
ALTER TABLE ${catalog}.silver.customers SET ROW FILTER ${catalog}.governance.south_only ON (region);

ALTER TABLE ${catalog}.silver.orders ALTER COLUMN customer_email SET MASK ${catalog}.governance.clear_or_tail USING COLUMNS (4);
ALTER TABLE ${catalog}.silver.orders SET ROW FILTER ${catalog}.governance.south_only ON (region);

ALTER TABLE ${catalog}.silver.support_tickets SET ROW FILTER ${catalog}.governance.south_only ON (region);
ALTER TABLE ${catalog}.silver.support_tickets ALTER COLUMN body SET MASK ${catalog}.governance.clear_or_hidden;

ALTER TABLE ${catalog}.gold.fact_orders SET ROW FILTER ${catalog}.governance.south_only ON (region);

ALTER TABLE ${catalog}.gold.daily_sales SET ROW FILTER ${catalog}.governance.south_only ON (region);
