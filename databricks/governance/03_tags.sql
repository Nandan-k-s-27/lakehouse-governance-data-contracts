-- Generated from labels.yml by `lakegov render-tags`. Do not edit.

CREATE GOVERNED TAG sensitivity DESCRIPTION 'How far a column may travel. See docs/policy.md' VALUES ('confidential', 'internal', 'public', 'restricted');
CREATE GOVERNED TAG pii DESCRIPTION 'Kind of personal data in the column' VALUES ('address', 'birth_date', 'email', 'free_text', 'identifier', 'name', 'phone', 'raw_payload');
CREATE GOVERNED TAG geo_scope DESCRIPTION 'Column that row filters use to limit people to a region' VALUES ('region');

ALTER TABLE ${catalog}.bronze.customers_raw ALTER COLUMN record_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.customers_raw ALTER COLUMN payload SET TAGS ('sensitivity' = 'restricted', 'pii' = 'raw_payload');
ALTER TABLE ${catalog}.bronze.customers_raw ALTER COLUMN source_file SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.customers_raw ALTER COLUMN ingested_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.bronze.orders_raw ALTER COLUMN record_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.orders_raw ALTER COLUMN payload SET TAGS ('sensitivity' = 'restricted', 'pii' = 'raw_payload');
ALTER TABLE ${catalog}.bronze.orders_raw ALTER COLUMN source_file SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.orders_raw ALTER COLUMN ingested_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.bronze.support_tickets_raw ALTER COLUMN record_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.support_tickets_raw ALTER COLUMN payload SET TAGS ('sensitivity' = 'restricted', 'pii' = 'raw_payload');
ALTER TABLE ${catalog}.bronze.support_tickets_raw ALTER COLUMN source_file SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.support_tickets_raw ALTER COLUMN ingested_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.bronze.consents_raw ALTER COLUMN record_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.consents_raw ALTER COLUMN payload SET TAGS ('sensitivity' = 'restricted', 'pii' = 'raw_payload');
ALTER TABLE ${catalog}.bronze.consents_raw ALTER COLUMN source_file SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.bronze.consents_raw ALTER COLUMN ingested_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.quarantine.rejected_records ALTER COLUMN record_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.quarantine.rejected_records ALTER COLUMN source SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.quarantine.rejected_records ALTER COLUMN payload SET TAGS ('sensitivity' = 'restricted', 'pii' = 'raw_payload');
ALTER TABLE ${catalog}.quarantine.rejected_records ALTER COLUMN reasons SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.quarantine.rejected_records ALTER COLUMN source_file SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.quarantine.rejected_records ALTER COLUMN rejected_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.silver.customers ALTER COLUMN customer_id SET TAGS ('sensitivity' = 'restricted', 'pii' = 'identifier');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN full_name SET TAGS ('sensitivity' = 'restricted', 'pii' = 'name');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN email SET TAGS ('sensitivity' = 'restricted', 'pii' = 'email');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN phone SET TAGS ('sensitivity' = 'restricted', 'pii' = 'phone');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN birth_date SET TAGS ('sensitivity' = 'restricted', 'pii' = 'birth_date');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN address SET TAGS ('sensitivity' = 'restricted', 'pii' = 'address');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN city SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN region SET TAGS ('sensitivity' = 'internal', 'geo_scope' = 'region');
ALTER TABLE ${catalog}.silver.customers ALTER COLUMN updated_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.silver.orders ALTER COLUMN order_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.silver.orders ALTER COLUMN customer_id SET TAGS ('sensitivity' = 'restricted', 'pii' = 'identifier');
ALTER TABLE ${catalog}.silver.orders ALTER COLUMN customer_email SET TAGS ('sensitivity' = 'restricted', 'pii' = 'email');
ALTER TABLE ${catalog}.silver.orders ALTER COLUMN city SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.silver.orders ALTER COLUMN region SET TAGS ('sensitivity' = 'internal', 'geo_scope' = 'region');
ALTER TABLE ${catalog}.silver.orders ALTER COLUMN amount SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.silver.orders ALTER COLUMN order_ts SET TAGS ('sensitivity' = 'confidential');

ALTER TABLE ${catalog}.silver.support_tickets ALTER COLUMN ticket_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.silver.support_tickets ALTER COLUMN customer_id SET TAGS ('sensitivity' = 'restricted', 'pii' = 'identifier');
ALTER TABLE ${catalog}.silver.support_tickets ALTER COLUMN region SET TAGS ('sensitivity' = 'internal', 'geo_scope' = 'region');
ALTER TABLE ${catalog}.silver.support_tickets ALTER COLUMN body SET TAGS ('sensitivity' = 'restricted', 'pii' = 'free_text');
ALTER TABLE ${catalog}.silver.support_tickets ALTER COLUMN body_redacted SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.silver.support_tickets ALTER COLUMN created_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.silver.consents ALTER COLUMN consent_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.silver.consents ALTER COLUMN customer_id SET TAGS ('sensitivity' = 'restricted', 'pii' = 'identifier');
ALTER TABLE ${catalog}.silver.consents ALTER COLUMN purpose SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.silver.consents ALTER COLUMN given_at SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.silver.consents ALTER COLUMN withdrawn_at SET TAGS ('sensitivity' = 'confidential');

ALTER TABLE ${catalog}.gold.fact_orders ALTER COLUMN order_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.gold.fact_orders ALTER COLUMN customer_id SET TAGS ('sensitivity' = 'restricted', 'pii' = 'identifier');
ALTER TABLE ${catalog}.gold.fact_orders ALTER COLUMN city SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.gold.fact_orders ALTER COLUMN region SET TAGS ('sensitivity' = 'internal', 'geo_scope' = 'region');
ALTER TABLE ${catalog}.gold.fact_orders ALTER COLUMN amount SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.gold.fact_orders ALTER COLUMN order_date SET TAGS ('sensitivity' = 'confidential');

ALTER TABLE ${catalog}.gold.daily_sales ALTER COLUMN order_date SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.gold.daily_sales ALTER COLUMN region SET TAGS ('sensitivity' = 'internal', 'geo_scope' = 'region');
ALTER TABLE ${catalog}.gold.daily_sales ALTER COLUMN orders SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.gold.daily_sales ALTER COLUMN revenue SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.governance.city_regions ALTER COLUMN city SET TAGS ('sensitivity' = 'public');
ALTER TABLE ${catalog}.governance.city_regions ALTER COLUMN region SET TAGS ('sensitivity' = 'public');

ALTER TABLE ${catalog}.governance.job_lock ALTER COLUMN name SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.job_lock ALTER COLUMN holder SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.job_lock ALTER COLUMN expires_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.governance.ingestion_log ALTER COLUMN source_file SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.ingestion_log ALTER COLUMN source SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.ingestion_log ALTER COLUMN rows_accepted SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.ingestion_log ALTER COLUMN rows_rejected SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.ingestion_log ALTER COLUMN status SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.ingestion_log ALTER COLUMN is_fresh SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.ingestion_log ALTER COLUMN ingested_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN request_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN customer_id SET TAGS ('sensitivity' = 'restricted', 'pii' = 'identifier');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN requester SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN reason SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN status SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN requested_at SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN due_date SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN notice_sent_at SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN hold_until SET TAGS ('sensitivity' = 'confidential');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN erased_at SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_requests ALTER COLUMN verified_at SET TAGS ('sensitivity' = 'internal');

ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN request_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN run_id SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN phase SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN object_name SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN records_affected SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN result SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN detail SET TAGS ('sensitivity' = 'internal');
ALTER TABLE ${catalog}.governance.deletion_evidence ALTER COLUMN recorded_at SET TAGS ('sensitivity' = 'internal');
