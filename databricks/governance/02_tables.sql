-- delta.dataSkippingStatsColumns matters for privacy, not only for speed. By default Delta copies the
-- smallest and largest value of each column into the transaction log, where VACUUM never looks. Listing
-- the columns keeps emails, phones and payloads out of the log.

CREATE TABLE IF NOT EXISTS ${catalog}.bronze.customers_raw (
  record_id STRING,
  payload STRING,
  source_file STRING,
  ingested_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'source_file,ingested_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.bronze.orders_raw (
  record_id STRING,
  payload STRING,
  source_file STRING,
  ingested_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'source_file,ingested_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.bronze.support_tickets_raw (
  record_id STRING,
  payload STRING,
  source_file STRING,
  ingested_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'source_file,ingested_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.bronze.consents_raw (
  record_id STRING,
  payload STRING,
  source_file STRING,
  ingested_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'source_file,ingested_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.quarantine.rejected_records (
  record_id STRING,
  source STRING,
  payload STRING,
  reasons STRING,
  source_file STRING,
  rejected_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'source_file,rejected_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.silver.customers (
  customer_id BIGINT,
  full_name STRING,
  email STRING,
  phone STRING,
  birth_date DATE,
  address STRING,
  city STRING,
  region STRING,
  updated_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'customer_id,region,updated_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.silver.orders (
  order_id STRING,
  customer_id BIGINT,
  customer_email STRING,
  city STRING,
  region STRING,
  amount DECIMAL(12,2),
  order_ts TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'order_id,customer_id,region,order_ts'
);

CREATE TABLE IF NOT EXISTS ${catalog}.silver.support_tickets (
  ticket_id STRING,
  customer_id BIGINT,
  region STRING,
  body STRING,
  body_redacted STRING,
  created_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'ticket_id,customer_id,region,created_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.silver.consents (
  consent_id STRING,
  customer_id BIGINT,
  purpose STRING,
  given_at TIMESTAMP,
  withdrawn_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'consent_id,customer_id,given_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.gold.fact_orders (
  order_id STRING,
  customer_id BIGINT,
  city STRING,
  region STRING,
  amount DECIMAL(12,2),
  order_date DATE
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'order_id,customer_id,region,order_date'
);

CREATE TABLE IF NOT EXISTS ${catalog}.gold.daily_sales (
  order_date DATE,
  region STRING,
  orders BIGINT,
  revenue DECIMAL(18,2)
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'order_date,region'
);

CREATE TABLE IF NOT EXISTS ${catalog}.governance.city_regions (
  city STRING,
  region STRING
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'city'
);

CREATE TABLE IF NOT EXISTS ${catalog}.governance.ingestion_log (
  source_file STRING,
  source STRING,
  rows_accepted BIGINT,
  rows_rejected BIGINT,
  status STRING,
  is_fresh BOOLEAN,
  ingested_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'source_file,ingested_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.governance.deletion_requests (
  request_id STRING,
  customer_id BIGINT,
  requester STRING,
  reason STRING,
  status STRING,
  requested_at TIMESTAMP,
  due_date DATE,
  notice_sent_at TIMESTAMP,
  hold_until DATE,
  erased_at TIMESTAMP,
  verified_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'request_id,requested_at'
);

CREATE TABLE IF NOT EXISTS ${catalog}.governance.deletion_evidence (
  request_id STRING,
  run_id STRING,
  phase STRING,
  object_name STRING,
  records_affected BIGINT,
  result STRING,
  detail STRING,
  recorded_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.appendOnly' = 'true',
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'request_id,recorded_at'
);

-- One row, held by the job that is changing the lake. See lakegov/lock.py.
CREATE TABLE IF NOT EXISTS ${catalog}.governance.job_lock (
  name STRING,
  holder STRING,
  expires_at TIMESTAMP
) USING DELTA TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days',
  'delta.dataSkippingStatsColumns' = 'name'
);

-- Adds the row once. A deployment must not take the lock away from a running job.
MERGE INTO ${catalog}.governance.job_lock AS t
USING (SELECT 'lake' AS name) AS s ON t.name = s.name
WHEN NOT MATCHED THEN INSERT (name) VALUES (s.name);

INSERT OVERWRITE ${catalog}.governance.city_regions VALUES
  ('Delhi', 'NORTH'),
  ('Jaipur', 'NORTH'),
  ('Lucknow', 'NORTH'),
  ('Bengaluru', 'SOUTH'),
  ('Chennai', 'SOUTH'),
  ('Hyderabad', 'SOUTH'),
  ('Kochi', 'SOUTH'),
  ('Kolkata', 'EAST'),
  ('Bhubaneswar', 'EAST'),
  ('Mumbai', 'WEST'),
  ('Pune', 'WEST'),
  ('Ahmedabad', 'WEST');
