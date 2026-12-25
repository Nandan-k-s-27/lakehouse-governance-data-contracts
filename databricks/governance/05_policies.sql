-- Policies match tags, so a new table with a tagged column is protected without a new policy.
-- They sit on the catalog rather than on silver, so Gold and any later schema are covered too.
--
-- governance_pipeline is exempt from every mask. If it were not, the pipeline would build Gold from
-- masked values, and the deletion job would look for a masked email, find nothing and report success.
--
-- Every policy matches exactly one column. A policy applies only when all of its MATCH COLUMNS are
-- found, so one that also needed a "redacted copy" column would silently switch off on a table
-- without that column.

CREATE OR REPLACE POLICY mask_name
ON CATALOG ${catalog}
COMMENT 'Names are hidden'
COLUMN MASK ${catalog}.governance.mask_all
TO `account users` EXCEPT `fraud_investigators`, `governance_pipeline`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'name') AS full_name
ON COLUMN full_name;

CREATE OR REPLACE POLICY mask_address
ON CATALOG ${catalog}
COMMENT 'Addresses are hidden'
COLUMN MASK ${catalog}.governance.mask_all
TO `account users` EXCEPT `fraud_investigators`, `governance_pipeline`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'address') AS address
ON COLUMN address;

CREATE OR REPLACE POLICY mask_email
ON CATALOG ${catalog}
COMMENT 'Only the last four characters, which is the end of the domain'
COLUMN MASK ${catalog}.governance.mask_tail
TO `account users` EXCEPT `fraud_investigators`, `governance_pipeline`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'email') AS email
ON COLUMN email
USING COLUMNS (4);

CREATE OR REPLACE POLICY mask_phone
ON CATALOG ${catalog}
COMMENT 'Two digits, not four: four digits and a city can identify someone'
COLUMN MASK ${catalog}.governance.mask_tail
TO `account users` EXCEPT `fraud_investigators`, `governance_pipeline`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'phone') AS phone
ON COLUMN phone
USING COLUMNS (2);

CREATE OR REPLACE POLICY mask_birth_date
ON CATALOG ${catalog}
COMMENT 'Birth dates are hidden'
COLUMN MASK ${catalog}.governance.hide_date
TO `account users` EXCEPT `fraud_investigators`, `governance_pipeline`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'birth_date') AS birth_date
ON COLUMN birth_date;

CREATE OR REPLACE POLICY mask_free_text
ON CATALOG ${catalog}
COMMENT 'Text people typed, and raw payloads. Analysts read body_redacted'
COLUMN MASK ${catalog}.governance.mask_all
TO `account users` EXCEPT `fraud_investigators`, `governance_pipeline`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'free_text') OR has_tag_value('pii', 'raw_payload') AS body
ON COLUMN body;

CREATE OR REPLACE POLICY south_rows_only
ON CATALOG ${catalog}
COMMENT 'South analysts see the South region only'
ROW FILTER ${catalog}.governance.is_south
TO `south_analysts`
FOR TABLES
MATCH COLUMNS has_tag_value('geo_scope', 'region') AS region
USING COLUMNS (region);

CREATE OR REPLACE POLICY deny_other_regions
ON CATALOG ${catalog}
COMMENT 'Any group without an explicit region policy sees no rows'
ROW FILTER ${catalog}.governance.always_false
TO `account users` EXCEPT `south_analysts`, `fraud_investigators`, `governance_pipeline`
FOR TABLES
MATCH COLUMNS has_tag_value('geo_scope', 'region') AS region
USING COLUMNS (region);
