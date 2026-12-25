-- Same results as the tag policies, for workspaces without governed tags. Because these are attached
-- to columns directly, each function has to ask who is calling.
CREATE OR REPLACE FUNCTION ${catalog}.governance.clear_or_hidden(value STRING) RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('fraud_investigators') OR is_account_group_member('governance_pipeline') THEN value
  WHEN value IS NULL THEN NULL ELSE '******' END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.clear_or_tail(value STRING, keep INT) RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('fraud_investigators') OR is_account_group_member('governance_pipeline') THEN value
  WHEN value IS NULL THEN NULL
  WHEN keep <= 0 OR length(value) <= keep * 2 THEN '******'
  ELSE concat('******', right(value, keep)) END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.clear_or_no_date(value DATE) RETURNS DATE
RETURN CASE
  WHEN is_account_group_member('fraud_investigators') OR is_account_group_member('governance_pipeline') THEN value
  ELSE CAST(NULL AS DATE) END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.south_only(region STRING) RETURNS BOOLEAN
RETURN CASE
  WHEN is_account_group_member('south_analysts') THEN region = 'SOUTH'
  WHEN is_account_group_member('fraud_investigators') OR is_account_group_member('governance_pipeline') THEN TRUE
  ELSE FALSE END;
