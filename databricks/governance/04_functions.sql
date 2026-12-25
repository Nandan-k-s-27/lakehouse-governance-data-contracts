-- Each function does one thing and knows nothing about who is asking. Policies decide that.
CREATE OR REPLACE FUNCTION ${catalog}.governance.mask_tail(value STRING, keep INT) RETURNS STRING
RETURN CASE
  WHEN value IS NULL THEN NULL
  WHEN keep <= 0 OR length(value) <= keep * 2 THEN '******'
  ELSE concat('******', right(value, keep))
END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.mask_all(value STRING) RETURNS STRING
RETURN CASE WHEN value IS NULL THEN NULL ELSE '******' END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.hide_date(value DATE) RETURNS DATE
RETURN CAST(NULL AS DATE);

CREATE OR REPLACE FUNCTION ${catalog}.governance.is_south(region STRING) RETURNS BOOLEAN
RETURN region = 'SOUTH';

CREATE OR REPLACE FUNCTION ${catalog}.governance.always_false(region STRING) RETURNS BOOLEAN
RETURN FALSE;
