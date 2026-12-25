-- Run by the pipeline's service principal, which then owns everything it creates.
CREATE SCHEMA IF NOT EXISTS ${catalog}.landing;
CREATE SCHEMA IF NOT EXISTS ${catalog}.bronze;
CREATE SCHEMA IF NOT EXISTS ${catalog}.quarantine;
CREATE SCHEMA IF NOT EXISTS ${catalog}.silver;
CREATE SCHEMA IF NOT EXISTS ${catalog}.gold;
CREATE SCHEMA IF NOT EXISTS ${catalog}.governance;

CREATE VOLUME IF NOT EXISTS ${catalog}.landing.files;
-- Identifiers of people being erased. A volume keeps no old versions, so a removed file is gone.
CREATE VOLUME IF NOT EXISTS ${catalog}.governance.erasure_work;
