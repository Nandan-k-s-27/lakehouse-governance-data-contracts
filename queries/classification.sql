-- Compares Databricks Data Classification (class.* tags, needs automatic tagging switched on) with our
-- own labels. Rows marked "missed" are recall problems, rows marked "extra" are precision problems.
WITH ours AS (
    SELECT schema_name, table_name, column_name, tag_value AS pii
    FROM ${catalog}.information_schema.column_tags
    WHERE tag_name = 'pii'
),
scanner AS (
    SELECT schema_name, table_name, column_name, MIN(tag_name) AS class
    FROM ${catalog}.information_schema.column_tags
    WHERE tag_name LIKE 'class.%'
    GROUP BY schema_name, table_name, column_name
)
SELECT
    COALESCE(o.schema_name, s.schema_name) AS schema_name,
    COALESCE(o.table_name, s.table_name) AS table_name,
    COALESCE(o.column_name, s.column_name) AS column_name,
    o.pii,
    s.class,
    CASE WHEN s.class IS NULL THEN 'missed' WHEN o.pii IS NULL THEN 'extra' ELSE 'agreed' END AS verdict
FROM ours AS o
FULL OUTER JOIN scanner AS s
    ON s.schema_name = o.schema_name AND s.table_name = o.table_name AND s.column_name = o.column_name
ORDER BY verdict, schema_name, table_name, column_name;
