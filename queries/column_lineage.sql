-- Where does the raw customer payload, and so every email address in it, end up?
WITH RECURSIVE edges AS (
    SELECT DISTINCT
        concat(source_table_full_name, '.', source_column_name) AS source,
        concat(target_table_full_name, '.', target_column_name) AS target
    FROM system.access.column_lineage
    WHERE event_date >= current_date() - INTERVAL 30 DAYS
      AND source_table_full_name IS NOT NULL
      AND target_table_full_name IS NOT NULL
      AND source_table_full_name <> target_table_full_name
),
downstream (column_name, hops) AS (
    SELECT '${catalog}.bronze.customers_raw.payload', 0
    UNION ALL
    SELECT e.target, d.hops + 1
    FROM downstream AS d
    JOIN edges AS e ON e.source = d.column_name
    WHERE d.hops < 6
)
SELECT column_name, MIN(hops) AS hops
FROM downstream
GROUP BY column_name
ORDER BY hops, column_name;
