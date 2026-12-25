-- Everything upstream of the report table, with its distance. Works for any table: change the first name.
-- Reads system.access, which only account admins can query until they grant access.
WITH RECURSIVE edges AS (
    SELECT DISTINCT source_table_full_name AS source, target_table_full_name AS target
    FROM system.access.table_lineage
    WHERE event_date >= current_date() - INTERVAL 30 DAYS
      AND source_table_full_name IS NOT NULL
      AND target_table_full_name IS NOT NULL
      AND source_table_full_name <> target_table_full_name
),
upstream (table_name, hops, path) AS (
    SELECT '${catalog}.gold.daily_sales', 0, array('${catalog}.gold.daily_sales')
    UNION ALL
    SELECT e.source, u.hops + 1, concat(u.path, array(e.source))
    FROM upstream AS u
    JOIN edges AS e ON e.target = u.table_name
    WHERE u.hops < 6
      AND NOT array_contains(u.path, e.source)
)
SELECT table_name, MIN(hops) AS hops
FROM upstream
GROUP BY table_name
ORDER BY hops, table_name;
