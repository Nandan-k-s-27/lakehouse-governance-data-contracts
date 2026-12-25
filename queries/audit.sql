-- Who read the customer table in the last seven days? The first question after a breach.
-- Lineage records every read, including ones that wrote nothing (target is null).
SELECT
    created_by,
    COUNT(*) AS reads,
    MIN(event_time) AS first_read,
    MAX(event_time) AS last_read,
    COUNT(DISTINCT target_table_full_name) AS tables_written_from_it
FROM system.access.table_lineage
WHERE source_table_full_name = '${catalog}.silver.customers'
  AND event_date >= current_date() - INTERVAL 7 DAYS
GROUP BY created_by
ORDER BY reads DESC, created_by;
