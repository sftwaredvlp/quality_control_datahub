-- Basic row count > 0
SELECT CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END AS rowcount_violation
FROM qcdh.production_quality_fact;

-- Null key violations
SELECT COUNT(*) AS null_key_violations
FROM qcdh.production_quality_fact
WHERE batch_id IS NULL OR product_id IS NULL;

-- Duplicate key check
WITH d AS (
    SELECT batch_id, product_id, event_timestamp, COUNT(*) c
    FROM qcdh.production_quality_fact
    GROUP BY 1,2,3 HAVING COUNT(*) > 1
)
SELECT COUNT(*) AS duplicate_rows FROM d;

-- Negative measure anomalies (any negative considered anomaly here)
SELECT 
    SUM(CASE WHEN measure_1 < 0 THEN 1 ELSE 0 END) AS neg_m1,
    SUM(CASE WHEN measure_2 < 0 THEN 1 ELSE 0 END) AS neg_m2,
    SUM(CASE WHEN measure_3 < 0 THEN 1 ELSE 0 END) AS neg_m3
FROM qcdh.production_quality_fact;
