-- Run with COMPUTE_WH available. The expected totals assume only the sample batch.
SELECT * FROM ABY_S3_LAB.PUBLIC.SHIFT_COSTS ORDER BY SHIFT_ID;

-- Expected 5 / 5 / 40 / 1710.00 on the first run and an unchanged rerun.
SELECT COUNT(*) AS total_shifts, COUNT(DISTINCT shift_id) AS unique_shifts,
       SUM(hours) AS total_hours, SUM(total_cost) AS total_staffing_cost
FROM ABY_S3_LAB.PUBLIC.SHIFT_COSTS;

-- Both exception queries should return zero rows.
SELECT shift_id, COUNT(*) AS occurrences
FROM ABY_S3_LAB.PUBLIC.SHIFT_COSTS
GROUP BY shift_id HAVING COUNT(*) > 1;

SELECT * FROM ABY_S3_LAB.PUBLIC.SHIFT_COSTS
WHERE shift_id IS NULL OR NULLIF(TRIM(hospital), '') IS NULL
   OR hours IS NULL OR hours <= 0 OR hourly_rate IS NULL OR hourly_rate <= 0
   OR total_cost IS NULL OR total_cost <> hours * hourly_rate;

-- Management report. North has two shifts and 14 hours.
SELECT hospital, COUNT(*) AS shifts, SUM(hours) AS hours_worked,
       SUM(total_cost) AS cost_cad
FROM ABY_S3_LAB.PUBLIC.SHIFT_COSTS GROUP BY hospital ORDER BY cost_cad DESC;
