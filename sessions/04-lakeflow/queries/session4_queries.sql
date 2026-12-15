-- Session 4 · the presenter's verification queries. Run each one in the SQL editor (select it, then Run).
-- Catalog not workspace? Replace workspace. with yours.

-- Q1 · Row counts of the four bronze/silver tables.
-- After batches 1+2: 1160 · 1156 · 1150 · 1155. After batch 3: 1451 · 1447 · 1439 · 1446.
SELECT 'bronze.inventory' AS table_name, COUNT(*) AS row_count FROM workspace.bronze.inventory UNION ALL
SELECT 'silver.inventory', COUNT(*) FROM workspace.silver.inventory UNION ALL
SELECT 'silver.inventory_current', COUNT(*) FROM workspace.silver.inventory_current UNION ALL
SELECT 'silver.inventory_history', COUNT(*) FROM workspace.silver.inventory_history;   -- Q1

-- Q1b · The bronze rows that silver dropped (a DROP ROW data quality rule left them out).
-- After batches 1+2: 4 rows, R000035 · R000124 · R000578 · R001155. After batch 3: the same 4 rows.
SELECT b.report_id, b.franchiseID, b.report_date, b.product, b.baked_units, b.sold_units, b.wasted_units
FROM workspace.bronze.inventory b LEFT ANTI JOIN workspace.silver.inventory s ON b.report_id = s.report_id
ORDER BY b.report_id;   -- Q1b: rows dropped by silver

-- Q2 · Incomplete store-days: fewer than the 6 products reported.
-- After batches 1+2: 4 rows, all on 23 Nov. After batch 3: 3 rows (Sapporo Sweets re-sent its missing report).
SELECT report_date, franchiseID, store_name, products_reported, baked_units, wasted_units, waste_rate_pct
FROM workspace.gold.waste_by_store_day WHERE products_reported <> 6 ORDER BY report_date, franchiseID;   -- Q2

-- Q3 · A corrected report: Tokyo Treats, 24 Nov, Golden Gate Ginger, current version (SCD Type 1) vs history (SCD Type 2).
-- After batches 1+2: current wasted 7, history 2 -> 7. After batch 3: current wasted 5, history 2 -> 7 -> 5.
SELECT 'current (SCD Type 1)' AS version_of, report_id, wasted_units, NULL AS __START_AT, NULL AS __END_AT
FROM workspace.silver.inventory_current WHERE franchiseID = 3000001 AND report_date = '2026-11-24' AND product = 'Golden Gate Ginger'
UNION ALL SELECT 'history (SCD Type 2)', report_id, wasted_units, __START_AT, __END_AT
FROM workspace.silver.inventory_history WHERE franchiseID = 3000001 AND report_date = '2026-11-24' AND product = 'Golden Gate Ginger'
ORDER BY version_of, __START_AT;   -- Q3
