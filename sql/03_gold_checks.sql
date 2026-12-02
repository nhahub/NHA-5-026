-- Gold: star schema in jobscope_dbx.gold
SHOW TABLES IN jobscope_dbx.gold;

SELECT table_name, table_type
FROM jobscope_dbx.information_schema.tables
WHERE table_schema = 'gold' ORDER BY table_name;

-- Row counts
SELECT 'fact_jobs' AS tbl, COUNT(*) AS n FROM jobscope_dbx.gold.fact_jobs
UNION ALL SELECT 'dim_company', COUNT(*) FROM jobscope_dbx.gold.dim_company
UNION ALL SELECT 'dim_location', COUNT(*) FROM jobscope_dbx.gold.dim_location
UNION ALL SELECT 'dim_date', COUNT(*) FROM jobscope_dbx.gold.dim_date
UNION ALL SELECT 'dim_role', COUNT(*) FROM jobscope_dbx.gold.dim_role
UNION ALL SELECT 'bridge_job_skill', COUNT(*) FROM jobscope_dbx.gold.bridge_job_skill;

-- Referential integrity: every fact key must match a dimension (expect 0 orphans)
SELECT COUNT(*) AS jobs,
       SUM(CASE WHEN c.company_key IS NULL THEN 1 ELSE 0 END) AS no_company,
       SUM(CASE WHEN l.location_key IS NULL THEN 1 ELSE 0 END) AS no_location,
       SUM(CASE WHEN r.role_key IS NULL THEN 1 ELSE 0 END) AS no_role,
       SUM(CASE WHEN d.date_key IS NULL THEN 1 ELSE 0 END) AS no_date
FROM jobscope_dbx.gold.fact_jobs f
LEFT JOIN jobscope_dbx.gold.dim_company c  ON f.company_key  = c.company_key
LEFT JOIN jobscope_dbx.gold.dim_location l ON f.location_key = l.location_key
LEFT JOIN jobscope_dbx.gold.dim_role r     ON f.role_key     = r.role_key
LEFT JOIN jobscope_dbx.gold.dim_date d     ON f.date_key     = d.date_key;

-- View definition
SHOW CREATE TABLE jobscope_dbx.gold.vw_skill_demand;
