-- Queries behind the charts in docs/charts
(SELECT 'country' AS chart, l.country AS label, COUNT(*) AS n
 FROM jobscope_dbx.gold.fact_jobs f
 JOIN jobscope_dbx.gold.dim_location l ON f.location_key = l.location_key
 GROUP BY l.country ORDER BY n DESC LIMIT 8)
UNION ALL
(SELECT 'company_egypt', c.company_name, COUNT(*)
 FROM jobscope_dbx.gold.fact_jobs f
 JOIN jobscope_dbx.gold.dim_company c ON f.company_key = c.company_key
 JOIN jobscope_dbx.gold.dim_location l ON f.location_key = l.location_key
 WHERE l.is_egypt GROUP BY c.company_name ORDER BY 3 DESC LIMIT 10)
UNION ALL
(SELECT 'skill', skill, SUM(jobs)
 FROM jobscope_dbx.gold.vw_skill_demand GROUP BY skill ORDER BY 3 DESC LIMIT 10);

-- Postings per day
SELECT d.date, COUNT(*) AS n
FROM jobscope_dbx.gold.fact_jobs f
JOIN jobscope_dbx.gold.dim_date d ON f.date_key = d.date_key
GROUP BY d.date ORDER BY d.date;
