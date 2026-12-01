-- JobScope: reporting views on the Gold layer (used by Power BI)

CREATE OR REPLACE VIEW jobscope_dbx.gold.vw_jobs AS
SELECT f.job_id, f.title, f.source, f.has_description, f.skills_count, f.min_years_experience, f.link,
       c.company_name AS company,
       l.country, l.governorate, l.city, l.is_egypt,
       r.role_category, r.is_tech_role, r.seniority,
       d.date AS posted_date, d.year, d.month, d.month_name, d.day_of_week
FROM jobscope_dbx.gold.fact_jobs f
LEFT JOIN jobscope_dbx.gold.dim_company  c ON f.company_key  = c.company_key
LEFT JOIN jobscope_dbx.gold.dim_location l ON f.location_key = l.location_key
LEFT JOIN jobscope_dbx.gold.dim_role     r ON f.role_key     = r.role_key
LEFT JOIN jobscope_dbx.gold.dim_date     d ON f.date_key     = d.date_key;

CREATE OR REPLACE VIEW jobscope_dbx.gold.vw_job_skills AS
SELECT b.job_id, b.skill, b.skill_category,
       j.company, j.country, j.city, j.is_egypt,
       j.role_category, j.is_tech_role, j.seniority, j.posted_date
FROM jobscope_dbx.gold.bridge_job_skill b
JOIN jobscope_dbx.gold.vw_jobs j ON b.job_id = j.job_id;

CREATE OR REPLACE VIEW jobscope_dbx.gold.vw_skill_demand AS
SELECT skill, skill_category, role_category, is_egypt, COUNT(*) AS jobs
FROM jobscope_dbx.gold.vw_job_skills
GROUP BY skill, skill_category, role_category, is_egypt;

-- Example queries ---------------------------------------------------------

-- Technical postings in Egypt by role category
SELECT r.role_category, COUNT(*) AS jobs
FROM jobscope_dbx.gold.fact_jobs f
JOIN jobscope_dbx.gold.dim_location loc ON f.location_key = loc.location_key
JOIN jobscope_dbx.gold.dim_role r ON f.role_key = r.role_key
WHERE loc.is_egypt AND r.is_tech_role
GROUP BY r.role_category
ORDER BY jobs DESC;

-- Most requested skills for Data Engineering postings
SELECT b.skill, COUNT(*) AS jobs
FROM jobscope_dbx.gold.bridge_job_skill b
JOIN jobscope_dbx.gold.fact_jobs f ON b.job_id = f.job_id
JOIN jobscope_dbx.gold.dim_role r ON f.role_key = r.role_key
WHERE r.role_category = 'Data Engineering'
GROUP BY b.skill
ORDER BY jobs DESC;
