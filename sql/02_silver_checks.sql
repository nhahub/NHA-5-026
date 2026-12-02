-- Silver: jobscope_dbx.silver.jobs
DESCRIBE TABLE jobscope_dbx.silver.jobs;

-- Source split after cleaning
SELECT split(Job_ID, '-')[0] AS prefix, COUNT(*) AS n
FROM jobscope_dbx.silver.jobs GROUP BY 1;

-- Summary numbers
SELECT COUNT(*) AS total_jobs,
       SUM(CASE WHEN is_egypt THEN 1 ELSE 0 END) AS egypt_jobs,
       SUM(CASE WHEN is_tech_role THEN 1 ELSE 0 END) AS tech_jobs,
       COUNT(DISTINCT company) AS companies, COUNT(DISTINCT country) AS countries,
       MIN(posted_date) AS first_date, MAX(posted_date) AS last_date
FROM jobscope_dbx.silver.jobs;

-- Null profile
SELECT COUNT(*) AS total,
       COUNT(*) - COUNT(posted_date) AS null_date,
       COUNT(*) - COUNT(country) AS null_country,
       COUNT(*) - COUNT(city) AS null_city,
       COUNT(*) - COUNT(governorate) AS null_governorate,
       COUNT(*) - COUNT(company) AS null_company,
       COUNT(*) - COUNT(role_category) AS null_role,
       COUNT(*) - COUNT(seniority) AS null_seniority,
       COUNT(*) - COUNT(Full_Job_Description) AS null_description,
       COUNT(*) - COUNT(skills) AS null_skills,
       COUNT(*) - COUNT(min_years_experience) AS null_years
FROM jobscope_dbx.silver.jobs;

-- Company name standardization
SELECT SUM(CASE WHEN company <> company_original THEN 1 ELSE 0 END) AS rows_changed,
       COUNT(DISTINCT company_original) AS names_before,
       COUNT(DISTINCT company) AS names_after
FROM jobscope_dbx.silver.jobs;

-- Role category and seniority distribution
SELECT 'role_category' AS col, role_category AS value, COUNT(*) AS n
FROM jobscope_dbx.silver.jobs GROUP BY 2
UNION ALL
SELECT 'seniority', seniority, COUNT(*) FROM jobscope_dbx.silver.jobs GROUP BY 2
ORDER BY col, n DESC;

-- Egypt postings without a governorate
SELECT Job_Location, COUNT(*) AS n
FROM jobscope_dbx.silver.jobs
WHERE is_egypt AND governorate IS NULL
GROUP BY Job_Location ORDER BY n DESC LIMIT 15;
