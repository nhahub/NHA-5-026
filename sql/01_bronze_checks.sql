-- Bronze: jobscope_dbx.bronze.jobs_raw
DESCRIBE TABLE jobscope_dbx.bronze.jobs_raw;

-- Rows per source site (Job_ID prefix: li = LinkedIn, in = Indeed, bayt = Bayt)
SELECT split(Job_ID, '-')[0] AS prefix, COUNT(*) AS n
FROM jobscope_dbx.bronze.jobs_raw GROUP BY 1;

-- Rows per source file and load time
SELECT _source_file, COUNT(*) AS n_rows,
       COUNT(Full_Job_Description) AS with_description,
       MIN(_ingested_at) AS first_load, MAX(_ingested_at) AS last_load
FROM jobscope_dbx.bronze.jobs_raw GROUP BY _source_file;

-- Duplicates and missing core fields
SELECT COUNT(*) AS total, COUNT(DISTINCT Job_ID) AS distinct_ids,
       COUNT(DISTINCT Link) AS distinct_links,
       SUM(CASE WHEN Title IS NULL OR Company_Name IS NULL THEN 1 ELSE 0 END) AS missing_core
FROM jobscope_dbx.bronze.jobs_raw;
