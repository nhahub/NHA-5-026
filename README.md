# JobScope: Job Market Intelligence Platform

Job postings (LinkedIn, Indeed, Bayt) are collected, stored on Azure, cleaned and modeled in Azure Databricks,
and served to a Power BI dashboard and an AI assistant.

## Architecture

```
Job sites (scraper)  ->  Azure Storage (raw CSV)  ->  Azure Databricks
                                                       Bronze (raw)
                                                       Silver (cleaned)
                                                       Gold (star schema)  ->  Power BI dashboard
                                                       AI tables           ->  AI assistant (RAG)
```

| Layer | Schema | Main tables | Purpose |
|---|---|---|---|
| Bronze | `jobscope_dbx.bronze` | `jobs_raw` | Raw copy of all source files, unchanged |
| Silver | `jobscope_dbx.silver` | `jobs`, `job_skills` | Cleaned and enriched postings |
| Gold | `jobscope_dbx.gold` | `fact_jobs`, `dim_company`, `dim_location`, `dim_role`, `dim_date`, `bridge_job_skill`, views `vw_jobs`, `vw_job_skills`, `vw_skill_demand` | Star schema and reporting views |
| AI | `jobscope_dbx.ai` | `job_documents`, `job_skills` | Ready-to-use tables for embeddings and retrieval |

## Repository structure

```
pipeline/jobscope_pipeline_auto.py   Databricks notebook: rebuilds Bronze -> Silver -> Gold -> AI
sql/gold_views.sql                   Reporting views and example analytical queries
ingestion/job_scraper.py             Job scraper (collects postings into CSV files)
docs/jobscope_data_summary.pdf       Data preparation summary and data dictionary
docs/erd.png                         Entity relationship diagram of the Gold layer
```

## How the pipeline runs

1. The scraper produces a CSV file; upload it to the `raw/` folder of the `jobscope` container in Azure Storage.
2. The Databricks job `jobscope_pipeline_auto` runs every day at 03:00 (Africa/Cairo) on Serverless compute.
   It reads every `.csv` file in `raw/`, removes duplicates by `Job_ID`, and rebuilds all layers.
3. Power BI and the AI components read from the Gold and AI schemas.

To import the notebook manually: Databricks > Workspace > Import > select `pipeline/jobscope_pipeline_auto.py`.

## Cleaning steps (Silver)

- Remove duplicate postings by `Job_ID` (keep the row that has a description).
- Derive `source` and `posted_date`; trim text fields.
- Split location into `city`, `governorate`, `country`; add `is_egypt`.
- Standardize company names.
- Assign `role_category`, `is_tech_role` and `seniority` from the job title (keyword rules).
- Extract skills and minimum years of experience from the description (keyword rules).

## Known limitations

- Skills and experience exist only for postings that include a description (693 at the time of writing).
- About half of the postings are outside Egypt; use the `is_egypt` flag for Egypt-specific analysis.
- Role category and seniority are keyword-based, so some postings may be misclassified.
- The sources contain no salary information.

See `docs/jobscope_data_summary.pdf` for the full data dictionary and statistics.

## Notes

- No credentials or access keys are stored in this repository. Access to Azure resources is managed through
  Azure role assignments and Unity Catalog permissions.
- Raw data files are not stored in the repository; they live in Azure Storage.
