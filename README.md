# jobScope: Job Market Intelligence Platform

> Digital Egypt Builders Initiative (DEPI) · Final Project · Data Engineering track

jobScope collects job postings from the web, cleans and models them in an Azure Databricks Lakehouse (Bronze, Silver, Gold), and serves the data to Power BI dashboards, a RAG-based AI assistant, a chatbot and a Flask job finder app.

## Problem
Young job seekers spend hours searching platforms like LinkedIn. There are plenty of postings, but they are scattered, repeated and rarely specific to a field, level or location. Platforms show listings, not insights.

## Solution
An automated pipeline that **collects** postings, **cleans and models** them, and makes them easy to **explore** (Power BI) and **ask about** (AI assistant and chatbot). The goal is to help young people find the right job faster using clean, organized job market data.

## Architecture

| Layer | What it holds |
|---|---|
| **Sources** | Postings scraped from LinkedIn, Indeed and Bayt with a Python scraper (JobSpy) |
| **Storage** | CSV files in Azure Storage |
| **Bronze** | Raw data exactly as scraped, plus load metadata |
| **Silver** | Cleaned and standardized postings |
| **Gold** | Star schema (fact, dimensions, bridge) and 3 views |
| **Consumers** | Power BI dashboards, AI assistant (RAG), chatbot, Flask job finder app |

The pipeline runs as a **Databricks Job every day at 03:00 (Africa/Cairo)** on serverless compute.

## Data
Collected between **16 Aug and 22 Nov 2026**.

| Layer | Rows | Notes |
|---|---|---|
| Bronze | **11,910** | 2 source files (7,448 + 4,462); Bayt 9,004 · LinkedIn 2,099 · Indeed 807 |
| Silver | **10,352** | 1,558 duplicate Job_IDs removed; 24 columns |
| Gold | **10,352** in `fact_jobs` | 0 orphan rows (all fact keys match their dimensions) |

**Silver at a glance:** 97 countries · 2,888 postings in Egypt (28%) · 5,862 tech roles (57%) · 1,559 companies (1,610 names standardized to 1,559; 577 postings updated) · 6 role categories · 6 seniority levels.

### Gold: star schema

| Table | Type | Rows |
|---|---|---|
| `fact_jobs` | Fact | 10,352 |
| `dim_company` | Dimension | 1,559 |
| `dim_location` | Dimension | 283 |
| `dim_date` | Dimension | 98 |
| `dim_role` | Dimension | 34 (role and seniority combinations) |
| `bridge_job_skill` | Bridge | 2,959 job-skill links |
| `vw_jobs`, `vw_job_skills`, `vw_skill_demand` | Views | |

### Insights
| | |
|---|---|
India has about half of the postings (5,122), and Egypt is second with 2,888 (28%)
The Top 10 employers in Egypt account for 25% of Egypt postings
PwC alone has 270 postings in Egypt
SQL (27%) and Python (27%) are the most requested skills
Cloud and DevOps tools are in high demand: Azure, CI/CD, Git and AWS
Power BI appears in 13% of postings

## Known limitations
- **Location:** governorate is identified for 82% of Egypt postings (2,380 of 2,888); the rest only say "Egypt".
- **Descriptions and skills:** job descriptions exist for only 693 postings (7%), so skills are extracted only for those.
- **Role classification** is rule-based on job titles. About 179 tech postings (1.7%), mostly cloud and data-architecture roles, fall under "Other".
- **Seniority:** half of the postings do not state a level.
- **Timeline:** counts reflect when postings were collected, not hiring trends.

## Tech stack
Python · JobSpy · Azure Storage · Azure Databricks (PySpark, SQL, Delta Lake, Jobs, SQL Warehouse) · Power BI · Flask · RAG with a vector database · LLM chatbot

## Repository structure
```
scraper/        Python scraper (JobSpy)
databricks/     Pipeline notebooks (Bronze, Silver, Gold)
sql/            Data quality and insight queries
app/            Flask job finder (skills + governorate)
ai/             RAG assistant and chatbot
docs/           Diagrams and charts
data_sample/    100-row sample of the raw data
```

## Run the scraper
```bash
pip install -r scraper/requirements.txt
python scraper/job_scraper.py
```
The scraper appends new postings to `all_jobs.csv` and removes duplicates by link.

## Data note
`data_sample/sample_jobs.csv` is a 100-row sample for demonstration only. The full scraped dataset is not published.

