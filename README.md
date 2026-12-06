# jobScope: Job Market Intelligence Platform

> Digital Egypt Builders Initiative (DEPI) · Final Project · Data Engineering track

jobScope collects job postings from the web, cleans and models them in an Azure Databricks Lakehouse (Bronze, Silver, Gold), and serves the data to a Power BI dashboard, a RAG-based AI job assistant, a chatbot and a job finder web app.

## Problem

Young job seekers spend hours searching platforms like LinkedIn. There are plenty of postings, but they are scattered, repeated and rarely specific to a field, level or location. Platforms show listings, not insights.

## Solution

An automated pipeline that **collects** postings, **cleans and models** them, and makes them easy to **explore** (Power BI) and **ask about** (AI assistant, chatbot and job finder). The goal is to help young people find the right job faster using clean, organized job market data.

## Architecture

| Layer | What it holds |
|---|---|
| **Sources** | Postings scraped from LinkedIn, Indeed and Bayt with a Python scraper (JobSpy) |
| **Storage** | CSV files in Azure Storage |
| **Bronze** | Raw data exactly as scraped, plus load metadata |
| **Silver** | Cleaned and standardized postings, plus a job-skills table |
| **Gold** | Star schema (fact, dimensions, bridge) and reporting views |
| **AI schema** | Ready-to-use tables for the AI layer (`ai.job_documents`, `ai.job_skills`) |
| **Consumers** | Power BI dashboard, RAG assistant, chatbot, job finder app |

The pipeline runs as a **Databricks Job every day at 03:00 (Africa/Cairo)** on serverless compute.

## Project Components

| Component | Folder | What it does |
|---|---|---|
| Data collection | `ingestion/` | Python scraper (JobSpy) for LinkedIn, Indeed and Bayt |
| Data pipeline | `databricks/` | One Databricks notebook that rebuilds Bronze, Silver, Gold and the AI schema |
| Data quality and insights | `sql/` | Checks, insight queries and the Gold reporting views |
| Dashboard | `PowerBi/` | Power BI report (3 pages) and screenshots |
| AI layer | `ai/` | Semantic and keyword search, RAG assistant, job and skill-gap recommendations |
| Job finder and chatbot | `app/` | Flask job finder (skills + governorate) and chatbot |
| Documentation | `docs/` | Diagrams and charts |

## Data

Collected between **16 Aug and 22 Nov 2026**.

<!-- UPDATE the numbers in this section after the final run -->

| Layer | Rows | Notes |
|---|---|---|
| Bronze | **11,910** | 2 source files (7,448 + 4,462); Bayt 9,004 · LinkedIn 2,099 · Indeed 807 |
| Silver | **10,352** | 1,558 duplicate Job_IDs removed |
| Gold | **10,352** in `fact_jobs` | 0 orphan rows (all fact keys match their dimensions) |

**Silver at a glance:** 97 countries · 2,888 postings in Egypt (28%) · 5,862 tech roles (57%) · 1,559 companies · 6 role categories · 6 seniority levels.

### What the Pipeline Does

1. **Bronze:** loads every CSV found in `raw/` as-is and adds `_source_file` and `_ingested_at`.
2. **Silver:** keeps one row per `Job_ID` (preferring the row that has a description), derives the source site, parses the date, splits the location into country, city and governorate, standardizes company names, classifies each posting by role category and seniority from its title, and extracts skills and years of experience from job descriptions.
3. **Gold:** builds the star schema below.
4. **AI schema:** publishes document-style tables for retrieval.
5. **Final check:** the run stops if any fact row has a missing dimension key.

### Insights

| | |
|---|---|
| India has about half of the postings (5,122), and Egypt is second with 2,888 (28%) |
| The Top 10 employers in Egypt account for 25% of Egypt postings |
| PwC alone has 270 postings in Egypt |
| SQL (27%) and Python (27%) are the most requested skills |
| Cloud and DevOps tools are in high demand: Azure, CI/CD, Git and AWS |
| Power BI appears in 13% of postings |

### Gold Data Model

| Table | Type | Rows |
|---|---|---|
| `fact_jobs` | Fact | 10,352 |
| `dim_company` | Dimension | 1,559 |
| `dim_location` | Dimension | 283 |
| `dim_date` | Dimension | 98 |
| `dim_role` | Dimension | 34 (role and seniority combinations) |
| `bridge_job_skill` | Bridge | 2,959 job-skill links |
| `vw_jobs`, `vw_job_skills`, `vw_skill_demand` | Views | Reporting layer (`sql/gold_views.sql`) |

## Dashboard (Power BI)

The report in `PowerBi/JobScope.pbix` has three pages built on the Gold views:

| Page | Focus |
|---|---|
| **Talent Map** | Top skills, hiring companies and role categories |
| **Geo & Time** | Jobs by country, city, day, month and Egypt vs other countries |
| **Skill & Exp Lab** | Skill categories and experience requirements for postings with a description |

## AI Layer

Notebook: `ai/ai_layer.ipynb` (runs in Databricks and reads `ai.job_documents` and `ai.job_skills`).

1. Builds a search text for each posting (title, company, location, role, level, skills, description).
2. Creates embeddings with `sentence-transformers/all-MiniLM-L6-v2` and stores them in **ChromaDB**.
3. Adds a **BM25** keyword index and combines both into **hybrid search**.
4. **RAG assistant:** retrieves the best matching jobs and asks an LLM (Groq, `openai/gpt-oss-120b`) to answer using only the retrieved job information.
5. Recommends jobs from a candidate's skills and shows the **skill gaps** for a target field.

The Groq API key is typed at run time (`getpass`) and is never stored in the repository.

## Job Finder & Chatbot

The Flask application in `app/` provides a job finder based on skills and governorate, along with a chatbot.

### Environment Variables

Configure the following environment variables before running the application:

```env
GEMINI_API_KEY=your_key
GROQ_API_KEY=your_key
OPENROUTER_API_KEY=your_key
NGROK_AUTHTOKEN=your_token
JOBSCOPE_DATA_DIR=.
```

If you set no AI keys, the app still works using the local rule-based Copilot.

### Run

```bash
python jobscope.py
```

The app opens at `http://127.0.0.1:8765`. If `NGROK_AUTHTOKEN` is set, a public URL is printed in the console as well.

### Configuration

| Setting | Default | Description |
|---|---|---|
| `EGYPT_ONLY_MODE` | `True` | Keep only jobs located in Egypt |
| `TECH_ONLY_MODE` | `True` | Keep only tech and data roles |
| `CHAT_RATE_PER_MIN` | `25` | Maximum Copilot requests per minute |
| `PORT` | `8765` | Local server port |
| `NGROK_PATH` | empty | Path to your own `ngrok.exe` if antivirus blocks the download |
| `DEPI_LOGO_SRC`, `DE_LOGO_SRC`, `BG_IMAGE_SRC`, `PHOTO_SRCS` | empty | Optional custom images (URL or base64); built-in drawings are used otherwise |

## Data Quality Checks

Every check is a SQL query in [`sql/`](sql/).

- **Row reconciliation:** Bronze 11,910 minus 1,558 duplicate Job_IDs equals Silver 10,352, which equals `fact_jobs`.
- **No missing core fields:** no Null in title or company in Bronze.
- **Referential integrity:** all fact keys match their dimensions (0 orphan rows).
- **Null profile:** Silver key columns (date, country, company, role, seniority) have 0 Nulls.

## Known Limitations

- **Location:** governorate is identified for 82% of Egypt postings (2,380 of 2,888); the rest only say "Egypt".
- **Descriptions and skills:** job descriptions exist for only 693 postings (7%), so skills and years of experience are extracted only for those. The other postings keep these fields empty (unknown, not zero).
- **Role classification** is rule-based on job titles. About 179 tech postings (1.7%), mostly cloud and data-architecture roles, fall under "Other".
- **Seniority:** half of the postings do not state a level.
- **Timeline:** counts reflect when postings were collected, not hiring trends.

## Tech Stack

Python · JobSpy · Azure Storage · Azure Databricks (PySpark, SQL, Delta Lake, Jobs, SQL Warehouse) · Power BI · ChromaDB · sentence-transformers · BM25 · Groq LLM · Flask

## Repository Structure

```text
ingestion/      Python scraper (JobSpy)
databricks/     Pipeline notebook (Bronze, Silver, Gold, AI schema)
sql/            Data quality checks, insight queries and Gold views
PowerBi/        Power BI report and screenshots
ai/             AI layer notebook (search, RAG, recommendations)
app/            Flask job finder and chatbot
docs/           Diagrams and charts
```

## Security Notes

- **Never commit API keys or tokens to GitHub.** Keep them in environment variables or a `.env` file, and add `.env` to `.gitignore`. If a key was ever pasted into source code or shared, rotate it.
- All job text is HTML-escaped on the server and links are restricted to `http` and `https`, which protects against injection from scraped data.
- The chat endpoint is rate limited to protect your AI quota when the app is shared publicly.
- The app reads your data files and never modifies them.

## Troubleshooting

- **No jobs files found** – check that your files are in the data folder and that their columns match the table above.
- **ngrok fails with "Access denied"** – an antivirus is probably blocking the ngrok binary. Exclude its folder or download `ngrok.exe` yourself and set `NGROK_PATH`.
- **The chat shows "Rule-based answer"** – no AI provider responded. Check your keys, quota and internet connection.

## Credits

Built for the Digital Egypt Pioneers Initiative (DEPI), Data Engineering track.

**AI layer:** open `ai/ai_layer.ipynb` in Databricks, run the cells in order and enter your Groq API key when asked.
