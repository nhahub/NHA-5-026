import pandas as pd
from jobspy import scrape_jobs
import time
import os
from datetime import datetime

# ==========================================
# 1. CONFIGURATION
# ==========================================

JOB_TITLES = [

    # Data Engineering
    "Data Engineer",
    "Junior Data Engineer",
    "Entry Level Data Engineer",
    "Data Engineering Intern",
    "ETL Developer",
    "ETL Engineer",
    "SQL Developer",
    "Database Developer",
    "Database Engineer",
    "Big Data Engineer",
    "Azure Data Engineer",
    "AWS Data Engineer",
    "Data Warehouse Developer",
    "Analytics Engineer",

    # Data Analysis
    "Data Analyst",
    "Junior Data Analyst",
    "Entry Level Data Analyst",
    "Data Analyst Intern",
    "Business Intelligence Analyst",
    "BI Developer",
    "Power BI Developer",
    "Reporting Analyst",
    "SQL Analyst",

    # Data Science & AI
    "Data Scientist",
    "Junior Data Scientist",
    "Machine Learning Engineer",
    "AI Engineer",
    "ML Engineer",
    "Machine Learning Intern",

    # Python & Software Development
    "Python Developer",
    "Junior Python Developer",
    "Python Backend Developer",
    "Backend Developer",
    "Software Engineer",
    "Junior Software Engineer",
    "Python Developer Intern",

    # Other Roles
    "Data Quality Analyst",
    "Data Operations Analyst",
    "Database Administrator"
]

SITES = ["linkedin", "indeed", "bayt"]

LOCATIONS = [
    "Egypt",
    "Cairo",
    "Alexandria",
    "Giza"
]

PAGE_SIZE = 100
MAX_PAGES = 2

HOURS_OLD = 1500  # Last 90 days

OUTPUT_FILE = "all_jobs.csv"


# ==========================================
# 2. SCRAPE MULTIPLE PAGES
# ==========================================

def scrape_multiple_pages(title, location, site):

    pages = []

    for page in range(MAX_PAGES):

        offset = page * PAGE_SIZE

        print(f"   Page {page + 1}/{MAX_PAGES}")

        try:

            jobs = scrape_jobs(

                site_name=[site],

                search_term=title,

                location=location,

                results_wanted=PAGE_SIZE,

                offset=offset,

                hours_old=HOURS_OLD,

                country_indeed="Egypt",

                verbose=0
            )

            if jobs.empty:
                print("   No more jobs.")
                break

            jobs["search_term"] = title
            jobs["search_location"] = location
            jobs["source"] = site

            pages.append(jobs)

            print(f"   Found: {len(jobs)}")

            if len(jobs) < PAGE_SIZE:
                break

        except Exception as e:

            print(f"   Error: {e}")
            break

        time.sleep(4)

    if pages:

        return pd.concat(
            pages,
            ignore_index=True
        )

    return pd.DataFrame()


# ==========================================
# 3. MAIN SCRAPING PROCESS
# ==========================================

all_jobs = []

total_searches = (
    len(JOB_TITLES)
    * len(LOCATIONS)
    * len(SITES)
)

counter = 0

for location in LOCATIONS:

    for title in JOB_TITLES:

        for site in SITES:

            counter += 1

            print("\\n" + "=" * 55)

            print(
                f"[{counter}/{total_searches}] "
                f"{title} | {location} | {site}"
            )

            print("=" * 55)

            jobs = scrape_multiple_pages(
                title=title,
                location=location,
                site=site
            )

            if not jobs.empty:

                all_jobs.append(jobs)

            time.sleep(5)


# ==========================================
# 4. COMBINE ALL RESULTS
# ==========================================

if all_jobs:

    data = pd.concat(
        all_jobs,
        ignore_index=True
    )

    print("\\nTotal collected:", len(data))


    # ======================================
    # 5. SELECT REQUIRED COLUMNS
    # ======================================

    # Handle possible column differences
    def get_column(df, possible_names):

        for col in possible_names:

            if col in df.columns:
                return df[col]

        return pd.Series(
            [None] * len(df),
            index=df.index
        )


    final_data = pd.DataFrame({

        "Job_ID": get_column(
            data, ["id", "job_id"]
        ),

        "Title": get_column(
            data, ["title"]
        ),

        "Company_Name": get_column(
            data, ["company"]
        ),

        "Job_Location": get_column(
            data, ["location", "place"]
        ),

        "Date": get_column(
            data, ["date", "date_text", "date_posted"]
        ),

        "Link": get_column(
            data, ["job_url", "link"]
        ),



    })


    # ======================================
    # 6. REMOVE DUPLICATES
    # ======================================

    # Remove duplicates inside new data
    final_data = final_data.drop_duplicates(
        subset=["Link"],
        keep="first"
    )

    # Remove rows without useful job information
    final_data = final_data.dropna(
        subset=["Title", "Company_Name"]
    )


    # ======================================
    # 7. LOAD OLD DATA
    # ======================================

    if os.path.exists(OUTPUT_FILE):

        old_data = pd.read_csv(
            OUTPUT_FILE,
            encoding="utf-8-sig"
        )

        final_data = pd.concat(
            [old_data, final_data],
            ignore_index=True
        )

        print("\\nOld data loaded successfully.")


    # ======================================
    # 8. FINAL CLEANING
    # ======================================

    final_data = final_data.drop_duplicates(
        subset=["Link"],
        keep="first"
    )

    final_data = final_data.reset_index(
        drop=True
    )


    # ======================================
    # 9. SAVE DATA
    # ======================================

    final_data.to_csv(
        OUTPUT_FILE,
        index=False,
        encoding="utf-8-sig"
    )


    # ======================================
    # 10. RESULTS
    # ======================================

    print("\\n" + "=" * 55)

    print("SCRAPING COMPLETED SUCCESSFULLY")

    print("=" * 55)

    print("New records:", len(data))

    print("Unique new jobs:", len(final_data))

    print("Total jobs saved:", len(final_data))

    print("Columns:", final_data.columns.tolist())

    print("File location:", os.path.abspath(OUTPUT_FILE))

    print("=" * 55)

else:

    print("\\nNo jobs were collected.")
