# Databricks notebook source
# MAGIC %md
# MAGIC # JobScope pipeline
# MAGIC Rebuilds every layer from the raw CSV files in Azure Storage:
# MAGIC **Bronze** (raw) -> **Silver** (cleaned) -> **Gold** (star schema) -> **AI** (tables for the AI team).
# MAGIC
# MAGIC * Reads every `.csv` file found in `raw/` (new files are picked up automatically).
# MAGIC * Safe to run many times: the same posting (Job_ID) is never duplicated.
# MAGIC * Run on **Serverless** compute.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bronze: load all raw files as they are

# COMMAND ----------

from pyspark.sql import functions as F, Window

for sch in ["bronze", "silver", "gold", "ai"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS jobscope_dbx.{sch}")

base = "abfss://jobscope@storageaccountjobs123.dfs.core.windows.net/raw/"

files = sorted(f.name for f in dbutils.fs.ls(base) if f.name.lower().endswith(".csv"))
print("files found:", files)
assert len(files) > 0, "No CSV files found in raw/"

def read_csv(name):
    return (spark.read
            .option("header", True)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(base + name)
            .withColumn("_source_file", F.lit(name)))

both = None
for n in files:
    fr = read_csv(n)
    both = fr if both is None else both.unionByName(fr, allowMissingColumns=True)

both = both.withColumn("_ingested_at", F.current_timestamp())
both.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.bronze.jobs_raw")

t = spark.table("jobscope_dbx.bronze.jobs_raw")
print("bronze rows:", t.count(), "| unique Job_ID:", t.select("Job_ID").distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver: remove duplicates, add source and date

# COMMAND ----------

b = spark.table("jobscope_dbx.bronze.jobs_raw")

# the same posting can appear in several files: keep one row, prefer the one with a description
w = Window.partitionBy("Job_ID").orderBy(
    F.col("Full_Job_Description").isNull().asc(),
    F.col("Date").desc()
)

s = (b.withColumn("_rn", F.row_number().over(w))
       .filter("_rn = 1").drop("_rn")
       .withColumn("source",
           F.when(F.col("Job_ID").startswith("li-"), "LinkedIn")
            .when(F.col("Job_ID").startswith("in-"), "Indeed")
            .when(F.col("Job_ID").startswith("bayt-"), "Bayt")
            .otherwise("Other"))
       .withColumn("posted_date", F.to_date("Date"))
       .withColumn("has_description", F.col("Full_Job_Description").isNotNull())
       .withColumn("Title", F.trim("Title"))
       .withColumn("Company_Name", F.trim("Company_Name"))
       .withColumn("Job_Location", F.trim("Job_Location")))

s.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.silver.jobs")
print("silver rows:", spark.table("jobscope_dbx.silver.jobs").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver: location (city, governorate, country)

# COMMAND ----------

def lookup(col, d, default=None):
    e = None
    for k, v in d.items():
        e = F.when(col == k, v) if e is None else e.when(col == k, v)
    return e.otherwise(default) if default is not None else e

AR_CITY = {"القاهرة": "Cairo", "القاهرة الجديدة": "New Cairo", "مدينة نصر": "Nasr City",
           "الجيزة": "Giza", "الإسكندرية": "Alexandria", "مصر الجديدة": "Heliopolis",
           "المعادي": "Maadi", "السادس من أكتوبر": "6th of October",
           "مدينة العاشر من رمضان": "10th of Ramadan", "السويس": "Suez",
           "مدينة السادات": "Sadat City"}
EN_CITY = {"Qesm El Maadi": "Maadi", "Qesm 2nd New Cairo": "New Cairo",
           "El Tagamoa El Khames": "New Cairo", "New Heliopolis": "Heliopolis",
           "Al Jizah": "Giza", "Ad-Duqqi": "Dokki", "El Sheikh Zaid": "Sheikh Zayed",
           "Sheikh Zayed City": "Sheikh Zayed", "El Mansoura": "Mansoura"}
CITY_GOV = {"Cairo": "Cairo", "New Cairo": "Cairo", "Nasr City": "Cairo", "Heliopolis": "Cairo",
            "Maadi": "Cairo", "Giza": "Giza", "6th of October": "Giza", "Sheikh Zayed": "Giza",
            "Dokki": "Giza", "Alexandria": "Alexandria", "Borg El Arab": "Alexandria",
            "10th of Ramadan": "Sharqia", "Suez": "Suez", "Port Said": "Port Said",
            "Mansoura": "Dakahlia", "Sadat City": "Monufia"}
GOV_CODE = {"C": "Cairo", "GZ": "Giza", "ALX": "Alexandria", "SHR": "Sharqia", "GH": "Gharbia",
            "DK": "Dakahlia", "SUZ": "Suez", "MNF": "Monufia", "KB": "Qalyubia",
            "KFS": "Kafr El Sheikh", "DT": "Damietta"}
GOV_NAME = {"Cairo": "Cairo", "Al Jizah": "Giza", "Alexandria": "Alexandria", "Sharkia": "Sharqia",
            "Al Buhayrah": "Beheira", "Ad Daqahliyah": "Dakahlia", "Al Gharbiyah": "Gharbia",
            "Bur Sa'id": "Port Said", "Al Qalyubiyah": "Qalyubia", "Kafr ash Shaykh": "Kafr El Sheikh"}
COUNTRY_FIX = {"USA": "United States", "UK": "United Kingdom"}

s = spark.table("jobscope_dbx.silver.jobs")

# split the location text on commas
p = F.transform(F.split("Job_Location", ","), lambda x: F.trim(x))
s = (s.withColumn("_p", p)
       .withColumn("_n", F.size("_p"))
       .withColumn("_first", F.element_at("_p", 1))
       .withColumn("_second", F.when(F.col("_n") >= 2, F.element_at("_p", 2)))
       .withColumn("_last", F.element_at("_p", -1)))

# country = last part
s = s.withColumn("country", lookup(F.col("_last"), COUNTRY_FIX, default=F.col("_last")))

# city = first part (Arabic and English names unified)
s = s.withColumn("city", F.when(
    (F.col("_n") >= 2) & (~F.col("_first").isin(list(GOV_CODE))),
    F.coalesce(lookup(F.col("_first"), AR_CITY),
               lookup(F.col("_first"), EN_CITY),
               F.col("_first"))))

# governorate (Egypt only) and is_egypt flag
is_eg = F.col("country") == "Egypt"
gov_first = F.when(F.col("_n") >= 2, lookup(F.col("_first"), GOV_CODE))
gov_second = F.when(F.col("_n") >= 3, F.coalesce(lookup(F.col("_second"), GOV_CODE),
                                                lookup(F.col("_second"), GOV_NAME)))
s = (s.withColumn("governorate", F.when(is_eg, F.coalesce(lookup(F.col("city"), CITY_GOV),
                                                         gov_first, gov_second)))
       .withColumn("is_egypt", is_eg)
       .drop("_p", "_n", "_first", "_second", "_last"))

s.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.silver.jobs")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver: company names

# COMMAND ----------

ALIAS_KEY = {"citibank": "citi",
             "pricewaterhousecoopers": "pwc",
             "pwcegypttechnologyandinnovationcentreetic": "pwc",
             "advansysme": "advansys",
             "advansysintelligentsolutions": "advansys"}
DISPLAY = {"pwc": "PwC", "citi": "Citi", "advansys": "Advansys"}

s = spark.table("jobscope_dbx.silver.jobs")

# company key: lowercase letters and digits only (Citi bank and Citibank get the same key)
k0 = F.regexp_replace(F.lower("Company_Name"), "[^a-z0-9]", "")
k0 = F.when(F.length(k0) > 0, k0).otherwise(F.lower("Company_Name"))

s = (s.withColumn("company_original", F.col("Company_Name"))
       .withColumn("_ck", lookup(k0, ALIAS_KEY, default=k0)))

# for each key, the most frequent spelling becomes the official name
w = Window.partitionBy("_ck").orderBy(F.desc("count"), F.asc("Company_Name"))
best = (s.groupBy("_ck", "Company_Name").count()
          .withColumn("_r", F.row_number().over(w)).filter("_r = 1")
          .select("_ck", F.col("Company_Name").alias("_best")))

s = (s.join(best, "_ck", "left")
       .withColumn("company", F.coalesce(lookup(F.col("_ck"), DISPLAY), F.col("_best")))
       .drop("_ck", "_best"))

s.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.silver.jobs")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Silver: role category and seniority (from the title)

# COMMAND ----------

ROLE_RULES = [
    ("Data Science & AI", r"data scien|machine learning|\bml\b|\bai\b|artificial intelligence|\bnlp\b|computer vision|deep learning|genai|\bllm"),
    ("Data Engineering", r"data engineer|\betl\b|\belt\b|data warehouse|\bdwh\b|big data|analytics engineer|databricks|data platform|dataops"),
    ("Data Analysis & BI", r"data analy|business intelligence|\bbi\b|power bi|reporting analyst|sql analyst|insights analyst|analytics"),
    ("Database", r"database|\bdba\b|sql developer"),
    ("Software Development", r"software|developer|backend|back-end|front-?end|full[- ]?stack|\bpython\b|\bjava\b|\.net|devops|\bsre\b|\bqa\b|test automation|mobile|\bios\b|android|cloud engineer|web "),
]
SENIORITY_RULES = [
    ("Intern", r"intern\b|internship|trainee"),
    ("Junior", r"junior|\bjr\b|entry|graduate|fresh"),
    ("Lead / Principal", r"lead|staff|principal|head of|architect"),
    ("Senior", r"senior|\bsr\b"),
    ("Manager", r"manager|director|\bvp\b"),
]

def classify(col, rules, default):
    e = None
    for name, pat in rules:
        e = F.when(col.rlike(pat), name) if e is None else e.when(col.rlike(pat), name)
    return e.otherwise(default)

s = spark.table("jobscope_dbx.silver.jobs")
title = F.lower("Title")

s = (s.withColumn("role_category", classify(title, ROLE_RULES, "Other"))
       .withColumn("is_tech_role", F.col("role_category") != "Other")
       .withColumn("seniority", classify(title, SENIORITY_RULES, "Not specified")))

s.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.silver.jobs")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Silver: skills and years of experience (from the description)

# COMMAND ----------

SKILLS = {
    "Programming": {
        "Python": r"\bpython\b", "SQL": r"\bsql\b", "Java": r"\bjava\b",
        "JavaScript": r"\bjavascript\b", "TypeScript": r"\btypescript\b", "C#": r"\bc#",
        "C++": r"\bc\+\+", ".NET": r"\.net\b|\bdotnet\b", "Scala": r"\bscala\b",
    },
    "Data Engineering": {
        "Spark / PySpark": r"\b(?:py)?spark\b", "Databricks": r"\bdatabricks\b",
        "Data Factory": r"\bdata factory\b|\badf\b", "Synapse": r"\bsynapse\b",
        "Microsoft Fabric": r"\bmicrosoft fabric\b", "Snowflake": r"\bsnowflake\b",
        "BigQuery": r"\bbigquery\b", "Redshift": r"\bredshift\b", "Kafka": r"\bkafka\b",
        "Airflow": r"\bairflow\b", "dbt": r"\bdbt\b", "Hadoop": r"\bhadoop\b", "Hive": r"\bhive\b",
        "ETL / ELT": r"\betl\b|\belt\b", "Data Warehouse": r"data warehous\w*|\bdwh\b",
        "Data Modeling": r"data model\w*",
    },
    "Cloud": {
        "Azure": r"\bazure\b", "AWS": r"\baws\b|amazon web services",
        "GCP": r"\bgcp\b|google cloud",
    },
    "BI & Analytics": {
        "Power BI": r"power\s?bi", "Tableau": r"\btableau\b", "Looker": r"\blooker\b",
        "Excel": r"\bexcel\b", "DAX": r"\bdax\b", "Power Query": r"power query",
    },
    "Databases": {
        "PostgreSQL": r"postgres(?:ql)?", "MySQL": r"\bmysql\b", "SQL Server": r"sql server|mssql",
        "Oracle": r"\boracle\b", "MongoDB": r"\bmongo(?:db)?\b", "NoSQL": r"\bnosql\b", "Redis": r"\bredis\b",
    },
    "AI / ML": {
        "Machine Learning": r"machine learning", "Deep Learning": r"deep learning",
        "NLP": r"\bnlp\b|natural language processing", "LLM": r"\bllms?\b|large language model",
        "Generative AI": r"generative ai|\bgenai\b", "TensorFlow": r"\btensorflow\b",
        "PyTorch": r"\bpytorch\b", "scikit-learn": r"scikit[- ]learn|sklearn",
        "Pandas": r"\bpandas\b", "NumPy": r"\bnumpy\b", "Computer Vision": r"computer vision",
    },
    "DevOps": {
        "Docker": r"\bdocker\b", "Kubernetes": r"kubernetes|\bk8s\b", "Git": r"\bgit\b|github|gitlab",
        "CI/CD": r"ci\s?/\s?cd", "Terraform": r"\bterraform\b", "Linux": r"\blinux\b", "Jenkins": r"\bjenkins\b",
    },
    "Web & Backend": {
        "React": r"\breact(?:\.?js)?\b", "Angular": r"\bangular\b", "Node.js": r"node\.?js",
        "Django": r"\bdjango\b", "Flask": r"\bflask\b", "FastAPI": r"\bfastapi\b",
        "Spring": r"spring boot|\bspring\b", "REST API": r"restful|rest\s+apis?",
    },
    "Methodology": {"Agile": r"\bagile\b", "Scrum": r"\bscrum\b", "Jira": r"\bjira\b"},
}
flat = [(skill, cat, pat) for cat, d in SKILLS.items() for skill, pat in d.items()]

s = spark.table("jobscope_dbx.silver.jobs")
desc = F.col("Full_Job_Description")

# for each posting: the list of skills found in its description
matches = F.filter(
    F.array(*[F.when(desc.rlike("(?i)" + pat),
                     F.struct(F.lit(skill).alias("skill"), F.lit(cat).alias("skill_category")))
              for skill, cat, pat in flat]),
    lambda x: x.isNotNull())

with_desc = s.filter("has_description").withColumn("_m", matches)

# skills table: one row per (posting, skill)
(with_desc.select("Job_ID", F.explode("_m").alias("m"))
          .select("Job_ID", "m.skill", "m.skill_category")
          .write.mode("overwrite").option("overwriteSchema", "true")
          .saveAsTable("jobscope_dbx.silver.job_skills"))

# years of experience (first number before "years ... experience")
exp = F.regexp_extract(desc, r"(?i)(\d{1,2})\s*(?:\+|-|–|to)?\s*(?:\d{1,2})?\s*\+?\s*years?[^.\n]{0,40}experience", 1)
exp = F.when(exp != "", exp.cast("int"))
exp = F.when(exp <= 20, exp)

extra = with_desc.select(
    "Job_ID",
    F.concat_ws(", ", F.transform("_m", lambda x: x["skill"])).alias("skills"),
    F.size("_m").alias("skills_count"),
    exp.alias("min_years_experience"))

(s.drop("skills", "skills_count", "min_years_experience")
  .join(extra, "Job_ID", "left")
  .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.silver.jobs"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Gold: star schema (1 fact table, 4 dimensions, 1 bridge table)

# COMMAND ----------

s = spark.table("jobscope_dbx.silver.jobs")
G = "jobscope_dbx.gold."

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(G + name)

# dimensions
save(s.select(F.col("company").alias("company_name")).distinct()
      .withColumn("company_key", F.row_number().over(Window.orderBy("company_name")))
      .select("company_key", "company_name"), "dim_company")

save(s.select("country", "governorate", "city", "is_egypt").distinct()
      .withColumn("location_key", F.row_number().over(Window.orderBy("country", "governorate", "city")))
      .select("location_key", "country", "governorate", "city", "is_egypt"), "dim_location")

save(s.select("role_category", "is_tech_role", "seniority").distinct()
      .withColumn("role_key", F.row_number().over(Window.orderBy("role_category", "seniority")))
      .select("role_key", "role_category", "is_tech_role", "seniority"), "dim_role")

save(s.select("posted_date").where("posted_date is not null").distinct()
      .withColumn("date_key", F.date_format("posted_date", "yyyyMMdd").cast("int"))
      .withColumn("year", F.year("posted_date"))
      .withColumn("month", F.month("posted_date"))
      .withColumn("month_name", F.date_format("posted_date", "MMMM"))
      .withColumn("day", F.dayofmonth("posted_date"))
      .withColumn("day_of_week", F.date_format("posted_date", "EEEE"))
      .select("date_key", F.col("posted_date").alias("date"), "year", "month",
              "month_name", "day", "day_of_week"), "dim_date")

# fact table
c = spark.table(G + "dim_company").alias("c")
l = spark.table(G + "dim_location").alias("l")
r = spark.table(G + "dim_role").alias("r")
d = spark.table(G + "dim_date").alias("d")

fact = (s.alias("s")
  .join(c, F.col("s.company") == F.col("c.company_name"), "left")
  .join(l, F.col("s.country").eqNullSafe(F.col("l.country")) &
           F.col("s.governorate").eqNullSafe(F.col("l.governorate")) &
           F.col("s.city").eqNullSafe(F.col("l.city")) &
           F.col("s.is_egypt").eqNullSafe(F.col("l.is_egypt")), "left")
  .join(r, F.col("s.role_category").eqNullSafe(F.col("r.role_category")) &
           F.col("s.seniority").eqNullSafe(F.col("r.seniority")) &
           F.col("s.is_tech_role").eqNullSafe(F.col("r.is_tech_role")), "left")
  .join(d, F.col("s.posted_date") == F.col("d.date"), "left")
  .select(F.col("s.Job_ID").alias("job_id"),
          "c.company_key", "l.location_key", "r.role_key", "d.date_key",
          F.col("s.Title").alias("title"),
          F.col("s.source").alias("source"),
          F.col("s.has_description").alias("has_description"),
          F.col("s.skills_count").alias("skills_count"),
          F.col("s.min_years_experience").alias("min_years_experience"),
          F.col("s.Link").alias("link")))
save(fact, "fact_jobs")

# bridge table (skills)
save(spark.table("jobscope_dbx.silver.job_skills")
          .select(F.col("Job_ID").alias("job_id"), "skill", "skill_category"), "bridge_job_skill")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. AI schema: ready-to-use tables for the AI team

# COMMAND ----------

t = spark.table("jobscope_dbx.silver.jobs")

doc_text = F.concat_ws("\n",
    F.concat(F.lit("Title: "), F.col("Title")),
    F.concat(F.lit("Company: "), F.col("company")),
    F.concat(F.lit("Location: "), F.concat_ws(", ", "city", "country")),
    F.concat(F.lit("Role: "), F.col("role_category")),
    F.concat(F.lit("Level: "), F.col("seniority")),
    F.when(F.col("skills").isNotNull() & (F.col("skills") != ""),
           F.concat(F.lit("Skills: "), F.col("skills"))),
    F.when(F.col("min_years_experience").isNotNull(),
           F.concat(F.lit("Min years of experience: "), F.col("min_years_experience").cast("string"))),
    F.when(F.col("has_description"),
           F.concat(F.lit("Description: "), F.col("Full_Job_Description"))))

docs = t.select(
    F.col("Job_ID").alias("job_id"), F.col("Title").alias("title"), "company", "country", "city",
    "governorate", "is_egypt", "role_category", "is_tech_role", "seniority", "source", "posted_date",
    "has_description", "skills", "skills_count", "min_years_experience", F.col("Link").alias("link"),
    F.col("Full_Job_Description").alias("description"), doc_text.alias("doc_text"))

docs.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.ai.job_documents")

(spark.table("jobscope_dbx.silver.job_skills")
      .select(F.col("Job_ID").alias("job_id"), "skill", "skill_category")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("jobscope_dbx.ai.job_skills"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Final check

# COMMAND ----------

tables = ["bronze.jobs_raw", "silver.jobs", "silver.job_skills",
          "gold.dim_company", "gold.dim_location", "gold.dim_role", "gold.dim_date",
          "gold.fact_jobs", "gold.bridge_job_skill", "ai.job_documents", "ai.job_skills"]
for name in tables:
    print(f"{name:24s}", spark.table(f"jobscope_dbx.{name}").count())

missing = (spark.table("jobscope_dbx.gold.fact_jobs")
           .filter("company_key is null or location_key is null or role_key is null or date_key is null")
           .count())
print("fact rows with a missing key:", missing)
assert missing == 0, "Some fact rows have a missing dimension key"
print("pipeline finished OK")
