"""
dags/news_ingestion_dag.py
───────────────────────────
Airflow DAG: daily technology news ETL pipeline.

Schedule: every day at 06:30 UTC
DAG flow:
    fetch_news → transform_articles → load_into_mongodb

Data passes between tasks using Airflow XCom:
    fetch_task  → pushes raw_articles
    transform_task → pulls raw_articles, pushes clean_articles
    load_task   → pulls clean_articles

Credentials are read from Airflow Variables (set in the UI or via CLI):
    news_api_key — your NewsAPI key
    mongo_url    — MongoDB connection string
"""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from pymongo import MongoClient

# ── Pipeline modules (installed as a package or placed in PYTHONPATH) ─────────
from news_pipeline.extract    import fetch_news
from news_pipeline.transform  import transform_articles
from news_pipeline.load_mongo import load_articles_to_mongo

# ── Credentials (Airflow Variables → env var fallback) ────────────────────────
NEWS_API_KEY = Variable.get("news_api_key", default_var=os.getenv("NEWS_API_KEY", ""))
MONGO_URL    = Variable.get("mongo_url",    default_var=os.getenv("MONGO_URL", "mongodb://localhost:27017/"))

if not NEWS_API_KEY:
    raise ValueError("Airflow Variable 'news_api_key' is not set.")
if not MONGO_URL:
    raise ValueError("Airflow Variable 'mongo_url' is not set.")

# ── DAG default arguments ──────────────────────────────────────────────────────
default_args = {
    "owner":            "data_engineering",
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

# ── DAG definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id             = "daily_news_ingestion_into_mongodb",
    description        = "Fetch → Transform → Load technology news into MongoDB (daily incremental)",
    start_date         = datetime(2025, 1, 1),
    schedule_interval  = "30 6 * * *",          # 06:30 UTC every day
    catchup            = False,                  # skip missed runs when DAG first enabled
    default_args       = default_args,
    max_active_runs    = 1,                      # no overlapping runs
    tags               = ["news", "mongodb", "etl", "airflow"],
) as dag:

    # ── TASK 1: FETCH ─────────────────────────────────────────────────────────
    def _fetch_articles(**context) -> None:
        """Fetch raw articles from NewsAPI and push to XCom."""
        articles = fetch_news(api_key=NEWS_API_KEY)

        if not articles:
            raise ValueError("No articles fetched — aborting pipeline run.")

        context["ti"].xcom_push(key="raw_articles", value=articles)

    fetch_task = PythonOperator(
        task_id         = "fetch_news",
        python_callable = _fetch_articles,
    )

    # ── TASK 2: TRANSFORM ────────────────────────────────────────────────────
    def _transform_articles(**context) -> None:
        """Pull raw articles from XCom, transform, push clean articles."""
        raw_articles = context["ti"].xcom_pull(
            key     = "raw_articles",
            task_ids = "fetch_news",
        )

        if not raw_articles:
            raise ValueError("No raw articles received from fetch task.")

        clean_articles = transform_articles(raw_articles)

        if not clean_articles:
            raise ValueError("Transformation produced zero clean articles.")

        context["ti"].xcom_push(key="clean_articles", value=clean_articles)

    transform_task = PythonOperator(
        task_id         = "transform_articles",
        python_callable = _transform_articles,
    )

    # ── TASK 3: LOAD ─────────────────────────────────────────────────────────
    def _load_articles(**context) -> None:
        """Pull clean articles from XCom and insert into MongoDB."""
        clean_articles = context["ti"].xcom_pull(
            key      = "clean_articles",
            task_ids = "transform_articles",
        )

        if not clean_articles:
            print("No clean articles to load — skipping.")
            return

        client = MongoClient(MONGO_URL)
        try:
            inserted = load_articles_to_mongo(clean_articles, client)
            print(f"Successfully inserted {inserted} articles into MongoDB.")
        finally:
            client.close()

    load_task = PythonOperator(
        task_id         = "load_into_mongodb",
        python_callable = _load_articles,
    )

    # ── Task dependency chain ─────────────────────────────────────────────────
    fetch_task >> transform_task >> load_task
