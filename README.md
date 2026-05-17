# News ETL Pipeline — Apache Airflow + MongoDB

### Python · Apache Airflow · MongoDB · NewsAPI · Docker · Unit Tests

A production-style **ETL pipeline** that automatically fetches technology news articles from the [NewsAPI](https://newsapi.org/), transforms and validates the data, and loads clean records into **MongoDB** — orchestrated daily by **Apache Airflow**.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    NewsAPI  (/v2/everything)                     │
│            query: "technology" | rolling 24h UTC window         │
└──────────────────────────┬──────────────────────────────────────┘
                           │  extract.py
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│              TASK 1 — fetch_news  (Airflow PythonOperator)      │
│  Raw articles → pushed to XCom as  raw_articles                 │
└──────────────────────────┬──────────────────────────────────────┘
                           │  XCom
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│           TASK 2 — transform_articles  (PythonOperator)         │
│  ✔ Extract & validate titles                                    │
│  ✔ Trim + collapse whitespace                                   │
│  ✔ UTF-8 encoding cleanup                                       │
│  ✔ Truncate to 255 chars                                        │
│  ✔ Case-insensitive deduplication                               │
│  ✔ Build clean schema (id, title, source, url, dates)           │
│  Clean articles → pushed to XCom as  clean_articles             │
└──────────────────────────┬──────────────────────────────────────┘
                           │  XCom
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│           TASK 3 — load_into_mongodb  (PythonOperator)          │
│  insert_many() → digital_tech_news.news                         │
└─────────────────────────────────────────────────────────────────┘
                           ▲
              Scheduled daily at 06:30 UTC by Airflow
```

---

## Project Roadmap

```mermaid
flowchart TD
    A["Phase 1 — Project Setup"] --> B["Phase 2 — Extraction Layer"]
    B --> C["Phase 3 — Transformation Layer"]
    C --> D["Phase 4 — Load Layer"]
    D --> E["Phase 5 — Airflow DAG"]
    E --> F["Phase 6 — Unit Testing"]
    F --> G["Phase 7 — Docker + CI/CD"]

    subgraph Extract
        B1["extract.py — NewsAPI /v2/everything"]
        B2["Rolling 24h UTC window"]
        B3["Return raw article list"]
    end
    subgraph Transform
        C1["transform.py — title cleaning"]
        C2["Trim, encode, truncate, deduplicate"]
        C3["Build clean schema"]
    end
    subgraph Load
        D1["load_mongo.py — insert_many()"]
        D2["digital_tech_news.news collection"]
    end
    subgraph DAG["Airflow DAG"]
        E1["fetch_news → XCom → transform_articles → XCom → load_into_mongodb"]
        E2["Schedule: 06:30 UTC daily"]
        E3["retries=2, no overlap, catchup=False"]
    end
    subgraph Tests
        F1["test_fetch.py — mocked API"]
        F2["test_transform.py — 11 unit tests"]
        F3["test_load.py — mocked MongoDB"]
    end
```

## DAG Structure

```mermaid
graph LR
    A[fetch_news] -->|XCom: raw_articles| B[transform_articles]
    B -->|XCom: clean_articles| C[load_into_mongodb]
```

---

## Repository Structure

```
news-airflow-mongodb-etl/
│
├── dags/
│   └── news_ingestion_dag.py        # Airflow DAG: 3 tasks + XCom + scheduling
│
├── news_pipeline/
│   ├── __init__.py
│   ├── extract.py                   # fetch_news() — NewsAPI call + 24h window
│   ├── transform.py                 # transform_articles() — clean + validate
│   └── load_mongo.py                # load_articles_to_mongo() — insert_many
│
├── tests/
│   ├── test_fetch.py                # 5 tests — mocked API (no real key needed)
│   ├── test_transform.py            # 11 tests — all transformation rules
│   └── test_load.py                 # 6 tests — mocked MongoDB
│
├── config/
│   └── config.py                    # Centralized config from env vars
│
├── .github/workflows/ci.yml         # CI: lint + all 3 test suites
├── docker-compose.yml               # Airflow 2.9 + MongoDB 7 + Mongo Express
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | **Python 3.11** |
| Orchestration | **Apache Airflow 2.9** (PythonOperator, XCom, Variables) |
| Data Source | **NewsAPI** REST API |
| Database | **MongoDB 7** |
| DB Driver | **pymongo** |
| Testing | **unittest + unittest.mock** (no real API key or DB needed) |
| Local Dev | **Docker Compose** (Airflow + PostgreSQL + MongoDB + Mongo Express) |
| CI/CD | **GitHub Actions** |

---

## Getting Started

### Prerequisites
- Docker + Docker Compose
- A free **NewsAPI key** from [newsapi.org/register](https://newsapi.org/register)

### 1. Clone and configure

```bash
git clone https://github.com/SaraZarei/news-airflow-mongodb-etl.git
cd news-airflow-mongodb-etl

cp .env.example .env
# Edit .env → set NEWS_API_KEY=your_actual_key
```

### 2. Start the full stack

```bash
# First time only
echo "AIRFLOW_UID=$(id -u)" >> .env
docker compose up airflow-init

# Start everything
docker compose up -d
```

### 3. Open Airflow UI

Go to **http://localhost:8080** (login: `admin` / `admin`)

Set Airflow Variables in the UI under **Admin → Variables**:

| Key | Value |
|---|---|
| `news_api_key` | your NewsAPI key |
| `mongo_url` | `mongodb://mongodb:27017/` |

### 4. Enable and trigger the DAG

- Find `daily_news_ingestion_into_mongodb` in the DAG list
- Toggle it **ON**
- Click **Trigger DAG** to run immediately

### 5. Check results in Mongo Express

Open **http://localhost:8081** → `digital_tech_news` → `news`

---

## Pipeline Details

### Extraction (`extract.py`)

- Calls `GET /v2/everything` with `q=technology`
- Uses a **rolling 24-hour UTC window** (`from` / `to` parameters)
- Returns up to 100 articles per run
- Returns `[]` on any error — Airflow task then fails cleanly and retries

### Transformation (`transform.py`)

Each article goes through these steps in order:

| Step | What happens |
|---|---|
| Extract title | Skip records with null or non-string title |
| Trim | Strip whitespace, collapse internal spaces |
| Encode | Remove invalid UTF-8 characters |
| Truncate | Cap at 255 characters |
| Deduplicate | Skip titles already seen (case-insensitive) |
| Schema | Output: `id, title, source, url, published_at, fetched_date` |

### Load (`load_mongo.py`)

- Connects to MongoDB using the configured URI
- Uses `insert_many(ordered=False)` — partial success allowed
- Logs inserted count and any write errors
- Connection closed in `finally` block — no leaked connections

### Airflow XCom Flow

```
fetch_task    xcom_push(key="raw_articles",   value=[...])
transform_task xcom_pull(key="raw_articles",  task_ids="fetch_news")
transform_task xcom_push(key="clean_articles", value=[...])
load_task      xcom_pull(key="clean_articles", task_ids="transform_articles")
```

---

## Running Tests

```bash
# Install test dependencies
pip install -r requirements.txt

# Run all tests
pytest tests/ -v

# Run individual suites
pytest tests/test_transform.py -v    # no external deps needed
pytest tests/test_fetch.py -v        # uses mocked requests
pytest tests/test_load.py -v         # uses mocked pymongo
```

All tests use `unittest.mock` — **no real API key or MongoDB connection is required**.

---

## CI/CD

GitHub Actions runs on every push:
1. `ruff` lint check
2. `black` format check
3. All 3 test suites (`test_transform`, `test_fetch`, `test_load`)

---

## Future Enhancements

- **Incremental deduplication in MongoDB** — index on `url` to prevent re-inserting same articles across days
- **Multiple search keywords** — technology, AI, data engineering
- **Article category classification** — NLP tagging on titles
- **Dashboard** — Metabase or Mongo Charts connected to the news collection
- **Alerting** — Slack notification on DAG failure

---

## Author

**Sara Zarei** — Data Analytics Engineer  
Munich, Germany
