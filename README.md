# NASA APOD ETL Pipeline

An automated, containerized ETL pipeline that retrieves NASA's **Astronomy Picture of the Day (APOD)**, validates its metadata, and loads it into PostgreSQL using **Apache Airflow** and the **Astro CLI**.

![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)

## Overview

The `project1_nasa` DAG runs daily with catchup disabled.

```text
NASA APOD API
    |
create_table
    |
extract_apod (HTTP, retry policy)
    |
transform_apod_data (schema + quality validation)
    |
load_data_to_postgres (date-keyed UPSERT)
    |
PostgreSQL: apod_data
```

## Reliability and data correctness

- **DAG parsing and structure tests:** `DagBag` tests verify importability, registration, tags, task dependencies, and retry configuration.
- **Failure handling:** Airflow retries tasks after exceptions. The default policy is two retries with a five-minute delay and exponential backoff (capped at 30 minutes). NASA HTTP extraction has three retries, a two-minute base delay, a 20-minute cap, and a two-minute execution timeout.
- **Idempotent loading:** `apod_data.date` is unique and the parameterized insert uses `ON CONFLICT (date) DO UPDATE`. A retry or manual rerun updates that date's row instead of creating a duplicate.
- **Data-quality validation:** The transformation task rejects non-object responses, missing values, invalid dates, unsupported media types, overlong titles, and non-HTTP(S) URLs. Invalid data never reaches the load task.
- **Safe execution:** `max_active_runs=1` avoids overlapping daily DAG runs.

> Existing databases are not automatically migrated by `CREATE TABLE IF NOT EXISTS`. If you created `apod_data` before the unique constraint was introduced, apply this once after checking for duplicate dates:
>
> ```sql
> ALTER TABLE apod_data ADD CONSTRAINT apod_data_date_key UNIQUE (date);
> ```

## Project structure

```text
dags/
  etl.py
tests/
  dags/
    test_dag_example.py
    test_apod_tasks.py
Outputs/
  ETL Pipeline Architecture.png
  DAG Run.png
  Task Instances.png
Dockerfile
docker-compose.yaml
requirements.txt
README.md
```

## Technology

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow (TaskFlow API and HttpOperator) |
| Runtime | Astro CLI / Docker |
| Language | Python |
| Source | NASA APOD REST API |
| Destination | PostgreSQL |
| Tests | pytest, Airflow DagBag, mocked PostgresHook |

## Getting started

### Prerequisites

- Docker Desktop
- Astro CLI
- NASA API key from [api.nasa.gov](https://api.nasa.gov/)

### Start the destination database

```bash
docker-compose up -d
```

### Start Airflow

```bash
astro dev start
```

### Configure Airflow connections

Create these connections in Airflow (Admin → Connections), or through your local Airflow settings:

| Conn Id | Type | Configuration |
|---|---|---|
| `nasa_api` | HTTP | Host: `https://api.nasa.gov`; Extra: `{"api_key":"YOUR_NASA_API_KEY"}` |
| `postgres_default` | Postgres | Host reachable from Airflow container (for example `postgres_db`); port `5432`; database/user/password matching the destination database |

Unpause and trigger `project1_nasa` in the Airflow UI.

## Run tests

Run the full suite inside the project Astro runtime:

```bash
astro dev pytest
```

Or use pytest in an environment where the project's Airflow runtime and providers are installed:

```bash
pytest -q
```

The task tests mock PostgreSQL access; they do not require a live NASA API call or a live destination database.

## Stopping services

```bash
astro dev stop
docker-compose down
```

## Screenshots

**DAG run**

![DAG Run](Outputs/DAG%20Run.png)

**Task instances**

![Task Instances](Outputs/Task%20Instances.png)

---

Built with [Apache Airflow](https://airflow.apache.org/) and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview/).
