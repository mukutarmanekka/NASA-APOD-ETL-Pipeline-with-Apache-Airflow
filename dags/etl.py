"""Daily NASA Astronomy Picture of the Day ETL.

The destination is keyed by APOD date, making retries and manual re-runs safe.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


def validate_apod_data(response):
    """Validate the NASA API payload and return a normalized record."""
    if not isinstance(response, dict):
        raise ValueError("NASA APOD response must be a JSON object")

    required_fields = ("title", "explanation", "url", "date", "media_type")
    missing = [field for field in required_fields if not response.get(field)]
    if missing:
        raise ValueError(f"NASA APOD response is missing required fields: {', '.join(missing)}")

    media_type = response["media_type"]
    if media_type not in {"image", "video"}:
        raise ValueError(f"Unsupported APOD media_type: {media_type}")

    try:
        datetime.strptime(response["date"], "%Y-%m-%d")
    except (TypeError, ValueError) as exc:
        raise ValueError("APOD date must use YYYY-MM-DD format") from exc

    if not isinstance(response["title"], str) or len(response["title"]) > 255:
        raise ValueError("APOD title must be a string of at most 255 characters")
    if not isinstance(response["explanation"], str):
        raise ValueError("APOD explanation must be a string")
    if not isinstance(response["url"], str) or not response["url"].startswith(("https://", "http://")):
        raise ValueError("APOD URL must be an absolute HTTP(S) URL")

    return {field: response[field] for field in required_fields}


with DAG(
    dag_id="project1_nasa",
    description="Extract, validate, and load NASA Astronomy Picture of the Day metadata.",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["nasa", "apod", "etl", "postgres"],
    max_active_runs=1,
) as dag:

    @task
    def create_table():
        """Create the destination table and enforce one row per APOD date."""
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
        postgres_hook.run(
            """
            CREATE TABLE IF NOT EXISTS apod_data (
                id SERIAL PRIMARY KEY,
                title VARCHAR(255) NOT NULL,
                explanation TEXT NOT NULL,
                url TEXT NOT NULL,
                date DATE NOT NULL UNIQUE,
                media_type VARCHAR(50) NOT NULL
                    CHECK (media_type IN ('image', 'video'))
            );
            """
        )

    extract_apod = HttpOperator(
        task_id="extract_apod",
        http_conn_id="nasa_api",
        endpoint="planetary/apod",
        method="GET",
        data={"api_key": "{{ conn.nasa_api.extra_dejson.api_key }}"},
        response_filter=lambda response: response.json(),
        log_response=False,
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=20),
        execution_timeout=timedelta(minutes=2),
    )

    @task
    def transform_apod_data(response):
        """Validate NASA's response before allowing it into the warehouse."""
        return validate_apod_data(response)

    @task
    def load_data_to_postgres(apod_data):
        """Upsert by APOD date so retrying a task never creates duplicates."""
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
        postgres_hook.run(
            """
            INSERT INTO apod_data (title, explanation, url, date, media_type)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (date) DO UPDATE SET
                title = EXCLUDED.title,
                explanation = EXCLUDED.explanation,
                url = EXCLUDED.url,
                media_type = EXCLUDED.media_type;
            """,
            parameters=(
                apod_data["title"],
                apod_data["explanation"],
                apod_data["url"],
                apod_data["date"],
                apod_data["media_type"],
            ),
        )

    create_table_task = create_table()
    extracted_response = extract_apod.output
    transformed_data = transform_apod_data(extracted_response)
    load_task = load_data_to_postgres(transformed_data)

    create_table_task >> extract_apod >> transformed_data >> load_task
