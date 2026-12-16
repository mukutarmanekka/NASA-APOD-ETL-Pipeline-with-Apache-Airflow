"""Unit tests for APOD validation and database retry/idempotency behavior."""
from unittest.mock import MagicMock, patch

import pytest

from dags.etl import validate_apod_data


VALID_APOD = {
    "title": "A test image",
    "explanation": "A detailed astronomy explanation.",
    "url": "https://apod.nasa.gov/apod/image/test.jpg",
    "date": "2025-01-01",
    "media_type": "image",
}


@pytest.mark.parametrize("payload", [None, [], "not-json", 42])
def test_validation_rejects_non_object_payloads(payload):
    with pytest.raises(ValueError, match="JSON object"):
        validate_apod_data(payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("title", ""),
        ("explanation", ""),
        ("url", ""),
        ("date", ""),
        ("media_type", ""),
    ],
)
def test_validation_rejects_missing_required_values(field, value):
    payload = {**VALID_APOD, field: value}
    with pytest.raises(ValueError, match="missing required fields"):
        validate_apod_data(payload)


@pytest.mark.parametrize("date", ["01-01-2025", "2025/01/01", "not-a-date"])
def test_validation_rejects_invalid_dates(date):
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        validate_apod_data({**VALID_APOD, "date": date})


def test_validation_rejects_unsupported_media_type():
    with pytest.raises(ValueError, match="Unsupported"):
        validate_apod_data({**VALID_APOD, "media_type": "audio"})


def test_validation_rejects_non_http_url():
    with pytest.raises(ValueError, match="HTTP"):
        validate_apod_data({**VALID_APOD, "url": "file:///tmp/image.jpg"})


def test_validation_rejects_overlong_title():
    with pytest.raises(ValueError, match="255"):
        validate_apod_data({**VALID_APOD, "title": "x" * 256})


def test_validation_returns_only_contract_fields():
    payload = {**VALID_APOD, "copyright": "NASA", "unexpected": True}
    assert validate_apod_data(payload) == VALID_APOD


@patch("dags.etl.PostgresHook")
def test_create_table_is_repeatable_and_enforces_unique_date(postgres_hook):
    from dags.etl import create_table

    hook = MagicMock()
    postgres_hook.return_value = hook
    create_table.function()
    create_table.function()

    assert hook.run.call_count == 2
    sql = hook.run.call_args.args[0]
    assert "CREATE TABLE IF NOT EXISTS" in sql
    assert "date DATE NOT NULL UNIQUE" in sql


@patch("dags.etl.PostgresHook")
def test_load_uses_date_keyed_upsert(postgres_hook):
    from dags.etl import load_data_to_postgres

    hook = MagicMock()
    postgres_hook.return_value = hook
    load_data_to_postgres.function(VALID_APOD)
    load_data_to_postgres.function(VALID_APOD)

    assert hook.run.call_count == 2
    sql = hook.run.call_args.args[0]
    assert "ON CONFLICT (date) DO UPDATE" in sql
    assert hook.run.call_args.kwargs["parameters"] == (
        VALID_APOD["title"],
        VALID_APOD["explanation"],
        VALID_APOD["url"],
        VALID_APOD["date"],
        VALID_APOD["media_type"],
    )


@patch("dags.etl.PostgresHook")
def test_load_failure_is_propagated_for_airflow_retry(postgres_hook):
    from dags.etl import load_data_to_postgres

    hook = MagicMock()
    hook.run.side_effect = RuntimeError("database temporarily unavailable")
    postgres_hook.return_value = hook

    with pytest.raises(RuntimeError, match="temporarily unavailable"):
        load_data_to_postgres.function(VALID_APOD)


def test_failed_validation_prevents_loading():
    from dags.etl import load_data_to_postgres

    with patch("dags.etl.PostgresHook") as postgres_hook:
        with pytest.raises(ValueError):
            load_data_to_postgres.function(validate_apod_data({}))
        postgres_hook.assert_not_called()
