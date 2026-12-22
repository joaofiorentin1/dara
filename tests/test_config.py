import pytest

from dara.config import Settings


def test_api_key_is_required(monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY")
    with pytest.raises(KeyError, match="ANTHROPIC_API_KEY"):
        Settings()


def test_defaults_point_to_local_services(monkeypatch):
    for name in ("AIRFLOW_BASE_URL", "DBT_MANIFEST_PATH", "DARA_WEBHOOK_SECRET"):
        monkeypatch.delenv(name, raising=False)
    settings = Settings()
    assert settings.airflow_base_url == "http://localhost:8080"
    assert settings.dbt_manifest_path == "./target/manifest.json"
    assert settings.webhook_secret == ""


def test_environment_overrides_defaults(monkeypatch):
    monkeypatch.setenv("BIGQUERY_PROJECT", "prod")
    assert Settings().bigquery_project == "prod"


def test_webhook_port_is_an_integer(monkeypatch):
    monkeypatch.setenv("DARA_WEBHOOK_PORT", "8123")
    assert Settings().webhook_port == 8123


def test_webhook_secret_comes_from_environment(monkeypatch):
    monkeypatch.setenv("DARA_WEBHOOK_SECRET", "s3cret")
    assert Settings().webhook_secret == "s3cret"


def test_airflow_credentials_are_not_mixed_up(monkeypatch):
    monkeypatch.setenv("AIRFLOW_USERNAME", "ana")
    monkeypatch.setenv("AIRFLOW_PASSWORD", "pw")
    settings = Settings()
    assert (settings.airflow_username, settings.airflow_password) == ("ana", "pw")
