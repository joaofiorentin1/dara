import os
from types import SimpleNamespace

import pytest

os.environ.setdefault("ANTHROPIC_API_KEY", "test-key")


@pytest.fixture
def settings(tmp_path):
    return SimpleNamespace(
        airflow_base_url="http://airflow.test/",
        airflow_username="user",
        airflow_password="pass",
        bigquery_project="my-project",
        dbt_manifest_path=tmp_path / "manifest.json",
    )
