import pytest
from typer.testing import CliRunner

from dara import agent, cli
from dara.tools.airflow import AirflowClient
from dara.tools.bigquery import BigQueryClient
from dara.tools.dbt import DbtManifest

runner = CliRunner()


@pytest.fixture
def healthy(monkeypatch):
    for client in (AirflowClient, BigQueryClient, DbtManifest):
        monkeypatch.setattr(client, "health", lambda self: True)


def test_investigate_forwards_options(monkeypatch):
    calls = []
    monkeypatch.setattr(agent, "run_investigation", lambda **kwargs: calls.append(kwargs))
    args = ["investigate", "sales", "-t", "load", "-r", "r1", "-c", "late", "-o", "json"]
    assert runner.invoke(cli.app, args).exit_code == 0
    assert calls == [{
        "dag_id": "sales", "task_id": "load", "run_id": "r1",
        "context": "late", "output_format": "json",
    }]


def test_investigate_requires_a_dag_id():
    assert runner.invoke(cli.app, ["investigate"]).exit_code == 2


def test_check_lists_all_connections(healthy):
    output = runner.invoke(cli.app, ["check"]).output
    assert [name in output for name in ("✓ Airflow", "✓ BigQuery", "✓ dbt manifest")] == [True] * 3


def test_check_continues_after_a_failure(monkeypatch, healthy):
    def broken(self):
        raise RuntimeError("refused")

    monkeypatch.setattr(AirflowClient, "health", broken)
    output = runner.invoke(cli.app, ["check"]).output
    assert "✗ Airflow: refused" in output
    assert "✓ dbt manifest" in output


def test_serve_uses_host_and_port(monkeypatch):
    calls = []
    monkeypatch.setattr("uvicorn.run", lambda app, host, port: calls.append((host, port)))
    runner.invoke(cli.app, ["serve", "--host", "127.0.0.1", "--port", "9100"])
    assert calls == [("127.0.0.1", 9100)]


def test_defaults_for_output_and_port(monkeypatch):
    seen = {}
    monkeypatch.setattr(agent, "run_investigation", lambda **kwargs: seen.update(kwargs))
    monkeypatch.setattr("uvicorn.run", lambda app, host, port: seen.update(port=port))
    runner.invoke(cli.app, ["investigate", "sales"])
    runner.invoke(cli.app, ["serve"])
    assert (seen["output_format"], seen["port"]) == ("terminal", 9000)
