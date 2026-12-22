import httpx
import pytest

from dara.tools.airflow import AirflowClient

RUN = "manual__2026-01-01"


class FakeAirflow:
    """Stands in for httpx.get: answers by URL suffix and records each call."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def get(self, url, auth=None, params=None, timeout=None):
        self.calls.append({"url": url, "auth": auth, "params": params})
        for suffix, answer in self.routes.items():
            if url.endswith(suffix):
                kwargs = {"text": answer} if isinstance(answer, str) else {"json": answer}
                return httpx.Response(200, request=httpx.Request("GET", url), **kwargs)
        return httpx.Response(404, request=httpx.Request("GET", url))


@pytest.fixture
def airflow(monkeypatch, settings):
    def build(routes):
        fake = FakeAirflow(routes)
        monkeypatch.setattr(httpx, "get", fake.get)
        return AirflowClient(settings), fake

    return build


def test_base_url_trailing_slash_is_stripped(airflow):
    client, fake = airflow({"/health": {}})
    client.health()
    assert fake.calls[0]["url"] == "http://airflow.test/api/v1/health"


def test_requests_use_configured_credentials(airflow):
    client, fake = airflow({"/health": {}})
    client.health()
    assert fake.calls[0]["auth"] == ("user", "pass")


def test_http_error_is_raised(airflow):
    client, _ = airflow({})
    with pytest.raises(httpx.HTTPStatusError):
        client.health()


def test_health_returns_true_when_reachable(airflow):
    client, _ = airflow({"/health": {"scheduler": {"status": "healthy"}}})
    assert client.health() is True


def test_get_dag_returns_payload(airflow):
    client, _ = airflow({"/dags/sales": {"dag_id": "sales"}})
    assert client.get_dag("sales") == {"dag_id": "sales"}


def test_dag_runs_are_requested_newest_first(airflow):
    client, fake = airflow({"/dagRuns": {"dag_runs": []}})
    client.get_dag_runs("sales", limit=2)
    assert fake.calls[0]["params"] == {"limit": 2, "order_by": "-execution_date"}


def test_dag_runs_default_to_empty_list(airflow):
    client, _ = airflow({"/dagRuns": {}})
    assert client.get_dag_runs("sales") == []


def test_latest_run_is_the_first_returned(airflow):
    client, _ = airflow({"/dagRuns": {"dag_runs": [{"dag_run_id": "new"}, {"dag_run_id": "old"}]}})
    assert client.get_latest_run("sales") == {"dag_run_id": "new"}


def test_latest_run_is_none_without_runs(airflow):
    client, _ = airflow({"/dagRuns": {"dag_runs": []}})
    assert client.get_latest_run("sales") is None


def test_task_instances_are_unwrapped(airflow):
    tasks = [{"task_id": "load", "state": "success"}]
    client, _ = airflow({f"/dagRuns/{RUN}/taskInstances": {"task_instances": tasks}})
    assert client.get_task_instances("sales", RUN) == tasks


def test_task_log_uses_the_requested_try(airflow):
    client, _ = airflow({f"/dags/sales/dagRuns/{RUN}/taskInstances/load/logs/3": "boom"})
    assert client.get_task_log("sales", RUN, "load", try_number=3) == "boom"


def test_failed_tasks_exclude_other_states(airflow):
    states = ["success", "failed", "skipped", "upstream_failed"]
    tasks = [{"task_id": s, "state": s} for s in states]
    client, _ = airflow({"/taskInstances": {"task_instances": tasks}})
    failed = client.get_failed_tasks("sales", RUN)
    assert [t["task_id"] for t in failed] == ["failed", "upstream_failed"]


def test_summary_falls_back_to_latest_run(airflow):
    client, _ = airflow({
        "/dagRuns": {"dag_runs": [{"dag_run_id": RUN}]},
        f"/dagRuns/{RUN}": {"state": "failed", "start_date": "s", "end_date": "e"},
        "/taskInstances": {"task_instances": [{"task_id": "load", "state": "failed"}]},
    })
    summary = client.get_dag_run_summary("sales")
    assert summary["run_id"] == RUN
    assert summary["state"] == "failed"
    assert [t["task_id"] for t in summary["failed_tasks"]] == ["load"]


def test_summary_with_run_id_skips_run_lookup(airflow):
    client, fake = airflow({
        f"/dagRuns/{RUN}": {"state": "success"},
        "/taskInstances": {"task_instances": []},
    })
    assert client.get_dag_run_summary("sales", RUN)["state"] == "success"
    assert not any(c["url"].endswith("/dagRuns") for c in fake.calls)


def test_summary_reports_dag_without_runs(airflow):
    client, _ = airflow({"/dagRuns": {"dag_runs": []}})
    assert client.get_dag_run_summary("sales") == {"error": "No runs found for DAG sales"}


def test_task_log_http_error_is_raised(airflow):
    client, _ = airflow({})
    with pytest.raises(httpx.HTTPStatusError):
        client.get_task_log("sales", RUN, "load")


def test_summary_keeps_run_dates(airflow):
    dates = {"execution_date": "d0", "start_date": "d1", "end_date": "d2"}
    client, _ = airflow({f"/dagRuns/{RUN}": dates, "/taskInstances": {"task_instances": []}})
    summary = client.get_dag_run_summary("sales", RUN)
    assert {key: summary[key] for key in dates} == dates
