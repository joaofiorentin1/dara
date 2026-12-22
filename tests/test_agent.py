import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from dara import agent


def text(value):
    return SimpleNamespace(type="text", text=value)


def tool_use(name, tool_input, use_id="t1"):
    return SimpleNamespace(type="tool_use", name=name, input=tool_input, id=use_id)


def reply(*blocks, stop_reason="end_turn"):
    return SimpleNamespace(content=list(blocks), stop_reason=stop_reason)


@pytest.fixture
def tools(monkeypatch):
    fakes = SimpleNamespace(airflow=Mock(), bq=Mock(), dbt=Mock())
    monkeypatch.setattr(agent, "AirflowClient", lambda settings: fakes.airflow)
    monkeypatch.setattr(agent, "BigQueryClient", lambda settings: fakes.bq)
    monkeypatch.setattr(agent, "DbtManifest", lambda settings: fakes.dbt)
    return fakes


@pytest.fixture
def claude(monkeypatch, tools):
    """Scripted model: returns queued replies and keeps the messages of each request."""
    model = SimpleNamespace(replies=[], requests=[], kwargs=[])

    def create(**kwargs):
        model.kwargs.append(kwargs)
        model.requests.append(list(kwargs["messages"]))
        return model.replies.pop(0)

    client = SimpleNamespace(messages=SimpleNamespace(create=create))
    monkeypatch.setattr(agent.anthropic, "Anthropic", lambda api_key: client)
    return model


def dispatch(tools, name, tool_input):
    return agent._dispatch_tool(name, tool_input, tools.airflow, tools.bq, tools.dbt)


def test_unknown_tool_returns_error(tools):
    assert dispatch(tools, "nope", {}) == {"error": "Unknown tool: nope"}


@pytest.mark.parametrize("tool", agent.TOOLS, ids=lambda t: t["name"])
def test_declared_tools_run_with_required_inputs(tools, tool):
    required = {key: "x" for key in tool["input_schema"].get("required", [])}
    result = dispatch(tools, tool["name"], required)
    assert isinstance(result, Mock)


def test_task_log_defaults_to_first_try(tools):
    dispatch(tools, "get_task_log", {"dag_id": "d", "dag_run_id": "r", "task_id": "t"})
    tools.airflow.get_task_log.assert_called_once_with("d", "r", "t", 1)


def test_task_without_dbt_model_returns_error(tools):
    tools.dbt.get_model_for_task.return_value = None
    result = dispatch(tools, "get_dbt_model_for_task", {"task_id": "send_email"})
    assert result == {"error": "No dbt model found for task 'send_email'"}


def test_lineage_defaults_to_three_levels(tools):
    dispatch(tools, "get_upstream_lineage", {"node_unique_id": "m"})
    dispatch(tools, "get_downstream_lineage", {"node_unique_id": "m"})
    tools.dbt.get_upstream_models.assert_called_once_with("m", 3)
    tools.dbt.get_downstream_models.assert_called_once_with("m", 3)


def test_bigquery_lookups_default_to_24_hours(tools):
    dispatch(tools, "get_bq_recent_failures", {})
    dispatch(tools, "get_bq_jobs_for_dag", {"dag_id": "d"})
    tools.bq.get_recent_job_failures.assert_called_once_with(24)
    tools.bq.get_recent_jobs_for_dag.assert_called_once_with("d", 24)


def test_investigation_returns_final_text(claude):
    claude.replies = [reply(text("root cause"))]
    assert agent.run_investigation("sales", output_format="markdown") == "root cause"


def test_prompt_includes_optional_details(claude):
    claude.replies = [reply(text("ok"))]
    agent.run_investigation("sales", "load", "r1", "30% below", output_format="markdown")
    prompt = claude.requests[0][0]["content"]
    assert prompt == (
        "Investigate the failure of DAG `sales`, specifically task `load` (run_id: r1)"
        ". Additional context: 30% below"
    )


def test_tool_results_are_sent_back(claude, tools):
    tools.bq.check_table_freshness.return_value = {"row_count": 0}
    call = tool_use("check_table_freshness", {"dataset": "d", "table": "t"}, use_id="abc")
    claude.replies = [reply(call, stop_reason="tool_use"), reply(text("done"))]
    agent.run_investigation("sales", output_format="markdown")
    result = claude.requests[1][-1]["content"][0]
    assert result["tool_use_id"] == "abc"
    assert json.loads(result["content"]) == {"row_count": 0}


def test_tool_errors_are_reported_to_the_model(claude, tools):
    tools.bq.check_table_freshness.side_effect = RuntimeError("no access")
    call = tool_use("check_table_freshness", {"dataset": "d", "table": "t"})
    claude.replies = [reply(call, stop_reason="tool_use"), reply(text("done"))]
    assert agent.run_investigation("sales", output_format="markdown") == "done"
    result = claude.requests[1][-1]["content"][0]
    assert json.loads(result["content"]) == {"error": "no access"}


def test_investigation_stops_after_ten_rounds(claude, tools):
    tools.bq.get_recent_job_failures.return_value = []
    call = tool_use("get_bq_recent_failures", {})
    claude.replies = [reply(call, stop_reason="tool_use") for _ in range(11)]
    result = agent.run_investigation("sales", output_format="markdown")
    assert result == "Investigation reached maximum iterations without conclusion."
    assert len(claude.requests) == 10


def test_json_output_wraps_the_report(capsys):
    agent._render_output("causa: nulos", "json")
    assert json.loads(capsys.readouterr().out.strip()) == {"report": "causa: nulos"}


def test_markdown_output_is_unchanged(capsys):
    agent._render_output("# Report", "markdown")
    assert capsys.readouterr().out.strip() == "# Report"


def test_terminal_output_shows_the_report(capsys):
    agent._render_output("root cause", "terminal")
    out = capsys.readouterr().out
    assert "dara — RCA Report" in out
    assert "root cause" in out


def test_request_carries_prompt_tools_and_model(claude):
    claude.replies = [reply(text("ok"))]
    agent.run_investigation("sales", output_format="markdown")
    sent = claude.kwargs[0]
    assert sent["system"] == agent.SYSTEM_PROMPT
    assert sent["tools"] == agent.TOOLS
    assert sent["model"] == agent.settings.anthropic_model


def test_assistant_turn_precedes_tool_results(claude, tools):
    tools.bq.get_recent_job_failures.return_value = []
    call = tool_use("get_bq_recent_failures", {})
    claude.replies = [reply(call, stop_reason="tool_use"), reply(text("done"))]
    agent.run_investigation("sales", output_format="markdown")
    assert [m["role"] for m in claude.requests[1]] == ["user", "assistant", "user"]
    assert claude.requests[1][1]["content"] == [call]


def test_all_tool_calls_in_a_turn_are_answered(claude, tools):
    tools.bq.get_recent_job_failures.return_value = []
    calls = [tool_use("get_bq_recent_failures", {}, use_id=i) for i in ("a", "b")]
    claude.replies = [reply(*calls, stop_reason="tool_use"), reply(text("done"))]
    agent.run_investigation("sales", output_format="markdown")
    assert [r["tool_use_id"] for r in claude.requests[1][-1]["content"]] == ["a", "b"]


def test_investigation_prints_the_report(claude, capsys):
    claude.replies = [reply(text("root cause"))]
    agent.run_investigation("sales", output_format="json")
    assert json.dumps({"report": "root cause"}) in capsys.readouterr().out


class ReadTracker(dict):
    """Input dict that remembers which keys the dispatcher reads."""

    def __init__(self, *args):
        super().__init__(*args)
        self.read = set()

    def __getitem__(self, key):
        self.read.add(key)
        return super().__getitem__(key)

    def get(self, key, default=None):
        self.read.add(key)
        return super().get(key, default)


@pytest.mark.parametrize("tool", agent.TOOLS, ids=lambda t: t["name"])
def test_dispatch_reads_exactly_the_declared_inputs(tools, tool):
    declared = tool["input_schema"]["properties"]
    inputs = ReadTracker({key: "x" for key in declared})
    dispatch(tools, tool["name"], inputs)
    assert inputs.read == set(declared)


def test_airflow_tools_forward_explicit_inputs(tools):
    dispatch(tools, "get_dag_run_summary", {"dag_id": "d", "run_id": "r"})
    log = {"dag_id": "d", "dag_run_id": "r", "task_id": "t", "try_number": 2}
    dispatch(tools, "get_task_log", log)
    tools.airflow.get_dag_run_summary.assert_called_once_with("d", "r")
    tools.airflow.get_task_log.assert_called_once_with("d", "r", "t", 2)


def test_lineage_tools_forward_depth(tools):
    dispatch(tools, "get_upstream_lineage", {"node_unique_id": "m", "depth": 5})
    dispatch(tools, "get_downstream_lineage", {"node_unique_id": "m", "depth": 1})
    tools.dbt.get_upstream_models.assert_called_once_with("m", 5)
    tools.dbt.get_downstream_models.assert_called_once_with("m", 1)


def test_bigquery_tools_forward_explicit_inputs(tools):
    dispatch(tools, "get_bq_recent_failures", {"hours": 2})
    dispatch(tools, "get_bq_jobs_for_dag", {"dag_id": "d", "hours": 3})
    dispatch(tools, "check_table_freshness", {"dataset": "sales", "table": "orders"})
    tools.bq.get_recent_job_failures.assert_called_once_with(2)
    tools.bq.get_recent_jobs_for_dag.assert_called_once_with("d", 3)
    tools.bq.check_table_freshness.assert_called_once_with("sales", "orders")
