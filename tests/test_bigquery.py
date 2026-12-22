import pytest
from google.cloud import bigquery

from dara.tools.bigquery import BigQueryClient


class FakeBigQuery:
    """Replaces bigquery.Client and records the SQL it receives."""

    created = []

    def __init__(self, project):
        self.project = project
        self.queries = []
        self.rows = []
        FakeBigQuery.created.append(self)

    def list_datasets(self, max_results):
        return iter([])

    def query(self, sql):
        self.queries.append(sql)
        return self

    def result(self):
        return self.rows


@pytest.fixture
def bq(monkeypatch, settings):
    monkeypatch.setattr(FakeBigQuery, "created", [])
    monkeypatch.setattr(bigquery, "Client", FakeBigQuery)
    return BigQueryClient(settings)


def test_client_is_created_on_first_use_only(bq):
    assert FakeBigQuery.created == []
    bq.health()
    bq.health()
    assert [c.project for c in FakeBigQuery.created] == ["my-project"]


def test_health_returns_true_when_reachable(bq):
    assert bq.health() is True


def test_rows_are_returned_as_dicts(bq):
    bq._get_client().rows = [(("job_id", "j1"),)]
    assert bq.get_recent_job_failures() == [{"job_id": "j1"}]


def test_job_failures_filter_by_hours_and_error(bq):
    bq.get_recent_job_failures(hours=6)
    sql = bq._get_client().queries[0]
    assert "INTERVAL 6 HOUR" in sql
    assert "error_result IS NOT NULL" in sql


def test_table_history_filters_by_table_and_days(bq):
    bq.get_table_row_count_history("sales", "orders", days=3)
    sql = bq._get_client().queries[0]
    assert "INTERVAL 3 DAY" in sql
    assert "t.dataset_id = 'sales' AND t.table_id = 'orders'" in sql


def test_freshness_returns_first_row(bq):
    bq._get_client().rows = [{"last_partition": "2026-01-01", "row_count": 7}]
    assert bq.check_table_freshness("sales", "orders")["row_count"] == 7
    assert "`my-project.sales.orders`" in bq._get_client().queries[0]


def test_freshness_without_rows_is_empty(bq):
    assert bq.check_table_freshness("sales", "orders") == {}


def test_jobs_for_dag_unnest_labels(bq):
    bq.get_recent_jobs_for_dag("sales", hours=12)
    sql = bq._get_client().queries[0]
    assert "INTERVAL 12 HOUR" in sql
    assert "FROM UNNEST(labels) l" in sql
    assert "l.key = 'airflow-dag' AND l.value = LOWER('sales')" in sql
