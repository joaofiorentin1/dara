import json

import pytest

from dara.tools.dbt import DbtManifest

SOURCE = "source.shop.raw.orders"
STG = "model.shop.stg_orders"
FCT = "model.shop.fct_orders"
TEST = "test.shop.not_null_fct_orders_id.abc123"

MANIFEST = {
    "nodes": {
        STG: {"unique_id": STG, "name": "stg_orders", "resource_type": "model"},
        FCT: {"unique_id": FCT, "name": "fct_orders", "resource_type": "model"},
        TEST: {"unique_id": TEST, "name": "not_null_fct_orders_id", "resource_type": "test"},
    },
    "sources": {SOURCE: {"unique_id": SOURCE, "name": "orders", "resource_type": "source"}},
    "parent_map": {TEST: [FCT], FCT: [STG], STG: [SOURCE]},
    "child_map": {SOURCE: [STG], STG: [FCT], FCT: [TEST]},
}


@pytest.fixture
def manifest_file(settings):
    settings.dbt_manifest_path.write_text(json.dumps(MANIFEST))
    return settings.dbt_manifest_path


@pytest.fixture
def dbt(settings, manifest_file):
    return DbtManifest(settings)


def ids(nodes):
    return [n["unique_id"] for n in nodes]


def test_missing_manifest_raises(settings):
    with pytest.raises(FileNotFoundError, match="dbt manifest not found"):
        DbtManifest(settings).health()


def test_health_returns_true_with_manifest(dbt):
    assert dbt.health() is True


def test_manifest_is_cached_after_first_read(dbt, manifest_file):
    dbt.health()
    manifest_file.unlink()
    assert dbt.get_node("fct_orders")["unique_id"] == FCT


def test_get_node_by_name(dbt):
    assert dbt.get_node("stg_orders")["unique_id"] == STG


def test_get_node_by_unique_id_suffix(dbt):
    assert dbt.get_node("not_null_fct_orders_id.abc123")["unique_id"] == TEST


def test_get_node_unknown_returns_none(dbt):
    assert dbt.get_node("missing") is None


def test_task_matches_model_with_same_name(dbt):
    assert dbt.get_model_for_task("fct_orders")["unique_id"] == FCT


def test_task_test_prefix_is_ignored(dbt):
    assert dbt.get_model_for_task("test_stg_orders")["unique_id"] == STG


def test_task_matches_partial_node_name(dbt):
    assert dbt.get_model_for_task("test_not_null_fct_orders")["unique_id"] == TEST


def test_unrelated_task_returns_none(dbt):
    assert dbt.get_model_for_task("send_email") is None


def test_upstream_starts_at_the_node(dbt):
    assert ids(dbt.get_upstream_models(FCT, depth=2)) == [FCT, STG]


def test_upstream_reaches_sources(dbt):
    assert SOURCE in ids(dbt.get_upstream_models(FCT))


def test_upstream_depth_one_is_only_the_node(dbt):
    assert ids(dbt.get_upstream_models(FCT, depth=1)) == [FCT]


def test_upstream_does_not_repeat_shared_parents(settings):
    nodes = {k: {"unique_id": k} for k in ("a", "b", "c", "d")}
    parents = {"a": ["b", "c"], "b": ["d"], "c": ["d"]}
    settings.dbt_manifest_path.write_text(json.dumps({"nodes": nodes, "parent_map": parents}))
    assert sorted(ids(DbtManifest(settings).get_upstream_models("a"))) == ["a", "b", "c", "d"]


def test_downstream_follows_children(dbt):
    assert ids(dbt.get_downstream_models(STG)) == [STG, FCT, TEST]


def test_downstream_respects_depth(dbt):
    assert ids(dbt.get_downstream_models(STG, depth=2)) == [STG, FCT]


def test_get_test_info_returns_the_test(dbt):
    assert dbt.get_test_info("not_null_fct_orders_id")["unique_id"] == TEST


def test_get_test_info_ignores_models(dbt):
    assert dbt.get_test_info("fct_orders") is None


def test_failed_tests_come_from_run_results(dbt, manifest_file):
    results = [{"unique_id": s, "status": s} for s in ("pass", "fail", "error", "skipped")]
    (manifest_file.parent / "run_results.json").write_text(json.dumps({"results": results}))
    assert [r["status"] for r in dbt.list_failed_tests()] == ["fail", "error"]


def test_failed_tests_empty_without_run_results(dbt):
    assert dbt.list_failed_tests() == []


def test_failed_tests_accept_custom_path(dbt, tmp_path):
    path = tmp_path / "custom.json"
    path.write_text(json.dumps({"results": [{"status": "fail"}]}))
    assert dbt.list_failed_tests(str(path)) == [{"status": "fail"}]


def test_downstream_does_not_repeat_shared_children(settings):
    nodes = {k: {"unique_id": k} for k in ("a", "b", "c", "d")}
    children = {"a": ["b", "c"], "b": ["d"], "c": ["d"]}
    settings.dbt_manifest_path.write_text(json.dumps({"nodes": nodes, "child_map": children}))
    assert sorted(ids(DbtManifest(settings).get_downstream_models("a"))) == ["a", "b", "c", "d"]
