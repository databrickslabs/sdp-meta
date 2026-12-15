import ast
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml


SOURCE = (
    Path(__file__).resolve().parents[1]
    / "demo/notebooks/multi_source_cdc_runners/validate.py"
).read_text()


@pytest.mark.parametrize(
    "message",
    [
        "Expected: 5 Actual: 0. Failed!",
        "row_filter attachment check FAILED: missing filter",
    ],
)
def test_logged_validation_failure_fails_workflow(message):
    tree = ast.parse(SOURCE)
    checks = ast.Module(body=tree.body[-2:], type_ignores=[])
    with pytest.raises(AssertionError, match="Multi-source CDC validation failed"):
        exec(compile(checks, "<validation>", "exec"), {"log_list": [message]})


def test_successful_report_does_not_raise():
    tree = ast.parse(SOURCE)
    checks = ast.Module(body=tree.body[-2:], type_ignores=[])
    exec(
        compile(checks, "<validation>", "exec"),
        {"log_list": ["Expected: 5 Actual: 5. Passed!"]},
    )


@pytest.mark.parametrize("runner", ["snapshot_runners", "afam_cloudfiles_runners"])
def test_legacy_demo_validation_does_not_swallow_failures(runner):
    source = (
        Path(__file__).resolve().parents[1]
        / f"demo/notebooks/{runner}/validate.py"
    ).read_text()
    tree = ast.parse(source)
    checks = ast.Module(body=tree.body[-2:], type_ignores=[])
    with pytest.raises(AssertionError, match="demo validation failed"):
        exec(
            compile(checks, "<validation>", "exec"),
            {"log_list": ["Expected: 5 Actual: 0. Failed!"]},
        )


@pytest.mark.parametrize("admin,expected_count", [(True, 6), (False, 4)])
def test_cdc_expectations_respect_the_attached_row_filter(admin, expected_count):
    names = {
        "is_admin", "visible_regions", "expected_total",
        "PER_REGION_EXPECTED", "expected_ids",
    }
    nodes = [
        node for node in ast.parse(SOURCE).body
        if (
            isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id in names for target in node.targets)
        )
        or (isinstance(node, ast.If) and ast.unparse(node.test) == "not is_admin")
    ]
    spark = MagicMock()
    spark.sql.return_value.first.return_value = SimpleNamespace(is_admin=admin)
    namespace = {"spark": spark}
    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), "<expectations>", "exec"),
        namespace,
    )
    assert namespace["expected_total"] == expected_count
    assert len(namespace["expected_ids"]) == expected_count
    assert sum(namespace["PER_REGION_EXPECTED"].values()) == expected_count


@pytest.mark.parametrize(
    "admin,bronze_count,silver_count",
    [(True, 51453, 73212), (False, 45430, 64571)],
)
def test_append_flow_counts_respect_delete_row_filter(admin, bronze_count, silver_count):
    source = (
        Path(__file__).resolve().parents[1]
        / "demo/notebooks/afam_cloudfiles_runners/validate.py"
    ).read_text()
    nodes = [
        node for node in ast.parse(source).body
        if (
            isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id in {"UC_TABLES", "is_admin"}
                for target in node.targets
            )
        )
        or (isinstance(node, ast.If) and ast.unparse(node.test) == "not is_admin")
    ]
    spark = MagicMock()
    spark.sql.return_value.first.return_value = SimpleNamespace(is_admin=admin)
    namespace = {
        "spark": spark, "uc_catalog_name": "demo", "bronze_schema": "bronze", "silver_schema": "silver",
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<expectations>", "exec"), namespace)
    assert namespace["UC_TABLES"]["demo.bronze.customers"] == bronze_count
    assert namespace["UC_TABLES"]["demo.silver.customers"] == silver_count


@pytest.mark.parametrize("file_format", ["json", "yml"])
def test_append_template_does_not_duplicate_catalog_qualification(file_format):
    root = Path(__file__).resolve().parents[1]
    path = root / "demo/conf" / file_format / (
        "cloudfiles-onboarding.template" if file_format == "json"
        else "cloudfiles-onboarding.template.yml"
    )
    rows = json.loads(path.read_text()) if file_format == "json" else yaml.safe_load(path.read_text())
    customer = next(row for row in rows if row["bronze_table"] == "customers")
    assert customer["bronze_catalog_demo"] == "{uc_catalog_name}"
    assert customer["bronze_database_demo"] == "{bronze_schema}"


def test_snapshot_versions_update_the_same_delta_source():
    from integration_tests.run_integration_tests import SDPMETARunner, SDPMetaRunnerConf

    runner = SDPMETARunner.__new__(SDPMETARunner)
    runner.ws = MagicMock()
    runner.base_dir = "demo"
    conf = SDPMetaRunnerConf(run_id="snapshot_test", source="snapshot")
    runner.create_workflow_spec(conf)
    tasks = {
        task.task_key: task
        for task in runner.ws.jobs.create.call_args.kwargs["tasks"]
    }
    for version, key in (
        ("1", "create_source_tables"), ("2", "upload_v2_snapshots"), ("3", "upload_v3_snapshots")
    ):
        params = tasks[key].notebook_task.base_parameters
        assert params["version"] == version
        assert params["source_table"] == "source_products_delta"
    assert tasks["validate_results"].depends_on[0].task_key == "silver_v3_dlt_pipeline"


@pytest.mark.parametrize(
    "value,expected",
    [
        ("region", ["region"]),
        ("region, country", ["region", "country"]),
        (["region"], ["region"]),
        (("region",), ["region"]),
        (None, []),
        ("", []),
    ],
)
def test_row_filter_columns_accept_uc_string_and_array_responses(value, expected):
    source = (
        Path(__file__).resolve().parents[1]
        / "demo/notebooks/multi_source_cdc_runners/validate.py"
    ).read_text()
    function = next(
        node for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef) and node.name == "normalize_target_columns"
    )
    namespace = {}
    exec(
        compile(ast.Module(body=[function], type_ignores=[]), "<normalization>", "exec"),
        namespace,
    )
    assert namespace["normalize_target_columns"](value) == expected
