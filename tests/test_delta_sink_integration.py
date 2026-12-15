"""Offline contracts for the live cloudfiles Delta sink regression scenario."""
import ast
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml

from databricks.labs.sdp_meta.dataflow_spec import DataflowSpecUtils
from databricks.labs.sdp_meta.onboard_dataflowspec import OnboardDataflowspec
from tests.utils import SDPFrameworkTestCase


ROOT = Path(__file__).resolve().parents[1]
RUNNERS = ROOT / "integration_tests/notebooks/cloudfile_runners"


def _helper(filename, name):
    tree = ast.parse((RUNNERS / filename).read_text())
    node = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == name)
    scope = {"json": json}
    exec(compile(ast.Module(body=[node], type_ignores=[]), filename, "exec"), scope)
    return scope[name]


def _template_sinks(layer):
    payload = json.loads((ROOT / "integration_tests/conf/json/cloudfiles-onboarding.template").read_text())
    values = {"uc_catalog_name": "demo", "bronze_schema": "bronze", "silver_schema": "silver",
              "uc_volume_path": "/Volumes/demo/meta/config"}
    sinks = copy.deepcopy(payload[0][f"{layer}_sinks"])
    for sink in sinks:
        # Model canonical saved options independently of the raw-document test.
        options = DataflowSpecUtils.normalize_sink_options(sink["format"], sink["options"])
        sink["options"] = json.dumps({key: value.format(**values) for key, value in options.items()})
    return sinks


def test_json_and_yaml_templates_cover_identical_bronze_and_silver_sinks():
    json_payload = json.loads((ROOT / "integration_tests/conf/json/cloudfiles-onboarding.template").read_text())
    yaml_payload = yaml.safe_load(
        (ROOT / "integration_tests/conf/yml/cloudfiles-onboarding.template.yml").read_text()
    )
    for layer in ("bronze", "silver"):
        sinks = json_payload[0][f"{layer}_sinks"]
        assert sinks == yaml_payload[0][f"{layer}_sinks"]
        keys = ("tableName", "tablename") if layer == "bronze" else ("TableName", "TABLENAME")
        assert [set(sink["options"]) for sink in sinks] == [{keys[0]}, {"path"}, {keys[1]}]
        assert all(sink["select_exp"] == ["id"] for sink in sinks)


@pytest.mark.parametrize("file_format", ["json", "yaml"])
def test_raw_template_sink_casing_is_normalized_before_saved_spec_seeding(file_format):
    if file_format == "json":
        payload = json.loads((ROOT / "integration_tests/conf/json/cloudfiles-onboarding.template").read_text())
    else:
        payload = yaml.safe_load(
            (ROOT / "integration_tests/conf/yml/cloudfiles-onboarding.template.yml").read_text()
        )
    original = copy.deepcopy(payload)
    assert OnboardDataflowspec._normalize_raw_delta_sink_options(payload) is True
    for layer in ("bronze", "silver"):
        for raw, normalized in zip(original[0][f"{layer}_sinks"], payload[0][f"{layer}_sinks"]):
            expected = copy.deepcopy(raw)
            expected["options"] = {
                "tableName" if key.lower() == "tablename" else key: value
                for key, value in raw["options"].items()
            }
            assert normalized == expected
    assert OnboardDataflowspec._normalize_raw_delta_sink_options(payload) is False


def test_setup_seeds_only_legacy_sink_and_is_retry_safe():
    prepare = _helper("setup_row_filter_udf.py", "prepare_delta_sink_compatibility")
    saved = {layer: _template_sinks(layer) for layer in ("bronze", "silver")}
    original = copy.deepcopy(saved)
    spark = MagicMock()

    def sql(statement, args=None):
        if statement.startswith("SELECT"):
            layer = "bronze" if ".bronze_dataflowspec" in statement else "silver"
            return SimpleNamespace(collect=lambda: [SimpleNamespace(sinks=json.dumps(saved[layer]))])
        if statement.startswith("UPDATE"):
            layer = "bronze" if ".bronze_dataflowspec" in statement else "silver"
            saved[layer] = json.loads(args["sinks"])
        return MagicMock()

    spark.sql.side_effect = sql
    for _ in range(2):
        prepare(spark, "demo", "bronze", "silver", "meta")
    for layer in ("bronze", "silver"):
        assert saved[layer][:2] == original[layer][:2]
        assert json.loads(saved[layer][2]["options"]) == {
            "tablename": f"demo.{layer}.customers_sink_legacy_archive",
        }


@pytest.mark.parametrize("layer", ["bronze", "silver"])
def test_setup_reports_missing_saved_legacy_sink(layer):
    prepare = _helper("setup_row_filter_udf.py", "prepare_delta_sink_compatibility")
    spark = MagicMock()

    def sql(statement, args=None):
        current_layer = "bronze" if ".bronze_dataflowspec" in statement else "silver"
        sinks = _template_sinks(current_layer)
        if current_layer == layer:
            sinks = sinks[:2]
        return SimpleNamespace(collect=lambda: [SimpleNamespace(sinks=json.dumps(sinks))])

    spark.sql.side_effect = sql
    with pytest.raises(
        ValueError,
        match=f"Expected saved legacy Delta sink '{layer}_customers_legacy_sink' in demo.meta.{layer}_dataflowspec_cdc",
    ):
        prepare(spark, "demo", "bronze", "silver", "meta")


def test_setup_preserves_original_account_group_row_filter():
    source = (RUNNERS / "setup_row_filter_udf.py").read_text()
    cell = next(cell for cell in source.split("# COMMAND ----------") if "CREATE OR REPLACE FUNCTION" in cell)
    spark = MagicMock()
    exec(cell, {"spark": spark, "uc_catalog_name": "demo", "bronze_schema": "bronze"})
    statement = spark.sql.call_args.args[0]
    assert "is_account_group_member('admins')" in statement
    assert "is_member('admins')" not in statement
    assert "OR op IS NULL" in statement
    assert "OR op IN ('APPEND', 'UPDATE')" in statement


def test_workflow_prepares_both_layers_before_running_sinks():
    from integration_tests.run_integration_tests import SDPMETARunner, SDPMetaRunnerConf

    conf = SDPMetaRunnerConf(run_id="sink", source="cloudfiles", uc_catalog_name="demo",
                             bronze_schema="bronze", silver_schema="silver", sdp_meta_schema="meta")
    runner = SDPMETARunner.__new__(SDPMETARunner)
    runner.ws = MagicMock()
    runner.create_workflow_spec(conf)
    tasks = {task.task_key: task for task in runner.ws.jobs.create.call_args.kwargs["tasks"]}
    setup = tasks["setup_row_filter_udf"]
    assert setup.notebook_task.base_parameters == {
        "uc_catalog_name": "demo", "bronze_schema": "bronze", "silver_schema": "silver", "sdp_meta_schema": "meta",
    }
    assert [dependency.task_key for dependency in setup.depends_on] == ["setup_sdp_meta_pipeline_spec"]
    assert [dependency.task_key for dependency in tasks["bronze_dlt_pipeline"].depends_on] == ["setup_row_filter_udf"]
    assert tasks["onboard_spec_A2"].python_wheel_task.named_parameters["overwrite"] == "False"


@pytest.mark.parametrize("failed", [False, True])
def test_validator_collects_only_sink_failures(failed):
    tree = ast.parse((RUNNERS / "validate.py").read_text())
    start = next(
        index for index, node in enumerate(tree.body)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "sink_failures" for target in node.targets)
    )
    validation = compile(ast.Module(body=tree.body[start:start + 2], type_ignores=[]), "validate.py", "exec")
    validate = MagicMock(return_value=3)
    if failed:
        validate.side_effect = AssertionError("sink output differs")
    existing = "Existing non-sink assertion. Failed!"
    scope = {
        "validate_delta_sink_compatibility": validate, "spark": MagicMock(),
        "uc_catalog_name": "demo", "sdp_meta_schema": "meta", "log_list": [existing],
    }
    exec(validation, scope)
    assert validate.call_count == 2
    assert len(scope["sink_failures"]) == (2 if failed else 0)
    assert existing not in scope["sink_failures"]
    assert all(message in scope["log_list"] for message in scope["sink_failures"])


@pytest.mark.parametrize("failed", [False, True])
def test_validator_persists_report_and_fails_only_new_sink_assertions(failed):
    tree = ast.parse((RUNNERS / "validate.py").read_text())
    report_and_assert = compile(ast.Module(body=tree.body[-3:], type_ignores=[]), "validate.py", "exec")
    pandas = MagicMock()
    sink_failures = ["Delta sink comparison. Failed!"] if failed else []
    scope = {
        "pd": pandas, "output_file_path": "/tmp/report.csv",
        "log_list": ["Existing non-sink assertion. Failed!", *sink_failures],
        "sink_failures": sink_failures,
    }
    if failed:
        with pytest.raises(AssertionError, match="Delta sink compatibility validation failed") as exc:
            exec(report_and_assert, scope)
        assert "Existing non-sink assertion" not in str(exc.value)
    else:
        exec(report_and_assert, scope)
    pandas.DataFrame.return_value.to_csv.assert_called_once_with("/tmp/report.csv")


@pytest.mark.parametrize("layer", ["bronze", "silver"])
@pytest.mark.parametrize("failure", [None, "rewritten_spec", "empty", "count", "missing", "extra"])
def test_validator_checks_data_and_preserves_legacy_spec(layer, failure):
    validate = _helper("validate.py", "validate_delta_sink_compatibility")
    sinks = _template_sinks(layer)
    options = json.loads(sinks[2]["options"])
    if failure != "rewritten_spec":
        options["tablename"] = options.pop("tableName")
    sinks[2]["options"] = json.dumps(options)
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [SimpleNamespace(sinks=json.dumps(sinks))]
    path_output = spark.read.format.return_value.load.return_value.select.return_value
    path_output.count.return_value = 0 if failure == "empty" else 3
    table_output = spark.read.table.return_value.select.return_value
    table_output.count.return_value = 2 if failure == "count" else 3
    path_output.exceptAll.return_value.isEmpty.return_value = failure != "missing"
    table_output.exceptAll.return_value.isEmpty.return_value = failure != "extra"
    if failure:
        with pytest.raises(AssertionError):
            validate(spark, "demo", "meta", layer)
    else:
        assert validate(spark, "demo", "meta", layer) == 3
        assert spark.read.table.call_count == 2


class TestDeltaSinkIntegrationHelpers(SDPFrameworkTestCase):
    def test_setup_and_validation_against_physical_delta_tables(self):
        prepare = _helper("setup_row_filter_udf.py", "prepare_delta_sink_compatibility")
        validate = _helper("validate.py", "validate_delta_sink_compatibility")
        catalog = "spark_catalog"
        schema = self.onboarding_bronze_silver_params_map["database"]
        paths = {}
        for layer in ("bronze", "silver"):
            paths[layer] = f"{self.temp_delta_tables_path}/{layer}"
            sinks = _template_sinks(layer)
            for index, suffix in ((0, "archive"), (2, "legacy_archive")):
                sinks[index]["options"] = json.dumps({
                    "tableName": f"{catalog}.{schema}.customers_sink_{suffix}",
                })
            sinks[1]["options"] = json.dumps({"path": paths[layer]})
            self.spark.createDataFrame(
                [("100", "A1", json.dumps(sinks))], "dataFlowId STRING, dataFlowGroup STRING, sinks STRING"
            ).write.format("delta").saveAsTable(f"{catalog}.{schema}.{layer}_dataflowspec_cdc")

        prepare(self.spark, catalog, schema, schema, schema)
        prepare(self.spark, catalog, schema, schema, schema)  # Real SQL retry, not just mocked calls.
        data = self.spark.createDataFrame([("1",), ("1",), ("2",)], "id STRING")
        for suffix in ("archive", "legacy_archive"):
            data.write.format("delta").mode("append").saveAsTable(
                f"{catalog}.{schema}.customers_sink_{suffix}"
            )
        for layer in ("bronze", "silver"):
            data.write.format("delta").save(paths[layer])
            self.assertEqual(validate(self.spark, catalog, schema, layer), 3)

        # Equal counts are insufficient: corrupt just one ID while preserving
        # the count to prove the validator compares rows and multiplicities.
        self.spark.sql(
            f"UPDATE {catalog}.{schema}.customers_sink_legacy_archive SET id = 'different' WHERE id = '2'"
        )
        with self.assertRaisesRegex(AssertionError, "missing sink rows"):
            validate(self.spark, catalog, schema, "bronze")
