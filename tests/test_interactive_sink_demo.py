"""Offline execution contracts for the interactive Delta sink demo."""
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import Row

from databricks.labs.sdp_meta.onboard_dataflowspec import OnboardDataflowspec


NOTEBOOK = Path(__file__).resolve().parents[1] / "demo" / "SDP_META_INTERACTIVE_DEMO.py"


def _cell_containing(marker):
    return next(cell for cell in NOTEBOOK.read_text().split("# COMMAND ----------") if marker in cell)


def test_interactive_sink_demo_onboards_table_and_path_destinations():
    spark = MagicMock()
    write_onboarding = MagicMock()
    scope = {
        "uc_catalog_name": "demo_catalog",
        "uc_schema_name": "config",
        "bronze_schema": "bronze",
        "data_path": "/Volumes/demo_catalog/config/config/data",
        "ddl_path": "/tmp/ddl",
        "dqe_path": "/tmp/dqe",
        "conf_ext": "json",
        "ddl_files": {"iot_events.ddl": "device_id STRING"},
        "onboarding_file_path": "/tmp/onboarding.json",
        "_read_onboarding": lambda _: [],
        "_write_onboarding": write_onboarding,
        "spark": spark,
    }
    exec(_cell_containing("iot_sink_feed ="), scope)

    spark.sql.assert_called_once_with(
        "CREATE TABLE IF NOT EXISTS demo_catalog.config.iot_events_archive (device_id STRING) USING DELTA"
    )
    payload = write_onboarding.call_args.args[0]
    feed = payload[0]
    assert feed["data_flow_group"] == "SINK"
    sinks = [Row(**{**sink, "options": Row(**sink["options"])}) for sink in feed["bronze_sinks"]]
    onboarder = OnboardDataflowspec.__new__(OnboardDataflowspec)
    saved = json.loads(onboarder.get_validated_sinks_details(sinks))
    assert [json.loads(sink["options"]) for sink in saved] == [
        {"path": "/Volumes/demo_catalog/config/config/data/sink/iot_events"},
        {"tableName": "demo_catalog.config.iot_events_archive"},
    ]
    assert saved[0]["select_exp"] == saved[1]["select_exp"]
    assert saved[0]["where_clause"] == saved[1]["where_clause"]


def test_interactive_sink_pipeline_enables_external_sinks():
    create_pipeline = MagicMock(return_value="sink-id")
    run_pipeline = MagicMock()
    scope = {
        "uc_catalog_name": "demo_catalog",
        "uc_schema_name": "config",
        "git_url_for_pip": "/Volumes/demo_catalog/config/config/sdp_meta.whl",
        "runner_notebook_path": "/Users/demo/runner",
        "_get_or_create_non_gold_pipeline": create_pipeline,
        "run_pipeline_and_wait": run_pipeline,
        "w": MagicMock(),
    }
    exec(_cell_containing("sink_pipeline_config ="), scope)
    config = create_pipeline.call_args.args[2]
    assert config["pipelines.externalSink.enabled"] == "true"
    assert config["bronze.group"] == "SINK"
    run_pipeline.assert_called_once_with(scope["w"], "sink-id", label="IoT sink")


@pytest.mark.parametrize("failure", [None, "empty_path", "empty_table", "path_difference", "table_difference"])
def test_interactive_sink_validation_rejects_empty_or_mismatched_results(failure):
    path_results = MagicMock()
    table_results = MagicMock()
    path_results.columns = ["device_id"]
    path_results.count.return_value = 0 if failure == "empty_path" else 3
    table_results.count.return_value = 0 if failure == "empty_table" else 3
    path_results.exceptAll.return_value.isEmpty.return_value = failure != "path_difference"
    table_results.exceptAll.return_value.isEmpty.return_value = failure != "table_difference"
    spark = MagicMock()
    spark.read.format.return_value.load.return_value = path_results
    spark.read.table.return_value.select.return_value = table_results
    display = MagicMock()
    scope = {"spark": spark, "iot_sink_path": "/tmp/iot", "iot_sink_table": "main.config.iot", "display": display}
    cell = _cell_containing("iot_path_results =")
    if failure:
        with pytest.raises(AssertionError):
            exec(cell, scope)
        display.assert_not_called()
    else:
        exec(cell, scope)
        assert display.call_count == 2
