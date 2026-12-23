"""Tests for ForEachBatch sinks (issue #256)."""
import ast
import copy
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import yaml

# Spark 3.5 does not ship ``pyspark.pipelines``.
sys.modules.setdefault("pyspark.pipelines", MagicMock())

from databricks.labs.sdp_meta.dataflow_pipeline import DataflowPipeline  # noqa: E402
from databricks.labs.sdp_meta.dataflow_spec import DataflowSpecUtils, DLTSink  # noqa: E402
from databricks.labs.sdp_meta.onboard_dataflowspec import OnboardDataflowspec  # noqa: E402
from databricks.labs.sdp_meta.pipeline_writers import DLTSinkWriter  # noqa: E402
from tests.utils import SDPFrameworkTestCase  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
INVALID_OPTIONS = (
    ({}, "requires options.handler"),
    ({"handler": " "}, "requires options.handler"),
    ({"handler": 1}, "requires options.handler"),
    ({"handler": "h", "path": "/tmp"}, r"unsupported options \['path'\]"),
)


def _handler(batch_df, batch_id):
    """Stand in for a user's function."""


def _sink(name="audit", handler="write_audit"):
    return DLTSink(
        name=name, format="foreachbatch", options={"handler": handler},
        select_exp=None, where_clause=None,
    )


class PersistedSinkTests(unittest.TestCase):
    def _persisted(self, options):
        return json.dumps([{
            "name": "audit", "format": "foreachbatch", "options": json.dumps(options),
            "select_exp": ["id"], "where_clause": None,
        }])

    def test_handler_name_is_read(self):
        sink = DataflowSpecUtils.get_sinks(self._persisted({"handler": "Write_Audit"}), None)[0]
        self.assertEqual(sink.format, "foreachbatch")
        self.assertEqual(sink.options, {"handler": "Write_Audit"})
        self.assertEqual(sink.select_exp, ["id"])

    def test_invalid_options_are_rejected(self):
        for options, message in INVALID_OPTIONS:
            with self.subTest(options=options), self.assertRaisesRegex(ValueError, message):
                DataflowSpecUtils.get_sinks(self._persisted(options), None)


@patch("databricks.labs.sdp_meta.pipeline_writers.dp")
class ForEachBatchWriterTests(unittest.TestCase):
    def test_registers_the_users_function_and_flow(self, mock_dp):
        writer = DLTSinkWriter(
            MagicMock(), _sink(), "input_view", foreach_batch_handlers={"write_audit": _handler}
        )
        writer.write_to_sink()
        mock_dp.foreach_batch_sink.assert_called_once_with(name="audit")
        mock_dp.foreach_batch_sink.return_value.assert_called_once_with(_handler)
        mock_dp.append_flow.assert_called_once_with(
            name="audit_flow", target="audit", comment="Sink flow for audit"
        )
        mock_dp.append_flow.return_value.assert_called_once_with(writer.read_input_view)
        mock_dp.create_sink.assert_not_called()

    def test_unregistered_handler_fails_before_declaring_the_sink(self, mock_dp):
        for handlers in (None, {}, {"Write_Audit": _handler}, {"write_audit": "not a function"}):
            with self.subTest(handlers=handlers):
                writer = DLTSinkWriter(
                    MagicMock(), _sink(), "input_view", foreach_batch_handlers=handlers
                )
                with self.assertRaisesRegex(
                    ValueError, "needs a function for handler `write_audit`; registered handlers"
                ):
                    writer.write_to_sink()
        mock_dp.foreach_batch_sink.assert_not_called()
        mock_dp.append_flow.assert_not_called()


class ForEachBatchPipelineTests(SDPFrameworkTestCase):
    def _onboard(self, layer, sinks):
        rows = json.loads(Path(self.onboarding_sink_json_file).read_text(encoding="utf-8"))
        for row in rows:
            row[f"{layer}_sinks"] = sinks
        path = Path(self.onboarding_spec_paths) / "onboarding.json"
        path.write_text(json.dumps(rows), encoding="utf-8")
        params = copy.deepcopy(self.onboarding_bronze_silver_params_map)
        params["onboarding_file_path"] = str(path)
        other = "silver" if layer == "bronze" else "bronze"
        del params[f"{other}_dataflowspec_table"]
        del params[f"{other}_dataflowspec_path"]
        onboarder = OnboardDataflowspec(self.spark, params)
        getattr(onboarder, f"onboard_{layer}_dataflow_spec")()
        self.spark.conf.set(
            f"{layer}.dataflowspecTable",
            f"{params['database']}.{params[f'{layer}_dataflowspec_table']}",
        )
        self.spark.conf.set(f"{layer}.group", "A1")
        self.spark.conf.set("layer", layer)

    @patch("databricks.labs.sdp_meta.pipeline_writers.dp")
    def test_onboarded_sinks_use_their_layers_handlers(self, mock_dp):
        sinks = [
            {
                "name": "Audit", "format": "foreachBatch", "options": {"handler": "write_audit"},
                "select_exp": ["id"], "where_clause": "id IS NOT NULL",
            },
            # Spark merges both sinks into one schema, so unused options are null.
            {
                "name": "archive", "format": "delta", "options": {"path": "/tmp/archive"},
                "select_exp": ["*"], "where_clause": "id > 0",
            },
        ]
        for layer in ("bronze", "silver"):
            with self.subTest(layer=layer):
                mock_dp.reset_mock()
                self._onboard(layer, sinks)
                handlers = {f"{layer}_foreach_batch_handlers": {"write_audit": _handler}}
                with patch.object(DataflowPipeline, "read"), patch.object(
                    DataflowPipeline, f"write_{layer}"
                ):
                    DataflowPipeline.invoke_dlt_pipeline(self.spark, layer, **handlers)
                    mock_dp.foreach_batch_sink.assert_called_once_with(name="audit")
                    mock_dp.foreach_batch_sink.return_value.assert_called_once_with(_handler)
                    mock_dp.create_sink.assert_called_once_with(
                        name="archive", format="delta", options={"path": "/tmp/archive"}
                    )
                    with self.assertRaisesRegex(ValueError, "needs a function for handler"):
                        DataflowPipeline.invoke_dlt_pipeline(self.spark, layer)

    def test_onboarding_rejects_invalid_options(self):
        for options, message in INVALID_OPTIONS[1:]:
            with self.subTest(options=options), self.assertRaisesRegex(Exception, message):
                self._onboard("bronze", [
                    {"name": "audit", "format": "foreachBatch", "options": options},
                ])


class ShippedConfigurationTests(unittest.TestCase):
    """JSON and YAML files match, and the notebook registers their handlers."""

    def _sinks(self, directory, name):
        root = REPO_ROOT / directory
        json_rows = json.loads((root / "json" / f"{name}.template").read_text(encoding="utf-8"))
        yaml_rows = yaml.safe_load((root / "yml" / f"{name}.template.yml").read_text(encoding="utf-8"))
        sinks = [sink for row in json_rows for sink in row.get("bronze_sinks", [])]
        self.assertEqual(sinks, [sink for row in yaml_rows for sink in row.get("bronze_sinks", [])])
        return sinks

    def test_example(self):
        sink = self._sinks("examples", "foreach-batch-sink-onboarding")[0]
        self.assertEqual(sink["format"], "foreachBatch")
        self.assertEqual(
            DataflowSpecUtils.get_foreach_batch_handler_name(sink["name"], sink["options"]),
            "upsert_customers",
        )

    def test_integration_flow_handler_is_registered(self):
        sink = self._sinks("integration_tests/conf", "cloudfiles-onboarding")[0]
        notebook = (
            REPO_ROOT / "integration_tests/notebooks/cloudfile_runners/init_sdp_meta_pipeline.py"
        ).read_text(encoding="utf-8")
        tree = ast.parse("\n".join(
            "pass" if line.startswith("%") else line for line in notebook.splitlines()
        ))
        registered = next(
            keyword.value for node in ast.walk(tree) if isinstance(node, ast.Call)
            for keyword in node.keywords if keyword.arg == "bronze_foreach_batch_handlers"
        )
        self.assertIn(sink["options"]["handler"], [key.value for key in registered.keys])


if __name__ == "__main__":
    unittest.main()
