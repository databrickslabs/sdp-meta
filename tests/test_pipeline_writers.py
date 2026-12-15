import copy
import json
import sys
from unittest.mock import MagicMock, patch

# The legacy ``dlt`` module has been replaced by ``pyspark.pipelines``. Register
# a mock so the production imports succeed in the test environment (where the
# Spark version may not yet ship ``pyspark.pipelines``).
sys.modules["pyspark.pipelines"] = MagicMock()

from databricks.labs.sdp_meta.dataflow_pipeline import DataflowPipeline  # noqa: E402
from databricks.labs.sdp_meta.dataflow_spec import BronzeDataflowSpec, DataflowSpecUtils  # noqa: E402
from databricks.labs.sdp_meta.onboard_dataflowspec import OnboardDataflowspec  # noqa: E402
from databricks.labs.sdp_meta.pipeline_writers import AppendFlowWriter, DLTSinkWriter  # noqa: E402
from databricks.labs.sdp_meta.dataflow_spec import DLTSink  # noqa: E402
from tests.utils import SDPFrameworkTestCase  # noqa: E402
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql.functions import lit  # noqa: E402


class TestAppendFlowWriter(SDPFrameworkTestCase):

    def test_read_af_view(self):
        mock_spark = MagicMock()
        mock_append_flow = MagicMock()
        mock_append_flow.name = "test_flow"
        appendflow_writer = AppendFlowWriter(
            mock_spark, mock_append_flow, "test_target", "test_schema",
            {"property": "value"}, ["col1"], ["col2"]
        )
        appendflow_writer.read_af_view()
        mock_spark.readStream.table.assert_called_once_with("test_flow_view")

    @patch('databricks.labs.sdp_meta.pipeline_writers.dp')
    def test_write_flow(self, mock_dp):
        appendflow_writer = AppendFlowWriter(
            self.spark, MagicMock(), "test_target", "test_schema",
            {"property": "value"}, ["col1"], ["col2"]
        )
        appendflow_writer.write_flow()
        mock_dp.create_streaming_table.assert_called_once()
        mock_dp.append_flow.assert_called_once()


class TestSDPSinkWriter(SDPFrameworkTestCase):

    def test_read_input_view(self):
        mock_spark = MagicMock()
        dlt_sink = DLTSink(
            name="test_sink",
            format="kafka",
            options={},
            select_exp=["col1", "col2"],
            where_clause="col1 > 0"
        )
        sink_writer = DLTSinkWriter(mock_spark, dlt_sink, "test_view")
        sink_writer.read_input_view()
        mock_spark.readStream.table.assert_called_once_with("test_view")

    def test_sink_strips_diagnostics_before_projection(self):
        source = self.spark.createDataFrame([(1, "Alice", "warning")], ["id", "name", "_warnings"])
        mock_spark = MagicMock()
        mock_spark.readStream.table.return_value = source
        sink = DLTSink(name="test_sink", format="delta", options={}, select_exp=["*"], where_clause="id > 0")
        writer = DLTSinkWriter(mock_spark, sink, "checked", drop_columns=("_errors", "_warnings", "_dq_info"))
        rows = [row.asDict() for row in writer.read_input_view().collect()]
        self.assertEqual(rows, [{"id": 1, "name": "Alice"}])

    @patch('databricks.labs.sdp_meta.pipeline_writers.dp')
    def test_write_to_sink(self, mock_dp):
        dlt_sink = DLTSink(
            name="test_sink",
            format="kafka",
            options={},
            select_exp=["col1", "col2"],
            where_clause="col1 > 0"
        )
        sink_writer = DLTSinkWriter(MagicMock(), dlt_sink, "test_view")
        sink_writer.write_to_sink()
        mock_dp.create_sink.assert_called_once_with(name='test_sink', format='kafka', options={})
        mock_dp.append_flow.assert_called_once()

    @patch('databricks.labs.sdp_meta.pipeline_writers.dp')
    def test_write_saved_delta_sink_destinations(self, mock_dp):
        for options, expected in [
            ({"tableName": "main.archive.orders"}, {"tableName": "main.archive.orders"}),
            ({"tablename": "main.archive.orders"}, {"tableName": "main.archive.orders"}),
            ({"path": "/tmp/orders"}, {"path": "/tmp/orders"}),
        ]:
            with self.subTest(options=options):
                mock_dp.reset_mock()
                saved = json.dumps([{
                    "name": "orders_archive",
                    "format": "delta",
                    "options": json.dumps(options),
                    "select_exp": None,
                    "where_clause": None,
                }])
                sink = DataflowSpecUtils.get_sinks(saved, None)[0]
                DLTSinkWriter(MagicMock(), sink, "orders_view").write_to_sink()
                mock_dp.create_sink.assert_called_once_with(
                    name="orders_archive", format="delta", options=expected
                )
                mock_dp.append_flow.assert_called_once()

    @patch('databricks.labs.sdp_meta.pipeline_writers.dp')
    def test_legacy_delta_sinks_from_persisted_specs_without_reonboarding(self, mock_dp):
        params = copy.deepcopy(self.onboarding_bronze_silver_params_map)
        params["onboarding_file_path"] = self.onboarding_sink_json_file
        OnboardDataflowspec(self.spark, params).onboard_dataflow_specs()
        runtime_spark = self.spark.newSession()

        for layer in ("bronze", "silver"):
            with self.subTest(layer=layer):
                table = f"{params['database']}.{params[f'{layer}_dataflowspec_table']}"
                # Reproduce the exact nested JSON shape persisted before #542,
                # bypassing the fixed onboarding normalizer.
                legacy_sinks = json.dumps([
                    {
                        "name": f"{layer}_legacy_table",
                        "format": "delta",
                        "options": json.dumps({"tablename": f"main.archive.{layer}", "mergeSchema": "true"}),
                        "select_exp": ["id"],
                        "where_clause": "id IS NOT NULL",
                    },
                    {
                        "name": f"{layer}_path",
                        "format": "delta",
                        "options": json.dumps({"path": f"/tmp/archive/{layer}"}),
                        "select_exp": None,
                        "where_clause": None,
                    },
                ])
                delta_table = DeltaTable.forName(self.spark, table)
                delta_table.update(set={"sinks": lit(legacy_sinks)})
                version = delta_table.history(1).first().version
                runtime_spark.conf.set("layer", layer)
                runtime_spark.conf.set(f"{layer}.dataflowspecTable", table)
                runtime_spark.conf.set(f"{layer}.group", "A1")
                read_specs = getattr(DataflowSpecUtils, f"get_{layer}_dataflow_spec")

                with patch.object(OnboardDataflowspec, "onboard_dataflow_specs",
                                  side_effect=AssertionError("Must not re-onboard")):
                    # Two independent loads model pipeline restarts/retries.
                    for _ in range(2):
                        mock_dp.reset_mock()
                        spec = read_specs(runtime_spark)[0]
                        self.assertEqual(spec.sinks, legacy_sinks)
                        pipeline = DataflowPipeline(runtime_spark, spec, "legacy_input", None)
                        pipeline._write_sinks("legacy_input")
                        self.assertEqual(mock_dp.create_sink.call_count, 2)
                        self.assertEqual(mock_dp.create_sink.call_args_list[0].kwargs, {
                            "name": f"{layer}_legacy_table",
                            "format": "delta",
                            "options": {"tableName": f"main.archive.{layer}", "mergeSchema": "true"},
                        })
                        self.assertEqual(mock_dp.create_sink.call_args_list[1].kwargs["options"],
                                         {"path": f"/tmp/archive/{layer}"})
                        self.assertEqual(mock_dp.append_flow.call_count, 2)

                # Read-time repair must not rewrite customer-owned spec tables.
                self.assertEqual(delta_table.history(1).first().version, version)
                self.assertEqual(self.spark.table(table).first().sinks, legacy_sinks)

    @patch('databricks.labs.sdp_meta.pipeline_writers.dp')
    @patch('databricks.labs.sdp_meta.dataflow_pipeline.dp')
    def test_dataflowpipeline_bronze_sink_write(self, mock_dlt_dp, mock_dlt_pw):
        mock_dlt_dp.table = MagicMock(return_value=lambda func: func)
        mock_dlt_pw.append_flow = MagicMock(return_value=lambda func: func)
        mock_dlt_pw.create_sink = MagicMock()

        local_params = copy.deepcopy(self.onboarding_bronze_silver_params_map)
        local_params["onboarding_file_path"] = self.onboarding_sink_json_file
        local_params["bronze_dataflowspec_table"] = "bronze_dataflowspec_sink"
        del local_params["silver_dataflowspec_table"]
        del local_params["silver_dataflowspec_path"]
        onboardDataFlowSpecs = OnboardDataflowspec(self.spark, local_params)
        onboardDataFlowSpecs.onboard_bronze_dataflow_spec()
        bronze_dataflowSpec_df = self.spark.read.table(
            f"{self.onboarding_bronze_silver_params_map['database']}.bronze_dataflowspec_sink")
        bronze_dataflowSpec_df.show(truncate=False)
        self.assertEqual(bronze_dataflowSpec_df.count(), 1)
        bronze_dataflow_spec = DataflowSpecUtils._get_dataflow_spec(
            spark=self.spark,
            dataflow_spec_df=bronze_dataflowSpec_df,
            layer="bronze"
        ).collect()[0]
        self.spark.conf.set("spark.databricks.unityCatalog.enabled", "True")
        view_name = f"{bronze_dataflow_spec.targetDetails['table']}_inputView"
        pipeline = DataflowPipeline(self.spark, BronzeDataflowSpec(**bronze_dataflow_spec.asDict()), view_name, None)
        pipeline.write()
        # Verify that create_sink was called (may be called multiple times for multiple sinks)
        self.assertGreater(mock_dlt_pw.create_sink.call_count, 0, "create_sink should have been called")
        # Verify all calls have the required parameters
        for call in mock_dlt_pw.create_sink.call_args_list:
            _, kwargs = call
            self.assertIn('name', kwargs)
            self.assertIn('format', kwargs)
            self.assertIn('options', kwargs)
        # Check that append_flow and dlt.table were called
        self.assertGreater(mock_dlt_pw.append_flow.call_count, 0)
        self.assertGreater(mock_dlt_dp.table.call_count, 0)
