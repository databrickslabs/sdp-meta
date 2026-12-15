"""Contract tests for SDP-META's optional built-in DQX engine."""

import json
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import MagicMock, patch

from pytest import MonkeyPatch

from databricks.labs.sdp_meta.quality.errors import InvalidQualityConfiguration
from databricks.labs.sdp_meta.quality.registry import (
    QualityEngineNotAvailable,
    resolve_quality_engine,
)
from databricks.labs.sdp_meta.quality.dqx_engine import (
    CORE_DISTRIBUTION,
    DQX_DISTRIBUTION,
    DQXQualityEngine,
    _distribution_version,
    _supported_dqx_versions,
)
from databricks.labs.sdp_meta.quality.testing import (
    assert_quality_engine_contract,
)


CHECKS = [
    {
        "name": "id_required",
        "criticality": "error",
        "check": {
            "function": "is_not_null",
            "arguments": {"column": "id"},
        },
    },
    {
        "name": "email_recommended",
        "criticality": "warn",
        "check": {
            "function": "is_not_null",
            "arguments": {"column": "email"},
        },
    },
]

DATASET_CHECKS = [
    {
        "name": "unique_id",
        "check": {"function": "is_unique", "arguments": {"columns": ["id"]}},
    },
    {
        "check": {
            "function": "is_aggr_not_less_than",
            "arguments": {"column": "id", "limit": 1},
        },
    },
]


class DQXAdapterTests(TestCase):
    def setUp(self):
        self.plugin = resolve_quality_engine("dqx", MagicMock())
        self.engine = MagicMock()
        self.engine.validate_checks.return_value = SimpleNamespace(
            errors=[]
        )
        self.plugin._dq_engine = self.engine
        self.input_df = SimpleNamespace(
            columns=["id"], schema=object(), isStreaming=True
        )

    def test_writer_routes_annotated_and_existing_split_snapshots(self):
        # Restore only the stub, not all of sys.modules: the writer must stay
        # cached so subsequent graph tests patch the module used by the pipeline.
        with MonkeyPatch.context() as monkeypatch:
            if "pyspark.pipelines" not in sys.modules:
                monkeypatch.setitem(sys.modules, "pyspark.pipelines", MagicMock())
            from databricks.labs.sdp_meta.quality.writer import QualityEngineWriter

        mock_dp = patch("databricks.labs.sdp_meta.quality.writer.dp")
        dp = mock_dp.start()
        self.addCleanup(mock_dp.stop)

        pipeline = MagicMock(view_name="source")
        pipeline._get_target_table_info.return_value = (None, "main", "main")
        pipeline._get_quarantine_target_details.return_value = {
            "database": "bronze", "table": "invalid",
        }
        checked = MagicMock()
        dp.read_stream.return_value = checked
        for options, annotated in (({"output_mode": "annotate"}, True), ({}, False),
                                   ({"output_mode": "quarantine"}, False)):
            with self.subTest(options=options):
                dp.reset_mock()
                self.engine.reset_mock()
                pipeline.dataflowSpec.qualityConfig = json.dumps({
                    "engine": "dqx", "normalized_rules": CHECKS, "engine_options": options,
                })
                with patch.object(QualityEngineWriter, "_resolve_plugin", return_value=self.plugin):
                    QualityEngineWriter(pipeline).write()
                dp.temporary_view.assert_called_once()
                main = dp.table.call_args_list[0].args[0]()
                if annotated:
                    self.assertIs(main, checked)
                    self.engine.get_valid.assert_not_called()
                    self.assertEqual(dp.table.call_count, 1)
                else:
                    self.assertEqual(dp.table.call_count, 2)
                    self.engine.get_valid.assert_called_once_with(checked)
                    self.engine.get_valid.return_value.drop.assert_called_once_with(
                        "_errors", "_warnings", "_dq_info"
                    )
                    dp.table.call_args_list[1].args[0]()
                    self.engine.get_invalid.assert_called_once_with(checked)

    def test_contract_kit_and_engine_delegation(self):
        checked = SimpleNamespace(
            columns=["id", "_errors", "_warnings", "_dq_info"],
            schema=object(),
        )
        main = SimpleNamespace(columns=["id"], schema=object())
        invalid = SimpleNamespace(
            columns=["id", "_errors", "_warnings", "_dq_info"],
            schema=object(),
        )
        self.engine.apply_checks_by_metadata.return_value = checked
        self.engine.get_valid.return_value = main
        self.engine.get_invalid.return_value = invalid
        assert_quality_engine_contract(
            self.plugin,
            self.input_df,
            CHECKS,
            {},
        )
        self.engine.apply_checks_by_metadata.assert_called_with(
            self.input_df, CHECKS
        )
        self.assertTrue(self.plugin.allows_overlap)
        self.assertEqual(
            self.plugin.overlap_diagnostics, ("_warnings", "_errors")
        )

    def test_adapter_metadata(self):
        self.assertEqual(
            self.plugin.plugin_package,
            "databricks-labs-sdp-meta",
        )
        self.assertEqual(self.plugin.plugin_version, "0.2.0")
        self.assertEqual(self.plugin.engine_version, version(DQX_DISTRIBUTION))
        self.assertEqual(
            self.plugin.reserved_columns(),
            ["_errors", "_warnings", "_dq_info"],
        )

    def test_missing_dqx_distribution_has_install_instruction(self):
        with patch(
            "databricks.labs.sdp_meta.quality.dqx_engine.version",
            side_effect=PackageNotFoundError,
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, r"databricks-labs-sdp-meta\[dqx\]"
            ):
                _ = self.plugin.engine_version

    def test_dependency_metadata_drives_supported_dqx_versions(self):
        with patch(
            "databricks.labs.sdp_meta.quality.dqx_engine.requires",
            return_value=[
                "requests>=2",
                "databricks-labs-dqx>=0.16,<0.17; extra == 'dqx'",
            ],
        ):
            self.assertEqual(_supported_dqx_versions(), "<0.17,>=0.16")

        with patch(
            "databricks.labs.sdp_meta.quality.dqx_engine.requires",
            return_value=["requests>=2"],
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "does not declare its DQX optional dependency"
            ):
                _supported_dqx_versions()

        with patch(
            "databricks.labs.sdp_meta.quality.dqx_engine.requires",
            side_effect=PackageNotFoundError,
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "installed SDP-META distribution"
            ):
                _supported_dqx_versions()

    def test_missing_core_distribution_omits_dqx_extra_from_instruction(self):
        with patch(
            "databricks.labs.sdp_meta.quality.dqx_engine.version",
            side_effect=PackageNotFoundError,
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "databricks-labs-sdp-meta'"
            ):
                _distribution_version(CORE_DISTRIBUTION)
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, r"databricks-labs-sdp-meta\[dqx\]"
            ):
                _distribution_version(DQX_DISTRIBUTION)

    def test_dq_engine_is_created_lazily_and_cached(self):
        spark = object()
        engine = object()
        with (
            patch(
                "databricks.labs.dqx.engine.DQEngine",
                return_value=engine,
            ) as constructor,
            patch(
                "databricks.sdk.WorkspaceClient",
                return_value="workspace",
            ),
        ):
            plugin = DQXQualityEngine(spark)
            self.assertIs(plugin.dq_engine, engine)
            self.assertIs(plugin.dq_engine, engine)
        constructor.assert_called_once_with("workspace", spark=spark)

    def test_validate_rejects_shapes_and_engine_errors(self):
        for document in (None, {}, []):
            with self.subTest(document=document):
                with self.assertRaisesRegex(
                    ValueError, "non-empty list"
                ):
                    self.plugin.validate(document, {})

        self.engine.validate_checks.return_value = SimpleNamespace(
            errors=["bad column", "bad function"]
        )
        with self.assertRaisesRegex(
            ValueError, "bad column; bad function"
        ):
            self.plugin.validate(CHECKS, {})

        self.engine.validate_checks.return_value = SimpleNamespace(errors=[])
        self.assertEqual(self.plugin.validate(CHECKS, {}), (CHECKS, False))

    def test_onboarding_rejects_native_dqx_dataset_checks(self):
        from databricks.labs.dqx.engine import DQEngine

        self.engine.validate_checks.side_effect = DQEngine.validate_checks
        rules = [*CHECKS, *DATASET_CHECKS]
        self.assertEqual(DQEngine.validate_checks(rules).errors, [])
        with self.assertRaisesRegex(
            InvalidQualityConfiguration,
            r"not supported on streaming inputs.*unique_id \(is_unique\).*"
            r"check #4 \(is_aggr_not_less_than\)",
        ):
            self.plugin.validate(rules, {})

    def test_streaming_apply_rejects_dataset_checks_from_persisted_rules(self):
        from databricks.labs.dqx.engine import DQEngine

        self.engine.validate_checks.side_effect = DQEngine.validate_checks
        rules = json.loads(json.dumps({"normalized_rules": DATASET_CHECKS}))
        with self.assertRaisesRegex(InvalidQualityConfiguration, "unique_id"):
            self.plugin.apply(self.input_df, rules["normalized_rules"], {})
        self.engine.apply_checks_by_metadata.assert_not_called()

    def test_batch_apply_still_delegates_dataset_checks(self):
        self.input_df.isStreaming = False
        self.plugin.apply(self.input_df, DATASET_CHECKS, {})
        self.engine.apply_checks_by_metadata.assert_called_once_with(
            self.input_df, DATASET_CHECKS
        )

    def test_streaming_preserves_row_check_metadata(self):
        from databricks.labs.dqx.engine import DQEngine

        self.engine.validate_checks.side_effect = DQEngine.validate_checks
        rule = {
            "name": "required_columns",
            "criticality": "warn",
            "filter": "id > 0",
            "user_metadata": {"owner": "ops"},
            "check": {
                "function": "is_not_null",
                "for_each_column": ["email", "name"],
            },
        }
        rules = [rule]
        self.assertEqual(DQEngine.validate_checks(rules).errors, [])
        normalized, analysis_required = self.plugin.validate(rules, {})
        self.assertIs(normalized, rules)
        self.assertFalse(analysis_required)
        self.plugin.apply(self.input_df, normalized, {})
        self.assertIs(self.engine.apply_checks_by_metadata.call_args.args[1], rules)

    def test_apply_accepts_dqx_tuple_or_dataframe_results(self):
        checked = object()
        self.engine.apply_checks_by_metadata.return_value = (checked, {"x": 1})
        self.assertIs(self.plugin.apply(self.input_df, CHECKS, {}), checked)
        self.engine.apply_checks_by_metadata.return_value = checked
        self.assertIs(self.plugin.apply(self.input_df, CHECKS, {}), checked)

    def test_external_adapter_snapshot_remains_compatible(self):
        from databricks.labs.sdp_meta.quality.registry import (
            validate_plugin_snapshot,
        )

        validate_plugin_snapshot(
            self.plugin,
            {
                "spi_version": self.plugin.api_version,
                "plugin_package": "databricks-labs-sdp-meta-dqx",
                "plugin_version": "0.1.0",
                "engine_version": "0.16.0",
                "diagnostic_schema_fingerprint": (
                    self.plugin.diagnostic_schema_fingerprint
                ),
                "engine_options": {},
            },
        )

    def test_integration_rule_documents_are_valid_dqx_metadata(self):
        from databricks.labs.dqx.engine import DQEngine

        rules_dir = (
            Path(__file__).parents[1]
            / "integration_tests/conf/json/quality_dqx"
        )
        for name in (
            "rules.json",
            "transactions_rules.json",
            "stores_rules.json",
            "products_rules.json",
        ):
            with self.subTest(name=name):
                status = DQEngine.validate_checks(
                    json.loads((rules_dir / name).read_text())
                )
                self.assertEqual(status.errors, [])
