"""Tests for Lakeflow quality onboarding validation."""

import json
import os

from pyspark.sql import Row
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from unittest.mock import MagicMock, patch

from databricks.labs.sdp_meta.onboard_dataflowspec import OnboardDataflowspec
from databricks.labs.sdp_meta.quality.fields import QUALITY_CONFIG_KEYS
from databricks.labs.sdp_meta.quality.rules_loader import load_rule_document
from databricks.labs.sdp_meta.quality.registry import resolve_quality_engine
from databricks.labs.sdp_meta.quality.validation import (
    InvalidQualityConfiguration,
    analyze_lakeflow_normalized_rules,
    build_lakeflow_quality_config,
    build_plugin_quality_config,
    normalize_expression,
    schema_from_json,
    validate_runtime_quality_config,
    validate_lakeflow_rules,
)
from tests.utils import SDPFrameworkTestCase


class QualityValidationTests(SDPFrameworkTestCase):
    """Validate rule shape, SQL analysis, and persisted snapshots."""

    schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("email", StringType(), True),
            StructField("operation", StringType(), True),
            StructField("operation_date", StringType(), True),
        ]
    )

    @staticmethod
    def _quality_row(layer="bronze", **overrides):
        row = {
            "data_flow_id": "quality-1",
            "source_format": "cloudFiles",
            f"{layer}_quality_engine": "lakeflow",
            f"{layer}_quality_rules_path_dev":
                "tests/resources/quality/lakeflow_rules.json",
            f"{layer}_quality_engine_migration": None,
            f"{layer}_data_quality_expectations_json_dev": None,
            f"{layer}_database_quarantine_dev": layer,
            f"{layer}_quarantine_table": "customers_quarantine",
            f"{layer}_quarantine_table_path_dev": "/tmp/customers_quarantine",
        }
        row.update(overrides)
        return row

    def test_load_and_validate_lakeflow_rules(self):
        document, _ = load_rule_document(
            self.spark, "tests/resources/quality/lakeflow_rules.json"
        )

        normalized, analysis_required = validate_lakeflow_rules(
            self.spark, document, self.schema
        )

        self.assertFalse(analysis_required)
        self.assertEqual(
            normalized["expect_or_quarantine"]["valid_id"],
            "COALESCE((id IS NOT NULL), FALSE)",
        )

    def test_rule_loader_preserves_plugin_native_list_shape(self):
        document, _ = load_rule_document(
            self.spark,
            "integration_tests/conf/json/quality_dqx/rules.json",
        )
        self.assertIsInstance(document, list)
        self.assertEqual(document[0]["name"], "id_required")

    def test_rule_loader_handles_yaml_and_actionable_failures(self):
        spark = MagicMock()
        spark.read.text.return_value.collect.return_value = [
            {"value": "expect:\n  valid: id > 0\n"}
        ]
        document, text = load_rule_document(spark, "/rules.yml")
        self.assertEqual(document["expect"]["valid"], "id > 0")
        self.assertIn("expect:", text)

        for path, expected in (
            (None, "path is required"),
            ("/rules.txt", "Unsupported quality rules format"),
        ):
            with self.subTest(path=path):
                with self.assertRaisesRegex(ValueError, expected):
                    load_rule_document(spark, path)

        spark.read.text.side_effect = OSError("unavailable")
        with self.assertRaisesRegex(ValueError, "Failed to read quality rules"):
            load_rule_document(spark, "/rules.json")
        spark.read.text.side_effect = None

        for value, expected in (
            ("", "empty or unreadable"),
            ("{", "Invalid quality rules"),
        ):
            spark.read.text.return_value.collect.return_value = (
                [{"value": value}] if value else []
            )
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, expected):
                    load_rule_document(spark, "/rules.json")

        spark.read.text.return_value.collect.return_value = [
            {"value": '{"long": true}'}
        ]
        with (
            patch(
                "databricks.labs.sdp_meta.quality.rules_loader."
                "MAX_RULE_DOCUMENT_BYTES",
                2,
            ),
            self.assertRaisesRegex(ValueError, "maximum is 2"),
        ):
            load_rule_document(spark, "/rules.json")

    def test_validation_rejects_duplicate_rule_names(self):
        with self.assertRaisesRegex(
            InvalidQualityConfiguration, "Duplicate quality rule name 'valid_id'"
        ):
            validate_lakeflow_rules(
                self.spark,
                {
                    "expect": {"valid_id": "id IS NOT NULL"},
                    "expect_or_drop": {"valid_id": "id > 0"},
                },
                self.schema,
            )

    def test_validation_rejects_invalid_sql_unknown_columns_and_non_boolean(self):
        scenarios = {
            "invalid Spark SQL": "id IS",
            "cannot be analyzed": "missing_column IS NOT NULL",
            "must return BOOLEAN": "id + 1",
        }
        for expected, expression in scenarios.items():
            with self.subTest(expression=expression):
                with self.assertRaisesRegex(
                    InvalidQualityConfiguration, expected
                ):
                    validate_lakeflow_rules(
                        self.spark,
                        {"expect": {"rule": expression}},
                        self.schema,
                    )

    def test_validation_rejects_random_functions(self):
        for expression in (
            "rand() > 0.5",
            "randn() > 0",
            "uuid() IS NOT NULL",
            "shuffle(array(id)) IS NOT NULL",
            "monotonically_increasing_id() > 0",
        ):
            with self.subTest(expression=expression):
                with self.assertRaisesRegex(
                    InvalidQualityConfiguration, "non-deterministic random function"
                ):
                    validate_lakeflow_rules(
                        self.spark,
                        {"expect": {"deterministic_rule": expression}},
                        self.schema,
                    )

    def test_validation_defers_schema_analysis_when_schema_is_unavailable(self):
        normalized, analysis_required = validate_lakeflow_rules(
            self.spark,
            {"expect": {"valid_id": "id IS NOT NULL"}},
        )
        self.assertTrue(analysis_required)
        self.assertEqual(
            normalized["expect"]["valid_id"],
            normalize_expression("id IS NOT NULL"),
        )

    def test_validation_rejects_invalid_document_shapes(self):
        scenarios = (
            ("must be an object", []),
            ("cannot be empty", {}),
            ("Unsupported Lakeflow", {"unknown": {}}),
            ("must be an object", {"expect": []}),
            ("Invalid quality rule name", {"expect": {"bad-name": "id > 0"}}),
            ("Invalid quality rule name", {"expect": {1: "id > 0"}}),
            ("non-empty SQL expression", {"expect": {"valid": ""}}),
            ("non-empty SQL expression", {"expect": {"valid": 1}}),
        )
        for expected, document in scenarios:
            with self.subTest(document=document):
                with self.assertRaisesRegex(
                    InvalidQualityConfiguration, expected
                ):
                    validate_lakeflow_rules(self.spark, document, self.schema)

    def test_validation_accepts_null_groups_and_warns_for_time_functions(self):
        with self.assertLogs(
            "databricks.labs.sdp_meta", level="WARNING"
        ):
            normalized, _ = validate_lakeflow_rules(
                self.spark,
                {
                    "expect": {
                        "current_day": "current_date() IS NOT NULL"
                    },
                    "expect_or_drop": None,
                },
            )
        self.assertEqual(normalized["expect_or_drop"], {})

    def test_normalized_rule_analysis_rejects_invalid_group_shape(self):
        with self.assertRaisesRegex(
            InvalidQualityConfiguration, "must be an object"
        ):
            analyze_lakeflow_normalized_rules(
                self.spark, {"expect": []}, self.schema
            )
        analyzed = analyze_lakeflow_normalized_rules(
            self.spark,
            {"expect": {"valid": "COALESCE((id > 0), FALSE)"}},
            self.schema,
        )
        self.assertIn("valid", analyzed["expect"])

    def test_schema_json_decoder_accepts_string_dict_and_empty_values(self):
        payload = self.schema.jsonValue()
        self.assertIsNone(schema_from_json(None))
        self.assertEqual(schema_from_json(payload), self.schema)
        self.assertEqual(schema_from_json(json.dumps(payload)), self.schema)

    def test_snapshot_contains_the_complete_contract(self):
        config = build_lakeflow_quality_config(
            rules_path="/Volumes/config/rules.yml",
            raw_text="expect:\n  valid_id: id IS NOT NULL\n",
            document={"expect": {"valid_id": "id IS NOT NULL"}},
            normalized_rules={
                "expect": {
                    "valid_id": "COALESCE((id IS NOT NULL), FALSE)"
                }
            },
            analysis_required=False,
            target_details={"database": "bronze", "table": "customers"},
            quarantine_target_details={
                "database": "bronze",
                "table": "customers_quarantine",
            },
        )

        self.assertEqual(tuple(config), QUALITY_CONFIG_KEYS)
        self.assertEqual(config["engine"], "lakeflow")
        self.assertFalse(config["engine_options"]["analysis_required"])
        self.assertEqual(
            config["output_targets"]["quarantine"]["table"],
            "customers_quarantine",
        )
        validate_runtime_quality_config(config)
        validate_runtime_quality_config({
            **config,
            "validation_policy_version": "0",
        })

        with self.assertRaisesRegex(
            InvalidQualityConfiguration,
            "normalized_rules must be a JSON object",
        ):
            validate_runtime_quality_config({
                **config,
                "normalized_rules": [],
            })
        with self.assertRaisesRegex(
            InvalidQualityConfiguration,
            "migration must be null or 'full_refresh'",
        ):
            validate_runtime_quality_config({
                **config,
                "migration": "incremental",
            })

        del config["content_hash"]
        with self.assertRaisesRegex(
            InvalidQualityConfiguration, "missing required fields: content_hash"
        ):
            validate_runtime_quality_config(config)

    def test_runtime_snapshot_rejects_tampering_and_invalid_types(self):
        config = build_lakeflow_quality_config(
            rules_path="/rules.json",
            raw_text="{}",
            document={"expect": {}},
            normalized_rules={"expect": {}},
            analysis_required=False,
            target_details={"table": "main"},
            quarantine_target_details={"table": "invalid"},
        )
        scenarios = (
            ("must be a JSON object", []),
            ("output_targets must be", {**config, "output_targets": []}),
            ("engine_options must be", {**config, "engine_options": []}),
            (
                "output_targets is missing",
                {**config, "output_targets": {"main": {}}},
            ),
            (
                "migration_fingerprint does not match",
                {
                    **config,
                    "migration": "full_refresh",
                    "migration_fingerprint": "0" * 64,
                },
            ),
            (
                "must be a SHA-256",
                {**config, "completed_migration_fingerprint": "bad"},
            ),
            (
                "Incompatible quality-engine SPI",
                {**config, "spi_version": "999"},
            ),
            (
                "diagnostic schema fingerprint",
                {**config, "diagnostic_schema_fingerprint": "0" * 64},
            ),
            (
                "validation_policy_version",
                {**config, "validation_policy_version": ""},
            ),
        )
        for expected, snapshot in scenarios:
            with self.subTest(expected=expected):
                with self.assertRaisesRegex(
                    InvalidQualityConfiguration, expected
                ):
                    validate_runtime_quality_config(snapshot)

    def test_external_snapshot_type_and_identity_validation(self):
        plugin = MagicMock()
        plugin.plugin_package = "example-plugin"
        plugin.plugin_version = "1.0"
        plugin.engine_version = "2.0"
        plugin.diagnostic_schema_fingerprint = None
        plugin.reserved_columns.return_value = ["_errors"]
        config = build_plugin_quality_config(
            engine="example",
            plugin=plugin,
            rules_path="/rules.json",
            raw_text="[]",
            document=[],
            normalized_rules=[],
            analysis_required=True,
            target_details={},
            quarantine_target_details={},
            migration="full_refresh",
        )
        validate_runtime_quality_config(config)
        self.assertTrue(config["engine_options"]["analysis_required"])

        with self.assertRaisesRegex(
            InvalidQualityConfiguration, "has invalid type"
        ):
            validate_runtime_quality_config({
                **config,
                "rule_document": "invalid",
            })
        for field in ("plugin_package", "plugin_version"):
            with self.subTest(field=field):
                with self.assertRaisesRegex(
                    InvalidQualityConfiguration, f"{field} is required"
                ):
                    validate_runtime_quality_config({
                        **config,
                        field: None,
                    })

    def test_dqx_annotation_snapshot_for_both_layers(self):
        onboarder = OnboardDataflowspec(self.spark, self.onboarding_bronze_silver_params_map)
        validate = onboarder._OnboardDataflowspec__get_quality_config
        plugin = resolve_quality_engine("dqx", self.spark)
        rules_path = "integration_tests/conf/json/quality_dqx/rules.json"
        with patch.object(plugin, "validate", return_value=([], False)), patch(
            "databricks.labs.sdp_meta.onboard_dataflowspec.resolve_quality_engine",
            return_value=plugin,
        ):
            for layer in ("bronze", "silver"):
                with self.subTest(layer=layer):
                    raw, quarantine, properties = validate(
                        "dev", layer, {
                            f"{layer}_quality_engine": "dqx",
                            f"{layer}_quality_rules_path_dev": rules_path,
                        }, {"database": layer, "table": "customers"},
                    )
                    config = json.loads(raw)
                    self.assertEqual(config["engine_options"]["output_mode"], "annotate")
                    self.assertEqual(config["output_targets"]["quarantine"], {})
                    self.assertEqual((quarantine, properties), ({}, {}))
                    validate_runtime_quality_config(config)
                    for overrides, message in (
                        ({"engine_options": {"output_mode": "unknown"}}, "output_mode"),
                        ({"migration": "full_refresh"}, "cannot configure"),
                        ({"output_targets": {"main": {}, "quarantine": {"table": "q"}}},
                         "cannot configure"),
                    ):
                        with self.assertRaisesRegex(InvalidQualityConfiguration, message):
                            validate_runtime_quality_config({**config, **overrides})

    def test_bronze_onboarding_builds_quality_config(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        onboarding_row = self._quality_row()

        config_json, quarantine_details, _ = (
            onboarder._OnboardDataflowspec__get_quality_config(
                "dev",
                "bronze",
                onboarding_row,
                {"database": "bronze", "table": "customers"},
                json.dumps(self.schema.jsonValue()),
            )
        )

        config = json.loads(config_json)
        self.assertEqual(config["engine"], "lakeflow")
        self.assertEqual(quarantine_details["table"], "customers_quarantine")
        self.assertFalse(config["engine_options"]["analysis_required"])

    def test_onboarding_reuses_quality_engine_plugin(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        get_config = onboarder._OnboardDataflowspec__get_quality_config
        with patch(
            "databricks.labs.sdp_meta.onboard_dataflowspec."
            "resolve_quality_engine",
            wraps=resolve_quality_engine,
        ) as resolve:
            for _ in range(2):
                get_config(
                    "dev",
                    "bronze",
                    self._quality_row(),
                    {"database": "bronze", "table": "customers"},
                    json.dumps(self.schema.jsonValue()),
                )

        resolve.assert_called_once_with("lakeflow", self.spark)

    def test_onboarding_reads_existing_specs_by_table_or_path(self):
        spark = MagicMock()
        onboarder = OnboardDataflowspec(
            spark,
            self.onboarding_bronze_silver_params_map,
            uc_enabled=True,
        )
        read_existing = (
            onboarder._OnboardDataflowspec__read_existing_dataflow_specs
        )
        config = {
            "database": "meta",
            "bronze_dataflowspec_table": "bronze_specs",
        }

        spark.catalog.tableExists.return_value = False
        self.assertIsNone(read_existing(config, "bronze"))
        spark.catalog.tableExists.return_value = True
        self.assertIs(
            read_existing(config, "bronze"),
            spark.read.format.return_value.table.return_value,
        )
        spark.read.format.return_value.table.assert_called_with(
            "meta.bronze_specs"
        )

        onboarder.uc_enabled = False
        path_config = {"bronze_dataflowspec_path": "/specs"}
        spark.read.format.return_value.load.side_effect = RuntimeError(
            "PATH_NOT_FOUND"
        )
        self.assertIsNone(read_existing(path_config, "bronze"))
        spark.read.format.return_value.load.side_effect = RuntimeError(
            "permission denied"
        )
        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            read_existing(path_config, "bronze")

    def _silver_quality_onboarding_params(
        self, rule_expression, *, create_source=True
    ):
        source_path = os.path.join(self.temp_delta_tables_path, "silver_source")
        if create_source:
            (
                self.spark.createDataFrame(
                    [(1, "customer@example.com")],
                    ["raw_id", "raw_email"],
                )
                .write.format("delta")
                .mode("overwrite")
                .save(source_path)
            )

        transformations_path = os.path.join(
            self.onboarding_spec_paths, "silver_transformations.json"
        )
        rules_path = os.path.join(
            self.onboarding_spec_paths, "silver_quality_rules.json"
        )
        onboarding_path = os.path.join(
            self.onboarding_spec_paths, "silver_quality_onboarding.json"
        )
        with open(transformations_path, "w", encoding="utf-8") as handle:
            json.dump(
                [
                    {
                        "target_table": "customers",
                        "select_exp": [
                            "raw_id AS id",
                            "raw_email AS email",
                        ],
                    }
                ],
                handle,
            )
        with open(rules_path, "w", encoding="utf-8") as handle:
            json.dump({"expect": {"valid_rule": rule_expression}}, handle)
        with open(onboarding_path, "w", encoding="utf-8") as handle:
            json.dump(
                [
                    {
                        "data_flow_id": "silver-quality-1",
                        "data_flow_group": "QUALITY",
                        "source_format": "delta",
                        "bronze_database_dev": "bronze",
                        "bronze_table": "raw_customers",
                        "bronze_table_path_dev": source_path,
                        "silver_database_dev": "silver",
                        "silver_table": "customers",
                        "silver_table_path_dev": os.path.join(
                            self.temp_delta_tables_path, "silver_target"
                        ),
                        "silver_transformation_json_dev": transformations_path,
                        "silver_quality_engine": "lakeflow",
                        "silver_quality_rules_path_dev": rules_path,
                        "silver_database_quarantine_dev": "silver",
                        "silver_quarantine_table": "customers_quarantine",
                        "silver_quarantine_table_path_dev": os.path.join(
                            self.temp_delta_tables_path, "silver_quarantine"
                        ),
                    }
                ],
                handle,
            )

        params = dict(self.onboarding_bronze_silver_params_map)
        params["onboarding_file_path"] = onboarding_path
        params["silver_dataflowspec_path"] = os.path.join(
            self.onboarding_spec_paths, "silver_quality_specs"
        )
        return params

    def test_silver_onboarding_analyzes_rules_after_select_transformation(self):
        params = self._silver_quality_onboarding_params("email IS NOT NULL")

        OnboardDataflowspec(self.spark, params).onboard_silver_dataflow_spec()

        row = self.spark.read.format("delta").load(
            params["silver_dataflowspec_path"]
        ).first()
        config = json.loads(row["qualityConfig"])
        self.assertFalse(config["engine_options"]["analysis_required"])

    def test_silver_onboarding_defers_rule_for_custom_transform_column(self):
        params = self._silver_quality_onboarding_params(
            "is_active = true"
        )

        with self.assertLogs(
            "databricks.labs.sdp_meta", level="WARNING"
        ):
            OnboardDataflowspec(
                self.spark, params
            ).onboard_silver_dataflow_spec()
        row = self.spark.read.format("delta").load(
            params["silver_dataflowspec_path"]
        ).first()
        config = json.loads(row["qualityConfig"])
        self.assertTrue(config["engine_options"]["analysis_required"])

    def test_silver_onboarding_defers_analysis_when_delta_source_is_unavailable(self):
        params = self._silver_quality_onboarding_params(
            "email IS NOT NULL", create_source=False
        )

        OnboardDataflowspec(self.spark, params).onboard_silver_dataflow_spec()

        row = self.spark.read.format("delta").load(
            params["silver_dataflowspec_path"]
        ).first()
        config = json.loads(row["qualityConfig"])
        self.assertTrue(config["engine_options"]["analysis_required"])

    def test_silver_schema_resolution_handles_uc_and_transform_failures(self):
        spark = MagicMock()
        onboarder = OnboardDataflowspec(
            spark,
            self.onboarding_bronze_silver_params_map,
            uc_enabled=True,
        )
        resolve_schema = (
            onboarder._OnboardDataflowspec__resolve_silver_quality_schema
        )
        row = {"data_flow_id": "silver-1"}
        source = {
            "catalog": "main",
            "database": "bronze",
            "table": "customers",
        }

        spark.catalog.tableExists.return_value = False
        self.assertIsNone(resolve_schema("dev", row, source, "customers"))

        spark.catalog.tableExists.return_value = True
        source_df = spark.table.return_value
        source_df.schema.jsonValue.return_value = {
            "type": "struct",
            "fields": [],
        }
        schema_json = resolve_schema("dev", row, source, "customers")
        self.assertEqual(json.loads(schema_json)["type"], "struct")
        spark.table.assert_called_with("main.bronze.customers")

        row["silver_transformation_json_dev"] = "/transformations.json"
        with patch.object(
            onboarder, "_load_structured_file", return_value={}
        ):
            with self.assertRaisesRegex(
                InvalidQualityConfiguration, "must contain a list"
            ):
                resolve_schema("dev", row, source, "customers")

        with patch.object(
            onboarder, "_load_structured_file", return_value=[]
        ):
            self.assertEqual(
                json.loads(resolve_schema("dev", row, source, "customers"))[
                    "type"
                ],
                "struct",
            )

        transformations = [{
            "target_table": "customers",
            "select_exp": ["missing"],
        }]
        source_df.selectExpr.side_effect = RuntimeError("bad projection")
        with patch.object(
            onboarder,
            "_load_structured_file",
            return_value=transformations,
        ):
            with self.assertRaisesRegex(
                InvalidQualityConfiguration, "select transformation schema"
            ):
                resolve_schema("dev", row, source, "customers")

    def test_silver_schema_resolution_distinguishes_missing_and_other_errors(self):
        spark = MagicMock()
        onboarder = OnboardDataflowspec(
            spark, self.onboarding_bronze_silver_params_map
        )
        resolve_schema = (
            onboarder._OnboardDataflowspec__resolve_silver_quality_schema
        )
        row = {"data_flow_id": "silver-1"}
        self.assertIsNone(resolve_schema("dev", row, {}, "customers"))

        spark.read.format.return_value.load.side_effect = RuntimeError(
            "permission denied"
        )
        with self.assertRaisesRegex(
            InvalidQualityConfiguration, "cannot resolve its Silver source"
        ):
            resolve_schema(
                "dev", row, {"path": "/restricted"}, "customers"
            )

    def test_external_engine_onboarding_builds_plugin_snapshot(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        row = self._quality_row(
            bronze_quality_engine="synthetic",
            bronze_quality_rules_path_dev=(
                "tests/resources/quality/synthetic_rules.json"
            ),
        )
        get_config = onboarder._OnboardDataflowspec__get_quality_config
        config_json, _, _ = get_config(
            "dev",
            "bronze",
            row,
            {"database": "bronze", "table": "customers"},
            json.dumps(self.schema.jsonValue()),
        )
        config = json.loads(config_json)
        self.assertEqual(config["engine"], "synthetic")
        self.assertEqual(
            config["plugin_package"],
            "sdp-meta-synthetic-quality-plugin",
        )

        conflicting_schema = StructType([
            StructField("_synthetic_errors", StringType(), True)
        ])
        with self.assertRaisesRegex(
            InvalidQualityConfiguration, "reserved quality columns"
        ):
            get_config(
                "dev",
                "bronze",
                row,
                {"database": "bronze", "table": "customers"},
                json.dumps(conflicting_schema.jsonValue()),
            )

    def test_onboarding_rejects_engine_configuration_conflicts(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        get_config = onboarder._OnboardDataflowspec__get_quality_config
        scenarios = (
            (
                "Quality engine 'missing' is not installed",
                self._quality_row(bronze_quality_engine="missing"),
            ),
            (
                "cannot combine",
                self._quality_row(
                    bronze_data_quality_expectations_json_dev=(
                        "tests/resources/dqe/products.json"
                    )
                ),
            ),
            (
                "does not support: bronze_append_flows",
                self._quality_row(bronze_append_flows=[{"name": "extra"}]),
            ),
            (
                "missing: bronze_quarantine_table",
                self._quality_row(bronze_quarantine_table=""),
            ),
        )
        for expected, row in scenarios:
            with self.subTest(expected=expected):
                with self.assertRaisesRegex(
                    InvalidQualityConfiguration, expected
                ):
                    get_config(
                        "dev",
                        "bronze",
                        row,
                        {"database": "bronze", "table": "customers"},
                        json.dumps(self.schema.jsonValue()),
                    )

    def test_new_silver_path_rejects_cluster_alias_conflict(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        row = self._quality_row(
            "silver",
            silver_quarantine_table_cluster_by=["id"],
            silver_quarantine_cluster_by=["email"],
        )
        with self.assertRaisesRegex(
            InvalidQualityConfiguration,
            "Conflicting silver_quarantine_table_cluster_by",
        ):
            onboarder._OnboardDataflowspec__get_quality_config(
                "dev",
                "silver",
                row,
                {"database": "silver", "table": "customers"},
            )

    def test_engine_switch_requires_new_target_or_full_refresh(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        previous_config = json.dumps(
            {
                "engine": "lakeflow",
                "diagnostic_schema_fingerprint": "old",
            }
        )
        existing = MagicMock()
        existing.columns = [
            "dataFlowId",
            "qualityConfig",
            "quarantineTargetDetails",
        ]
        existing.filter.return_value.select.return_value.collect.return_value = [
            Row(
                dataFlowId="quality-1",
                qualityConfig=previous_config,
                quarantineTargetDetails={
                    "database": "quality_old",
                    "table": "quarantine",
                },
            )
        ]

        def new_specs(
            migration=None,
            table="quarantine",
            database="quality_old",
        ):
            current = MagicMock()
            current.select.return_value.collect.return_value = [
                Row(
                    dataFlowId="quality-1",
                    qualityConfig=json.dumps(
                        {
                            "engine": "lakeflow",
                            "diagnostic_schema_fingerprint": "new",
                            "migration": migration,
                        }
                    ),
                    quarantineTargetDetails={
                        "database": database,
                        "table": table,
                    },
                )
            ]
            return current

        read_existing = (
            "_OnboardDataflowspec__read_existing_dataflow_specs"
        )
        validate_switch = (
            onboarder._OnboardDataflowspec__validate_quality_engine_switch
        )
        with patch.object(onboarder, read_existing, return_value=existing):
            with self.assertRaisesRegex(
                InvalidQualityConfiguration,
                "configure a new table or set quality engine migration",
            ):
                validate_switch(
                    new_specs(),
                    self.onboarding_bronze_silver_params_map,
                    "bronze",
                )
            validate_switch(
                new_specs(table="new_quarantine"),
                self.onboarding_bronze_silver_params_map,
                "bronze",
            )
            validate_switch(
                new_specs(database="quality_new"),
                self.onboarding_bronze_silver_params_map,
                "bronze",
            )
            validate_switch(
                new_specs(migration="full_refresh"),
                self.onboarding_bronze_silver_params_map,
                "bronze",
            )

        with patch.object(onboarder, read_existing, return_value=None):
            validate_switch(
                new_specs(),
                self.onboarding_bronze_silver_params_map,
                "bronze",
            )

        legacy_existing = MagicMock()
        legacy_existing.columns = [
            "dataFlowId",
            "dataQualityExpectations",
            "quarantineTargetDetails",
        ]
        (
            legacy_existing.filter.return_value.select.return_value
            .collect.return_value
        ) = [
            Row(
                dataFlowId="quality-1",
                dataQualityExpectations=json.dumps({
                    "expect_or_quarantine": {"bad_id": "id IS NULL"}
                }),
                quarantineTargetDetails={
                    "database": "quality_old",
                    "table": "quarantine",
                },
            )
        ]
        with patch.object(
            onboarder, read_existing, return_value=legacy_existing
        ):
            with self.assertRaisesRegex(
                InvalidQualityConfiguration,
                "configure a new table or set quality engine migration",
            ):
                validate_switch(
                    new_specs(),
                    self.onboarding_bronze_silver_params_map,
                    "bronze",
                )
            validate_switch(
                new_specs(migration="full_refresh"),
                self.onboarding_bronze_silver_params_map,
                "bronze",
            )

    def test_engine_switch_skips_legacy_table_without_quality_column(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        new_specs = MagicMock()
        new_specs.select.return_value.collect.return_value = [
            Row(
                dataFlowId="quality-1",
                qualityConfig=None,
                dataQualityExpectations=None,
            )
        ]
        read_existing = (
            "_OnboardDataflowspec__read_existing_dataflow_specs"
        )
        legacy_table = MagicMock(columns=["dataFlowId", "targetDetails"])
        with patch.object(onboarder, read_existing, return_value=legacy_table) as existing:
            result = (
                onboarder
                ._OnboardDataflowspec__validate_quality_engine_switch(
                    new_specs,
                    self.onboarding_bronze_silver_params_map,
                    "bronze",
                )
            )

        self.assertIs(result, new_specs)
        existing.assert_called_once()
        legacy_table.filter.assert_not_called()
        new_specs.select.return_value.collect.assert_called_once()

    def test_dqx_annotation_cannot_change_existing_main_output_contract(self):
        onboarder = OnboardDataflowspec(self.spark, self.onboarding_bronze_silver_params_map)
        onboarder.uc_enabled = True
        validate_switch = onboarder._OnboardDataflowspec__validate_quality_engine_switch
        read_existing = "_OnboardDataflowspec__read_existing_dataflow_specs"
        schema = (
            "dataFlowId string, dataFlowGroup string, targetDetails map<string,string>, qualityConfig string, "
            "dataQualityExpectations string, quarantineTargetDetails map<string,string>"
        )
        split = json.dumps({"engine": "dqx", "engine_options": {}})
        annotate = json.dumps(
            {"engine": "dqx", "engine_options": {"output_mode": "annotate"}}
        )
        target = {"catalog": "main", "database": "bronze", "table": "customers \t"}
        same_target = {"database": "Main.Bronze", "table": "Customers"}
        new_target = {"database": "main.bronze", "table": "new_customers"}
        for before, after in ((split, annotate), (annotate, split), (annotate, None)):
            with self.subTest(before=before, after=after):
                existing = self.spark.createDataFrame(
                    [("old-id", "sales", target, before, None, None)], schema
                )
                with patch.object(onboarder, read_existing, return_value=existing):
                    same = self.spark.createDataFrame(
                        [("renamed-id", "crm", same_target, after, None, None)], schema
                    )
                    with self.assertRaisesRegex(InvalidQualityConfiguration, "new main table"):
                        validate_switch(same, self.onboarding_bronze_silver_params_map, "bronze")
                    separate = self.spark.createDataFrame(
                        [("old-id", "sales", new_target, after, None, None)], schema
                    )
                    validate_switch(separate, self.onboarding_bronze_silver_params_map, "bronze")

    def test_selects_legacy_targets_by_bare_name_and_rejects_batch_conflicts(self):
        onboarder = OnboardDataflowspec(self.spark, self.onboarding_bronze_silver_params_map)
        validate_switch = onboarder._OnboardDataflowspec__validate_quality_engine_switch
        read_existing = "_OnboardDataflowspec__read_existing_dataflow_specs"
        schema = (
            "dataFlowId string, dataFlowGroup string, targetDetails map<string,string>, qualityConfig string, "
            "dataQualityExpectations string, quarantineTargetDetails map<string,string>"
        )
        annotate = json.dumps({"engine": "dqx", "engine_options": {"output_mode": "annotate"}})
        old = ("old", "sales", {"database": "bronze", "table": "customers"}, annotate, None, None)
        incoming = ("new", "sales", {"database": "different", "table": "customers"}, None, None, None)
        unrelated = (incoming[0], "crm", *incoming[2:])
        batch = self.spark.createDataFrame([old, incoming], schema)
        with (
            patch.object(onboarder, read_existing, return_value=None) as existing,
            patch.object(type(self.spark.conf), "get", side_effect=lambda key, _: {
                "pipelines.target": "bronze", "pipelines.schema": "",
            }[key]),
        ):
            with self.assertRaisesRegex(InvalidQualityConfiguration, "conflicting DQX annotation"):
                validate_switch(batch, self.onboarding_bronze_silver_params_map, "bronze")
            existing.assert_not_called()
            different_groups = self.spark.createDataFrame([old, unrelated], schema)
            validate_switch(different_groups, self.onboarding_bronze_silver_params_map, "bronze")

        with (
            patch.object(onboarder, read_existing, return_value=self.spark.createDataFrame([old], schema)),
            patch.object(type(self.spark.conf), "get", side_effect=lambda key, _: {
                "pipelines.target": "bronze", "pipelines.schema": "",
            }[key]),
        ):
            validate_switch(
                self.spark.createDataFrame([unrelated], schema), self.onboarding_bronze_silver_params_map, "bronze",
            )
            moved = ("old", "sales", {"database": "bronze", "table": "customers_v2"}, annotate, None, None)
            batch = self.spark.createDataFrame([moved, incoming], schema)
            with self.assertRaisesRegex(InvalidQualityConfiguration, "new main table"):
                validate_switch(batch, self.onboarding_bronze_silver_params_map, "bronze")

        with (
            patch.object(onboarder, read_existing, return_value=None),
            patch.object(type(self.spark.conf), "get", side_effect=RuntimeError("config not readable")) as conf,
        ):
            validate_switch(batch, self.onboarding_bronze_silver_params_map, "bronze")
            conf.assert_called_once_with("pipelines.target", "")
            conf.reset_mock()
            validate_switch(
                self.spark.createDataFrame([incoming], schema), self.onboarding_bronze_silver_params_map, "bronze",
            )
            conf.assert_not_called()

    def test_first_combined_onboarding_rejects_silver_passthrough_from_annotated_bronze(self):
        onboarder = OnboardDataflowspec(self.spark, self.onboarding_bronze_silver_params_map)
        onboarder.uc_enabled = True
        plugin = MagicMock()
        plugin.reserved_columns.return_value = ["_errors", "_warnings", "_dq_info"]
        onboarder._quality_engine_cache["lakeflow"] = plugin
        annotate = json.dumps({"engine": "dqx", "engine_options": {"output_mode": "annotate"}})
        bronze = self.spark.createDataFrame(
            [({"catalog": "main", "database": "bronze", "table": "customers"}, annotate)],
            "targetDetails map<string,string>, qualityConfig string",
        )
        validate = onboarder._OnboardDataflowspec__validate_annotated_bronze_consumers
        for database, projection, config, should_fail in (
            ("Main.Bronze", ["*"], '{"engine":"lakeflow"}', True),
            ("Main.Bronze", None, '{"engine":"lakeflow"}', True),
            ("Main.Bronze", ["* EXCEPT (_errors, _warnings)"], '{"engine":"lakeflow"}', True),
            ("Main.Bronze", ["b.* EXCEPT (_warnings)"], '{"engine":"lakeflow"}', True),
            ("Main.Bronze", ["* EXCEPT (_errors, _warnings, _dq_info)"], '{"engine":"lakeflow"}', False),
            ("Main.Bronze", ["id", "_errors AS bronze_errors"], '{"engine":"lakeflow"}', False),
            ("Main.Bronze", ["*"], None, False),
            ("main.other", ["*"], '{"engine":"lakeflow"}', False),
        ):
            with self.subTest(database=database, projection=projection, config=config):
                silver = self.spark.createDataFrame(
                    [("silver-1", {"database": database, "table": "Customers"}, projection, config)],
                    "dataFlowId string, sourceDetails map<string,string>, "
                    "selectExp array<string>, qualityConfig string",
                )
                if should_fail:
                    with self.assertRaisesRegex(InvalidQualityConfiguration, "Silver flow silver-1.*explicit"):
                        validate(bronze, silver)
                else:
                    validate(bronze, silver)

    def test_dqx_silver_projection_preserves_business_columns(self):
        from databricks.labs.sdp_meta.quality.projection import select_silver_columns

        projection = ["* EXCEPT (_errors, _warnings, _dq_info)"]
        for diagnostics in (["_errors", "_warnings"], ["_errors", "_warnings", "_dq_info"]):
            with self.subTest(diagnostics=diagnostics):
                source = self.spark.createDataFrame(
                    [(1, "Alice", *(["diagnostic"] * len(diagnostics)))], ["id", "name", *diagnostics],
                )
                self.assertEqual(select_silver_columns(source, projection).first().asDict(), {"id": 1, "name": "Alice"})
                self.assertEqual(select_silver_columns(source, ["id + 1 AS next_id"]).first().next_id, 2)

    def test_silver_projection_rewrites_each_wildcard_exclusion(self):
        from databricks.labs.sdp_meta.quality.projection import select_silver_columns

        source = MagicMock(columns=["id", "email", "_errors", "_warnings"])
        expressions = [
            "* EXCEPT (_errors, _warnings, _dq_info)",
            "upper(email) AS email_u",
            "src.* except (`_dq_info`)",
            "* EXCEPT (_dq_info, missing_business_column)",
            "* EXCEPT (another_business_column)",
        ]
        self.assertIs(select_silver_columns(source, expressions), source.selectExpr.return_value)
        source.selectExpr.assert_called_once_with(
            "* EXCEPT (_errors, _warnings)",
            "upper(email) AS email_u",
            "src.*",
            "* EXCEPT (missing_business_column)",
            "* EXCEPT (another_business_column)",
        )
        source.drop.assert_not_called()
        source.selectExpr.reset_mock()
        source.columns.append("_dq_info")
        select_silver_columns(source, expressions)
        source.selectExpr.assert_called_once_with(*expressions)

    def test_silver_projection_runs_with_only_missing_diagnostic_exclusions(self):
        from databricks.labs.sdp_meta.quality.projection import select_silver_columns

        source = self.spark.createDataFrame([(1, "alice")], ["id", "email"]).alias("src")
        projection = "src.* EXCEPT (_dq_info)"
        rows = select_silver_columns(source, [projection, "upper(email) AS email_u"]).collect()
        self.assertEqual([row.asDict() for row in rows], [{"id": 1, "email": "alice", "email_u": "ALICE"}])
        self.assertIs(select_silver_columns(source, ["* EXCEPT (_dq_info)"]), source)

    def test_silver_only_validates_saved_annotated_bronze_before_writing(self):
        onboarder = OnboardDataflowspec(self.spark, self.onboarding_bronze_silver_params_map)
        onboarder.uc_enabled = True
        plugin = MagicMock()
        plugin.reserved_columns.return_value = ["_dq_info"]
        onboarder._quality_engine_cache["dqx"] = plugin
        target = {"database": "main.bronze", "table": "customers"}
        annotate = '{"engine":"dqx","engine_options":{"output_mode":"annotate"}}'
        bronze_schema = "dataFlowId string, targetDetails map<string,string>, qualityConfig string"
        bronze = self.spark.createDataFrame([("bronze-1", target, annotate)], bronze_schema)
        silver = self.spark.createDataFrame(
            [("silver-1", target, ["* EXCEPT (_errors, _warnings)"], annotate)],
            "dataFlowId string, sourceDetails map<string,string>, selectExp array<string>, qualityConfig string",
        )
        with (
            patch.object(onboarder, "_OnboardDataflowspec__read_existing_dataflow_specs", return_value=bronze),
            patch.object(onboarder, "_OnboardDataflowspec__prepare_silver_dataflow_spec", return_value=silver),
            patch.object(onboarder, "_OnboardDataflowspec__write_silver_dataflow_spec") as write,
        ):
            with self.assertRaisesRegex(InvalidQualityConfiguration, "reserved quality columns: _dq_info"):
                onboarder.onboard_silver_dataflow_spec()
            write.assert_not_called()
            onboarder.bronze_dict_obj["overwrite"] = "False"
            validate = onboarder._OnboardDataflowspec__validate_annotated_bronze_consumers
            with self.assertRaisesRegex(InvalidQualityConfiguration, "reserved quality columns: _dq_info"):
                validate(self.spark.createDataFrame([], bronze_schema), silver)
            moved = {"database": "main.bronze", "table": "new_customers"}
            validate(self.spark.createDataFrame([("bronze-1", moved, annotate)], bronze_schema), silver)

    def test_annotated_bronze_consumer_matches_delta_paths_and_engine_reserved_columns(self):
        onboarder = OnboardDataflowspec(self.spark, self.onboarding_bronze_silver_params_map)
        onboarder.uc_enabled = False
        plugin = MagicMock()
        onboarder._quality_engine_cache["testengine"] = plugin
        annotate = json.dumps({"engine": "dqx", "engine_options": {"output_mode": "annotate"}})
        bronze = self.spark.createDataFrame(
            [({"path": "/bronze/customers/"}, annotate), ({"table": "no_path"}, annotate)],
            "targetDetails map<string,string>, qualityConfig string",
        )
        silver = self.spark.createDataFrame(
            [("silver-1", {"path": "/bronze/customers"}, ["*"], '{"engine":"testengine"}')],
            "dataFlowId string, sourceDetails map<string,string>, selectExp array<string>, qualityConfig string",
        )
        validate = onboarder._OnboardDataflowspec__validate_annotated_bronze_consumers
        plugin.reserved_columns.return_value = ["_test_diagnostics"]
        validate(bronze, silver)
        plugin.reserved_columns.assert_called_once_with()
        plugin.reserved_columns.return_value = ["_warnings"]
        with self.assertRaisesRegex(InvalidQualityConfiguration, "reserved quality columns: _warnings"):
            validate(bronze, silver)

    def test_switch_reports_null_engine_options_with_persisted_flow_id(self):
        onboarder = OnboardDataflowspec(self.spark, self.onboarding_bronze_silver_params_map)
        schema = (
            "dataFlowId string, dataFlowGroup string, targetDetails map<string,string>, qualityConfig string, "
            "dataQualityExpectations string, quarantineTargetDetails map<string,string>"
        )
        target = {"database": "bronze", "table": "customers"}
        prior = json.dumps({"engine": "dqx", "engine_options": None})
        current = json.dumps({"engine": "dqx", "engine_options": {"output_mode": "annotate"}})
        old = self.spark.createDataFrame([("persisted", "group", target, prior, None, None)], schema)
        new = self.spark.createDataFrame([("incoming", "group", target, current, None, None)], schema)
        with patch.object(onboarder, "_OnboardDataflowspec__read_existing_dataflow_specs", return_value=old):
            with self.assertRaisesRegex(InvalidQualityConfiguration, "Persisted flow persisted:.*engine_options"):
                onboarder._OnboardDataflowspec__validate_quality_engine_switch(
                    new, self.onboarding_bronze_silver_params_map, "bronze"
                )

    def test_switch_from_engine_to_legacy_requires_new_quarantine_target(self):
        onboarder = OnboardDataflowspec(
            self.spark, self.onboarding_bronze_silver_params_map
        )
        existing = MagicMock()
        existing.columns = [
            "dataFlowId",
            "qualityConfig",
            "quarantineTargetDetails",
        ]
        existing.filter.return_value.select.return_value.collect.return_value = [
            Row(
                dataFlowId="quality-1",
                qualityConfig=json.dumps({
                    "engine": "dqx",
                    "diagnostic_schema_fingerprint": "old",
                }),
                quarantineTargetDetails={
                    "database": "quality",
                    "table": "quarantine",
                },
            )
        ]

        def legacy_specs(table):
            specs = MagicMock()
            specs.select.return_value.collect.return_value = [
                Row(
                    dataFlowId="quality-1",
                    qualityConfig=None,
                    dataQualityExpectations=json.dumps({
                        "expect_or_quarantine": {
                            "bad_id": "id IS NULL"
                        }
                    }),
                    quarantineTargetDetails={
                        "database": "quality",
                        "table": table,
                    },
                )
            ]
            return specs

        read_existing = (
            "_OnboardDataflowspec__read_existing_dataflow_specs"
        )
        validate_switch = (
            onboarder._OnboardDataflowspec__validate_quality_engine_switch
        )
        with patch.object(
            onboarder, read_existing, return_value=existing
        ):
            with self.assertRaisesRegex(
                InvalidQualityConfiguration, "configure a new table"
            ):
                validate_switch(
                    legacy_specs("quarantine"),
                    self.onboarding_bronze_silver_params_map,
                    "bronze",
                )
            validate_switch(
                legacy_specs("legacy_quarantine"),
                self.onboarding_bronze_silver_params_map,
                "bronze",
            )
