"""Tests for the experimental quality-engine SPI and discovery."""

from importlib.metadata import PackageNotFoundError
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import MagicMock, patch

from databricks.labs.sdp_meta.__about__ import __version__
from databricks.labs.sdp_meta.quality.registry import (
    QualityEngineNotAvailable,
    _entry_points,
    _instantiate,
    available_quality_engines,
    deployable_quality_engines,
    resolve_quality_engine,
    validate_plugin_snapshot,
)
from databricks.labs.sdp_meta.quality.spi import (
    ExpectationBinding,
    QualityEnginePlugin,
)
from databricks.labs.sdp_meta.quality.testing import (
    assert_quality_engine_contract,
)
from databricks.labs.sdp_meta.quality.validation import (
    InvalidQualityConfiguration,
    build_plugin_quality_config,
    validate_runtime_quality_config,
)


class SyntheticPlugin(QualityEnginePlugin):
    plugin_package = "synthetic-quality-plugin"
    plugin_version = "1.0.0"
    engine_version = "1"
    diagnostic_schema_fingerprint = "a" * 64

    def __init__(self, spark=None):
        self.spark = spark

    def validate(self, document, options):
        if "invalid" in document:
            raise ValueError("invalid")
        return document

    def apply(self, input_df, rules, options):
        return SimpleNamespace(
            columns=[*input_df.columns, "_synthetic_errors"],
            schema=input_df.schema,
        )

    def get_main_input(self, checked_df):
        return checked_df

    def get_invalid(self, checked_df):
        return checked_df

    def native_expectations(self, rules, options):
        return [
            ExpectationBinding(
                target="main", action="expect", rules=rules
            )
        ]

    def reserved_columns(self):
        return ["_synthetic_errors"]


class MiniFrame:
    def __init__(self, rows):
        self.rows = rows
        self.columns = list(rows[0]) if rows else []
        self.schema = object()

    def select(self, *columns):
        return MiniFrame([
            {column: row[column] for column in columns}
            for row in self.rows
        ])

    def collect(self):
        return self.rows


class OverlapRoutingPlugin(QualityEnginePlugin):
    allows_overlap = True
    overlap_diagnostics = ("_warnings", "_errors")

    def validate(self, document, options):
        if "invalid" in document:
            raise ValueError("invalid")
        return document

    def apply(self, input_df, rules, options):
        return MiniFrame([
            {
                **row,
                "_warnings": ["warning"] if row["id"] == 1 else [],
                "_errors": ["error"] if row["id"] == 2 else [],
            }
            for row in input_df.rows
        ])

    def get_main_input(self, checked_df):
        return MiniFrame([
            row for row in checked_df.rows if not row["_errors"]
        ])

    def get_invalid(self, checked_df):
        return MiniFrame([
            row
            for row in checked_df.rows
            if row["_errors"] or row["_warnings"]
        ])

    def native_expectations(self, rules, options):
        return []

    def reserved_columns(self):
        return ["_warnings", "_errors"]


class QualityRegistryTests(TestCase):
    def test_entry_point_discovery_supports_new_and_legacy_apis(self):
        modern = MagicMock()
        modern.select.return_value = ("modern",)
        with patch(
            "databricks.labs.sdp_meta.quality.registry."
            "importlib.metadata.entry_points",
            return_value=modern,
        ):
            self.assertEqual(_entry_points(), ("modern",))

        with patch(
            "databricks.labs.sdp_meta.quality.registry."
            "importlib.metadata.entry_points",
            return_value={
                "databricks.labs.sdp_meta.quality_engines": ("legacy",)
            },
        ):
            self.assertEqual(_entry_points(), ("legacy",))

    def test_available_engines_are_sorted_and_deduplicated(self):
        entry_points = [
            SimpleNamespace(name="zeta"),
            SimpleNamespace(name="lakeflow"),
            SimpleNamespace(name="alpha"),
            SimpleNamespace(name="alpha"),
        ]
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=entry_points,
        ):
            self.assertEqual(
                available_quality_engines(),
                ("lakeflow", "dqx", "alpha", "zeta"),
            )

    def test_instantiation_supports_classes_factories_and_instances(self):
        spark = object()
        self.assertIsInstance(_instantiate(SyntheticPlugin, spark), SyntheticPlugin)
        instance = SyntheticPlugin()
        self.assertIs(_instantiate(lambda value: instance, spark), instance)
        self.assertIs(_instantiate(instance, spark), instance)

    def test_remote_plugins_require_an_explicit_dependency(self):
        self.assertEqual(
            deployable_quality_engines(), ("lakeflow",)
        )
        self.assertEqual(deployable_quality_engines(""), ("lakeflow",))
        self.assertEqual(
            deployable_quality_engines("databricks-labs-dqx>=0.14,<0.17"),
            ("lakeflow", "dqx"),
        )
        self.assertEqual(
            deployable_quality_engines(
                "sdp-meta-synthetic-quality-plugin==0.1.0"
            ),
            ("lakeflow", "synthetic"),
        )

    def test_plugin_requires_dependency_on_its_own_distribution(self):
        for dependency in (
            "sdp-meta-synthetic-quality-plugin",
            "SDP_Meta.Synthetic-Quality-Plugin>=0.1",
            "sdp-meta-synthetic-quality-plugin==0.1.0",
            "sdp-meta-synthetic-quality-plugin>=0.1,!=0.1.1",
            "sdp-meta-synthetic-quality-plugin>=0.1,<1",
            "sdp-meta-synthetic-quality-plugin==0.1.*",
            "sdp-meta-synthetic-quality-plugin~=0.1",
            "sdp_meta_synthetic_quality_plugin-0.1.0-py3-none-any.whl",
            "/Volumes/main/libs/sdp_meta_synthetic_quality_plugin-0.1.0-"
            "py3-none-any.whl",
            "https://example.com/sdp_meta_synthetic_quality_plugin-0.1.0-"
            "py3-none-any.whl?token=x",
            "sdp-meta-synthetic-quality-plugin @ https://example.com/"
            "sdp_meta_synthetic_quality_plugin-0.1.0-py3-none-any.whl",
            "sdp-meta-synthetic-quality-plugin @ "
            "git+https://example.com/plugin.git",
        ):
            with self.subTest(dependency=dependency):
                self.assertIn(
                    "synthetic", deployable_quality_engines(dependency)
                )
        for dependency in (
            "synthetic-plugin==1.0",
            "other-quality-plugin==1.0",
            # declared plugin name pointing at another distribution's wheel
            "sdp-meta-synthetic-quality-plugin @ https://example.com/"
            "other_plugin-1.0-py3-none-any.whl",
            "sdp-meta-synthetic-quality-plugin @ file:///Volumes/main/libs/"
            "databricks_labs_dqx-0.16.0-py3-none-any.whl",
            # false (or any) environment marker
            'sdp-meta-synthetic-quality-plugin==0.1.0; python_version < "3"',
            # impossible version ranges
            "sdp-meta-synthetic-quality-plugin==0.1,!=0.1",
            "sdp-meta-synthetic-quality-plugin>=1,<1",
            "sdp-meta-synthetic-quality-plugin>1,<=1",
            "sdp-meta-synthetic-quality-plugin>=2,<1",
            "sdp-meta-synthetic-quality-plugin==0.1.*,!=0.1.*",
            "sdp-meta-synthetic-quality-plugin<0.2,!=0.*",
            "databricks-labs-dqx>=0.14,<0.17",
            "databricks-labs-sdp-meta[dqx]",
            "/Volumes/main/libs/other_plugin-1.0-py3-none-any.whl",
        ):
            with self.subTest(dependency=dependency):
                self.assertNotIn(
                    "synthetic", deployable_quality_engines(dependency)
                )

    def test_plugin_without_distribution_metadata_is_not_deployable(self):
        entry_point = SimpleNamespace(name="orphan", dist=None)
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=[entry_point],
        ):
            self.assertEqual(
                deployable_quality_engines("orphan==1.0"), ("lakeflow",)
            )

    def test_custom_plugin_dependency_does_not_enable_dqx(self):
        engines = deployable_quality_engines(
            "sdp-meta-synthetic-quality-plugin==0.1.0"
        )
        self.assertNotIn("dqx", engines)
        self.assertNotIn(
            "dqx",
            deployable_quality_engines(
                "/Volumes/main/libs/synthetic_plugin-1.0-py3-none-any.whl"
            ),
        )
        self.assertNotIn(
            "dqx", deployable_quality_engines("databricks-labs-sdp-meta==0.2.0")
        )

    def test_supported_dqx_dependency_forms_enable_dqx(self):
        for dependency in (
            "databricks-labs-dqx==0.16.0",
            "databricks-labs-dqx==0.17.0",
            "databricks-labs-dqx==0.17.2",
            "databricks-labs-dqx==0.14.*",
            "databricks-labs-dqx~=0.16.0",
            "databricks-labs-dqx>=0.14,<0.17",
            "databricks-labs-dqx>=0.14,<=0.17.2",
            "databricks-labs-dqx>=0.15,<0.16,!=0.15.1",
            "databricks-labs-dqx>0.14,<=0.16.9",
            "Databricks_Labs.DQX>=0.14,<0.17",
            "databricks-labs-dqx @ https://example.com/"
            "databricks_labs_dqx-0.16.0-py3-none-any.whl",
            f"databricks-labs-sdp-meta[dqx]=={__version__}",
            f"databricks-labs-sdp-meta[DQX]=={__version__}",
            f"databricks-labs-sdp-meta[dqx] @ file:///Volumes/main/libs/"
            f"databricks_labs_sdp_meta-{__version__}-py3-none-any.whl",
            "databricks_labs_dqx-0.16.0-py3-none-any.whl",
            "/Volumes/main/libs/databricks_labs_dqx-0.16.0-py3-none-any.whl",
            "https://example.com/databricks_labs_dqx-0.17.2-py3-none-any"
            ".whl?token=x",
            "https://example.com/dl/databricks_labs_dqx-0.16.0-py3-none-any"
            ".whl#sha256=abc",
        ):
            with self.subTest(dependency=dependency):
                self.assertIn("dqx", deployable_quality_engines(dependency))

    def test_unsupported_or_unbounded_dqx_versions_do_not_enable_dqx(self):
        for dependency in (
            "databricks-labs-dqx",
            "databricks-labs-dqx==99.0",
            "databricks-labs-dqx==0.13.0",
            "databricks-labs-dqx==0.17.3",
            "databricks-labs-dqx==0.*",
            "databricks-labs-dqx~=0.16",
            "databricks-labs-dqx>=0.14",
            "databricks-labs-dqx<0.17",
            "databricks-labs-dqx>=0.14,<0.18",
            "databricks-labs-dqx>=0.13,<0.17",
            "databricks-labs-dqx>=0.14,<=0.17.3",
            "databricks-labs-dqx>=0.16,<=0.17.3rc1",
            "databricks-labs-dqx>=0.16,<0.17.3rc1",
            "databricks-labs-dqx!=0.15",
            "databricks-labs-dqx @ https://example.com/dqx.whl",
            "databricks-labs-dqx @ git+https://github.com/databrickslabs/dqx",
            "/Volumes/main/libs/databricks_labs_dqx-99.0-py3-none-any.whl",
            "https://example.com/databricks_labs_dqx-0.17.3-py3-none-any"
            ".whl?token=x",
            # contradictory or empty ranges
            "databricks-labs-dqx==0.16,!=0.16",
            "databricks-labs-dqx==0.16.0,!=0.16.*",
            "databricks-labs-dqx>=0.16,<0.15",
            "databricks-labs-dqx>0.16,<0.16",
            "databricks-labs-dqx>=0.16,<0.16",
            "databricks-labs-dqx>=0.16,<0.17,!=0.16.*",
            # environment markers are evaluated remotely; pip may skip them
            'databricks-labs-dqx==0.16.0; python_version < "3"',
            'databricks-labs-dqx==0.16.0; python_version >= "3"',
            # direct reference to a different distribution's wheel
            "databricks-labs-dqx @ https://example.com/"
            "other_pkg-0.16.0-py3-none-any.whl",
        ):
            with self.subTest(dependency=dependency):
                self.assertNotIn(
                    "dqx", deployable_quality_engines(dependency)
                )

    def test_sdp_meta_dqx_extra_must_pin_running_version(self):
        for dependency in (
            "databricks-labs-sdp-meta[dqx]",
            "databricks-labs-sdp-meta[dqx]==0.1.0",
            "databricks-labs-sdp-meta[dqx]>=0.1",
            f"databricks-labs-sdp-meta[dqx]>={__version__}",
            f"databricks-labs-sdp-meta[dqx]=={__version__},!={__version__}",
            "databricks-labs-sdp-meta[dqx] @ file:///Volumes/main/libs/"
            "databricks_labs_sdp_meta-0.1.0-py3-none-any.whl",
            f'databricks-labs-sdp-meta[dqx]=={__version__}; '
            f'python_version < "3"',
        ):
            with self.subTest(dependency=dependency):
                self.assertNotIn(
                    "dqx", deployable_quality_engines(dependency)
                )

    def test_bare_wheel_path_with_extras_is_rejected(self):
        for dependency in (
            f"/Volumes/main/libs/databricks_labs_sdp_meta-{__version__}-"
            "py3-none-any.whl[dqx]",
            f"/Volumes/my libs/databricks_labs_sdp_meta-{__version__}-"
            "py3-none-any.whl[dqx]",
            "/Volumes/main/libs/sdp_meta_synthetic_quality_plugin-0.1.0-"
            "py3-none-any.whl[extra]",
        ):
            with self.subTest(dependency=dependency):
                self.assertEqual(
                    deployable_quality_engines(dependency), ("lakeflow",)
                )

    def test_unknown_supported_dqx_range_fails_closed(self):
        with patch(
            "databricks.labs.sdp_meta.quality.dqx_engine."
            "_supported_dqx_versions",
            side_effect=QualityEngineNotAvailable("no metadata"),
        ):
            self.assertNotIn(
                "dqx",
                deployable_quality_engines("databricks-labs-dqx==0.16.0"),
            )

    def test_non_dqx_dependency_forms_do_not_enable_dqx(self):
        for dependency in (
            "databricks-labs-sdp-meta[other]",
            "databricks-labs-dqx-extras==1.0",
            "/Volumes/main/libs/databricks_labs_sdp_meta-0.2.0-py3-none-any"
            ".whl",
            "/Volumes/main/libs/not-a-wheel.tar.gz",
            "not a valid requirement",
        ):
            with self.subTest(dependency=dependency):
                self.assertNotIn(
                    "dqx", deployable_quality_engines(dependency)
                )

    def test_discovers_installed_entry_point(self):
        plugin = resolve_quality_engine("synthetic", object())
        self.assertEqual(
            plugin.plugin_package,
            "sdp-meta-synthetic-quality-plugin",
        )

    def test_missing_engine_has_actionable_error(self):
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=[],
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "not installed"
            ):
                resolve_quality_engine("missing", object())

    def test_builtin_engines_resolve_without_entry_points(self):
        self.assertEqual(
            resolve_quality_engine("LAKEFLOW", object()).__class__.__name__,
            "LakeflowQualityEngine",
        )
        self.assertEqual(
            resolve_quality_engine("dqx", object()).__class__.__name__,
            "DQXQualityEngine",
        )

    def test_dqx_resolve_reports_missing_distribution_and_metadata(self):
        for attribute, missing, message in (
            ("version", PackageNotFoundError("databricks-labs-dqx"), r"\[dqx\]"),
            (
                "requires",
                PackageNotFoundError("databricks-labs-sdp-meta"),
                "SDP-META distribution",
            ),
        ):
            with self.subTest(attribute=attribute), patch(
                f"databricks.labs.sdp_meta.quality.dqx_engine.{attribute}",
                side_effect=missing,
            ):
                with self.assertRaisesRegex(
                    QualityEngineNotAvailable, message
                ) as ctx:
                    resolve_quality_engine("dqx", object())
                self.assertIs(ctx.exception.__cause__, missing)

        with patch(
            "databricks.labs.sdp_meta.quality.dqx_engine.requires", return_value=[]
        ):
            with self.assertRaisesRegex(QualityEngineNotAvailable, "does not declare"):
                resolve_quality_engine("dqx", object())

    def test_dqx_resolve_reports_missing_module_but_propagates_import_bugs(self):
        with patch.dict("sys.modules", {"databricks.labs.dqx.engine": None}):
            with self.assertRaisesRegex(QualityEngineNotAvailable, r"\[dqx\]") as ctx:
                resolve_quality_engine("dqx", object())
            self.assertIsInstance(ctx.exception.__cause__, ModuleNotFoundError)

        real_import = __import__
        for bug in (
            ImportError("bad DQX import"),
            ModuleNotFoundError("unrelated missing module", name="other"),
            RuntimeError("DQX startup bug"),
        ):
            def failing_import(name, *args, **kwargs):
                if name == "databricks.labs.dqx.engine":
                    raise bug
                return real_import(name, *args, **kwargs)

            with self.subTest(bug=bug), patch("builtins.__import__", failing_import):
                with self.assertRaises(type(bug)) as ctx:
                    resolve_quality_engine("dqx", object())
                self.assertIs(ctx.exception, bug)

    def test_dqx_snapshot_checks_installed_version_and_reports_missing_metadata(self):
        plugin = resolve_quality_engine("dqx", object())
        config = {
            "spi_version": plugin.api_version,
            "plugin_version": plugin.plugin_version,
            "engine_version": plugin.engine_version,
            "diagnostic_schema_fingerprint": plugin.diagnostic_schema_fingerprint,
        }
        with patch.object(type(plugin), "engine_version", "99.0"):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, r"Installed quality engine version 99\.0"
            ):
                validate_plugin_snapshot(plugin, config)
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, r"Installed quality engine version 99\.0"
            ):
                resolve_quality_engine("dqx", object())
        for attribute in ("version", "requires"):
            with self.subTest(attribute=attribute), patch(
                f"databricks.labs.sdp_meta.quality.dqx_engine.{attribute}",
                side_effect=PackageNotFoundError("databricks-labs-sdp-meta"),
            ):
                with self.assertRaises(QualityEngineNotAvailable):
                    validate_plugin_snapshot(plugin, config)

    def test_external_engine_lookup_is_case_insensitive(self):
        entry_point = SimpleNamespace(
            name="MyEngine",
            load=lambda: SyntheticPlugin,
        )
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=[entry_point],
        ):
            self.assertIsInstance(
                resolve_quality_engine("myengine", object()),
                SyntheticPlugin,
            )

    def test_case_insensitive_entry_point_collision_is_rejected(self):
        entry_points = [
            SimpleNamespace(name="MyEngine"),
            SimpleNamespace(name="myengine"),
        ]
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=entry_points,
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "Multiple installed plugins"
            ):
                resolve_quality_engine("MYENGINE", object())

    def test_plugin_resolution_rejects_duplicates_invalid_type_and_spi(self):
        duplicate = [
            SimpleNamespace(name="custom"),
            SimpleNamespace(name="custom"),
        ]
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=duplicate,
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "Multiple installed plugins"
            ):
                resolve_quality_engine("custom", object())

        invalid = SimpleNamespace(
            name="custom",
            load=lambda: object(),
        )
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=[invalid],
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "does not implement"
            ):
                resolve_quality_engine("custom", object())

        wrong_spi = SyntheticPlugin()
        wrong_spi.api_version = "999"
        incompatible = SimpleNamespace(
            name="custom",
            load=lambda: wrong_spi,
        )
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=[incompatible],
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "requires SPI"
            ):
                resolve_quality_engine("custom", object())

    def test_adapter_drift_warns_or_fails_in_strict_mode(self):
        plugin = SyntheticPlugin()
        snapshot = {
            "spi_version": plugin.api_version,
            "plugin_version": "0.9.0",
            "diagnostic_schema_fingerprint": "a" * 64,
            "engine_options": {},
        }
        with self.assertWarns(RuntimeWarning):
            validate_plugin_snapshot(plugin, snapshot)
        snapshot["engine_options"]["strict_version"] = True
        with self.assertRaisesRegex(
            QualityEngineNotAvailable, "version drift"
        ):
            validate_plugin_snapshot(plugin, snapshot)

    def test_snapshot_rejects_spi_engine_range_and_diagnostic_drift(self):
        plugin = SyntheticPlugin()
        base = {
            "spi_version": plugin.api_version,
            "plugin_version": plugin.plugin_version,
            "engine_version": "2.0",
            "diagnostic_schema_fingerprint": "a" * 64,
            "engine_options": {},
        }
        with self.assertRaisesRegex(
            QualityEngineNotAvailable, "Persisted SPI"
        ):
            validate_plugin_snapshot(
                plugin, {**base, "spi_version": "999"}
            )

        plugin.supported_engine_versions = "<2"
        with self.assertRaisesRegex(
            QualityEngineNotAvailable, "outside adapter range"
        ):
            validate_plugin_snapshot(plugin, base)

        plugin.supported_engine_versions = None
        with self.assertRaisesRegex(
            QualityEngineNotAvailable, "diagnostic schema differs"
        ):
            validate_plugin_snapshot(
                plugin,
                {**base, "diagnostic_schema_fingerprint": "b" * 64},
            )

    def test_resolution_rejects_unsupported_installed_engine_version(self):
        plugin = SyntheticPlugin()
        plugin.supported_engine_versions = "<1"
        entry_point = SimpleNamespace(
            name="synthetic",
            load=lambda: plugin,
        )
        with patch(
            "databricks.labs.sdp_meta.quality.registry._entry_points",
            return_value=[entry_point],
        ):
            with self.assertRaisesRegex(
                QualityEngineNotAvailable, "Installed quality engine version"
            ):
                resolve_quality_engine("synthetic", object())

    def test_snapshot_requires_and_validates_engine_versions(self):
        plugin = SyntheticPlugin()
        plugin.supported_engine_versions = ">=1,<2"
        base = {
            "spi_version": plugin.api_version,
            "plugin_version": plugin.plugin_version,
            "diagnostic_schema_fingerprint": "a" * 64,
            "engine_options": {},
        }
        with self.assertRaisesRegex(
            QualityEngineNotAvailable, "Persisted quality engine version is missing"
        ):
            validate_plugin_snapshot(plugin, base)
        with self.assertRaisesRegex(
            QualityEngineNotAvailable, "Cannot validate persisted"
        ):
            validate_plugin_snapshot(
                plugin, {**base, "engine_version": "not-a-version"}
            )

    def test_snapshot_fingerprints_reserved_columns_when_not_declared(self):
        plugin = SyntheticPlugin()
        plugin.diagnostic_schema_fingerprint = None
        config = build_plugin_quality_config(
            engine="synthetic",
            plugin=plugin,
            rules_path="/rules.json",
            raw_text="{}",
            document={},
            normalized_rules={},
            analysis_required=False,
            target_details={},
            quarantine_target_details={},
        )
        validate_plugin_snapshot(plugin, config)

    def test_contract_kit_accepts_bare_result_for_schema_less_source(self):
        frame = SimpleNamespace(columns=["id"], schema=object())
        assert_quality_engine_contract(
            SyntheticPlugin(),
            frame,
            {"expect": {"id": "id IS NOT NULL"}},
            {"invalid": {}},
        )

    def test_contract_kit_checks_overlap_routing(self):
        assert_quality_engine_contract(
            OverlapRoutingPlugin(),
            MiniFrame([{"id": 1}, {"id": 2}, {"id": 3}]),
            {"checks": []},
            {"invalid": {}},
            row_id_column="id",
            expected_main_ids={1, 3},
            expected_invalid_ids={1, 2},
            expected_overlap_ids={1},
        )

    def test_external_plugin_snapshot_contract(self):
        plugin = SyntheticPlugin()
        config = build_plugin_quality_config(
            engine="synthetic",
            plugin=plugin,
            rules_path="/rules.json",
            raw_text='{"rules":{"positive":"id > 0"}}',
            document={"rules": {"positive": "id > 0"}},
            normalized_rules={"positive": "id > 0"},
            analysis_required=False,
            target_details={"database": "bronze", "table": "valid"},
            quarantine_target_details={
                "database": "quality",
                "table": "invalid",
            },
        )
        validate_runtime_quality_config(config)

    def test_plugin_snapshot_rejects_invalid_migration(self):
        with self.assertRaisesRegex(
            InvalidQualityConfiguration, "must be 'full_refresh'"
        ):
            build_plugin_quality_config(
                engine="synthetic",
                plugin=SyntheticPlugin(),
                rules_path="/rules.json",
                raw_text="{}",
                document={},
                normalized_rules={},
                analysis_required=False,
                target_details={"database": "bronze", "table": "valid"},
                quarantine_target_details={
                    "database": "quality",
                    "table": "invalid",
                },
                migration="partial",
            )
