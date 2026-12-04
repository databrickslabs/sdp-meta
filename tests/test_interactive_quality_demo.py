"""Offline contracts for selectable quality in the interactive demo."""

import ast
import json
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = REPO_ROOT / "demo" / "SDP_META_INTERACTIVE_DEMO.py"
LAUNCHER = REPO_ROOT / "demo" / "launch_interactive_demo.py"
JSON_ONBOARDING = REPO_ROOT / "demo" / "conf" / "json" / "sample_onboarding.json"
YAML_ONBOARDING = REPO_ROOT / "demo" / "conf" / "yml" / "sample_onboarding.yml"


class InteractiveQualityDemoTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.notebook = NOTEBOOK.read_text()
        cls.launcher = LAUNCHER.read_text()
        source = "\n".join(line for line in cls.notebook.splitlines() if not line.startswith("%"))
        cls.notebook_ast = ast.parse(source)

    def _notebook_code(self, node):
        return compile(ast.Module(body=[node], type_ignores=[]), str(NOTEBOOK), "exec")

    def _notebook_helper(self, name, scope):
        helper = next(
            node for node in self.notebook_ast.body
            if isinstance(node, ast.FunctionDef) and node.name == name
        )
        exec(self._notebook_code(helper), scope)
        return scope[name]

    def test_widget_and_launcher_offer_all_quality_modes(self):
        for source in (self.notebook, self.launcher):
            self.assertIn('"legacy"', source)
            self.assertIn('"lakeflow"', source)
            self.assertIn('"dqx"', source)
        self.assertIn('name="quality_engine"', self.notebook)
        self.assertIn('"quality_engine": args.quality_engine', self.launcher)
        self.assertIn('name="dqx_output_mode"', self.notebook)
        self.assertIn('"--dqx-output-mode"', self.launcher)
        self.assertIn('"dqx_output_mode": args.dqx_output_mode', self.launcher)

    def test_new_engines_replace_legacy_bronze_rule_field(self):
        self.assertIn(
            'feed.pop("bronze_data_quality_expectations_json_prod", None)',
            self.notebook,
        )
        self.assertIn(
            'feed["bronze_quality_engine"] = quality_engine',
            self.notebook,
        )
        self.assertIn(
            'feed["bronze_quality_rules_path_prod"]',
            self.notebook,
        )

    def test_quality_mode_applies_to_all_main_bronze_feeds(self):
        self.assertIn(
            '_configure_bronze_quality(feed, feed["bronze_table"])',
            self.notebook,
        )
        self.assertIn(
            '_configure_bronze_quality(products_feed, "products")',
            self.notebook,
        )
        self.assertIn(
            '_configure_bronze_quality(stores_feed, "stores")',
            self.notebook,
        )
        for table in ("customers", "transactions", "products", "stores"):
            self.assertIn(f'"{table}": {{', self.notebook)

    def test_dqx_requirement_comes_from_installed_package_metadata(self):
        self.assertIn(
            '_distribution_requires("databricks-labs-sdp-meta")',
            self.notebook,
        )
        self.assertNotIn("databricks-labs-dqx==", self.notebook)
        self.assertIn(
            '"quality_engine_dependency": quality_engine_dependency',
            self.notebook,
        )
        self.assertIn(
            '"quality_engine_dependency", "packaging"',
            self.notebook,
        )

    def test_smoke_validation_checks_snapshot_and_runtime_diagnostics(self):
        self.assertIn(
            'persisted_engine = persisted.get("engine")',
            self.notebook,
        )
        self.assertIn("spark.catalog.tableExists(quarantine_fqn)", self.notebook)
        self.assertIn(
            'else {"_errors", "_warnings"}',
            self.notebook,
        )
        self.assertIn(
            "missing_diagnostics = expected_diagnostics - actual_columns",
            self.notebook,
        )

    def test_dqx_annotation_requires_support_after_restart_before_workspace_setup(self):
        check_call = "dqx_supports_output_mode = _check_dqx_output_mode_support("
        self.assertLess(self.notebook.index("dbutils.library.restartPython()"), self.notebook.index(check_call))
        self.assertLess(self.notebook.index(check_call), self.notebook.index("w = WorkspaceClient()"))
        check = self._notebook_helper("_check_dqx_output_mode_support", {})
        with patch("importlib.import_module", return_value=SimpleNamespace()) as load:
            with self.assertRaisesRegex(
                RuntimeError,
                r"older\.whl.*does not support DQX annotation.*dqx_output_mode=quarantine",
            ):
                check("dqx", "annotate", "/Volumes/demo/older.whl")
            load.assert_called_once_with("databricks.labs.sdp_meta.quality.onboarding_preflight")

    def test_selected_dqx_mode_controls_compatible_quarantine_onboarding(self):
        check = self._notebook_helper("_check_dqx_output_mode_support", {})
        flags = (
            "bronze_quarantine_table", "bronze_catalog_quarantine_prod",
            "bronze_database_quarantine_prod", "bronze_quarantine_table_comment",
        )
        for engine, mode, supports_mode in (
            ("dqx", "annotate", True),
            ("dqx", "quarantine", True),
            ("dqx", "quarantine", False),
            ("lakeflow", "annotate", False),
        ):
            with self.subTest(engine=engine, mode=mode, supports_mode=supports_mode):
                preflight = SimpleNamespace()
                if supports_mode:
                    preflight.resolve_dqx_output_mode = lambda *_: mode
                with patch("importlib.import_module", return_value=preflight) as load:
                    detected_support = check(engine, mode, "installed build")
                if engine != "dqx":
                    load.assert_not_called()
                scope = {
                    "quality_engine": engine,
                    "dqx_output_mode": mode,
                    "dqx_annotates": engine == "dqx" and mode == "annotate",
                    "dqx_supports_output_mode": detected_support,
                    "quality_path": "/Volumes/config",
                    "conf_ext": "yml",
                }
                configure = self._notebook_helper("_configure_bronze_quality", scope)
                feed = configure(dict.fromkeys(flags, "value"), "customers")
                if supports_mode:
                    self.assertEqual(feed["bronze_quality_mode"], mode)
                else:
                    self.assertNotIn("bronze_quality_mode", feed)
                self.assertEqual(set(feed).intersection(flags), set() if scope["dqx_annotates"] else set(flags))

    def test_snapshot_without_output_mode_is_quarantine_only(self):
        snapshot_loop = next(
            node for node in ast.walk(self.notebook_ast)
            if isinstance(node, ast.For) and isinstance(node.iter, ast.Name)
            and node.iter.id == "main_quality_rows"
        )
        code = self._notebook_code(snapshot_loop)
        for options, requested, should_pass in (
            ({}, "quarantine", True),
            ({}, "annotate", False),
            ({"output_mode": "annotate"}, "annotate", True),
            ({"output_mode": "annotate"}, "quarantine", False),
            ({"output_mode": "quarantine"}, "quarantine", True),
            ({"output_mode": None}, "quarantine", False),
        ):
            with self.subTest(options=options, requested=requested):
                failures = []
                exec(code, {
                    "json": json,
                    "quality_engine": "dqx",
                    "dqx_output_mode": requested,
                    "main_quality_rows": [SimpleNamespace(
                        targetDetails={"table": "customers"},
                        qualityConfig=json.dumps({"engine": "dqx", "engine_options": options}),
                    )],
                    "failures": failures,
                })
                if should_pass:
                    self.assertEqual(failures, [])
                else:
                    self.assertEqual(len(failures), 1)
                    self.assertIn(f"expected {requested!r}", failures[0])

    def test_existing_json_and_yaml_samples_remain_equivalent_legacy_inputs(self):
        json_flows = json.loads(JSON_ONBOARDING.read_text())
        yaml_flows = yaml.safe_load(YAML_ONBOARDING.read_text())
        for json_flow, yaml_flow in zip(json_flows, yaml_flows, strict=True):
            for field in (
                "bronze_data_quality_expectations_json_prod",
                "silver_data_quality_expectations_json_prod",
                "silver_transformation_json_prod",
            ):
                json_path = json_flow.pop(field)
                yaml_path = yaml_flow.pop(field)
                self.assertEqual(
                    json_path.removesuffix(".json"),
                    yaml_path.removesuffix(".yml"),
                )
        self.assertEqual(json_flows, yaml_flows)
