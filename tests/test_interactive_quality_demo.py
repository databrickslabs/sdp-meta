"""Offline contracts for selectable quality in the interactive demo."""

import ast
import json
import os
import sqlite3
from contextlib import redirect_stdout
from io import BytesIO, StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, call, patch
from uuid import UUID, uuid4

import yaml
from databricks.sdk.errors import AlreadyExists, BadRequest, NotFound, ResourceAlreadyExists
from databricks.sdk.service.catalog import TableInfo, TableType
from databricks.sdk.service.pipelines import NotebookLibrary, PipelineLibrary


REPO_ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = REPO_ROOT / "demo" / "SDP_META_INTERACTIVE_DEMO.py"
GOLD_ONLY_NOTEBOOK = REPO_ROOT / "demo" / "SDP_META_GOLD_ONLY_DEMO.py"
LAUNCHER = REPO_ROOT / "demo" / "launch_interactive_demo.py"
JSON_ONBOARDING = REPO_ROOT / "demo" / "conf" / "json" / "sample_onboarding.json"
YAML_ONBOARDING = REPO_ROOT / "demo" / "conf" / "yml" / "sample_onboarding.yml"
GOLD_MODELS = REPO_ROOT / "demo" / "gold" / "models"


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

    def _standalone_gold_cell(self, **values):
        cell = next(cell for cell in self.notebook.split("# COMMAND ----------")
                    if "def _run_standalone_gold(" in cell)
        env = {"gold_enabled": False, **values}
        with redirect_stdout(StringIO()):
            exec(compile(cell, str(NOTEBOOK), "exec"), env)
        return env

    def test_standalone_gold_scaffold_and_reviewed_sql(self):
        env = self._standalone_gold_cell()
        input_table = "demo_catalog.retail_config.standalone_gold_transactions"
        with redirect_stdout(StringIO()) as output:
            with TemporaryDirectory() as temp_dir:
                root = env["_write_standalone_gold_bundle"](
                    Path(temp_dir), "customer_sales_demo", "demo_catalog", "retail_config", input_table,
                )
                sql = (root / "gold/models/customer_sales.sql").read_text()
        self.assertIn("mode: agent_authored", output.getvalue())
        self.assertIn(f"uc_table: {input_table}", output.getvalue())
        self.assertIn("passed local checks for dev and prod", output.getvalue())
        self.assertIn(f"FROM {input_table}", sql)
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE transactions (customer_id TEXT)")
            db.executemany("INSERT INTO transactions VALUES (?)", [("C001",), ("C001",), ("C002",), ("C003",)])
            query = sql.split(" AS\n", 1)[1].replace(input_table, "transactions").rstrip(";\n")
            self.assertEqual(
                db.execute(query + " ORDER BY customer_id").fetchall(),
                [("C001", 2), ("C002", 1), ("C003", 1)],
            )

    def test_standalone_gold_requires_exact_rows(self):
        spark = Mock()
        result = spark.sql.return_value
        display = Mock()
        verify = self._standalone_gold_cell(spark=spark, display=display)["_verify_standalone_gold"]
        rows = [("C001", 2), ("C002", 1), ("C003", 1)]
        for invalid in (rows[:2], rows + [("C004", 1)], [("C001", 1), *rows[1:]]):
            with self.subTest(invalid=invalid):
                result.limit.return_value.collect.return_value = invalid
                with self.assertRaisesRegex(AssertionError, "expected .* found"):
                    verify("retail_config.customer_sales")
        display.assert_not_called()
        result.limit.return_value.collect.return_value = rows
        verify("retail_config.customer_sales")
        result.limit.assert_called_with(4)
        display.assert_called_once_with(result)

    def test_gold_only_launcher_uploads_walkthrough_and_shared_helpers(self):
        from demo.launch_interactive_demo import _upload_gold_only_notebook

        ws = Mock()
        folder = "/Users/demo/run"
        _upload_gold_only_notebook(ws, f"{folder}/SDP_META_GOLD_ONLY_DEMO")
        ws.workspace.mkdirs.assert_called_once_with(folder)
        helper, walkthrough = [upload.kwargs for upload in ws.workspace.upload.call_args_list]
        self.assertEqual(helper["path"], f"{folder}/_standalone_gold_helpers")
        self.assertEqual(walkthrough["path"], f"{folder}/SDP_META_GOLD_ONLY_DEMO")
        helper_source = helper["content"].decode()
        helper_env = {}
        exec(compile(helper_source, "_standalone_gold_helpers", "exec"), helper_env)
        for name in (
            "_seed_standalone_gold", "_write_standalone_gold_bundle", "_verify_standalone_gold",
            "_destroy_standalone_gold_bundle", "_verified_gold_output",
        ):
            self.assertTrue(callable(helper_env[name]))
        self.assertNotIn("_run_standalone_gold", helper_env)
        notebook = walkthrough["content"].decode()
        self.assertIn("%run ./_standalone_gold_helpers", notebook)
        self.assertIn("display(spark.table(input_table)", notebook)
        self.assertIn('show_artifact("gold/specs/customer_sales.yml")', notebook)
        self.assertIn('show_artifact("gold/models/customer_sales.sql")', notebook)
        self.assertIn("_verify_standalone_gold(output_table)", notebook)
        self.assertNotIn("def _write_standalone_gold_bundle", notebook)

    def test_gold_only_cleanup_launcher_reuses_original_schema_and_wheel(self):
        from demo import launch_interactive_demo as launcher

        wheel = "/Volumes/demo/shared/wheels/sdp_meta-test-py3-none-any.whl"
        args = [
            "launch_interactive_demo.py", "--gold-only", "--cleanup-only", "--profile", "original",
            "--uc-catalog-name", "demo", "--uc-schema-name", "original_run",
            "--install-source", "whl_file", "--whl-file-path", wheel,
        ]
        run = SimpleNamespace(state=SimpleNamespace(result_state=SimpleNamespace(value="SUCCESS")))
        with (
            patch("sys.argv", args),
            patch.object(launcher, "WorkspaceClient") as client,
            patch.object(launcher, "_upload_gold_only_notebook"),
            patch.object(launcher, "_submit_demo_job", return_value=run) as submit,
        ):
            self.assertEqual(launcher.main(), 0)
        client.assert_called_once_with(profile="original")
        self.assertEqual(submit.call_args.kwargs["base_parameters"], {
            "uc_catalog_name": "demo", "uc_schema_name": "original_run", "whl_file_path": wheel,
            "cleanup": "false", "cleanup_only": "true",
        })

    def test_final_cleanup_cell_reads_the_current_widget_value(self):
        cell = self.notebook.split("# COMMAND ----------")[-1]
        tree = ast.parse(cell)
        tree.body = [node for node in tree.body if isinstance(node, ast.If)]
        cleanup = Mock()
        dbutils = Mock()
        dbutils.widgets.get.return_value = "true"
        exec(compile(tree, str(NOTEBOOK), "exec"), {
            "dbutils": dbutils, "cleanup": False, "_cleanup_demo_resources": cleanup,
        })
        self.assertEqual(dbutils.widgets.get.call_args_list, [call("cleanup"), call("gold_enabled")])
        cleanup.assert_called_once_with()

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

    def test_all_non_gold_stages_use_ownership_helpers(self):
        source = ast.parse("\n".join(
            line for line in self.notebook.splitlines() if not line.lstrip().startswith("%")
        ))
        helper_roles = {}
        for node in ast.walk(source):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                name = node.func.id
                if name in ("_get_or_create_non_gold_pipeline", "_get_owned_non_gold_pipeline_id"):
                    helper_roles.setdefault(name, []).append(ast.literal_eval(node.args[0]))
        self.assertCountEqual(
            helper_roles["_get_or_create_non_gold_pipeline"],
            ["main", "snapshot", "sink", "msc", "schema_evolution"],
        )
        self.assertCountEqual(
            helper_roles["_get_owned_non_gold_pipeline_id"],
            ["main", "main", "main", "snapshot", "schema_evolution"],
        )
        non_gold_cells = [
            cell for cell in self.notebook.split("# COMMAND ----------")
            if "def _run_standalone_gold(" not in cell and "def _owned_gold_pipeline(" not in cell
        ]
        self.assertNotIn(".pipelines.list_pipelines(", "\n".join(non_gold_cells))

    def test_gold_widget_and_launcher_flag_are_enabled_by_default(self):
        self.assertIn('name="gold_enabled"', self.notebook)
        self.assertIn(
            'gold_enabled = dbutils.widgets.get("gold_enabled").lower() == "true"',
            self.notebook,
        )
        self.assertIn('"--gold-enabled"', self.launcher)
        self.assertIn('"gold_enabled": args.gold_enabled', self.launcher)
        self.assertIn("_upload_demo_gold_models(ws, repo_root_ws)", self.launcher)

    def test_gold_pipeline_is_native_sql_over_silver(self):
        self.assertIn(
            '"silver_catalog": uc_catalog_name',
            self.notebook,
        )
        self.assertIn(
            '"silver_schema": silver_schema',
            self.notebook,
        )
        self.assertIn(
            "PipelineLibrary(file=FileLibrary(path=model_path))",
            self.notebook,
        )
        self.assertIn(
            'run_pipeline_and_wait(w, gold_pipeline_id, label="native SQL Gold")',
            self.notebook,
        )
        self.assertNotIn('"gold.dataflowspecTable"', self.notebook)

    def test_gold_models_are_shared_and_cover_all_retail_entities(self):
        expected = {
            "customer_360.sql",
            "high_value_customers.sql",
            "product_performance.sql",
            "store_performance.sql",
        }
        self.assertEqual(
            {path.name for path in GOLD_MODELS.glob("*.sql")},
            expected,
        )
        sql = "\n".join(
            path.read_text() for path in sorted(GOLD_MODELS.glob("*.sql"))
        )
        for table in ("customers", "transactions", "products", "stores"):
            self.assertIn(
                f"${{silver_catalog}}.${{silver_schema}}.{table}",
                sql,
            )
        self.assertIn("FROM customer_360", sql)

    def test_gold_output_is_displayed(self):
        self.assertIn(
            'f"{uc_catalog_name}.{gold_schema}.{gold_model}"',
            self.notebook,
        )

    def test_product_revenue_is_zero_for_an_unsold_product(self):
        model = (GOLD_MODELS / "product_performance.sql").read_text()
        select = model.split("\nAS\n", 1)[1].replace("${silver_catalog}.${silver_schema}.", "")
        with sqlite3.connect(":memory:") as conn:
            conn.executescript("""
                CREATE TABLE products (product_id, name, price);
                CREATE TABLE transactions (transaction_id, product_id, customer_id, store_id);
                INSERT INTO products VALUES (1, 'sold', 12.5), (2, 'unsold', 20);
                INSERT INTO transactions VALUES (10, 1, 21, 31), (11, 1, 21, 31);
            """)
            self.assertEqual(
                sorted(conn.execute(select)),
                [(1, "sold", 12.5, 2, 1, 1, 25), (2, "unsold", 20, 0, 0, 0, 0)],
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


def _load_ownership_helpers(env):
    cells = NOTEBOOK.read_text().split("# COMMAND ----------")
    source = ast.parse("\n".join(
        cell for cell in cells
        if "def _prepare_demo_schemas(" in cell
        or "NON_GOLD_PIPELINE_FILES = {" in cell
        or "def create_pipeline(" in cell
        or "GOLD_MODEL_NAMES = (" in cell
        or "STANDALONE_GOLD_OWNER_KEY = " in cell
        or "def _cleanup_demo_resources(" in cell
    ))
    # Execute only helper definitions and ownership constants; no notebook actions.
    source.body = [
        node for node in source.body
        if (isinstance(node, ast.FunctionDef) and node.name not in env)
        or (
            isinstance(node, ast.Assign)
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id.startswith(("GOLD_", "NON_GOLD_PIPELINE_", "STANDALONE_GOLD_"))
        )
    ]
    exec(compile(source, str(NOTEBOOK), "exec"), env)


class InteractiveDemoOwnershipTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.record_file = Path(tmp.name) / "demo_schema_ownership.json"
        self.names = ("retail_gold", "retail_gold_bronze", "retail_gold_silver", "retail_gold_pipeline_default")
        self.schema_ids = {name: str(uuid4()) for name in self.names}
        self.schemas = {}
        self.w = Mock()
        self.w.config.host = "https://demo.example/"
        self.w.current_user.me.return_value.user_name = "demo@example.com"
        self.w.tables.get.side_effect = NotFound("missing table")
        self.w.pipelines.list_pipelines.return_value = []
        self.w.jobs.list.return_value = []
        self.w.schemas.get.side_effect = self._get_schema
        self.w.schemas.create.side_effect = self._create_schema
        self.spark = Mock()
        self.env = {
            "w": self.w,
            "spark": self.spark,
            "os": os,
            "json": json,
            "yaml": yaml,
            "UUID": UUID,
            "uuid4": uuid4,
            "AlreadyExists": AlreadyExists,
            "BadRequest": BadRequest,
            "NotebookLibrary": NotebookLibrary,
            "PipelineLibrary": PipelineLibrary,
            "ResourceAlreadyExists": ResourceAlreadyExists,
            "NotFound": NotFound,
            "uc_catalog_name": "catalog",
            "uc_schema_name": self.names[0],
            "bronze_schema": self.names[1],
            "silver_schema": self.names[2],
            "pipeline_target_schema": self.names[3],
            "demo_schema_record_file": self.record_file,
            "uc_volume_path": tmp.name,
            "gold_pipeline_id_file": Path(tmp.name) / "gold_pipeline_id.txt",
            "ImportFormat": SimpleNamespace(SOURCE="SOURCE"),
            "Language": SimpleNamespace(PYTHON="PYTHON"),
            "cleanup": False,
            "gold_enabled": True,
        }
        _load_ownership_helpers(self.env)
        self.gold_cleanup = Mock(return_value=True)
        self.env["_cleanup_gold_resources"] = self.gold_cleanup
        self.standalone_cleanup = self.env["_cleanup_standalone_gold"]
        self.env["_cleanup_standalone_gold"] = Mock()
        self.pipelines = {}
        self.w.pipelines.create.side_effect = self._create_pipeline
        self.w.pipelines.get.side_effect = self._get_pipeline
        self.w.pipelines.delete.side_effect = lambda *, pipeline_id: self.pipelines.pop(pipeline_id)

    def _stage14(self, *, interrupt_deploy=False, cleanup=False, fail_destroy=False):
        self.env["_cleanup_standalone_gold"] = self.standalone_cleanup
        self.env["cleanup"] = cleanup
        self.env["_prepare_demo_schemas"]()
        principal = self.w.current_user.me.return_value
        principal.id, principal.user_name = "123", "demo@example.com"
        self.output = f"catalog.{self.names[0]}.customer_sales"
        self.seed_input = f"catalog.{self.names[0]}.standalone_gold_transactions"
        self.pipeline_id = str(uuid4())
        self.job_id = "456"
        self.tables = {}

        def table_get(fqn):
            if fqn not in self.tables:
                raise NotFound(fqn)
            return self.tables[fqn]

        def job_get(job_id):
            if str(job_id) != self.job_id or self.job is None:
                raise NotFound(str(job_id))
            return self.job

        self.w.tables.get.side_effect = table_get
        self.w.jobs.get.side_effect = job_get
        self.spark.sql.side_effect = self._stage14_sql
        self.job = None
        self.bundle_states = []
        self.interrupt_deploy = interrupt_deploy
        self.omit_job_from_state = False
        self.omit_pipeline_from_state = False
        self.w.jobs.list.side_effect = lambda **_: [self.job] if self.job else []
        self.w.pipelines.list_pipelines.side_effect = lambda **_: list(self.pipelines.values())
        self.w.jobs.delete.side_effect = lambda _: setattr(self, "job", None)
        self.w.pipelines.delete.side_effect = lambda pid, *, cascade: self.pipelines.pop(pid)
        self.fail_destroy = fail_destroy
        self.env["_install_standalone_gold_cli"] = Mock(return_value="cli")
        self.env["_verify_standalone_gold"] = Mock()
        self.cli = Mock(side_effect=self._stage14_cli)
        self.env["_standalone_gold_bundle_command"] = self.cli
        self.stage_record = Path(self.env["_standalone_gold_record_path"]())
        self.receipt = Path(str(self.stage_record) + ".cleanup")
        self.env["_run_standalone_gold"]()

    def _stage14_sql(self, sql, *, args=None):
        if args is not None:
            return Mock(**{"collect.return_value": []})
        if sql.startswith(f"CREATE TABLE IF NOT EXISTS {self.seed_input}"):
            record = json.loads(Path(self.env["_standalone_gold_record_path"]()).read_text())
            self.tables[self.seed_input] = TableInfo(
                full_name=self.seed_input, table_type=TableType.MANAGED,
                properties={self.env["STANDALONE_GOLD_OWNER_KEY"]: record["owner"]},
            )
        elif sql.startswith("DROP MATERIALIZED VIEW"):
            self.tables.pop(sql.split("EXISTS ", 1)[1].replace("`", ""))
        return Mock()

    def _stage14_cli(self, cli, bundle, action, *args, **kwargs):
        config = yaml.safe_load((bundle / "databricks.yml").read_text())
        resources = yaml.safe_load((bundle / "resources/sdp_meta_pipelines.yml").read_text())["resources"]
        pipeline = resources["pipelines"]["gold"]
        job = resources["jobs"]["pipelines"]
        name = config["bundle"]["name"]
        owner_key = self.env["STANDALONE_GOLD_OWNER_KEY"]
        token = pipeline["configuration"][owner_key]
        self.bundle_states.append((action, bundle, config["workspace"]["root_path"], token))
        pipeline_name, job_name = f"[dev demo] {name} - gold", f"[dev demo] {name} - pipelines"
        if action == "deploy":
            record = json.loads(Path(self.env["_standalone_gold_record_path"]()).read_text())
            self.assertEqual(record["owner"], token)
            self.assertIs(pipeline["cascade_on_destroy"], False)
            self.pipelines[self.pipeline_id] = SimpleNamespace(
                pipeline_id=self.pipeline_id, name=pipeline_name,
                spec=SimpleNamespace(catalog="catalog", schema=self.names[0], target=None,
                                     configuration=pipeline["configuration"]),
            )
            if self.interrupt_deploy:
                raise RuntimeError("interrupted deploy after creating pipeline")
            self.job = SimpleNamespace(
                job_id=int(self.job_id), settings=SimpleNamespace(name=job_name, tags=job["tags"]),
            )
        elif action == "run":
            self.tables[self.output] = TableInfo(
                full_name=self.output, table_type=TableType.MATERIALIZED_VIEW,
                table_id=str(uuid4()), pipeline_id=self.pipeline_id,
            )
        elif action == "summary":
            self.assertEqual(args, ("--force-pull", "--output", "json"))
            self.assertEqual(kwargs, {"capture": True})
            state_pipeline, state_job = {"name": pipeline_name}, {"name": job_name}
            if self.pipeline_id in self.pipelines and not self.omit_pipeline_from_state:
                state_pipeline["id"] = self.pipeline_id
            if self.job is not None and not self.omit_job_from_state:
                state_job["id"] = self.job_id
            return json.dumps({"resources": {
                "pipelines": {"gold": state_pipeline},
                "jobs": {"pipelines": state_job},
            }})
        elif action == "destroy":
            if not self.omit_job_from_state:
                self.job = None
            if self.fail_destroy:
                raise RuntimeError("interrupted after deleting job")
            if not self.omit_pipeline_from_state:
                self.pipelines.pop(self.pipeline_id, None)
            if self.output in self.tables:
                self.tables[self.output].pipeline_id = None

    def test_stage14_deferred_cleanup_reconstructs_bundle_and_drops_config_last(self):
        self._stage14()
        self.assertEqual([action for action, *_ in self.bundle_states], ["validate", "deploy", "run"])
        self.assertFalse(self.bundle_states[0][1].exists())
        self.assertTrue(self.stage_record.exists())
        seed = self.spark.sql.call_args.args[0]
        self.assertIn(f"CREATE TABLE IF NOT EXISTS catalog.{self.names[0]}.standalone_gold_transactions", seed)
        self.assertIn("(1, 'C001'), (2, 'C001'), (3, 'C002'), (4, 'C003')", seed)
        self.env["_verify_standalone_gold"].assert_called_once_with(self.output)
        self.env["_cleanup_demo_resources"]()
        self.assertIsNone(self.job)
        self.assertNotIn(self.pipeline_id, self.pipelines)
        self.assertEqual([action for action, *_ in self.bundle_states][-2:], ["summary", "destroy"])
        self.assertNotEqual(self.bundle_states[0][1], self.bundle_states[-1][1])
        self.assertEqual(self.bundle_states[0][2:], self.bundle_states[-1][2:])
        self.spark.sql.assert_any_call(
            f"DROP MATERIALIZED VIEW IF EXISTS `catalog`.`{self.names[0]}`.`customer_sales`"
        )
        self.w.schemas.delete.assert_called_with(f"catalog.{self.names[0]}", force=True)

    def test_stage14_partial_destroy_preserves_schemas_and_retries(self):
        self._stage14()
        self.fail_destroy = True
        with (
            redirect_stdout(StringIO()) as output,
            self.assertRaisesRegex(RuntimeError, "interrupted after deleting job"),
        ):
            self.env["_cleanup_demo_resources"]()
        self.assertNotIn("Cleanup complete", output.getvalue())
        self.assertIsNone(self.job)
        self.assertIn(self.pipeline_id, self.pipelines)
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(self.stage_record.exists())
        receipt = self.receipt.read_text()
        self.fail_destroy = False
        self.env["_cleanup_demo_resources"]()
        self.assertNotIn(self.pipeline_id, self.pipelines)
        self.w.schemas.delete.assert_called_with(f"catalog.{self.names[0]}", force=True)
        self.assertEqual(self.receipt.read_text(), receipt)

    def test_stage14_ownership_conflicts_fail_closed(self):
        self._stage14()
        self.job.settings.tags = {}
        with self.assertRaisesRegex(RuntimeError, "does not match the ownership record"):
            self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.bundle_states[-1][0], "summary")
        self.w.schemas.delete.assert_not_called()
        self.assertFalse(self.receipt.exists())
        self.w.current_user.me.return_value.id = "789"
        self.cli.reset_mock()
        with self.assertRaisesRegex(RuntimeError, "does not match this run and identity"):
            self.env["_cleanup_demo_resources"]()
        self.cli.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(self.stage_record.exists())

    def test_stage14_interrupted_deploy_can_be_cleaned_up(self):
        with self.assertRaisesRegex(RuntimeError, "interrupted deploy"):
            self._stage14(interrupt_deploy=True)
        self.assertTrue(self.stage_record.exists())
        self.assertIn(self.pipeline_id, self.pipelines)
        self.env["_cleanup_demo_resources"]()
        self.assertNotIn(self.pipeline_id, self.pipelines)
        self.w.schemas.delete.assert_called_with(f"catalog.{self.names[0]}", force=True)

    def test_stage14_reports_cleanup_failure_without_losing_original_deploy_error(self):
        with self.assertRaisesRegex(RuntimeError, "cleanup failed.*interrupted after deleting job") as exc:
            self._stage14(interrupt_deploy=True, cleanup=True, fail_destroy=True)
        self.assertIn("interrupted deploy", str(exc.exception.__cause__))
        self.assertTrue(self.stage_record.exists())
        self.assertTrue(self.receipt.exists())
        self.w.schemas.delete.assert_not_called()
        self.fail_destroy = False
        self.env["_cleanup_demo_resources"]()
        self.assertNotIn(self.pipeline_id, self.pipelines)

    def test_stage14_cleanup_recovers_owned_resources_missing_from_bundle_state(self):
        self._stage14()
        self.omit_job_from_state = True
        self.omit_pipeline_from_state = True
        self.env["_cleanup_demo_resources"]()
        self.w.jobs.delete.assert_called_once_with(int(self.job_id))
        self.w.pipelines.delete.assert_called_once_with(self.pipeline_id, cascade=False)
        self.assertIsNone(self.job)
        self.assertNotIn(self.pipeline_id, self.pipelines)

    def test_stage14_cleanup_refuses_unowned_job_missing_from_bundle_state(self):
        self._stage14()
        self.omit_job_from_state = True
        self.job.settings.tags = {}
        with self.assertRaisesRegex(RuntimeError, "job does not match the ownership record"):
            self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.bundle_states[-1][0], "summary")
        self.w.jobs.delete.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(self.stage_record.exists())

    def test_gold_disabled_preserves_existing_stage14_resources(self):
        self._stage14()
        self.env["gold_enabled"] = False
        self.cli.reset_mock()
        with self.assertRaisesRegex(RuntimeError, "gold_enabled=false.*standalone Gold ownership"):
            self.env["_cleanup_demo_resources"]()
        self.cli.assert_not_called()
        self.w.pipelines.delete.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(self.stage_record.exists())

    def test_gold_disabled_can_clean_a_run_without_gold(self):
        self.env["_prepare_demo_schemas"]()
        self.env["gold_enabled"] = False
        self.env["_cleanup_demo_resources"]()
        self.env["_cleanup_standalone_gold"].assert_not_called()
        self.gold_cleanup.assert_not_called()
        self.w.schemas.delete.assert_called_with(f"catalog.{self.names[0]}", force=True)

    def test_stage14_legacy_fixture_blocks_cleanup(self):
        self._stage14()
        self.stage_record.unlink()
        self.tables.pop(self.output)
        self.cli.reset_mock()
        with self.assertRaisesRegex(RuntimeError, "Unrecorded standalone Gold resources"):
            self.env["_cleanup_demo_resources"]()
        self.cli.assert_not_called()
        self.w.schemas.delete.assert_not_called()

    def test_stage14_replaced_input_blocks_bundle_and_schema_cleanup(self):
        self._stage14()
        self.tables[self.seed_input].properties = {}
        self.cli.reset_mock()
        with self.assertRaisesRegex(RuntimeError, "input .* does not match"):
            self.env["_cleanup_demo_resources"]()
        self.cli.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(self.stage_record.exists())

    def _get_schema(self, full_name):
        if full_name not in self.schemas:
            raise NotFound(full_name)
        return SimpleNamespace(schema_id=self.schemas[full_name])

    def _create_schema(self, *, name, catalog_name):
        full_name = f"{catalog_name}.{name}"
        if full_name in self.schemas:
            raise ResourceAlreadyExists(full_name)
        self.schemas[full_name] = self.schema_ids[name]
        return self._get_schema(full_name)

    def _create_pipeline(self, *, name, catalog, configuration, schema=None, target=None, **_):
        pid = str(uuid4())
        self.pipelines[pid] = SimpleNamespace(
            pipeline_id=pid,
            name=name,
            spec=SimpleNamespace(catalog=catalog, schema=schema, target=target, configuration=configuration),
        )
        return SimpleNamespace(pipeline_id=pid)

    def _get_pipeline(self, pid):
        if pid not in self.pipelines:
            raise NotFound(pid)
        return self.pipelines[pid]

    def _pipeline_record_file(self, role):
        return self.record_file.parent / self.env["NON_GOLD_PIPELINE_FILES"][role]

    def _create_owned_pipeline(self, role):
        return self.env["_get_or_create_non_gold_pipeline"](role, "/runner", {"layer": "bronze"})

    def test_retail_gold_run_does_not_adopt_or_drop_retail_runs_gold(self):
        self.schemas["catalog.retail_gold"] = str(uuid4())
        with self.assertRaisesRegex(RuntimeError, "already exists without a demo ownership record"):
            self.env["_prepare_demo_schemas"]()
        with self.assertRaisesRegex(RuntimeError, "no schema ownership record"):
            self.env["_cleanup_demo_resources"]()
        self.assertFalse(self.record_file.exists())
        self.w.schemas.create.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.w.pipelines.list_pipelines.assert_not_called()
        self.w.workspace.delete.assert_not_called()
        self.gold_cleanup.assert_not_called()
        self.spark.sql.assert_not_called()

    def test_existing_output_schema_is_not_adopted(self):
        self.schemas["catalog.retail_gold_bronze"] = str(uuid4())
        with self.assertRaisesRegex(RuntimeError, "catalog.retail_gold_bronze already exists"):
            self.env["_prepare_demo_schemas"]()
        self.w.schemas.create.assert_not_called()
        self.assertFalse(self.record_file.exists())

    def test_create_conflict_cannot_publish_ownership(self):
        def create_after_collision(*, name, catalog_name):
            if name == self.names[1]:
                self.schemas[f"{catalog_name}.{name}"] = str(uuid4())
            return self._create_schema(name=name, catalog_name=catalog_name)

        self.w.schemas.create.side_effect = create_after_collision
        with self.assertRaisesRegex(RuntimeError, "already exists"):
            self.env["_prepare_demo_schemas"]()
        with self.assertRaisesRegex(RuntimeError, "no schema ownership record"):
            self.env["_cleanup_demo_resources"]()
        self.assertFalse(self.record_file.exists())
        self.spark.sql.assert_not_called()
        self.w.schemas.delete.assert_not_called()

    def test_fresh_setup_records_ids_and_rerun_does_not_create(self):
        self.env["_prepare_demo_schemas"]()
        record = json.loads(self.record_file.read_text())
        self.assertEqual(record["schemas"], self.schema_ids)
        self.env["_prepare_demo_schemas"]()
        self.assertEqual(self.w.schemas.create.call_args_list, [
            call(name=name, catalog_name="catalog") for name in self.names
        ])
        self.spark.sql.assert_called_once_with("CREATE VOLUME catalog.retail_gold.config")

    def test_cleanup_rejects_replaced_config_or_output_schema(self):
        self.env["_prepare_demo_schemas"]()
        for name in self.names:
            with self.subTest(name=name):
                fqn = f"catalog.{name}"
                self.schemas[fqn] = str(uuid4())
                with self.assertRaisesRegex(RuntimeError, "does not match"):
                    self.env["_prepare_demo_schemas"]()
                with self.assertRaisesRegex(RuntimeError, "does not match"):
                    self.env["_cleanup_demo_resources"]()
                self.schemas[fqn] = self.schema_ids[name]
        self.assertTrue(self.record_file.exists())
        self.w.schemas.delete.assert_not_called()
        self.gold_cleanup.assert_not_called()

    def test_cleanup_rejects_invalid_records_before_accessing_resources(self):
        self.env["_prepare_demo_schemas"]()
        valid_record = json.loads(self.record_file.read_text())
        self.w.reset_mock()
        for content in (
            "legacy",
            json.dumps({**valid_record, "run": "catalog.retail"}),
            json.dumps({**valid_record, "workspace": "https://elsewhere.example"}),
            json.dumps({**valid_record, "schemas": {"retail_gold": self.schema_ids["retail_gold"]}}),
        ):
            with self.subTest(content=content):
                self.record_file.write_text(content)
                with self.assertRaisesRegex(RuntimeError, "demo schema ownership record"):
                    self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.w.mock_calls, [])
        self.gold_cleanup.assert_not_called()

    def test_owned_schema_cleanup_skips_missing_output_and_drops_config_last(self):
        self.env["_prepare_demo_schemas"]()
        del self.schemas["catalog.retail_gold_bronze"]
        self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.w.schemas.delete.call_args_list, [
            call("catalog.retail_gold_silver", force=True),
            call("catalog.retail_gold_pipeline_default", force=True),
            call("catalog.retail_gold", force=True),
        ])

    def test_cleanup_rejects_missing_config_even_with_record(self):
        self.env["_prepare_demo_schemas"]()
        del self.schemas["catalog.retail_gold"]
        with self.assertRaisesRegex(RuntimeError, "config schema is missing"):
            self.env["_cleanup_demo_resources"]()
        self.w.schemas.delete.assert_not_called()
        self.gold_cleanup.assert_not_called()

    def test_cleanup_rechecks_id_after_pipeline_cleanup_and_preserves_record(self):
        self.env["_prepare_demo_schemas"]()
        pid = self._create_owned_pipeline("main")

        def replace_bronze(*, pipeline_id):
            self.assertEqual(pipeline_id, pid)
            self.schemas["catalog.retail_gold_bronze"] = str(uuid4())

        self.w.pipelines.delete.side_effect = replace_bronze
        with self.assertRaisesRegex(RuntimeError, "could not drop schema catalog.retail_gold_bronze"):
            self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.w.schemas.delete.call_args_list, [
            call("catalog.retail_gold_silver", force=True),
            call("catalog.retail_gold_pipeline_default", force=True),
        ])
        self.assertTrue(self.record_file.exists())

    def test_cleanup_preserves_config_when_gold_ownership_needs_review(self):
        self.env["_prepare_demo_schemas"]()
        self.gold_cleanup.return_value = False
        with redirect_stdout(StringIO()) as output, self.assertRaisesRegex(RuntimeError, "integrated Gold cleanup"):
            self.env["_cleanup_demo_resources"]()
        self.assertNotIn("Cleanup complete", output.getvalue())
        self.assertTrue(self.record_file.exists())
        self.w.schemas.delete.assert_not_called()
        self.w.workspace.delete.assert_not_called()

    def test_integrated_gold_error_reaches_notebook_boundary_with_cause(self):
        self.env["_prepare_demo_schemas"]()
        self.gold_cleanup.side_effect = PermissionError("could not delete owned Gold output")
        with self.assertRaisesRegex(RuntimeError, "integrated Gold cleanup.*owned Gold output") as exc:
            self.env["_cleanup_demo_resources"]()
        self.assertIsInstance(exc.exception.__cause__, PermissionError)
        self.gold_cleanup.assert_called_once_with(raise_on_error=True)
        self.assertTrue(self.record_file.exists())
        self.w.schemas.delete.assert_not_called()

    def test_runner_delete_failure_fails_cleanup_and_preserves_receipts_for_retry(self):
        self.env["_prepare_demo_schemas"]()
        self.w.workspace.get_status.return_value.object_id = 123
        path = self.env["_get_or_create_demo_runner"]("main", "runner").removeprefix("/Workspace")

        def delete(actual_path, *, recursive):
            self.assertEqual(actual_path, path)
            self.assertFalse(recursive)
            raise PermissionError("runner delete denied")

        self.w.workspace.delete.side_effect = delete
        with redirect_stdout(StringIO()) as output, self.assertRaisesRegex(RuntimeError, "runner delete denied"):
            self.env["_cleanup_demo_resources"]()
        self.assertNotIn("Cleanup complete", output.getvalue())
        self.assertTrue(self.record_file.exists())
        self.assertNotIn(call("catalog.retail_gold", force=True), self.w.schemas.delete.call_args_list)

        self.w.workspace.delete.side_effect = NotFound("already gone")
        self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.w.schemas.delete.call_args_list[-1], call("catalog.retail_gold", force=True))

    def test_runner_paths_are_scoped_and_cleanup_verifies_workspace_ids(self):
        self.env["_prepare_demo_schemas"]()
        self.w.workspace.get_status.return_value.object_id = 123
        create = self.env["_get_or_create_demo_runner"]
        runner = create("main", "runner")
        self.assertIn(self.schema_ids[self.names[0]], runner)
        _, other_path = self.env["_demo_runner_paths"]("main", str(uuid4()))
        self.assertNotEqual(runner, f"/Workspace{other_path}")
        self.assertEqual(create("main", "runner"), runner)
        self.assertNotEqual(create("snapshot", "runner"), runner)
        self.assertEqual(self.w.workspace.upload.call_count, 2)
        self.assertFalse(self.w.workspace.upload.call_args.kwargs["overwrite"])
        self.w.workspace.get_status.return_value.object_id = 456
        with self.assertRaisesRegex(RuntimeError, "does not match the recorded workspace object ID"):
            self.env["_cleanup_demo_resources"]()
        self.w.workspace.delete.assert_not_called()
        self.assertTrue(self.record_file.exists())

    def test_all_five_pipelines_are_created_verified_reused_and_deleted_by_id(self):
        self.env["_prepare_demo_schemas"]()
        pipeline_ids = []
        for role in self.env["NON_GOLD_PIPELINE_FILES"]:
            with self.subTest(role=role):
                context = self.env["_non_gold_pipeline_context"](role, self.schema_ids[self.names[0]])
                unowned = self._create_pipeline(
                    name=context["name"], catalog="catalog", schema=self.names[1], configuration={}
                ).pipeline_id
                pid = self._create_owned_pipeline(role)
                self.assertNotEqual(pid, unowned)
                pipeline_ids.append(pid)
                record = json.loads(self._pipeline_record_file(role).read_text())
                self.assertEqual(record, {**context, "pipeline_id": pid, "owner": record["owner"]})
                self.assertEqual(self._create_owned_pipeline(role), pid)
                self.assertEqual(self.env["_get_owned_non_gold_pipeline_id"](role), pid)
        self.assertEqual(self.w.pipelines.create.call_count, 5)
        self.assertEqual(len(set(pipeline_ids)), 5)
        self.assertEqual(len({p.name for p in self.pipelines.values()}), 5)
        self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.w.pipelines.delete.call_args_list, [
            call(pipeline_id=pid) for pid in pipeline_ids
        ])
        self.assertEqual(len(self.pipelines), 5)  # Only the unowned, same-name pipelines remain.
        self.w.pipelines.list_pipelines.assert_not_called()

    def test_no_pipeline_record_means_no_pipeline_lookup_or_delete(self):
        self.env["_prepare_demo_schemas"]()
        self.env["_cleanup_demo_resources"]()
        self.assertEqual(self.w.pipelines.mock_calls, [])

    def test_pipeline_names_do_not_collide_across_roles_runs_or_catalogs(self):
        context = self.env["_non_gold_pipeline_context"]
        snapshot = context("snapshot", self.schema_ids[self.names[0]])
        self.env["uc_schema_name"] = f"snapshot_{self.names[0]}"
        main = context("main", str(uuid4()))
        self.env["uc_catalog_name"] = "other_catalog"
        other_catalog_main = context("main", str(uuid4()))
        self.assertEqual(len({record["name"] for record in (snapshot, main, other_catalog_main)}), 3)

    def test_legacy_or_wrong_scope_record_blocks_reuse_and_cleanup(self):
        self.env["_prepare_demo_schemas"]()
        pid = self._create_owned_pipeline("main")
        record_path = self._pipeline_record_file("main")
        record = json.loads(record_path.read_text())
        self.w.pipelines.reset_mock()
        for content in (
            pid,
            *(json.dumps({**record, field: value}) for field, value in {
                "workspace": "https://other.example",
                "run": "catalog.other",
                "role": "snapshot",
                "config_schema_id": str(uuid4()),
                "target": "other_catalog.retail_gold_bronze",
            }.items()),
        ):
            with self.subTest(content=content):
                record_path.write_text(content)
                with self.assertRaisesRegex(RuntimeError, "Unverified main pipeline ownership"):
                    self._create_owned_pipeline("main")
                with self.assertRaisesRegex(RuntimeError, "Unverified main pipeline ownership"):
                    self.env["_cleanup_demo_resources"]()
                self.assertEqual(record_path.read_text(), content)
        self.assertEqual(self.w.pipelines.mock_calls, [])
        self.w.schemas.delete.assert_not_called()
        self.w.workspace.delete.assert_not_called()
        self.gold_cleanup.assert_not_called()

    def test_remote_id_name_catalog_target_or_token_mismatch_blocks_use_and_delete(self):
        self.env["_prepare_demo_schemas"]()
        pid = self._create_owned_pipeline("snapshot")
        pipeline = self.pipelines[pid]
        for obj, attr, incorrect in (
            (pipeline, "pipeline_id", str(uuid4())),
            (pipeline, "name", "sdp_meta_demo.main.catalog.retail_gold"),
            (pipeline.spec, "catalog", "other_catalog"),
            (pipeline.spec, "schema", "other_schema"),
            (pipeline.spec, "configuration", {}),
        ):
            with self.subTest(attr=attr):
                original = getattr(obj, attr)
                setattr(obj, attr, incorrect)
                with self.assertRaisesRegex(RuntimeError, "does not match"):
                    self.env["_get_owned_non_gold_pipeline_id"]("snapshot")
                with self.assertRaisesRegex(RuntimeError, "does not match"):
                    self._create_owned_pipeline("snapshot")
                with self.assertRaisesRegex(RuntimeError, "does not match"):
                    self.env["_cleanup_demo_resources"]()
                setattr(obj, attr, original)
        self.w.pipelines.delete.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(self._pipeline_record_file("snapshot").exists())

    def test_pending_creation_prevents_recreate_and_preserves_evidence(self):
        self.env["_prepare_demo_schemas"]()
        self.w.pipelines.create.side_effect = TimeoutError("ambiguous create")
        with self.assertRaises(TimeoutError):
            self._create_owned_pipeline("sink")
        path = self._pipeline_record_file("sink")
        pending = path.with_suffix(".txt.pending")
        self.assertFalse(path.exists())
        self.assertEqual(json.loads(pending.read_text())["role"], "sink")
        with self.assertRaisesRegex(RuntimeError, "Incomplete sink pipeline creation"):
            self._create_owned_pipeline("sink")
        with self.assertRaisesRegex(RuntimeError, "Incomplete sink pipeline creation"):
            self.env["_cleanup_demo_resources"]()
        self.w.pipelines.create.assert_called_once()
        self.w.pipelines.get.assert_not_called()
        self.w.pipelines.delete.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(pending.exists())

    def test_legacy_target_fallback_is_verified(self):
        self.env["_prepare_demo_schemas"]()

        def create(**kwargs):
            if "schema" in kwargs:
                raise BadRequest("schema is unsupported")
            return self._create_pipeline(**kwargs)

        self.w.pipelines.create.side_effect = create
        pid = self._create_owned_pipeline("msc")
        self.assertEqual(self.pipelines[pid].spec.target, self.names[1])
        self.assertEqual(self._create_owned_pipeline("msc"), pid)
        self.assertEqual(self.w.pipelines.create.call_count, 2)

    def test_delete_failure_keeps_records_and_retry_tolerates_missing_pipeline(self):
        self.env["_prepare_demo_schemas"]()
        msc = self._create_owned_pipeline("msc")
        evolved = self._create_owned_pipeline("schema_evolution")

        def delete(*, pipeline_id):
            if pipeline_id == evolved:
                raise PermissionError("test delete failure")
            self.pipelines.pop(pipeline_id)

        self.w.pipelines.delete.side_effect = delete
        with self.assertRaisesRegex(RuntimeError, "test delete failure"):
            self.env["_cleanup_demo_resources"]()
        self.assertNotIn(msc, self.pipelines)
        self.assertIn(evolved, self.pipelines)
        self.w.schemas.delete.assert_not_called()
        for role in ("msc", "schema_evolution"):
            self.assertTrue(self._pipeline_record_file(role).exists())
        with self.assertRaisesRegex(RuntimeError, "No verified msc pipeline"):
            self._create_owned_pipeline("msc")

        self.w.pipelines.delete.reset_mock()
        self.w.pipelines.delete.side_effect = lambda *, pipeline_id: self.pipelines.pop(pipeline_id)
        self.env["_cleanup_demo_resources"]()
        self.w.pipelines.delete.assert_called_once_with(pipeline_id=evolved)
        self.assertEqual(self.w.schemas.delete.call_args_list[-1], call("catalog.retail_gold", force=True))

    def test_lookup_failure_keeps_records_without_delete(self):
        self.env["_prepare_demo_schemas"]()
        pid = self._create_owned_pipeline("main")
        self.w.pipelines.get.side_effect = PermissionError("test lookup failure")
        with self.assertRaisesRegex(RuntimeError, "test lookup failure"):
            self.env["_cleanup_demo_resources"]()
        self.w.pipelines.delete.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.assertEqual(json.loads(self._pipeline_record_file("main").read_text())["pipeline_id"], pid)


class GoldOnlyCleanupTests(TestCase):
    class NotebookExit(Exception):
        pass

    def setUp(self):
        from demo.launch_interactive_demo import _upload_gold_only_notebook

        ws = Mock()
        _upload_gold_only_notebook(ws, "/Users/demo/SDP_META_GOLD_ONLY_DEMO")
        self.shared_source = ws.workspace.upload.call_args_list[0].kwargs["content"]
        self.cells = GOLD_ONLY_NOTEBOOK.read_text().split("# COMMAND ----------")
        self.w = Mock()
        self.w.config.host = "https://demo.example/"
        self.w.current_user.me.return_value = SimpleNamespace(id="123", user_name="demo@example.com")
        self.w.workspace.upload.side_effect = self._upload
        self.w.workspace.download.side_effect = self._download
        self.w.workspace.delete.side_effect = self._delete_file
        self.w.schemas.create.side_effect = self._create
        self.w.schemas.get.side_effect = self._get_schema
        self.w.schemas.delete.side_effect = self._delete_schema
        self.w.tables.get.side_effect = self._get_table
        self.w.tables.delete.side_effect = self._delete_table
        self.w.pipelines.get.side_effect = self._get_pipeline
        self.w.pipelines.delete.side_effect = lambda _pid, *, cascade: setattr(self, "pipeline", None)
        self.w.pipelines.list_pipelines.side_effect = lambda **_: [self.pipeline] if self.pipeline else []
        self.w.jobs.get.side_effect = self._get_job
        self.w.jobs.list.side_effect = lambda **_: [self.job] if self.job else []
        self.files = {}
        self.tables = {}
        self.schema = None
        self.pipeline = None
        self.job = None
        self.pipeline_id = str(uuid4())
        self.omit_pipeline_from_state = False
        self.actions = []
        self.state_roots = []
        self.fail_action = None
        self.fail_destroy = False
        self.extra_schema_objects = False
        self.ns = "catalog.demo_gold"
        self.output = f"{self.ns}.customer_sales"
        self.input = f"{self.ns}.standalone_gold_transactions"
        self.dbutils = Mock()
        self.dbutils.notebook.exit.side_effect = self.NotebookExit
        self.params = {"cleanup": "true", "cleanup_only": "false", "uc_catalog_name": "catalog",
                       "uc_schema_name": "demo_gold"}
        self.dbutils.widgets.get.side_effect = self.params.__getitem__
        self.spark = Mock()
        self.spark.sql.side_effect = self._sql
        self.result = [("C001", 2), ("C002", 1), ("C003", 1)]
        self.env = self._session()

    def _session(self):
        env = {"dbutils": self.dbutils, "spark": self.spark, "display": Mock(), "displayHTML": Mock()}
        exec(compile(self.shared_source, "_standalone_gold_helpers", "exec"), env)
        env.update(_install_standalone_gold_cli=Mock(return_value="cli"), _standalone_gold_bundle_command=self._cli)
        return env

    def _cell(self, marker):
        cell = next(cell for cell in self.cells if marker in cell)
        with patch("databricks.sdk.WorkspaceClient", return_value=self.w):
            exec(compile(cell, str(GOLD_ONLY_NOTEBOOK), "exec"), self.env)

    def _start(self):
        self._cell("def _create_gold_only_run")
        self._cell('show_artifact("gold/specs/customer_sales.yml")')
        self.addCleanup(self.env["artifacts"].cleanup)
        self._cell('show_artifact("gold/models/customer_sales.sql")')

    def _retry(self):
        self.params["cleanup_only"] = "true"
        self.env = self._session()
        with self.assertRaises(self.NotebookExit):
            self._cell("def _create_gold_only_run")

    def _upload(self, path, content, *, format, overwrite):
        from databricks.sdk.service.workspace import ImportFormat

        self.assertEqual(format, ImportFormat.RAW)
        self.assertFalse(overwrite)
        self.assertNotIn(path, self.files)
        self.files[path] = content

    def _download(self, path, *, format):
        from databricks.sdk.service.workspace import ExportFormat

        self.assertEqual(format, ExportFormat.AUTO)
        if path not in self.files:
            raise NotFound(path)
        return BytesIO(self.files[path])

    def _delete_file(self, path):
        if path not in self.files:
            raise NotFound(path)
        del self.files[path]

    def _create(self, **_):
        if self.schema:
            raise AlreadyExists(self.ns)
        self.schema = SimpleNamespace(schema_id=str(uuid4()))
        return self.schema

    def _get_schema(self, name):
        if not self.schema:
            raise NotFound(name)
        return self.schema

    def _delete_schema(self, name, *, force):
        self.assertFalse(force)
        if self.extra_schema_objects:
            raise PermissionError("schema contains unrelated objects")
        self.assertFalse(self.tables)
        self.schema = None

    def _get_table(self, name):
        if name not in self.tables:
            raise NotFound(name)
        return self.tables[name]

    def _delete_table(self, name):
        del self.tables[name]

    def _get_pipeline(self, pid):
        if not self.pipeline:
            raise NotFound(pid)
        return self.pipeline

    def _get_job(self, jid):
        if not self.job:
            raise NotFound(str(jid))
        return self.job

    def _sql(self, sql, *, args=None):
        if args is not None:
            return Mock(**{"collect.return_value": []})
        if sql.startswith("CREATE TABLE"):
            record = json.loads(self.files[self.env["evidence"]])
            self.tables[self.input] = TableInfo(
                full_name=self.input, table_type=TableType.MANAGED,
                properties={self.env["STANDALONE_GOLD_OWNER_KEY"]: record["owner"]},
            )
        elif sql.startswith("DROP MATERIALIZED VIEW"):
            del self.tables[self.output]
        result = Mock()
        result.limit.return_value.collect.return_value = self.result
        return result

    def _cli(self, cli, bundle, action, *args, **kwargs):
        self.actions.append(action)
        config = yaml.safe_load((bundle / "databricks.yml").read_text())
        resources = yaml.safe_load((bundle / "resources/sdp_meta_pipelines.yml").read_text())["resources"]
        name = config["bundle"]["name"]
        self.state_roots.append(config["workspace"]["root_path"])
        pipeline_name, job_name = f"[dev demo] {name} - gold", f"[dev demo] {name} - pipelines"
        if action == "deploy":
            record = json.loads(self.files[self.env["evidence"]])
            self.assertTrue(any(path.endswith(".deploy.json") for path in self.files))
            pipeline = resources["pipelines"]["gold"]
            self.assertIs(pipeline["cascade_on_destroy"], False)
            self.assertIn(record["owner"], name)
            self.pipeline = SimpleNamespace(
                pipeline_id=self.pipeline_id, name=pipeline_name,
                spec=SimpleNamespace(catalog="catalog", schema="demo_gold", configuration=pipeline["configuration"]),
            )
            if self.fail_action != action:
                self.job = SimpleNamespace(
                    job_id=456, settings=SimpleNamespace(name=job_name, tags=resources["jobs"]["pipelines"]["tags"]),
                )
        if action == "run":
            self.tables[self.output] = TableInfo(
                full_name=self.output, table_type=TableType.MATERIALIZED_VIEW,
                table_id=str(uuid4()), pipeline_id=self.pipeline_id,
            )
        if action == "summary":
            pipeline, job = {"name": pipeline_name}, {"name": job_name}
            if self.pipeline and not self.omit_pipeline_from_state:
                pipeline["id"] = self.pipeline_id
            if self.job:
                job["id"] = "456"
            return json.dumps({"resources": {"pipelines": {"gold": pipeline}, "jobs": {"pipelines": job}}})
        if action == "destroy":
            self.assertIs(resources["pipelines"]["gold"]["cascade_on_destroy"], False)
            self.assertTrue(any(path.endswith(".cleanup.json") for path in self.files))
            self.job = None
            if self.fail_destroy:
                raise RuntimeError("destroy interrupted")
            if not self.omit_pipeline_from_state:
                self.pipeline = None
                if self.output in self.tables:
                    self.tables[self.output].pipeline_id = None
        if action == self.fail_action:
            raise RuntimeError(f"{action} interrupted")

    def test_interrupted_deploy_is_cleaned_even_without_final_cell(self):
        self.fail_action = "deploy"
        self._start()
        with self.assertRaisesRegex(RuntimeError, "deploy interrupted"):
            self._cell('("deploy", ("--auto-approve",))')
        self.assertFalse(self.env["root"].exists())
        self.assertEqual(self.actions, ["validate", "deploy", "summary", "destroy"])
        self.assertIsNone(self.schema)
        self.assertIsNone(self.pipeline)
        self.assertFalse(self.files)

    def test_interrupted_deploy_without_state_uses_receipt_on_cleanup_retry(self):
        self.fail_action = "deploy"
        self.omit_pipeline_from_state = True
        self.w.pipelines.delete.side_effect = PermissionError("pipeline delete denied")
        self._start()
        with self.assertRaisesRegex(RuntimeError, "cleanup failed.*pipeline delete denied"):
            self._cell('("deploy", ("--auto-approve",))')
        self.assertIsNotNone(self.pipeline)
        receipt = next(json.loads(data) for name, data in self.files.items() if name.endswith(".cleanup.json"))
        self.assertEqual(receipt["pipeline_id"], self.pipeline_id)

        self.w.pipelines.list_pipelines.side_effect = None
        self.w.pipelines.list_pipelines.return_value = []
        self.w.pipelines.delete.side_effect = lambda _pid, *, cascade: setattr(self, "pipeline", None)
        self._retry()
        self.w.pipelines.delete.assert_called_with(self.pipeline_id, cascade=False)
        self.assertIsNone(self.pipeline)
        self.assertIsNone(self.schema)
        self.assertFalse(self.files)

    def test_failed_refresh_and_partial_destroy_retry_from_clean_session(self):
        self.fail_action = "run"
        self.fail_destroy = True
        self._start()
        with self.assertRaisesRegex(RuntimeError, "cleanup failed.*destroy interrupted") as exc:
            self._cell('("deploy", ("--auto-approve",))')
        self.assertIn("run interrupted", str(exc.exception.__cause__))
        self.assertIsNone(self.job)
        self.assertIsNotNone(self.pipeline)
        self.assertIsNotNone(self.schema)
        self.assertIn(self.input, self.tables)
        self.assertEqual(len(self.files), 3)

        self.fail_destroy = False
        self._retry()
        self.assertEqual(self.actions, ["validate", "deploy", "run", "summary", "destroy", "summary", "destroy"])
        self.assertEqual(len(set(self.state_roots)), 1)
        self.w.schemas.create.assert_called_once()
        self.assertFalse(self.tables)
        self.assertFalse(self.files)

    def test_failed_exact_verification_attempts_requested_cleanup(self):
        self.result = [("C001", 99)]
        self._start()
        self._cell('("deploy", ("--auto-approve",))')
        with self.assertRaisesRegex(AssertionError, "expected .* found"):
            self._cell("_verify_standalone_gold(output_table)")
        self.assertFalse(self.env["root"].exists())
        self.assertEqual(self.actions[-2:], ["summary", "destroy"])
        self.assertFalse(self.files)

    def test_failed_bundle_preparation_releases_artifacts(self):
        self._cell("def _create_gold_only_run")
        self.env["_prepare_standalone_gold_bundle"] = Mock(side_effect=RuntimeError("prepare interrupted"))
        with self.assertRaisesRegex(RuntimeError, "prepare interrupted"):
            self._cell('show_artifact("gold/specs/customer_sales.yml")')
        self.assertFalse(self.env["root"].exists())
        self.assertIsNone(self.schema)

    def test_existing_or_replaced_schema_is_never_adopted(self):
        self.schema = SimpleNamespace(schema_id=str(uuid4()))
        with self.assertRaises(AlreadyExists):
            self._cell("def _create_gold_only_run")
        self.assertFalse(self.files)
        self.assertFalse(self.tables)

        self.schema = None
        self._start()
        self._cell('("deploy", ("--auto-approve",))')
        self.schema = SimpleNamespace(schema_id=str(uuid4()))
        with self.assertRaisesRegex(RuntimeError, "changed schema"):
            self._retry()
        self.assertEqual(self.actions, ["validate", "deploy", "run"])
        self.w.schemas.delete.assert_not_called()
        self.assertIn(self.input, self.tables)
        self.assertTrue(self.files)

    def test_unrelated_objects_block_schema_deletion_and_can_be_retried(self):
        self._start()
        self._cell('("deploy", ("--auto-approve",))')
        self.extra_schema_objects = True
        with self.assertRaisesRegex(RuntimeError, "cleanup failed.*schema contains unrelated objects"):
            self._cell("with artifacts:")
        self.assertFalse(self.env["root"].exists())
        self.assertIsNotNone(self.schema)
        self.assertEqual(len(self.files), 3)
        self.extra_schema_objects = False
        self._retry()
        self.assertIsNone(self.schema)
        self.assertFalse(self.files)

    def test_cleanup_false_preserves_failed_deployment_for_explicit_cleanup(self):
        self.params["cleanup"] = "false"
        self.fail_action = "run"
        self._start()
        with self.assertRaisesRegex(RuntimeError, "run interrupted"):
            self._cell('("deploy", ("--auto-approve",))')
        self.assertFalse(self.env["root"].exists())
        self.assertEqual(self.actions, ["validate", "deploy", "run"])
        self.assertEqual(len(self.files), 2)
        self.assertIsNotNone(self.pipeline)
        self._retry()
        self.assertEqual(self.actions[-2:], ["summary", "destroy"])
        self.assertFalse(self.files)

    def test_successful_run_releases_artifacts_without_destroying_retained_bundle(self):
        self.params["cleanup"] = "false"
        self._start()
        self._cell('("deploy", ("--auto-approve",))')
        self._cell("_verify_standalone_gold(output_table)")
        self.assertTrue(self.env["root"].exists())
        self._cell("with artifacts:")
        self.assertFalse(self.env["root"].exists())
        self.assertIsNotNone(self.pipeline)
        self.assertIn(self.output, self.tables)

    def test_invalid_deploy_marker_cannot_be_treated_as_no_bundle(self):
        self._start()
        self._cell('("deploy", ("--auto-approve",))')
        marker = next(path for path in self.files if path.endswith(".deploy.json"))
        self.files[marker] = b"null"
        with self.assertRaisesRegex(RuntimeError, "Invalid Gold-only recovery evidence"):
            self._retry()
        self.assertEqual(self.actions, ["validate", "deploy", "run"])
        self.assertIn(self.input, self.tables)
        self.w.schemas.delete.assert_not_called()


class InteractiveGoldOwnershipTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.record_file = Path(tmp.name) / "gold_pipeline_id.txt"
        self.owner = str(uuid4())
        self.pid = str(uuid4())
        self.schema_id = str(uuid4())
        self.w = Mock()
        self.w.config.host = "https://demo.example/"
        self.w.tables.get.side_effect = NotFound("missing table")
        self.w.current_user.me.return_value.user_name = "demo@example.com"
        self.create = Mock(return_value=SimpleNamespace(pipeline_id=self.pid))
        self.env = {
            "w": self.w,
            "spark": Mock(),
            "os": os,
            "json": json,
            "UUID": UUID,
            "uuid4": uuid4,
            "AlreadyExists": AlreadyExists,
            "BadRequest": BadRequest,
            "ResourceAlreadyExists": ResourceAlreadyExists,
            "NotFound": NotFound,
            "gold_enabled": True,
            "gold_pipeline_id_file": self.record_file,
            "gold_pipeline_name": "sdp_meta_demo_gold_run",
            "uc_catalog_name": "catalog",
            "uc_schema_name": "run",
            "gold_schema": "run_gold",
            "silver_schema": "run_silver",
            "create_pipeline": self.create,
            "FileLibrary": Mock(),
            "PipelineLibrary": Mock(),
            "ImportFormat": SimpleNamespace(RAW="RAW"),
            "git_branch": "test-branch",
        }
        _load_ownership_helpers(self.env)
        self.w.schemas.get.return_value.schema_id = self.schema_id
        self.w.pipelines.get.return_value = SimpleNamespace(
            pipeline_id=self.pid,
            name="sdp_meta_demo_gold_run",
            spec=SimpleNamespace(
                catalog="catalog", schema="run_gold", target=None,
                configuration={self.env["GOLD_OWNER_KEY"]: self.owner},
            ),
        )

    def _record(self, **overrides):
        record = {
            "workspace": "https://demo.example",
            "target": "catalog.run_gold",
            "owner": self.owner,
            "schema_id": self.schema_id,
            "pipeline_id": self.pid,
            "fallback_files": {},
        }
        record.update(overrides)
        self.record_file.write_text(json.dumps(record))

    def test_reuses_only_verified_existing_id_without_resolving_models(self):
        self._record()
        self.assertEqual(self.env["_get_or_create_gold_pipeline"](), self.pid)
        self.w.pipelines.get.assert_called_once_with(self.pid)
        self.w.pipelines.list_pipelines.assert_not_called()
        self.w.current_user.me.assert_not_called()
        self.create.assert_not_called()

    def test_unowned_same_name_pipeline_is_not_inspected_or_reused(self):
        self.w.schemas.create.return_value.schema_id = self.schema_id
        self.env["_resolve_gold_model_paths"] = Mock(return_value=["/Workspace/co-located.sql"])
        self.assertEqual(self.env["_get_or_create_gold_pipeline"](), self.pid)
        self.w.pipelines.list_pipelines.assert_not_called()
        self.w.pipelines.get.assert_not_called()
        record = json.loads(self.record_file.read_text())
        self.assertEqual(record["pipeline_id"], self.pid)
        self.assertEqual(record["schema_id"], self.schema_id)
        self.assertEqual(
            self.create.call_args.kwargs["configuration"][self.env["GOLD_OWNER_KEY"]],
            record["owner"],
        )

    def test_interrupted_integrated_gold_create_reconciles_using_persisted_intent(self):
        self.w.schemas.create.return_value.schema_id = self.schema_id
        self.env["_resolve_gold_model_paths"] = Mock(return_value=["/Workspace/co-located.sql"])
        pipeline = self.w.pipelines.get.return_value
        self.w.pipelines.list_pipelines.return_value = []

        def create_then_timeout(_workspace, **kwargs):
            pending = json.loads(self.record_file.read_text())
            self.assertTrue(pending["pipeline_create_pending"])
            self.assertNotIn("pipeline_id", pending)
            pipeline.spec.configuration = kwargs["configuration"]
            raise TimeoutError("lost create response")

        self.create.side_effect = create_then_timeout
        with self.assertRaisesRegex(TimeoutError, "lost create response"):
            self.env["_get_or_create_gold_pipeline"]()
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.w.schemas.delete.assert_not_called()
        self.w.pipelines.delete.assert_not_called()
        unrelated_id = str(uuid4())
        unrelated = SimpleNamespace(
            name=pipeline.name, pipeline_id=unrelated_id,
            spec=SimpleNamespace(catalog="catalog", schema="run_gold", configuration={}),
        )
        self.w.pipelines.get.side_effect = lambda pid: {unrelated_id: unrelated, self.pid: pipeline}[pid]
        self.w.pipelines.list_pipelines.return_value = [unrelated, pipeline]
        self.assertTrue(self.env["_cleanup_gold_resources"]())
        self.create.assert_called_once()
        self.w.pipelines.delete.assert_called_once_with(pipeline_id=self.pid, cascade=False)
        record = json.loads(self.record_file.read_text())
        self.assertNotIn("pipeline_create_pending", record)
        self.assertEqual(record["pipeline_id"], self.pid)

    def test_preexisting_unowned_schema_is_not_adopted_or_dropped(self):
        self.w.schemas.create.side_effect = AlreadyExists("test")
        with self.assertRaisesRegex(RuntimeError, "already exists without a verified"):
            self.env["_get_or_create_gold_pipeline"]()
        self.assertTrue(self.env["_cleanup_gold_resources"]())
        self.w.schemas.delete.assert_not_called()
        self.w.workspace.delete.assert_not_called()
        self.w.pipelines.delete.assert_not_called()
        self.create.assert_not_called()

    def test_legacy_or_malformed_record_never_triggers_a_lookup_or_delete(self):
        for contents in (self.pid, '{"pipeline_id": "unexpected"}'):
            with self.subTest(contents=contents):
                self.record_file.write_text(contents)
                with self.assertRaisesRegex(RuntimeError, "Unverified Gold ownership"):
                    self.env["_get_or_create_gold_pipeline"]()
                self.assertFalse(self.env["_cleanup_gold_resources"]())
                self.assertEqual(self.record_file.read_text(), contents)
        self.assertEqual(self.w.mock_calls, [])

    def test_mismatched_target_or_token_blocks_reuse_and_cleanup(self):
        self._record()
        spec = self.w.pipelines.get.return_value.spec
        for field, value in (("schema", "other"), ("configuration", {})):
            with self.subTest(field=field):
                original = getattr(spec, field)
                setattr(spec, field, value)
                with self.assertRaisesRegex(RuntimeError, "does not match"):
                    self.env["_get_or_create_gold_pipeline"]()
                self.assertFalse(self.env["_cleanup_gold_resources"]())
                setattr(spec, field, original)
        self.w.pipelines.delete.assert_not_called()
        self.w.schemas.delete.assert_not_called()
        self.w.workspace.delete.assert_not_called()

    def test_cleanup_without_record_does_not_contact_workspace(self):
        self.assertTrue(self.env["_cleanup_gold_resources"]())
        self.assertEqual(self.w.mock_calls, [])

    def test_disabled_gold_never_deletes_and_preserves_record(self):
        self.env["gold_enabled"] = False
        self._record()
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.assertTrue(self.record_file.exists())
        self.assertEqual(self.w.mock_calls, [])

    def test_cleanup_only_deletes_verified_files_and_never_forces_schema_drop(self):
        root = f"/Users/demo@example.com/.sdp_meta_demo/run/gold/{self.owner}"
        self._record(fallback_root=root, fallback_files={"customer_360.sql": 101})
        self.w.workspace.get_status.return_value.object_id = 101
        self.assertTrue(self.env["_cleanup_gold_resources"]())
        self.w.pipelines.delete.assert_called_once_with(pipeline_id=self.pid, cascade=False)
        self.w.workspace.delete.assert_called_once_with(f"{root}/customer_360.sql", recursive=False)
        self.w.schemas.delete.assert_called_once_with("catalog.run_gold", force=False)

    def test_cleanup_refuses_replaced_schema_or_fallback_file(self):
        root = f"/Users/demo@example.com/.sdp_meta_demo/run/gold/{self.owner}"
        self._record(fallback_root=root, fallback_files={"customer_360.sql": 101})
        self.w.schemas.get.return_value.schema_id = str(uuid4())
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.w.schemas.get.return_value.schema_id = self.schema_id
        self.w.workspace.get_status.return_value.object_id = 102
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.w.pipelines.delete.assert_not_called()
        self.w.workspace.delete.assert_not_called()
        self.w.schemas.delete.assert_not_called()

    def test_nonempty_gold_schema_is_preserved_without_force_retry(self):
        self._record()
        self.w.schemas.delete.side_effect = RuntimeError("schema is not empty")
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.assertTrue(self.record_file.exists())
        self.w.schemas.delete.assert_called_once_with("catalog.run_gold", force=False)

    def test_retained_gold_views_are_removed_but_unrelated_objects_are_not_touched(self):
        self._record()
        names = ("high_value_customers", "customer_360", "product_performance", "store_performance")
        views = {
            f"catalog.run_gold.{name}": TableInfo(
                full_name=f"catalog.run_gold.{name}", table_type=TableType.MATERIALIZED_VIEW,
                table_id=str(uuid4()), properties={"pipelines.pipelineId": self.pid},
            ) for name in names
        }
        unrelated = "catalog.run_gold.keep_me"
        views[unrelated] = TableInfo(full_name=unrelated, table_type=TableType.MANAGED)

        def drop_view(sql, *, args=None):
            if args is not None:
                return Mock(**{"collect.return_value": []})
            views.pop(sql.split("EXISTS ", 1)[1].replace("`", ""))
            return Mock()

        self.w.tables.get.side_effect = lambda fqn: views.get(fqn) or self._missing_table(fqn)
        self.env["spark"].sql.side_effect = drop_view
        self.w.schemas.delete.side_effect = RuntimeError("schema is not empty")
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.assertEqual(list(views), [unrelated])
        self.assertEqual([entry for entry in self.env["spark"].sql.call_args_list if not entry.kwargs], [
            call(f"DROP MATERIALIZED VIEW IF EXISTS `catalog`.`run_gold`.`{name}`") for name in names
        ])
        self.w.pipelines.delete.assert_called_once_with(pipeline_id=self.pid, cascade=False)
        self.w.schemas.delete.assert_called_once_with("catalog.run_gold", force=False)
        self.assertTrue(self.record_file.exists())

    @staticmethod
    def _missing_table(fqn):
        raise NotFound(fqn)

    def test_same_name_gold_replacement_is_never_deleted(self):
        self._record()
        fqn = "catalog.run_gold.customer_360"
        table = TableInfo(
            full_name=fqn, table_type=TableType.MATERIALIZED_VIEW,
            table_id=str(uuid4()), pipeline_id=str(uuid4()),
        )
        self.w.tables.get.side_effect = lambda name: table if name == fqn else self._missing_table(name)
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.w.pipelines.delete.assert_not_called()
        self.env["spark"].sql.assert_not_called()
        self.w.schemas.delete.assert_not_called()

    def test_remaining_view_can_be_cleaned_on_retry_after_pipeline_is_gone(self):
        self._record()
        self.w.pipelines.get.side_effect = NotFound("missing pipeline")
        fqn = "catalog.run_gold.customer_360"
        table = TableInfo(
            full_name=fqn, table_type=TableType.MATERIALIZED_VIEW,
            table_id=str(uuid4()), pipeline_id=self.pid,
        )
        self.w.tables.get.side_effect = lambda name: table if name == fqn else self._missing_table(name)
        self.env["spark"].sql.return_value.collect.return_value = []
        self.assertTrue(self.env["_cleanup_gold_resources"]())
        self.w.pipelines.delete.assert_not_called()
        self.env["spark"].sql.assert_any_call("DROP MATERIALIZED VIEW IF EXISTS `catalog`.`run_gold`.`customer_360`")
        self.w.schemas.delete.assert_called_once_with("catalog.run_gold", force=False)

    def test_retry_uses_the_saved_table_id_if_detaching_clears_pipeline_metadata(self):
        self._record()
        fqn = "catalog.run_gold.customer_360"
        table = TableInfo(
            full_name=fqn, table_type=TableType.MATERIALIZED_VIEW,
            table_id=str(uuid4()), pipeline_id=self.pid,
        )
        self.w.tables.get.side_effect = lambda name: table if name == fqn else self._missing_table(name)

        def detach(**_):
            table.pipeline_id = None
            self.w.pipelines.get.side_effect = NotFound("missing pipeline")

        self.w.pipelines.delete.side_effect = detach
        self.env["spark"].sql.side_effect = [
            RuntimeError("temporary error"), Mock(), Mock(**{"collect.return_value": []}),
        ]
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.assertEqual(json.loads(self.record_file.read_text())["outputs"], {"customer_360": table.table_id})
        self.w.schemas.delete.assert_not_called()
        self.assertTrue(self.env["_cleanup_gold_resources"]())
        self.w.pipelines.delete.assert_called_once()
        self.w.schemas.delete.assert_called_once_with("catalog.run_gold", force=False)

    def test_materialization_cleanup_drops_only_exact_pipeline_and_model_matches(self):
        prefix = f"__materialization_mat_{self.pid.replace('-', '_')}_"
        backing = f"{prefix}customer_360_1"
        query = Mock(**{"collect.return_value": [
            (backing,),
            (f"{prefix}customer_360_bad_suffix",),
            (f"{prefix}another_model_1",),
            (f"__materialization_mat_{str(uuid4()).replace('-', '_')}_customer_360_1",),
        ]})
        sql = self.env["spark"].sql
        sql.side_effect = [query, Mock()]
        self.env["_drop_gold_materializations"]("catalog.run_gold", self.pid, ("customer_360",))
        self.assertEqual(sql.call_args_list[0].kwargs["args"], {"schema": "run_gold", "prefix": prefix})
        self.assertEqual(sql.call_args_list[1:], [call(f"DROP TABLE IF EXISTS `catalog`.`run_gold`.`{backing}`")])

    def test_gold_cleanup_rechecks_schema_id_before_drop(self):
        self._record()
        self.w.schemas.get.side_effect = [
            SimpleNamespace(schema_id=self.schema_id),
            SimpleNamespace(schema_id=str(uuid4())),
        ]
        self.assertFalse(self.env["_cleanup_gold_resources"]())
        self.assertTrue(self.record_file.exists())
        self.w.schemas.delete.assert_not_called()

    def test_workspace_fallback_is_unique_non_overwriting_and_recorded(self):
        context = Mock()
        context.notebookPath.return_value.get.return_value = "/Users/demo/Standalone"
        dbutils = Mock()
        dbutils.notebook.entry_point.getDbutils.return_value.notebook.return_value.getContext.return_value = context
        self.env["dbutils"] = dbutils
        self.env["requests"] = Mock()
        self.env["requests"].get.return_value.content = b"-- SQL"
        self.w.workspace.get_status.side_effect = [
            SimpleNamespace(object_id=object_id) for object_id in range(101, 105)
        ]
        self._record()
        record = self.env["_read_gold_record"]()
        root = f"/Users/demo@example.com/.sdp_meta_demo/run/gold/{self.owner}"
        expected_names = self.env["GOLD_MODEL_NAMES"]
        self.assertEqual(
            self.env["_resolve_gold_model_paths"](record),
            [f"/Workspace{root}/{name}" for name in expected_names],
        )
        self.w.workspace.mkdirs.assert_called_once_with(root)
        uploads = self.w.workspace.upload.call_args_list
        self.assertEqual([call.kwargs["path"] for call in uploads], [
            f"{root}/{name}" for name in expected_names
        ])
        self.assertTrue(all(call.kwargs["overwrite"] is False for call in uploads))
        self.assertEqual(self.env["_read_gold_record"]()["fallback_files"], {
            name: object_id for name, object_id in zip(expected_names, range(101, 105))
        })

    def test_missing_pipeline_is_never_replaced_on_rerun(self):
        self._record()
        self.w.pipelines.get.side_effect = NotFound("test")
        with self.assertRaisesRegex(RuntimeError, "no longer matches a complete run"):
            self.env["_get_or_create_gold_pipeline"]()
        self.create.assert_not_called()
        self.assertTrue(self.env["_cleanup_gold_resources"]())
        self.w.pipelines.delete.assert_not_called()
