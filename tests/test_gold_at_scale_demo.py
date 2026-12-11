"""Offline tests of the generated Jobs DAG and at-scale data contract."""

import importlib.util
import re
import shutil
import sqlite3
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
DEMO = ROOT / "demo"
WHEEL = "/Volumes/sdp_meta/gold_preview_wheel_stage/wheels/databricks_labs_sdp_meta-0.2.0-py3-none-any.whl"
DATA = "/Volumes/main/gold_scale/demo_files/gold_at_scale_data"


def _load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


launcher = _load_module("at_scale_dab_launcher", DEMO / "launch_dab_template_demo.py")
notebook = _load_module("gold_at_scale_notebook", DEMO / "dab_template_demo" / "gold_at_scale.py")


def _args(out_dir):
    return [
        "--scenario", "gold_at_scale", "--uc-catalog-name", "main", "--uc-schema", "gold_scale",
        "--out-dir", str(out_dir), "--transaction-rows", "1003", "--fixture-partitions", "3",
        "--staged-wheel", WHEEL,
    ]


@pytest.mark.skipif(not shutil.which("databricks"), reason="requires Databricks CLI to render the real template")
@pytest.mark.usefixtures("offline_bundle_cli_auth")
def test_offline_cli_renders_real_job(tmp_path):
    result = subprocess.run(
        [sys.executable, str(DEMO / "launch_dab_template_demo.py"), *_args(tmp_path)],
        cwd=ROOT, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "sdp-meta sanity checks: OK" in result.stdout
    bundle = tmp_path / "dab_demo_gold_at_scale"
    resources = yaml.safe_load((bundle / "resources" / "sdp_meta_pipelines.yml").read_text())["resources"]
    assert set(resources["pipelines"]) == {"bronze_silver", "gold"}
    assert resources["pipelines"]["bronze_silver"]["configuration"]["layer"] == "bronze_silver"
    gold_pipeline = resources["pipelines"]["gold"]
    assert gold_pipeline["libraries"] == [{"glob": {"include": "../${var.gold_models_path}/**"}}]
    assert "sdp_meta_dependency" not in gold_pipeline["configuration"]
    job = resources["jobs"]["pipelines"]
    assert job["max_concurrent_runs"] == 1
    seed, bronze_silver, gold, verify = job["tasks"]
    assert [task["task_key"] for task in job["tasks"]] == [
        "generate_inputs", "bronze_silver", "gold", "verify_outputs",
    ]
    assert "depends_on" not in seed
    assert seed["notebook_task"]["base_parameters"] == {
        "action": "generate", "data_path": DATA, "output_partitions": "3", "transaction_rows": "1003",
    }
    for task, dependency in ((bronze_silver, seed), (gold, bronze_silver), (verify, gold)):
        assert task["depends_on"] == [{"task_key": dependency["task_key"]}]
    for task in (bronze_silver, gold):
        assert task["pipeline_task"] == {
            "pipeline_id": "${resources.pipelines." + task["task_key"] + ".id}", "full_refresh": True,
        }
    assert verify["notebook_task"]["base_parameters"]["gold"] == "main.gold_scale_gold"
    assert verify["notebook_task"]["base_parameters"]["transaction_rows"] == "1003"
    assert (bundle / "notebooks" / "gold_at_scale.py").read_text().startswith("# Databricks notebook source\n")
    assert len(list((bundle / "gold" / "models").glob("*.sql"))) == 4
    flows = yaml.safe_load((bundle / "conf" / "onboarding.yml").read_text())
    assert {flow["bronze_table"] for flow in flows} == set(notebook.TABLE_KEYS)
    for flow in flows:
        assert flow["source_details"]["source_path_dev"] == f"{DATA}/{flow['bronze_table']}/"
        assert flow["bronze_reader_options"]["cloudFiles.format"] == "parquet"


@pytest.mark.skipif(not shutil.which("databricks"), reason="requires Databricks CLI to render the real template")
@pytest.mark.usefixtures("offline_bundle_cli_auth")
def test_offline_cli_isolates_bundles_under_same_requested_schema(tmp_path):
    observed_schemas = set()
    observed_data_paths = set()
    for flags in ([], ["--bundle-name-suffix", "blue"], ["--bundle-name-suffix", "blue_bronze"],
                  ["--unique-bundle-name"]):
        out_dir = tmp_path / str(len(observed_data_paths))
        result = subprocess.run(
            [sys.executable, str(DEMO / "launch_dab_template_demo.py"), *_args(out_dir), *flags],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
        assert result.returncode == 0, (result.stdout, result.stderr)
        bundle, = out_dir.iterdir()
        variables = yaml.safe_load((bundle / "resources" / "variables.yml").read_text())["variables"]
        spec_schema = variables["sdp_meta_schema"]["default"]
        targets = {layer: variables[f"{layer}_target_schema"]["default"] for layer in ("bronze", "silver", "gold")}
        schemas = {spec_schema, *targets.values()}
        assert len(schemas) == 4
        assert observed_schemas.isdisjoint(schemas)
        observed_schemas.update(schemas)
        resources = yaml.safe_load((bundle / "resources" / "sdp_meta_pipelines.yml").read_text())["resources"]
        seed, _, _, verify = resources["jobs"]["pipelines"]["tasks"]
        data_path = seed["notebook_task"]["base_parameters"]["data_path"]
        assert data_path == f"/Volumes/main/{spec_schema}/demo_files/gold_at_scale_data"
        assert data_path not in observed_data_paths
        observed_data_paths.add(data_path)
        for layer, schema in targets.items():
            assert verify["notebook_task"]["base_parameters"][layer] == f"main.{schema}"
        flows = yaml.safe_load((bundle / "conf" / "onboarding.yml").read_text())
        assert len(flows) == len(notebook.TABLE_KEYS)
        for flow in flows:
            assert flow["source_details"]["source_path_dev"] == f"{data_path}/{flow['bronze_table']}/"
            for layer in ("bronze", "silver"):
                assert flow[f"{layer}_database_dev"] == f"main.{targets[layer]}"


def test_named_deployment_schemas_are_stable_and_fit_uc_identifier_limit():
    scenario = launcher.SCENARIOS["gold_at_scale"]
    bundle_name = f"{launcher._GOLD_AT_SCALE_BUNDLE}_blue"
    base = "x" * 255
    schemas = launcher._resolve_demo_schemas(scenario, base, bundle_name=bundle_name)
    assert schemas == launcher._resolve_demo_schemas(scenario, base.upper(), bundle_name=bundle_name)
    for schema in schemas.values():
        launcher.validate_uc_identifier(schema)
    other = launcher._resolve_demo_schemas(scenario, f"{base[:-1]}y", bundle_name=bundle_name)
    assert set(schemas.values()).isdisjoint(other.values())
    defaults = launcher._resolve_demo_schemas(scenario, None)
    assert defaults["sdp_meta_schema"] == scenario.default_sdp_meta_schema
    isolated = launcher._resolve_demo_schemas(scenario, None, bundle_name=bundle_name)
    assert set(defaults.values()).isdisjoint(isolated.values())


@pytest.mark.parametrize("suffix", [None, "isolated"])
@pytest.mark.parametrize("reuse_wheel", [True, False])
def test_live_cli_wires_isolated_volume_for_wheel_and_deploy(tmp_path, monkeypatch, suffix, reuse_wheel):
    flags = ["--bundle-name-suffix", suffix] if suffix else []
    args = _args(tmp_path) if reuse_wheel else [*_args(tmp_path)[:-2], "--apply-prepare-wheel"]
    monkeypatch.setattr(sys, "argv", ["launcher", *args, "--profile", "fevm", "--apply-deploy", *flags])
    stages = [
        "stage_bundle_init", "_install_gold_demo_models", "_wire_gold_at_scale_job",
        "stage_prepare_wheel", "_set_dependency_default", "_ensure_at_scale_volume",
        "stage_add_flow", "stage_add_independent_pipeline", "stage_assert_duplicate_pipeline_rejected",
        "stage_recipe", "stage_assert_customized_bundle_validation", "stage_validate", "stage_deploy_and_run",
    ]
    mocks = {stage: Mock() for stage in stages}
    for stage, mock in mocks.items():
        monkeypatch.setattr(launcher, stage, mock)
    bundle_name = launcher._GOLD_AT_SCALE_BUNDLE + (f"_{suffix}" if suffix else "")
    bundle_dir = tmp_path / bundle_name
    mocks["stage_bundle_init"].return_value = bundle_dir
    assert launcher.main() == 0
    schemas = launcher._resolve_demo_schemas(launcher.SCENARIOS["gold_at_scale"], "gold_scale", bundle_name=bundle_name)
    target_schema = schemas["sdp_meta_schema"]
    assert (target_schema != "gold_scale") is bool(suffix)
    data_path = f"/Volumes/main/{target_schema}/demo_files/gold_at_scale_data"
    if reuse_wheel:
        mocks["stage_prepare_wheel"].assert_not_called()
        mocks["_set_dependency_default"].assert_called_once_with(bundle_dir, WHEEL)
        mocks["_ensure_at_scale_volume"].assert_called_once_with(
            "main", target_schema, "demo_files", "fevm", create_if_missing=True,
        )
    else:
        prepare = mocks["stage_prepare_wheel"].call_args.kwargs
        assert prepare["apply"]
        assert prepare["uc_schema"] == target_schema
        assert prepare["uc_volume"] == "demo_files"
        mocks["_ensure_at_scale_volume"].assert_not_called()
    assert mocks["stage_add_flow"].call_args.kwargs["demo_data_volume_path"] == data_path
    mocks["stage_validate"].assert_called_once_with(bundle_dir, "fevm", apply_databricks_validate=True)
    mocks["stage_deploy_and_run"].assert_called_once_with(
        bundle_dir, "fevm", uc_catalog="main", uc_schema=target_schema, uc_volume="demo_files",
        generated_data_path=data_path,
    )


def test_at_scale_live_requires_wheel_before_scaffold(tmp_path, monkeypatch, capsys):
    args = _args(tmp_path)[:-2]
    monkeypatch.setattr(sys, "argv", ["launcher", *args, "--apply-deploy"])
    with pytest.raises(SystemExit) as exc:
        launcher.main()
    assert exc.value.code == 2
    assert "requires --staged-wheel or --apply-prepare-wheel" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("schema", ["gold_scale", "gold_scale__scale_f00d"])
def test_staging_uses_requested_schema_and_keeps_only_registered_future_sources(tmp_path, schema):
    volume_path = f"/Volumes/main/{schema}/demo_files"
    data_path = f"{volume_path}/gold_at_scale_data"
    (tmp_path / "conf").mkdir()
    (tmp_path / "conf" / "onboarding.yml").write_text(yaml.safe_dump([
        {"source_details": {"source_path_dev": f"{data_path}/{path}/"}}
        for path in ("transactions", "unknown")
    ]))
    ws = Mock()
    with patch("databricks.sdk.WorkspaceClient", return_value=ws), patch.object(
        launcher, "_uc_volume_path_exists", return_value=False,
    ) as exists:
        conf_path = launcher._stage_conf_to_uc_volume(
            tmp_path, "main", schema, "demo_files", None, generated_data_path=data_path,
        )
    exists.assert_called_once_with(ws, f"{data_path}/unknown")
    upload = ws.files.upload.call_args.kwargs
    assert conf_path == f"{volume_path}/conf"
    assert upload["file_path"] == f"{conf_path}/onboarding.yml"
    assert yaml.safe_load(upload["contents"].getvalue()) == [
        {"source_details": {"source_path_dev": f"{data_path}/transactions/"}}
    ]


def test_onboarding_uses_staged_conf_without_extra_wheel_entrypoint(tmp_path):
    path = tmp_path / "onboarding.yml"
    path.write_text(yaml.safe_dump({"resources": {"jobs": {"onboarding": {"tasks": [
        {"task_key": "stage_conf"},
        {"task_key": "onboard_dataflowspecs", "depends_on": [{"task_key": "stage_conf"}],
         "python_wheel_task": {"named_parameters": {"onboarding_file_path": "old"}}},
    ]}}}}))
    launcher._set_onboarding_file_path(path, "/pre-staged/onboarding.yml", already_staged=True)
    task, = yaml.safe_load(path.read_text())["resources"]["jobs"]["onboarding"]["tasks"]
    assert task["task_key"] == "onboard_dataflowspecs"
    assert not task["depends_on"]
    assert task["python_wheel_task"]["named_parameters"]["onboarding_file_path"] == "/pre-staged/onboarding.yml"


def test_deploy_runs_onboarding_then_submits_the_workflow_once(tmp_path, monkeypatch):
    schema = "gold_scale__scale_f00d"
    volume = f"/Volumes/main/{schema}/demo_files"
    data_path = f"{volume}/gold_at_scale_data"
    resources = tmp_path / "resources"
    resources.mkdir()
    onboarding = resources / "sdp_meta_onboarding_job.yml"
    onboarding.write_text(yaml.safe_dump({"resources": {"jobs": {"onboarding": {"tasks": [
        {"task_key": "onboard_dataflowspecs", "python_wheel_task": {"named_parameters": {}}},
    ]}}}}))
    for name in ("_ensure_target_schemas", "_prune_dangling_conf_paths"):
        monkeypatch.setattr(launcher, name, Mock())
    monkeypatch.setattr(launcher, "_resolve_onboarding_file_name", Mock(return_value="onboarding.yml"))
    stage_conf = Mock(return_value=f"{volume}/conf")
    monkeypatch.setattr(launcher, "_stage_conf_to_uc_volume", stage_conf)
    monkeypatch.setattr(launcher.shutil, "which", Mock(return_value="/fake/databricks"))
    run = Mock(return_value=Mock(returncode=0, stderr=""))
    monkeypatch.setattr(launcher.subprocess, "run", run)
    launcher.stage_deploy_and_run(
        tmp_path, "fevm", uc_catalog="main", uc_schema=schema, uc_volume="demo_files",
        generated_data_path=data_path,
    )
    assert [call.args[0][3:] for call in run.call_args_list] == [
        ["bundle", "deploy", "--target", "dev"],
        ["bundle", "run", "onboarding", "--target", "dev"],
        ["bundle", "run", "pipelines", "--target", "dev"],
    ]
    stage_conf.assert_called_once_with(tmp_path, "main", schema, "demo_files", "fevm", generated_data_path=data_path)
    task, = yaml.safe_load(onboarding.read_text())["resources"]["jobs"]["onboarding"]["tasks"]
    assert task["python_wheel_task"]["named_parameters"]["onboarding_file_path"] == f"{volume}/conf/onboarding.yml"


def _sqlite_sql(query):
    # Translate only Spark's range generator and DATE literal; actual fixture,
    # model SELECT and verification logic execute as SQL.
    return re.sub(r"\bDATE '([^']+)'", r"'\1'", re.sub(
        r"\brange\((\d+)\)", r"(SELECT id FROM fixture_ids WHERE id < \1)", query,
    ))


@pytest.mark.parametrize("rows", [1, 1003])
def test_fixture_and_verification_agree_with_real_model_queries(rows):
    db = sqlite3.connect(":memory:")
    try:
        db.create_function("concat", -1, lambda *args: "".join(map(str, args)))
        db.create_function("date_add", 2, lambda day, offset: str(date.fromisoformat(day) + timedelta(days=offset)))
        for schema in ("bronze", "silver", "gold"):
            db.execute(f"ATTACH DATABASE ':memory:' AS {schema}")
        db.execute("CREATE TABLE fixture_ids (id INTEGER PRIMARY KEY)")
        db.executemany("INSERT INTO fixture_ids VALUES (?)", ((i,) for i in range(rows)))
        for table, query in notebook.fixture_queries(rows).items():
            db.execute(f"CREATE TABLE bronze.{table} AS {_sqlite_sql(query)}")
            db.execute(f"CREATE TABLE silver.{table} AS SELECT * FROM bronze.{table}")
        for model in ("customer_360", "high_value_customers", "product_performance", "store_performance"):
            text = (DEMO / "gold" / "models" / f"{model}.sql").read_text()
            text = text.replace("${silver_catalog}.${silver_schema}", "silver")
            parts = text.split(f"CREATE OR REFRESH MATERIALIZED VIEW {model}", maxsplit=1)
            if "CREATE TEMPORARY VIEW" in parts[0]:
                db.executescript(parts[0])
            select = re.split(r"\bAS\s+SELECT\b", parts[1], maxsplit=1)[1]
            db.execute(f"CREATE TABLE gold.{model} AS SELECT {select}")
        checks = notebook.verification_checks("bronze", "silver", "gold", rows)
        assert len(checks) == 14
        for name, (query, expected) in checks.items():
            assert db.execute(_sqlite_sql(query)).fetchone()[0] == expected, name
        db.execute("UPDATE gold.product_performance SET transaction_count = 0 WHERE product_id = 0")
        query, _ = checks["product_performance transaction buckets"]
        assert db.execute(_sqlite_sql(query)).fetchone()[0] == 1
        spark = Mock()
        spark.sql.side_effect = lambda query: Mock(first=lambda: db.execute(_sqlite_sql(query)).fetchone())
        with pytest.raises(AssertionError, match="product_performance transaction buckets"):
            notebook.verify(spark, "bronze", "silver", "gold", rows)
    finally:
        db.close()
