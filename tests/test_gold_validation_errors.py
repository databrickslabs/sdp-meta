"""Regression tests for invalid Gold models, workflows, and local bundle inputs."""

import errno

import pytest
import yaml

from databricks.labs.sdp_meta import bundle, cli
from databricks.labs.sdp_meta.gold_bundle import init_gold_bundle
from databricks.labs.sdp_meta.gold_bundle_config import load_gold_bundle_config, parse_bundle_yaml, patch_bundle_yaml
from databricks.labs.sdp_meta.gold_model_spec import (
    gold_delivery_errors,
    init_gold_model_spec,
    load_gold_model_spec,
)
from databricks.labs.sdp_meta.gold_sync import gold_sync_filter, gold_sync_rules


@pytest.mark.parametrize(("changes", "message"), [
    ({"version": True}, "version must be 1"),
    ({"inputs": {}}, "at least one input"),
    ({"inputs": {"Orders": {"silver_table": "orders"}, "orders": {"silver_table": "orders"}}},
     "Duplicate input alias"),
    ({"inputs": {"orders": {"table": "orders"}}}, "must declare one of"),
    ({"inputs": {"orders": []}}, "input orders must be a mapping"),
    ({"output": {"type": "streaming_table", "grain": ["id"]}}, "materialized_view outputs only"),
    ({"output": {"type": "materialized_view", "grain": []}}, "non-empty list"),
    ({"output": {"type": "materialized_view", "grain": ["id", "ID"]}}, "duplicate columns"),
    ({"output": {"type": "materialized_view", "grain": ["id"], "columns": {"id": None}}},
     "column names to SQL types"),
    ({"output": {"type": "materialized_view", "grain": ["id"], "columns": {"other": "BIGINT"}}},
     "every grain column"),
    ({"tests": {}}, "tests must be a list"),
    ({"tests": [{"positive": ["id"]}]}, "v1 tests support"),
    ({"tests": [{"not_null": ["other"]}],
      "output": {"type": "materialized_view", "grain": ["id"], "columns": {"id": "BIGINT"}}},
     "undeclared output columns"),
    ({"extra": True}, "unknown"),
])
def test_model_contract_rejects_malformed_documents(tmp_path, changes, message):
    spec_path = init_gold_model_spec(
        tmp_path, name="sales", grain=["id"], silver_inputs=["orders"], mode="bring_your_own",
    )
    spec = yaml.safe_load(spec_path.read_text())
    spec.update(changes)
    spec_path.write_text(yaml.safe_dump(spec))
    with pytest.raises(ValueError, match=message):
        load_gold_model_spec(spec_path, tmp_path)


def test_model_contract_requires_string_yaml_keys(tmp_path):
    spec = tmp_path / "model.yml"
    spec.write_text("? [version, name]\n: invalid\n")
    with pytest.raises(yaml.YAMLError, match="expected a string mapping key"):
        load_gold_model_spec(spec, tmp_path)


def test_model_init_rejects_file_as_model_dir_or_bundle_root(tmp_path):
    file = tmp_path / "not_a_directory"
    file.touch()
    options = dict(name="sales", grain=["id"], silver_inputs=["orders"], mode="bring_your_own")
    with pytest.raises(ValueError, match="model_dir must be a directory"):
        init_gold_model_spec(tmp_path, model_dir=file.name, **options)
    with pytest.raises(ValueError, match="Bundle root is not a directory"):
        init_gold_model_spec(file, **options)


def test_delivery_rejects_invalid_spec_paths(tmp_path):
    specs = tmp_path / "gold" / "specs"
    outside = tmp_path / "outside"
    outside.mkdir()
    specs.parent.mkdir()
    specs.symlink_to(outside, target_is_directory=True)
    assert "must not resolve through a symlink" in gold_delivery_errors(tmp_path, "gold/models", {})[0]
    specs.unlink()
    specs.mkdir()
    (specs / "not_a_file.yaml").mkdir()
    assert gold_delivery_errors(tmp_path, "gold/models", {}) == [
        "gold/specs/not_a_file.yaml: Gold spec must be a regular file",
    ]


def test_gold_validation_ignores_ancillary_files_and_excluded_notebooks(tmp_path):
    models = tmp_path / "models"
    models.mkdir()
    (models / "sales.sql").write_text("CREATE MATERIALIZED VIEW sales AS SELECT 1")
    for name in ("README.md", ".gitkeep", ".DS_Store", "draft.py"):
        (models / name).touch()
    (tmp_path / ".gitignore").write_text("models/draft.py\n")
    assert bundle._gold_model_errors(
        tmp_path, "models", "gold", "main", excluded_from_sync=gold_sync_filter(tmp_path, {}, {}),
    ) == []


def test_gold_validation_reports_invalid_sql_files(tmp_path):
    directory = tmp_path / "models"
    directory.mkdir()
    (directory / "not_sql.py").write_text("pass\n")
    (directory / "not_utf8.sql").write_bytes(b"\xff")
    (directory / "nul.sql").write_bytes(b"SELECT \x00")
    (directory / "legacy.sql").write_text("CREATE LIVE TABLE old AS SELECT 1")
    (directory / "standalone.sql").write_text(
        "CREATE MATERIALIZED VIEW sales AS SELECT * FROM `${silver_catalog}`.curated.orders",
    )
    (directory / "duplicate.sql").write_text("CREATE MATERIALIZED VIEW SALES AS SELECT 1")
    outside = tmp_path / "outside.sql"
    outside.write_text("CREATE MATERIALIZED VIEW unrelated AS SELECT 1")
    (directory / "linked.sql").symlink_to(outside)

    def sync_filter(path):
        if path.name == "legacy.sql":
            raise OSError("unreadable sync rules")
        return False

    errors = bundle._gold_model_errors(
        tmp_path, "models", "gold", "main", standalone=True, excluded_from_sync=sync_filter,
    )
    for expected in (
        "only `.sql` source files", "cannot read Gold SQL", "must not contain NUL",
        "standalone Gold must use fully qualified", "is also declared",
        "Gold model files must not be symlinks", "cannot check bundle sync rules",
    ):
        assert any(expected in error for error in errors), errors
    errors = bundle._gold_model_errors(tmp_path, "models", "gold", "main")
    assert any("deprecated `LIVE TABLE`" in error for error in errors)
    (directory / "broken.sql").write_text("SELECT /* unclosed comment")
    errors = bundle._gold_model_errors(tmp_path, "models", "gold", "main")
    assert any("broken.sql: expected exactly one" in error for error in errors)


def test_gold_validation_rejects_bad_names_and_model_directories(tmp_path):
    errors = bundle._gold_model_errors(tmp_path, None, "invalid.schema", None)
    assert len(errors) == 3
    assert "non-empty relative path" in errors[-1]
    assert "no .sql files" in bundle._gold_model_errors(tmp_path, "empty", "gold", "main")[0]
    for path in (".", "../outside", str(tmp_path / "absolute")):
        assert "inside the bundle" in bundle._gold_model_errors(tmp_path, path, "gold", "main")[0]
    (tmp_path / "loop").symlink_to("loop")
    assert "Invalid `gold_models_path`" in bundle._gold_model_errors(tmp_path, "loop", "gold", "main")[0]


def test_gold_variable_overrides_reject_invalid_local_configuration(tmp_path, monkeypatch):
    variables = {"path": {"default": "models"}, "complex": {"type": "complex"}, "lookup": {"lookup": {}}}
    for target in ("../../dev", "", 0):
        with pytest.raises(ValueError, match="Invalid bundle target"):
            bundle._gold_variable_resolver(tmp_path, variables, {}, target)
    overrides = tmp_path / ".databricks" / "bundle" / "dev" / "variable-overrides.json"
    overrides.parent.mkdir(parents=True)
    for content, message in (("{", "invalid bundle variable overrides"), ("[]", "expected a JSON object")):
        overrides.write_text(content)
        with pytest.raises(ValueError, match=message):
            bundle._gold_variable_resolver(tmp_path, variables, {}, "dev")
    overrides.write_text('{"path": ["not a string"]}')
    resolve = bundle._gold_variable_resolver(tmp_path, variables, {}, "dev")
    with pytest.raises(ValueError, match="invalid type for bundle variable"):
        resolve("path")
    monkeypatch.setenv("BUNDLE_VAR_complex", "{}")
    with pytest.raises(ValueError, match="cannot set complex bundle variable"):
        resolve("complex")
    assert resolve("lookup") is None


def test_gold_workflow_reports_cycles_missing_producers_and_unknown_tasks():
    pipeline = yaml.safe_load(bundle._GOLD_PIPELINE_BLOCK)["gold"]
    gold = {"task_key": "gold", "depends_on": [{"task_key": "gold"}, {"task_key": "unknown"}],
            "pipeline_task": {"pipeline_id": "${resources.pipelines.gold.id}"}}
    silver = {"task_key": "silver", "pipeline_task": {"pipeline_id": "${resources.pipelines.silver.id}"}}
    pipelines = {"gold": pipeline, "silver": {"configuration": {"layer": "silver"}},
                 "second_silver": {"configuration": {"layer": "silver"}}}
    errors = bundle._gold_workflow_errors(pipelines, [gold, silver])
    for message in ("cyclic", "missing ['silver']", "no job task: ['second_silver']", "unknown tasks"):
        assert any(message in error for error in errors), errors
    assert "must not depend on other tasks" in "\n".join(
        bundle._gold_workflow_errors({"gold": pipeline}, [gold], standalone=True),
    )
    assert "exactly one `gold` task" in "\n".join(bundle._gold_workflow_errors(pipelines, []))


def test_transactional_write_does_not_leave_new_files_after_failure(tmp_path, monkeypatch):
    first, second = tmp_path / "first.yml", tmp_path / "second.yml"
    replace = bundle.os.replace

    def replace_unless_second(source, target):
        if target == second:
            raise OSError(errno.ENOSPC, "disk full")
        replace(source, target)

    monkeypatch.setattr(bundle.os, "replace", replace_unless_second)
    with pytest.raises(OSError, match="disk full"):
        bundle._write_text_files_transactionally([(first, "first"), (second, "second")])
    assert not list(tmp_path.iterdir())


def test_transactional_write_preserves_original_if_staging_fails(tmp_path, monkeypatch):
    existing = tmp_path / "existing.yml"
    existing.write_text("original")

    def fsync_failure(_fd):
        raise OSError("fsync failed")

    monkeypatch.setattr(bundle.os, "fsync", fsync_failure)
    with pytest.raises(OSError, match="fsync failed"):
        bundle._write_text_files_transactionally([(existing, "updated")])
    assert existing.read_text() == "original"
    assert list(tmp_path.iterdir()) == [existing]


@pytest.mark.parametrize(("text", "updated"), [
    ("tasks: [] # leave comment\n", {"tasks": [{"task_key": "gold"}]}),
    ("tasks: [{task_key: silver}] # leave comment\n",
     {"tasks": [{"task_key": "silver"}, {"task_key": "gold"}]}),
    ("description: |\n  previous\n# leave comment\n", {"description": "new description"}),
    ("# leave comment\nvariables:\n  old: value", {"variables": {"old": "value", "new": "value"}}),
])
def test_yaml_patch_preserves_comments_and_parsed_result(text, updated):
    result = patch_bundle_yaml(text, parse_bundle_yaml(text), updated)
    assert "# leave comment" in result
    assert parse_bundle_yaml(result) == updated


@pytest.mark.parametrize(("text", "updated", "message"), [
    ("tasks: [silver, gold]\n", {"tasks": ["silver"]}, "cannot remove YAML sequence items"),
    ("settings: {old: value}\n", {"settings": {}}, "cannot edit an inherited or removed YAML key"),
    ("settings: old\n", {"settings": {"new": "value"}}, "cannot make a local YAML edit"),
    ("tasks: &tasks\n  - silver\n", {"tasks": ["silver", "gold"]}, "cannot edit an anchored block sequence"),
    ("source: &value {key: old}\nalias: *value\n",
     {"source": {"key": "new"}, "alias": {"key": "old"}}, "Cannot preserve bundle YAML semantics"),
    ("source: &value old\nalias: *value\n", {"source": "new", "alias": "new"}, "edits overlap"),
])
def test_yaml_patch_fails_closed_on_unsafe_or_unsupported_edits(text, updated, message):
    with pytest.raises(ValueError, match=message):
        patch_bundle_yaml(text, parse_bundle_yaml(text), updated)


def test_include_reports_invalid_glob_and_recursive_symlink(tmp_path):
    (tmp_path / "loop").symlink_to("loop")
    for pattern, message in (("resources/[].yml", "empty character class"), ("loop", "loop")):
        with pytest.raises(ValueError, match=message):
            load_gold_bundle_config(tmp_path, {"include": [pattern]})
    for pattern in ("resources\\group.yml", "resources/\x00.yml"):
        with pytest.raises(ValueError, match="unsupported path escape"):
            load_gold_bundle_config(tmp_path, {"include": [pattern]})


@pytest.mark.parametrize(("config", "message"), [
    ({"sync": "not a mapping"}, "sync.*must be a mapping"),
    ({"sync": {"exclude": [42]}}, "sync.exclude.*must be a list"),
    ({"sync": {"paths": ["${var.path}"]}}, "resolved path escapes the sync root"),
])
def test_sync_reports_invalid_rules(tmp_path, config, message):
    with pytest.raises(ValueError, match=message):
        gold_sync_rules(tmp_path, config, {}, resolve_variable=lambda _: "../outside")


def test_sync_reads_shared_worktree_excludes(tmp_path):
    (tmp_path / ".gitignore").write_text("\n# comment\n/\n")
    marker = tmp_path / ".git"
    marker.write_text("invalid\n")
    assert not gold_sync_filter(tmp_path, {}, {})(tmp_path / "ignored.sql")
    worktree_git = tmp_path / "gitdir"
    worktree_git.mkdir()
    marker.write_text("gitdir: gitdir\n")
    assert not gold_sync_filter(tmp_path, {}, {})(tmp_path / "ignored.sql")
    (worktree_git / "commondir").write_text("../common\n")
    excludes = tmp_path / "common" / "info" / "exclude"
    excludes.parent.mkdir(parents=True)
    excludes.write_text("ignored.sql\n")
    excluded = gold_sync_filter(tmp_path, {}, {})
    assert excluded(tmp_path / "ignored.sql")
    assert not excluded(tmp_path / "kept.sql")


def test_standalone_validation_reports_immutable_overrides_and_local_errors(tmp_path):
    assert init_gold_bundle(tmp_path, name="example", catalog="main", schema="gold") == 0
    root = tmp_path / "example"
    bundle_file = root / "databricks.yml"
    config = yaml.safe_load(bundle_file.read_text())
    config["targets"]["prod"]["variables"].update({"gold_enabled": False, "layer": "silver"})
    bundle_file.write_text(yaml.safe_dump(config))
    local = root / ".databricks" / "bundle" / "dev" / "variable-overrides.json"
    local.parent.mkdir(parents=True)
    local.write_text("not JSON")
    errors = bundle._sdp_meta_sanity_checks(root)
    for expected in ("immutable `gold_enabled`", "immutable `layer`", "invalid bundle variable overrides"):
        assert any(expected in error for error in errors), errors
    config["include"] = ["resources/missing.yml"]
    bundle_file.write_text(yaml.safe_dump(config))
    assert "Cannot read included Gold bundle configuration" in bundle._sdp_meta_sanity_checks(root)[0]


def test_standalone_validation_reports_invalid_legacy_resources(tmp_path):
    assert init_gold_bundle(tmp_path, name="example", catalog="main", schema="gold") == 0
    root = tmp_path / "example"
    (root / "databricks.yml").write_text("bundle: {name: example}\n")
    variables = root / "resources" / "variables.yml"
    config = yaml.safe_load(variables.read_text())
    config["variables"]["gold_enabled"]["default"] = "true"
    variables.write_text(yaml.safe_dump(config))
    resources = root / "resources" / "sdp_meta_pipelines.yml"
    assert "immutable boolean" in "\n".join(bundle._sdp_meta_sanity_checks(root))
    resources.unlink()
    errors = bundle._sdp_meta_sanity_checks(root)
    assert any("Standalone Gold bundles require" in error for error in errors)
    assert any("Invalid standalone Gold resources" in error for error in errors)


@pytest.mark.parametrize(("command", "flags", "message"), [
    (cli.bundle_init_gold, {"name": "gold", "catalog": "main"}, "--schema is required"),
    (cli.gold_init, {"name": "sales"}, "--grain is required"),
    (cli.gold_init, {"name": "sales", "grain": "id"}, "Provide --silver-inputs"),
    (cli.gold_validate, {}, "--spec is required"),
    (cli.gold_validate, {"spec": "sales.yml", "require-model": "maybe"}, "--require-model must be true or false"),
])
def test_gold_commands_report_bad_arguments_before_workspace_auth(command, flags, message, capsys):
    with pytest.raises(SystemExit) as error:
        command(flags)
    assert error.value.code == 2
    captured = capsys.readouterr()
    assert message in captured.out + captured.err


def test_gold_bundle_cli_preserves_scaffold_failure_exit_code(capfd):
    with pytest.raises(SystemExit) as error:
        cli.bundle_init_gold({"name": "../gold", "catalog": "main", "schema": "gold"})
    assert error.value.code == 1
    assert "Bundle name" in capfd.readouterr().err


def test_add_gold_requires_scaffold_files(tmp_path, capsys):
    command = bundle.BundleAddGoldCommand(str(tmp_path))
    assert bundle.bundle_add_gold(command) == 2
    assert "no databricks.yml" in capsys.readouterr().out
    (tmp_path / "databricks.yml").write_text("bundle: {name: example}\n")
    assert bundle.bundle_add_gold(command) == 2
    assert "expected resources/variables.yml" in capsys.readouterr().out
    assert [file.name for file in tmp_path.iterdir()] == ["databricks.yml"]
