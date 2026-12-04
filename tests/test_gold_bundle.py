from io import StringIO
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from databricks.labs.sdp_meta.bundle import _sdp_meta_sanity_checks
from databricks.labs.sdp_meta.gold_bundle import init_gold_bundle
from databricks.labs.sdp_meta.identifiers import validate_uc_identifier


def _read_yaml(path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def test_scaffold_contains_only_native_gold_resources(tmp_path):
    output = StringIO()
    parent = tmp_path / "new" / "projects"
    assert init_gold_bundle(
        parent, name="analytics-gold", catalog="main", schema="gold_data", output=output
    ) == 0
    root = parent / "analytics-gold"

    assert set(root.iterdir()) == {
        root / "databricks.yml", root / "resources", root / "gold", root / "README.md",
    }
    bundle = _read_yaml(root / "databricks.yml")
    assert bundle["bundle"]["name"] == "analytics-gold"
    assert bundle["include"] == ["resources/*.yml"]
    assert bundle["targets"] == {
        "dev": {"default": True, "mode": "development"},
        "prod": {"mode": "production", "variables": {"gold_target_schema": "gold_data_prod"}},
    }

    resource_dir = root / "resources"
    assert {file.name for file in resource_dir.iterdir()} == {
        "variables.yml", "sdp_meta_pipelines.yml",
    }
    variables = _read_yaml(resource_dir / "variables.yml")["variables"]
    assert {key: value["default"] for key, value in variables.items()} == {
        "layer": "gold",
        "gold_enabled": True,
        "uc_catalog_name": "main",
        "gold_target_schema": "gold_data",
        "gold_models_path": "gold/models",
    }
    assert variables["gold_enabled"]["default"] is True

    resources = _read_yaml(resource_dir / "sdp_meta_pipelines.yml")["resources"]
    assert set(resources["pipelines"]) == {"gold"}
    pipeline = resources["pipelines"]["gold"]
    assert pipeline == {
        "name": "${bundle.name} - gold",
        "catalog": "${var.uc_catalog_name}",
        "schema": "${var.gold_target_schema}",
        "serverless": True,
        "root_path": "..",
        "libraries": [{"glob": {"include": "../${var.gold_models_path}/**"}}],
    }
    assert pipeline["serverless"] is True
    assert set(resources["jobs"]) == {"pipelines"}
    assert resources["jobs"]["pipelines"]["tasks"] == [
        {"task_key": "gold", "pipeline_task": {"pipeline_id": "${resources.pipelines.gold.id}"}},
    ]

    models = root / "gold" / "models"
    assert models.is_dir()
    assert list(models.iterdir()) == []
    readme = (root / "README.md").read_text(encoding="utf-8")
    assert "gold/models/" in readme
    assert "catalog.schema.table" in readme
    assert "`dev` writes to `main.gold_data`" in readme
    assert "`prod` writes to `main.gold_data_prod`" in readme
    assert "databricks bundle validate --target dev" in readme
    assert "databricks bundle run --target dev pipelines" in readme
    assert str(root) in output.getvalue()


@pytest.mark.parametrize(
    ("schema", "expected_prod"),
    [
        ("gold", "gold_prod"),
        ("s" * 250, "s" * 250 + "_prod"),
        ("s" * 251, "s" * 250 + "_prod"),
        ("s" * 255, "s" * 250 + "_prod"),
        ("s" * 250 + "_PROD", "s" * 244 + "_production"),
    ],
)
def test_target_schemas_are_distinct_and_pass_local_validation(tmp_path, schema, expected_prod):
    assert init_gold_bundle(tmp_path, name="gold", catalog="main", schema=schema) == 0
    root = tmp_path / "gold"
    bundle = _read_yaml(root / "databricks.yml")
    variables = _read_yaml(root / "resources" / "variables.yml")["variables"]
    assert variables["gold_target_schema"]["default"] == schema
    prod = bundle["targets"]["prod"]["variables"]["gold_target_schema"]
    assert prod == expected_prod
    assert prod.casefold() != schema.casefold()
    assert validate_uc_identifier(prod, kind="schema") == expected_prod

    (root / "gold" / "models" / "sales.sql").write_text(
        "CREATE OR REFRESH MATERIALIZED VIEW sales AS SELECT * FROM curated.sales.transactions;",
        encoding="utf-8",
    )
    for target in (None, "dev", "prod"):
        assert _sdp_meta_sanity_checks(root, target=target) == []


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("name", "", "Bundle name"),
        ("name", "../outside", "Bundle name"),
        ("name", "/outside", "Bundle name"),
        ("name", r"outside\project", "Bundle name"),
        ("name", "project\n", "Bundle name"),
        ("catalog", "catalog-with-hyphen", "catalog"),
        ("catalog", "catalog\n", "catalog"),
        ("schema", "db.schema", "schema"),
        ("schema", "9schema", "schema"),
        ("schema", "s" * 256, "schema"),
    ],
)
def test_invalid_names_do_not_create_output_directory(tmp_path, field, value, message):
    parent = tmp_path / "new"
    params = {"name": "gold", "catalog": "main", "schema": "gold"}
    params[field] = value
    output = StringIO()
    assert init_gold_bundle(parent, **params, output=output) == 1
    assert message in output.getvalue()
    assert not parent.exists()


@pytest.mark.parametrize("existing", ["directory", "file", "symlink", "dangling symlink"])
def test_refuses_to_overwrite_an_existing_project(tmp_path, existing):
    root = tmp_path / "gold"
    destination = tmp_path / "elsewhere"
    if existing == "directory":
        root.mkdir()
        (root / "README.md").write_text("keep me", encoding="utf-8")
    elif existing == "file":
        root.write_text("keep me", encoding="utf-8")
    else:
        if existing == "symlink":
            destination.mkdir()
        root.symlink_to(destination, target_is_directory=True)

    output = StringIO()
    assert init_gold_bundle(tmp_path, name="gold", catalog="main", schema="gold", output=output) == 1
    assert "already exists" in output.getvalue()
    if existing == "directory":
        assert (root / "README.md").read_text(encoding="utf-8") == "keep me"
        assert not (root / "databricks.yml").exists()
    elif existing == "file":
        assert root.read_text(encoding="utf-8") == "keep me"
    else:
        assert root.readlink() == destination
        assert not (destination / "databricks.yml").exists()
        assert destination.exists() == (existing == "symlink")


def test_refuses_a_file_as_output_directory(tmp_path):
    parent = tmp_path / "not_a_directory"
    parent.write_text("keep me", encoding="utf-8")
    output = StringIO()
    assert init_gold_bundle(str(parent), name="gold", catalog="main", schema="gold", output=output) == 1
    assert "Cannot scaffold Gold bundle" in output.getvalue()
    assert parent.read_text(encoding="utf-8") == "keep me"


def test_failed_write_removes_partial_scaffold(tmp_path):
    original_open = Path.open

    def fail_on_second_file(path, *args, **kwargs):
        if path.name == "variables.yml":
            raise PermissionError("test write failure")
        return original_open(path, *args, **kwargs)

    output = StringIO()
    with patch.object(Path, "open", fail_on_second_file):
        result = init_gold_bundle(tmp_path, name="gold", catalog="main", schema="gold", output=output)
    assert result == 1
    assert "test write failure" in output.getvalue()
    assert not (tmp_path / "gold").exists()
