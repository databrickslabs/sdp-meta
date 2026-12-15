"""Executable contracts for the governance notebook's reconciliation stages."""

import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import yaml


NOTEBOOK = Path(__file__).resolve().parents[1] / "demo/governance-tagging/UC_TAGGING_INTERACTIVE_DEMO.py"


def reconciliation_cell():
    return next(
        cell for cell in NOTEBOOK.read_text().split("# COMMAND ----------")
        if "class RecordingBackend:" in cell
    )


def test_notebook_parses_after_removing_pip_magic():
    ast.parse("\n".join(line for line in NOTEBOOK.read_text().splitlines() if not line.startswith("%")))


def test_cli_mode_does_not_mutate():
    apply = Mock()
    spark = Mock()
    exec(reconciliation_cell(), {"execution_mode": "cli", "apply_tags": apply, "spark": spark})
    apply.assert_not_called()
    spark.sql.assert_not_called()


def test_api_executes_idempotency_stale_cleanup_and_restore(tmp_path):
    source = {
        "tables": {"customers": {"columns": {"email": {"sdp_meta_demo_classification": "pii"}}}}
    }
    spark = Mock()
    spark.table.return_value.count.side_effect = [16, 15]
    spark.table.return_value.collect.return_value = [
        SimpleNamespace(ownership="script", status="applied") for _ in range(16)
    ]
    spark.sql.return_value.collect.side_effect = [[], [SimpleNamespace(tag_value="preserve")]]
    apply = Mock(return_value=0)
    path = tmp_path / "tags.yml"
    original = "original configuration\n"
    env = {
        "execution_mode": "api", "spark": spark, "apply_tags": apply, "yaml": yaml,
        "api_tags_path": path, "state_table": "catalog.demo.state",
        "catalog": "catalog", "schema": "demo", "tags_document": source,
        "rendered_tags_yaml": original,
    }
    with patch("databricks.labs.sdp_meta.governance.tagging.backends.SparkBackend"):
        exec(reconciliation_cell(), env)
    assert apply.call_count == 3
    assert path.read_text() == original
    assert source["tables"]["customers"]["columns"]["email"] == {"sdp_meta_demo_classification": "pii"}


def test_idempotency_rejects_tag_ddl(tmp_path):
    def apply(**kwargs):
        kwargs["backend"].sql("ALTER TABLE demo SET TAGS ('key' = 'value')")
        return 0

    import pytest

    with (
        patch("databricks.labs.sdp_meta.governance.tagging.backends.SparkBackend"),
        pytest.raises(AssertionError, match="unexpectedly executed tag DDL"),
    ):
        exec(reconciliation_cell(), {
            "execution_mode": "api", "apply_tags": apply,
            "api_tags_path": tmp_path / "tags.yml", "state_table": "catalog.demo.state",
        })
