"""Executable contracts for the governance notebook's reconciliation stages."""

import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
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

    with (
        patch("databricks.labs.sdp_meta.governance.tagging.backends.SparkBackend"),
        pytest.raises(AssertionError, match="unexpectedly executed tag DDL"),
    ):
        exec(reconciliation_cell(), {
            "execution_mode": "api", "apply_tags": apply,
            "api_tags_path": tmp_path / "tags.yml", "state_table": "catalog.demo.state",
        })


@pytest.mark.parametrize("restoration_fails", [False, True])
def test_reconciliation_failure_still_restores_live_tags(tmp_path, restoration_fails):
    source = {
        "tables": {"customers": {"columns": {"email": {"sdp_meta_demo_classification": "pii"}}}}
    }
    original = yaml.safe_dump(source)
    path = tmp_path / "tags.yml"
    spark = Mock()
    spark.table.return_value.count.side_effect = [16, 15]
    primary = RuntimeError("external-tag metadata read failed")
    spark.sql.return_value.collect.side_effect = [[], primary]
    live = {"email_tag": True}
    calls = []

    def apply(**kwargs):
        if "backend" in kwargs:
            return 0
        document = yaml.safe_load(path.read_text())
        desired = bool(document["tables"]["customers"]["columns"]["email"])
        calls.append(desired)
        if desired and restoration_fails:
            raise RuntimeError("restore backend unavailable")
        live["email_tag"] = desired
        return 0

    with (
        patch("databricks.labs.sdp_meta.governance.tagging.backends.SparkBackend"),
        pytest.raises(RuntimeError, match="external-tag metadata read failed") as raised,
    ):
        exec(reconciliation_cell(), {
            "execution_mode": "api", "spark": spark, "apply_tags": apply, "yaml": yaml,
            "api_tags_path": path, "state_table": "catalog.demo.state",
            "catalog": "catalog", "schema": "demo", "tags_document": source,
            "rendered_tags_yaml": original,
        })
    assert raised.value is primary
    assert calls == [False, True]
    assert path.read_text() == original
    assert live["email_tag"] is not restoration_fails
    if restoration_fails:
        assert str(raised.value.__cause__) == "restore backend unavailable"


@pytest.mark.parametrize(
    "variable,keys",
    [
        ("table_tags", ("sdp_meta_demo_domain", "sdp_meta_demo_managed_by")),
        ("column_tags", ("sdp_meta_demo_semantic_type", "sdp_meta_demo_classification")),
    ],
)
def test_verification_can_repeat_with_external_tags(variable, keys):
    cell = next(
        cell for cell in NOTEBOOK.read_text().split("# COMMAND ----------")
        if f"{variable} = spark.sql(" in cell
    )
    names = ["customers", "transactions", "products", "orders"]

    def sql(statement):
        # Model the extra fixture tag left behind by a successful section 9.
        rows = [SimpleNamespace(table_name=name) for name in names for _ in keys]
        if "tag_name LIKE" in statement:
            rows.append(SimpleNamespace(table_name="customers"))
        assert all(f"'{key}'" in statement for key in keys)
        frame = Mock()
        frame.collect.return_value = rows
        return frame

    spark = Mock()
    spark.sql.side_effect = sql
    for _ in range(2):
        exec(cell, {
            "spark": spark, "catalog": "catalog", "schema": "demo",
            "table_names": names, "display": Mock(),
        })
