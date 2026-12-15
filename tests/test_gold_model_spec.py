"""Gold authoring contract and offline business logic acceptance tests."""

import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from databricks.labs.sdp_meta.cli import main
from databricks.labs.sdp_meta.gold_model_spec import (
    gold_delivery_errors,
    init_gold_model_spec,
    load_gold_model_spec,
    main as validate_spec,
)


EXAMPLE = Path(__file__).resolve().parents[1] / "demo/gold/agent_authored"
SPEC = EXAMPLE / "gold/specs/customer_profitability.yml"


INIT_FLAGS = {
    "name": "customer_profitability",
    "silver-inputs": "customers, transactions",
    "grain": "customer_id",
    "description": "Count settled sales per customer.",
}


def test_labs_gold_init_then_validate_without_credentials(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    with patch("databricks.labs.sdp_meta.cli.WorkspaceClient") as workspace:
        main(json.dumps({"command": "gold-init", "flags": INIT_FLAGS}))
        main(json.dumps({
            "command": "gold-validate",
            "flags": {"spec": "gold/specs/customer_profitability.yml"},
        }))
    workspace.assert_not_called()
    path = tmp_path / "gold/specs/customer_profitability.yml"
    spec = load_gold_model_spec(path, tmp_path)
    assert spec["inputs"] == {
        "customers": {"silver_table": "customers"},
        "transactions": {"silver_table": "transactions"},
    }
    assert spec["output"] == {"type": "materialized_view", "grain": ["customer_id"]}
    assert spec["model"]["description"] == INIT_FLAGS["description"]
    assert not (tmp_path / "gold/models").exists()
    assert not (tmp_path / "databricks.yml").exists()
    assert "Gold model spec is valid" in capsys.readouterr().out


def test_labs_gold_init_bring_your_own_and_refuses_overwrite(tmp_path, capsys):
    flags = {
        "bundle-dir": str(tmp_path),
        "name": "customer_summary",
        "gold-inputs": "customer_profitability",
        "grain": "customer_id, region_id",
        "mode": "bring_your_own",
    }
    main(json.dumps({"command": "gold-init", "flags": flags}))
    path = tmp_path / "gold/specs/customer_summary.yml"
    original = path.read_bytes()
    spec = load_gold_model_spec(path, tmp_path)
    assert spec["inputs"] == {"customer_profitability": {"gold_model": "customer_profitability"}}
    assert spec["output"]["grain"] == ["customer_id", "region_id"]
    assert "description" not in spec["model"]
    with pytest.raises(SystemExit) as exc:
        main(json.dumps({"command": "gold-init", "flags": {**flags, "grain": "region_id"}}))
    assert exc.value.code == 2
    assert "Gold spec already exists" in capsys.readouterr().err
    assert path.read_bytes() == original


@pytest.mark.parametrize(
    ("flags", "message"),
    [
        ({"name": "../bad"}, "regular SQL identifier"),
        ({"grain": ""}, "--grain is required"),
        ({"description": ""}, "require a prose description"),
        ({"silver-inputs": ""}, "or --uc-inputs"),
        ({"gold-inputs": "CUSTOMERS"}, "Duplicate input alias"),
        ({"gold-inputs": "customer_profitability"}, "cannot reference itself"),
    ],
)
def test_labs_gold_init_rejects_invalid_input_without_writing(tmp_path, capsys, flags, message):
    with pytest.raises(SystemExit) as exc:
        main(json.dumps({
            "command": "gold-init",
            "flags": {**INIT_FLAGS, "bundle-dir": str(tmp_path), **flags},
        }))
    assert exc.value.code == 2
    assert message in capsys.readouterr().err
    assert not (tmp_path / "gold").exists()


def test_labs_gold_init_rejects_symlinked_spec_directory(tmp_path, capsys):
    bundle = tmp_path / "bundle"
    (bundle / "gold").mkdir(parents=True)
    (bundle / "gold/specs").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(SystemExit) as exc:
        main(json.dumps({
            "command": "gold-init",
            "flags": {**INIT_FLAGS, "bundle-dir": str(bundle)},
        }))
    assert exc.value.code == 2
    assert "must not resolve through a symlink" in capsys.readouterr().err
    assert not (tmp_path / "customer_profitability.yml").exists()


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("path", "../customer_profitability.sql", "model.path"),
        ("description", " ", "prose description"),
        ("mode", "generated", "v1 supports"),
    ],
)
def test_invalid_model_contract(tmp_path, field, value, message):
    spec = yaml.safe_load(SPEC.read_text())
    spec["model"][field] = value
    path = tmp_path / "spec.yml"
    path.write_text(yaml.safe_dump(spec))
    with pytest.raises(ValueError, match=message):
        load_gold_model_spec(path, tmp_path)


def test_native_model_is_required_only_after_authoring(tmp_path):
    load_gold_model_spec(SPEC, tmp_path)
    with pytest.raises(ValueError, match="Missing native model"):
        load_gold_model_spec(SPEC, tmp_path, require_model=True)


def test_model_spec_uses_bundle_yaml_rules(tmp_path):
    path = tmp_path / "spec.yml"
    original = SPEC.read_text()
    path.write_text(original.replace(
        "  customers: {silver_table: customers}",
        "  on: &input {silver_table: no}\n  no: {<<: *input, silver_table: orders}",
    ))
    spec = load_gold_model_spec(path, tmp_path)
    assert spec["inputs"]["on"] == {"silver_table": "no"}
    assert spec["inputs"]["no"] == {"silver_table": "orders"}


@pytest.mark.parametrize(
    ("before", "after", "duplicate"),
    [
        ("version: 1", "version: 1\nversion: 1", "version"),
        ("{silver_table: customers}", "{silver_table: other, silver_table: customers}", "silver_table"),
        ("{silver_table: customers}", "{<<: {}, <<: {silver_table: customers}}", "<<"),
    ],
)
def test_rejects_duplicate_yaml_keys(tmp_path, before, after, duplicate):
    original = SPEC.read_text()
    assert before in original
    path = tmp_path / "spec.yml"
    path.write_text(original.replace(before, after, 1))
    with pytest.raises(yaml.YAMLError, match=f"duplicate key '{duplicate}'"):
        load_gold_model_spec(path, tmp_path)


def _init_contract(bundle, name="customer_summary", **kwargs):
    return init_gold_model_spec(bundle, name=name, grain=["customer_id"], mode="bring_your_own", **kwargs)


def test_init_uc_sources_and_bundle_relative_model_dir(tmp_path):
    path = _init_contract(
        tmp_path, model_dir=Path("native/gold"), silver_inputs=["payments"],
        gold_inputs=["profits"], uc_inputs=iter(["shared_data.crM.Customers"]),
    )
    assert path == tmp_path / "gold/specs/customer_summary.yml"
    spec = load_gold_model_spec(path, tmp_path, model_dir="native/gold")
    assert spec["inputs"] == {
        "payments": {"silver_table": "payments"},
        "profits": {"gold_model": "profits"},
        "Customers": {"uc_table": "shared_data.crM.Customers"},
    }
    assert spec["model"]["path"] == "native/gold/customer_summary.sql"
    with pytest.raises(ValueError, match="model.path must be gold/models/"):
        load_gold_model_spec(path, tmp_path)
    with pytest.raises(ValueError, match="Missing native model: native/gold/customer_summary.sql"):
        load_gold_model_spec(path, tmp_path, model_dir=Path("native/gold"), require_model=True)


def test_module_validator_accepts_model_dir_flag(tmp_path, capsys):
    path = _init_contract(tmp_path, model_dir="native/gold", uc_inputs=["cat.schema.customers"])
    validate_spec(["--bundle-dir", str(tmp_path), "--model-dir", "native/gold", str(path)])
    assert "Gold model spec is valid: customer_summary" in capsys.readouterr().out


def test_labs_gold_commands_accept_uc_only_model_in_custom_dir(tmp_path, capsys):
    flags = {"bundle-dir": str(tmp_path), "model-dir": "native/gold"}
    with patch("databricks.labs.sdp_meta.cli.WorkspaceClient") as workspace:
        main(json.dumps({
            "command": "gold-init",
            "flags": {
                **flags, "name": "customer_summary", "grain": "customer_id",
                "mode": "bring_your_own", "uc-inputs": "cat.schema.customers, cat.schema.orders",
            },
        }))
        main(json.dumps({
            "command": "gold-validate",
            "flags": {**flags, "spec": str(tmp_path / "gold/specs/customer_summary.yml")},
        }))
    workspace.assert_not_called()
    assert "Gold model spec is valid: customer_summary" in capsys.readouterr().out


@pytest.mark.parametrize("source", ["schema.table", "catalog.schema.table.extra", "cat..table",
                                    "cat.schema.`table`", "cat.sc-hema.table", "cat.schema.table;"])
def test_rejects_unsafe_uc_sources_on_init_and_load(tmp_path, source):
    with pytest.raises(ValueError, match=r"fully qualified catalog\.schema\.table"):
        _init_contract(tmp_path, uc_inputs=[source])
    assert not (tmp_path / "gold").exists()
    path = _init_contract(tmp_path, uc_inputs=["cat.schema.table"])
    spec = yaml.safe_load(path.read_text())
    spec["inputs"]["table"]["uc_table"] = source
    path.write_text(yaml.safe_dump(spec))
    with pytest.raises(ValueError, match=r"fully qualified catalog\.schema\.table"):
        load_gold_model_spec(path, tmp_path)


@pytest.mark.parametrize(
    "inputs",
    [
        {"silver_inputs": ["Customers"], "uc_inputs": ["cat.schema.customers"]},
        {"gold_inputs": ["Customers"], "uc_inputs": ["cat.schema.customers"]},
        {"uc_inputs": ["first.schema.customers", "second.schema.CUSTOMERS"]},
    ],
)
def test_init_rejects_duplicate_case_insensitive_uc_aliases(tmp_path, inputs):
    with pytest.raises(ValueError, match="Duplicate input alias"):
        _init_contract(tmp_path, **inputs)
    assert not (tmp_path / "gold").exists()


@pytest.mark.parametrize("directory", ["/absolute", "../outside", "gold/../models", " ", Path(".")])
def test_rejects_unsafe_model_directories(tmp_path, directory):
    with pytest.raises(ValueError, match="model_dir"):
        _init_contract(tmp_path, silver_inputs=["customers"], model_dir=directory)
    with pytest.raises(ValueError, match="model_dir"):
        load_gold_model_spec(SPEC, tmp_path, model_dir=directory)


def test_rejects_model_directory_and_file_symlinks(tmp_path):
    actual_dir = tmp_path / "actual"
    actual_dir.mkdir()
    (tmp_path / "linked").symlink_to(actual_dir, target_is_directory=True)
    with pytest.raises(ValueError, match="model_dir must not resolve through a symlink"):
        _init_contract(tmp_path, model_dir="linked", silver_inputs=["customers"])
    with pytest.raises(ValueError, match="model_dir must not resolve through a symlink"):
        load_gold_model_spec(SPEC, tmp_path, model_dir="linked")
    (actual_dir / "customer_profitability.sql").symlink_to(tmp_path / "missing-model.sql")
    with pytest.raises(ValueError, match="model.path must not resolve through a symlink"):
        load_gold_model_spec(SPEC, tmp_path, model_dir="actual")


def test_gold_delivery_checks_optional_specs_and_resolves_dependencies(tmp_path):
    assert gold_delivery_errors(tmp_path, "native/gold", {}) == []
    _init_contract(tmp_path, "Summary", model_dir="native/gold", gold_inputs=["pROFITS", "extra"])
    profits = _init_contract(tmp_path, "Profits", model_dir="native/gold", uc_inputs=["cat.src.orders"])
    profits.rename(profits.with_suffix(".yaml"))
    datasets = {
        "summary": (tmp_path / "native/gold/Summary.sql", "materialized_view"),
        "profits": (tmp_path / "native/gold/Profits.sql", "materialized_view"),
        "extra": (tmp_path / "native/gold/extra.sql", "streaming_table"),
    }
    assert gold_delivery_errors(tmp_path, Path("native/gold"), datasets) == []


def test_gold_delivery_reports_declared_name_kind_and_path_mismatches(tmp_path):
    _init_contract(tmp_path, "missing", silver_inputs=["customers"])
    _init_contract(tmp_path, "wrong_kind", silver_inputs=["customers"])
    _init_contract(tmp_path, "wrong_path", silver_inputs=["customers"])
    datasets = {
        "another_name": (tmp_path / "gold/models/missing.sql", "materialized_view"),
        "wrong_kind": (tmp_path / "gold/models/wrong_kind.sql", "streaming_table"),
        "wrong_path": (tmp_path / "gold/models/other.sql", "materialized_view"),
    }
    errors = gold_delivery_errors(tmp_path, "gold/models", datasets)
    assert len(errors) == 3
    assert "missing native dataset declaration for 'missing'" in errors[0]
    assert "streaming_table, expected materialized_view" in errors[1]
    assert "declared in gold/models/other.sql, expected gold/models/wrong_path.sql" in errors[2]


def test_gold_delivery_reports_missing_datasets_and_cycles(tmp_path):
    _init_contract(tmp_path, "first", gold_inputs=["SECOND", "missing"])
    _init_contract(tmp_path, "second", gold_inputs=["first"])
    datasets = {
        name: (tmp_path / f"gold/models/{name}.sql", "materialized_view")
        for name in ("first", "second")
    }
    errors = gold_delivery_errors(tmp_path, "gold/models", datasets)
    assert len(errors) == 2
    assert "references missing Gold dataset 'missing'" in errors[0]
    assert "Gold spec dependency cycle" in errors[1]
    assert "first -> second -> first" in errors[1] or "second -> first -> second" in errors[1]


def test_standalone_delivery_rejects_symbolic_silver_inputs(tmp_path):
    _init_contract(tmp_path, "summary", silver_inputs=["customers"])
    datasets = {"summary": (tmp_path / "gold/models/summary.sql", "materialized_view")}
    assert gold_delivery_errors(tmp_path, "gold/models", datasets, standalone=True) == [
        "gold/specs/summary.yml: standalone Gold input 'customers' must use uc_table",
    ]


def test_gold_delivery_reports_duplicate_specs_and_unsafe_yaml_paths(tmp_path):
    path = _init_contract(tmp_path, "Summary", silver_inputs=["customers"])
    (path.parent / "duplicate.yaml").write_text(path.read_text().replace("Summary", "SUMMARY"))
    (path.parent / "invalid.yml").write_text("version: 1\nversion: 2\n")
    (path.parent / "linked.yml").symlink_to(path)
    datasets = {"summary": (tmp_path / "gold/models/Summary.sql", "materialized_view")}
    errors = gold_delivery_errors(tmp_path, "gold/models", datasets)
    assert len(errors) == 3
    assert "duplicate Gold spec name 'SUMMARY'" in errors[0]
    assert "duplicate key 'version'" in errors[1]
    assert "linked.yml: Gold spec path must not resolve through a symlink" in errors[2]


def test_labs_gold_validate_defaults_to_cwd_without_credentials(monkeypatch, capsys):
    monkeypatch.chdir(EXAMPLE)
    with patch("databricks.labs.sdp_meta.cli.WorkspaceClient") as workspace:
        main(json.dumps({
            "command": "gold-validate",
            "flags": {"spec": "gold/specs/customer_profitability.yml", "require-model": "true"},
        }))
    workspace.assert_not_called()
    assert "Gold model spec is valid: customer_profitability" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("flags", "message"),
    [
        ({"spec": ""}, "--spec is required"),
        ({"require-model": "yes"}, "--require-model must be true or false"),
        ({"require-model": "true"}, "Missing native model"),
    ],
)
def test_labs_gold_validate_errors_locally(tmp_path, capsys, flags, message):
    with patch("databricks.labs.sdp_meta.cli.WorkspaceClient") as workspace:
        with pytest.raises(SystemExit) as exc:
            main(json.dumps({
                "command": "gold-validate",
                "flags": {"spec": str(SPEC), "bundle-dir": str(tmp_path), **flags},
            }))
    workspace.assert_not_called()
    assert exc.value.code == 2
    assert message in capsys.readouterr().err


def test_labs_gold_validate_allows_prose_only_spec(tmp_path, capsys):
    with patch("databricks.labs.sdp_meta.cli.WorkspaceClient") as workspace:
        main(json.dumps({
            "command": "gold-validate",
            "flags": {"spec": str(SPEC), "bundle-dir": str(tmp_path), "require-model": "false"},
        }))
    workspace.assert_not_called()
    assert "Gold model spec is valid" in capsys.readouterr().out


def test_bring_your_own_model_does_not_require_prose(tmp_path):
    spec = yaml.safe_load(SPEC.read_text())
    spec["model"]["mode"] = "bring_your_own"
    del spec["model"]["description"]
    path = tmp_path / "spec.yml"
    path.write_text(yaml.safe_dump(spec))
    assert load_gold_model_spec(path, EXAMPLE, require_model=True) == spec


def test_profitability_counts_sales_once_and_keeps_inactive_customers():
    spec = load_gold_model_spec(SPEC, EXAMPLE, require_model=True)
    sql = (EXAMPLE / spec["model"]["path"]).read_text()
    # Execute the model's actual SELECT locally. SQLite does not validate
    # Lakeflow DDL, DECIMAL semantics, or Unity Catalog permissions.
    prefix = "CREATE OR REFRESH MATERIALIZED VIEW customer_profitability AS\n"
    assert sql.startswith(prefix)
    query = sql[len(prefix):].replace("${silver_catalog}.${silver_schema}.", "")
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE customers (customer_id INTEGER);
            INSERT INTO customers VALUES (1), (2);
            CREATE TABLE transactions (
                transaction_id INTEGER, customer_id INTEGER, amount NUMERIC, status TEXT
            );
            INSERT INTO transactions VALUES (10, 1, 100, 'settled'), (20, 2, 200, 'pending');
            CREATE TABLE refunds (transaction_id INTEGER, amount NUMERIC, status TEXT);
            INSERT INTO refunds VALUES (10, 10, 'posted'), (10, 15, 'posted'),
                (10, 50, 'pending'), (20, 10, 'posted');
        """)
        result = db.execute(query)
        assert [col[0] for col in result.description] == list(spec["output"]["columns"])
        assert sorted(result.fetchall()) == [(1, 75), (2, 0)]
