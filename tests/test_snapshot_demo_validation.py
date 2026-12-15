"""Snapshot demo validation must reject stale data even when row counts match."""
import ast
from collections import Counter
from pathlib import Path
from unittest.mock import MagicMock

import pytest


SOURCE = (
    Path(__file__).resolve().parents[1]
    / "demo/notebooks/snapshot_runners/validate.py"
).read_text()


class Frame:
    columns = ["id", "value"]

    def __init__(self, rows):
        self.rows = rows

    def where(self, condition):
        return Frame([row for row in self.rows if row[-1] is None])

    def select(self, *columns):
        return Frame([row[:2] for row in self.rows])

    def exceptAll(self, other):
        diff = Counter(self.rows) - Counter(other.rows)
        return Frame(list(diff.elements()))

    def count(self):
        return len(self.rows)


@pytest.mark.parametrize(
    "stale_table",
    [None, "bronze.products", "silver.products", "bronze.stores", "silver.stores"],
)
def test_snapshot_validator_checks_exact_contents_and_current_scd2(stale_table):
    tree = ast.parse(SOURCE)
    start = next(
        index for index, node in enumerate(tree.body)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "stores_spec" for target in node.targets)
    )
    finish = next(
        index for index, node in enumerate(tree.body)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "pd_df" for target in node.targets)
    )
    # Include the final failure propagation while avoiding notebook I/O.
    checks = ast.Module(body=tree.body[start:finish] + tree.body[-2:], type_ignores=[])
    spark = MagicMock()
    spec = MagicMock()
    spec.where.return_value.select.return_value.first.return_value = (
        "/Volumes/catalog/spec/files/snapshots/stores/LOAD_",
    )

    def table(name):
        if name.endswith(".bronze_dataflowspec_cdc"):
            return spec
        short = name.removeprefix("catalog.")
        value = "snapshot2" if short == stale_table else "snapshot3"
        # A closed history row must not invalidate current SCD2 content.
        return Frame([(1, value, None), (1, "snapshot1", "closed")]
                     if short.endswith(".products") else [(1, value)])

    spark.table.side_effect = table
    spark.read.option.return_value.csv.return_value = Frame([(1, "snapshot3")])
    namespace = {
        "spark": spark, "F": MagicMock(), "uc_catalog_name": "catalog",
        "sdp_meta_schema": "spec", "bronze_schema": "bronze",
        "silver_schema": "silver", "log_list": [],
    }
    if stale_table:
        with pytest.raises(AssertionError, match="Snapshot demo validation failed"):
            exec(compile(checks, "<snapshot_validation>", "exec"), namespace)
        assert any(stale_table in line and "Failed!" in line for line in namespace["log_list"])
    else:
        exec(compile(checks, "<snapshot_validation>", "exec"), namespace)
        assert sum("contents Passed!" in line for line in namespace["log_list"]) == 4
    assert spark.read.option.return_value.csv.call_count == 2
