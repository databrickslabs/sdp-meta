from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

from demo.launch_techsummit_demo import SDPMETATechSummitDemo


def test_dictionary_arguments_are_supported():
    runner = SDPMETATechSummitDemo.__new__(SDPMETATechSummitDemo)
    runner.args = {
        "uc_catalog_name": "demo_catalog",
        "table_count": 12,
        "table_column_count": 5,
        "table_data_rows_count": 10,
    }
    runner.ws = MagicMock()
    runner.ws._me = SimpleNamespace(user_name="demo@example.com")
    conf = runner.init_runner_conf()
    assert conf.table_count == "12"
    assert conf.table_column_count == "5"
    assert conf.table_data_rows_count == "10"
    assert conf.uc_catalog_name == "demo_catalog"


def test_generated_spec_schema_is_catalog_qualified():
    source = (
        Path(__file__).resolve().parents[1]
        / "demo/notebooks/techsummit_runners/data_generator.py"
    ).read_text()
    assert "CREATE DATABASE IF NOT EXISTS {uc_catalog_name}.{sdp_meta_schema}" in source
