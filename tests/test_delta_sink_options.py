"""Regression coverage for Delta sink option compatibility (issue #542)."""
import copy
import json
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import Row

from databricks.labs.sdp_meta.dataflow_spec import DataflowSpecUtils
from databricks.labs.sdp_meta.onboard_dataflowspec import OnboardDataflowspec


DELTA_OPTIONS = [
    ({"tableName": "main.archive.orders"}, {"tableName": "main.archive.orders"}),
    ({"tablename": "main.archive.orders"}, {"tableName": "main.archive.orders"}),
    ({"TableName": "main.archive.orders"}, {"tableName": "main.archive.orders"}),
    ({"TABLENAME": "main.archive.orders"}, {"tableName": "main.archive.orders"}),
    ({"path": "/Volumes/main/archive/orders"}, {"path": "/Volumes/main/archive/orders"}),
    (
        {"tablename": "main.archive.old", "tableName": "main.archive.orders", "mergeSchema": "true"},
        {"tableName": "main.archive.orders", "mergeSchema": "true"},
    ),
]


@pytest.mark.parametrize("options,expected", DELTA_OPTIONS)
def test_raw_onboarding_normalizes_delta_sink_options(options, expected):
    onboarder = OnboardDataflowspec.__new__(OnboardDataflowspec)
    payload = {"bronze_sinks": [{"name": "orders_archive", "format": "DELTA", "options": options}]}
    OnboardDataflowspec._normalize_raw_delta_sink_options(payload)
    sink = Row(name="orders_archive", format="DELTA", options=Row(**payload["bronze_sinks"][0]["options"]))

    saved = onboarder.get_validated_sinks_details([sink])

    assert json.loads(json.loads(saved)[0]["options"]) == expected
    assert DataflowSpecUtils.get_sinks(saved, None)[0].options == expected


@pytest.mark.parametrize("options,expected", DELTA_OPTIONS)
def test_saved_delta_sink_options_are_normalized_without_reonboarding(options, expected):
    saved = json.dumps([{
        "name": "orders_archive",
        "format": "delta",
        "options": json.dumps(options),
        "select_exp": None,
        "where_clause": None,
    }])

    assert DataflowSpecUtils.get_sinks(saved, None)[0].options == expected


@pytest.mark.parametrize("sink_format", ["kafka", "eventhub"])
def test_onboarding_preserves_non_delta_sink_options(sink_format):
    options = {"tablename": "unchanged", "tableName": "also_unchanged", "topic": "orders"}
    onboarder = OnboardDataflowspec.__new__(OnboardDataflowspec)
    sink = Row(name="orders_archive", format=sink_format, options=Row(**options))

    saved = json.loads(onboarder.get_validated_sinks_details([sink]))

    assert json.loads(saved[0]["options"]) == options
    assert DataflowSpecUtils.normalize_sink_options(sink_format, options) == options


def test_saved_kafka_sink_preserves_option_spelling():
    options = {"tablename": "unchanged", "tableName": "also_unchanged", "topic": "orders"}
    saved = json.dumps([{
        "name": "orders_archive",
        "format": "kafka",
        "options": json.dumps(options),
        "select_exp": None,
        "where_clause": None,
    }])
    with patch.object(DataflowSpecUtils, "get_db_utils", return_value=MagicMock()):
        assert DataflowSpecUtils.get_sinks(saved, None)[0].options == options


def test_invalid_delta_destination_mentions_canonical_option():
    onboarder = OnboardDataflowspec.__new__(OnboardDataflowspec)
    sink = Row(name="orders_archive", format="delta", options=Row(mergeSchema="true"))

    with pytest.raises(Exception, match=r"Missing delta sink options: \['path', 'tableName'\]"):
        onboarder.get_validated_sinks_details([sink])


@pytest.mark.parametrize("as_list", [False, True])
def test_raw_normalization_is_delta_only_and_idempotent(as_list):
    kafka = {"format": "kafka", "options": {"tablename": "keep_lower", "tableName": "keep_upper"}}
    eventhub = {"format": "eventhub", "options": {"tablename": "keep_lower"}}
    row = {
        "source_details": {"tablename": "source_must_not_change"},
        "bronze_sinks": [
            {"format": "DELTA", "options": {"tablename": "old", "tableName": "new", "path": "/tmp/out"}},
            copy.deepcopy(kafka),
        ],
        "silver_sinks": [
            {"format": "delta", "options": {"tablename": "silver"}},
            copy.deepcopy(eventhub),
        ],
    }
    payload = [row] if as_list else row
    assert OnboardDataflowspec._normalize_raw_delta_sink_options(payload) is True
    assert row["bronze_sinks"][0]["options"] == {"tableName": "new", "path": "/tmp/out"}
    assert row["silver_sinks"][0]["options"] == {"tableName": "silver"}
    assert row["bronze_sinks"][1] == kafka
    assert row["silver_sinks"][1] == eventhub
    assert row["source_details"] == {"tablename": "source_must_not_change"}
    assert OnboardDataflowspec._normalize_raw_delta_sink_options(payload) is False


@pytest.mark.parametrize("aliases", [
    {"TABLENAME": "upper", "tablename": "lower", "tableName": "canonical"},
    {"tableName": "canonical", "TableName": "title", "TABLENAME": "upper"},
])
def test_canonical_table_name_wins_independent_of_order(aliases):
    assert DataflowSpecUtils.normalize_sink_options("delta", aliases) == {"tableName": "canonical"}


def test_json_decoder_preserves_spark_single_quoted_strings():
    document = r"""[{'format': 'delta', 'options': {'TABLENAME': 'main.archive.orders'},
                     'apostrophe': 'O\'Brien', 'quote': 'say "hi"',
                     "double_quoted": "don't change", 'slash': 'a\\b', 'flag': true, 'empty': null}]"""
    decoded = OnboardDataflowspec._decode_onboarding_json(document)[0]
    assert decoded["apostrophe"] == "O'Brien"
    assert decoded["quote"] == 'say "hi"'
    assert decoded["double_quoted"] == "don't change"
    assert decoded["slash"] == "a\\b"
    assert decoded["flag"] is True
    assert decoded["empty"] is None


@pytest.mark.parametrize("text", ["[{'x': }]", "[{'x': 'unterminated}]", r"""[{'x': '\q'}]"""])
def test_json_decoder_does_not_hide_invalid_values(text):
    with pytest.raises(json.JSONDecodeError):
        OnboardDataflowspec._decode_onboarding_json(text)


@pytest.mark.parametrize("token", ["INF", "+INF", "-INF", "+Infinity", "-Infinity"])
def test_json_decoder_preserves_spark_infinity_tokens(token):
    value = OnboardDataflowspec._decode_onboarding_json('{"number": ' + token + '}')["number"]
    assert value == (float("-inf") if token.startswith("-") else float("inf"))
