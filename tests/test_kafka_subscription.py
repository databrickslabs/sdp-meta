"""Tests for Kafka and Event Hubs subscription strategies (issue #484)."""
import ast
import itertools
import json
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import yaml

from databricks.labs.sdp_meta.kafka_subscription import (
    kafka_subscription_errors,
    resolve_kafka_subscription,
)
from databricks.labs.sdp_meta.pipeline_readers import PipelineReaders

REPO_ROOT = Path(__file__).resolve().parents[1]
VALUES = {
    "subscribe": "orders,customers",
    "subscribePattern": r"orders-\d+.*",
    "assign": '{"customers":[2],"orders":[0,1]}',
}


class ResolveKafkaSubscriptionTests(unittest.TestCase):
    def _error(self, source_format, details, reader_options=None):
        with self.assertRaises(ValueError) as context:
            resolve_kafka_subscription(source_format, details, reader_options)
        return str(context.exception)

    def test_each_strategy_is_returned_alone(self):
        for source_format, (option, value) in itertools.product(
            ("kafka", "eventhub"), VALUES.items()
        ):
            with self.subTest(source_format=source_format, option=option):
                self.assertEqual(
                    resolve_kafka_subscription(
                        source_format, {"other": "x", option: value}, {"startingOffsets": "earliest"}
                    ),
                    {option: value},
                )

    def test_eventhub_name_is_subscribe_for_eventhub_only(self):
        self.assertEqual(
            resolve_kafka_subscription("EventHub", {"eventhub.name": "iot"}),
            {"subscribe": "iot"},
        )
        self.assertIn("exactly one", self._error("kafka", {"eventhub.name": "iot"}))

    def test_missing_strategy_lists_the_choices(self):
        # Spark reads an onboarding file as one schema, so absent keys are None.
        for details in ({}, None, {"subscribe": None, "assign": None}):
            with self.subTest(details=details):
                message = self._error("kafka", details)
                self.assertIn("Kafka topic details not found", message)
                self.assertIn("`subscribe`, `subscribePattern`, `assign`", message)

    def test_conflicting_strategies_are_listed(self):
        fields = {"eventhub.name": "iot", **VALUES}
        for size in (2, 3):
            for names in itertools.combinations(fields, size):
                with self.subTest(names=names):
                    message = self._error("eventhub", {name: fields[name] for name in names})
                    self.assertIn("conflicting", message)
                    for name in names:
                        self.assertIn(f"`{name}`", message)

    def test_option_names_match_case_insensitively_like_spark(self):
        self.assertEqual(
            resolve_kafka_subscription("kafka", {"subscribepattern": "a.*"}),
            {"subscribePattern": "a.*"},
        )
        self.assertIn(
            "conflicting",
            self._error("kafka", {"subscribe": "a", "SUBSCRIBEPATTERN": "a.*"}),
        )

    def test_empty_values_are_rejected(self):
        for option, value in itertools.product(VALUES, ("", "  ")):
            with self.subTest(option=option, value=value):
                self.assertIn(f"`{option}` must be", self._error("kafka", {option: value}))
        self.assertIn("`eventhub.name`", self._error("eventhub", {"eventhub.name": ""}))

    def test_assign_is_returned_as_canonical_json(self):
        self.assertEqual(
            resolve_kafka_subscription("kafka", {"assign": ' { "b" : [1, 0], "a": [2] } '}),
            {"assign": '{"a":[2],"b":[1,0]}'},
        )

    def test_invalid_assign_is_rejected(self):
        for value in (
            "not json", "[]", "null", "{}", '{"a":0}', '{"a":[]}', '{"a":[-1]}',
            '{"a":["0"]}', '{"a":[1.5]}', '{"a":[true]}', '{" ":[0]}',
            '{"a":[0],"a":[1]}', {"a": [0]},
        ):
            with self.subTest(value=value):
                self.assertIn("`assign` must be a JSON object", self._error("kafka", {"assign": value}))

    def test_reader_options_cannot_add_or_replace_a_strategy(self):
        for reader_options in (
            {"subscribe": "other"}, {"subscribePattern": "a.*"}, {"ASSIGN": '{"a":[0]}'},
        ):
            with self.subTest(reader_options=reader_options):
                self.assertIn(
                    "conflicts with `subscribe`",
                    self._error("kafka", {"subscribe": "a"}, reader_options),
                )

    def test_reader_options_may_repeat_the_same_value(self):
        self.assertEqual(
            resolve_kafka_subscription(
                "kafka", {"assign": '{"a":[0]}'}, {"assign": '{ "a": [0] }', "subscribe": None}
            ),
            {"assign": '{"a":[0]}'},
        )


class OnboardingRowTests(unittest.TestCase):
    def test_every_kafka_source_in_a_row_is_checked(self):
        bad = {"source_format": "kafka", "source_details": {"subscribe": "a", "assign": '{"a":[0]}'}}
        row = {
            "data_flow_id": "7",
            **bad,
            "bronze_append_flows": [
                {"source_format": "kafka", "source_details": {"subscribe": "ok"}},
                bad,
                {"source_format": "delta", "source_details": {"subscribe": "ignored"}},
            ],
            "bronze_cdc_apply_changes_flows": {"flows": [bad]},
        }
        errors = kafka_subscription_errors(row, "bronze")
        self.assertEqual(
            [error.split(":")[0] for error in errors],
            [
                "flow 7 source_details",
                "flow 7 bronze_append_flows[1].source_details",
                "flow 7 bronze_cdc_apply_changes_flows.flows[0].source_details",
            ],
        )
        self.assertEqual(kafka_subscription_errors(row, "silver"), [])

    def test_reader_options_are_checked_and_other_shapes_are_left_alone(self):
        row = {
            "source_format": "eventhub",
            "source_details": {"eventhub.name": "iot"},
            "bronze_reader_options": {"subscribePattern": "a.*"},
            "bronze_append_flows": ["bad", {"source_format": None}],
            "bronze_cdc_apply_changes_flows": {"flows": None},
        }
        errors = kafka_subscription_errors(row, "bronze")
        self.assertEqual(len(errors), 1)
        self.assertIn("flow <unknown> source_details: reader option `subscribePattern`", errors[0])


class ReaderOptionsTests(unittest.TestCase):
    """The options that reach Spark contain exactly one strategy."""

    def _strategies(self, options):
        return {k: v for k, v in options.items() if k in VALUES}

    def test_kafka_options(self):
        for option, value in VALUES.items():
            with self.subTest(option=option):
                options = PipelineReaders(
                    MagicMock(), "kafka",
                    {"kafka.bootstrap.servers": "broker:9092", option: value},
                    {"startingOffsets": "earliest", option.lower(): value},
                ).get_kafka_options()
                self.assertEqual(self._strategies(options), {option: value})
                self.assertNotIn("subscribepattern", options)
                self.assertEqual(options["startingOffsets"], "earliest")

    def test_eventhub_options(self):
        base = {
            "eventhub.namespace": "ns", "eventhub.port": "9093",
            "eventhub.accessKeyName": "consumer", "eventhub.secretsScopeName": "scope",
        }
        with patch.object(PipelineReaders, "get_db_utils"):
            for option, value in VALUES.items():
                with self.subTest(option=option):
                    options = PipelineReaders(
                        MagicMock(), "eventhub", {**base, option: value}, {}
                    ).get_eventhub_kafka_options()
                    self.assertEqual(self._strategies(options), {option: value})

    def test_conflict_fails_before_the_stream_loads(self):
        spark = MagicMock()
        reader = PipelineReaders(
            spark, "kafka",
            {"kafka.bootstrap.servers": "broker:9092", "subscribe": "a"},
            {"subscribePattern": "a.*"},
        )
        with self.assertRaisesRegex(ValueError, "conflicts with"):
            reader.read_kafka()
        spark.readStream.format.assert_not_called()


class ShippedConfigurationTests(unittest.TestCase):
    """Examples and integration templates cover every strategy in both formats."""

    def _load(self, directory, name):
        root = REPO_ROOT / directory
        json_rows = json.loads((root / "json" / f"{name}.template").read_text(encoding="utf-8"))
        yaml_rows = yaml.safe_load(
            (root / "yml" / f"{name}.template.yml").read_text(encoding="utf-8")
        )
        return json_rows, yaml_rows

    def test_examples_are_valid_and_match(self):
        json_rows, yaml_rows = self._load("examples", "kafka-subscription-onboarding")
        self.assertEqual(json_rows, yaml_rows)
        resolved = set()
        for row in json_rows:
            self.assertEqual(kafka_subscription_errors(row, "bronze"), [])
            resolved.update(
                (row["source_format"], option)
                for option in resolve_kafka_subscription(row["source_format"], row["source_details"])
            )
        self.assertEqual(resolved, set(itertools.product(("kafka", "eventhub"), VALUES)))

    def test_integration_templates_are_valid_once_rendered(self):
        json_rows, yaml_rows = self._load("integration_tests/conf", "kafka-onboarding")
        resolved = []
        for json_row, yaml_row in zip(json_rows, yaml_rows, strict=True):
            self.assertEqual(json_row["source_details"], yaml_row["source_details"])
            details = {
                key: value.replace("{kafka_source_topic}", "iot")
                for key, value in json_row["source_details"].items()
            }
            resolved.append(resolve_kafka_subscription("kafka", details))
        self.assertEqual(
            resolved,
            [{"subscribe": "iot"}, {"subscribePattern": "^iot$"}, {"assign": '{"iot":[0]}'}],
        )

    def test_kafka_integration_notebooks_are_valid_python(self):
        notebooks = REPO_ROOT / "integration_tests/notebooks/kafka_runners"
        for name in ("publish_events.py", "validate.py"):
            with self.subTest(name=name):
                source = (notebooks / name).read_text(encoding="utf-8")
                # %pip and similar magics are Databricks commands, not Python.
                ast.parse("\n".join(
                    "pass" if line.startswith("%") else line for line in source.splitlines()
                ))


if __name__ == "__main__":
    unittest.main()
