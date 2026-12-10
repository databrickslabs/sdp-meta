"""Tests for Spark-free quality onboarding validation."""

import unittest

from databricks.labs.sdp_meta.quality.onboarding_preflight import (
    collect_quality_configuration_errors,
    resolve_dqx_output_mode,
)


class QualityOnboardingPreflightTests(unittest.TestCase):
    def _row(self, **overrides):
        row = {
            "data_flow_id": "quality-1",
            "source_format": "cloudFiles",
            "bronze_quality_engine": "lakeflow",
            "bronze_quality_rules_path_dev": "rules.yml",
            "bronze_database_quarantine_dev": "bronze",
            "bronze_quarantine_table": "invalid_rows",
        }
        row.update(overrides)
        return row

    def _errors(self, row, *, env="dev", uc_enabled=True, supported=None):
        return collect_quality_configuration_errors(
            [row],
            env=env,
            uc_enabled=uc_enabled,
            supported_engines=supported,
        )

    def test_valid_quality_row_has_no_errors(self):
        self.assertEqual(self._errors(self._row()), [])

    def test_dqx_annotation_default_in_both_layers_without_a_target(self):
        for layer in ("bronze", "silver"):
            for mode in (None, "annotate"):
                with self.subTest(layer=layer, mode=mode):
                    row = {
                        f"{layer}_quality_engine": "dqx",
                        f"{layer}_quality_mode": mode,
                        f"{layer}_quality_rules_path_dev": "rules.yml",
                        f"{layer}_quarantine_table_properties": {},
                        f"{layer}_quarantine_table_cluster_by": [],
                        f"{layer}_quarantine_table_cluster_by_auto": False,
                    }
                    self.assertEqual(self._errors(row, uc_enabled=False), [])
                    self.assertEqual(
                        resolve_dqx_output_mode(row, layer, "dev", "dqx"), "annotate"
                    )

    def test_dqx_missing_mode_preserves_quarantine_including_partial_config(self):
        row = self._row(bronze_quality_engine="dqx")
        self.assertEqual(resolve_dqx_output_mode(row, "bronze", "dev", "dqx"), "quarantine")
        self.assertEqual(self._errors(row), [])
        row.pop("bronze_quarantine_table")
        self.assertIn("missing: bronze_quarantine_table", "\n".join(self._errors(row)))

    def test_dqx_mode_validates_targets_and_migration(self):
        rules = {"bronze_quality_engine": "dqx", "bronze_quality_rules_path_dev": "rules.yml"}
        cases = (
            (dict(rules, bronze_quality_mode="quarantine"), "requires complete quarantine target"),
            (dict(rules, bronze_quality_mode="drop"), "must be 'annotate' or 'quarantine'"),
            (dict(rules, bronze_quality_engine="lakeflow", bronze_quality_mode="annotate"), "only with DQX"),
            (self._row(bronze_quality_engine="dqx", bronze_quality_mode="annotate"), "cannot configure"),
            (dict(rules, bronze_quality_engine_migration="full_refresh"), "requires a quarantine output"),
        )
        for row, expected in cases:
            with self.subTest(row=row):
                self.assertIn(expected, "\n".join(self._errors(row)))

    def test_partial_quarantine_options_do_not_default_to_annotation(self):
        for field, value in (
            ("quarantine_table_properties", {"key": "value"}),
            ("quarantine_table_partitions", "id"),
            ("quarantine_row_filter", "ROW FILTER main.audit.allowed ON (id)"),
            ("quarantine_table_cluster_by_auto", True),
        ):
            with self.subTest(field=field):
                row = {
                    "bronze_quality_engine": "dqx",
                    "bronze_quality_rules_path_dev": "rules.yml",
                    f"bronze_{field}": value,
                }
                self.assertIn("requires complete quarantine target", "\n".join(self._errors(row)))
                row["bronze_quality_mode"] = " ANNOTATE "
                self.assertIn("cannot configure", "\n".join(self._errors(row)))

    def test_mode_is_normalized_before_persisting(self):
        row = self._row(bronze_quality_engine="dqx", bronze_quality_mode=" Quarantine ")
        self.assertEqual(self._errors(row), [])
        self.assertEqual(resolve_dqx_output_mode(row, "bronze", "dev", "dqx"), "quarantine")

    def test_common_contract_errors_are_aggregated(self):
        row = self._row(
            source_format="snapshot",
            bronze_quality_engine_migration="partial",
            bronze_append_flows=[{"name": "extra"}],
            bronze_quarantine_table="",
        )
        errors = "\n".join(self._errors(row))
        self.assertIn("snapshot sources", errors)
        self.assertIn("must be 'full_refresh'", errors)
        self.assertIn("does not support: bronze_append_flows", errors)
        self.assertIn("missing: bronze_quarantine_table", errors)

    def test_engine_is_required_for_orphan_quality_fields(self):
        row = self._row(bronze_quality_engine=None)
        errors = "\n".join(self._errors(row))
        self.assertIn("bronze_quality_engine is required", errors)

    def test_non_uc_requires_quarantine_path(self):
        errors = "\n".join(
            self._errors(self._row(), uc_enabled=False)
        )
        self.assertIn("bronze_quarantine_table_path_dev", errors)

    def test_any_environment_mode_discovers_suffixes(self):
        self.assertEqual(self._errors(self._row(), env=None), [])

    def test_external_engine_is_core_valid_but_can_be_ui_restricted(self):
        row = self._row(bronze_quality_engine="external")
        self.assertEqual(self._errors(row), [])
        restricted = "\n".join(
            self._errors(
                row, supported=("lakeflow", "dqx")
            )
        )
        self.assertIn("must be one of", restricted)

    def test_engine_names_are_case_insensitive(self):
        row = self._row(bronze_quality_engine="DQX")
        self.assertEqual(
            self._errors(row, supported=("lakeflow", "dqx")),
            [],
        )

    def test_layer_scope_ignores_unselected_layer_errors(self):
        row = self._row(
            silver_quality_engine="lakeflow",
            silver_quality_rules_path_dev=None,
        )
        self.assertTrue(
            any("silver_quality_rules_path" in error
                for error in self._errors(row))
        )
        self.assertEqual(
            collect_quality_configuration_errors(
                [row],
                env="dev",
                uc_enabled=True,
                layers=("bronze",),
            ),
            [],
        )

    def test_snapshot_ingestion_does_not_reject_silver_quality(self):
        row = {
            "data_flow_id": "silver-snapshot",
            "source_format": "snapshot",
            "silver_quality_engine": "lakeflow",
            "silver_quality_rules_path_dev": "rules.yml",
            "silver_database_quarantine_dev": "silver",
            "silver_quarantine_table": "invalid_rows",
        }
        errors = collect_quality_configuration_errors(
            [row],
            env="dev",
            uc_enabled=True,
            layers=("silver",),
        )
        self.assertEqual(errors, [])

    def test_silver_cluster_alias_conflict_is_rejected(self):
        row = {
            "data_flow_id": "quality-1",
            "silver_quality_engine": "lakeflow",
            "silver_quality_rules_path_dev": "rules.yml",
            "silver_database_quarantine_dev": "silver",
            "silver_quarantine_table": "invalid_rows",
            "silver_quarantine_table_cluster_by": ["id"],
            "silver_quarantine_cluster_by": ["email"],
        }
        errors = "\n".join(self._errors(row))
        self.assertIn(
            "Conflicting silver_quarantine_table_cluster_by", errors
        )


if __name__ == "__main__":
    unittest.main()
