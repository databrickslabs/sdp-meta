# Databricks notebook source
# Phase 2 validator -- runs AFTER the pipeline has migrated to v0.2.0
# AND a fresh incremental cycle has consumed the Phase 2 seed batch.
#
# Three classes of assertions:
#
#   (1) Data preservation. Every row Phase 1 wrote must still be there.
#       We compare against the per-table counts the Phase 1 validator
#       persisted to a UC volume scratch file.
#   (2) Incremental growth. Phase 2 fed N new customer rows and M new
#       transaction rows into the watched source paths; bronze must
#       grow by AT LEAST those row deltas (DQE may quarantine some, so
#       we use >= rather than ==).
#   (3) Schema compatibility. The dataflowspec persisted by v0.0.10
#       must read cleanly through v0.2.0's ``BronzeDataflowSpec`` /
#       ``SilverDataflowSpec`` dataclasses, with new v0.1.0 fields
#       materialized with the exact defaults for the exercised path:
#       read-time backfills use ``None``; target onboarding persists
#       ``clusterByAuto=False`` and ``cdcApplyChangesFlowsSchemas={}``;
#       explicit Phase 2 schema-evolution onboarding persists
#       ``clusterByAuto=True``.
#
# Together (1)+(2)+(3) prove the customer-pipeline-doesn't-break
# contract end-to-end: same job, same notebook, same dataflowspec --
# the pipeline was migrated in place, and v0.0.10's persisted state is fully
# consumable by v0.2.0.
#
# This notebook is a regular jobs ``notebook_task`` -- not a DLT
# runner -- so it doesn't get the wheel for free from the pipeline's
# pipeline configuration. We install the target main wheel explicitly
# at the top of cell 1 so cell 2's canonical imports have the package on
# sys.path. Every other path in the notebook lives below the install
# in cell 2 so it sees the freshly-installed package.
target_main_whl = dbutils.widgets.get("target_main_whl")
%pip install $target_main_whl  # noqa: E999

# COMMAND ----------

import json
import pandas as pd

run_id = dbutils.widgets.get("run_id")
uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
sdp_meta_schema = dbutils.widgets.get("sdp_meta_schema")
output_file_path = dbutils.widgets.get("output_file_path")
uc_volume_path = dbutils.widgets.get("uc_volume_path").rstrip("/")
phase2_customer_delta = int(dbutils.widgets.get("phase2_customer_delta"))
phase2_transaction_delta = int(dbutils.widgets.get("phase2_transaction_delta"))
source_profile = dbutils.widgets.get("source_profile")
source_ref = dbutils.widgets.get("source_ref")
target_ref = dbutils.widgets.get("target_ref")
phase2_append_onboarding = (
    dbutils.widgets.get("phase2_append_onboarding").lower() == "true"
)

log_list = []
log_list.append(
    f"Backward-compat Phase 2 ({source_ref} -> {target_ref}) validation starting."
)
# Validation contract: run_backward_compat_tests.py scans persisted report cells
# for the exact "Failed!" marker. Keep that wording on every failure written
# to log_list; checks that raise directly are enforced by the failed task.

# (1) Read Phase 1 counts back.
phase1_counts_path = f"{uc_volume_path}/tmp/backward_compat_phase1_counts_{run_id}.json"
phase1_raw = dbutils.fs.head(phase1_counts_path, 1024 * 1024)
phase1_counts = json.loads(phase1_raw)
log_list.append(f"Loaded Phase 1 counts: {phase1_counts}")

# (2) Delta budgets (incremental rows fed into the watched source paths
# at the start of Phase 2). Bronze must grow by AT LEAST the delta;
# silver follows bronze (CDC + dedup may shrink the silver delta below
# the bronze delta, so we use >= for bronze and >0 for silver).
budgets = {
    f"{uc_catalog_name}.{bronze_schema}.customers": phase2_customer_delta,
    f"{uc_catalog_name}.{bronze_schema}.transactions": phase2_transaction_delta,
}
for table, expected_delta in budgets.items():
    actual = spark.sql(f"SELECT count(*) AS cnt FROM {table}").collect()[0].cnt
    prior = phase1_counts.get(table, 0)
    growth = int(actual) - int(prior)
    if growth >= expected_delta:
        log_list.append(
            f"Phase2 bronze growth {table}: prior={prior} actual={actual} "
            f"delta={growth} expected>={expected_delta}. Passed!"
        )
    else:
        log_list.append(
            f"Phase2 bronze growth {table}: prior={prior} actual={actual} "
            f"delta={growth} expected>={expected_delta}. Failed!"
        )

# Silver tables must at least retain Phase 1 rows. CDC apply_changes can
# both grow and shrink silver counts under fresh batches (dedup), so
# the strict invariant is "row count must not regress to below Phase 1
# baseline" -- not "must equal Phase 1 + delta".
silver_tables = [
    f"{uc_catalog_name}.{silver_schema}.customers",
    f"{uc_catalog_name}.{silver_schema}.transactions",
]
for table in silver_tables:
    actual = int(spark.sql(f"SELECT count(*) AS cnt FROM {table}").collect()[0].cnt)
    prior = int(phase1_counts.get(table, 0))
    # Silver `customers` is an append flow target -> count must grow.
    # Silver `transactions` is CDC SCD-1 -> count may stay flat (dedup
    # rewrote the same keys). In both cases, count must NOT drop.
    if actual >= prior:
        log_list.append(
            f"Phase2 silver retention {table}: prior={prior} actual={actual}. Passed!"
        )
    else:
        log_list.append(
            f"Phase2 silver retention {table}: prior={prior} actual={actual}. "
            "Failed!"
        )

# (3) Schema-compatibility check: load SOURCE's persisted dataflowspec
# rows through TARGET's canonical dataclasses. Legacy sources must receive
# the documented field backfills; current sources retain their row shape.
log_list.append(
    f"Verifying {source_ref} persisted dataflowspec rows are consumable "
    f"by {target_ref}..."
)

bronze_table = f"{uc_catalog_name}.{sdp_meta_schema}.bronze_dataflowspec"
silver_table = f"{uc_catalog_name}.{sdp_meta_schema}.silver_dataflowspec"


def expected_append_spec_ids(layer):
    """Derive exact expected IDs from this run's actual onboarding inputs."""
    filenames = [f"backward_compat_onboarding_{run_id}.json"]
    if layer == "bronze":
        # A2 is onboarded bronze-only during Phase 1.
        filenames.append(f"backward_compat_onboarding_A2_{run_id}.json")
    expected_ids = {"schema-evolution-new"}
    for filename in filenames:
        rows = json.loads(dbutils.fs.head(
            f"{uc_volume_path}/integration_tests/conf/json/{filename}",
            1024 * 1024,
        ))
        expected_ids.update(
            str(row["data_flow_id"])
            for row in rows
            if row.get(f"{layer}_table")
        )
    return expected_ids


if phase2_append_onboarding:
    expected_new_fields = {
        bronze_table: {
            "clusterByAuto",
            "cdcApplyChangesFlows",
            "cdcApplyChangesFlowsSchemas",
            "rowFilter",
            "quarantineRowFilter",
        },
        silver_table: {
            "clusterByAuto",
            "cdcApplyChangesFlows",
            "rowFilter",
            "quarantineRowFilter",
        },
    }
    for table, expected_fields in expected_new_fields.items():
        physical_fields = set(spark.read.table(table).columns)
        missing = expected_fields - physical_fields
        status = "Passed" if not missing else "Failed"
        log_list.append(
            f"Phase2 additive schema evolution {table}: "
            f"missing={sorted(missing)}. {status}!"
        )

    phase1_audit_path = (
        f"{uc_volume_path}/tmp/"
        f"backward_compat_phase1_spec_audit_{run_id}.json"
    )
    phase1_spec_audit = json.loads(
        dbutils.fs.head(phase1_audit_path, 1024 * 1024)
    )
    for layer, table in (
        ("bronze", bronze_table),
        ("silver", silver_table),
    ):
        physical_rows = spark.read.table(table).collect()
        rows = {row.dataFlowId: row for row in physical_rows}
        inserted = rows.get("schema-evolution-new")
        inserted_ok = (
            inserted is not None and inserted.clusterByAuto is True
        )
        inserted_status = "Passed" if inserted_ok else "Failed"
        log_list.append(
            f"Phase2 {layer} new schema-evolution row retained current "
            f"field values. {inserted_status}!"
        )

        existing = rows.get("100")
        expected_audit = phase1_spec_audit[layer]
        audit_ok = (
            existing is not None
            and existing.createDate.isoformat()
            == expected_audit["createDate"]
            and existing.createdBy == expected_audit["createdBy"]
        )
        audit_status = "Passed" if audit_ok else "Failed"
        log_list.append(
            f"Phase2 {layer} existing row retained create audit fields. "
            f"{audit_status}!"
        )

        expected_ids = expected_append_spec_ids(layer)
        expected_count = len(expected_ids)
        count_status = (
            "Passed"
            if len(physical_rows) == expected_count and set(rows) == expected_ids
            else "Failed"
        )
        log_list.append(
            f"Phase2 {layer} append onboarding is idempotent: "
            f"row_count={len(physical_rows)} expected={expected_count} "
            f"missing_ids={sorted(expected_ids - set(rows))} "
            f"unexpected_ids={sorted(set(rows) - expected_ids)}. "
            f"{count_status}!"
        )

try:
    from databricks.labs.sdp_meta.dataflow_spec import (
        BronzeDataflowSpec,
        DataflowSpecUtils,
        SilverDataflowSpec,
    )
    import_surface = "databricks.labs.sdp_meta"
    log_list.append(
        "Imported BronzeDataflowSpec/SilverDataflowSpec via "
        f"{import_surface}. Passed!"
    )
except Exception as exc:
    # Capture the full traceback so DLT-runtime-specific failures
    # (e.g. a top-level statement in cli.py iterating over a config
    # that's None on serverless) are debuggable from the persisted
    # log without re-running the job to read driver stdout.
    import traceback as _tb
    tb_text = _tb.format_exc()
    log_list.append(
        f"Failed to import target dataflow spec: "
        f"{type(exc).__name__}: {exc}. Failed!"
    )
    log_list.append(f"  traceback: {tb_text}")
    BronzeDataflowSpec = SilverDataflowSpec = DataflowSpecUtils = None

legacy_defaults_contract = (
    "path-specific Phase 2 append-onboarding/read defaults"
    if phase2_append_onboarding
    else "read-time None backfills"
)


def expected_legacy_defaults(data_flow_group, *, bronze):
    """Return exact defaults for rows touched by each Phase 2 path."""
    phase2_reonboarded = (
        phase2_append_onboarding
        and data_flow_group in ("A1", "schema_evolution")
    )
    if phase2_reonboarded:
        cluster_by_auto = True
        cdc_schemas = {}
    else:
        # A2 is written in Phase 1 and is not part of either Phase 2
        # onboarding input, so schema evolution leaves its values null.
        cluster_by_auto = None
        cdc_schemas = None

    expected = {
        "rowFilter": None,
        "quarantineRowFilter": None,
        "cdcApplyChangesFlows": None,
        "clusterByAuto": cluster_by_auto,
    }
    if bronze:
        expected["cdcApplyChangesFlowsSchemas"] = cdc_schemas
    return expected

if BronzeDataflowSpec is not None:
    # Bronze: confirm every persisted row materializes into a
    # dataclass without TypeError, with the new v0.1.0 fields
    # backfilled to their documented defaults via
    # DataflowSpecUtils.populate_additional_df_cols (the same helper
    # the runtime path uses).
    #
    # populate_additional_df_cols expects a per-row dict (it calls
    # ``onboarding_row_dict.keys()`` internally) -- not a Spark
    # DataFrame. Spark Connect serverless rejects ``DataFrame.keys()``
    # with PySparkAttributeError, so we MUST collect rows first and
    # call the helper per-dict, mirroring how
    # ``DataflowSpecUtils.get_bronze_dataflow_spec`` consumes it
    # internally (see ``dataflow_spec.py:380-389``).
    bronze_rows = [r.asDict() for r in spark.read.table(bronze_table).collect()]
    bronze_rows = [
        DataflowSpecUtils.populate_additional_df_cols(
            r, DataflowSpecUtils.additional_bronze_df_columns
        )
        for r in bronze_rows
    ]
    rows = bronze_rows
    bronze_ok = 0
    for row in rows:
        try:
            spec = BronzeDataflowSpec(**row)
        except Exception as exc:
            log_list.append(
                f"BronzeDataflowSpec from row dataFlowId={row.get('dataFlowId')} "
                f"failed: {exc}. Failed!"
            )
            continue
        if source_profile != "legacy":
            bronze_ok += 1
            continue
        expected_defaults = expected_legacy_defaults(
            spec.dataFlowGroup, bronze=True
        )
        defaults_ok = all(
            getattr(spec, field_name, "MISSING") == expected
            for field_name, expected in expected_defaults.items()
        )
        if defaults_ok:
            bronze_ok += 1
        else:
            actuals = {
                field_name: getattr(spec, field_name, "MISSING")
                for field_name in expected_defaults
            }
            log_list.append(
                f"BronzeDataflowSpec dataFlowId={spec.dataFlowId} "
                f"defaults wrong for {legacy_defaults_contract}: "
                f"expected={expected_defaults}, actual={actuals}. Failed!"
            )
    if bronze_ok == len(rows):
        contract = (
            legacy_defaults_contract
            if source_profile == "legacy"
            else "current-shape fields preserved"
        )
        log_list.append(
            f"BronzeDataflowSpec backward-compat: {bronze_ok}/{len(rows)} rows "
            f"materialized with {contract}. Passed!"
        )
    else:
        log_list.append(
            f"BronzeDataflowSpec backward-compat: only {bronze_ok}/{len(rows)} OK. Failed!"
        )

    # Same per-row pattern as bronze above -- pass dicts, not the
    # DataFrame, because Spark Connect serverless doesn't expose
    # ``DataFrame.keys()`` and ``populate_additional_df_cols`` calls
    # ``onboarding_row_dict.keys()`` internally.
    silver_rows = [r.asDict() for r in spark.read.table(silver_table).collect()]
    silver_rows = [
        DataflowSpecUtils.populate_additional_df_cols(
            r, DataflowSpecUtils.additional_silver_df_columns
        )
        for r in silver_rows
    ]
    rows = silver_rows
    silver_ok = 0
    for row in rows:
        try:
            spec = SilverDataflowSpec(**row)
        except Exception as exc:
            log_list.append(
                f"SilverDataflowSpec from row dataFlowId={row.get('dataFlowId')} "
                f"failed: {exc}. Failed!"
            )
            continue
        if source_profile != "legacy":
            silver_ok += 1
            continue
        # Silver has the same path-specific defaults as bronze, minus
        # ``cdcApplyChangesFlowsSchemas`` (silver has no per-flow schemas).
        expected_defaults = expected_legacy_defaults(
            spec.dataFlowGroup, bronze=False
        )
        defaults_ok = all(
            getattr(spec, field_name, "MISSING") == expected
            for field_name, expected in expected_defaults.items()
        )
        if defaults_ok:
            silver_ok += 1
        else:
            actuals = {
                field_name: getattr(spec, field_name, "MISSING")
                for field_name in expected_defaults
            }
            log_list.append(
                f"SilverDataflowSpec dataFlowId={spec.dataFlowId} "
                f"defaults wrong for {legacy_defaults_contract}: "
                f"expected={expected_defaults}, actual={actuals}. Failed!"
            )
    if silver_ok == len(rows):
        contract = (
            legacy_defaults_contract
            if source_profile == "legacy"
            else "current-shape fields preserved"
        )
        log_list.append(
            f"SilverDataflowSpec backward-compat: {silver_ok}/{len(rows)} rows "
            f"materialized with {contract}. Passed!"
        )
    else:
        log_list.append(
            f"SilverDataflowSpec backward-compat: only {silver_ok}/{len(rows)} OK. Failed!"
        )

pd.DataFrame(log_list).to_csv(output_file_path)
