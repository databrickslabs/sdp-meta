# Databricks notebook source
# MAGIC %md
# MAGIC # Pre-pipeline: create the row-filter UDF and Delta sink destinations
# MAGIC
# MAGIC The cloudfiles integration suite declares
# MAGIC `bronze_row_filter` / `silver_row_filter` on the `customers` flow that
# MAGIC reference `<uc_catalog_name>.<bronze_schema>.customer_op_filter(operation)`.
# MAGIC The pipeline cannot create the bronze/silver target tables until this UDF
# MAGIC exists, so this runner notebook is wired as a pre-step before the bronze
# MAGIC pipeline task in `run_integration_tests.py::create_workflow_spec`.
# MAGIC
# MAGIC Predicate (reader-time):
# MAGIC   * admins (CI service principal) → all rows
# MAGIC   * everyone else → only rows whose `operation` is `APPEND` or `UPDATE`
# MAGIC     (DELETE rows are hidden)
# MAGIC
# MAGIC Full visibility depends on the existing account-group predicate below;
# MAGIC workspace-admin membership alone does not grant it. Existing count
# MAGIC assertions remain report-only and may vary with the run identity.

# COMMAND ----------

import json

dbutils.widgets.text("uc_catalog_name", "")
dbutils.widgets.text("bronze_schema", "")
dbutils.widgets.text("silver_schema", "")
dbutils.widgets.text("sdp_meta_schema", "")

uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
sdp_meta_schema = dbutils.widgets.get("sdp_meta_schema")

if not all((uc_catalog_name, bronze_schema, silver_schema, sdp_meta_schema)):
    raise ValueError(
        "Catalog, Bronze, Silver, and SDP-META schema widgets must be supplied."
    )

# COMMAND ----------

# Schemas are pre-created by initialize_uc_resources(); the catalog is supplied
# by the caller and must already exist (see README). We only need to publish
# the UDF here.
spark.sql(
    f"""
    CREATE OR REPLACE FUNCTION
        {uc_catalog_name}.{bronze_schema}.customer_op_filter(op STRING)
    RETURNS BOOLEAN
    RETURN
        is_account_group_member('admins')
        OR op IS NULL
        OR op IN ('APPEND', 'UPDATE')
    """
)

print(
    f"Row filter UDF ready at "
    f"`{uc_catalog_name}.{bronze_schema}.customer_op_filter`."
)

# COMMAND ----------


def prepare_delta_sink_compatibility(spark, catalog, bronze, silver, meta):
    """Create destinations and simulate already-persisted pre-#542 options.

    The historical wheel could onboard lowercase options but could not run
    these sinks correctly. Seed its persisted JSON shape after onboarding,
    then let the real pipelines consume it without any re-onboarding.
    """
    for layer, schema in (("bronze", bronze), ("silver", silver)):
        for suffix in ("archive", "legacy_archive"):
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {catalog}.{schema}.customers_sink_{suffix} "
                "(id STRING) USING DELTA"
            )
        table = f"{catalog}.{meta}.{layer}_dataflowspec_cdc"
        rows = spark.sql(
            f"SELECT sinks FROM {table} WHERE dataFlowId = '100' AND dataFlowGroup = 'A1'"
        ).collect()
        assert len(rows) == 1, f"Expected one customers spec in {table}"
        sinks = json.loads(rows[0].sinks)
        legacy_name = f"{layer}_customers_legacy_sink"
        legacy_sink = next((sink for sink in sinks if sink.get("name") == legacy_name), None)
        if legacy_sink is None:
            raise ValueError(f"Expected saved legacy Delta sink '{legacy_name}' in {table}")
        options = json.loads(legacy_sink["options"])
        # Accept the seeded spelling on task retries.
        if "tableName" in options:
            options["tablename"] = options.pop("tableName")
        assert options["tablename"] == f"{catalog}.{schema}.customers_sink_legacy_archive"
        legacy_sink["options"] = json.dumps(options)
        spark.sql(
            f"UPDATE {table} SET sinks = :sinks WHERE dataFlowId = '100' AND dataFlowGroup = 'A1'",
            args={"sinks": json.dumps(sinks)},
        )
        print(f"Seeded {layer} legacy tablename in saved specs; no re-onboarding before pipeline execution.")


prepare_delta_sink_compatibility(spark, uc_catalog_name, bronze_schema, silver_schema, sdp_meta_schema)
