# Databricks notebook source
# MAGIC %md
# MAGIC # SDP-META + DQX validation
# MAGIC
# MAGIC Both flows read the same eight source rows. Annotation keeps all
# MAGIC rows and diagnostics in one table. Quarantine splits the results:
# MAGIC warning-only rows appear in both valid and quarantine outputs.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("uc_catalog_name", "")
dbutils.widgets.text("bronze_schema", "")

uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
bronze_schema = dbutils.widgets.get("bronze_schema")
valid_table = f"{uc_catalog_name}.{bronze_schema}.customers_valid"
annotated_table = f"{uc_catalog_name}.{bronze_schema}.customers_annotated"
quarantine_table = (
    f"{uc_catalog_name}.{bronze_schema}.customers_quarantine"
)

# COMMAND ----------

valid_df = spark.table(valid_table)
quarantine_df = spark.table(quarantine_table)
annotated_df = spark.table(annotated_table)

has_error = F.coalesce(F.size("_errors"), F.lit(0)) > 0
has_warning = F.coalesce(F.size("_warnings"), F.lit(0)) > 0

actual = {
    "annotated_total": annotated_df.count(),
    "annotated_clean": annotated_df.where(~has_error & ~has_warning).count(),
    "annotated_error": annotated_df.where(has_error).count(),
    "annotated_warning_only": annotated_df.where(~has_error & has_warning).count(),
    "valid": valid_df.count(),
    "quarantine": quarantine_df.count(),
    "error": quarantine_df.where(has_error).count(),
    "warning_only": quarantine_df.where(~has_error & has_warning).count(),
}
expected = {
    "annotated_total": 8,
    "annotated_clean": 5,
    "annotated_error": 2,
    "annotated_warning_only": 1,
    "valid": 6,
    "quarantine": 3,
    "error": 2,
    "warning_only": 1,
}

print(f"DQX demo counts: {actual}")
failures = [
    f"{name}: expected={expected[name]}, actual={actual[name]}"
    for name in expected
    if actual[name] != expected[name]
]
if failures:
    raise AssertionError(
        "SDP-META DQX demo validation failed:\n  - "
        + "\n  - ".join(failures)
    )

assert not spark.catalog.tableExists(f"{annotated_table}_quarantine")
assert not {"_errors", "_warnings", "_dq_info"}.intersection(valid_df.columns)

print("Annotation: all customers with diagnostics")
display(annotated_df.select("customer_id", "email", "status", "_errors", "_warnings"))
print("Quarantine: flagged customers with diagnostics")
display(quarantine_df.select("customer_id", "email", "status", "_errors", "_warnings"))
print("SDP-META DQX demo validation passed.")
