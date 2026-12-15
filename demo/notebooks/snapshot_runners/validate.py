# Databricks notebook source
import pandas as pd
from pyspark.sql import functions as F

run_id = dbutils.widgets.get("run_id")
uc_enabled = dbutils.widgets.get("uc_enabled").strip().lower() == "true"
uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
output_file_path = dbutils.widgets.get("output_file_path")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
sdp_meta_schema = dbutils.widgets.get("sdp_meta_schema")
log_list = []

# Assumption is that to get to this notebook Bronze and Silver completed successfully
log_list.append("Completed Bronze Eventhub DLT Pipeline.")

UC_TABLES = {
    f"{uc_catalog_name}.{bronze_schema}.products": 20,
    f"{uc_catalog_name}.{bronze_schema}.stores": 2,
    f"{uc_catalog_name}.{silver_schema}.products": 20,
    f"{uc_catalog_name}.{silver_schema}.stores": 2
}

log_list.append("Validating DLT EVenthub Bronze Table Counts...")
for table, counts in UC_TABLES.items():
    query = spark.sql(f"SELECT count(*) as cnt FROM {table}")
    cnt = query.collect()[0].cnt

    log_list.append(f"Validating Counts for Table {table}.")
    try:
        assert int(cnt) >= counts
        log_list.append(f"Expected >= {counts} Actual: {cnt}. Passed!")
    except AssertionError:
        log_list.append(f"Expected > {counts} Actual: {cnt}. Failed!")

# Counts alone cannot detect an upload into the wrong source table.
# Resolve the owned fixture root from the actual onboarded stores flow.
stores_spec = (
    spark.table(f"{uc_catalog_name}.{sdp_meta_schema}.bronze_dataflowspec_cdc")
    .where(F.col("targetDetails.table") == "stores")
    .select("sourceDetails.path")
    .first()
)
snapshot_root = stores_spec[0].rsplit("/stores/LOAD_", 1)[0]
for table in ("products", "stores"):
    expected = spark.read.option("header", "true").csv(
        f"{snapshot_root}/{table}/LOAD_3.csv"
    )
    for schema in (bronze_schema, silver_schema):
        actual = spark.table(f"{uc_catalog_name}.{schema}.{table}")
        if table == "products":
            actual = actual.where(F.col("__END_AT").isNull())
        actual = actual.select(*expected.columns)
        if actual.exceptAll(expected).count() or expected.exceptAll(actual).count():
            log_list.append(f"{schema}.{table}: latest snapshot contents Failed!")
        else:
            log_list.append(f"{schema}.{table}: latest snapshot contents Passed!")

pd_df = pd.DataFrame(log_list)
pd_df.to_csv(output_file_path)

failures = [line for line in log_list if "Failed!" in line]
if failures:
    raise AssertionError(
        "Snapshot demo validation failed:\n" + "\n".join(failures)
    )
