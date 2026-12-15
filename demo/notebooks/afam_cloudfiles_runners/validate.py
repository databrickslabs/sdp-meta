# Databricks notebook source
import pandas as pd

run_id = dbutils.widgets.get("run_id")
uc_enabled = dbutils.widgets.get("uc_enabled").strip().lower() == "true"
uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
output_file_path = dbutils.widgets.get("output_file_path")
log_list = []

# Assumption is that to get to this notebook Bronze and Silver completed successfully
log_list.append("Completed Bronze DLT Pipeline.")
log_list.append("Completed Silver DLT Pipeline.")

UC_TABLES = {
    f"{uc_catalog_name}.{bronze_schema}.transactions": 10002,
    f"{uc_catalog_name}.{bronze_schema}.transactions_quarantine": 6,
    f"{uc_catalog_name}.{bronze_schema}.customers": 51453,
    f"{uc_catalog_name}.{bronze_schema}.customers_quarantine": 256,
    f"{uc_catalog_name}.{silver_schema}.transactions": 8759,
    f"{uc_catalog_name}.{silver_schema}.customers": 73212,
}

is_admin = spark.sql(
    "SELECT is_account_group_member('admins') AS is_admin"
).first().is_admin
if not is_admin:
    # The shipped primary/append customer files contain 3047/2976 DELETE
    # events; the independent Delta append source contains another 2618.
    # The customer_op_filter UDF intentionally hides these from readers.
    UC_TABLES[f"{uc_catalog_name}.{bronze_schema}.customers"] -= 3047 + 2976
    UC_TABLES[f"{uc_catalog_name}.{silver_schema}.customers"] -= 3047 + 2976 + 2618


log_list.append("Validating Lakeflow Spark Declarative Pipeline Bronze and Silver Table Counts...")
for table, counts in UC_TABLES.items():
    query = spark.sql(f"SELECT count(*) as cnt FROM {table}")
    cnt = query.collect()[0].cnt

    log_list.append(f"Validating Counts for Table {table}.")
    try:
        assert int(cnt) == counts
        log_list.append(f"Expected: {counts} Actual: {cnt}. Passed!")
    except AssertionError:
        log_list.append(f"Expected: {counts} Actual: {cnt}. Failed!")

pd_df = pd.DataFrame(log_list)
pd_df.to_csv(output_file_path)

failures = [line for line in log_list if "Failed!" in line]
if failures:
    raise AssertionError(
        "Append-flow demo validation failed:\n" + "\n".join(failures)
    )
