# Databricks notebook source
sdp_meta_whl = spark.conf.get("sdp_meta_whl")
%pip install $sdp_meta_whl # noqa : E999

# COMMAND ----------

layer = spark.conf.get("layer", None)

from databricks.labs.sdp_meta.dataflow_pipeline import DataflowPipeline
from pyspark.sql.functions import current_timestamp


def add_processing_timestamp(input_df, _dataflow_spec):
    return input_df.withColumn("processing_ts", current_timestamp())


# The table is written by the handler, not managed by the pipeline.
foreach_batch_table = (
    spark.conf.get("bronze.dataflowspecTable", "").rpartition(".")[0]
    + ".customers_foreach_batch"
)


def append_customers(batch_df, batch_id):
    # txnAppId and txnVersion let Delta skip a batch that is retried.
    (
        batch_df.write.format("delta")
        .mode("append")
        .option("txnAppId", "customers_foreach_batch_sink")
        .option("txnVersion", batch_id)
        .saveAsTable(foreach_batch_table)
    )


DataflowPipeline.invoke_dlt_pipeline(
    spark,
    layer,
    bronze_custom_transform_func=add_processing_timestamp,
    bronze_foreach_batch_handlers={"append_customers": append_customers},
)
