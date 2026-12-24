---
id: dlt-sink
title: DLT Sink
sidebar_position: 6
---

# DLT Sink

The DLT Sink feature writes pipeline output to an external Delta table or Kafka topic outside the pipeline's managed storage. SDP-META maps `bronze_sink` and `silver_sink` directly to the Declarative Pipeline Sink API.

![Delta sink](/img/dlt_delta_sink.png)

![Kafka sink](/img/dlt_kafka_sink.png)

![Sink demo overview](/img/dlt_demo_sink.png)

## `bronze_sink` configuration

### Delta sink

```json
{
  "bronze_sink": {
    "name": "bronze_sink",
    "format": "delta",
    "options": {
      "tableName": "my_catalog.my_schema.my_external_table"
    }
  }
}
```

### Kafka sink

```json
{
  "bronze_sink": {
    "name": "bronze_sink",
    "format": "kafka",
    "options": {
      "kafka.bootstrap.servers": "broker-host:9092",
      "subscribe": "my-output-topic"
    }
  }
}
```

## `silver_sink` configuration

Same structure as `bronze_sink`:

```json
{
  "silver_sink": {
    "name": "silver_sink",
    "format": "delta",
    "options": {
      "tableName": "my_catalog.my_schema.my_silver_external_table"
    }
  }
}
```

## ForEachBatch sink

Use a `foreachBatch` sink to run your own Python function on every micro-batch, for example to `MERGE` into a Delta table, write to several tables, or write to a system without a streaming connector. It uses the [Lakeflow ForEachBatch sink](https://docs.databricks.com/aws/en/ldp/for-each-batch).

**1. Name the handler in the onboarding file.** `bronze_sinks` and `silver_sinks` both accept it:

```json
"bronze_sinks": [
  {
    "name": "customers_upsert",
    "format": "foreachBatch",
    "options": { "handler": "upsert_customers" },
    "select_exp": ["id", "email"],
    "where_clause": "id IS NOT NULL"
  }
]
```

**2. Pass the function from the pipeline notebook**, keyed by that handler name. It receives the micro-batch DataFrame and the batch ID:

```python
from databricks.labs.sdp_meta.dataflow_pipeline import DataflowPipeline


def upsert_customers(batch_df, batch_id):
    batch_df.dropDuplicates(["id"]).createOrReplaceTempView("customer_updates")
    batch_df.sparkSession.sql("""
        MERGE INTO my_catalog.my_schema.customers_current AS target
        USING customer_updates AS source ON target.id = source.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


DataflowPipeline.invoke_dlt_pipeline(
    spark,
    layer,
    bronze_foreach_batch_handlers={"upsert_customers": upsert_customers},
)
```

Use `silver_foreach_batch_handlers` for `silver_sinks`. Several sinks can share one handler.

Things to know:

- `handler` is required and is the only option. Handler names are case-sensitive. A name with no matching function stops the pipeline before any data is processed.
- The pipeline does not create, track or clean up what the handler writes. In the example above, `customers_current` must already exist.
- A batch can run again after a failure, so make the write idempotent. Use `MERGE`, or for Delta appends set `txnAppId` and use `batch_id` as `txnVersion`.
- A full refresh starts again from batch `0` and does not clear your target. Clear it yourself, and change `txnAppId` if you use one; otherwise Delta skips the new batches as duplicates.
- Keep the function serializable: do not use open connections, file handles or `dbutils` from outside it. Read secrets and parameters into plain variables first.

`examples/json/foreach-batch-sink-onboarding.template` and its YAML version contain a complete flow.

## Sink object fields

| Field | Type | Required | Description |
|---|---|---|---|
| `name` | string | Yes | Logical name for the sink |
| `format` | string | Yes | `delta`, `kafka`, `eventhub` or `foreachBatch` |
| `options` | object | Yes | Format-specific options |

**Delta sink options:**

| Option | Description |
|---|---|
| `tableName` | Fully qualified table name: `catalog.schema.table` |

**ForEachBatch sink options:**

| Option | Description |
|---|---|
| `handler` | Name of a function passed in `bronze_foreach_batch_handlers` or `silver_foreach_batch_handlers` |

**Kafka sink options:**

| Option | Description |
|---|---|
| `kafka.bootstrap.servers` | Comma-separated broker addresses |
| `subscribe` | Target Kafka topic name |

## Full example

```json
[
  {
    "data_flow_id": "1",
    "data_flow_group": "orders_group",
    "source_format": "cloudFiles",
    "source_details": {
      "source_schema_path": "/Volumes/my_catalog/my_schema/my_volume/schema/orders.ddl",
      "source_path_dev": "s3://my-bucket/landing/orders/"
    },
    "bronze_catalog_dev": "my_catalog",
    "bronze_database_dev": "retail_bronze",
    "bronze_table": "orders_bronze",
    "bronze_sink": {
      "name": "bronze_sink",
      "format": "delta",
      "options": {
        "tableName": "external_catalog.archive_schema.orders_archive"
      }
    },
    "silver_catalog_dev": "my_catalog",
    "silver_database_dev": "retail_silver",
    "silver_table": "orders_silver",
    "silver_transformation_json_prod": "/Volumes/my_catalog/my_schema/my_volume/conf/silver_transformations.json",
    "silver_sink": {
      "name": "silver_sink",
      "format": "kafka",
      "options": {
        "kafka.bootstrap.servers": "broker-host:9092",
        "subscribe": "orders-processed"
      }
    }
  }
]
```

## Related

- [Declarative Pipeline Sink API](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink)
- [Onboarding File Fields — `bronze_sink` and `silver_sink`](../reference/onboarding-fields#bronze-layer-fields)
