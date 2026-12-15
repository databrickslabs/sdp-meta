# Databricks notebook source
"""Generate or verify the deterministic retail data for the at-scale DAB job."""

import json


TABLE_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "stores": "store_id",
    "transactions": "transaction_id",
}


def fixture_sizes(transaction_rows):
    if transaction_rows < 1:
        raise ValueError("transaction_rows must be positive")
    return {
        "customers": min(100_000, max(1, transaction_rows // 10)),
        "products": min(1_000, transaction_rows),
        "stores": min(100, transaction_rows),
        "transactions": transaction_rows,
    }


def fixture_queries(transaction_rows):
    sizes = fixture_sizes(transaction_rows)
    return {
        "customers": f"""
            SELECT id AS customer_id, concat('customer-', id, '@example.test') AS email
            FROM range({sizes["customers"]})""",
        "products": f"""
            SELECT id AS product_id, concat('Product ', id) AS name,
                   CAST(id % 100 + 1 AS DECIMAL(12,2)) AS price
            FROM range({sizes["products"]})""",
        "stores": f"""
            SELECT id AS store_id, concat('Store ', id) AS address
            FROM range({sizes["stores"]})""",
        "transactions": f"""
            SELECT id AS transaction_id, id % {sizes["customers"]} AS customer_id,
                   id % {sizes["products"]} AS product_id, id % {sizes["stores"]} AS store_id,
                   date_add(DATE '2024-01-01', CAST(id % 365 AS INT)) AS transaction_date
            FROM range({transaction_rows})""",
    }


def generate(spark, data_path, transaction_rows, output_partitions):
    if output_partitions < 1:
        raise ValueError("output_partitions must be positive")
    for table, query in fixture_queries(transaction_rows).items():
        df = spark.sql(query)
        df = df.repartition(output_partitions) if table == "transactions" else df.coalesce(1)
        df.write.mode("overwrite").parquet(f"{data_path}/{table}")
    print(json.dumps({"generated_rows": fixture_sizes(transaction_rows), "path": data_path}, sort_keys=True))


def verification_checks(bronze, silver, gold, transaction_rows):
    """Map named distributed queries to expected scalar results."""
    sizes = fixture_sizes(transaction_rows)
    checks = {}
    for schema in (bronze, silver):
        for table, count in sizes.items():
            checks[f"{schema}.{table} rows"] = (f"SELECT COUNT(*) FROM {schema}.{table}", count)
    # Compare every output key to the known distribution: for each bucket
    # i < N % width there is one extra transaction. Compare in both directions
    # to detect unexpected or missing Gold keys.
    for model, domain in (
        ("customer_360", "customers"),
        ("high_value_customers", "customers"),
        ("product_performance", "products"),
        ("store_performance", "stores"),
    ):
        key = TABLE_KEYS[domain]
        width = sizes[domain]
        quotient, remainder = divmod(transaction_rows, width)
        row_filter = "WHERE n >= 5" if model == "high_value_customers" else ""
        checks[f"{model} transaction buckets"] = (f"""
            WITH buckets AS (
                SELECT id, {quotient} + CASE WHEN id < {remainder} THEN 1 ELSE 0 END AS n
                FROM range({width})
            ), expected AS (SELECT id, n FROM buckets {row_filter}),
            actual AS (
                SELECT {key} AS id, MAX(transaction_count) AS n, COUNT(*) AS copies
                FROM {gold}.{model}
                GROUP BY {key}
            )
            SELECT COUNT(*) FROM (
                SELECT expected.id FROM expected LEFT JOIN actual ON expected.id = actual.id
                WHERE actual.id IS NULL OR actual.copies <> 1 OR actual.n IS NULL OR actual.n <> expected.n
                UNION ALL
                SELECT actual.id FROM actual LEFT JOIN expected ON actual.id = expected.id
                WHERE expected.id IS NULL
            ) AS mismatches
            """, 0)
    product_width = sizes["products"]
    quotient, remainder = divmod(transaction_rows, product_width)
    expected_revenue = sum((i % 100 + 1) * (quotient + (i < remainder)) for i in range(product_width))
    for model in ("product_performance", "store_performance"):
        checks[f"{model} revenue"] = (f"SELECT SUM(estimated_revenue) FROM {gold}.{model}", expected_revenue)
    return checks


def verify(spark, bronze, silver, gold, transaction_rows):
    failures = []
    for name, (query, expected) in verification_checks(bronze, silver, gold, transaction_rows).items():
        actual = spark.sql(query).first()[0]
        print(f"{name}: actual={actual} expected={expected}")
        if actual != expected:
            failures.append(name)
    if failures:
        raise AssertionError(f"Incorrect at-scale outputs: {', '.join(failures)}")
    print(f"Verified Bronze, Silver and all four Gold models for {transaction_rows:,} transactions")


# COMMAND ----------

def _run_notebook(spark, dbutils):
    def parameter(name):
        dbutils.widgets.text(name, "")
        return dbutils.widgets.get(name)

    action = parameter("action")
    rows = int(parameter("transaction_rows"))
    if action == "generate":
        generate(spark, parameter("data_path"), rows, int(parameter("output_partitions")))
    elif action == "verify":
        verify(spark, parameter("bronze"), parameter("silver"), parameter("gold"), rows)
    else:
        raise ValueError(f"Unsupported action: {action}")


if "dbutils" in globals():
    _run_notebook(spark, dbutils)
