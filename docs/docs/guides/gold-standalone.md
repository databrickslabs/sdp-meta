---
title: Standalone Gold quickstart
---

# Standalone Gold quickstart

Build `customer_sales`, a materialized view that counts transactions per
customer, over an existing Unity Catalog table. You don't need SDP-META
Bronze, Silver, onboarding, or a runtime wheel.

## Scaffold the bundle

Use the SDP-META CLI version with the Gold commands. Replace
`curated.sales.transactions` with a table that has a `customer_id` column.
The pipeline identity needs `USE CATALOG`, `USE SCHEMA`, and `SELECT` on
the input, plus privileges to create the output in the target schema.

```bash
databricks labs sdp-meta bundle-init-gold \
  --name sales_gold --catalog analytics --schema gold_dev
cd sales_gold
databricks labs sdp-meta gold-init \
  --name customer_sales --uc-inputs curated.sales.transactions \
  --grain customer_id --mode bring_your_own
```

Save this as `gold/models/customer_sales.sql`:

```sql
CREATE OR REFRESH MATERIALIZED VIEW customer_sales AS
SELECT customer_id, COUNT(*) AS transaction_count
FROM curated.sales.transactions
GROUP BY customer_id;
```

To draft the SQL from a plain-English brief instead, see
[Author and validate Gold models](./gold-models.md).

## Deploy and verify

Create or select the target schema before deploying. The scaffold declares
the pipeline and job, but does not provision the catalog or schema. For
this example, if the `analytics` catalog already exists and you have
`CREATE SCHEMA` on it, run:

```sql
CREATE SCHEMA IF NOT EXISTS analytics.gold_dev;
```

Grant the pipeline identity `USE CATALOG`, `USE SCHEMA`, and
`CREATE MATERIALIZED VIEW` on the appropriate catalog and schema. If you
select a different schema, update the bundle target and the verification
query below. Provision the `prod` target separately before deploying there.

Run the bundle after the input table is ready. This job does not onboard or
refresh that table.

```bash
databricks labs sdp-meta gold-validate \
  --spec gold/specs/customer_sales.yml --require-model=true
databricks labs sdp-meta bundle-validate
databricks bundle deploy --target dev
databricks bundle run pipelines --target dev
```

Query the published view:

```sql
SELECT customer_id, transaction_count
FROM analytics.gold_dev.customer_sales
ORDER BY customer_id;
```

Compare its counts with the source. For a seeded example with exact expected
rows, run the interactive launcher with `--gold-only`:

```bash
python demo/launch_interactive_demo.py --gold-only \
  --profile <profile> --uc-catalog-name <catalog> \
  --build-and-upload-whl --uc-schema-name <wheel_schema> --uc-volume-name <wheel_volume>
```

The notebook uses the wheel for authoring and validation. The deployed Gold
pipeline itself runs native SQL without that wheel.

## Target namespaces

The scaffold uses the requested schema for `dev` and normally appends `_prod`
for `prod`. This example writes to `analytics.gold_dev` and
`analytics.gold_dev_prod`. The generated README lists the actual namespaces,
including any adjustment for long names. To change them, override
`uc_catalog_name` and/or `gold_target_schema` under each target's `variables`
in `databricks.yml`. Keep the two namespaces distinct.
