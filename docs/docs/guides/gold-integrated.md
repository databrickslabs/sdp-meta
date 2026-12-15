---
title: Gold after SDP-META Silver
---

# Gold after SDP-META Silver

Use this path when one bundle should run Silver and then Gold. Gold reads
published Silver tables; it does not read a Gold DataflowSpec.

![How native SQL Gold connects to metadata-driven Bronze and Silver](/img/gold-layer-architecture.svg)

## Enable Gold in the bundle

For a **new bundle**, run interactive `bundle-init`, choose a topology that
produces Silver, and set:

- `gold_enabled: true`
- `gold_target_schema` to the Unity Catalog schema for Gold outputs
- `gold_models_path` to the directory containing Gold SQL (default `gold/models/`)

For an **existing SDP-META bundle** with at least one Silver-producing task,
run:

```bash
databricks labs sdp-meta bundle-add-gold --bundle-dir <bundle-path>
```

Keep the generated `gold_enabled` marker unchanged; use `bundle-add-gold`
instead of changing it manually. Gold runs only after all Silver producers
in the job succeed. With split pipelines, the order is onboarding → Bronze
→ Silver → Gold. With a combined pipeline, it is onboarding → Bronze/Silver
→ Gold.

## Add a model over Silver

The Gold pipeline receives `silver_catalog` and `silver_schema` in its
configuration. Use those settings to qualify references to managed Silver
tables. For example, save this as `gold/models/customer_360.sql`:

```sql
CREATE OR REFRESH MATERIALIZED VIEW customer_360 AS
SELECT
  c.customer_id,
  c.email,
  COUNT(t.transaction_id) AS transaction_count
FROM ${silver_catalog}.${silver_schema}.customers AS c
LEFT JOIN ${silver_catalog}.${silver_schema}.transactions AS t
  ON t.customer_id = c.customer_id
GROUP BY c.customer_id, c.email;
```

Use fully qualified names for other Unity Catalog inputs and unqualified
dataset names for models in the same Gold pipeline. See
[Author and validate Gold models](./gold-models.md) for examples.

## Deploy and refresh

The scaffold does not supply model SQL. Add at least one model to the
configured directory before validating. The pipeline identity needs
`USE CATALOG`, `USE SCHEMA`, and `SELECT` on its sources, plus privileges to
create outputs in the Gold schema.

```bash
databricks labs sdp-meta bundle-validate
databricks bundle deploy --target dev
databricks bundle run onboarding --target dev
databricks bundle run pipelines --target dev
```

Run onboarding when setting up the DataflowSpecs or after changing them.
Run the generated `pipelines` job to preserve Silver-to-Gold ordering. Treat
Silver schemas as a published contract and coordinate breaking changes with
Gold owners.

To inspect a generated split bundle without deploying it, run
`python demo/launch_dab_template_demo.py --scenario gold --uc-catalog-name demo`.
For the notebook walkthrough instead, run `demo/SDP_META_INTERACTIVE_DEMO.py`
with `gold_enabled=true`.
