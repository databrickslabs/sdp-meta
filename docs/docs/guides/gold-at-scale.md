---
title: Run Gold at scale
---

# Run Gold at scale

## Set bundle boundaries

Start with one Gold bundle per business domain, not one pipeline per table.
Keep models together when they share an owner, permissions, and a refresh
schedule. Split them when they need independent releases, different freshness
targets, or separate failure boundaries.

For example, a retailer could organize Gold into three bundles:

- **Sales** reads orders, returns, and products, and publishes `daily_sales`,
  `product_performance`, and `net_revenue`.
- **Customer** reads orders, loyalty, and support data, and publishes
  `customer_360` and `customer_lifetime_value`.
- **Finance** reads Sales' published `net_revenue` and ledger data. It runs
  with tighter access and its own refresh schedule.

For a complex model like `net_revenue`, document the grain and business
rules for refunds, discounts, and late corrections. Use the same Git review
and executable tests for [agent-drafted and hand-written SQL](./gold-models.md).

## Coordinate refreshes

Lakeflow builds the execution graph from SQL references within one pipeline.
Across pipelines or bundles, reference published Unity Catalog tables by
their fully qualified names, and orchestrate the consumers after their
producers succeed. An [integrated job](./gold-integrated.md) already waits for
its Silver tasks. A standalone Gold bundle does not wait for external inputs
on its own.

## Test correctness and refresh cost

- In CI, run `bundle-validate` and test grain uniqueness, join fan-out, and
  business totals against representative inputs.
- Before production, measure both an initial build and a refresh after a
  representative upstream change. Check whether each materialized view
  refreshes incrementally or recomputes, and track duration, data freshness,
  and cost. Serverless compute does not guarantee incremental refresh.

## Run the million-transaction demo

The setup job writes the Bronze and Silver DataflowSpecs. The Lakeflow Job
then runs four tasks in order: `generate_inputs` → `bronze_silver` → `gold`
→ `verify_outputs`. Bronze and Silver run in one SDP-META pipeline task.
The next task runs a separate native SQL Gold pipeline. The final task checks
Bronze/Silver row counts, all four Gold models, and revenue totals.

```bash
python demo/launch_dab_template_demo.py --scenario gold_at_scale \
  --profile <profile> --uc-catalog-name <catalog> \
  --uc-schema gold_scale_demo --uc-volume demo_files \
  --transaction-rows 1000000 --fixture-partitions 32 \
  --apply-prepare-wheel --apply-deploy
```

Use a dedicated demo schema: reruns overwrite the fixtures and fully refresh
both pipelines. Omit the `--apply-*` flags to inspect the generated bundle
without deploying. This demo verifies task ordering and data correctness; it
does not benchmark production throughput or incremental refresh.
