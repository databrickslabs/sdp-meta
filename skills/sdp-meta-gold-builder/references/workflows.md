# Gold builder workflow reference

## Scaffold or extend a bundle

Run commands with the SDP-META Labs CLI version that includes the Gold commands.

- New standalone bundle: `databricks labs sdp-meta bundle-init-gold --name <bundle> --catalog <catalog> --schema <dev-schema> --output-dir <parent>`.
- New integrated bundle: run `databricks labs sdp-meta bundle-init`, choose a topology that produces Silver, and enable `gold_enabled` in the prompts.
- Existing integrated bundle without Gold: `databricks labs sdp-meta bundle-add-gold --bundle-dir <bundle>`. It must have Silver-producing tasks.
- Existing Gold bundle: reuse its model directory, target namespaces, and job. Do not rerun initialization.

Work from the bundle root. Specs live in `gold/specs/`. Models default to
`gold/models/`; if `gold_models_path` changes, use the same bundle-relative path
as `--model-dir` on both model commands and check that bundle sync includes it.
Keep development and production output namespaces separate.

## Declare inputs and choose how to author

- `--uc-inputs catalog.schema.orders,catalog.schema.returns` declares
  externally published tables. Use this for standalone Gold and for any
  cross-pipeline input, even if it is produced by another Gold pipeline.
- `--silver-inputs orders,returns` declares SDP-META Silver tables in an
  integrated bundle. Use `${silver_catalog}.${silver_schema}.orders` in SQL.
- `--gold-inputs daily_sales` declares an upstream Gold model in the same
  pipeline. Use `FROM daily_sales` in SQL. The actual SQL reference drives
  execution order; the YAML dependency documents the intended graph.

For a multi-column grain, pass a comma-separated list such as
`--grain store_id,business_date`. CLI scaffold aliases are derived from source
names. If two sources share a final table name, author the YAML with distinct
aliases instead.

To register an existing model, use `gold-init --mode bring_your_own` with the
same input and grain flags. Keep the existing SQL; a v1 registration requires
`<model-dir>/<name>.sql` and a matching materialized view name. If the team
prefers not to add a contract, leave the SQL in the bundle model directory and
run bundle validation directly. Use that SQL-only route for streaming tables
rather than declaring `output.type: streaming_table` in a v1 spec.

## Worked example: count transactions per customer

The external Delta table `curated.sales.transactions` has `transaction_id`
and `customer_id`. The business rule is to count every transaction row per
customer, with no row for a customer who has no transactions. Assume the
source contract requires non-null customer IDs.

```bash
databricks labs sdp-meta bundle-init-gold \
  --name customer_sales_gold --catalog analytics --schema customer_gold_dev
cd customer_sales_gold
databricks labs sdp-meta gold-init --name customer_sales \
  --uc-inputs curated.sales.transactions --grain customer_id \
  --description "Count transaction rows per customer. Emit one row only for customers with transactions."
```

The scaffolded `gold/specs/customer_sales.yml` can be refined as follows:

```yaml
version: 1
name: customer_sales
inputs:
  transactions: {uc_table: curated.sales.transactions}
output:
  type: materialized_view
  grain: [customer_id]
  columns:
    customer_id: STRING
    transaction_count: BIGINT
model:
  mode: agent_authored
  path: gold/models/customer_sales.sql
  description: Count transaction rows per customer. Emit one row only for customers with transactions.
tests:
  - unique: [customer_id]
  - not_null: [customer_id]
```

Validate the brief before authoring, then save the reviewed SQL at
`gold/models/customer_sales.sql`:

```sql
CREATE OR REFRESH MATERIALIZED VIEW customer_sales AS
SELECT customer_id, COUNT(*) AS transaction_count
FROM curated.sales.transactions
GROUP BY customer_id;
```

A fixture with four transaction rows for `C001`, `C001`, `C002`, and `C003`
must yield exactly `[(C001, 2), (C002, 1), (C003, 1)]`. Execute the query
against the fixture and assert the result, rather than only testing that the
file parses. For joined models, add cases with one-to-many matches that would
expose fan-out, and cases with missing matches when the logic must retain them.

```bash
# Before writing the model:
databricks labs sdp-meta gold-validate --spec gold/specs/customer_sales.yml
# Once the SQL and tests are ready:
databricks labs sdp-meta gold-validate --spec gold/specs/customer_sales.yml --require-model=true
databricks labs sdp-meta bundle-validate
```

An editable checkout without the updated Labs command can validate the spec
with `python -m databricks.labs.sdp_meta.gold_model_spec <spec> --bundle-dir <bundle>`
and add `--require-model` after the SQL exists. This does not replace bundle
validation.

If asked to deploy, first confirm the intended target from the request and
bundle configuration, then use `databricks bundle deploy --target dev` and
`databricks bundle run pipelines --target dev` for this example. Verify the
published result with the development inputs. Standalone Gold needs input
read access, output creation privileges, and a refresh scheduled after the
external data is ready.
