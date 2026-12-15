---
title: Author and validate Gold models
---

# Author and validate Gold models

Gold runs reviewed native Lakeflow SQL. Choose the authoring workflow that
suits each model; you can mix these workflows in one bundle:

- **Agent-authored:** Describe inputs, output grain, and business rules in
  optional `GoldModelSpec` YAML. Use the [Gold Builder skill](../getting-started/agent-skill.md#build-gold-models-with-an-agent)
  to draft SQL, then review and commit it.
- **Bring your own:** Register existing SQL with `gold-init --mode bring_your_own`
  if you want a YAML contract. Keep the existing SQL logic.
- **SQL only:** Put reviewed SQL in the bundle's model directory without a YAML
  contract. This path also supports native streaming tables; v1 YAML contracts
  describe materialized views only.

The YAML is an authoring and validation contract. Production runs the SQL,
not the brief or an agent.

## Describe and implement a model

For example, build a downstream model in the same Gold pipeline as
`customer_360`:

```bash
databricks labs sdp-meta gold-init --name high_value_customers \
  --gold-inputs customer_360 --grain customer_id \
  --description "Keep customers with at least five transactions."
```

Use `--silver-inputs` for SDP-META Silver in an integrated bundle, or
`--uc-inputs` for fully qualified external Unity Catalog tables. See the
[CLI reference](../reference/cli-commands.md) for all options.

Save reviewed SQL as `gold/models/high_value_customers.sql`. Use the
unqualified dataset name for another model in the same pipeline:

```sql
CREATE OR REFRESH MATERIALIZED VIEW high_value_customers AS
SELECT customer_id, transaction_count
FROM customer_360
WHERE transaction_count >= 5;
```

Keep one published materialized view or streaming table per SQL file.
Declare the output with an unqualified name; the pipeline sets its catalog and
schema. Private datasets and temporary views can support that declaration but
do not count as published outputs. Lakeflow orders models by their SQL
dependencies, not by file order.

## Validate the contract and bundle

```bash
databricks labs sdp-meta gold-validate \
  --spec gold/specs/high_value_customers.yml --require-model=true
databricks labs sdp-meta bundle-validate
```

Omit `--require-model=true` to check a draft contract before the SQL exists.
If the bundle changes `gold_models_path`, use its bundle-relative value as
`--model-dir` on the model commands.

### What validation covers

- Job dependencies: integrated Gold waits for the effective Silver producers;
  standalone Gold has no upstream task in its generated job.
- Model files: paths must stay inside the bundle and be selected for sync
  after applying Git ignore rules and `sync.paths`, `sync.include`, and
  `sync.exclude`. Relative paths are resolved from the YAML that declares them.
  The check uses local overrides such as
  `BUNDLE_VAR_*` and the target's `variable-overrides.json`, and reports
  substitutions it cannot resolve.
- Published models: names must be unique. Optional contracts must match the
  SQL path, dataset name, and type, and declared dependencies cannot be missing
  or cyclic. A private dataset cannot satisfy a published output contract.
- Unsupported declarations: deprecated `LIVE TABLE` declarations and external
  template markers are rejected.

Static checks do not prove the SQL implements the business rules. Test grain,
nulls, join fan-out, and expected totals with representative fixtures. YAML
`unique` and `not_null` declarations aren't executable tests. Deploy and run in
a development target to verify SQL semantics, source columns, and permissions.
