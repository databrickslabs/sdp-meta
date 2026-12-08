---
title: Configure DQX
---

# Configure DQX

Use Databricks Labs DQX to run native JSON or YAML checks on standard Bronze
and Silver flows. Install the optional dependency in both the onboarding and
pipeline environments:

```shell
pip install "databricks-labs-sdp-meta[dqx]"
```

See [Deploy DQX](./dqx-deployment.md) for bundle and Databricks App setup.

## Choose an output mode

- **`annotate`:** Write one main table containing every checked row and its
  diagnostics: `_errors`, `_warnings`, and `_dq_info` when checks produce it.
  Do not configure a quarantine target. This is the default for new DQX flows
  without quarantine settings.
- **`quarantine`:** Keep error-free rows in the main table without diagnostics.
  Write rows with errors or warnings to a separate quarantine table with
  diagnostics. Warning-only rows appear in both outputs.

The [standalone DQX demo](https://github.com/databrickslabs/sdp-meta/tree/main/demo#standalone-dqx-demo)
shows both modes by running two flows on the same input. Its annotated table
is the main output of the annotation flow, not a third output of the split flow.
Configured Lakeflow sinks read all rows from the annotated main table, but
SDP-META removes the DQX diagnostic columns before applying the sink's
projection and filters. Query the main table to inspect diagnostics.

### Annotate

```yaml
bronze_quality_engine: dqx
bronze_quality_mode: annotate
bronze_quality_rules_path_dev: /Volumes/main/config/quality/customers.yml
```

### Quarantine

```yaml
bronze_quality_engine: dqx
bronze_quality_mode: quarantine
bronze_quality_rules_path_dev: /Volumes/main/config/quality/customers.yml
bronze_database_quarantine_dev: main.bronze
bronze_quarantine_table: customers_quarantine
```

Replace `dev` with your onboarding environment. Use the `silver_` equivalents
for Silver. See [Onboarding fields](../../reference/onboarding-fields.md) for
the full field reference.

## Upgrade or change modes

Existing DQX snapshots without a mode and existing onboarding files with
quarantine settings continue to split. Incomplete quarantine settings fail
validation.

To switch an existing flow into or out of annotation, use a new main table
and plan the downstream cutover. Moving a flow in the same onboarding batch
doesn't reset its old table or checkpoint. The quarantine-only `full_refresh`
migration neither changes the main table's schema nor replays its rows.
With legacy publishing, use distinct table names for different modes within a
pipeline group: legacy publishing uses the bare table name even if schemas
differ. When onboarding cannot determine the publishing mode, it checks
qualified targets and does not assume a bare-name collision.

## Run Silver checks on annotated Bronze

Use an explicit Silver projection if the next quality engine reserves the
same diagnostic names. Generated combined DQX bundles use
`select_exp: ["* EXCEPT (_errors, _warnings, _dq_info)"]` to keep all business
columns. This projection also works when Bronze does not emit `_dq_info`.
Onboarding checks wildcard projections against annotated Bronze specs when
they are available, even before Bronze runs. For a Silver-only bundle, set
`bronze_dataflowspec_table` to the upstream metadata table name if it is in
the same `sdp_meta_schema` and uses a non-default name. If onboarding cannot
find the Bronze spec, the runtime schema check still rejects reserved columns
that reach Silver's quality engine.

To keep Bronze diagnostics alongside Silver's own, rename them:

```yaml
- target_table: customers
  select_exp:
    - customer_id
    - email
    - _errors AS bronze_errors
    - _warnings AS bronze_warnings
```

Select `_dq_info` only if upstream checks produce it; alias it too if you
want to keep it. Silver writes its own diagnostics under the original names.

## Streaming check support

Use row-level checks such as `is_not_null`. Dataset-level checks such as
`is_unique`, `is_aggr_*`, `foreign_key`, and `compare_datasets` are rejected
at onboarding and when applying previously onboarded rules to a stream.
Run dataset-level checks separately on batch data.
