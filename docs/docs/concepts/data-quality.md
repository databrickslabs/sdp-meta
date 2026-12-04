---
id: data-quality
title: Data Quality
sidebar_position: 4
---

# Data Quality

SDP-META has three quality paths:

- the legacy `dataQualityExpectations` path, retained without reinterpreting
  existing predicates;
- the opt-in `qualityConfig` path, selected with
  `<layer>_quality_engine: lakeflow`; and
- the optional built-in DQX engine, with additional external engines
  discoverable through the quality-engine SPI.

New flows should use the opt-in path. It uses valid-rule semantics, emits
structured diagnostics, and produces disjoint main and quarantine outputs.

## Opt-in Lakeflow engine

Keep rules in a separate JSON or YAML file. Every expression describes a
valid row:

```json
{
  "expect_or_quarantine": {
    "customer_id_not_null": "customer_id IS NOT NULL",
    "valid_order_amount": "order_amount > 0"
  },
  "expect": {
    "region_not_null": "region IS NOT NULL"
  },
  "expect_or_fail": {
    "event_date_not_null": "event_date IS NOT NULL"
  }
}
```

Reference the file and explicit quarantine target in onboarding:

```json
{
  "bronze_quality_engine": "lakeflow",
  "bronze_quality_rules_path_prod": "/Volumes/my_catalog/my_schema/my_volume/conf/quality/orders.json",
  "bronze_database_quarantine_prod": "orders_bronze",
  "bronze_quarantine_table": "orders_quarantine"
}
```

Replace `prod` with the onboarding environment. JSON and YAML documents may
contain `expect`, `expect_or_drop`, `expect_or_fail`, and
`expect_or_quarantine` groups. Rule names must be unique identifiers across
all groups.

- `expect` retains rows and reports native Lakeflow metrics.
- `expect_or_drop` removes failures from the main table but does not route
  them to quarantine.
- `expect_or_quarantine` removes failures from the main table and writes them
  to the configured quarantine table.
- `expect_or_fail` prevents either consuming flow from committing a
  micro-batch containing a failure. Previously committed prefixes can differ
  between the independent flows.

`expect_or_quarantine` routes failing rows to the explicitly configured
quarantine target. Configure both the quarantine schema and table name in the
onboarding entry: `bronze_database_quarantine_{env}` and
`bronze_quarantine_table` for Bronze, or
`silver_database_quarantine_{env}` and `silver_quarantine_table` for Silver.
SDP-META does not derive a `<target_table>_quarantine` name automatically.

The legacy quarantine output preserves the input schema and does not add an
`_error` column identifying the failed expectation. With the opt-in Lakeflow
engine, SQL `NULL` results are treated as failures and rows that fail any
quarantine rule carry:

```text
_errors ARRAY<STRUCT<name STRING, expression STRING>>
```

The main table does not expose `_errors`. Table names are never derived
automatically: configure the existing
`<layer>_database_quarantine_{env}`, `<layer>_quarantine_table`, and path or
catalog fields explicitly.

The first release supports standard Bronze and Silver flows. Append flows,
AUTO CDC, snapshots, and multi-source CDC are rejected during onboarding and
again at pipeline startup.

Onboarding analyzes rules against the declared source schema when it matches
the columns the flow reads. Kafka and Event Hubs Bronze flows expose the
payload under a nested `parsed_records` struct rather than as top-level
columns, so their rule analysis is deferred to pipeline startup, where rules
are checked against the actual input view. Invalid column references surface
on the first pipeline run, not during onboarding.

The DAB template exposes a `quality_engine` prompt. Select `lakeflow` to
scaffold the engine fields, an explicit quarantine target, and a starter rules
file; the default `none` retains the legacy example.

## DQX adapter

Install SDP-META with its optional DQX dependency:

```text
pip install "databricks-labs-sdp-meta[dqx]"
```

Then configure `<layer>_quality_engine: dqx` and reference a native DQX
JSON/YAML list of checks. The adapter applies checks once through
`apply_checks_by_metadata`, sends rows without errors to the main output, and
sends rows with errors or warnings to quarantine. Warning-only rows therefore
appear in both outputs. The main table drops DQX-owned `_errors`, `_warnings`,
and `_dq_info` columns when present. Quarantine always retains `_errors` and
`_warnings`; `_dq_info` is check-dependent and appears only for checks that
produce supplemental information.

SDP-META applies DQX to streaming inputs, so use row-level checks such as
`is_not_null`. Dataset-level checks such as `is_unique`, `is_aggr_*`,
`foreign_key`, and `compare_datasets` are rejected at onboarding and when
applying previously onboarded rules to a stream. Run dataset-level checks
separately on batch data.

The DAB template installs DQX and scaffolds DQX-native rules when
`quality_engine=dqx`.

The Databricks App defaults to the running SDP-META release's `dqx` extra,
which provides a supported DQX version and pandas. The App skips the extra
for confirmed Lakeflow-only deployments, but uses it as a fallback if it
cannot inspect all selected DataflowSpecs and has no override or saved
dependency. To override the default and still use DQX, set
`SDP_META_QUALITY_ENGINE_DEPENDENCY` to one of these values:

- a `databricks-labs-dqx` requirement bounded inside the supported range,
  such as `databricks-labs-dqx>=0.14,<=0.17.2` or an exact pin like
  `databricks-labs-dqx==0.17.2`;
- a `databricks_labs_dqx-<version>-*.whl` path or URL (query strings such as
  signed-URL tokens are allowed) whose version is in the supported range;
- the `databricks-labs-sdp-meta[dqx]` extra pinned to the App's own SDP-META
  version, such as
  `databricks-labs-sdp-meta[dqx]==0.2.0` or
  `databricks-labs-sdp-meta[dqx] @ file:///Volumes/.../databricks_labs_sdp_meta-0.2.0-py3-none-any.whl`.

Unpinned, open-ended, or contradictory DQX requirements (such as
`==0.16,!=0.16`), versions outside the range, requirements with environment
markers, direct references whose wheel belongs to a different package, bare
wheel paths with an `[extras]` suffix, and any other value leave `dqx`
unavailable in the App.

## External quality-engine plugins

The quality-engine SPI is experimental. A plugin package registers a
`QualityEnginePlugin` implementation in the
`databricks.labs.sdp_meta.quality_engines` entry-point group. Install that
package in both the onboarding and pipeline environments, then use its
entry-point name as `<layer>_quality_engine`; the rules document is interpreted
by the plugin. Plugin authors can validate their implementation with
`databricks.labs.sdp_meta.quality.testing.assert_quality_engine_contract`.

Core onboarding and pipeline runtime discover installed plugins. The generated
DAB template supports only the built-in `lakeflow` and `dqx` engines. The
Databricks App accepts a plugin only when it is installed in the App and
`SDP_META_QUALITY_ENGINE_DEPENDENCY` names the distribution that provides the
plugin's entry point (as a requirement, wheel path, or wheel URL, without
environment markers). A direct wheel reference must point at that package's
own wheel. Non-wheel references such as `git+https://` are allowed because pip
validates the declared package name when it builds the dependency. Other
deployments must install the plugin in both environments and invoke core
onboarding.

## Changing quality engines

Changing the engine or diagnostic schema while reusing an existing quarantine
target requires an explicit migration. Prefer configuring a new quarantine
table. To reuse the table, set:

```yaml
bronze_quality_engine_migration: full_refresh
```

This acknowledgment is persisted in `qualityConfig`. Managed CLI and App
launchers, plus DAB bundles scaffolded with
`managed_quality_migrations=true`, first full-refresh only the affected
quarantine table. After that succeeds, they clear the pending flag with
compare-and-swap protection, retain the completed migration fingerprint, and
start a normal full-graph update. Direct unmanaged pipeline starts do not
execute this workflow; the pipeline refuses to start the affected flow while
a migration is pending.

Managed migrations require a triggered pipeline. A continuous pipeline never
reaches a completed update, so the managed workflow refuses to run while a
migration is pending and leaves it pending. Switch the pipeline to triggered
mode, deploy to apply the migration, then switch it back to continuous.

## Legacy expectations

Legacy files continue to use
`<layer>_data_quality_expectations_json_{env}`. Existing
`expect_or_quarantine` expressions describe rows selected for quarantine,
rather than valid rows. When multiple legacy quarantine predicates are
configured, a row is selected only when all of them evaluate to true.
SDP-META does not rewrite or invert them.

Legacy quarantine-only specs still declare the main target. If
`<layer>_quarantine_table` is missing or blank, onboarding warns and the
pipeline logs an error naming the missing field, skips the quarantine output,
and keeps the main output. This applies to both pre-upgrade and re-onboarded
rows. To enable quarantine, set the table name and re-onboard.

This compatibility behavior applies to legacy expectations only. Explicit
quality-engine configurations still require a valid quarantine target.
Onboarding writes `v2` to the nullable `dqeContract` spec-table column to
reserve a marker for future legacy DQE policy. Runtime does not read it, so
it does not change the missing-table behavior for legacy expectations.

## Monitoring

The opt-in Lakeflow engine binds normalized expressions to native
expectations, so rule metrics remain available in the pipeline event log and
UI. Quarantine `_errors` values use the same normalized expressions as those
bindings.

For the complete legacy expectation schema, see
[DQ Rules Reference](../reference/dq-rules.md).
