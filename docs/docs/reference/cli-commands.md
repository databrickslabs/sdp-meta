---
id: cli-commands
title: CLI Commands
sidebar_position: 4
---

# CLI Commands

All SDP-META operations are available through the Databricks Labs CLI extension.

**Prerequisites:**

- [Databricks CLI](https://docs.databricks.com/en/dev-tools/cli/tutorial.html) installed and authenticated
- `databricks labs install sdp-meta`

## Command summary

| Command | Description |
|---|---|
| `onboard` | Interactive onboarding wizard — prompts for config, pushes code, creates onboarding job |
| `deploy` | Deploy bronze/silver Declarative Pipeline interactively |
| `bundle-init` | Scaffold a new DAB bundle (`--quickstart` for zero-prompt fast path) |
| `bundle-prepare-wheel` | Build and upload the sdp-meta wheel to a UC Volume |
| `bundle-add-flow` | Add a new flow to an existing bundle from UC, Volumes, Kafka topics, or CSV inventory |
| `bundle-add-pipeline` | Add an independently configured pipeline topology and job wiring |
| `bundle-validate` | Validate bundle configuration (enforces `sdp_meta_dependency` is set) |
| `generate-tags` | Generate a catalog-scoped tags YAML skeleton from onboarding targets |
| `apply-tags` | Plan, reconcile, and verify Unity Catalog table and column tags |
| `bundle-init-gold` | Scaffold a standalone Gold bundle for existing Unity Catalog inputs |
| `bundle-add-gold` | Add Gold to an existing SDP-META bundle and wait for its Silver producers |
| `gold-init` | Scaffold a Gold model YAML contract locally without credentials |
| `gold-validate` | Validate a Gold model YAML contract locally without credentials |
| `mcp` | Start the MCP server (stdio transport) |

## `onboard`

Collects onboarding parameters, uploads configuration files to your workspace, and creates the onboarding Databricks Job.

```bash
databricks labs sdp-meta onboard
```

Prompts for: Databricks profile, onboarding file path, Bronze/silver dataflowspec table names, environment name, catalog, and schema. After completion, prints and opens the onboarding job URL.

To onboard DQX rules, install DQX in the remote onboarding environment:

```bash
databricks labs sdp-meta onboard \
  --quality-engine-dependency="databricks-labs-dqx==0.17.2"
```

The dependency is persisted in `onboarding_job_details.json` for a subsequent
`deploy`. The value may also be a wheel path when the workspace cannot install
DQX from PyPI.

:::note
If you have cloned the sdp-meta repository, pressing Enter at each prompt accepts the default demo values from the `demo/` directory.
:::

## `deploy`

Deploys a Lakeflow Spark Declarative Pipeline for a given layer and group.

```bash
databricks labs sdp-meta deploy
```

Prompts for: layer, pipeline group, dataflowspec table names, catalog/schema, and cluster configuration. After completion, prints and opens the pipeline URL.

Managed quality migrations accept
`--quality-migration-timeout-seconds` (default: `10800`). The timeout is one
shared budget for the selective quarantine refresh and the normal pipeline
update.

If deployment is run separately from onboarding, provide the quality-engine
dependency explicitly:

```bash
databricks labs sdp-meta deploy \
  --quality-engine-dependency="databricks-labs-dqx==0.17.2"
```

## `bundle-init`

Scaffolds a new Databricks Asset Bundle (DAB) configured for SDP-META.

```bash
databricks labs sdp-meta bundle-init
databricks labs sdp-meta bundle-init --quickstart
```

The generated bundle includes `databricks.yml`, `resources/variables.yml`, `resources/sdp_meta_pipelines.yml`, `resources/sdp_meta_onboarding_job.yml`, and `notebooks/init_sdp_meta_pipeline.py`.

## `bundle-prepare-wheel`

Builds the `databricks-labs-sdp-meta` wheel from source and uploads it to a Unity Catalog Volume.

```bash
databricks labs sdp-meta bundle-prepare-wheel
```

| Flag | Description |
|---|---|
| `--volume-path` | Target Volume path, e.g. `/Volumes/my_catalog/my_schema/my_volume/` |
| `--profile` | Databricks CLI profile to use |

After running, update `sdp_meta_dependency` in `resources/variables.yml` to the uploaded wheel path.

## `bundle-add-flow`

Adds a new data flow entry to an existing bundle's onboarding configuration from UC tables, UC Volumes, Kafka topics, or CSV inventory files.

```bash
databricks labs sdp-meta bundle-add-flow
```

## `bundle-add-pipeline`

Adds another bronze-only, silver-only, split bronze/silver, or combined
bronze/silver topology to `resources/sdp_meta_pipelines.yml`. Each topology
has its own `data_flow_group` and may override its bronze and silver target
schemas. Existing single-topology bundles remain valid.

```bash
databricks labs sdp-meta bundle-add-pipeline
```

The command adds the pipeline resources and corresponding tasks to the
`pipelines` job. In split mode, it also wires the silver task to depend on
the matching bronze task. It widens the onboarding job when another layer is
introduced; later `bundle-add-flow` calls for that group inherit the pipeline's
layer and target schemas.

Each `data_flow_group` and layer may have exactly one pipeline owner. A
bronze owner and silver owner may intentionally share a group as a split
topology, but duplicate bronze, duplicate silver, and combined/split overlap
are rejected before files are written. The preflight checks the complete
merged topology—including every bundle target override—so a pre-existing
ownership conflict must be repaired before another pipeline can be added.
Dry-run performs the same preflight checks without writing files; it returns a
non-zero result when the requested group has no onboarding rows or the merged
topology would be invalid.

## `bundle-init-gold` and `bundle-add-gold`

Use `bundle-init-gold --name <bundle> --catalog <output-catalog> --schema
<output-schema>` for an independent Gold pipeline over existing tables. The
bundle contains no Bronze, Silver, onboarding job, or SDP-META runtime wheel.
Use `bundle-add-gold --bundle-dir <path>` to wire Gold after Silver producers
already managed in an SDP-META bundle. Both scaffold locally without credentials.
See the [standalone quickstart](../guides/gold-standalone.md) or
[Gold after SDP-META Silver](../guides/gold-integrated.md) for a complete example.

## `gold-init`

Create `gold/specs/<name>.yml` from input names, the output grain, and
plain-language business logic. Run from your bundle directory or pass
`--bundle-dir <path>`.

```bash
databricks labs sdp-meta gold-init \
  --name customer_profitability \
  --silver-inputs customers,transactions,refunds \
  --grain customer_id \
  --description "For each customer, sum settled sales less posted refunds; keep customers with no sales."
```

Use `--gold-inputs <upstream_model>[,...]` to declare existing Gold models
as inputs instead of, or alongside, Silver tables. Use `--uc-inputs
<catalog.schema.table>[,...]` for fully qualified Unity Catalog sources.
If the bundle uses a non-default `gold_models_path`, pass the same
bundle-relative path to `gold-init` and `gold-validate` with `--model-dir`.
For a hand-written SQL
model, pass `--mode bring_your_own`; the description is then optional.
The command refuses to overwrite an existing spec and does not create SQL or
modify bundle configuration.

## `gold-validate`

Validate a Gold YAML contract before authoring a model. After authoring,
add `--require-model=true` to also check that the declared native SQL file
exists under the bundle root.

```bash
databricks labs sdp-meta gold-validate \
  --spec gold/specs/customer_profitability.yml \
  --bundle-dir . \
  --require-model=true
```

`--spec` is relative to the current directory unless absolute. `--bundle-dir`
defaults to the current directory. Invalid specs or missing required model
files exit with status 2. This command does not parse the model SQL, execute
tests, or validate the bundle's pipeline and job wiring. Use `bundle-validate`
for bundle checks. Existing Gold SQL bundles do not need a YAML spec.

## `bundle-validate`

Validates every configured pipeline independently, checks its layer-specific
dataflowspec table and group settings, and verifies that every pipeline is
referenced exactly once by the `pipelines` job. Split silver pipelines must
depend on a bronze pipeline for the same group. Target-specific variable
overrides are resolved when `--target` is selected.

```bash
databricks labs sdp-meta bundle-validate
```

Returns a non-zero exit code when validation fails.

:::warning Interactive command
`databricks labs sdp-meta bundle-validate` currently prompts for its bundle
directory and target. Until non-interactive flags are available, CI should use
`databricks bundle validate --target <target>` and run the SDP-META-specific
validator locally before merging topology changes. See
[CI/CD Automation](../operations/ci-cd).
:::

## `generate-tags`

Generates a customer-editable tags YAML from an environment-resolved SDP-META
onboarding file. Discovered targets are commented out so the scaffold cannot
request cleanup until desired tags are added. It does not infer classifications.

```bash
databricks labs sdp-meta generate-tags \
  --input onboarding.prod.yml \
  --output tags.yml \
  --environment prod \
  --catalog main_prod \
  --schema retail_bronze \
  --source-id retail-main-tags
```

## `apply-tags`

Reconciles a reviewed catalog-scoped tags YAML against existing Unity Catalog
assignments.

```bash
databricks labs sdp-meta apply-tags \
  --tags-file tags.yml \
  --source-id retail-main-tags \
  --state-table main_prod.sdp_meta.uc_governance_tag_assignments \
  --warehouse-id "$DATABRICKS_WAREHOUSE_ID" \
  --dry-run
```

Remove `--dry-run` only after reviewing the plan. See the
[tagging guide](../guides/governance/unity-catalog-tagging.md) for ownership
and permission requirements.

## `mcp`

Starts the SDP-META MCP server using stdio transport.

```bash
databricks labs sdp-meta mcp
```

See the [MCP Server guide](../getting-started/mcp.md) for setup instructions.
