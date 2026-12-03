---
id: dabs
title: Declarative Automation Bundles
sidebar_position: 2
---

# Declarative Automation Bundles

A [Databricks Declarative Automation Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/) (DAB) declares jobs, pipelines, and configuration as code. SDP-META ships a DAB template for deploying the onboarding job, metadata-driven Bronze/Silver pipelines, and an optional native SDP SQL Gold pipeline from git.

## Prerequisites

- Python 3.10+
- Databricks CLI v0.213 or later on `PATH`
- `databricks labs install sdp-meta`

## Recommended Bronze → Silver → Gold workflow

For a new project that owns all three layers, start with **one bundle, separate
Bronze and Silver pipelines, and a separate native SQL Gold pipeline**. The
`pipelines` job runs them in order, and you can see which layer failed without
digging through a shared pipeline run. Use a separate Unity Catalog schema for
each layer and distinct output destinations for `dev` and `prod`.

1. **Scaffold the bundle.** Run `databricks labs sdp-meta bundle-init` and
   choose `layer=bronze_silver`, `pipeline_mode=split`, and
   `gold_enabled=true`.
2. **Bronze: ingest and preserve.** Declare sources and ingestion settings in
   `conf/onboarding.yml` (or `.json`). Keep records close to their source
   shape, retain metadata needed for replay and troubleshooting, and configure
   quarantine where malformed records need investigation.
3. **Silver: publish reusable tables.** Use Silver transformations for typing
   and standardization, configure deduplication or CDC where needed, and apply
   shared quality rules. Document what one row represents and which columns
   identify it. Treat the published tables as the contract Gold depends on.
4. **Gold: model business outputs in SQL.** Put native SQL in `gold/models/`
   by default, with one published dataset per file. Use materialized views
   for reporting aggregates. Optionally use `gold-init` to capture inputs,
   output grain, and business logic in YAML. Whether you write the SQL or
   have an agent draft it, review the joins and test for double counting,
   missing matches, and late corrections where relevant. SQL is what runs;
   the YAML is an authoring contract. See the [Gold guide](../guides/gold.md).
5. **Validate in development before promoting.** Run `bundle-validate`,
   deploy to `dev`, run the `onboarding` job, then run the `pipelines` job
   using the [commands below](#validate--deploy--run). Check Bronze ingestion
   counts and quarantine routing, Silver keys and CDC behavior where
   configured, and Gold grain and business totals against known inputs.
   Bundle validation does not replace checking the actual outputs.

Use **combined Bronze/Silver** when both layers should share one Lakeflow DAG
and lifecycle; Gold still runs separately after the combined task. If another
tool already publishes the tables Gold needs, use **standalone Gold**
(`bundle-init-gold`) and run it after your existing upstream job. You don't need
to recreate Bronze or Silver in SDP-META.

## Scaffold a new bundle

```bash
# Fast path: zero prompts, developer-friendly defaults.
databricks labs sdp-meta bundle-init --quickstart

# Interactive (recommended the first time):
databricks labs sdp-meta bundle-init
```

### Prompt reference

| Prompt | Description |
|---|---|
| `bundle_name` | Folder name and job/pipeline prefix |
| `uc_catalog_name` | Unity Catalog catalog holding the SDP-META schema and target schemas |
| `sdp_meta_schema` | Schema for `bronze_dataflowspec` / `silver_dataflowspec` tables |
| `bronze_target_schema` / `silver_target_schema` | Schemas for Bronze/Silver pipeline outputs |
| `layer` | `bronze`, `silver`, or `bronze_silver` |
| `pipeline_mode` | `split` (default) or `combined`. Only used when `layer=bronze_silver`. |
| `source_format` | `cloudFiles`, `delta`, `kafka`, `eventhub`, or `snapshot` |
| `onboarding_file_format` | `yaml` or `json` |
| `gold_enabled` | Immutable scaffold choice that adds a native SDP SQL Gold pipeline after Silver |
| `gold_target_schema` | Schema where Gold materialized views are published |
| `gold_models_path` | Bundle-relative directory containing Gold `.sql` models |
| `dataflow_group` | Group name that ties flows in the onboarding file to the pipeline |
| `wheel_source` | `pypi` or `volume_path` |
| `sdp_meta_dependency` | PyPI coordinate or `/Volumes/...` wheel path. Default `__SET_ME__` is rejected by `bundle-validate`. |
| `author` | Written to the `import_author` column on DataflowSpec rows |

## Bundle directory structure

```
<bundle_name>/
├── databricks.yml
├── README.md
├── resources/
│   ├── variables.yml
│   ├── sdp_meta_onboarding_job.yml
│   └── sdp_meta_pipelines.yml
├── notebooks/
│   └── init_sdp_meta_pipeline.py
├── gold/models/                  default gold_models_path; create when enabled
├── conf/
│   ├── onboarding.yml  (or .json)
│   ├── silver_transformations.yml  (or .json)
│   └── dqe/
│       └── example_table/
│           └── bronze_expectations.yml  (or .json)
└── recipes/
    ├── from_uc.py
    ├── from_volume.py
    ├── from_inventory.py
    └── from_topics.py
```

`recipes/` contains helper scripts for bulk-adding flows via `bundle-add-flow`. See [CLI Commands](../reference/cli-commands) for usage.

## How Gold connects to Bronze and Silver

Gold does not add a third DataflowSpec table. Bronze and Silver remain the
metadata-driven contract; Gold consumes the Unity Catalog tables published by
Silver through native SDP SQL.

![How native SQL Gold connects to metadata-driven Bronze and Silver](/img/gold-layer-architecture.svg)

The Gold pipeline receives two configuration values:

```yaml
configuration:
  silver_catalog: ${var.uc_catalog_name}
  silver_schema: ${var.silver_target_schema}
```

Models use those values for Silver inputs:

```sql
CREATE OR REFRESH MATERIALIZED VIEW customer_360 AS
SELECT c.customer_id, c.email, COUNT(t.transaction_id) AS transaction_count
FROM ${silver_catalog}.${silver_schema}.customers AS c
LEFT JOIN ${silver_catalog}.${silver_schema}.transactions AS t
  ON c.customer_id = t.customer_id
GROUP BY c.customer_id, c.email;
```

Gold-to-Gold references should be unqualified, allowing SDP to derive model
ordering from the SQL graph:

```sql
CREATE OR REFRESH MATERIALIZED VIEW high_value_customers AS
SELECT * FROM customer_360 WHERE transaction_count >= 5;
```

### Gold best practices

- Treat published Silver tables as a stable, documented contract for Gold.
- Keep Gold in its own schema and pipeline so business-model changes do not
  alter ingestion metadata or force Bronze/Silver redeployment.
- Use fully qualified, configuration-driven names for Silver inputs and
  unqualified names for dependencies within the Gold pipeline.
- Put one published materialized view or streaming table declaration in each
  model file; temporary views may support that declaration.
- Run Gold after Silver through the generated workflow dependency rather than
  relying on schedules that can overlap.
- Keep Gold serverless. Incremental materialized-view refresh also requires
  compatible Silver Delta change tracking; otherwise SDP can recompute safely.
- Run `bundle-validate` before deployment to catch missing paths, duplicate
  dataset names, unsupported template syntax, and deprecated `LIVE TABLE` SQL.

:::note
Gold support is orchestration of native SDP SQL, not metadata-driven Gold
onboarding. There is no `gold_dataflowspec` table or Python Gold runtime.
:::

## Installing SDP-META on pipelines

### Option A — PyPI

```yaml
# resources/variables.yml
wheel_source:
  default: pypi
sdp_meta_dependency:
  default: databricks-labs-sdp-meta==0.2.0
```

### Option B — UC Volume wheel

```bash
cd <bundle_name>
databricks labs sdp-meta bundle-prepare-wheel
```

Then paste the printed path into `resources/variables.yml`:

```yaml
wheel_source:
  default: volume_path
sdp_meta_dependency:
  default: /Volumes/<catalog>/<schema>/<volume>/databricks_labs_sdp_meta-0.2.0-py3-none-any.whl
```

## Validate → deploy → run

```bash
cd <bundle_name>
databricks labs sdp-meta bundle-validate
databricks bundle deploy --target dev
databricks bundle run onboarding --target dev
databricks bundle run pipelines --target dev
```

For unattended deployments, service-principal authentication, GitHub Actions,
Azure DevOps, production approvals, and rollback guidance, see
[CI/CD Automation](../operations/ci-cd).

After the onboarding job runs:

![DAB onboarding job](/img/dab_onboarding_job.png)

![DAB Declarative pipelines](/img/dab_dlt_pipelines.png)

### What bundle-validate checks

- Onboarding file exists under `conf/`
- Every pipeline's configured `bronze.group` / `silver.group` is present in the onboarding file
- Every pipeline has the dataflowspec-table configuration required by its layer
- Every pipeline is referenced exactly once by the `pipelines` job
- Split silver tasks depend on their matching bronze tasks
- The onboarding `layer` covers the union of layers required by all pipelines
- `sdp_meta_dependency` is not `__SET_ME__`
- `sdp_meta_dependency` shape matches `wheel_source`
- No `<your-...>` placeholders in `conf/onboarding.*` or `databricks.yml`
- All YAML/JSON files parse cleanly
- Gold model paths stay inside the bundle and contain valid SQL model files
- Gold dataset names are unique and deprecated `LIVE TABLE` syntax is absent

## Promote to prod

```bash
databricks bundle deploy --target prod
```

Per-target variable overrides go under `targets.<name>.variables` in `databricks.yml`.

### CI/CD: run_as for prod

Uncomment the `run_as` block in the prod target and set the service principal application ID:

```yaml
targets:
  prod:
    mode: production
    # run_as:
    #   service_principal_name: <your-prod-service-principal-application-id>
```

## Split vs combined pipelines

When `layer=bronze_silver`:

- **`pipeline_mode=split` (default)** — two separate pipelines. Silver waits for Bronze. Independent rollback and lifecycle management.
- **`pipeline_mode=combined`** — one pipeline, one update cycle. Lower overhead; best when Bronze and Silver always run together.

For the topology initially generated by `bundle-init`, choose the mode during
scaffolding. To add another topology—possibly using a different mode—use
`bundle-add-pipeline`. Existing pipeline resources can also be edited directly
before validation and redeployment.

## Bundle CLI commands

| Command | What it does |
|---|---|
| `bundle-init` | Scaffold a new SDP-META DAB from the packaged template |
| `bundle-prepare-wheel` | Build the local wheel and upload it to a UC Volume |
| `bundle-add-flow` | Append one or more flow entries to the bundle's onboarding file |
| `bundle-add-pipeline` | Add another independently configured pipeline topology |
| `bundle-validate` | Run `databricks bundle validate` plus SDP-META-specific consistency checks |

### Adding flows with bundle-add-flow

```bash
# Single flow (interactive prompts)
databricks labs sdp-meta bundle-add-flow

# Bulk from CSV
databricks labs sdp-meta bundle-add-flow
# pick "csv" mode and point at the file
```

`bundle-add-flow` pulls bundle defaults from `resources/variables.yml`, auto-increments `data_flow_id`, and refuses to write on ID collisions.

### Adding independent pipelines

One bundle can contain multiple pipeline topologies with different layers,
data-flow groups, and target schemas:

```bash
databricks labs sdp-meta bundle-add-pipeline
```

Choose a resource name, layer (`bronze`, `silver`, or `bronze_silver`), split
or combined mode where applicable, and the `data_flow_group`. The command
updates both `resources.pipelines` and the `pipelines` job. Add matching
onboarding rows with `bundle-add-flow`, then run `bundle-validate`.

:::tip
After editing the onboarding file, re-run only the **onboarding job** — not `databricks bundle deploy` — unless you also changed `resources/variables.yml` or the bundle YAML files.
:::
