<p align="center">
  <img src="docs/static/img/sdp-meta-readme-banner.png" alt="SDP-META — Metadata-driven Lakeflow Spark Declarative Pipelines" width="900"/>
</p>

<!-- Top bar will be removed from PyPi packaged versions -->
<!-- Dont remove: exclude package -->

[Documentation](https://databrickslabs.github.io/sdp-meta/) |
[Release Notes](CHANGELOG.md) |
[Migration Guide](https://databrickslabs.github.io/sdp-meta/docs/operations/migration) |
[Examples](https://github.com/databrickslabs/sdp-meta/tree/main/demo/conf)

<!-- Dont remove: end exclude package -->

---

[![Documentation](https://img.shields.io/badge/docs-passing-green)](https://databrickslabs.github.io/sdp-meta/) [![PyPI](https://img.shields.io/pypi/v/databricks-labs-sdp-meta?label=pypi)](https://pypi.org/project/databricks-labs-sdp-meta/) [![Build](https://img.shields.io/github/actions/workflow/status/databrickslabs/sdp-meta/onpush.yml?branch=main)](https://github.com/databrickslabs/sdp-meta/actions/workflows/onpush.yml) [![Coverage](https://img.shields.io/codecov/c/github/databrickslabs/sdp-meta)](https://codecov.io/gh/databrickslabs/sdp-meta) [![Style](https://img.shields.io/badge/code%20style-flake8-blue)](https://github.com/PyCQA/flake8) [![PyPI Downloads](https://static.pepy.tech/badge/databricks-labs-sdp-meta/month)](https://pepy.tech/projects/databricks-labs-sdp-meta)

---

## Project Overview

`SDP-META` is a metadata-driven framework for [Lakeflow Spark Declarative Pipelines](https://www.databricks.com/product/data-engineering/spark-declarative-pipelines). Define your Bronze and Silver pipelines in a JSON or YAML onboarding file — a single generic Declarative Pipeline reads the resulting DataflowSpec at runtime and builds the full processing graph automatically. Generated DABs can optionally chain a separate native SDP SQL Gold pipeline for business models.

You can also use SDP-META for **Gold only**: `bundle-init-gold` scaffolds a
native SQL pipeline over existing Unity Catalog tables, without SDP-META
Bronze, Silver, onboarding, or a runtime wheel. See the [Gold guide](docs/docs/guides/gold.md)
and the [Gold Builder worked example](skills/sdp-meta-gold-builder/references/workflows.md#worked-example-count-transactions-per-customer).

> 📺 **New to SDP-META?** Watch the [SDP-Meta Deep-Dive: Building Data Pipelines at Scale on Databricks](https://youtu.be/Z0CYboIzp9M) — a video walkthrough of the framework with a Demo.

**Who it's for:** platform and data engineering teams standardizing repeatable Bronze/Silver pipelines across many datasets — onboarding new feeds through metadata instead of new pipeline code, with consistent data quality, quarantine, CDC, clustering, and sink patterns available through Bundles, CLI, UI, MCP, and agent workflows. DAB users can extend those published Silver tables with native SDP SQL Gold models.

**When it's not the best fit:** one or two simple pipelines, teams seeking metadata-driven Gold onboarding (Gold uses native SDP SQL rather than DataflowSpec), tables that each need unique application logic, a managed connector and downstream logic that already satisfy the complete Bronze/Silver requirement, or a need for a formal support SLA (SDP-META is a Databricks Labs project). See the [Introduction](https://databrickslabs.github.io/sdp-meta/docs/intro) for the full positioning.

> **See the core value at scale:** the [At-Scale Auto Loader Demo](demo/README.md#at-scale-auto-loader-demo) generates 100 metadata-driven Bronze and Silver flows from one onboarding model. It compares inferred, hinted, and explicit schemas and validates evolution, rescued data, DQ quarantine, table-specific Silver logic, and the handoff to Gold—without writing 100 pipelines.

### Components

#### Metadata Interface

- **Onboarding file** (JSON or YAML) — sources, targets, CDC config, DQE rules. Examples: [`demo/conf/json/onboarding.template`](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/onboarding.template) · [`demo/conf/yml/onboarding.template.yml`](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/onboarding.template.yml)
- **Data quality engines** — Lakeflow SQL expectations and optional Databricks
  Labs DQX checks. Install DQX with
  `pip install "databricks-labs-sdp-meta[dqx]"`. See the
  [data-quality guide](https://databrickslabs.github.io/sdp-meta/docs/concepts/data-quality)
  and the new-engine [`examples/json/quality/`](examples/json/quality/) /
  [`examples/yml/quality/`](examples/yml/quality/) rules. Files under
  [`demo/conf/json/dqe/`](demo/conf/json/dqe/) use the
  [original expectation semantics](https://databrickslabs.github.io/sdp-meta/docs/concepts/data-quality#legacy-expectations).
- **Silver transformation file** — SQL `select_exp` and `where_clause` definitions. Examples: [`demo/conf/json/silver_transformations.json`](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/silver_transformations.json) · [`demo/conf/yml/silver_transformations.yml`](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/silver_transformations.yml)

#### Generic Lakeflow Spark Declarative Pipeline

- Reads DataflowSpec at runtime and dynamically wires sources, transformations, expectations, CDC flows, and sinks
- Supports Autoloader, Delta, Kafka, Eventhub, and Snapshot sources
- Applies [`create_auto_cdc_flow`](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes), [`append_flow`](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow), and [`create_sink`](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink) based on metadata

## High-Level Process Flow

![SDP-META Architecture](https://raw.githubusercontent.com/databrickslabs/sdp-meta/main/docs/static/img/sdp-meta-architecture.svg)

## Feature Matrix

### Pipeline Capabilities

| Feature | Layers |
|---|---|
| Input sources — Autoloader, Delta, Kafka, Eventhub, Snapshot | Bronze, Silver |
| Medallion architecture | Bronze → Silver |
| Bronze ↔ Silver pipeline chaining (`layer=bronze_silver`) | Both |
| Custom transformation functions | Bronze, Silver |
| Metadata-driven data quality with Lakeflow SQL expectations | Bronze, Silver |
| [Databricks Labs DQX](https://databrickslabs.github.io/sdp-meta/docs/concepts/data-quality/dqx) (optional) — native row-level checks that annotate every row in the main table by default, or route flagged rows to a separate quarantine table | Bronze, Silver (standard streaming flows) |
| Quarantine table | Bronze, Silver |
| Liquid clustering | Bronze, Bronze Quarantine, Silver |
| [`create_auto_cdc_flow`](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes) — CDC via `bronze_cdc_apply_changes` | Bronze, Silver |
| Multi-source CDC (`bronze_cdc_apply_changes_flows` / `silver_cdc_apply_changes_flows`) | Bronze, Silver |
| [`create_auto_cdc_from_snapshot_flow`](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes-from-snapshot) — Snapshot CDC | Bronze |
| [`append_flow`](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow) — via `bronze_append_flows` | Bronze |
| [`create_sink`](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-sink) — Delta and Kafka sinks | Bronze, Silver |
| Row filters | Bronze, Silver |
| Optional native SDP SQL business models in generated DABs | Gold |

### Deployment & Tooling

| Tool | Description |
|---|---|
| [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) | Git-tracked pipelines, `dev`/`prod` targets, CI/CD-ready. Commands: `bundle-init`, `bundle-prepare-wheel`, `bundle-add-flow`, `bundle-add-gold`, `bundle-validate`. See [`DAB_README.md`](DAB_README.md). |
| [SDP-META CLI](https://databrickslabs.github.io/sdp-meta/docs/getting-started/cli) | `databricks labs sdp-meta onboard` · `deploy` · `bundle-*` |
| [SDP-META App](https://databrickslabs.github.io/sdp-meta/docs/getting-started/app) | Browser-based UI for onboarding, deployment, and pipeline monitoring |
| [MCP Server](https://databrickslabs.github.io/sdp-meta/docs/getting-started/mcp) | AI-assisted pipeline scaffolding via MCP-capable AI tools (Claude Code, Cursor, Claude Desktop, and others) |
| [Unity Catalog Governance](docs/docs/concepts/governance/index.md) | Catalog-scoped table and column tagging with dry-run planning, assignment ownership, ABAC guidance, and optional DAB execution |
| [Agent Skill](https://databrickslabs.github.io/sdp-meta/docs/getting-started/agent-skill) | Portable workflow guidance for SDP-META-aware coding agents |

### Unity Catalog Governance

SDP-META provides declarative table and column tag management for **any Unity
Catalog table**, including tables created outside SDP-META. Store reviewed
assignments in a Git-managed `tags.yml`, preview changes with `--dry-run`, and
apply them with ownership-aware reconciliation that preserves unrelated manual
tags and prevents configuration sources from removing each other's assignments.

```bash
# Optional: generate a safe starter file from SDP-META onboarding targets
databricks labs sdp-meta generate-tags \
  --input onboarding.prod.yml \
  --output tags.yml \
  --environment prod \
  --catalog main_prod

# Plan changes for SDP-META or independently created Unity Catalog tables
databricks labs sdp-meta apply-tags \
  --tags-file tags.yml \
  --state-table main_prod.sdp_meta.uc_governance_tag_assignments \
  --warehouse-id "$DATABRICKS_WAREHOUSE_ID" \
  --dry-run
```

Highlights include governed and ordinary tags, table and column assignments,
safe stale-tag cleanup, conflict detection, metadata verification, auditable
Delta ownership state, ABAC guidance, a public Python `apply_tags()` API, and
an optional standalone DAB job.
Start with the [governance overview](docs/docs/concepts/governance/index.md) or
the [tagging guide](docs/docs/guides/governance/unity-catalog-tagging.md).
To try the API or CLI against four generated UC tables, use the
[interactive tagging demo](demo/governance-tagging/README.md).

## Getting Started

SDP-META has three ways to use it — pick the one that matches your role and how far you intend to take it:

1. **[Declarative Automation Bundle](GETTING_STARTED.md#path-a--declarative-automation-bundle-recommended)** *(recommended)* — `dev`/`prod` targets, git-tracked state, CI/CD-ready. `bundle-init --quickstart` skips every prompt and gets you a working bundle in one command.
2. **[Interactive `onboard` + `deploy` CLI](GETTING_STARTED.md#path-b--interactive-onboard--deploy-cli-exploration-only)** — kick the tires against a single workspace.
3. **[SDP-META Databricks App](GETTING_STARTED.md#path-c--sdp-meta-databricks-app-browser-ui)** — browser-based UI for non-developers, demos, and click-driven workflows.

See **[GETTING_STARTED.md](GETTING_STARTED.md)** for prereqs, install commands, full per-path walkthroughs, local development setup, and troubleshooting. Long form: [docs site](https://databrickslabs.github.io/sdp-meta/docs/getting-started).

## Upgrading from DLT-META

SDP-META v0.2.0 completes the rename from **DLT-META**. The compatibility
package, legacy imports, command forwarding, runner name, and task package
name are no longer supported. Persisted `dlt_meta_*` workspace keys are still
read with a deprecation warning and normalized to `sdp_meta_*`.

| Area | Old | New |
|---|---|---|
| PyPI package | `dlt-meta` | `databricks-labs-sdp-meta` |
| Labs CLI | `databricks labs dlt-meta` | `databricks labs sdp-meta` |
| Python imports | `from dlt_meta import ...` | `from databricks.labs.sdp_meta import ...` |

Before installing v0.2.0, uninstall `dlt-meta` so its stale `dlt_meta.pth`
startup hook cannot remain in the environment:

```bash
python -m pip uninstall -y dlt-meta
python -m pip install databricks-labs-sdp-meta==0.2.0
```

Existing onboarding specs, dataflow-spec tables, output data, and pipeline
checkpoints can be preserved. Update the active runner and configuration in
place; do not recreate the pipeline solely for the rename. See the
**[mandatory v0.2 migration guide](https://databrickslabs.github.io/sdp-meta/docs/operations/migration)**.

## Resources

- [Documentation](https://databrickslabs.github.io/sdp-meta/)
- [FAQ](https://databrickslabs.github.io/sdp-meta/docs/faq)
- [Video: SDP-Meta Deep-Dive](https://youtu.be/Z0CYboIzp9M)
- [CI/CD Automation](https://databrickslabs.github.io/sdp-meta/docs/operations/ci-cd)
- [Migration Guide](https://databrickslabs.github.io/sdp-meta/docs/operations/migration)
- [Release Notes](CHANGELOG.md)
- [GitHub Issues](https://github.com/databrickslabs/sdp-meta/issues)

## Project Support

Please note that all projects released under [`Databricks Labs`](https://www.databricks.com/learn/labs)
are provided for your exploration only, and are not formally supported by Databricks with Service Level Agreements
(SLAs). They are provided AS-IS and we do not make any guarantees of any kind. Please do not submit a support ticket
relating to any issues arising from the use of these projects.

Any issues discovered through the use of this project should be filed as issues on the Github Repo.  
They will be reviewed as time permits, but there are no formal SLAs for support.
