---
id: index
title: Guides
sidebar_position: 1
---

# Guides

| Scenario | Guide |
|---|---|
| Onboard and validate 100 file feeds through one metadata-driven Bronze/Silver architecture | [At-Scale Auto Loader demo](./autoloader#at-scale-auto-loader-demo) |
| Ingest files landing in S3, ADLS, or GCS using Databricks Autoloader | [Autoloader / Cloud Files](./autoloader) |
| Ingest from Kafka or Azure Event Hubs | [Kafka & Event Hubs](./kafka-eventhub) |
| CDC merge — Type 1 or Type 2 SCD from a change-data-capture source | [CDC with apply_changes](./cdc) |
| Full snapshot ingestion — replace-all semantics, not streaming | [Snapshot Ingestion](./snapshot) |
| Fan-out: one bronze table as source for multiple silver tables | [Silver Fanout](./silver-fanout) |
| Write pipeline output to an external Delta table or Kafka topic | [DLT Sink](./dlt-sink) |
| Multiple source paths (e.g. US, EU, APAC) → single target table | [Multi-Source CDC](./multi-source-cdc) |
| Filter rows at pipeline time by column value | [Row Filters](./row-filters) |
| Reconcile governed tags on Unity Catalog tables and columns | [Unity Catalog Tagging](./governance/unity-catalog-tagging) |
| Enforce masks and row filters from governed tags | [Governed Tags and ABAC](./governance/abac) |
| Build native SDP SQL business models over published Silver tables | [Native SQL Gold Layer](./gold) |
| Run native DQX checks on Bronze or Silver and choose how to write diagnostics | [Configure DQX](../concepts/data-quality/dqx.md) |
| Set up DQX dependencies in a bundle or the Databricks App | [Deploy DQX](../concepts/data-quality/dqx-deployment.md) |
