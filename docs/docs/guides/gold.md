---
id: gold
title: Native SQL Gold Layer
sidebar_position: 9
---

# Native SQL Gold Layer

SDP-META manages repeatable Bronze and Silver processing with DataflowSpec.
Gold runs business models as native Lakeflow Spark Declarative Pipelines SQL
in a separate pipeline. There is no Gold DataflowSpec or Python Gold runtime.

## Choose a deployment path

<a id="use-gold-without-sdp-meta-bronze-or-silver"></a>

- [**Standalone Gold quickstart**](./gold-standalone.md): Start from published
  Unity Catalog tables. No SDP-META Bronze, Silver, or onboarding required.

<a id="architecture-with-sdp-meta-silver"></a>
<a id="enable-gold-alongside-silver-in-a-new-bundle"></a>
<a id="add-gold-to-an-existing-bundle"></a>

- [**Gold after SDP-META Silver**](./gold-integrated.md): Enable Gold in a new
  or existing bundle. The generated job runs Gold after Silver succeeds.

## Build and operate models

<a id="author-and-review-models"></a>
<a id="validation-boundaries"></a>

- [**Author and validate Gold models**](./gold-models.md): Use a plain-English
  YAML brief with the Gold Builder skill, register hand-written SQL, or work
  directly with SQL. Learn what local validation can check.

<a id="best-practices"></a>
<a id="using-gold-at-scale"></a>
<a id="coordinate-refreshes"></a>
<a id="test-correctness-and-refresh-cost"></a>

- [**Run Gold at scale**](./gold-at-scale.md): Set bundle boundaries, coordinate
  refreshes, and test correctness and cost.

## Demos

Start with the [Gold-only walkthrough](./gold-standalone.md#deploy-and-verify)
for one model with known outputs, or run the
[million-transaction demo](./gold-at-scale.md#run-the-million-transaction-demo)
to see one SDP-META Bronze/Silver task followed by a separate native Gold task.
