---
title: Deploy DQX
---

# Deploy DQX

For manual installation and flow examples, see
[Configure DQX](./dqx.md).

## Databricks Asset Bundles

Select `quality_engine=dqx` when generating a bundle. The template installs
DQX and scaffolds annotation without a quarantine target. For a bundle
with both Bronze and Silver, the example Silver projection selects `id`
without carrying over the Bronze diagnostics. Add the business columns
you need to that projection. To opt into quarantine, set the layer's
`quality_mode` to `quarantine` and
[configure a quarantine target](./dqx.md#quarantine).

## Databricks App

The App defaults to the running SDP-META release's `dqx` extra, which
installs a supported DQX version and pandas. It skips the extra when it
confirms a Lakeflow-only deployment. If it cannot inspect all selected
DataflowSpecs and has no override or saved dependency, it uses the extra
as a fallback.

To override the default, set `SDP_META_QUALITY_ENGINE_DEPENDENCY` to one of:

- A DQX requirement bounded within the supported range, such as
  `databricks-labs-dqx>=0.14,<=0.17.2` or `databricks-labs-dqx==0.17.2`.
- A `databricks_labs_dqx-<version>-*.whl` path or URL for a supported version.
  Signed URL query strings are allowed.
- The SDP-META `dqx` extra pinned to the App's own SDP-META version, such as
  `databricks-labs-sdp-meta[dqx]==0.2.0` or
  `databricks-labs-sdp-meta[dqx] @ file:///Volumes/.../databricks_labs_sdp_meta-0.2.0-py3-none-any.whl`.

The App does not offer DQX if the override is unpinned, open-ended,
contradictory (for example `==0.16,!=0.16`), or outside the supported range.
It also rejects environment markers, direct references that name a
different package than the wheel, and bare wheel paths with `[extras]`.
