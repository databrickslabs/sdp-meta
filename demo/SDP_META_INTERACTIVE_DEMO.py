# Databricks notebook source
# MAGIC %md
# MAGIC # SDP-META (formerly DLT-META) - Interactive Demo
# MAGIC
# MAGIC **SDP-META** is a metadata-driven framework for
# MAGIC [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/en/delta-live-tables/index.html).
# MAGIC It automates Bronze and Silver data pipelines by leveraging metadata
# MAGIC recorded in an onboarding JSON/YAML file.
# MAGIC A single generic pipeline reads the **DataflowSpec** metadata and
# MAGIC orchestrates all data processing workloads.
# MAGIC
# MAGIC ### Architecture
# MAGIC ```
# MAGIC ┌──────────────────┐    ┌───────────────────┐    ┌────────────────────────┐
# MAGIC │  Onboarding File │───>│  OnboardDataflow   │───>│  DataflowSpec Tables   │
# MAGIC │  (JSON / YAML)   │    │  spec API          │    │  (Bronze/Silver Delta) │
# MAGIC └──────────────────┘    └───────────────────┘    └──────────┬─────────────┘
# MAGIC                                                             │
# MAGIC                                                             ▼
# MAGIC                                                ┌────────────────────────┐
# MAGIC                                                │  Generic Lakeflow      │
# MAGIC                                                │  Declarative Pipeline  │
# MAGIC                                                │  (reads DataflowSpec,  │
# MAGIC                                                │  creates Bronze/Silver)│
# MAGIC                                                └────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### GitHub Resources
# MAGIC | Resource | Link |
# MAGIC |----------|------|
# MAGIC | **Source Code** | [sdp_meta](https://github.com/databrickslabs/sdp-meta/tree/main/src/databricks/labs/sdp_meta) |
# MAGIC | **Onboarding Template (JSON / YAML)** | [json/onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/onboarding.template) / [yml/onboarding.template.yml](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/onboarding.template.yml) |
# MAGIC | **Append Flow Template (JSON / YAML)** | [json/cloudfiles-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/cloudfiles-onboarding.template) / [yml/cloudfiles-onboarding.template.yml](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/cloudfiles-onboarding.template.yml) |
# MAGIC | **Snapshot Template (JSON / YAML)** | [json/snapshot-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/snapshot-onboarding.template) / [yml/snapshot-onboarding.template.yml](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/snapshot-onboarding.template.yml) |
# MAGIC | **Sink Template (JSON / YAML)** | [json/kafka-sink-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/kafka-sink-onboarding.template) / [yml/kafka-sink-onboarding.template.yml](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/kafka-sink-onboarding.template.yml) |
# MAGIC | **Silver Transformations (JSON / YAML)** | [json/silver_transformations.json](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/silver_transformations.json) / [yml/silver_transformations.yml](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/silver_transformations.yml) |
# MAGIC | **Data Quality (DQE)** | [json/dqe/](https://github.com/databrickslabs/sdp-meta/tree/main/demo/conf/json/dqe) / [yml/dqe/](https://github.com/databrickslabs/sdp-meta/tree/main/demo/conf/yml/dqe) |
# MAGIC | **Documentation** | [databrickslabs.github.io/sdp-meta](https://databrickslabs.github.io/sdp-meta/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Prerequisites: Fill in Your Details
# MAGIC
# MAGIC Set the parameters below then run **all cells in order**.
# MAGIC Everything else is created automatically.
# MAGIC
# MAGIC | Parameter | Description |
# MAGIC |-----------|-------------|
# MAGIC | **Git Branch** | Branch on `databrickslabs/sdp-meta` used to (a) install SDP-META when `Install Source = git_branch` and (b) fetch demo datasets / onboarding templates from `raw.githubusercontent.com` |
# MAGIC | **UC Catalog Name** | Unity Catalog catalog for the demo |
# MAGIC | **UC Schema Name** | Schema within the catalog |
# MAGIC | **Data Source** | `dbdatagen` (generate synthetic data) or `github` (download from repo) |
# MAGIC | **Bronze Quality Engine** | `legacy` (existing DQE expectations), `lakeflow` (built-in quality engine), or `dqx` (Databricks Labs DQX with row diagnostics) |
# MAGIC | **DQX Output Mode** | When using DQX, `annotate` (default) keeps all Bronze rows with diagnostics and requires an SDP-META build that supports annotation. Use `quarantine` to split flagged rows into a separate table, including with older DQX-capable builds. |
# MAGIC | **Install Source** | `git_branch` (default — installs SDP-META from the GitHub branch above), `pypi` (installs `databricks-labs-sdp-meta` from PyPI — preferred for published releases), or `whl_file` (installs from a pre-built wheel — preferred when validating a local build) |
# MAGIC | **Wheel File Path** | Required only when `Install Source = whl_file`. Path to the SDP-META wheel on a Volume / Workspace, e.g. `/Volumes/<catalog>/<schema>/<volume>/sdp_meta-<version>-py3-none-any.whl` |
# MAGIC | **PyPI Version** | Optional version pin when `Install Source = pypi` (e.g. `0.2.0`). Leave blank to install the latest published `databricks-labs-sdp-meta` |

# COMMAND ----------

dbutils.widgets.text(
    name="git_branch",
    defaultValue="main",
    label="Git Branch"
)
dbutils.widgets.text(
    name="uc_catalog_name",
    defaultValue="sdp_meta_demo",
    label="UC Catalog Name"
)
dbutils.widgets.text(
    name="uc_schema_name",
    defaultValue="retail_data",
    label="UC Schema Name"
)
dbutils.widgets.dropdown(
    name="data_source",
    defaultValue="dbdatagen",
    choices=["dbdatagen", "github"],
    label="Data Source"
)
dbutils.widgets.dropdown(
    name="onboarding_format",
    defaultValue="json",
    choices=["json", "yml"],
    label="Onboarding File Format"
)
dbutils.widgets.dropdown(
    name="quality_engine",
    defaultValue="legacy",
    choices=["legacy", "lakeflow", "dqx"],
    label="Bronze Quality Engine"
)
dbutils.widgets.dropdown(
    name="dqx_output_mode",
    defaultValue="annotate",
    choices=["annotate", "quarantine"],
    label="DQX Output Mode"
)
dbutils.widgets.dropdown(
    name="gold_enabled",
    defaultValue="true",
    choices=["false", "true"],
    label="Run Native SQL Gold Stage"
)
# Lets the demo install SDP-META either from the GitHub branch
# (default — anyone can run the demo without building) or from a
# pre-built wheel on a Volume / Workspace path (preferred when
# validating a local build before merging). Note: ``git_branch`` is
# still used regardless of this choice — it controls where demo
# datasets and onboarding templates are fetched from on raw.github.
dbutils.widgets.dropdown(
    name="install_source",
    defaultValue="git_branch",
    choices=["git_branch", "pypi", "whl_file"],
    label="Install Source"
)
dbutils.widgets.text(
    name="whl_file_path",
    defaultValue="",
    label="Wheel File Path (when install_source=whl_file)"
)
dbutils.widgets.text(
    name="pypi_version",
    defaultValue="",
    label="PyPI Version (when install_source=pypi, optional)"
)
# Final-validation toggle. Off by default so SAs walking through the
# demo interactively don't get an unexpected hard fail at the end.
# When ``true``, the cell at the bottom of the notebook turns the demo
# into a smoke test: it asserts the deterministic tables hit their
# expected row counts and that every demo-produced table is non-empty.
# Use this in CI / pre-release smoke runs.
dbutils.widgets.dropdown(
    name="validate_counts",
    defaultValue="false",
    choices=["false", "true"],
    label="Validate Counts (smoke test mode)"
)
# Cleanup toggle. Off by default so SAs walking through the demo
# interactively can keep poking at bronze/silver tables after the
# notebook finishes. When ``true``, the cleanup cell at the bottom of
# the notebook cleans up per-run resources after verifying schema
# ownership (pipelines, runner notebooks, and schemas including the
# config volume). The user-supplied UC catalog is intentionally
# preserved -- it's shared across runs and would clobber other
# work if dropped here. Use this in CI runs that need to leave the
# workspace clean.
dbutils.widgets.dropdown(
    name="cleanup",
    defaultValue="false",
    choices=["false", "true"],
    label="Cleanup (drop per-run resources at end)"
)

# COMMAND ----------

git_branch = dbutils.widgets.get("git_branch")
uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
uc_schema_name = dbutils.widgets.get("uc_schema_name")
data_source = dbutils.widgets.get("data_source")
onboarding_format = dbutils.widgets.get("onboarding_format")
quality_engine = dbutils.widgets.get("quality_engine")
gold_enabled = dbutils.widgets.get("gold_enabled").lower() == "true"
install_source = dbutils.widgets.get("install_source")
whl_file_path = dbutils.widgets.get("whl_file_path").strip()
pypi_version = dbutils.widgets.get("pypi_version").strip()
validate_counts = dbutils.widgets.get("validate_counts").lower() == "true"
cleanup = dbutils.widgets.get("cleanup").lower() == "true"

# Reject illegal UC identifiers up-front. The demo notebook splices these
# names directly into SQL throughout the rest of the cells, so any value
# that isn't a regular SQL identifier would only blow up much later with
# a confusing Spark error (issue #261).
#
# IMPORTANT: this cell runs *before* the %pip install of sdp-meta below,
# so we cannot import ``databricks.labs.sdp_meta.identifiers`` here -- it
# isn't on PYTHONPATH yet. We inline the same regular-SQL-identifier rule
# that ``validate_uc_identifier`` enforces (``[A-Za-z_][A-Za-z0-9_]*``,
# max 255 chars). The canonical, import-based check still happens after
# the Python restart in cell 1.1.
#
# KEEP IN SYNC WITH src/databricks/labs/sdp_meta/identifiers.py
# (``_REGULAR_IDENT_RE`` and ``_MAX_IDENT_LEN``). If the canonical regex
# or max-length tightens/loosens there, mirror the change here -- otherwise
# this pre-install gate will silently drift from the post-install one and
# the demo will reject names the rest of the codebase accepts (or vice
# versa).
import re as _re_preinstall
_REGULAR_IDENT_RE_PREINSTALL = _re_preinstall.compile(r"^[A-Za-z_][A-Za-z0-9_]*\Z")

def _validate_uc_identifier_preinstall(name, *, kind):
    if not isinstance(name, str) or not name:
        raise ValueError(
            f"{kind} must be a non-empty string, got {type(name).__name__}: {name!r}"
        )
    if len(name) > 255:
        raise ValueError(
            f"{kind} {name!r} is {len(name)} characters; maximum allowed is 255"
        )
    if not _REGULAR_IDENT_RE_PREINSTALL.match(name):
        raise ValueError(
            f"{kind} {name!r} is not a valid Databricks SQL regular identifier. "
            f"Names must match {_REGULAR_IDENT_RE_PREINSTALL.pattern} (letters, "
            f"digits and underscores only; must start with a letter or "
            f"underscore). Hyphens, periods, spaces and leading digits are not "
            f"supported."
        )

_validate_uc_identifier_preinstall(uc_catalog_name, kind="uc_catalog_name widget")
_validate_uc_identifier_preinstall(uc_schema_name, kind="uc_schema_name widget")

# Resolve the install target up-front so every downstream consumer
# (this notebook's %pip install, the runner-notebook %pip install, and
# the ``sdp_meta_whl`` pipeline config key passed into all 3 pipelines)
# uses the exact same value. Fail fast on a missing wheel path here —
# otherwise the error surfaces later inside the embedded runner
# notebook where it's much harder to diagnose.
if install_source == "whl_file":
    if not whl_file_path:
        raise ValueError(
            "install_source=whl_file requires the 'whl_file_path' widget "
            "to be set (e.g. /Volumes/<catalog>/<schema>/<volume>/"
            "sdp_meta-<version>-py3-none-any.whl). Either set the path "
            "or switch install_source back to 'git_branch'."
        )
    sdp_meta_install_target = whl_file_path
elif install_source == "pypi":
    # Install the published wheel from PyPI. Optional ``pypi_version``
    # widget pins a specific release (e.g. ``0.2.0``); leaving it blank
    # installs the latest canonical ``databricks-labs-sdp-meta`` release.
    if pypi_version:
        sdp_meta_install_target = (
            f"databricks-labs-sdp-meta=={pypi_version}"
        )
    else:
        sdp_meta_install_target = "databricks-labs-sdp-meta"
else:
    sdp_meta_install_target = (
        f"git+https://github.com/databrickslabs/"
        f"sdp-meta.git@{git_branch}"
    )

print(f"Git Branch         : {git_branch}")
print(f"UC Catalog         : {uc_catalog_name}")
print(f"UC Schema          : {uc_schema_name}")
print(f"Data Source        : {data_source}")
print(f"Onboarding Format  : {onboarding_format}")
print(f"Bronze Quality     : {quality_engine}")
print(f"Install Source     : {install_source}")
print(f"Install Target     : {sdp_meta_install_target}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Install SDP-META
# MAGIC
# MAGIC Installs from the chosen `Install Source`:
# MAGIC - `git_branch` — `pip install git+https://github.com/databrickslabs/sdp-meta.git@<branch>`
# MAGIC - `pypi` — `pip install databricks-labs-sdp-meta[==<version>]` (the published release on PyPI)
# MAGIC - `whl_file` — `pip install <whl_file_path>` (wheel on a Volume / Workspace path)

# COMMAND ----------

# Install the core package first. If DQX is selected, read the compatible
# DQX requirement from the installed SDP-META distribution metadata rather
# than duplicating a version range in this demo.
extra_packages = " dbldatagen" if data_source == "dbdatagen" else ""
packages = sdp_meta_install_target + extra_packages
%pip install $packages

quality_engine_dependency = "packaging"
if quality_engine == "dqx":
    from importlib.metadata import requires as _distribution_requires
    from packaging.requirements import Requirement as _Requirement
    from packaging.utils import canonicalize_name as _canonicalize_name

    for _requirement_text in (
        _distribution_requires("databricks-labs-sdp-meta") or ()
    ):
        _requirement = _Requirement(_requirement_text)
        if _canonicalize_name(_requirement.name) == "databricks-labs-dqx":
            quality_engine_dependency = (
                f"'{_requirement.name}{_requirement.specifier}'"
            )
            break
    else:
        raise RuntimeError(
            "Installed SDP-META package metadata does not declare the DQX "
            "optional dependency. Rebuild/reinstall SDP-META with its dqx extra."
        )

%pip install $quality_engine_dependency
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Demo Summary
# MAGIC
# MAGIC **Use Case:** MySQL → AWS DMS Replication → S3 (CSV)
# MAGIC → Bronze (Lakeflow Spark Declarative Pipeline)
# MAGIC → Silver (CDC / SCD Type 2)
# MAGIC
# MAGIC | Stage | What You'll Do |
# MAGIC |-------|---------------|
# MAGIC | **1** | Setup — catalog, schema, volume, create resources |
# MAGIC | **2** | Onboard **Customers** & **Transactions** feeds |
# MAGIC | **3** | Create pipeline runner & Lakeflow Spark Declarative Pipeline |
# MAGIC | **4** | Validate initial load (Bronze + Silver tables) |
# MAGIC | **5** | Add **Products** & **Stores** feeds |
# MAGIC | **6** | Push incremental CDC data and re-run |
# MAGIC | **7** | Validate incremental results (SCD Type 2 history) |
# MAGIC | **8** | **Append Flow** — multi-source ingestion with file metadata |
# MAGIC | **9** | **Apply Changes From Snapshot** — SCD Type 1 & 2 |
# MAGIC | **10** | **DLT Sink** — write to external delta table |
# MAGIC | **11** | **Multi-Source AUTO CDC** — N regional CDC sources merged into 1 silver target |
# MAGIC | **12** | **Row-Level Filtering** — UC row filters on Bronze and Silver |
# MAGIC | **13** | **Auto Loader Schema Inference & Evolution** — no source DDL |
# MAGIC
# MAGIC ### Features Demonstrated
# MAGIC - Metadata-driven onboarding (JSON or YAML → DataflowSpec tables, controlled by the `Onboarding File Format` widget)
# MAGIC - CloudFiles (Autoloader) ingestion
# MAGIC - CDC with `apply_changes` (SCD Type 2)
# MAGIC - Selectable Bronze quality: legacy DQE, built-in Lakeflow, or Databricks Labs DQX
# MAGIC - Quarantine tables for bad data
# MAGIC - Liquid clustering (`cluster_by`, `cluster_by_auto`)
# MAGIC - Silver transformations (column selection, expressions)
# MAGIC - Adding new feeds without modifying the pipeline
# MAGIC - Incremental processing
# MAGIC - **Append Flow** — `dp.append_flow` for multi-source → same target
# MAGIC - **File Metadata** — `_metadata.file_name`, `_metadata.file_path`
# MAGIC - **Apply Changes From Snapshot** — snapshot-based SCD Type 1 & 2
# MAGIC - **Pipeline Sink** — `dp.create_sink` to write to external delta
# MAGIC - **Multi-Source AUTO CDC** — N `dp.create_auto_cdc_flow` calls fan in to one silver target ([#294](https://github.com/databrickslabs/sdp-meta/issues/294))
# MAGIC - **Auto Loader Schema Inference & Evolution** — `schemaHints`, additive columns, and rescued incompatible values without `source_schema_path`

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 1: Setup

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.1 Re-read widget values (after Python restart)

# COMMAND ----------

import csv
import json
import yaml
import os
import time
from uuid import UUID, uuid4

from pyspark.sql import Row

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import AlreadyExists, BadRequest, NotFound, ResourceAlreadyExists
from databricks.sdk.service.pipelines import (
    FileLibrary,
    NotebookLibrary,
    PipelineLibrary,
)
from databricks.sdk.service.workspace import (
    ImportFormat, Language,
)

git_branch = dbutils.widgets.get("git_branch")
uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
uc_schema_name = dbutils.widgets.get("uc_schema_name")
data_source = dbutils.widgets.get("data_source")
onboarding_format = dbutils.widgets.get("onboarding_format")
quality_engine = dbutils.widgets.get("quality_engine")
dqx_output_mode = dbutils.widgets.get("dqx_output_mode")
dqx_annotates = quality_engine == "dqx" and dqx_output_mode == "annotate"
gold_enabled = dbutils.widgets.get("gold_enabled").lower() == "true"
install_source = dbutils.widgets.get("install_source")
whl_file_path = dbutils.widgets.get("whl_file_path").strip()
pypi_version = dbutils.widgets.get("pypi_version").strip()
validate_counts = dbutils.widgets.get("validate_counts").lower() == "true"
cleanup = dbutils.widgets.get("cleanup").lower() == "true"

# Re-resolve the install target after the Python restart so the
# pipeline runner notebooks (created later in this same cell-group) get
# the right value pumped into ``sdp_meta_whl``. Mirrors the resolution
# in the prerequisites cell — keep both copies in sync.
if install_source == "whl_file":
    if not whl_file_path:
        raise ValueError(
            "install_source=whl_file requires the 'whl_file_path' widget "
            "to be set."
        )
    sdp_meta_install_target = whl_file_path
elif install_source == "pypi":
    if pypi_version:
        sdp_meta_install_target = (
            f"databricks-labs-sdp-meta=={pypi_version}"
        )
    else:
        sdp_meta_install_target = "databricks-labs-sdp-meta"
else:
    sdp_meta_install_target = (
        f"git+https://github.com/databrickslabs/"
        f"sdp-meta.git@{git_branch}"
    )

def _check_dqx_output_mode_support(quality_engine, output_mode, install_target):
    """Check the installed onboarding code, regardless of the install source."""
    if quality_engine != "dqx":
        return False

    from importlib import import_module

    module_name = "databricks.labs.sdp_meta.quality.onboarding_preflight"
    try:
        preflight = import_module(module_name)
    except ModuleNotFoundError as err:
        if err.name not in (module_name, "databricks.labs.sdp_meta.quality"):
            raise
        supports_output_mode = False
    else:
        supports_output_mode = callable(getattr(preflight, "resolve_dqx_output_mode", None))

    if output_mode == "annotate" and not supports_output_mode:
        raise RuntimeError(
            f"Installed SDP-META ({install_target}) does not support DQX annotation. "
            "Install an SDP-META build with DQX annotation support, or select "
            "dqx_output_mode=quarantine (--dqx-output-mode quarantine in the launcher)."
        )
    return supports_output_mode


dqx_supports_output_mode = _check_dqx_output_mode_support(
    quality_engine, dqx_output_mode, sdp_meta_install_target
)

# Resolve the DQX dependency from this installed wheel's optional-extra
# metadata. Pipeline runner notebooks use this exact compatible requirement.
quality_engine_dependency = "packaging"
if quality_engine == "dqx":
    from importlib.metadata import requires as _distribution_requires
    from packaging.requirements import Requirement as _Requirement
    from packaging.utils import canonicalize_name as _canonicalize_name

    for _requirement_text in (
        _distribution_requires("databricks-labs-sdp-meta") or ()
    ):
        _requirement = _Requirement(_requirement_text)
        if _canonicalize_name(_requirement.name) == "databricks-labs-dqx":
            quality_engine_dependency = (
                f"'{_requirement.name}{_requirement.specifier}'"
            )
            break
    else:
        raise RuntimeError(
            "Installed SDP-META package metadata does not declare its DQX "
            "optional dependency."
        )

# Re-validate after re-reading widgets in this cell to match the strict
# regular SQL identifier rule used everywhere else (issue #261). Cheap
# and keeps every entry point honest.
from databricks.labs.sdp_meta.identifiers import validate_uc_identifier  # noqa: E402
validate_uc_identifier(uc_catalog_name, kind="uc_catalog_name widget")
validate_uc_identifier(uc_schema_name, kind="uc_schema_name widget")

w = WorkspaceClient()


class PipelineUpdateError(RuntimeError):
    """Pipeline terminal failure with the update ID retained for recovery."""

    def __init__(self, pipeline_id, update_id, state, pipeline_url):
        self.pipeline_id = pipeline_id
        self.update_id = update_id
        self.state = state
        super().__init__(
            f"Pipeline ended with state: {state}. "
            f"Check the pipeline UI for details: {pipeline_url}"
        )


def wait_for_pipeline_update(w, pipeline_id, update_id, label=""):
    """Block until an already-started pipeline update completes."""
    host = w.config.host.rstrip("/")
    pipeline_url = f"{host}/pipelines/{pipeline_id}/updates/{update_id}"
    tag = f" ({label})" if label else ""
    print(f"Waiting for pipeline update{tag} — update_id: {update_id}")
    print(f"  URL: {pipeline_url}")
    while True:
        info = w.pipelines.get_update(
            pipeline_id=pipeline_id, update_id=update_id
        )
        state = info.update.state.value
        print(f"  state: {state}")
        if state in ("COMPLETED", "FAILED", "CANCELED"):
            break
        time.sleep(20)
    if state != "COMPLETED":
        raise PipelineUpdateError(
            pipeline_id, update_id, state, pipeline_url
        )
    print("Pipeline completed successfully.")


def run_pipeline_and_wait(w, pipeline_id, label="", full_refresh=False):
    """Start a pipeline update and block until it completes."""
    resp = w.pipelines.start_update(
        pipeline_id=pipeline_id,
        full_refresh=full_refresh,
    )
    update_id = resp.update_id
    tag = f" ({label})" if label else ""
    print(f"Pipeline started{tag} — update_id: {update_id}")
    wait_for_pipeline_update(w, pipeline_id, update_id, label=label)


def find_successor_update(
    w, pipeline_id, canceled_update_id, timeout_seconds=120
):
    """Find the newer update Lakeflow may start after schema discovery."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        updates = list(
            w.pipelines.get(pipeline_id).latest_updates or []
        )
        update_ids = [update.update_id for update in updates]
        if canceled_update_id in update_ids:
            canceled_index = update_ids.index(canceled_update_id)
            if canceled_index > 0:
                # latest_updates is ordered newest first. Any entry before the
                # canceled update was created as its automatic successor.
                return updates[0].update_id
        time.sleep(5)
    return None


def create_pipeline(ws, *, retryable_errors=(Exception,), **kwargs):
    """Create a Databricks pipeline, tolerating both the modern ``schema=``
    parameter and the legacy ``target=`` parameter.

    Thin wrapper around ``ws.pipelines.create(...)``. The SDK requires
    exactly one of ``schema`` or ``target``. ``schema`` is the
    direct-publishing-mode (DPM) API and is what Unity-Catalog workspaces
    with DPM enabled expect; ``target`` is the legacy fallback still
    needed on workspaces / pipelines where DPM is not enabled. This
    helper tries ``schema=`` first and retries with ``target=`` if the
    first attempt is rejected. If both fail, it raises a single
    ``RuntimeError`` that shows both underlying errors so the caller can
    see exactly why each attempt failed.

    Deprecation note: ``target=`` is documented as deprecated for
    pipeline creation in favor of ``schema=``. When it is fully removed
    from the SDK, the fallback branch below simply becomes dead code
    (``schema=`` succeeds on every DPM-enabled workspace, so we return
    before reaching the fallback) and this helper can be replaced with
    a plain ``ws.pipelines.create(**kwargs)`` call.
    """
    if "schema" not in kwargs:
        return ws.pipelines.create(**kwargs)
    schema_val = kwargs.pop("schema")
    try:
        return ws.pipelines.create(schema=schema_val, **kwargs)
    except retryable_errors as e_schema:
        print(
            f"  [warn] pipelines.create(schema={schema_val!r}) failed: "
            f"{type(e_schema).__name__}: {e_schema}"
        )
        print(f"  [info] retrying with legacy target={schema_val!r} ...")
        try:
            return ws.pipelines.create(target=schema_val, **kwargs)
        except Exception as e_target:
            raise RuntimeError(
                f"pipelines.create() failed with both parameter forms.\n"
                f"  schema={schema_val!r}: "
                f"{type(e_schema).__name__}: {e_schema}\n"
                f"  target={schema_val!r}: "
                f"{type(e_target).__name__}: {e_target}"
            ) from e_target


def _write_onboarding(data, path):
    with open(path, "w") as fh:
        if path.endswith(".yml") or path.endswith(".yaml"):
            yaml.dump(data, fh, default_flow_style=False, allow_unicode=True)
        else:
            json.dump(data, fh, indent=2)


def _read_onboarding(path):
    with open(path, "r") as fh:
        if path.endswith(".yml") or path.endswith(".yaml"):
            return yaml.safe_load(fh)
        else:
            return json.load(fh)


# Extension used for every silver-transformation and DQE config file. Driven
# by the `onboarding_format` widget so the entire demo (onboarding spec +
# referenced silver/DQ files) stays in one consistent format.
conf_ext = "yml" if onboarding_format in ("yml", "yaml") else "json"


def _write_conf(data, path):
    """Serialize a config dict/list as YAML or JSON based on the path suffix."""
    with open(path, "w") as fh:
        if path.endswith((".yml", ".yaml")):
            yaml.dump(data, fh, default_flow_style=False, allow_unicode=True)
        else:
            json.dump(data, fh, indent=4)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.2 Create Catalog, Schema, and Volume

# COMMAND ----------

bronze_schema = f"{uc_schema_name}_bronze"
silver_schema = f"{uc_schema_name}_silver"
gold_schema = f"{uc_schema_name}_gold"
# DLT direct publishing mode requires a pipeline-level target schema.
# This schema is a placeholder only — every table sets its own schema
# via DataflowSpec so nothing is ever written here.
pipeline_target_schema = f"{uc_schema_name}_pipeline_default"

uc_volume_path = f"/Volumes/{uc_catalog_name}/{uc_schema_name}/config"
demo_schema_record_file = f"{uc_volume_path}/demo_schema_ownership.json"


# BEGIN DEMO OWNERSHIP UUID HELPER
def _is_demo_uuid(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except ValueError:
        return False
# END DEMO OWNERSHIP UUID HELPER


def _demo_schema_fqn(schema):
    return f"{uc_catalog_name}.{schema}"


def _non_gold_demo_schemas():
    return (uc_schema_name, bronze_schema, silver_schema, pipeline_target_schema)


def _get_demo_schema(fqn):
    try:
        return w.schemas.get(fqn)
    except NotFound:
        return None


def _verified_demo_schema(fqn, schema_id):
    schema = _get_demo_schema(fqn)
    if schema is not None and schema.schema_id != schema_id:
        raise RuntimeError(f"Schema {fqn} does not match the demo ownership record")
    return schema


def _read_demo_schema_record():
    try:
        with open(demo_schema_record_file) as fh:
            record = json.load(fh)
    except FileNotFoundError:
        return None
    except ValueError as exc:
        raise RuntimeError("Invalid demo schema ownership record") from exc

    fqn = _demo_schema_fqn(uc_schema_name)
    if not (
        isinstance(record, dict)
        and record.get("workspace") == w.config.host.rstrip("/")
        and record.get("run") == fqn
        and isinstance(record.get("schemas"), dict)
        and record["schemas"].keys() == set(_non_gold_demo_schemas())
        and all(_is_demo_uuid(schema_id) for schema_id in record["schemas"].values())
        and len(set(record["schemas"].values())) == len(record["schemas"])
    ):
        raise RuntimeError(f"Unverified demo schema ownership record for {fqn}")
    return record["schemas"]


def _prepare_demo_schemas():
    config_fqn = _demo_schema_fqn(uc_schema_name)
    if _get_demo_schema(config_fqn) is not None:
        schema_ids = _read_demo_schema_record()
        if schema_ids is None:
            raise RuntimeError(
                f"Schema {config_fqn} already exists without a demo ownership "
                "record. Choose a fresh uc_schema_name."
            )
        for name, schema_id in schema_ids.items():
            fqn = _demo_schema_fqn(name)
            if _verified_demo_schema(fqn, schema_id) is None:
                raise RuntimeError(f"Recorded demo schema {fqn} is missing. Choose a fresh uc_schema_name.")
        return

    # Check for collisions before allocating anything. Strict creates also
    # fail closed if another run creates a schema after this check.
    for name in _non_gold_demo_schemas()[1:]:
        fqn = _demo_schema_fqn(name)
        if _get_demo_schema(fqn) is not None:
            raise RuntimeError(f"Schema {fqn} already exists. Choose a fresh uc_schema_name.")

    schema_ids = {}
    for name in _non_gold_demo_schemas():
        try:
            schema = w.schemas.create(name=name, catalog_name=uc_catalog_name)
        except (AlreadyExists, ResourceAlreadyExists) as exc:
            raise RuntimeError(
                f"Schema {_demo_schema_fqn(name)} already exists. Choose a fresh uc_schema_name."
            ) from exc
        if not _is_demo_uuid(schema.schema_id) or schema.schema_id in schema_ids.values():
            raise RuntimeError(f"No valid, distinct schema ID returned for {_demo_schema_fqn(name)}")
        schema_ids[name] = schema.schema_id

    # Publish evidence only after every schema was created by this run.
    # A partial setup without a complete record is left for manual review.
    spark.sql(f"CREATE VOLUME {config_fqn}.config")
    with open(demo_schema_record_file, "x") as fh:
        json.dump({"workspace": w.config.host.rstrip("/"), "run": config_fqn, "schemas": schema_ids}, fh)


_prepare_demo_schemas()
spark.sql(f"USE CATALOG {uc_catalog_name}")
spark.sql(f"USE SCHEMA {uc_schema_name}")

# Row-filter UDF (UC Row-Level Security). `bronze_row_filter` /
# `silver_row_filter` in the onboarding spec is a *reference* to this
# function, so it must exist before the pipeline first creates the
# target table -- otherwise CREATE TABLE will fail.
#
# Predicate: admins see all rows; everyone else sees only customer_id
# <= 100. With NUM_CUSTOMERS=200 in this demo, that's half the rows
# for a non-admin reader -- a deterministic, visible signal that the
# filter is in effect (Stage 12 verifies it).
spark.sql(f"""
    CREATE OR REPLACE FUNCTION
        {uc_catalog_name}.{uc_schema_name}.customer_id_filter(cid INT)
    RETURNS BOOLEAN
    RETURN
        is_account_group_member('admins')
        OR cid IS NULL
        OR cid <= 100
""")

NON_GOLD_PIPELINE_FILES = {
    "main": "pipeline_id.txt",
    "snapshot": "snapshot_pipeline_id.txt",
    "sink": "sink_pipeline_id.txt",
    "msc": "msc_pipeline_id.txt",
    "schema_evolution": "schema_evolution_pipeline_id.txt",
}
NON_GOLD_PIPELINE_OWNER_KEY = "sdp_meta_demo.pipeline_owner"


def _non_gold_pipeline_context(role, config_schema_id):
    return {
        "workspace": w.config.host.rstrip("/"),
        "run": _demo_schema_fqn(uc_schema_name),
        "config_schema_id": config_schema_id,
        "role": role,
        "target": _demo_schema_fqn(bronze_schema),
        "name": f"sdp_meta_demo.{role}.{_demo_schema_fqn(uc_schema_name)}",
    }


def _read_non_gold_pipeline_record(role, config_schema_id):
    # Keep the original paths so legacy bare IDs fail closed.
    path = f"{uc_volume_path}/{NON_GOLD_PIPELINE_FILES[role]}"
    try:
        with open(path) as fh:
            record = json.load(fh)
    except FileNotFoundError:
        try:
            os.stat(f"{path}.pending")
        except FileNotFoundError:
            return path, None
        raise RuntimeError(f"Incomplete {role} pipeline creation; review {path}.pending")
    except ValueError as exc:
        raise RuntimeError(f"Unverified {role} pipeline ownership record: {path}") from exc

    context = _non_gold_pipeline_context(role, config_schema_id)
    if not (
        isinstance(record, dict)
        and all(record.get(key) == value for key, value in context.items())
        and _is_demo_uuid(record.get("owner"))
        and _is_demo_uuid(record.get("pipeline_id"))
    ):
        raise RuntimeError(f"Unverified {role} pipeline ownership record: {path}")
    return path, record


def _owned_non_gold_pipeline(record):
    pipeline_id = record["pipeline_id"]
    try:
        pipeline = w.pipelines.get(pipeline_id)
    except NotFound:
        return None
    spec = pipeline.spec
    if not (
        pipeline.pipeline_id == pipeline_id
        and pipeline.name == record["name"]
        and spec is not None
        and spec.catalog == uc_catalog_name
        and (spec.schema or spec.target) == bronze_schema
        and (spec.configuration or {}).get(NON_GOLD_PIPELINE_OWNER_KEY) == record["owner"]
    ):
        raise RuntimeError(f"Pipeline {pipeline_id} does not match the {record['role']} ownership record")
    return pipeline


def _non_gold_pipeline_record_for_run(role):
    schema_ids = _read_demo_schema_record()
    if schema_ids is None:
        raise RuntimeError("Missing demo schema ownership record")
    for name in (uc_schema_name, bronze_schema):
        if _verified_demo_schema(_demo_schema_fqn(name), schema_ids[name]) is None:
            raise RuntimeError(f"Recorded demo schema {_demo_schema_fqn(name)} is missing")
    config_schema_id = schema_ids[uc_schema_name]
    path, record = _read_non_gold_pipeline_record(role, config_schema_id)
    return path, record, config_schema_id


def _require_owned_non_gold_pipeline_id(role, record):
    pipeline = _owned_non_gold_pipeline(record) if record is not None else None
    if pipeline is None:
        raise RuntimeError(
            f"No verified {role} pipeline. Review the run's ownership records "
            "or choose a fresh uc_schema_name."
        )
    return pipeline.pipeline_id


def _get_or_create_non_gold_pipeline(role, runner_path, configuration):
    path, record, config_schema_id = _non_gold_pipeline_record_for_run(role)
    if record is not None:
        pipeline_id = _require_owned_non_gold_pipeline_id(role, record)
        print(f"Reusing owned {role} pipeline: {pipeline_id}")
        return pipeline_id

    record = {**_non_gold_pipeline_context(role, config_schema_id), "owner": str(uuid4())}
    # Reserve the role before the API call. Leave the reservation intact if a
    # failure makes creation ambiguous, including failure to persist the ID.
    with open(f"{path}.pending", "x") as fh:
        json.dump(record, fh)
    created = create_pipeline(
        w,
        retryable_errors=(BadRequest,),
        name=record["name"],
        catalog=uc_catalog_name,
        schema=bronze_schema,
        libraries=[PipelineLibrary(notebook=NotebookLibrary(path=runner_path))],
        configuration={**configuration, NON_GOLD_PIPELINE_OWNER_KEY: record["owner"]},
        development=True,
        serverless=True,
    )
    if not _is_demo_uuid(created.pipeline_id):
        raise RuntimeError(f"No valid ID returned for the newly created {role} pipeline")
    record["pipeline_id"] = created.pipeline_id
    with open(path, "x") as fh:
        json.dump(record, fh)
    pipeline_id = _require_owned_non_gold_pipeline_id(role, record)
    print(f"Created owned {role} pipeline: {pipeline_id}")
    return pipeline_id


def _get_owned_non_gold_pipeline_id(role):
    _, record, _ = _non_gold_pipeline_record_for_run(role)
    return _require_owned_non_gold_pipeline_id(role, record)


def _demo_runner_paths(role, schema_id):
    if role not in ("main", "snapshot") or not _is_demo_uuid(schema_id):
        raise RuntimeError("Invalid demo runner identity")
    username = w.current_user.me().user_name
    if not isinstance(username, str) or not username or "/" in username or username in (".", ".."):
        raise RuntimeError("Cannot determine the demo runner workspace home")
    return (
        f"{uc_volume_path}/runner_{role}.json",
        f"/Users/{username}/sdp_meta_demo/{schema_id}/sdp_meta_{role}_runner",
    )


def _read_demo_runner(role, schema_id):
    if role not in ("main", "snapshot"):
        raise RuntimeError("Invalid demo runner role")
    receipt = f"{uc_volume_path}/runner_{role}.json"
    try:
        with open(receipt) as fh:
            record = json.load(fh)
    except FileNotFoundError:
        return receipt, None, None
    _, path = _demo_runner_paths(role, schema_id)
    if not (
        isinstance(record, dict) and record.get("path") == path
        and (record.get("object_id") is None or (
            type(record["object_id"]) is int and record["object_id"] > 0
        ))
    ):
        raise RuntimeError(f"Unverified demo runner ownership record: {receipt}")
    return receipt, path, record


def _owned_demo_runner(path, record):
    try:
        status = w.workspace.get_status(path)
    except NotFound:
        return False
    if not record.get("object_id") or status.object_id != record["object_id"]:
        raise RuntimeError(f"Demo runner {path} does not match the recorded workspace object ID")
    return True


def _get_or_create_demo_runner(role, content):
    schema_ids = _read_demo_schema_record()
    if schema_ids is None:
        raise RuntimeError("Missing demo schema ownership record")
    schema_id = schema_ids[uc_schema_name]
    if _verified_demo_schema(_demo_schema_fqn(uc_schema_name), schema_id) is None:
        raise RuntimeError("Recorded demo config schema is missing")
    receipt, path, record = _read_demo_runner(role, schema_id)
    if record is not None:
        if not _owned_demo_runner(path, record):
            raise RuntimeError(f"Recorded demo runner is missing: {path}")
        return f"/Workspace{path}"
    _, path = _demo_runner_paths(role, schema_id)
    # Reserve the path first; never overwrite or adopt a workspace object.
    with open(receipt, "x") as fh:
        json.dump({"path": path}, fh)
    w.workspace.mkdirs(path.rsplit("/", 1)[0])
    w.workspace.upload(path, content.encode("utf-8"), format=ImportFormat.SOURCE,
                       language=Language.PYTHON, overwrite=False)
    object_id = w.workspace.get_status(path).object_id
    if type(object_id) is not int or object_id <= 0:
        raise RuntimeError(f"No valid workspace object ID returned for {path}")
    with open(receipt, "w") as fh:
        json.dump({"path": path, "object_id": object_id}, fh)
    return f"/Workspace{path}"


gold_pipeline_id_file = f"{uc_volume_path}/gold_pipeline_id.txt"
gold_pipeline_name = f"sdp_meta_gold_demo_{uc_schema_name}"

print(f"Catalog          : {uc_catalog_name}")
print(f"Config Schema    : {uc_catalog_name}.{uc_schema_name}")
print(f"Bronze Schema    : {uc_catalog_name}.{bronze_schema}")
print(f"Silver Schema    : {uc_catalog_name}.{silver_schema}")
if gold_enabled:
    print(f"Gold Schema      : {uc_catalog_name}.{gold_schema}")
print(f"Pipeline Default : {uc_catalog_name}.{pipeline_target_schema}")
print(f"Volume           : {uc_volume_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.3 Define Paths

# COMMAND ----------

demo_path = f"{uc_volume_path}/demo"
resources_path = f"{demo_path}/resources"
data_path = f"{resources_path}/data"
ddl_path = f"{resources_path}/ddl"
incremental_data_path = f"{resources_path}/incremental_data"
conf_path = f"{demo_path}/conf"
dqe_path = f"{conf_path}/dqe"
quality_path = f"{conf_path}/quality/{quality_engine}"
transformation_path = conf_path
onboarding_file_path = f"{uc_volume_path}/onboarding.{onboarding_format}"
af_data_path = f"{data_path}/append_flow"
snapshot_data_path = f"{data_path}/snapshots"
sink_path = f"{uc_volume_path}/data/sink"
inferred_schema_data_path = (
    f"{data_path}/autoloader_schema_demo/landing"
)

for path in [
    demo_path, resources_path, data_path, ddl_path,
    incremental_data_path, conf_path, dqe_path, quality_path,
    af_data_path, snapshot_data_path, sink_path,
    inferred_schema_data_path,
]:
    os.makedirs(path, exist_ok=True)

print(f"Volume path       : {uc_volume_path}")
print(f"Data path         : {data_path}")
print(f"DDL path          : {ddl_path}")
print(f"DQE path          : {dqe_path}")
print(f"Quality path      : {quality_path}")
print(f"Append Flow path  : {af_data_path}")
print(f"Snapshot path     : {snapshot_data_path}")
print(f"Sink path         : {sink_path}")
print(f"Inferred data path: {inferred_schema_data_path}")
print(f"Onboarding file   : {onboarding_file_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.4 Create Configuration Files
# MAGIC
# MAGIC DDL schemas, selectable Bronze quality rules, and silver transformation
# MAGIC configs are created inline so the notebook is fully self-contained.
# MAGIC
# MAGIC > **DDL Schemas**: define column types for each source.
# MAGIC > See: [demo/resources/ddl/](https://github.com/databrickslabs/sdp-meta/tree/main/demo/resources/ddl)
# MAGIC
# MAGIC > **Data Quality**: choose legacy DQE, built-in Lakeflow rules, or
# MAGIC > Databricks Labs DQX checks. The selected engine is applied to the
# MAGIC > standard Bronze feeds; Silver CDC retains legacy expectations because
# MAGIC > it uses the existing `apply_changes` path.
# MAGIC
# MAGIC > **Silver Transformations**: column selection and expressions.
# MAGIC > See: [json/silver_transformations.json](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/silver_transformations.json) or [yml/silver_transformations.yml](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/silver_transformations.yml)

# COMMAND ----------

ddl_files = {
    "customers.ddl": (
        "Op: string, dmsTimestamp: timestamp, customer_id: int, "
        "first_name: string, last_name: string, email: string, "
        "address: string, dob: date"
    ),
    "transactions.ddl": (
        "Op: string, dmsTimestamp: string, transaction_id: int, "
        "transaction_date: timestamp, customer_id: string, "
        "product_id: string, store_id: string"
    ),
    "products.ddl": (
        "Op: string, dmsTimestamp: string, product_id: int, "
        "name: string, price: double"
    ),
    "stores.ddl": (
        "Op: string, dmsTimestamp: string, "
        "store_id: string, address: string"
    ),
    "af_orders.ddl": (
        "order_id STRING, customer_id STRING, amount DOUBLE, "
        "item_count DOUBLE, order_date STRING, "
        "operation STRING, operation_date STRING"
    ),
    "iot_events.ddl": (
        "device_id STRING, device_name STRING, "
        "temp DOUBLE, humidity DOUBLE, "
        "battery_level DOUBLE, timestamp STRING"
    ),
}

for filename, content in ddl_files.items():
    with open(f"{ddl_path}/{filename}", "w") as fh:
        fh.write(content)
    print(f"  Created: {ddl_path}/{filename}")

# COMMAND ----------

# DQE configs keyed by base filename (no extension). The actual file
# extension (.json or .yml) is appended at write time based on conf_ext.
bronze_dqe = {
    "customers": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
            "valid_customer_id": "customer_id IS NOT NULL",
        },
        "expect_or_quarantine": {
            "quarantine_rule": (
                "_rescued_data IS NOT NULL OR customer_id IS NULL"
            ),
        },
    },
    "transactions": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
            "valid_transaction_id": "transaction_id IS NOT NULL",
            "valid_customer_id": "customer_id IS NOT NULL",
        },
        "expect_or_quarantine": {
            "quarantine_rule": (
                "_rescued_data IS NOT NULL "
                "OR transaction_id IS NULL "
                "OR customer_id IS NULL"
            ),
        },
    },
    "products": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
            "valid_product_id": "product_id IS NOT NULL",
        },
        "expect_or_quarantine": {
            "quarantine_rule": (
                "_rescued_data IS NOT NULL OR product_id IS NULL"
            ),
        },
    },
    "stores": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
            "valid_store_id": "store_id IS NOT NULL",
        },
        "expect_or_quarantine": {
            "quarantine_rule": (
                "_rescued_data IS NOT NULL OR store_id IS NULL"
            ),
        },
    },
    "af_orders_bronze_dqe": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
            "valid_order_id": "order_id IS NOT NULL",
        },
        "expect_or_quarantine": {
            "quarantine_rule": (
                "_rescued_data IS NOT NULL OR order_id IS NULL"
            ),
        },
    },
    "iot_events_bronze_dqe": {
        "expect_or_drop": {
            "valid_device_id": "device_id IS NOT NULL",
        },
        "expect_or_quarantine": {
            "quarantine_rule": "device_id IS NULL",
        },
    },
}

# Lakeflow routes a row to quarantine when an ``expect_or_quarantine``
# predicate is false. DQX annotates the Bronze table or splits flagged rows.
lakeflow_quality = {
    "customers": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
        },
        "expect_or_quarantine": {
            "customer_id_required": "customer_id IS NOT NULL",
        },
    },
    "transactions": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
        },
        "expect_or_quarantine": {
            "transaction_id_required": "transaction_id IS NOT NULL",
            "customer_id_required": "customer_id IS NOT NULL",
        },
    },
    "products": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
        },
        "expect_or_quarantine": {
            "product_id_required": "product_id IS NOT NULL",
        },
    },
    "stores": {
        "expect_or_drop": {
            "no_rescued_data": "_rescued_data IS NULL",
        },
        "expect_or_quarantine": {
            "store_id_required": "store_id IS NOT NULL",
        },
    },
}


def _dqx_required_checks(*columns):
    return [
        {
            "name": f"{column}_required",
            "criticality": "error",
            "check": {
                "function": "is_not_null",
                "arguments": {"column": column},
            },
        }
        for column in columns
    ]


dqx_quality = {
    "customers": _dqx_required_checks("customer_id"),
    "transactions": _dqx_required_checks(
        "transaction_id", "customer_id"
    ),
    "products": _dqx_required_checks("product_id"),
    "stores": _dqx_required_checks("store_id"),
}
dqx_quality["customers"].append({
    "name": "email_present_warning",
    "criticality": "warn",
    "check": {
        "function": "is_not_null_and_not_empty",
        "arguments": {"column": "email"},
    },
})

silver_dqe = {
    "customers_silver_dqe": {
        "expect_or_drop": {
            "valid_customer_id": "customer_id IS NOT NULL",
        },
    },
    "transactions_silver_dqe": {
        "expect_or_drop": {
            "valid_transaction_id": "transaction_id IS NOT NULL",
            "valid_customer_id": "customer_id IS NOT NULL",
        },
    },
    "products_silver_dqe": {
        "expect_or_drop": {
            "valid_product_id": "product_id IS NOT NULL",
        },
    },
    "stores_silver_dqe": {
        "expect_or_drop": {
            "valid_store_id": "store_id IS NOT NULL",
        },
    },
    "af_orders_silver_dqe": {
        "expect_or_drop": {
            "valid_order_id": "order_id IS NOT NULL",
        },
    },
}

for dqe_set in [bronze_dqe, silver_dqe]:
    for basename, content in dqe_set.items():
        out_path = f"{dqe_path}/{basename}.{conf_ext}"
        _write_conf(content, out_path)
        print(f"  Created: {out_path}")

if quality_engine in ("lakeflow", "dqx"):
    selected_quality = (
        lakeflow_quality if quality_engine == "lakeflow" else dqx_quality
    )
    for basename, content in selected_quality.items():
        out_path = f"{quality_path}/{basename}.{conf_ext}"
        _write_conf(content, out_path)
        print(f"  Created: {out_path}")


def _configure_bronze_quality(feed, basename):
    """Apply the selected Bronze quality mode without mixing old/new fields."""
    if quality_engine == "legacy":
        return feed
    feed.pop("bronze_data_quality_expectations_json_prod", None)
    feed["bronze_quality_engine"] = quality_engine
    feed["bronze_quality_rules_path_prod"] = (
        f"{quality_path}/{basename}.{conf_ext}"
    )
    # Older DQX builds use the quarantine target alone to produce split output.
    if quality_engine == "dqx" and dqx_supports_output_mode:
        feed["bronze_quality_mode"] = dqx_output_mode
    if dqx_annotates:
        for key in list(feed):
            if key.startswith(("bronze_quarantine_", "bronze_catalog_quarantine_",
                               "bronze_database_quarantine_")):
                del feed[key]
    return feed

# COMMAND ----------

silver_transformations = [
    {
        "target_table": "customers",
        "select_exp": [
            "customer_id",
            "concat(first_name,' ',last_name) as full_name",
            "email", "address", "dob",
            "dmsTimestamp", "Op", "_rescued_data",
        ],
    },
    {
        "target_table": "transactions",
        "select_exp": [
            "transaction_id", "transaction_date",
            "customer_id", "product_id", "store_id",
            "dmsTimestamp", "Op", "_rescued_data",
        ],
    },
    {
        "target_table": "products",
        "select_exp": [
            "product_id", "name", "price",
            "dmsTimestamp", "Op", "_rescued_data",
        ],
    },
    {
        "target_table": "stores",
        "select_exp": [
            "store_id", "address",
            "dmsTimestamp", "Op", "_rescued_data",
        ],
    },
]

st_path = f"{transformation_path}/silver_transformations.{conf_ext}"
_write_conf(silver_transformations, st_path)
print(f"  Created: {st_path}")

af_silver_transformations = [
    {
        "target_table": "orders",
        "select_exp": [
            "order_id", "customer_id", "amount",
            "item_count", "order_date",
            "operation", "operation_date",
            "_rescued_data",
        ],
    },
]

af_st_path = (
    f"{transformation_path}/af_silver_transformations.{conf_ext}"
)
_write_conf(af_silver_transformations, af_st_path)
print(f"  Created: {af_st_path}")

snapshot_silver_transformations = [
    {
        "target_table": "snap_products",
        "select_exp": [
            "product_id", "name", "price", "dmsTimestamp",
        ],
        "where_clause": ["__END_AT IS NULL"],
    },
    {
        "target_table": "snap_stores",
        "select_exp": [
            "store_id", "address", "dmsTimestamp",
        ],
    },
]

snap_st_path = (
    f"{transformation_path}/snapshot_silver_transformations.{conf_ext}"
)
_write_conf(snapshot_silver_transformations, snap_st_path)
print(f"  Created: {snap_st_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.5 Create Demo Data
# MAGIC
# MAGIC Based on your **Data Source** widget selection:
# MAGIC - **dbdatagen**: generates synthetic data using
# MAGIC   [dbldatagen](https://github.com/databrickslabs/dbldatagen)
# MAGIC - **github**: downloads sample data from the
# MAGIC   [sdp-meta repo](https://github.com/databrickslabs/sdp-meta/tree/main/demo/resources)

# COMMAND ----------

if data_source == "dbdatagen":
    import dbldatagen as dg
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType,
        TimestampType, DateType, DoubleType,
    )
    from datetime import datetime, timedelta

    base_ts = "2022-06-24 18:53:24"
    incr_ts = "2022-06-24 19:01:10"
    NUM_CUSTOMERS = 200
    NUM_TRANSACTIONS = 2000
    NUM_PRODUCTS = 20
    NUM_STORES = 4
    INCR_CUSTOMERS = 100
    INCR_PRODUCTS = 10
    INCR_STORES = 2
    INCR_TRANSACTIONS = 200

    # --- Initial load (no Op column — full load, not CDC) ---
    # Op will be NULL in Bronze for the initial dataset; this is intentional.
    # The DDL defines Op: string to match the DMS schema, but initial full-load
    # files don't carry an Op value. silver_cdc_apply_changes treats NULL Op
    # as an insert (apply_as_deletes: "Op = 'D'" won't match NULL).
    # --- Customers initial load ---
    customers_df = (
        dg.DataGenerator(spark, name="customers",
                         rowcount=NUM_CUSTOMERS, seedColumnName="_id")
        .withColumn("dmsTimestamp", StringType(),
                    values=[base_ts])
        .withColumn("customer_id", IntegerType(),
                    minValue=1, maxValue=NUM_CUSTOMERS,
                    uniqueValues=NUM_CUSTOMERS)
        .withColumn("first_name", StringType(),
                    values=["Alice", "Bob", "Carol", "David",
                            "Eve", "Frank", "Grace", "Henry",
                            "Ivy", "Jack", "Karen", "Leo",
                            "Mia", "Noah", "Olivia", "Paul"])
        .withColumn("last_name", StringType(),
                    values=["Smith", "Jones", "Brown", "Wilson",
                            "Taylor", "Davis", "Clark", "Hall",
                            "Allen", "Young", "King", "Wright"])
        .withColumn("email", "string",
                    template=r"\\w.\\w@example.com")
        .withColumn("address", StringType(),
                    template=r"\\d\\d\\d\\d Main St, City, ST \\d\\d\\d\\d\\d")
        .withColumn("dob", DateType(),
                    begin="1960-01-01", end="2005-12-31")
        .build()
        .drop("_id")
    )
    os.makedirs(f"{data_path}/customers", exist_ok=True)
    (customers_df.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(f"{data_path}/customers"))
    print(f"  Generated {NUM_CUSTOMERS} customers")

    # --- Transactions initial load ---
    transactions_df = (
        dg.DataGenerator(spark, name="transactions",
                         rowcount=NUM_TRANSACTIONS,
                         seedColumnName="_id")
        .withColumn("dmsTimestamp", StringType(),
                    values=[base_ts])
        .withColumn("transaction_id", IntegerType(),
                    minValue=1, maxValue=NUM_TRANSACTIONS,
                    uniqueValues=NUM_TRANSACTIONS)
        .withColumn("transaction_date", DateType(),
                    begin="2022-05-01", end="2022-06-24")
        .withColumn("customer_id", IntegerType(),
                    minValue=1, maxValue=NUM_CUSTOMERS)
        .withColumn("product_id", IntegerType(),
                    minValue=1, maxValue=NUM_PRODUCTS)
        .withColumn("store_id", IntegerType(),
                    minValue=1, maxValue=NUM_STORES)
        .build()
        .drop("_id")
    )
    os.makedirs(f"{data_path}/transactions", exist_ok=True)
    (transactions_df.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(f"{data_path}/transactions"))
    print(f"  Generated {NUM_TRANSACTIONS} transactions")

    # --- Products initial load ---
    products_df = (
        dg.DataGenerator(spark, name="products",
                         rowcount=NUM_PRODUCTS, seedColumnName="_id")
        .withColumn("dmsTimestamp", StringType(),
                    values=[base_ts])
        .withColumn("product_id", IntegerType(),
                    minValue=1, maxValue=NUM_PRODUCTS,
                    uniqueValues=NUM_PRODUCTS)
        .withColumn("name", StringType(),
                    values=["shorts", "hat", "accessories",
                            "sneakers", "coat", "sweater",
                            "boots", "sweatshirt", "jacket",
                            "scarf"])
        .withColumn("price", DoubleType(),
                    minValue=10.0, maxValue=999.0)
        .build()
        .drop("_id")
    )
    os.makedirs(f"{data_path}/products", exist_ok=True)
    (products_df.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(f"{data_path}/products"))
    print(f"  Generated {NUM_PRODUCTS} products")

    # --- Stores initial load ---
    stores_df = (
        dg.DataGenerator(spark, name="stores",
                         rowcount=NUM_STORES, seedColumnName="_id")
        .withColumn("dmsTimestamp", StringType(),
                    values=[base_ts])
        .withColumn("store_id", IntegerType(),
                    minValue=1, maxValue=NUM_STORES,
                    uniqueValues=NUM_STORES)
        .withColumn("address", StringType(),
                    template=r"\\d\\d\\d\\d Store Blvd, City, ST \\d\\d\\d\\d\\d")
        .build()
        .drop("_id")
    )
    os.makedirs(f"{data_path}/stores", exist_ok=True)
    (stores_df.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(f"{data_path}/stores"))
    print(f"  Generated {NUM_STORES} stores")

    # --- Incremental CDC data (Op=I for new inserts) ---
    incr_customers_df = (
        dg.DataGenerator(spark, name="incr_customers",
                         rowcount=INCR_CUSTOMERS,
                         seedColumnName="_id")
        .withColumn("Op", StringType(), values=["I"])
        .withColumn("dmsTimestamp", StringType(),
                    values=[incr_ts])
        .withColumn("customer_id", IntegerType(),
                    minValue=NUM_CUSTOMERS + 1,
                    maxValue=NUM_CUSTOMERS + INCR_CUSTOMERS,
                    uniqueValues=INCR_CUSTOMERS)
        .withColumn("first_name", StringType(),
                    values=["Alice", "Bob", "Carol", "David",
                            "Eve", "Frank", "Grace", "Henry"])
        .withColumn("last_name", StringType(),
                    values=["Smith", "Jones", "Brown", "Wilson",
                            "Taylor", "Davis", "Clark", "Hall"])
        .withColumn("email", "string",
                    template=r"\\w.\\w@example.com")
        .withColumn("address", StringType(),
                    template=r"\\d\\d\\d\\d Main St, City, ST \\d\\d\\d\\d\\d")
        .withColumn("dob", DateType(),
                    begin="1960-01-01", end="2005-12-31")
        .build()
        .drop("_id")
    )
    os.makedirs(f"{incremental_data_path}/customers", exist_ok=True)
    (incr_customers_df.coalesce(1).write.mode("overwrite")
     .option("header", "true")
     .csv(f"{incremental_data_path}/customers"))
    print(f"  Generated {INCR_CUSTOMERS} incremental customers")

    incr_products_df = (
        dg.DataGenerator(spark, name="incr_products",
                         rowcount=INCR_PRODUCTS,
                         seedColumnName="_id")
        .withColumn("Op", StringType(), values=["I"])
        .withColumn("dmsTimestamp", StringType(),
                    values=[incr_ts])
        .withColumn("product_id", IntegerType(),
                    minValue=NUM_PRODUCTS + 1,
                    maxValue=NUM_PRODUCTS + INCR_PRODUCTS,
                    uniqueValues=INCR_PRODUCTS)
        .withColumn("name", StringType(),
                    values=["sneakers", "sweater", "accessories",
                            "coat", "boots"])
        .withColumn("price", DoubleType(),
                    minValue=10.0, maxValue=999.0)
        .build()
        .drop("_id")
    )
    os.makedirs(f"{incremental_data_path}/products", exist_ok=True)
    (incr_products_df.coalesce(1).write.mode("overwrite")
     .option("header", "true")
     .csv(f"{incremental_data_path}/products"))
    print(f"  Generated {INCR_PRODUCTS} incremental products")

    incr_stores_df = (
        dg.DataGenerator(spark, name="incr_stores",
                         rowcount=INCR_STORES, seedColumnName="_id")
        .withColumn("Op", StringType(), values=["I"])
        .withColumn("dmsTimestamp", StringType(),
                    values=[incr_ts])
        .withColumn("store_id", IntegerType(),
                    minValue=NUM_STORES + 1,
                    maxValue=NUM_STORES + INCR_STORES,
                    uniqueValues=INCR_STORES)
        .withColumn("address", StringType(),
                    template=r"\\d\\d\\d\\d Store Blvd, City, ST \\d\\d\\d\\d\\d")
        .build()
        .drop("_id")
    )
    os.makedirs(f"{incremental_data_path}/stores", exist_ok=True)
    (incr_stores_df.coalesce(1).write.mode("overwrite")
     .option("header", "true")
     .csv(f"{incremental_data_path}/stores"))
    print(f"  Generated {INCR_STORES} incremental stores")

    incr_txn_df = (
        dg.DataGenerator(spark, name="incr_transactions",
                         rowcount=INCR_TRANSACTIONS,
                         seedColumnName="_id")
        .withColumn("Op", StringType(), values=["I"])
        .withColumn("dmsTimestamp", StringType(),
                    values=[incr_ts])
        .withColumn("transaction_id", IntegerType(),
                    minValue=NUM_TRANSACTIONS + 1,
                    maxValue=NUM_TRANSACTIONS + INCR_TRANSACTIONS,
                    uniqueValues=INCR_TRANSACTIONS)
        .withColumn("transaction_date", DateType(),
                    begin="2022-06-25", end="2022-07-10")
        .withColumn("customer_id", IntegerType(),
                    minValue=1,
                    maxValue=NUM_CUSTOMERS + INCR_CUSTOMERS)
        .withColumn("product_id", IntegerType(),
                    minValue=1,
                    maxValue=NUM_PRODUCTS + INCR_PRODUCTS)
        .withColumn("store_id", IntegerType(),
                    minValue=1,
                    maxValue=NUM_STORES + INCR_STORES)
        .build()
        .drop("_id")
    )
    os.makedirs(
        f"{incremental_data_path}/transactions", exist_ok=True
    )
    (incr_txn_df.coalesce(1).write.mode("overwrite")
     .option("header", "true")
     .csv(f"{incremental_data_path}/transactions"))
    print(f"  Generated {INCR_TRANSACTIONS} incremental transactions")

    print("\nAll data generated with dbdatagen.")

else:  # github
    import requests

    REPO_OWNER = "databrickslabs"
    REPO_NAME = "sdp-meta"

    def download_file(source, destination):
        raw_url = (
            f"https://raw.githubusercontent.com/"
            f"{REPO_OWNER}/{REPO_NAME}/{git_branch}/{source}"
        )
        os.makedirs(
            os.path.dirname(destination), exist_ok=True
        )
        resp = requests.get(raw_url)
        if resp.status_code == 200:
            with open(destination, "wb") as fh:
                fh.write(resp.content)
            print(f"  downloaded: {source}")
        else:
            print(
                f"  FAILED: {source} (HTTP {resp.status_code})"
            )

    api_url = (
        f"https://api.github.com/repos/"
        f"{REPO_OWNER}/{REPO_NAME}"
        f"/git/trees/{git_branch}?recursive=1"
    )
    headers = {"Accept": "application/vnd.github.v3+json"}
    response = requests.get(api_url, headers=headers)

    if response.status_code != 200:
        raise Exception(
            "Failed to fetch repo tree. "
            f"Status: {response.status_code}"
        )

    repo_data = response.json()
    print(
        f"Downloading data from GitHub "
        f"(branch: {git_branch})...\n"
    )
    excluded = ("afam", "snapshots", "iot", "cars", "eventhub")

    for item in repo_data.get("tree", []):
        if item["type"] != "blob":
            continue
        fp = item["path"]

        if (
            "demo/resources/data/" in fp
            and not any(x in fp for x in excluded)
        ):
            rel = fp.replace("demo/resources/data/", "")
            download_file(fp, f"{data_path}/{rel}")

        elif "demo/resources/incremental_data/" in fp:
            rel = fp.replace(
                "demo/resources/incremental_data/", ""
            )
            download_file(
                fp, f"{incremental_data_path}/{rel}"
            )

    print("\nAll data downloaded from GitHub.")

# --- Generate bad records for quarantine (both data sources) ---
bad_customers = (
    "dmsTimestamp,customer_id,first_name,last_name,"
    "email,address,dob\n"
    "2022-06-24 18:55:00,,,,bad_email,bad addr,\n"
    "2022-06-24 18:55:01,,Jane,Doe,"
    "jane@example.com,123 Main St,1990-01-01\n"
)
bad_transactions = (
    "dmsTimestamp,transaction_id,transaction_date,"
    "customer_id,product_id,store_id\n"
    "2022-06-24 18:55:00,,,,,\n"
    "2022-06-24 18:55:01,,2022-06-01,,,\n"
)
bad_products = (
    "dmsTimestamp,product_id,name,price\n"
    "2022-06-24 18:55:00,,,\n"
    "2022-06-24 18:55:01,,bad_product,not_a_price\n"
)
bad_stores = (
    "dmsTimestamp,store_id,address\n"
    "2022-06-24 18:55:00,,\n"
    "2022-06-24 18:55:01,,bad address\n"
)

bad_data_files = {
    "customers": bad_customers,
    "transactions": bad_transactions,
    "products": bad_products,
    "stores": bad_stores,
}

print("\nGenerating bad records for quarantine testing...")
for domain, content in bad_data_files.items():
    bad_path = f"{data_path}/{domain}/BAD_RECORDS.csv"
    os.makedirs(f"{data_path}/{domain}", exist_ok=True)
    with open(bad_path, "w") as fh:
        fh.write(content)
    print(f"  Created: {bad_path}")
print("Quarantine tables will capture these records.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.6 Create Append Flow Data
# MAGIC
# MAGIC Append Flow reads from **multiple source paths** and writes to the
# MAGIC **same target table** using `dp.append_flow`.
# MAGIC We create two separate source directories for orders.
# MAGIC See: [cloudfiles-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/cloudfiles-onboarding.template)

# COMMAND ----------

af_orders_main = f"{af_data_path}/orders"
af_orders_secondary = f"{af_data_path}/orders_af"
os.makedirs(af_orders_main, exist_ok=True)
os.makedirs(af_orders_secondary, exist_ok=True)

orders_main_data = [
    {"order_id": "ORD001", "customer_id": "C001",
     "amount": 150.50, "item_count": 3,
     "order_date": "2022-06-24", "operation": "APPEND",
     "operation_date": "2022-06-24 18:55:00"},
    {"order_id": "ORD002", "customer_id": "C002",
     "amount": 89.99, "item_count": 1,
     "order_date": "2022-06-24", "operation": "APPEND",
     "operation_date": "2022-06-24 18:56:00"},
    {"order_id": "ORD003", "customer_id": "C003",
     "amount": 320.00, "item_count": 5,
     "order_date": "2022-06-24", "operation": "APPEND",
     "operation_date": "2022-06-24 18:57:00"},
    {"order_id": "ORD004", "customer_id": "C001",
     "amount": 45.25, "item_count": 2,
     "order_date": "2022-06-25", "operation": "APPEND",
     "operation_date": "2022-06-25 10:00:00"},
]

orders_af_data = [
    {"order_id": "ORD005", "customer_id": "C004",
     "amount": 200.00, "item_count": 4,
     "order_date": "2022-06-25", "operation": "APPEND",
     "operation_date": "2022-06-25 11:00:00"},
    {"order_id": "ORD006", "customer_id": "C005",
     "amount": 75.50, "item_count": 1,
     "order_date": "2022-06-25", "operation": "APPEND",
     "operation_date": "2022-06-25 12:00:00"},
    {"order_id": "ORD007", "customer_id": "C002",
     "amount": 500.00, "item_count": 10,
     "order_date": "2022-06-26", "operation": "APPEND",
     "operation_date": "2022-06-26 09:00:00"},
]

main_path = f"{af_orders_main}/orders_batch_1.json"
with open(main_path, "w") as fh:
    for record in orders_main_data:
        fh.write(json.dumps(record) + "\n")
print(f"  Created: {main_path} ({len(orders_main_data)} records)")

af_path = f"{af_orders_secondary}/orders_batch_af.json"
with open(af_path, "w") as fh:
    for record in orders_af_data:
        fh.write(json.dumps(record) + "\n")
print(f"  Created: {af_path} ({len(orders_af_data)} records)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.7 Create Snapshot Data
# MAGIC
# MAGIC Snapshot-based ingestion uses `apply_changes_from_snapshot` instead
# MAGIC of streaming. Each snapshot represents a full point-in-time view.
# MAGIC See: [snapshot-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/snapshot-onboarding.template)

# COMMAND ----------

snap_stores_dir = f"{snapshot_data_path}/stores"
snap_incr_stores = f"{snapshot_data_path}/incremental_snapshots/stores"
os.makedirs(snap_stores_dir, exist_ok=True)
os.makedirs(snap_incr_stores, exist_ok=True)

snap_stores_load1 = (
    "dmsTimestamp,store_id,address\n"
    '2022-06-24 18:53:25,1,'
    '"6761 Brian Falls Navarrobury, VA 17977"\n'
    '2022-06-24 18:53:25,2,'
    '"4215 Bruce Shoals Apt. 920 Port Travis, SC 71335"\n'
    '2022-06-24 18:53:25,3,'
    '"96924 Gregory Mill Pricefurt, GA 68691"\n'
    '2022-06-24 18:53:25,4,'
    '"070 Cynthia Cliff Paulport, FL 21469"\n'
)
with open(f"{snap_stores_dir}/LOAD_1.csv", "w") as fh:
    fh.write(snap_stores_load1)
print(f"  Created: {snap_stores_dir}/LOAD_1.csv")

snap_stores_load2 = (
    "dmsTimestamp,store_id,address\n"
    '2022-06-25 10:00:00,1,'
    '"V2 6761 Brian Falls Navarrobury, VA 17977"\n'
    '2022-06-25 10:00:00,2,'
    '"V2 4215 Bruce Shoals Apt. 920 Port Travis, SC 71335"\n'
)
with open(f"{snap_incr_stores}/LOAD_2.csv", "w") as fh:
    fh.write(snap_stores_load2)
print(f"  Created: {snap_incr_stores}/LOAD_2.csv")

snap_products_dir = f"{snapshot_data_path}/products"
snap_incr_products = (
    f"{snapshot_data_path}/incremental_snapshots/products"
)
os.makedirs(snap_products_dir, exist_ok=True)
os.makedirs(snap_incr_products, exist_ok=True)

snap_products_load1 = (
    "dmsTimestamp,product_id,name,price\n"
    "2022-06-24 18:53:24,1,shorts,793.50\n"
    "2022-06-24 18:53:24,2,hat,598.91\n"
    "2022-06-24 18:53:24,3,coat,914.34\n"
    "2022-06-24 18:53:24,4,accessories,717.76\n"
    "2022-06-24 18:53:24,5,sneakers,975.06\n"
)
with open(f"{snap_products_dir}/LOAD_1.csv", "w") as fh:
    fh.write(snap_products_load1)
print(f"  Created: {snap_products_dir}/LOAD_1.csv")

snap_products_load2 = (
    "dmsTimestamp,product_id,name,price\n"
    "2022-06-25 10:00:00,1,shorts_v2,793.50\n"
    "2022-06-25 10:00:00,2,hat_v2,598.91\n"
    "2022-06-25 10:00:00,3,coat_v2,914.34\n"
    "2022-06-25 10:00:00,4,accessories,717.76\n"
    "2022-06-25 10:00:00,5,sneakers,975.06\n"
)
with open(f"{snap_incr_products}/LOAD_2.csv", "w") as fh:
    fh.write(snap_products_load2)
print(f"  Created: {snap_incr_products}/LOAD_2.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.8 Create IoT Events Data (for DLT Sink Demo)
# MAGIC
# MAGIC Simple IoT sensor events used to demonstrate writing
# MAGIC to external delta sinks.

# COMMAND ----------

iot_data_dir = f"{data_path}/iot_events"
os.makedirs(iot_data_dir, exist_ok=True)

iot_events = [
    {"device_id": "dev001", "device_name": "sensor-alpha",
     "temp": 22.5, "humidity": 45.0,
     "battery_level": 85.0, "timestamp": "2022-06-24 18:55:00"},
    {"device_id": "dev002", "device_name": "sensor-beta",
     "temp": 31.2, "humidity": 60.0,
     "battery_level": 72.0, "timestamp": "2022-06-24 18:55:01"},
    {"device_id": "dev003", "device_name": "sensor-gamma",
     "temp": 18.0, "humidity": 38.0,
     "battery_level": 95.0, "timestamp": "2022-06-24 18:55:02"},
    {"device_id": "dev001", "device_name": "sensor-alpha",
     "temp": 23.1, "humidity": 44.0,
     "battery_level": 84.0, "timestamp": "2022-06-24 19:00:00"},
    {"device_id": "dev002", "device_name": "sensor-beta",
     "temp": 32.0, "humidity": 62.0,
     "battery_level": 70.0, "timestamp": "2022-06-24 19:00:01"},
]

iot_path = f"{iot_data_dir}/iot_batch_1.csv"
with open(iot_path, "w", newline="") as fh:
    writer = csv.DictWriter(
        fh, fieldnames=iot_events[0].keys()
    )
    writer.writeheader()
    writer.writerows(iot_events)
print(f"  Created: {iot_path} ({len(iot_events)} records)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.9 Verify Created Resources

# COMMAND ----------

print("=== Sample Data (Initial Load) ===")
for domain in ["customers", "transactions", "products", "stores"]:
    dp = f"{data_path}/{domain}"
    if os.path.exists(dp):
        files = [
            f for f in os.listdir(dp)
            if not f.startswith("_") and not f.startswith(".")
        ]
        print(f"  {domain}/: {len(files)} file(s)")

print("\n=== Incremental Data (CDC) ===")
for domain in ["customers", "transactions", "products", "stores"]:
    dp = f"{incremental_data_path}/{domain}"
    if os.path.exists(dp):
        files = [
            f for f in os.listdir(dp)
            if not f.startswith("_") and not f.startswith(".")
        ]
        print(f"  {domain}/: {len(files)} file(s)")

print("\n=== Append Flow Data ===")
for d in ["orders", "orders_af"]:
    dp = f"{af_data_path}/{d}"
    if os.path.exists(dp):
        files = os.listdir(dp)
        print(f"  {d}/: {len(files)} file(s)")

print("\n=== Snapshot Data ===")
for d in ["products", "stores"]:
    dp = f"{snapshot_data_path}/{d}"
    if os.path.exists(dp):
        files = os.listdir(dp)
        print(f"  {d}/: {len(files)} snapshot(s)")

print(f"\n=== IoT Events ===")
print(f"  iot_events/: {len(os.listdir(iot_data_dir))} file(s)")

print(f"\n=== DDL Schemas ===\n  {os.listdir(ddl_path)}")
print(f"\n=== DQE Files ===\n  {os.listdir(dqe_path)}")
print(f"\n=== Config ===\n  {os.listdir(conf_path)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 2: Onboarding — Customers & Transactions
# MAGIC
# MAGIC Onboarding converts a JSON config into **DataflowSpec** metadata
# MAGIC tables that drive the pipeline.
# MAGIC
# MAGIC ### Key Concepts
# MAGIC - **[Onboarding File](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/onboarding.template)**:
# MAGIC   JSON defining source/target for each data feed
# MAGIC - **[OnboardDataflowspec API](https://github.com/databrickslabs/sdp-meta/blob/main/src/databricks/labs/sdp_meta/onboard_dataflowspec.py)**:
# MAGIC   Reads the file and writes Bronze/Silver DataflowSpec tables
# MAGIC - **DataflowSpec Tables**: Delta tables storing pipeline metadata

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.1 Create Onboarding File
# MAGIC
# MAGIC The spec for **Customers** and **Transactions** lives in the repo as a
# MAGIC committed sample, in **whichever format you picked in the widget**:
# MAGIC
# MAGIC - `json` → [`demo/conf/json/sample_onboarding.json`](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/sample_onboarding.json)
# MAGIC - `yml`  → [`demo/conf/yml/sample_onboarding.yml`](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/yml/sample_onboarding.yml)
# MAGIC
# MAGIC The cell below loads that file, substitutes runtime tokens
# MAGIC (`$data_path`, `$dqe_path`, `$uc_catalog_name`, …), prints the
# MAGIC rendered text so you actually see the chosen format, and writes
# MAGIC it to the UC volume as `onboarding.{json|yml}`. Each entry
# MAGIC defines:
# MAGIC - Source details (path, schema, format)
# MAGIC - Bronze target (table, data quality, quarantine)
# MAGIC - Silver target (CDC config, transformations)
# MAGIC
# MAGIC > **Note on field names:** keys like
# MAGIC > `bronze_data_quality_expectations_json_prod` and
# MAGIC > `silver_transformation_json_prod` are the runner's spec schema
# MAGIC > (see `OnboardDataflowspec`); the `_json_` suffix is part of
# MAGIC > the field name and does **not** mean the value must be JSON —
# MAGIC > the value may point to a `.json` or a `.yml` file.
# MAGIC >
# MAGIC > **CDC (SCD Type 2)**: Silver uses `apply_changes` for
# MAGIC > history tracking.
# MAGIC > See: [dataflow_pipeline.py](https://github.com/databrickslabs/sdp-meta/blob/main/src/databricks/labs/sdp_meta/dataflow_pipeline.py)

# COMMAND ----------

from string import Template

import requests


def _load_sample_onboarding_text(onboarding_format, conf_ext, git_branch):
    """Load the committed sample onboarding file for the chosen format.

    Resolution order (first match wins):

    1. **Workspace co-located** — when the notebook was imported as part of
       the sdp-meta repo (so its workspace path contains ``/demo/``), we
       read the sibling ``demo/conf/{json|yml}/sample_onboarding.{json|yml}``
       directly via ``open()``. Fast, offline-friendly.
    2. **GitHub raw fallback** — when the notebook was uploaded standalone
       (no ``/demo/`` in its workspace path, no co-located repo files), we
       fetch the same sample file from
       ``raw.githubusercontent.com/databrickslabs/sdp-meta/<git_branch>/...``.
       This mirrors the GitHub-download path already used in stage 1 for
       datasets, so the ``git_branch`` widget controls both.

    Returns:
        tuple[str, str]: ``(sample_text, source_label)`` where
        ``source_label`` is the path/URL the text was loaded from (for
        display in the cell output).
    """
    rel_path = f"demo/conf/{onboarding_format}/sample_onboarding.{conf_ext}"

    ctx = (
        dbutils.notebook.entry_point.getDbutils()
        .notebook()
        .getContext()
    )
    nb_path = ctx.notebookPath().get()

    if "/demo/" in nb_path:
        repo_root_ws = nb_path.rsplit("/demo/", 1)[0]
        if not repo_root_ws.startswith("/Workspace"):
            repo_root_ws = "/Workspace" + repo_root_ws
        ws_path = f"{repo_root_ws}/{rel_path}"
        try:
            with open(ws_path, "r") as fh:
                return fh.read(), ws_path
        except (FileNotFoundError, IsADirectoryError, PermissionError):
            pass

    raw_url = (
        f"https://raw.githubusercontent.com/databrickslabs/sdp-meta/"
        f"{git_branch}/{rel_path}"
    )
    resp = requests.get(raw_url, timeout=30)
    if resp.status_code == 200:
        return resp.text, raw_url
    raise RuntimeError(
        f"Could not load sample onboarding file. Notebook path "
        f"({nb_path}) is not under a sdp-meta repo checkout, and the "
        f"GitHub fallback at {raw_url} returned HTTP "
        f"{resp.status_code}. Either re-import the notebook under the "
        f"sdp-meta repo, or set the 'git_branch' widget to a branch that "
        f"contains {rel_path}."
    )


sample_text, sample_onboarding_source = _load_sample_onboarding_text(
    onboarding_format, conf_ext, git_branch
)

rendered_text = Template(sample_text).safe_substitute(
    data_path=data_path,
    ddl_path=ddl_path,
    dqe_path=dqe_path,
    transformation_path=transformation_path,
    uc_catalog_name=uc_catalog_name,
    uc_schema_name=uc_schema_name,
    bronze_schema=bronze_schema,
    silver_schema=silver_schema,
)

if conf_ext in ("yml", "yaml"):
    onboarding_json = yaml.safe_load(rendered_text)
else:
    onboarding_json = json.loads(rendered_text)

for feed in onboarding_json:
    _configure_bronze_quality(feed, feed["bronze_table"])

print(
    f"--- {sample_onboarding_source} "
    f"(rendered as {onboarding_format}, quality={quality_engine}) ---\n"
)
if conf_ext in ("yml", "yaml"):
    print(yaml.dump(
        onboarding_json, default_flow_style=False, allow_unicode=True
    ))
else:
    print(json.dumps(onboarding_json, indent=2))

_write_onboarding(onboarding_json, onboarding_file_path)

print(f"Onboarding file: {onboarding_file_path}")
print(f"Data flows: {len(onboarding_json)} (customers, transactions)")
print(f"Bronze quality engine: {quality_engine}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 Verify the Onboarding File on the UC Volume
# MAGIC
# MAGIC Cell 2.1 printed the rendered template after applying the selected
# MAGIC Bronze quality engine. This cell prints the
# MAGIC bytes that actually landed on the UC volume after
# MAGIC `_write_onboarding(...)` serialized them — confirming round-trip
# MAGIC fidelity in the format you selected. This is the exact file the
# MAGIC `OnboardDataflowspec` runner will read in the next cell.

# COMMAND ----------

print(f"--- {onboarding_file_path} ({onboarding_format}) ---\n")
with open(onboarding_file_path, "r") as fh:
    print(fh.read())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 Run Onboarding
# MAGIC
# MAGIC The
# MAGIC [OnboardDataflowspec](https://github.com/databrickslabs/sdp-meta/blob/main/src/databricks/labs/sdp_meta/onboard_dataflowspec.py)
# MAGIC API reads the onboarding file (JSON or YAML) and creates two Delta tables:
# MAGIC - `bronze_dataflowspec` — metadata for Bronze layer
# MAGIC - `silver_dataflowspec` — metadata for Silver layer

# COMMAND ----------

from databricks.labs.sdp_meta.onboard_dataflowspec import (
    OnboardDataflowspec,
)

onboarding_params = {
    "onboarding_file_path": onboarding_file_path,
    "database": f"{uc_catalog_name}.{uc_schema_name}",
    "env": "prod",
    "bronze_dataflowspec_table": "bronze_dataflowspec",
    "silver_dataflowspec_table": "silver_dataflowspec",
    "overwrite": "True",
    "version": "v1",
    "import_author": "demo_user",
}
print("Onboarding parameters:")
print(json.dumps(onboarding_params, indent=2))

OnboardDataflowspec(
    spark=spark, dict_obj=onboarding_params, uc_enabled=True
).onboard_dataflow_specs()
print("\nOnboarding complete!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.4 Inspect DataflowSpec Tables

# COMMAND ----------

# DBTITLE 1,Bronze DataflowSpec
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{uc_schema_name}"
        ".bronze_dataflowspec"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver DataflowSpec
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{uc_schema_name}"
        ".silver_dataflowspec"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.5 DQE Without Quarantine Metadata
# MAGIC
# MAGIC The customers and transactions Silver DQE files contain drop rules but
# MAGIC no `expect_or_quarantine` rules. Their onboarding entries therefore do
# MAGIC not need quarantine table metadata. SDP-META retains the DQE rules and
# MAGIC leaves `quarantineTargetDetails` empty.

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT
          dataFlowId,
          targetDetails['table'] AS silver_table,
          quarantineTargetDetails,
          dataQualityExpectations
        FROM {uc_catalog_name}.{uc_schema_name}.silver_dataflowspec
        WHERE dataFlowId IN ('100', '101')
        ORDER BY dataFlowId
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 3: Create Lakeflow Spark Declarative Pipeline
# MAGIC
# MAGIC The pipeline uses a single generic runner notebook that calls
# MAGIC `DataflowPipeline.invoke_dlt_pipeline(spark, layer)`.
# MAGIC
# MAGIC **Source**:
# MAGIC [DataflowPipeline](https://github.com/databrickslabs/sdp-meta/blob/main/src/databricks/labs/sdp_meta/dataflow_pipeline.py)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.1 Create Pipeline Runner Notebook
# MAGIC
# MAGIC This cell writes the runner notebook into your workspace
# MAGIC automatically. No manual upload needed.

# COMMAND ----------

runner_content = (
    "# Databricks notebook source\n"
    'sdp_meta_whl = spark.conf.get("sdp_meta_whl")\n'
    'quality_engine_dependency = spark.conf.get('
    '"quality_engine_dependency", "packaging")\n'
    "%pip install $sdp_meta_whl $quality_engine_dependency\n"
    "\n"
    "# COMMAND ----------\n"
    "\n"
    'layer = spark.conf.get("layer", None)\n'
    "\n"
    "from databricks.labs.sdp_meta.dataflow_pipeline "
    "import DataflowPipeline\n"
    "DataflowPipeline.invoke_dlt_pipeline(\n"
    "    spark, layer,\n"
    ")\n"
)

runner_notebook_path = _get_or_create_demo_runner("main", runner_content)
print(f"Runner notebook created: {runner_notebook_path}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3.2 Create and Start the Pipeline
# MAGIC
# MAGIC The cell below creates the Lakeflow Spark Declarative Pipeline
# MAGIC programmatically using the Databricks SDK, then starts it and
# MAGIC waits for completion. Later stages verify the pipeline against
# MAGIC the ownership record in the UC Volume before starting updates.

# COMMAND ----------

# All non-Gold pipelines reuse the same install target
# resolved from the ``install_source`` / ``whl_file_path`` widgets. The
# runner notebooks read this value via ``spark.conf.get("sdp_meta_whl")``
# and feed it straight to ``%pip install`` — works for both
# ``git+https://...@branch`` and ``/Volumes/.../foo.whl`` shapes.
git_url_for_pip = sdp_meta_install_target

pipeline_config = {
    "layer": "bronze_silver",
    "bronze.group": "A1",
    "silver.group": "A1",
    "bronze.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}.bronze_dataflowspec"
    ),
    "silver.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}.silver_dataflowspec"
    ),
    "sdp_meta_whl": git_url_for_pip,
    "quality_engine_dependency": quality_engine_dependency,
}

pipeline_id = _get_or_create_non_gold_pipeline("main", runner_notebook_path, pipeline_config)
run_pipeline_and_wait(w, pipeline_id, label="initial load")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 4: Validate Initial Load
# MAGIC
# MAGIC After the pipeline completes in Stage 3, validate that Bronze
# MAGIC and Silver tables were created correctly.
# MAGIC
# MAGIC ### Data Flow
# MAGIC ```
# MAGIC Source Files (CSV)
# MAGIC   │
# MAGIC   ├─── CloudFiles (Autoloader) ──► Bronze Tables
# MAGIC   │                                   │
# MAGIC   │                     ┌──────────────┼──────────────┐
# MAGIC   │                     │              │              │
# MAGIC   │              expect_or_drop   Good Rows    expect_or_quarantine
# MAGIC   │              (dropped)             │         (quarantine table)
# MAGIC   │                                    │
# MAGIC   │                              Silver Tables
# MAGIC   │                          (CDC / SCD Type 2)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 Data Flow Summary — Initial Load
# MAGIC
# MAGIC Shows row counts across all layers for each table:
# MAGIC **Source Files → Bronze → Quarantine → Silver**

# COMMAND ----------

# DBTITLE 1,Pipeline Data Flow Summary (Initial Load)
summary_rows = []
for table in ["customers", "transactions"]:
    src_dir = f"{data_path}/{table}"
    file_count = len([
        f for f in os.listdir(src_dir)
        if not f.startswith("_") and not f.startswith(".")
    ]) if os.path.exists(src_dir) else 0

    bronze_fqn = (
        f"{uc_catalog_name}.{bronze_schema}.{table}"
    )
    quarantine_fqn = (
        f"{uc_catalog_name}.{bronze_schema}"
        f".{table}_quarantine"
    )
    silver_fqn = (
        f"{uc_catalog_name}.{silver_schema}.{table}"
    )

    bronze_count = spark.sql(
        f"SELECT count(*) FROM {bronze_fqn}"
    ).first()[0]
    try:
        quarantine_count = spark.sql(
            f"SELECT count(*) FROM {quarantine_fqn}"
        ).first()[0]
    except Exception:
        quarantine_count = 0
    silver_count = spark.sql(
        f"SELECT count(*) FROM {silver_fqn}"
    ).first()[0]

    summary_rows.append(Row(
        Table=table,
        Source_Files=file_count,
        Bronze_Rows=bronze_count,
        Quarantine_Rows=quarantine_count,
        Silver_Rows=silver_count,
    ))

display(spark.createDataFrame(summary_rows))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.2 Bronze Tables — Sample Data

# COMMAND ----------

# DBTITLE 1,Bronze Customers
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".customers LIMIT 10"
    )
)

# COMMAND ----------

# DBTITLE 1,Bronze Transactions
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".transactions LIMIT 10"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3 Where Quality Findings Appear
# MAGIC
# MAGIC **DQX annotation** keeps every row in Bronze and displays flagged
# MAGIC rows directly from that table. There is no quarantine output.
# MAGIC **DQX quarantine** writes flagged rows with diagnostics to a separate
# MAGIC table; warning-only rows are still kept in the main table.
# MAGIC Legacy and Lakeflow continue to display their quarantine tables.

# COMMAND ----------

# DBTITLE 1,Customers and Transactions Quality Findings
def _show_bronze_quality_findings(*domains):
    for domain in domains:
        bronze_fqn = f"{uc_catalog_name}.{bronze_schema}.{domain}"
        if dqx_annotates:
            print(f"{domain}: flagged rows in {bronze_fqn} (no quarantine table)")
            findings = spark.table(bronze_fqn).where(
                "COALESCE(size(_errors), 0) > 0 OR COALESCE(size(_warnings), 0) > 0"
            )
        else:
            print(f"{domain}: flagged rows in {bronze_fqn}_quarantine")
            findings = spark.table(f"{bronze_fqn}_quarantine")
        display(findings.limit(20))


_show_bronze_quality_findings("customers", "transactions")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.4 Silver Tables — CDC / SCD Type 2
# MAGIC
# MAGIC Silver tables use `apply_changes` for CDC processing.
# MAGIC Silver applies its own expectations before CDC, including when
# MAGIC Bronze keeps flagged rows in DQX annotation mode.

# COMMAND ----------

# DBTITLE 1,Silver Customers (SCD Type 2)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{silver_schema}"
        ".customers LIMIT 10"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver Transactions (SCD Type 2)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{silver_schema}"
        ".transactions LIMIT 10"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 5: Add Products & Stores Feeds
# MAGIC
# MAGIC **Add new data feeds without modifying the pipeline.**
# MAGIC Update the onboarding file and re-run onboarding.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 Update Onboarding File
# MAGIC
# MAGIC Add **Products** (data_flow_id: 103) and **Stores** (104).
# MAGIC
# MAGIC > **DDL**:
# MAGIC > [products.ddl](https://github.com/databrickslabs/sdp-meta/blob/main/demo/resources/ddl/products.ddl),
# MAGIC > [stores.ddl](https://github.com/databrickslabs/sdp-meta/blob/main/demo/resources/ddl/stores.ddl)

# COMMAND ----------

products_feed = {
    "data_flow_id": "103",
    "data_flow_group": "A1",
    "source_system": "mysql",
    "source_format": "cloudFiles",
    "source_details": {
        "source_path_prod": f"{data_path}/products",
        "source_schema_path": f"{ddl_path}/products.ddl",
    },
    "bronze_catalog_prod": uc_catalog_name,
    "bronze_database_prod": bronze_schema,
    "bronze_table": "products",
    "bronze_table_comment": "products bronze table",
    "bronze_reader_options": {
        "cloudFiles.format": "csv",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
        "header": "true",
    },
    "bronze_cluster_by_auto": True,
    "bronze_data_quality_expectations_json_prod": (
        f"{dqe_path}/products.{conf_ext}"
    ),
    "bronze_catalog_quarantine_prod": uc_catalog_name,
    "bronze_database_quarantine_prod": bronze_schema,
    "bronze_quarantine_table": "products_quarantine",
    "bronze_quarantine_table_comment": (
        "products quarantine bronze table"
    ),
    "silver_catalog_prod": uc_catalog_name,
    "silver_database_prod": silver_schema,
    "silver_table": "products",
    "silver_table_comment": "products silver table",
    "silver_cdc_apply_changes": {
        "keys": ["product_id"],
        "sequence_by": "dmsTimestamp",
        "scd_type": "2",
        "apply_as_deletes": "Op = 'D'",
        "except_column_list": [
            "Op", "dmsTimestamp", "_rescued_data",
        ],
    },
    "silver_cluster_by_auto": True,
    "silver_transformation_json_prod": (
        f"{transformation_path}/silver_transformations.{conf_ext}"
    ),
    "silver_data_quality_expectations_json_prod": (
        f"{dqe_path}/products_silver_dqe.{conf_ext}"
    ),
}

stores_feed = {
    "data_flow_id": "104",
    "data_flow_group": "A1",
    "source_system": "mysql",
    "source_format": "cloudFiles",
    "source_details": {
        "source_path_prod": f"{data_path}/stores",
        "source_schema_path": f"{ddl_path}/stores.ddl",
    },
    "bronze_catalog_prod": uc_catalog_name,
    "bronze_database_prod": bronze_schema,
    "bronze_table": "stores",
    "bronze_table_comment": "stores bronze table",
    "bronze_reader_options": {
        "cloudFiles.format": "csv",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
        "header": "true",
    },
    "bronze_data_quality_expectations_json_prod": (
        f"{dqe_path}/stores.{conf_ext}"
    ),
    "bronze_catalog_quarantine_prod": uc_catalog_name,
    "bronze_database_quarantine_prod": bronze_schema,
    "bronze_quarantine_table": "stores_quarantine",
    "bronze_quarantine_table_comment": (
        "stores quarantine bronze table"
    ),
    "silver_catalog_prod": uc_catalog_name,
    "silver_database_prod": silver_schema,
    "silver_table": "stores",
    "silver_table_comment": "stores silver table",
    "silver_cdc_apply_changes": {
        "keys": ["store_id"],
        "sequence_by": "dmsTimestamp",
        "scd_type": "2",
        "apply_as_deletes": "Op = 'D'",
        "except_column_list": [
            "Op", "dmsTimestamp", "_rescued_data",
        ],
    },
    "silver_transformation_json_prod": (
        f"{transformation_path}/silver_transformations.{conf_ext}"
    ),
    "silver_data_quality_expectations_json_prod": (
        f"{dqe_path}/stores_silver_dqe.{conf_ext}"
    ),
}

_configure_bronze_quality(products_feed, "products")
_configure_bronze_quality(stores_feed, "stores")

onboarding_json = _read_onboarding(onboarding_file_path)

onboarding_json.extend([products_feed, stores_feed])

_write_onboarding(onboarding_json, onboarding_file_path)

print(
    f"Onboarding file updated: "
    f"{len(onboarding_json)} data flows"
)
print(
    "  customers (100), transactions (101), "
    "products (103), stores (104)"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.2 Re-run Onboarding

# COMMAND ----------

onboarding_params["overwrite"] = "True"

OnboardDataflowspec(
    spark=spark, dict_obj=onboarding_params, uc_enabled=True
).onboard_dataflow_specs()
print("Onboarding updated with products and stores!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.3 Verify Updated DataflowSpec

# COMMAND ----------

# DBTITLE 1,Bronze DataflowSpec (4 feeds)
display(
    spark.sql(
        f"SELECT dataFlowId, sourceFormat, "
        f"targetDetails['table'] as target_table "
        f"FROM {uc_catalog_name}.{uc_schema_name}"
        ".bronze_dataflowspec"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver DataflowSpec (4 feeds)
display(
    spark.sql(
        f"SELECT dataFlowId, "
        f"targetDetails['table'] as target_table "
        f"FROM {uc_catalog_name}.{uc_schema_name}"
        ".silver_dataflowspec"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.4 Re-run the Pipeline
# MAGIC
# MAGIC The same generic pipeline automatically picks up Products and
# MAGIC Stores from the updated DataflowSpec — no pipeline code changes needed.

# COMMAND ----------

pipeline_id = _get_owned_non_gold_pipeline_id("main")
run_pipeline_and_wait(w, pipeline_id, label="add products & stores")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.5 Data Flow Summary — All 4 Feeds
# MAGIC
# MAGIC After re-running the pipeline with Products and Stores added,
# MAGIC verify row counts across all layers for every table.

# COMMAND ----------

# DBTITLE 1,Pipeline Data Flow Summary (4 Feeds)
all_tables = ["customers", "transactions", "products", "stores"]
summary_rows = []
for table in all_tables:
    src_dir = f"{data_path}/{table}"
    file_count = len([
        f for f in os.listdir(src_dir)
        if not f.startswith("_") and not f.startswith(".")
    ]) if os.path.exists(src_dir) else 0

    bronze_fqn = (
        f"{uc_catalog_name}.{bronze_schema}.{table}"
    )
    quarantine_fqn = (
        f"{uc_catalog_name}.{bronze_schema}"
        f".{table}_quarantine"
    )
    silver_fqn = (
        f"{uc_catalog_name}.{silver_schema}.{table}"
    )

    bronze_count = spark.sql(
        f"SELECT count(*) FROM {bronze_fqn}"
    ).first()[0]
    try:
        quarantine_count = spark.sql(
            f"SELECT count(*) FROM {quarantine_fqn}"
        ).first()[0]
    except Exception:
        quarantine_count = 0
    silver_count = spark.sql(
        f"SELECT count(*) FROM {silver_fqn}"
    ).first()[0]

    summary_rows.append(Row(
        Table=table,
        Source_Files=file_count,
        Bronze_Rows=bronze_count,
        Quarantine_Rows=quarantine_count,
        Silver_Rows=silver_count,
    ))

display(spark.createDataFrame(summary_rows))

# COMMAND ----------

# DBTITLE 1,Bronze Products — Sample Data
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".products LIMIT 10"
    )
)

# COMMAND ----------

# DBTITLE 1,Bronze Stores — Sample Data
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".stores LIMIT 10"
    )
)

# COMMAND ----------

# DBTITLE 1,Products and Stores Quality Findings
_show_bronze_quality_findings("products", "stores")

# COMMAND ----------

# DBTITLE 1,Silver Products
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{silver_schema}"
        ".products LIMIT 10"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver Stores
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{silver_schema}"
        ".stores LIMIT 10"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 6: Incremental Data Load (CDC)
# MAGIC
# MAGIC Push incremental CDC data (Inserts, Updates, Deletes) and
# MAGIC re-run the pipeline. Incremental files use CDC format with an
# MAGIC `Op` column: `I` (Insert), `U` (Update), `D` (Delete).

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.1 Preview Incremental Data

# COMMAND ----------

# DBTITLE 1,Incremental Files Available
for domain in ["customers", "transactions", "products", "stores"]:
    dp = f"{incremental_data_path}/{domain}"
    if os.path.exists(dp):
        files = [
            f for f in os.listdir(dp)
            if not f.startswith("_") and not f.startswith(".")
        ]
        print(f"{domain}: {len(files)} incremental file(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 Copy Incremental Data to Source Directories
# MAGIC
# MAGIC Simulate the arrival of new CDC data by copying incremental
# MAGIC files to the source data directories.

# COMMAND ----------

for domain in ["customers", "transactions", "stores", "products"]:
    source = f"{incremental_data_path}/{domain}/"
    target = f"{data_path}/{domain}/"
    if os.path.exists(source.rstrip("/")):
        dbutils.fs.cp(source, target, recurse=True)
        print(f"Copied incremental data: {domain}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3 Re-run the Pipeline
# MAGIC
# MAGIC CloudFiles (Autoloader) automatically detects the new incremental files.

# COMMAND ----------

pipeline_id = _get_owned_non_gold_pipeline_id("main")
run_pipeline_and_wait(w, pipeline_id, label="incremental CDC")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 7: Validate Incremental Results
# MAGIC
# MAGIC Verify that CDC changes (Insert / Update / Delete) were applied
# MAGIC correctly. Compare row counts before and after incremental load.
# MAGIC
# MAGIC ### Expected Behavior
# MAGIC ```
# MAGIC Incremental CDC Files (Op: I/U/D)
# MAGIC   │
# MAGIC   ├─── Autoloader picks up new files ──► Bronze (rows grow)
# MAGIC   │                                          │
# MAGIC   │                          DQE rules applied again
# MAGIC   │                                          │
# MAGIC   │                  Good rows ──► Silver (SCD Type 2)
# MAGIC   │                                  ├─ INSERTs: new rows
# MAGIC   │                                  ├─ UPDATEs: old row closed (__END_AT set),
# MAGIC   │                                  │           new row opened
# MAGIC   │                                  └─ DELETEs: row closed (__END_AT set)
# MAGIC   │
# MAGIC   └─── Bad records ──► Quarantine (rows grow)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.1 Data Flow Summary — After Incremental Load

# COMMAND ----------

# DBTITLE 1,Pipeline Data Flow Summary (After Incremental)
all_tables = ["customers", "transactions", "products", "stores"]
summary_rows = []
for table in all_tables:
    src_dir = f"{data_path}/{table}"
    file_count = len([
        f for f in os.listdir(src_dir)
        if not f.startswith("_") and not f.startswith(".")
    ]) if os.path.exists(src_dir) else 0

    inc_dir = f"{incremental_data_path}/{table}"
    inc_file_count = len([
        f for f in os.listdir(inc_dir)
        if not f.startswith("_") and not f.startswith(".")
    ]) if os.path.exists(inc_dir) else 0

    bronze_fqn = (
        f"{uc_catalog_name}.{bronze_schema}.{table}"
    )
    quarantine_fqn = (
        f"{uc_catalog_name}.{bronze_schema}"
        f".{table}_quarantine"
    )
    silver_fqn = (
        f"{uc_catalog_name}.{silver_schema}.{table}"
    )

    bronze_count = spark.sql(
        f"SELECT count(*) FROM {bronze_fqn}"
    ).first()[0]
    try:
        quarantine_count = spark.sql(
            f"SELECT count(*) FROM {quarantine_fqn}"
        ).first()[0]
    except Exception:
        quarantine_count = 0
    silver_count = spark.sql(
        f"SELECT count(*) FROM {silver_fqn}"
    ).first()[0]

    summary_rows.append(Row(
        Table=table,
        Initial_Files=file_count,
        Incremental_Files=inc_file_count,
        Bronze_Rows=bronze_count,
        Quarantine_Rows=quarantine_count,
        Silver_Rows=silver_count,
    ))

display(spark.createDataFrame(summary_rows))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.2 Silver Tables — SCD Type 2 History
# MAGIC
# MAGIC Look for `__START_AT` and `__END_AT` columns:
# MAGIC - **Current rows**: `__END_AT` is NULL
# MAGIC - **Historical rows**: `__END_AT` is set (closed by an Update or Delete)

# COMMAND ----------

# DBTITLE 1,Silver Customers — SCD Type 2 History
display(spark.sql(f"""
  SELECT customer_id, full_name, email, address,
         __START_AT, __END_AT
  FROM {uc_catalog_name}.{silver_schema}.customers
  ORDER BY customer_id, __START_AT
  LIMIT 30
"""))

# COMMAND ----------

# DBTITLE 1,Silver Transactions — SCD Type 2 History
display(spark.sql(f"""
  SELECT transaction_id, customer_id, product_id,
         store_id, __START_AT, __END_AT
  FROM {uc_catalog_name}.{silver_schema}.transactions
  ORDER BY transaction_id, __START_AT
  LIMIT 30
"""))

# COMMAND ----------

# DBTITLE 1,Silver Products — SCD Type 2 History
display(spark.sql(f"""
  SELECT product_id, name, price,
         __START_AT, __END_AT
  FROM {uc_catalog_name}.{silver_schema}.products
  ORDER BY product_id, __START_AT
  LIMIT 30
"""))

# COMMAND ----------

# DBTITLE 1,Silver Stores — SCD Type 2 History
display(spark.sql(f"""
  SELECT store_id, address, __START_AT, __END_AT
  FROM {uc_catalog_name}.{silver_schema}.stores
  ORDER BY store_id, __START_AT
  LIMIT 30
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 8: Append Flow — Multi-Source Ingestion
# MAGIC
# MAGIC **Append Flow** reads from **multiple source paths** and writes to the
# MAGIC **same target table** using `dp.append_flow`. This enables:
# MAGIC - Consolidating data from multiple upstream systems
# MAGIC - Adding **file metadata columns** (file name, file path)
# MAGIC - Gradually adding new data feeds without schema changes
# MAGIC
# MAGIC ```
# MAGIC Source Path 1 (orders/)
# MAGIC   │
# MAGIC   ├─── Autoloader ──► bronze_orders ◄── Autoloader ──── Source Path 2 (orders_af/)
# MAGIC   │                        │                                  (append_flow)
# MAGIC   │                        │
# MAGIC   │              DQE + apply_changes
# MAGIC   │                        │
# MAGIC   │                   silver_orders
# MAGIC ```
# MAGIC
# MAGIC See: [cloudfiles-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/cloudfiles-onboarding.template)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.1 Append Flow Onboarding
# MAGIC
# MAGIC The `bronze_append_flows` list defines additional sources that
# MAGIC feed into the same bronze target using `dp.append_flow`.
# MAGIC `source_metadata` adds file name/path to each record.

# COMMAND ----------

append_flow_feed = {
    "data_flow_id": "200",
    "data_flow_group": "A1",
    "source_system": "MYSQL",
    "source_format": "cloudFiles",
    "source_details": {
        "source_database": "APP",
        "source_table": "ORDERS",
        "source_path_prod": f"{af_data_path}/orders",
        "source_metadata": {
            "include_autoloader_metadata_column": "True",
            "autoloader_metadata_col_name": "source_metadata",
            "select_metadata_cols": {
                "input_file_name": "_metadata.file_name",
                "input_file_path": "_metadata.file_path",
            },
        },
        "source_schema_path": f"{ddl_path}/af_orders.ddl",
    },
    "bronze_catalog_prod": uc_catalog_name,
    "bronze_database_prod": bronze_schema,
    "bronze_table": "orders",
    "bronze_reader_options": {
        "cloudFiles.format": "json",
        "cloudFiles.inferColumnTypes": "true",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
    },
    "bronze_cluster_by_auto": True,
    "bronze_data_quality_expectations_json_prod": (
        f"{dqe_path}/af_orders_bronze_dqe.{conf_ext}"
    ),
    "bronze_catalog_quarantine_prod": uc_catalog_name,
    "bronze_database_quarantine_prod": bronze_schema,
    "bronze_quarantine_table": "orders_quarantine",
    "bronze_append_flows": [
        {
            "name": "orders_bronze_append_flow",
            "create_streaming_table": False,
            "source_format": "cloudFiles",
            "source_details": {
                "source_path_prod": (
                    f"{af_data_path}/orders_af"
                ),
                "source_schema_path": (
                    f"{ddl_path}/af_orders.ddl"
                ),
            },
            "reader_options": {
                "cloudFiles.format": "json",
                "cloudFiles.inferColumnTypes": "true",
                "cloudFiles.rescuedDataColumn":
                    "_rescued_data",
            },
            "once": False,
        },
    ],
    "silver_catalog_prod": uc_catalog_name,
    "silver_database_prod": silver_schema,
    "silver_table": "orders",
    "silver_cdc_apply_changes": {
        "keys": ["order_id"],
        "sequence_by": "operation_date",
        "scd_type": "1",
        "apply_as_deletes": "operation = 'DELETE'",
        "except_column_list": [
            "operation", "operation_date", "_rescued_data",
        ],
    },
    "silver_transformation_json_prod": (
        f"{transformation_path}/af_silver_transformations.{conf_ext}"
    ),
    "silver_data_quality_expectations_json_prod": (
        f"{dqe_path}/af_orders_silver_dqe.{conf_ext}"
    ),
}

onboarding_json = _read_onboarding(onboarding_file_path)

onboarding_json.append(append_flow_feed)

_write_onboarding(onboarding_json, onboarding_file_path)

print(
    f"Onboarding updated: {len(onboarding_json)} data flows"
)
print("  Added: orders (200) with append_flow from orders_af")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 Re-run Onboarding

# COMMAND ----------

onboarding_params["overwrite"] = "True"

OnboardDataflowspec(
    spark=spark, dict_obj=onboarding_params, uc_enabled=True
).onboard_dataflow_specs()
print("Onboarding updated with append flow orders!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.3 Re-run the Pipeline
# MAGIC
# MAGIC The pipeline now also processes the **orders** table from two
# MAGIC sources via append flow.

# COMMAND ----------

pipeline_id = _get_owned_non_gold_pipeline_id("main")
run_pipeline_and_wait(w, pipeline_id, label="append flow orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.4 Validate Append Flow Results
# MAGIC
# MAGIC Both source paths feed into the same `orders` table.
# MAGIC The `source_metadata` column shows which file each record came from.

# COMMAND ----------

# DBTITLE 1,Bronze Orders (from both sources via append_flow)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".orders LIMIT 20"
    )
)

# COMMAND ----------

# DBTITLE 1,Bronze Orders — Row Count
display(
    spark.sql(
        f"SELECT count(*) as total_rows "
        f"FROM {uc_catalog_name}.{bronze_schema}.orders"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver Orders
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{silver_schema}"
        ".orders LIMIT 20"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 9: Apply Changes From Snapshot
# MAGIC
# MAGIC **Snapshot ingestion** uses `apply_changes_from_snapshot` to process
# MAGIC full point-in-time snapshots instead of streaming CDC events.
# MAGIC
# MAGIC - **SCD Type 2** (products): Updated records get expired, new
# MAGIC   versions added
# MAGIC - **SCD Type 1** (stores): Latest snapshot overwrites previous;
# MAGIC   missing records are deleted
# MAGIC
# MAGIC ```
# MAGIC Snapshot CSVs (LOAD_1, LOAD_2, ...)
# MAGIC   │
# MAGIC   ├── next_snapshot_and_version() callback
# MAGIC   │   reads versioned CSV files
# MAGIC   │
# MAGIC   ├── Bronze (apply_changes_from_snapshot)
# MAGIC   │       SCD Type 2: old versions expired
# MAGIC   │       SCD Type 1: overwrite
# MAGIC   │
# MAGIC   └── Silver (apply_changes_from_snapshot)
# MAGIC ```
# MAGIC
# MAGIC See: [snapshot-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/snapshot-onboarding.template)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.1 Create Source Delta Table for Products Snapshots
# MAGIC
# MAGIC Products uses a **delta source table** for snapshot ingestion.
# MAGIC We load the initial CSV snapshot into a delta table.

# COMMAND ----------

snap_products_source_db = f"{uc_catalog_name}.{uc_schema_name}"
snap_products_source_table = "source_products_delta"

df = spark.read.format("csv").option("header", "true").load(
    f"{snapshot_data_path}/products/LOAD_1.csv"
)
df.write.format("delta").mode("overwrite").saveAsTable(
    f"{snap_products_source_db}.{snap_products_source_table}"
)
print(
    f"Source delta table created: "
    f"{snap_products_source_db}.{snap_products_source_table}"
)
display(spark.sql(
    f"SELECT * FROM {snap_products_source_db}"
    f".{snap_products_source_table}"
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.2 Snapshot Onboarding
# MAGIC
# MAGIC - **Products** (data_flow_id 301): delta source with SCD Type 2
# MAGIC - **Stores** (data_flow_id 302): CSV snapshots with SCD Type 1

# COMMAND ----------

snap_products_feed = {
    "data_flow_id": "301",
    "data_flow_group": "SNAP",
    "source_system": "delta",
    "source_format": "snapshot",
    "source_details": {
        "snapshot_format": "delta",
        "source_catalog_prod": uc_catalog_name,
        "source_table": snap_products_source_table,
        "source_database": uc_schema_name,
    },
    # Snapshot feeds use a fully-qualified "catalog.schema" string in
    # bronze_database_prod (no separate bronze_catalog_prod field).
    # This differs from cloudFiles feeds which split catalog and schema.
    "bronze_database_prod": (
        f"{uc_catalog_name}.{bronze_schema}"
    ),
    "bronze_table": "snap_products",
    "bronze_apply_changes_from_snapshot": {
        "keys": ["product_id"],
        "scd_type": "2",
    },
    "silver_catalog_prod": uc_catalog_name,
    "silver_database_prod": silver_schema,
    "silver_table": "snap_products",
    "silver_table_comment": "products from snapshot SCD2",
    "silver_apply_changes_from_snapshot": {
        "keys": ["product_id"],
        "scd_type": "2",
    },
    "silver_transformation_json_prod": (
        f"{transformation_path}"
        f"/snapshot_silver_transformations.{conf_ext}"
    ),
}

snap_stores_feed = {
    "data_flow_id": "302",
    "data_flow_group": "SNAP",
    "source_system": "delta",
    "source_format": "snapshot",
    "source_details": {
        "source_path_prod": (
            f"{snapshot_data_path}/stores/LOAD_"
        ),
        "snapshot_format": "csv",
    },
    "bronze_reader_options": {"header": "true"},
    # Snapshot feeds use a fully-qualified "catalog.schema" string in
    # bronze_database_prod (no separate bronze_catalog_prod field).
    # This differs from cloudFiles feeds which split catalog and schema.
    "bronze_database_prod": (
        f"{uc_catalog_name}.{bronze_schema}"
    ),
    "bronze_table": "snap_stores",
    "bronze_apply_changes_from_snapshot": {
        "keys": ["store_id"],
        "scd_type": "1",
    },
    "silver_catalog_prod": uc_catalog_name,
    "silver_database_prod": silver_schema,
    "silver_table": "snap_stores",
    "silver_apply_changes_from_snapshot": {
        "keys": ["store_id"],
        "scd_type": "1",
    },
    "silver_transformation_json_prod": (
        f"{transformation_path}"
        f"/snapshot_silver_transformations.{conf_ext}"
    ),
}

onboarding_json = _read_onboarding(onboarding_file_path)

onboarding_json.extend([snap_products_feed, snap_stores_feed])

_write_onboarding(onboarding_json, onboarding_file_path)

print(
    f"Onboarding updated: {len(onboarding_json)} data flows"
)
print(
    "  Added: snap_products (301, SCD2), "
    "snap_stores (302, SCD1)"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.3 Re-run Onboarding

# COMMAND ----------

onboarding_params["overwrite"] = "True"

OnboardDataflowspec(
    spark=spark, dict_obj=onboarding_params, uc_enabled=True
).onboard_dataflow_specs()
print("Onboarding updated with snapshot feeds!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.4 Create Snapshot Runner Notebook & Pipeline
# MAGIC
# MAGIC Snapshot ingestion requires a `next_snapshot_and_version` callback
# MAGIC passed to `invoke_dlt_pipeline`. A separate runner notebook and
# MAGIC pipeline are created for the **SNAP** data-flow group.

# COMMAND ----------


snapshot_runner_content = (
    "# Databricks notebook source\n"
    'sdp_meta_whl = spark.conf.get("sdp_meta_whl")\n'
    "%pip install $sdp_meta_whl  # noqa: E999\n"
    "\n"
    "# COMMAND ----------\n"
    "\n"
    "# DBTITLE 1,Snapshot reader for apply_changes_from_snapshot\n"
    "from databricks.labs.sdp_meta.dataflow_spec "
    "import BronzeDataflowSpec\n"
    "\n"
    "\n"
    "def exist(path):\n"
    "    try:\n"
    "        return dbutils.fs.ls(path) is not None\n"
    "    except Exception:\n"
    "        return False\n"
    "\n"
    "\n"
    "def next_snapshot_and_version("
    "latest_snapshot_version, dataflow_spec):\n"
    "    latest_snapshot_version = "
    "latest_snapshot_version or 0\n"
    "    next_version = latest_snapshot_version + 1\n"
    "    bronze_dataflow_spec: BronzeDataflowSpec "
    "= dataflow_spec\n"
    "    options = bronze_dataflow_spec"
    ".readerConfigOptions\n"
    "    snapshot_format = bronze_dataflow_spec"
    '.sourceDetails["snapshot_format"]\n'
    "    snapshot_root_path = bronze_dataflow_spec"
    ".sourceDetails['path']\n"
    '    snapshot_path = f"{snapshot_root_path}'
    '{next_version}.csv"\n'
    "    if exist(snapshot_path):\n"
    "        snapshot = spark.read.format("
    "snapshot_format).options(**options)"
    ".load(snapshot_path)\n"
    "        return (snapshot, next_version)\n"
    "    else:\n"
    "        return None\n"
    "\n"
    "\n"
    "# COMMAND ----------\n"
    "\n"
    'layer = spark.conf.get("layer", None)\n'
    "\n"
    "from databricks.labs.sdp_meta.dataflow_pipeline "
    "import DataflowPipeline\n"
    "DataflowPipeline.invoke_dlt_pipeline(\n"
    "    spark, layer,\n"
    "    bronze_next_snapshot_and_version="
    "next_snapshot_and_version,\n"
    "    silver_next_snapshot_and_version=None,\n"
    ")\n"
)

snapshot_runner_path = _get_or_create_demo_runner("snapshot", snapshot_runner_content)
print(f"Snapshot runner notebook created: {snapshot_runner_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.5 Create & Start Snapshot Pipeline
# MAGIC
# MAGIC The pipeline processes the initial snapshot (LOAD_1).

# COMMAND ----------

snapshot_pipeline_config = {
    "layer": "bronze_silver",
    "bronze.group": "SNAP",
    "silver.group": "SNAP",
    "bronze.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}.bronze_dataflowspec"
    ),
    "silver.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}.silver_dataflowspec"
    ),
    "sdp_meta_whl": git_url_for_pip,
}

snapshot_pipeline_id = _get_or_create_non_gold_pipeline(
    "snapshot", snapshot_runner_path, snapshot_pipeline_config
)

run_pipeline_and_wait(
    w, snapshot_pipeline_id, label="snapshot initial load"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.6 Validate Initial Snapshots

# COMMAND ----------

# DBTITLE 1,Bronze snap_products (Snapshot SCD Type 2)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".snap_products LIMIT 20"
    )
)

# COMMAND ----------

# DBTITLE 1,Bronze snap_stores (Snapshot SCD Type 1)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".snap_stores LIMIT 20"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver snap_products
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{silver_schema}"
        ".snap_products LIMIT 20"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver snap_stores
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{silver_schema}"
        ".snap_stores LIMIT 20"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.7 Load Next Snapshot (Version 2)
# MAGIC
# MAGIC Simulate arrival of a new snapshot:
# MAGIC - Products: some items renamed (e.g., `shorts` → `shorts_v2`)
# MAGIC - Stores: only 2 of 4 stores remain (SCD1 will delete missing)

# COMMAND ----------

dbutils.fs.cp(
    f"{snapshot_data_path}/incremental_snapshots/"
    "stores/LOAD_2.csv",
    f"{snapshot_data_path}/stores/LOAD_2.csv",
    True,
)
print("Copied stores LOAD_2.csv")

df2 = spark.read.format("csv").option(
    "header", "true"
).load(
    f"{snapshot_data_path}/incremental_snapshots/"
    "products/LOAD_2.csv"
)
df2.write.format("delta").mode("overwrite").saveAsTable(
    f"{snap_products_source_db}.{snap_products_source_table}"
)
print("Updated source_products_delta with LOAD_2 data")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.8 Re-run the Snapshot Pipeline (Snapshot V2)

# COMMAND ----------

snapshot_pipeline_id = _get_owned_non_gold_pipeline_id("snapshot")
run_pipeline_and_wait(
    w, snapshot_pipeline_id, label="snapshot V2"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.9 Validate Snapshot V2 Changes

# COMMAND ----------

# DBTITLE 1,Bronze snap_products — SCD Type 2 History
display(spark.sql(f"""
  SELECT product_id, name, price,
         __START_AT, __END_AT
  FROM {uc_catalog_name}.{bronze_schema}.snap_products
  ORDER BY product_id, __START_AT
  LIMIT 30
"""))

# COMMAND ----------

# DBTITLE 1,Bronze snap_stores — SCD Type 1 (latest only)
display(spark.sql(f"""
  SELECT *
  FROM {uc_catalog_name}.{bronze_schema}.snap_stores
  LIMIT 20
"""))

# COMMAND ----------

# DBTITLE 1,Silver snap_products (current rows only via where_clause)
display(spark.sql(f"""
  SELECT *
  FROM {uc_catalog_name}.{silver_schema}.snap_products
  LIMIT 20
"""))

# COMMAND ----------

# DBTITLE 1,Silver snap_stores
display(spark.sql(f"""
  SELECT *
  FROM {uc_catalog_name}.{silver_schema}.snap_stores
  LIMIT 20
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 10: Pipeline Sink — Write to External Delta
# MAGIC
# MAGIC **Pipeline Sink** writes pipeline output to **external destinations**
# MAGIC (delta, kafka) using `dp.create_sink` + `dp.append_flow`.
# MAGIC This stage writes the same IoT events to a Delta **path** and an
# MAGIC existing Unity Catalog **table**, using `options.path` and
# MAGIC `options.tableName` respectively.
# MAGIC
# MAGIC ```
# MAGIC Source (CSV via Autoloader)
# MAGIC   │
# MAGIC   ├─── Bronze Table (iot_events)
# MAGIC   │         │
# MAGIC   │         ├── DQE (expect_or_drop / quarantine)
# MAGIC   │         │
# MAGIC   │         └── Sink: dp.create_sink(format="delta")
# MAGIC   │                   writes to Volume path + UC archive table
# MAGIC   │
# MAGIC   └─── Quarantine Table (iot_events_quarantine)
# MAGIC ```
# MAGIC
# MAGIC See: [kafka-sink-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/kafka-sink-onboarding.template)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 10.1 DLT Sink Onboarding
# MAGIC
# MAGIC `bronze_sinks` defines external destinations. Each sink has a
# MAGIC format, options, select expression, and optional where clause.
# MAGIC Delta sinks accept `tableName` or `path` in both Bronze and Silver.
# MAGIC Legacy `tablename` options in saved specs are normalized at runtime;
# MAGIC upgrading the wheel does not require re-onboarding.

# COMMAND ----------

iot_sink_path = (
    f"/Volumes/{uc_catalog_name}/{uc_schema_name}"
    "/config/data/sink/iot_events"
)
iot_sink_table = f"{uc_catalog_name}.{uc_schema_name}.iot_events_archive"
# A table-name sink writes to a table owned outside the pipeline.
spark.sql(
    f"CREATE TABLE IF NOT EXISTS {iot_sink_table} "
    f"({ddl_files['iot_events.ddl']}) USING DELTA"
)

iot_sink_feed = {
    "data_flow_id": "400",
    "data_flow_group": "SINK",
    "source_system": "IoT",
    "source_format": "cloudFiles",
    "source_details": {
        "source_path_prod": f"{data_path}/iot_events",
        "source_schema_path": (
            f"{ddl_path}/iot_events.ddl"
        ),
    },
    "bronze_catalog_prod": uc_catalog_name,
    "bronze_database_prod": bronze_schema,
    "bronze_table": "iot_events",
    "bronze_reader_options": {
        "cloudFiles.format": "csv",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
        "header": "true",
    },
    "bronze_data_quality_expectations_json_prod": (
        f"{dqe_path}/iot_events_bronze_dqe.{conf_ext}"
    ),
    "bronze_catalog_quarantine_prod": uc_catalog_name,
    "bronze_database_quarantine_prod": bronze_schema,
    "bronze_quarantine_table": "iot_events_quarantine",
    "bronze_sinks": [
        {
            "name": "iot_events_delta_sink",
            "format": "delta",
            "options": {
                "path": iot_sink_path,
            },
            "select_exp": [
                "device_id", "device_name",
                "temp", "humidity",
                "battery_level", "timestamp",
            ],
            "where_clause": "device_id IS NOT NULL",
        },
        {
            "name": "iot_events_table_sink",
            "format": "delta",
            "options": {
                "tableName": iot_sink_table,
            },
            "select_exp": [
                "device_id", "device_name",
                "temp", "humidity",
                "battery_level", "timestamp",
            ],
            "where_clause": "device_id IS NOT NULL",
        },
    ],
}

onboarding_json = _read_onboarding(onboarding_file_path)

onboarding_json.append(iot_sink_feed)

_write_onboarding(onboarding_json, onboarding_file_path)

print(
    f"Onboarding updated: {len(onboarding_json)} data flows"
)
print(
    f"  Added: iot_events (400) with Delta sinks at "
    f"{iot_sink_path} and {iot_sink_table}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 10.2 Re-run Onboarding

# COMMAND ----------

onboarding_params["overwrite"] = "True"

OnboardDataflowspec(
    spark=spark, dict_obj=onboarding_params, uc_enabled=True
).onboard_bronze_dataflow_spec()
print("Onboarding updated with IoT events + delta sink!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 10.3 Create & Start Sink Pipeline
# MAGIC
# MAGIC The sink pipeline runs under the **SINK** data-flow group with
# MAGIC its own runner notebook (no snapshot callback needed).

# COMMAND ----------

sink_pipeline_config = {
    "layer": "bronze",
    "pipelines.externalSink.enabled": "true",
    "bronze.group": "SINK",
    "bronze.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}"
        ".bronze_dataflowspec"
    ),
    "sdp_meta_whl": git_url_for_pip,
}

sink_pipeline_id = _get_or_create_non_gold_pipeline(
    "sink", runner_notebook_path, sink_pipeline_config
)

run_pipeline_and_wait(
    w, sink_pipeline_id, label="IoT sink"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 10.4 Validate DLT Sink Results

# COMMAND ----------

# DBTITLE 1,Bronze IoT Events
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".iot_events LIMIT 20"
    )
)

# COMMAND ----------

# DBTITLE 1,External Delta Sink — IoT Events
iot_path_results = spark.read.format("delta").load(iot_sink_path)
iot_table_results = spark.read.table(iot_sink_table).select(*iot_path_results.columns)
assert iot_path_results.count() > 0, "Delta path sink is empty"
assert iot_table_results.count() > 0, "Delta tableName sink is empty"
assert iot_path_results.exceptAll(iot_table_results).isEmpty(), "Path sink has unmatched rows"
assert iot_table_results.exceptAll(iot_path_results).isEmpty(), "Table sink has unmatched rows"
display(iot_path_results)
display(iot_table_results)
print("Delta path and tableName sinks contain the same non-empty output.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 11: Multi-Source AUTO CDC into a Single Silver Target
# MAGIC
# MAGIC **multi-source AUTO CDC**: merge **N** regional CDC sources
# MAGIC into **ONE** unified silver streaming table by calling
# MAGIC `dp.create_auto_cdc_flow` N times against the same target. Each
# MAGIC flow has its own `source_format`, `source_details`,
# MAGIC `reader_options`, `select_exp`, and `where_clause`, so per-source
# MAGIC schema normalization happens BEFORE the merge.
# MAGIC
# MAGIC ```
# MAGIC ┌──────────────────────┐    ┌────────────────────────┐
# MAGIC │ customers_us  (raw)  │───>│ customers_us_cdc       │─┐
# MAGIC │ id, firstname, ...   │    │ (Bronze CDC streaming) │ │
# MAGIC └──────────────────────┘    └────────────────────────┘ │
# MAGIC                                                         │ create_
# MAGIC ┌──────────────────────┐    ┌────────────────────────┐ │ auto_
# MAGIC │ customers_eu  (raw)  │───>│ customers_eu_cdc       │─┤ cdc_flow
# MAGIC │ customer_id,         │    │ (Bronze CDC streaming) │ │   ×3       ┌────────────────────────┐
# MAGIC │ given_name,          │    └────────────────────────┘ ├─────────>  │ customers_regional     │
# MAGIC │ change_type...       │                                │            │ (Silver SCD-1 unified  │
# MAGIC └──────────────────────┘                                │            │  target)               │
# MAGIC                                                         │            └────────────────────────┘
# MAGIC ┌──────────────────────┐    ┌────────────────────────┐ │
# MAGIC │ customers_apac (raw) │───>│ customers_apac_cdc     │─┘
# MAGIC │ cust_id, fname, op   │    │ (Bronze CDC streaming) │
# MAGIC └──────────────────────┘    └────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC Each region uses a **different column shape on purpose** (US:
# MAGIC `id`/`firstname`/`operation`; EU:
# MAGIC `customer_id`/`given_name`/`change_type`; APAC:
# MAGIC `cust_id`/`fname`/`op`) so the per-flow `select_exp`
# MAGIC normalization is doing visible work the user can see in the
# MAGIC silver table.
# MAGIC
# MAGIC See:
# MAGIC [DESIGN_MULTI_SOURCE_AUTO_CDC.md](https://github.com/databrickslabs/sdp-meta/blob/main/DESIGN_MULTI_SOURCE_AUTO_CDC.md) ·
# MAGIC [multi-source-cdc-onboarding.template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/multi-source-cdc-onboarding.template)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 11.1 Create Regional CDC Source Data
# MAGIC
# MAGIC Three per-region landing folders under `multi_source_cdc/` get
# MAGIC seeded with raw CDC events whose column shapes differ on purpose.
# MAGIC Each region seeds 3 customers + 1 update + 1 delete (5 events
# MAGIC each, 15 total raw events; after the silver SCD-1 merge with
# MAGIC `apply_as_deletes`, the surviving live row count = 6).

# COMMAND ----------

msc_data_path = f"{data_path}/multi_source_cdc"
msc_us_dir = f"{msc_data_path}/customers_us"
msc_eu_dir = f"{msc_data_path}/customers_eu"
msc_apac_dir = f"{msc_data_path}/customers_apac"
for path in (msc_us_dir, msc_eu_dir, msc_apac_dir):
    os.makedirs(path, exist_ok=True)

# US uses "id / firstname / lastname / operation / operation_date".
msc_us_data = [
    {"id": "us-001", "firstname": "Alice", "lastname": "Anderson",
     "email": "alice.us@example.com",
     "address": "123 Main St Springfield IL 62701",
     "operation": "APPEND",
     "operation_date": "2024-01-15 09:00:00"},
    {"id": "us-002", "firstname": "Bob", "lastname": "Brown",
     "email": "bob.us@example.com",
     "address": "456 Oak Ave Portland OR 97201",
     "operation": "APPEND",
     "operation_date": "2024-01-15 10:00:00"},
    {"id": "us-003", "firstname": "Carol", "lastname": "Clark",
     "email": "carol.us@example.com",
     "address": "789 Pine Rd Austin TX 78701",
     "operation": "APPEND",
     "operation_date": "2024-01-15 11:00:00"},
    {"id": "us-001", "firstname": "Alice", "lastname": "Anderson",
     "email": "alice.us@example.com",
     "address": "123 Main St Apt 4B Springfield IL 62701",
     "operation": "UPDATE",
     "operation_date": "2024-01-16 12:00:00"},
    {"id": "us-002", "firstname": "Bob", "lastname": "Brown",
     "email": "bob.us@example.com",
     "address": "456 Oak Ave Portland OR 97201",
     "operation": "DELETE",
     "operation_date": "2024-01-17 09:30:00"},
]

# EU uses "customer_id / given_name / family_name / change_type / change_ts"
# — totally different column names and a different op-code vocabulary
# from US.
msc_eu_data = [
    {"customer_id": "eu-001", "given_name": "Diana",
     "family_name": "Davies",
     "email_address": "diana.eu@example.com",
     "postal_address": "10 Downing Street London SW1A 2AA",
     "change_type": "INSERT",
     "change_ts": "2024-01-15 14:00:00"},
    {"customer_id": "eu-002", "given_name": "Emma",
     "family_name": "Evans",
     "email_address": "emma.eu@example.com",
     "postal_address": "4 Place de la Concorde Paris 75008",
     "change_type": "INSERT",
     "change_ts": "2024-01-15 15:00:00"},
    {"customer_id": "eu-003", "given_name": "Frank",
     "family_name": "Fischer",
     "email_address": "frank.eu@example.com",
     "postal_address": "Unter den Linden 1 Berlin 10117",
     "change_type": "INSERT",
     "change_ts": "2024-01-15 16:00:00"},
    {"customer_id": "eu-002", "given_name": "Emma",
     "family_name": "Evans",
     "email_address": "emma.eu.new@example.com",
     "postal_address": "4 Place de la Concorde Paris 75008",
     "change_type": "UPDATE",
     "change_ts": "2024-01-16 11:00:00"},
    {"customer_id": "eu-003", "given_name": "Frank",
     "family_name": "Fischer",
     "email_address": "frank.eu@example.com",
     "postal_address": "Unter den Linden 1 Berlin 10117",
     "change_type": "DELETE",
     "change_ts": "2024-01-17 10:00:00"},
]

# APAC uses "cust_id / fname / lname / op / op_time" — yet another
# column-shape, with single-char op codes (I/U/D).
msc_apac_data = [
    {"cust_id": "apac-001", "fname": "Grace", "lname": "Goh",
     "mail": "grace.apac@example.com",
     "addr": "1 Marina Bay Singapore 018989",
     "op": "I", "op_time": "2024-01-15 22:00:00"},
    {"cust_id": "apac-002", "fname": "Henry", "lname": "Hashimoto",
     "mail": "henry.apac@example.com",
     "addr": "2-1-1 Marunouchi Tokyo 100-0005",
     "op": "I", "op_time": "2024-01-15 23:00:00"},
    {"cust_id": "apac-003", "fname": "Isha", "lname": "Iyer",
     "mail": "isha.apac@example.com",
     "addr": "1 Hill Road Mumbai 400001",
     "op": "I", "op_time": "2024-01-16 00:00:00"},
    {"cust_id": "apac-002", "fname": "Henry", "lname": "Hashimoto",
     "mail": "henry.apac@example.com",
     "addr": "3-1-1 Marunouchi Tokyo 100-0005",
     "op": "U", "op_time": "2024-01-16 13:00:00"},
    {"cust_id": "apac-003", "fname": "Isha", "lname": "Iyer",
     "mail": "isha.apac@example.com",
     "addr": "1 Hill Road Mumbai 400001",
     "op": "D", "op_time": "2024-01-17 11:30:00"},
]

for region_dir, region_rows, filename in (
    (msc_us_dir, msc_us_data, "us_2024_01.json"),
    (msc_eu_dir, msc_eu_data, "eu_2024_01.json"),
    (msc_apac_dir, msc_apac_data, "apac_2024_01.json"),
):
    out_path = f"{region_dir}/{filename}"
    with open(out_path, "w") as fh:
        for record in region_rows:
            fh.write(json.dumps(record) + "\n")
    print(f"  Created: {out_path} ({len(region_rows)} records)")

# Per-region DDL files. Each one declares the *raw* source column
# shape — the per-flow ``select_exp`` in the silver onboarding row
# rewrites these into the canonical (customer_id, firstname,
# lastname, email, address, region) target shape.
msc_ddl_files = {
    "customers_us.ddl": (
        "address STRING, email STRING, firstname STRING, id STRING, "
        "lastname STRING, operation STRING, operation_date STRING"
    ),
    "customers_eu.ddl": (
        "postal_address STRING, email_address STRING, "
        "given_name STRING, customer_id STRING, family_name STRING, "
        "change_type STRING, change_ts STRING"
    ),
    "customers_apac.ddl": (
        "addr STRING, mail STRING, fname STRING, lname STRING, "
        "cust_id STRING, op STRING, op_time STRING"
    ),
}
for filename, content in msc_ddl_files.items():
    out_ddl = f"{ddl_path}/{filename}"
    with open(out_ddl, "w") as fh:
        fh.write(content)
    print(f"  Created: {out_ddl}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 11.2 Add Multi-Source CDC Rows to the Onboarding File
# MAGIC
# MAGIC Adds **4 new rows** to the existing onboarding file (all in a new
# MAGIC `data_flow_group: "MSC"` so they don't collide with the main
# MAGIC `A1` / snapshot `SNAP` / sink `SINK` groups):
# MAGIC
# MAGIC 1. **Three bronze rows** — one per region — that land the raw CDC
# MAGIC    events into `customers_us_cdc` / `customers_eu_cdc` /
# MAGIC    `customers_apac_cdc` via CloudFiles, each with its own source
# MAGIC    schema.
# MAGIC 2. **One silver row** with a `silver_cdc_apply_changes_flows`
# MAGIC    group block that defines the shared CDC config (keys,
# MAGIC    `sequence_by`, `scd_type`, `apply_as_deletes`,
# MAGIC    `except_column_list`) plus three per-flow entries — one per
# MAGIC    region — each with its own `source_format` (delta) and
# MAGIC    `select_exp` that maps that region's raw column shape into
# MAGIC    the canonical `(customer_id, firstname, lastname, email,
# MAGIC    address, region, operation, operation_date)` target shape
# MAGIC    before the merge.

# COMMAND ----------

msc_bronze_rows = [
    {
        "data_flow_id": "msc-100",
        "data_flow_group": "MSC",
        "source_system": "RegionalCDC-US",
        "source_format": "cloudFiles",
        "source_details": {
            "source_database": "APP",
            "source_table": "CUSTOMERS_US",
            "source_path_prod": msc_us_dir,
            "source_schema_path": f"{ddl_path}/customers_us.ddl",
        },
        "bronze_catalog_prod": uc_catalog_name,
        "bronze_database_prod": bronze_schema,
        "bronze_table": "customers_us_cdc",
        "bronze_reader_options": {
            "cloudFiles.format": "json",
            "cloudFiles.inferColumnTypes": "true",
            "cloudFiles.rescuedDataColumn": "_rescued_data",
        },
        "bronze_table_properties": {
            "pipelines.autoOptimize.managed": "true",
        },
    },
    {
        "data_flow_id": "msc-101",
        "data_flow_group": "MSC",
        "source_system": "RegionalCDC-EU",
        "source_format": "cloudFiles",
        "source_details": {
            "source_database": "APP",
            "source_table": "CUSTOMERS_EU",
            "source_path_prod": msc_eu_dir,
            "source_schema_path": f"{ddl_path}/customers_eu.ddl",
        },
        "bronze_catalog_prod": uc_catalog_name,
        "bronze_database_prod": bronze_schema,
        "bronze_table": "customers_eu_cdc",
        "bronze_reader_options": {
            "cloudFiles.format": "json",
            "cloudFiles.inferColumnTypes": "true",
            "cloudFiles.rescuedDataColumn": "_rescued_data",
        },
        "bronze_table_properties": {
            "pipelines.autoOptimize.managed": "true",
        },
    },
    {
        "data_flow_id": "msc-102",
        "data_flow_group": "MSC",
        "source_system": "RegionalCDC-APAC",
        "source_format": "cloudFiles",
        "source_details": {
            "source_database": "APP",
            "source_table": "CUSTOMERS_APAC",
            "source_path_prod": msc_apac_dir,
            "source_schema_path": f"{ddl_path}/customers_apac.ddl",
        },
        "bronze_catalog_prod": uc_catalog_name,
        "bronze_database_prod": bronze_schema,
        "bronze_table": "customers_apac_cdc",
        "bronze_reader_options": {
            "cloudFiles.format": "json",
            "cloudFiles.inferColumnTypes": "true",
            "cloudFiles.rescuedDataColumn": "_rescued_data",
        },
        "bronze_table_properties": {
            "pipelines.autoOptimize.managed": "true",
        },
    },
]

# The silver row is the heart of the demo: ONE target table
# (``customers_regional``) consumes ALL three bronze tables via
# ``silver_cdc_apply_changes_flows``. Each flow's ``select_exp``
# rewrites its region's raw column shape into the canonical target
# shape, including a constant ``region`` literal that proves the
# per-flow expression actually ran on silver.
msc_silver_row = {
    "data_flow_id": "msc-200",
    "data_flow_group": "MSC",
    "source_system": "RegionalCDC-Unified",
    "silver_catalog_prod": uc_catalog_name,
    "silver_database_prod": silver_schema,
    "silver_table": "customers_regional",
    "silver_table_properties": {
        "pipelines.reset.allowed": "false",
    },
    "silver_cdc_apply_changes_flows": {
        "keys": ["customer_id"],
        "sequence_by": "operation_date",
        "scd_type": "1",
        "apply_as_deletes": "operation = 'DELETE'",
        "except_column_list": [
            "operation", "operation_date", "_rescued_data",
        ],
        "flows": [
            {
                "name": "customers_us_silver",
                "source_format": "delta",
                "source_details": {
                    "source_catalog": uc_catalog_name,
                    "source_database": bronze_schema,
                    "source_table": "customers_us_cdc",
                },
                "select_exp": [
                    "id AS customer_id",
                    "firstname",
                    "lastname",
                    "email",
                    "address",
                    "'US' AS region",
                    "operation",
                    "operation_date",
                    "_rescued_data",
                ],
            },
            {
                "name": "customers_eu_silver",
                "source_format": "delta",
                "source_details": {
                    "source_catalog": uc_catalog_name,
                    "source_database": bronze_schema,
                    "source_table": "customers_eu_cdc",
                },
                "select_exp": [
                    "customer_id AS customer_id",
                    "given_name AS firstname",
                    "family_name AS lastname",
                    "email_address AS email",
                    "postal_address AS address",
                    "'EU' AS region",
                    "CASE WHEN change_type = 'INSERT' THEN 'APPEND' "
                    "WHEN change_type = 'UPDATE' THEN 'UPDATE' "
                    "WHEN change_type = 'DELETE' THEN 'DELETE' "
                    "END AS operation",
                    "change_ts AS operation_date",
                    "_rescued_data",
                ],
            },
            {
                "name": "customers_apac_silver",
                "source_format": "delta",
                "source_details": {
                    "source_catalog": uc_catalog_name,
                    "source_database": bronze_schema,
                    "source_table": "customers_apac_cdc",
                },
                "select_exp": [
                    "cust_id AS customer_id",
                    "fname AS firstname",
                    "lname AS lastname",
                    "mail AS email",
                    "addr AS address",
                    "'APAC' AS region",
                    "CASE WHEN op = 'I' THEN 'APPEND' "
                    "WHEN op = 'U' THEN 'UPDATE' "
                    "WHEN op = 'D' THEN 'DELETE' "
                    "END AS operation",
                    "op_time AS operation_date",
                    "_rescued_data",
                ],
            },
        ],
    },
}

onboarding_json = _read_onboarding(onboarding_file_path)
onboarding_json.extend(msc_bronze_rows)
onboarding_json.append(msc_silver_row)
_write_onboarding(onboarding_json, onboarding_file_path)

print(
    f"Onboarding updated: {len(onboarding_json)} data flows"
)
print(
    "  Added 3 bronze rows (msc-100/101/102) and 1 silver row "
    "(msc-200) in group MSC"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 11.3 Re-run Onboarding
# MAGIC
# MAGIC `onboard_dataflow_specs()` regenerates the bronze and silver
# MAGIC `dataflowspec` tables from the updated onboarding file. The new
# MAGIC `MSC` group rows are appended; the existing `A1` / `SNAP` /
# MAGIC `SINK` group rows are preserved unchanged.

# COMMAND ----------

onboarding_params["overwrite"] = "True"

OnboardDataflowspec(
    spark=spark, dict_obj=onboarding_params, uc_enabled=True
).onboard_dataflow_specs()
print(
    "Onboarding updated with multi-source CDC bronze + silver rows!"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 11.4 Create & Start Multi-Source CDC Pipeline
# MAGIC
# MAGIC The MSC pipeline runs both bronze and silver layers under the
# MAGIC `MSC` data-flow group. It reuses the **same generic runner
# MAGIC notebook** as Stage 3 (no snapshot callback needed) — that is
# MAGIC the whole point of metadata-driven: a new scenario gets
# MAGIC plugged in by writing onboarding rows, not by writing pipeline
# MAGIC code.

# COMMAND ----------

msc_pipeline_config = {
    "layer": "bronze_silver",
    "bronze.group": "MSC",
    "silver.group": "MSC",
    "bronze.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}.bronze_dataflowspec"
    ),
    "silver.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}.silver_dataflowspec"
    ),
    "sdp_meta_whl": git_url_for_pip,
}

msc_pipeline_id = _get_or_create_non_gold_pipeline("msc", runner_notebook_path, msc_pipeline_config)

run_pipeline_and_wait(
    w, msc_pipeline_id, label="multi-source CDC"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 11.5 Validate Multi-Source CDC Results
# MAGIC
# MAGIC With the seed data:
# MAGIC
# MAGIC | Layer | Table | Expected rows | Why |
# MAGIC |-------|-------|---------------|-----|
# MAGIC | Bronze | `customers_us_cdc`   | 5  | 3 INSERTs + 1 UPDATE + 1 DELETE raw events |
# MAGIC | Bronze | `customers_eu_cdc`   | 5  | same shape |
# MAGIC | Bronze | `customers_apac_cdc` | 5  | same shape |
# MAGIC | Silver | `customers_regional` | 6  | SCD-1 + apply_as_deletes: 3 regions × (3 inserted − 1 deleted) |
# MAGIC
# MAGIC The per-region breakdown (2 US + 2 EU + 2 APAC) proves the per-
# MAGIC flow `select_exp` actually ran — each flow tags its rows with
# MAGIC a constant `region` literal that only that flow produces.

# COMMAND ----------

# DBTITLE 1,Bronze — customers_us_cdc (US raw shape)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".customers_us_cdc"
    )
)

# COMMAND ----------

# DBTITLE 1,Bronze — customers_eu_cdc (EU raw shape, different column names)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".customers_eu_cdc"
    )
)

# COMMAND ----------

# DBTITLE 1,Bronze — customers_apac_cdc (APAC raw shape, op codes I/U/D)
display(
    spark.sql(
        f"SELECT * FROM {uc_catalog_name}.{bronze_schema}"
        ".customers_apac_cdc"
    )
)

# COMMAND ----------

# DBTITLE 1,Silver — customers_regional (unified, post-CDC, normalized)
display(
    spark.sql(
        f"SELECT customer_id, firstname, lastname, email, "
        f"address, region "
        f"FROM {uc_catalog_name}.{silver_schema}.customers_regional "
        f"ORDER BY region, customer_id"
    )
)

# COMMAND ----------

# DBTITLE 1,Per-Region Live Counts (proves per-flow select_exp ran)
display(
    spark.sql(
        f"SELECT region, count(*) AS live_rows "
        f"FROM {uc_catalog_name}.{silver_schema}.customers_regional "
        f"GROUP BY region "
        f"ORDER BY region"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 12: Row-Level Filtering (UC Row Filter)
# MAGIC
# MAGIC The `customers` flow in the onboarding spec has both
# MAGIC `bronze_row_filter` and `silver_row_filter` set to:
# MAGIC
# MAGIC ```
# MAGIC ROW FILTER ${uc_catalog_name}.${uc_schema_name}.customer_id_filter ON (customer_id)
# MAGIC ```
# MAGIC
# MAGIC The UDF — created in **Stage 1.2** before the pipeline ran — is:
# MAGIC
# MAGIC ```sql
# MAGIC CREATE FUNCTION customer_id_filter(cid INT) RETURNS BOOLEAN
# MAGIC RETURN is_account_group_member('admins') OR cid IS NULL OR cid <= 100
# MAGIC ```
# MAGIC
# MAGIC So a non-admin reader sees only `customer_id <= 100` (≈ 100 of
# MAGIC the 200 generated rows); an admin sees all rows. Note: `bronze_row_filter`
# MAGIC / `silver_row_filter` are UC-only — `_get_row_filter()` in
# MAGIC `dataflow_pipeline.py` returns `None` when the pipeline is not
# MAGIC UC-enabled, so legacy hive metastore runs are unaffected.

# COMMAND ----------

# DBTITLE 1,Verify the row filter is enforced
print("Row filter UDF:")
display(spark.sql(f"""
    DESCRIBE FUNCTION EXTENDED
    {uc_catalog_name}.{uc_schema_name}.customer_id_filter
"""))

print("\nFiltered customers — bronze (rows visible to current user):")
bronze_filtered = spark.sql(f"""
    SELECT
        SUM(CASE WHEN customer_id <= 100 THEN 1 ELSE 0 END) AS within_filter,
        SUM(CASE WHEN customer_id  > 100 THEN 1 ELSE 0 END) AS outside_filter,
        COUNT(*)                                            AS total
    FROM {uc_catalog_name}.{bronze_schema}.customers
""").first()
print(
    f"  bronze.customers : within_filter={bronze_filtered.within_filter} "
    f"outside_filter={bronze_filtered.outside_filter} "
    f"total={bronze_filtered.total}"
)

print("\nFiltered customers — silver (rows visible to current user):")
silver_filtered = spark.sql(f"""
    SELECT
        SUM(CASE WHEN customer_id <= 100 THEN 1 ELSE 0 END) AS within_filter,
        SUM(CASE WHEN customer_id  > 100 THEN 1 ELSE 0 END) AS outside_filter,
        COUNT(*)                                            AS total
    FROM {uc_catalog_name}.{silver_schema}.customers
""").first()
print(
    f"  silver.customers : within_filter={silver_filtered.within_filter} "
    f"outside_filter={silver_filtered.outside_filter} "
    f"total={silver_filtered.total}"
)

# Sanity check (only meaningful for non-admins; admins legitimately see
# the unfiltered set, so we don't fail the demo for them).
running_as_admin = spark.sql(
    "SELECT is_account_group_member('admins') AS is_admin"
).first().is_admin
if not running_as_admin:
    assert bronze_filtered.outside_filter == 0, (
        f"row filter not enforced on bronze.customers — saw "
        f"{bronze_filtered.outside_filter} rows with customer_id > 100"
    )
    assert silver_filtered.outside_filter == 0, (
        f"row filter not enforced on silver.customers — saw "
        f"{silver_filtered.outside_filter} rows with customer_id > 100"
    )
    print("\nRow filter enforced on bronze + silver customers tables.")
else:
    print(
        "\nRunning as admin — UDF returned TRUE for every row; "
        "filter wiring confirmed but cannot assert restriction."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 13: Auto Loader Schema Inference & Evolution
# MAGIC
# MAGIC This stage exercises the schema-less Auto Loader path.
# MAGIC Unlike the other CloudFiles examples, this Bronze-only flow deliberately
# MAGIC omits `source_schema_path`. Auto Loader owns the source schema and uses:
# MAGIC
# MAGIC - `cloudFiles.inferColumnTypes = true`
# MAGIC - `cloudFiles.schemaHints` for stable physical types
# MAGIC - `cloudFiles.schemaEvolutionMode = addNewColumns`
# MAGIC - `cloudFiles.rescuedDataColumn = _rescued_data`
# MAGIC
# MAGIC The flow uses an isolated `SCHEMA_EVOLUTION` data-flow group and a dedicated
# MAGIC serverless pipeline so schema discovery and restart behavior cannot
# MAGIC affect any earlier demo stage.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 13.1 Phase 1 — Seed Deterministic JSON
# MAGIC
# MAGIC Three records establish the initial schema. The `event_id`, `amount`,
# MAGIC and `event_ts` hints below are validated after the first pipeline run.

# COMMAND ----------

inferred_phase_1_file = (
    f"{inferred_schema_data_path}/phase_1.json"
)
inferred_phase_2_file = (
    f"{inferred_schema_data_path}/phase_2.json"
)

# Keep Phase 1 deterministic if this section is re-run before Phase 2.
for stale_file in (inferred_phase_1_file, inferred_phase_2_file):
    if os.path.exists(stale_file):
        os.remove(stale_file)

inferred_phase_1_rows = [
    {
        "event_id": 1,
        "amount": 12.50,
        "event_ts": "2026-09-26T08:00:00Z",
        "region": "US",
    },
    {
        "event_id": 2,
        "amount": 7.25,
        "event_ts": "2026-09-26T08:01:00Z",
        "region": "UK",
    },
    {
        "event_id": 3,
        "amount": 19.99,
        "event_ts": "2026-09-26T08:02:00Z",
        "region": "DE",
    },
]

with open(inferred_phase_1_file, "w") as fh:
    for record in inferred_phase_1_rows:
        fh.write(json.dumps(record, sort_keys=True) + "\n")

print(
    f"Wrote {len(inferred_phase_1_rows)} deterministic records: "
    f"{inferred_phase_1_file}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 13.2 Onboard a Bronze-Only Flow Without `source_schema_path`
# MAGIC
# MAGIC `cloudFiles.schemaHints` influences Auto Loader's inferred physical
# MAGIC types; it does not supply a full source schema. Any incompatible value
# MAGIC is retained in `_rescued_data` rather than silently discarded.

# COMMAND ----------

inferred_schema_feed = {
    "data_flow_id": "schema-evolution-events",
    "data_flow_group": "SCHEMA_EVOLUTION",
    "source_system": "AUTOLOADER_SCHEMA_DEMO",
    "source_format": "cloudFiles",
    "source_details": {
        "source_path_prod": inferred_schema_data_path,
    },
    "bronze_catalog_prod": uc_catalog_name,
    "bronze_database_prod": bronze_schema,
    "bronze_table": "events_inferred",
    "bronze_table_comment": (
        "Auto Loader schema inference and evolution demo"
    ),
    "bronze_reader_options": {
        "cloudFiles.format": "json",
        "cloudFiles.inferColumnTypes": "true",
        "cloudFiles.schemaHints": (
            "event_id BIGINT, event_ts TIMESTAMP, "
            "amount DECIMAL(10,2)"
        ),
        "cloudFiles.schemaEvolutionMode": "addNewColumns",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
    },
    "bronze_table_properties": {
        "pipelines.reset.allowed": "true",
    },
    "bronze_cluster_by_auto": True,
}

onboarding_json = [
    entry
    for entry in _read_onboarding(onboarding_file_path)
    if entry.get("data_flow_id") != "schema-evolution-events"
]
onboarding_json.append(inferred_schema_feed)
_write_onboarding(onboarding_json, onboarding_file_path)

onboarding_params["overwrite"] = "True"
OnboardDataflowspec(
    spark=spark, dict_obj=onboarding_params, uc_enabled=True
).onboard_bronze_dataflow_spec()

inferred_spec = spark.sql(f"""
    SELECT `schema`, sourceDetails, readerConfigOptions
    FROM {uc_catalog_name}.{uc_schema_name}.bronze_dataflowspec
    WHERE dataFlowId = 'schema-evolution-events'
""").first()
assert inferred_spec is not None, (
    "SCHEMA_EVOLUTION Bronze DataflowSpec was not created"
)
assert inferred_spec["schema"] is None, (
    "Stage 13 must not persist an explicit source schema"
)
assert "source_schema_path" not in inferred_spec.sourceDetails, (
    "Stage 13 must exercise Auto Loader without source_schema_path"
)
print(
    "Onboarded Bronze-only SCHEMA_EVOLUTION flow without "
    "source_schema_path."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 13.3 Create & Run the Dedicated Serverless Pipeline

# COMMAND ----------

inferred_pipeline_config = {
    "layer": "bronze",
    "bronze.group": "SCHEMA_EVOLUTION",
    "bronze.dataflowspecTable": (
        f"{uc_catalog_name}.{uc_schema_name}.bronze_dataflowspec"
    ),
    "sdp_meta_whl": git_url_for_pip,
}

inferred_pipeline_id = _get_or_create_non_gold_pipeline(
    "schema_evolution", runner_notebook_path, inferred_pipeline_config
)

# A full refresh clears the target and Auto Loader checkpoint/schema state.
# Without it, rerunning this section would reuse the evolved five-row table
# and skip the recreated phase_1.json because its path was already processed.
run_pipeline_and_wait(
    w,
    inferred_pipeline_id,
    label="schema inference phase 1",
    full_refresh=True,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 13.4 Validate Phase 1 Hinted Physical Types

# COMMAND ----------

inferred_table_fqn = (
    f"{uc_catalog_name}.{bronze_schema}.events_inferred"
)
inferred_schema = spark.table(inferred_table_fqn).schema
inferred_physical_types = {
    field.name: field.dataType.simpleString()
    for field in inferred_schema.fields
}

expected_hinted_types = {
    "event_id": "bigint",
    "amount": "decimal(10,2)",
    "event_ts": "timestamp",
    "region": "string",
    "_rescued_data": "string",
}
for column_name, expected_type in expected_hinted_types.items():
    actual_type = inferred_physical_types.get(column_name)
    assert actual_type == expected_type, (
        f"{column_name}: expected hinted type {expected_type}, "
        f"got {actual_type}"
    )

phase_1_count = spark.sql(
    f"SELECT count(*) AS c FROM {inferred_table_fqn}"
).first().c
assert phase_1_count == 3, (
    f"Phase 1 expected 3 rows, got {phase_1_count}"
)
print(f"Validated hinted physical types: {expected_hinted_types}")
display(spark.table(inferred_table_fqn).orderBy("event_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 13.5 Phase 2 — Add a Column and Rescue an Incompatible Value
# MAGIC
# MAGIC The second file introduces `device_type`, which Auto Loader adds to
# MAGIC the target under `addNewColumns`. It also sends `amount =
# MAGIC "not-a-decimal"` for one row. Because `amount` was hinted as
# MAGIC `DECIMAL(10,2)`, that value is captured in `_rescued_data`.
# MAGIC
# MAGIC Auto Loader commonly records an additive schema on the first update
# MAGIC and asks the stream to restart. Lakeflow may start that successor update
# MAGIC automatically, so the recovery logic follows it instead of starting a
# MAGIC conflicting update. If no successor appears, it retries once manually;
# MAGIC an unrelated or repeated failure still surfaces.

# COMMAND ----------

inferred_phase_2_rows = [
    {
        "event_id": 4,
        "amount": 25.75,
        "device_type": "mobile",
        "event_ts": "2026-09-27T08:00:00Z",
        "region": "US",
    },
    {
        "event_id": 5,
        "amount": "not-a-decimal",
        "device_type": "web",
        "event_ts": "2026-09-27T08:01:00Z",
        "region": "UK",
    },
]

with open(inferred_phase_2_file, "w") as fh:
    for record in inferred_phase_2_rows:
        fh.write(json.dumps(record, sort_keys=True) + "\n")

print(
    f"Wrote {len(inferred_phase_2_rows)} evolution records: "
    f"{inferred_phase_2_file}"
)

for attempt in range(1, 3):
    inferred_pipeline_id = _get_owned_non_gold_pipeline_id("schema_evolution")
    try:
        run_pipeline_and_wait(
            w,
            inferred_pipeline_id,
            label=f"schema evolution phase 2 (attempt {attempt})",
        )
        break
    except PipelineUpdateError as update_error:
        if attempt == 2:
            raise
        successor_update_id = find_successor_update(
            w,
            inferred_pipeline_id,
            update_error.update_id,
        )
        if successor_update_id:
            print(
                "Phase 2 schema discovery started successor update "
                f"{successor_update_id}; following it instead of starting "
                "a conflicting update."
            )
            wait_for_pipeline_update(
                w,
                inferred_pipeline_id,
                successor_update_id,
                label="schema evolution phase 2 automatic restart",
            )
            break
        print(
            "No automatic schema-evolution restart appeared; retrying "
            "once after the pipeline became idle."
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 13.6 Validate the Evolved Column and Rescued Data

# COMMAND ----------

evolved_schema = spark.table(inferred_table_fqn).schema
evolved_types = {
    field.name: field.dataType.simpleString()
    for field in evolved_schema.fields
}
assert evolved_types.get("device_type") == "string", (
    "Auto Loader did not add device_type as a STRING column"
)

evolution_result = spark.sql(f"""
    SELECT
        count(*) AS total_rows,
        count_if(device_type IS NOT NULL) AS evolved_column_rows,
        count_if(_rescued_data IS NOT NULL) AS rescued_rows
    FROM {inferred_table_fqn}
""").first()
assert evolution_result.total_rows == 5, (
    f"Phase 2 expected 5 total rows, got {evolution_result.total_rows}"
)
assert evolution_result.evolved_column_rows == 2, (
    "Expected device_type on both Phase 2 rows, got "
    f"{evolution_result.evolved_column_rows}"
)
assert evolution_result.rescued_rows == 1, (
    "Expected exactly one non-null _rescued_data value, got "
    f"{evolution_result.rescued_rows}"
)
rescued_payload = spark.sql(f"""
    SELECT _rescued_data
    FROM {inferred_table_fqn}
    WHERE _rescued_data IS NOT NULL
""").first()._rescued_data
assert "not-a-decimal" in rescued_payload, (
    "Rescued payload did not preserve the incompatible amount"
)

print(
    "Schema evolution validated: "
    f"device_type={evolved_types['device_type']}, "
    f"rescued_rows={evolution_result.rescued_rows}"
)
display(
    spark.sql(f"""
        SELECT event_id, event_ts, amount, region, device_type,
               _rescued_data
        FROM {inferred_table_fqn}
        ORDER BY event_id
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Final Data Flow Summary
# MAGIC
# MAGIC Complete view across all features demonstrated.

# COMMAND ----------

# DBTITLE 1,Complete Pipeline Data Flow Summary
all_tables_final = [
    ("customers", "cloudFiles + CDC", bronze_schema,
     silver_schema),
    ("transactions", "cloudFiles + CDC", bronze_schema,
     silver_schema),
    ("products", "cloudFiles + CDC", bronze_schema,
     silver_schema),
    ("stores", "cloudFiles + CDC", bronze_schema,
     silver_schema),
    ("orders", "Append Flow + CDC", bronze_schema,
     silver_schema),
    ("snap_products", "Snapshot SCD2", bronze_schema,
     silver_schema),
    ("snap_stores", "Snapshot SCD1", bronze_schema,
     silver_schema),
    ("iot_events", "CloudFiles + Sink", bronze_schema,
     None),
    ("customers_us_cdc", "Multi-source CDC (bronze, US)",
     bronze_schema, None),
    ("customers_eu_cdc", "Multi-source CDC (bronze, EU)",
     bronze_schema, None),
    ("customers_apac_cdc", "Multi-source CDC (bronze, APAC)",
     bronze_schema, None),
    ("customers_regional",
     "Multi-source AUTO CDC (silver, unified)",
     None, silver_schema),
    ("events_inferred",
     "Auto Loader schema inference + evolution",
     bronze_schema, None),
]

summary_rows = []
for table, feature, b_schema, s_schema in all_tables_final:
    bronze_count = 0
    if b_schema:
        bronze_fqn = (
            f"{uc_catalog_name}.{b_schema}.{table}"
        )
        try:
            bronze_count = spark.sql(
                f"SELECT count(*) FROM {bronze_fqn}"
            ).first()[0]
        except Exception:
            bronze_count = 0

    quarantine_count = 0
    if b_schema:
        quarantine_fqn = (
            f"{uc_catalog_name}.{b_schema}"
            f".{table}_quarantine"
        )
        try:
            quarantine_count = spark.sql(
                f"SELECT count(*) FROM {quarantine_fqn}"
            ).first()[0]
        except Exception:
            quarantine_count = 0

    silver_count = 0
    if s_schema:
        silver_fqn = (
            f"{uc_catalog_name}.{s_schema}.{table}"
        )
        try:
            silver_count = spark.sql(
                f"SELECT count(*) FROM {silver_fqn}"
            ).first()[0]
        except Exception:
            silver_count = 0

    summary_rows.append(Row(
        Table=table,
        Feature=feature,
        Bronze_Rows=bronze_count,
        Quarantine_Rows=quarantine_count,
        Silver_Rows=silver_count,
    ))

display(spark.createDataFrame(summary_rows))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 13: Native SDP SQL Gold
# MAGIC
# MAGIC Gold is intentionally **not** onboarded into DataflowSpec. This stage
# MAGIC demonstrates interoperability: a separate serverless SDP SQL pipeline
# MAGIC reads the published Silver retail tables, builds materialized views,
# MAGIC and lets SDP derive Gold-to-Gold ordering from SQL dependencies.

# COMMAND ----------

GOLD_MODEL_NAMES = (
    "customer_360.sql",
    "high_value_customers.sql",
    "product_performance.sql",
    "store_performance.sql",
)
GOLD_OWNER_KEY = "sdp_meta_demo.gold_owner"


def _gold_schema_fqn():
    return f"{uc_catalog_name}.{gold_schema}"


def _read_gold_record():
    # Keep the original file path so a legacy bare ID fails closed instead
    # of being ignored and replaced with a new pipeline targeting its schema.
    try:
        with open(gold_pipeline_id_file) as fh:
            record = json.load(fh)
    except FileNotFoundError:
        return None
    except ValueError as exc:
        raise RuntimeError(f"Unverified Gold ownership record: {gold_pipeline_id_file}") from exc

    if not (
        isinstance(record, dict)
        and record.get("workspace") == w.config.host.rstrip("/")
        and record.get("target") == _gold_schema_fqn()
        and _is_demo_uuid(record.get("owner"))
        and (record.get("pipeline_id") is None or _is_demo_uuid(record["pipeline_id"]))
        and (record.get("schema_id") is None or _is_demo_uuid(record["schema_id"]))
        and type(record.get("pipeline_create_pending", False)) is bool
        and (not record.get("pipeline_create_pending") or (
            record.get("schema_id") and not record.get("pipeline_id")
        ))
        and isinstance(record.get("fallback_files"), dict)
        and (not (record.get("pipeline_id") or record["fallback_files"]) or record.get("schema_id"))
        and all(
            name in GOLD_MODEL_NAMES and type(object_id) is int and object_id > 0
            for name, object_id in record["fallback_files"].items()
        )
        and isinstance(record.get("outputs", {}), dict)
        and (not record.get("outputs") or record.get("pipeline_id"))
        and all(
            f"{name}.sql" in GOLD_MODEL_NAMES and _is_demo_uuid(table_id)
            for name, table_id in record.get("outputs", {}).items()
        )
    ):
        raise RuntimeError(f"Unverified Gold ownership record: {gold_pipeline_id_file}")
    return record


def _write_gold_record(record, *, new=False):
    with open(gold_pipeline_id_file, "x" if new else "w") as fh:
        json.dump(record, fh)


def _matches_gold_pipeline(record, pipeline, pipeline_id):
    spec = pipeline.spec
    return (
        pipeline.pipeline_id == pipeline_id
        and pipeline.name == gold_pipeline_name
        and spec is not None
        and spec.catalog == uc_catalog_name
        and (spec.schema or spec.target) == gold_schema
        and (spec.configuration or {}).get(GOLD_OWNER_KEY) == record["owner"]
    )


def _owned_gold_pipeline(record):
    pipeline_id = record.get("pipeline_id")
    if not pipeline_id and record.get("pipeline_create_pending"):
        if _owned_gold_schema(record) is None:
            raise RuntimeError("Cannot reconcile pending Gold pipeline creation without its recorded schema")
        matches = {}
        for entry in w.pipelines.list_pipelines(filter=f"name LIKE '{gold_pipeline_name}'"):
            if entry.name != gold_pipeline_name or not _is_demo_uuid(entry.pipeline_id):
                continue
            try:
                candidate = w.pipelines.get(entry.pipeline_id)
            except NotFound:
                continue
            if _matches_gold_pipeline(record, candidate, entry.pipeline_id):
                matches[entry.pipeline_id] = candidate
        if len(matches) != 1:
            raise RuntimeError("Pending Gold pipeline creation could not be reconciled to exactly one owned pipeline")
        pipeline_id, pipeline = next(iter(matches.items()))
        record["pipeline_id"] = pipeline_id
        record.pop("pipeline_create_pending")
        _write_gold_record(record)
        return pipeline
    if not pipeline_id:
        return None
    try:
        pipeline = w.pipelines.get(pipeline_id)
    except NotFound:
        return None
    if not _matches_gold_pipeline(record, pipeline, pipeline_id):
        raise RuntimeError(f"Gold pipeline {pipeline_id} does not match the ownership record")
    return pipeline


def _owned_gold_schema(record):
    schema_id = record.get("schema_id")
    if not schema_id:
        return None
    return _verified_demo_schema(_gold_schema_fqn(), schema_id)


# BEGIN GOLD TABLE OWNERSHIP HELPERS
def _get_gold_table(fqn):
    try:
        return w.tables.get(fqn)
    except NotFound:
        return None


def _verified_gold_output(fqn, pipeline_id, *, recorded_id=None):
    from databricks.sdk.service.catalog import TableType

    table = _get_gold_table(fqn)
    if table is None:
        return None
    property_id = (table.properties or {}).get("pipelines.pipelineId")
    linked_id = table.pipeline_id or property_id
    if not (
        pipeline_id
        and (linked_id == pipeline_id or (not linked_id and recorded_id == table.table_id))
        and (not property_id or property_id == pipeline_id)
        and table.table_type == TableType.MATERIALIZED_VIEW
        and isinstance(table.full_name, str) and table.full_name.casefold() == fqn.casefold()
        and _is_demo_uuid(table.table_id)
        and (recorded_id is None or recorded_id == table.table_id)
    ):
        raise RuntimeError(f"Gold materialized view {fqn} does not match the owned pipeline")
    return table.table_id


def _drop_gold_output(fqn, pipeline_id, expected_id):
    table_id = _verified_gold_output(fqn, pipeline_id, recorded_id=expected_id)
    if table_id is None:
        return
    if table_id != expected_id:
        raise RuntimeError(f"Gold materialized view {fqn} changed during cleanup")
    quoted = ".".join(f"`{part.replace('`', '``')}`" for part in fqn.split("."))
    spark.sql(f"DROP MATERIALIZED VIEW IF EXISTS {quoted}").collect()
    print(f"  Dropped owned Gold materialized view: {fqn}")
# END GOLD TABLE OWNERSHIP HELPERS


def _gold_fallback_root(record):
    user_name = w.current_user.me().user_name
    return (
        f"/Users/{user_name}/.sdp_meta_demo/{uc_schema_name}/"
        f"gold/{record['owner']}"
    )


def _resolve_gold_model_paths(record):
    """Resolve co-uploaded Gold SQL, downloading a branch fallback if needed."""
    ctx = (
        dbutils.notebook.entry_point.getDbutils()
        .notebook()
        .getContext()
    )
    nb_path = ctx.notebookPath().get()
    if "/demo/" in nb_path:
        repo_root_ws = nb_path.rsplit("/demo/", 1)[0]
        if not repo_root_ws.startswith("/Workspace"):
            repo_root_ws = "/Workspace" + repo_root_ws
        model_root = f"{repo_root_ws}/demo/gold/models"
        model_paths = [
            f"{model_root}/{model_name}"
            for model_name in GOLD_MODEL_NAMES
        ]
        if all(os.path.isfile(model_path) for model_path in model_paths):
            print(f"Using co-located Gold SQL from {model_root}")
            return model_paths

    # Standalone notebook imports do not have sibling repository files.
    # Download the same committed models selected by the git_branch widget,
    # upload them as RAW workspace files, and use those files as pipeline
    # libraries.
    fallback_root = _gold_fallback_root(record)
    record["fallback_root"] = fallback_root
    w.workspace.mkdirs(fallback_root)
    model_paths = []
    for model_name in GOLD_MODEL_NAMES:
        raw_url = (
            "https://raw.githubusercontent.com/databrickslabs/sdp-meta/"
            f"{git_branch}/demo/gold/models/{model_name}"
        )
        response = requests.get(raw_url, timeout=30)
        response.raise_for_status()
        workspace_path = f"{fallback_root}/{model_name}"
        w.workspace.upload(
            path=workspace_path,
            content=response.content,
            format=ImportFormat.RAW,
            overwrite=False,
        )
        object_id = w.workspace.get_status(workspace_path).object_id
        if type(object_id) is not int or object_id <= 0:
            raise RuntimeError(f"No object ID returned for Gold model {workspace_path}")
        record["fallback_files"][model_name] = object_id
        _write_gold_record(record)
        model_paths.append(f"/Workspace{workspace_path}")
    print(
        f"Downloaded {len(model_paths)} Gold SQL model(s) from "
        f"branch {git_branch!r}"
    )
    return model_paths


def _get_or_create_gold_pipeline():
    record = _read_gold_record()
    if record is not None:
        pipeline = _owned_gold_pipeline(record)
        if pipeline is None or _owned_gold_schema(record) is None:
            raise RuntimeError(
                "The Gold ownership record no longer matches a complete run. "
                "Clean up the recorded resources or choose a fresh uc_schema_name."
            )
        print(f"Reusing owned Gold pipeline: {pipeline.pipeline_id}")
        return pipeline.pipeline_id

    record = {
        "workspace": w.config.host.rstrip("/"),
        "target": _gold_schema_fqn(),
        "owner": str(uuid4()),
        "fallback_files": {},
    }
    _write_gold_record(record, new=True)
    try:
        # Unlike CREATE SCHEMA IF NOT EXISTS, a successful create proves
        # this invocation created the schema instead of adopting one.
        schema = w.schemas.create(name=gold_schema, catalog_name=uc_catalog_name)
    except (AlreadyExists, ResourceAlreadyExists) as exc:
        raise RuntimeError(
            f"Gold schema {_gold_schema_fqn()} already exists without a verified "
            "ownership record. Choose a fresh uc_schema_name."
        ) from exc
    if not _is_demo_uuid(schema.schema_id):
        raise RuntimeError(f"No valid schema ID returned for {_gold_schema_fqn()}")
    record["schema_id"] = schema.schema_id
    _write_gold_record(record)

    gold_model_paths = _resolve_gold_model_paths(record)
    record["pipeline_create_pending"] = True
    _write_gold_record(record)
    created_gold = create_pipeline(
        w,
        retryable_errors=(BadRequest,),
        name=gold_pipeline_name,
        catalog=uc_catalog_name,
        schema=gold_schema,
        libraries=[
            PipelineLibrary(file=FileLibrary(path=model_path))
            for model_path in gold_model_paths
        ],
        configuration={
            "silver_catalog": uc_catalog_name,
            "silver_schema": silver_schema,
            GOLD_OWNER_KEY: record["owner"],
        },
        development=True,
        serverless=True,
    )
    if not _is_demo_uuid(created_gold.pipeline_id):
        raise RuntimeError("No valid ID returned for the newly created Gold pipeline")
    record["pipeline_id"] = created_gold.pipeline_id
    record.pop("pipeline_create_pending")
    _write_gold_record(record)
    print(f"Gold pipeline created: {created_gold.pipeline_id}")
    return created_gold.pipeline_id


# COMMAND ----------

if not gold_enabled:
    print(
        "Skipping Stage 13: gold_enabled=false. Set the widget to true "
        "to create and run the native SQL Gold pipeline."
    )
else:
    gold_pipeline_id = _get_or_create_gold_pipeline()
    run_pipeline_and_wait(w, gold_pipeline_id, label="native SQL Gold")

    for gold_model in (
        "customer_360",
        "product_performance",
        "store_performance",
        "high_value_customers",
    ):
        print(f"\nGold materialized view: {gold_model}")
        gold_table = f"{uc_catalog_name}.{gold_schema}.{gold_model}"
        display(spark.sql(
            f"SELECT * FROM {gold_table} LIMIT 10"
        ))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Stage 14: Author, deploy, and verify standalone Gold
# MAGIC
# MAGIC This example seeds four transactions in an **external Unity Catalog input**
# MAGIC in the run's config schema. The Gold-only bundle does not own or refresh
# MAGIC that table, and it does not depend on the demo's Bronze or Silver outputs.
# MAGIC
# MAGIC The same helpers as `bundle-init-gold`, `gold-init`, and `gold-validate`
# MAGIC scaffold the bundle and its YAML brief. The reviewed SQL is checked in
# MAGIC below, so no agent is needed at run time. With `gold_enabled=true`, the
# MAGIC Databricks CLI deploys and runs the generated bundle, then the notebook
# MAGIC checks the exact Gold result: C001 → 2, C002 → 1, C003 → 1.

# COMMAND ----------

# Standalone deployment and ownership helpers. This cell only defines functions,
# so it can also be run before the final cleanup cell after an earlier failure.
# BEGIN STANDALONE GOLD HELPERS
def _write_standalone_gold_bundle(output, name, catalog, schema, input_table, *, show_files=True):
    from databricks.labs.sdp_meta.bundle import _sdp_meta_sanity_checks
    from databricks.labs.sdp_meta.gold_bundle import init_gold_bundle
    from databricks.labs.sdp_meta.gold_model_spec import init_gold_model_spec, load_gold_model_spec

    if init_gold_bundle(output, name=name, catalog=catalog, schema=schema):
        raise RuntimeError("Could not scaffold the standalone Gold demo bundle")
    bundle = output / name
    spec_path = init_gold_model_spec(
        bundle, name="customer_sales", grain=["customer_id"], uc_inputs=[input_table],
        description="Count transactions per customer. Return one row for each customer with transactions.",
    )
    if show_files:
        print("\n--- gold/specs/customer_sales.yml ---")
        print(spec_path.read_text(encoding="utf-8"))
    spec = load_gold_model_spec(spec_path, bundle)

    # Reviewed, deterministic SQL standing in for a Gold builder skill draft.
    sql = (
        "CREATE OR REFRESH MATERIALIZED VIEW customer_sales AS\n"
        "SELECT customer_id, COUNT(*) AS transaction_count\n"
        f"FROM {input_table}\n"
        "GROUP BY customer_id;\n"
    )
    (bundle / spec["model"]["path"]).write_text(sql, encoding="utf-8")
    if show_files:
        print(f"\n--- {spec['model']['path']} ---")
        print(sql)
    load_gold_model_spec(spec_path, bundle, require_model=True)
    for target in ("dev", "prod"):
        errors = _sdp_meta_sanity_checks(bundle, target=target)
        if errors:
            raise RuntimeError(f"Standalone Gold validation failed for {target}: " + "; ".join(errors))
    print("Standalone Gold contract and bundle passed local checks for dev and prod.")
    return bundle


def _install_standalone_gold_cli(output):
    from hashlib import sha256
    from io import BytesIO
    from platform import machine
    from urllib.request import urlopen
    from zipfile import ZipFile

    version = "1.20.0"
    releases = {
        "x86_64": ("amd64", "dff217c237c4e53b2b2427ee131cfe5bace3178ed156cd98860d56feb13ce02f"),
        "aarch64": ("arm64", "39c9196d4ccf135f3208654c78fa328af84fc51efd39ddda9657c3ce9a264670"),
    }
    if machine() not in releases:
        raise RuntimeError(f"Unsupported platform for the demo Databricks CLI: {machine()}")
    arch, checksum = releases[machine()]
    url = f"https://github.com/databricks/cli/releases/download/v{version}/databricks_cli_{version}_linux_{arch}.zip"
    with urlopen(url, timeout=60) as response:
        archive = response.read()
    if sha256(archive).hexdigest() != checksum:
        raise RuntimeError("The Databricks CLI archive did not match its pinned checksum")
    executable = output / "databricks"
    with ZipFile(BytesIO(archive)) as release:
        executable.write_bytes(release.read("databricks"))
    executable.chmod(0o700)
    return executable


def _standalone_gold_bundle_command(cli, bundle, action, *args, capture=False):
    import subprocess

    # Use the notebook identity; do not write credentials into the bundle,
    # modify the notebook environment, or put credentials on the command line.
    headers = w.config.authenticate()
    scheme, _, token = headers.get("Authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise RuntimeError("Standalone Gold needs workspace bearer authentication")
    env = {key: value for key, value in os.environ.items() if not key.startswith("DATABRICKS_")}
    env.update(DATABRICKS_HOST=w.config.host, DATABRICKS_TOKEN=token, DATABRICKS_AUTH_TYPE="pat")
    result = subprocess.run(
        [str(cli), "bundle", action, "--target", "dev", *args],
        cwd=bundle, env=env, stdin=subprocess.DEVNULL, check=True, timeout=900,
        stdout=subprocess.PIPE if capture else None, text=capture,
    )
    return result.stdout


def _seed_standalone_gold(input_table, *, owner=None):
    properties = f" TBLPROPERTIES ('sdp_meta_demo_standalone_gold_owner' = '{owner}')" if owner else ""
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {input_table} USING DELTA{properties} AS "
        "SELECT * FROM VALUES (1, 'C001'), (2, 'C001'), (3, 'C002'), (4, 'C003') "
        "AS transactions(transaction_id, customer_id)"
    )


def _verify_standalone_gold(output_table):
    result = spark.sql(f"SELECT customer_id, transaction_count FROM {output_table} ORDER BY customer_id")
    actual = [tuple(row) for row in result.limit(4).collect()]
    expected = [("C001", 2), ("C002", 1), ("C003", 1)]
    if actual != expected:
        raise AssertionError(f"Standalone Gold {output_table}: expected {expected}, found {actual}")
    print(f"Standalone Gold exact results verified: {actual}")
    display(result)


STANDALONE_GOLD_OWNER_KEY = "sdp_meta_demo_standalone_gold_owner"


def _verify_standalone_gold_record(record, schema, schema_id):
    principal = w.current_user.me()
    if not (
        isinstance(record, dict)
        and record.get("workspace") == w.config.host.rstrip("/")
        and record.get("schema") == schema
        and _is_demo_uuid(schema_id)
        and record.get("schema_id") == schema_id
        and _is_demo_uuid(record.get("owner"))
        and isinstance(record.get("principal_id"), str)
        and record["principal_id"]
        and record["principal_id"] == principal.id
        and isinstance(record.get("principal_name"), str)
        and record["principal_name"]
        and record["principal_name"] == principal.user_name
    ):
        raise RuntimeError("Standalone Gold ownership record does not match this run and identity")
    return record


def _prepare_standalone_gold_bundle(root, record, *, show_files=True):
    name = f"sdp_meta_customer_sales_{record['owner']}"
    bundle = _write_standalone_gold_bundle(
        root, name, uc_catalog_name, uc_schema_name,
        f"{record['schema']}.standalone_gold_transactions", show_files=show_files,
    )
    # Keep the CLI state at the same path across notebook sessions. Each
    # standalone deployment has its own owner token and state root.
    config_path = bundle / "databricks.yml"
    config = yaml.safe_load(config_path.read_text())
    config["workspace"] = {"root_path": f"/Workspace/Users/${{workspace.current_user.userName}}/.bundle/{name}/dev"}
    config_path.write_text(yaml.safe_dump(config, sort_keys=False))
    resources_path = bundle / "resources/sdp_meta_pipelines.yml"
    config = yaml.safe_load(resources_path.read_text())
    config["resources"]["pipelines"]["gold"].update(
        configuration={STANDALONE_GOLD_OWNER_KEY: record["owner"]},
        cascade_on_destroy=False,
    )
    config["resources"]["jobs"]["pipelines"]["tags"] = {STANDALONE_GOLD_OWNER_KEY: record["owner"]}
    resources_path.write_text(yaml.safe_dump(config, sort_keys=False))
    return bundle


def _standalone_gold_state(cli, bundle):
    summary = json.loads(_standalone_gold_bundle_command(
        cli, bundle, "summary", "--force-pull", "--output", "json", capture=True,
    ))
    resources = summary["resources"]
    if set(resources) != {"pipelines", "jobs"} or set(resources["pipelines"]) != {"gold"} or (
        set(resources["jobs"]) != {"pipelines"}
    ):
        raise RuntimeError("Unexpected resources in the standalone Gold bundle")
    return resources["pipelines"]["gold"], resources["jobs"]["pipelines"]


def _is_standalone_gold_job_id(value):
    return isinstance(value, str) and value.isascii() and value.isdecimal() and int(value) > 0


def _verify_standalone_gold_input(fqn, owner):
    from databricks.sdk.service.catalog import TableType

    table = _get_gold_table(fqn)
    if table is not None and not (
        table.table_type == TableType.MANAGED
        and isinstance(table.full_name, str) and table.full_name.casefold() == fqn.casefold()
        and (table.properties or {}).get(STANDALONE_GOLD_OWNER_KEY) == owner
    ):
        raise RuntimeError(f"Standalone Gold input {fqn} does not match the ownership record")
    return table


def _verify_standalone_gold_resources(record, pipeline, job, receipt, *, recover_untracked=False):
    """Verify bundle state and, only during cleanup, recover an untracked resource."""
    owner = record["owner"]
    pipeline_ids = {
        entry.pipeline_id
        for entry in w.pipelines.list_pipelines(filter=f"name LIKE '%{owner} - gold'")
    }
    job_ids = {str(entry.job_id) for entry in w.jobs.list(name=job["name"])}
    ids, untracked = {}, {}
    for kind, listed_ids, state, getter, valid_id in (
        ("pipeline", pipeline_ids, pipeline, w.pipelines.get, _is_demo_uuid),
        ("job", job_ids, job, lambda jid: w.jobs.get(int(jid)), _is_standalone_gold_job_id),
    ):
        key = f"{kind}_id"
        state_id = state.get("id")
        if state_id is not None and not valid_id(state_id):
            raise RuntimeError(f"Invalid standalone Gold {kind} ID")
        if state_id is not None and key in receipt and receipt[key] != state_id:
            raise RuntimeError("Standalone Gold bundle state changed since the cleanup attempt")
        resource_id = state_id if state_id is not None else receipt.get(key)
        if resource_id is None and key not in receipt and recover_untracked and len(listed_ids) == 1:
            resource_id = next(iter(listed_ids))
        if listed_ids - {resource_id}:
            raise RuntimeError(f"Standalone Gold {kind} is ambiguous or outside verified bundle state")
        ids[key] = resource_id
        if resource_id is None:
            continue
        if not valid_id(resource_id):
            raise RuntimeError(f"Invalid standalone Gold {kind} ID")
        try:
            resource = getter(resource_id)
        except NotFound:
            if resource_id in listed_ids and state_id != resource_id and key not in receipt:
                raise RuntimeError(f"Cannot verify discovered standalone Gold {kind}")
            continue
        if state_id != resource_id and not recover_untracked:
            raise RuntimeError(f"Live standalone Gold {kind} is missing from bundle state")
        if kind == "pipeline":
            spec = resource.spec
            owned = (
                resource.pipeline_id == resource_id and resource.name == state["name"]
                and spec is not None and spec.catalog == uc_catalog_name
                and (spec.schema or spec.target) == uc_schema_name
                and (spec.configuration or {}).get(STANDALONE_GOLD_OWNER_KEY) == owner
            )
        else:
            settings = resource.settings
            owned = (
                str(resource.job_id) == resource_id and settings is not None
                and settings.name == state["name"]
                and (settings.tags or {}).get(STANDALONE_GOLD_OWNER_KEY) == owner
            )
        if not owned:
            raise RuntimeError(f"Standalone Gold {kind} does not match the ownership record")
        if state_id is None:
            untracked[key] = resource_id
    return ids, untracked


def _drop_gold_materializations(namespace, pipeline_id, models):
    """Drop hidden Delta tables for this verified pipeline and its known models."""
    import re

    if not pipeline_id or not models:
        return
    catalog, schema = namespace.split(".", 1)
    if not _is_demo_uuid(pipeline_id) or not all(
        re.fullmatch(r"[A-Za-z0-9_]+", value) for value in (catalog, schema, *models)
    ):
        raise RuntimeError("Cannot verify Gold materialization names for cleanup")
    prefix = f"__materialization_mat_{pipeline_id.replace('-', '_')}_"
    expected = re.compile(re.escape(prefix) + "(?:" + "|".join(map(re.escape, models)) + r")_[0-9]+")
    tables = spark.sql(
        f"SELECT table_name FROM `{catalog}`.information_schema.tables "
        "WHERE table_schema = :schema AND table_type = 'MANAGED' AND data_source_format = 'DELTA' "
        "AND startswith(table_name, :prefix)",
        args={"schema": schema.lower(), "prefix": prefix},
    ).collect()
    for (name,) in tables:
        if expected.fullmatch(name):
            spark.sql(f"DROP TABLE IF EXISTS `{catalog}`.`{schema}`.`{name}`").collect()
            print(f"  Dropped owned Gold backing table: {name}")


def _destroy_standalone_gold_bundle(record, cli, bundle, *, receipt, save_receipt, verify_schema):
    """Verify ownership and save identities before a potentially partial destroy."""
    if receipt is not None and not (
        isinstance(receipt, dict) and receipt.get("owner") == record["owner"]
        and (receipt.get("pipeline_id") is None or _is_demo_uuid(receipt["pipeline_id"]))
        and (receipt.get("output_id") is None or (
            receipt.get("pipeline_id") and _is_demo_uuid(receipt["output_id"])
        ))
        and (receipt.get("job_id") is None or _is_standalone_gold_job_id(receipt["job_id"]))
    ):
        raise RuntimeError("Invalid standalone Gold cleanup receipt")

    input_table = f"{record['schema']}.standalone_gold_transactions"
    output = f"{record['schema']}.customer_sales"
    if verify_schema():
        _verify_standalone_gold_input(input_table, record["owner"])
    pipeline, job = _standalone_gold_state(cli, bundle)
    ids, untracked = _verify_standalone_gold_resources(
        record, pipeline, job, receipt or {}, recover_untracked=True,
    )
    output_id = None
    if verify_schema():
        output_id = _verified_gold_output(output, ids["pipeline_id"], recorded_id=(receipt or {}).get("output_id"))
    if receipt is not None and output_id is not None and output_id != receipt.get("output_id"):
        raise RuntimeError("Standalone Gold output changed since the cleanup attempt")
    if receipt is None:
        save_receipt({"owner": record["owner"], "output_id": output_id, **ids})
    # A successful API create may precede the CLI's state checkpoint.
    # It cannot destroy what it never recorded. Remove only resources
    # independently verified above, and journal their IDs before deleting.
    if "job_id" in untracked:
        try:
            w.jobs.delete(int(untracked["job_id"]))
        except NotFound:
            pass
    _standalone_gold_bundle_command(cli, bundle, "destroy", "--auto-approve")
    if "pipeline_id" in untracked:
        try:
            w.pipelines.delete(untracked["pipeline_id"], cascade=False)
        except NotFound:
            pass
    for resource_id, getter in (
        (ids["pipeline_id"], w.pipelines.get),
        (ids["job_id"], lambda jid: w.jobs.get(int(jid))),
    ):
        if resource_id is not None:
            try:
                getter(resource_id)
            except NotFound:
                continue
            raise RuntimeError("A standalone Gold bundle resource still exists after destroy")
    if verify_schema():
        _verify_standalone_gold_input(input_table, record["owner"])
        _drop_gold_output(output, ids["pipeline_id"], output_id)
        if (receipt or {}).get("output_id") or output_id:
            _drop_gold_materializations(record["schema"], ids["pipeline_id"], ("customer_sales",))
# END STANDALONE GOLD HELPERS


def _standalone_gold_record_path():
    return f"{uc_volume_path}/standalone_gold_ownership.json"


def _standalone_gold_record(schema_id):
    with open(_standalone_gold_record_path()) as fh:
        return _verify_standalone_gold_record(json.load(fh), _demo_schema_fqn(uc_schema_name), schema_id)


def _standalone_gold_recovery_record(schema_id):
    try:
        return _standalone_gold_record(schema_id)
    except FileNotFoundError:
        # Older Stage 14 used no marker and seeded the input before deploy.
        # Do not silently drop the inputs for a legacy deployment.
        namespace = _demo_schema_fqn(uc_schema_name)
        legacy_name = f"sdp_meta_customer_sales_{schema_id}"
        if any(_get_gold_table(f"{namespace}.{name}") is not None
               for name in ("standalone_gold_transactions", "customer_sales")) or any(
            w.pipelines.list_pipelines(filter=f"name LIKE '%{legacy_name} - gold'")
        ) or any(
            (job.settings.name or "").endswith(f"{legacy_name} - pipelines")
            for job in w.jobs.list() if job.settings is not None
        ):
            raise RuntimeError("Unrecorded standalone Gold resources require manual cleanup")
        return None


def _cleanup_standalone_gold(schema_id, *, cli=None, bundle=None):
    from pathlib import Path
    from tempfile import TemporaryDirectory

    record = _standalone_gold_recovery_record(schema_id)
    if record is None:
        return
    if bundle is None:
        with TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            bundle = _prepare_standalone_gold_bundle(root, record, show_files=False)
            _cleanup_standalone_gold(schema_id, cli=_install_standalone_gold_cli(root), bundle=bundle)
            return

    receipt_path = _standalone_gold_record_path() + ".cleanup"
    try:
        with open(receipt_path) as fh:
            receipt = json.load(fh)
    except FileNotFoundError:
        receipt = None

    def save_receipt(data):
        with open(receipt_path, "x") as fh:
            json.dump(data, fh)

    def verify_schema():
        schema = _verified_demo_schema(record["schema"], schema_id)
        if schema is None:
            raise RuntimeError("Standalone Gold config schema is missing")
        return schema

    _destroy_standalone_gold_bundle(
        record, cli, bundle, receipt=receipt, save_receipt=save_receipt, verify_schema=verify_schema,
    )


def _run_standalone_gold():
    from pathlib import Path
    from tempfile import TemporaryDirectory

    schema_fqn = _demo_schema_fqn(uc_schema_name)
    schema_ids = _read_demo_schema_record()
    if not schema_ids or _verified_demo_schema(schema_fqn, schema_ids[uc_schema_name]) is None:
        raise RuntimeError("Standalone Gold requires the demo-owned config schema")
    schema_id = schema_ids[uc_schema_name]
    input_table = f"{schema_fqn}.standalone_gold_transactions"
    try:
        record = _standalone_gold_record(schema_id)
        if cleanup:
            print("Standalone Gold already has a deployment record; final cleanup will process it.")
            return
        if os.path.exists(_standalone_gold_record_path() + ".cleanup"):
            raise RuntimeError("Standalone Gold cleanup already started; finish cleanup before redeploying")
        new_record = False
    except FileNotFoundError:
        _cleanup_standalone_gold(schema_id)
        principal = w.current_user.me()
        if not all(isinstance(value, str) and value for value in (principal.id, principal.user_name)):
            raise RuntimeError("Cannot determine the standalone Gold deployment identity")
        record = {
            "workspace": w.config.host.rstrip("/"),
            "schema": schema_fqn,
            "schema_id": schema_id,
            "owner": str(uuid4()),
            "principal_id": principal.id,
            "principal_name": principal.user_name,
        }
        new_record = True
    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        try:
            bundle = _prepare_standalone_gold_bundle(root, record)
        except ModuleNotFoundError as exc:
            if exc.name not in (
                "databricks.labs.sdp_meta.gold_bundle", "databricks.labs.sdp_meta.gold_model_spec",
            ):
                raise
            print("Standalone Gold requires an SDP-META build with the standalone Gold commands.")
            return
        cli = _install_standalone_gold_cli(root)
        _standalone_gold_bundle_command(cli, bundle, "validate")
        if new_record:
            # Establish the recovery record before the seed or a remote
            # mutation, including a deploy that fails partway through.
            with open(_standalone_gold_record_path(), "x") as fh:
                json.dump(record, fh)
        # A fixture owned by the demo, not by the Gold pipeline. Keep it
        # separate from Bronze/Silver and do not overwrite an existing table.
        try:
            _verify_standalone_gold_input(input_table, record["owner"])
            _seed_standalone_gold(input_table, owner=record["owner"])
            _verify_standalone_gold_input(input_table, record["owner"])
            if not new_record:
                pipeline, job = _standalone_gold_state(cli, bundle)
                _verify_standalone_gold_resources(record, pipeline, job, {})
            _standalone_gold_bundle_command(cli, bundle, "deploy", "--auto-approve")
            _standalone_gold_bundle_command(cli, bundle, "run", "pipelines")
            _verify_standalone_gold(f"{schema_fqn}.customer_sales")
        except Exception as run_error:
            if cleanup:
                try:
                    _cleanup_standalone_gold(schema_id, cli=cli, bundle=bundle)
                except Exception as cleanup_error:
                    raise RuntimeError(
                        f"Standalone Gold cleanup failed; ownership record retained for retry: {cleanup_error}"
                    ) from run_error
            raise


# COMMAND ----------

if gold_enabled:
    _run_standalone_gold()
else:
    print("Skipping Stage 14: gold_enabled=false.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Try the authoring workflow on your own tables
# MAGIC
# MAGIC From a terminal with the updated SDP-META Labs CLI, replace the example
# MAGIC catalog, schema, and source table below with yours:
# MAGIC
# MAGIC ```bash
# MAGIC databricks labs sdp-meta bundle-init-gold --name customer_sales_gold \
# MAGIC   --catalog analytics --schema customer_gold_dev
# MAGIC cd customer_sales_gold
# MAGIC databricks labs sdp-meta gold-init --name customer_sales \
# MAGIC   --uc-inputs curated.sales.transactions --grain customer_id \
# MAGIC   --description "Count transactions per customer, one row per customer with transactions."
# MAGIC ```
# MAGIC
# MAGIC Give `gold/specs/customer_sales.yml` to the **SDP-META Gold builder skill**
# MAGIC to draft native SQL, then review and save it at
# MAGIC `gold/models/customer_sales.sql`. For hand-written SQL, use
# MAGIC `--mode bring_your_own` when creating the contract, or skip the optional
# MAGIC contract entirely. Validate and, if you want to run the bundle, deploy:
# MAGIC
# MAGIC ```bash
# MAGIC databricks labs sdp-meta gold-validate \
# MAGIC   --spec gold/specs/customer_sales.yml --require-model=true
# MAGIC databricks labs sdp-meta bundle-validate
# MAGIC databricks bundle deploy --target dev
# MAGIC databricks bundle run pipelines --target dev
# MAGIC ```
# MAGIC
# MAGIC Run Gold only after the external tables are ready. The pipeline identity
# MAGIC needs read access to the inputs and write access to the Gold schema.
# MAGIC The notebook example keeps both its seed input and result in the run's
# MAGIC config schema. Final cleanup first destroys the verified standalone
# MAGIC bundle, including when you return to clean up a previous demo run.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Feature | How It Was Used |
# MAGIC |---------|----------------|
# MAGIC | **Metadata-driven onboarding** | JSON config → DataflowSpec → generic pipeline |
# MAGIC | **CloudFiles (Autoloader)** | CSV files ingested with schema enforcement |
# MAGIC | **Data quality** | `expect_or_drop` and `expect_or_quarantine` |
# MAGIC | **Quarantine tables** | Bad records routed to separate tables |
# MAGIC | **CDC (SCD Type 2)** | `apply_changes` with keys, sequence_by |
# MAGIC | **Liquid clustering** | `cluster_by_auto` for automatic optimization |
# MAGIC | **Silver transformations** | Column selection and expressions via JSON |
# MAGIC | **Adding new feeds** | Products & Stores added — no pipeline changes |
# MAGIC | **Incremental processing** | CDC data (I/U/D) processed automatically |
# MAGIC | **Append Flow** | Multi-source → same target via `dp.append_flow` |
# MAGIC | **File metadata** | `_metadata.file_name`, `_metadata.file_path` |
# MAGIC | **Apply Changes From Snapshot** | Snapshot-based SCD Type 1 & 2 |
# MAGIC | **Pipeline Sink** | Write to external delta table via `dp.create_sink` |
# MAGIC | **Multi-Source AUTO CDC** | N `dp.create_auto_cdc_flow` calls → one unified silver streaming table ([#294](https://github.com/databrickslabs/sdp-meta/issues/294)) |
# MAGIC | **Row-level filtering** | `bronze_row_filter` / `silver_row_filter` → UC `ROW FILTER` ([#303](https://github.com/databrickslabs/sdp-meta/issues/303)) |
# MAGIC | **Auto Loader schema inference & evolution** | No `source_schema_path`; hinted types, additive columns, and rescued incompatible values |
# MAGIC | **Native SQL Gold** | Separate pipeline over managed Silver, with dependencies inferred from SQL |
# MAGIC | **Standalone Gold and YAML authoring** | YAML brief → reviewed SQL → deployed Gold-only bundle; verifies exact results using an independent Unity Catalog input |
# MAGIC
# MAGIC ### Learn More
# MAGIC - [Full Documentation](https://databrickslabs.github.io/sdp-meta/)
# MAGIC - [Getting Started](https://databrickslabs.github.io/sdp-meta/getting_started/)
# MAGIC - [Onboarding Template](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/onboarding.template)
# MAGIC - [Source Code](https://github.com/databrickslabs/sdp-meta/tree/main/src/databricks/labs/sdp_meta)
# MAGIC - [Append Flows](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/cloudfiles-onboarding.template)
# MAGIC - [Apply Changes from Snapshot](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/snapshot-onboarding.template)
# MAGIC - [DLT Sink](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/kafka-sink-onboarding.template)
# MAGIC - [Multi-Source AUTO CDC](https://github.com/databrickslabs/sdp-meta/blob/main/demo/conf/json/multi-source-cdc-onboarding.template) · [Design Doc](https://github.com/databrickslabs/sdp-meta/blob/main/DESIGN_MULTI_SOURCE_AUTO_CDC.md)
# MAGIC - [DABs](https://github.com/databrickslabs/sdp-meta/tree/main/demo/dabs)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Final Validation (Smoke Test Mode)
# MAGIC
# MAGIC When the **`Validate Counts`** widget is set to `true`, this cell
# MAGIC turns the demo into a smoke test: it asserts that every table
# MAGIC the demo is supposed to produce exists, is non-empty, and (for
# MAGIC tables fed by hardcoded data) hits an exact expected row count.
# MAGIC
# MAGIC The numeric expectations come from data that is hardcoded in
# MAGIC this notebook (`orders_main_data` + `orders_af_data`,
# MAGIC `iot_events`, the snapshot CSV literals, and the bad-records
# MAGIC strings) and so are deterministic regardless of the
# MAGIC `data_source` widget. The customers / transactions / products /
# MAGIC stores tables only get an existence + non-empty check because
# MAGIC their counts depend on whether `data_source = github` (CSVs from
# MAGIC the repo) or `dbdatagen` (random synthetic data).
# MAGIC
# MAGIC All failures are collected and reported in a single
# MAGIC `AssertionError` — easier to fix the demo / pipelines once than
# MAGIC to chase one failure at a time.

# COMMAND ----------

if not validate_counts:
    print(
        "Skipping final validation: 'validate_counts' widget is "
        "'false'. Set it to 'true' to enable the smoke-test mode."
    )
else:
    # ``failures`` is a list of human-readable strings; we collect
    # every failed expectation and raise once at the end so a CI
    # operator sees the full picture from one run instead of fixing
    # one regression, re-running, and finding the next.
    failures = []

    def _table_count(fqn):
        """Return row count for ``fqn``, or ``None`` if missing/unreadable.

        Returning ``None`` (rather than raising) lets the caller
        distinguish "table doesn't exist" from "table exists but is
        empty" — both are failures, but they're reported with
        different messages so the operator knows whether the bug is
        in pipeline wiring or in data routing.
        """
        try:
            return spark.sql(
                f"SELECT count(*) AS c FROM {fqn}"
            ).first().c
        except Exception:
            return None

    def _expect_exact(fqn, want):
        got = _table_count(fqn)
        if got is None:
            failures.append(f"{fqn}: missing (table not found)")
        elif got != want:
            failures.append(
                f"{fqn}: expected exactly {want} rows, got {got}"
            )

    def _expect_at_least(fqn, want):
        got = _table_count(fqn)
        if got is None:
            failures.append(f"{fqn}: missing (table not found)")
        elif got < want:
            failures.append(
                f"{fqn}: expected >= {want} rows, got {got}"
            )

    def _expect_nonempty(fqn):
        _expect_at_least(fqn, 1)

    # 1. Append flow — bronze ``orders`` is fed by two hardcoded JSON
    # literals (``orders_main_data`` = 4 rows, ``orders_af_data`` = 3
    # rows). Append flow is non-merging, so the count is exactly 7
    # regardless of widget choices. Drift here means
    # ``dp.append_flow`` wiring broke.
    _expect_exact(
        f"{uc_catalog_name}.{bronze_schema}.orders", 7
    )

    # 2. Sink — bronze ``iot_events`` is fed by a hardcoded 5-row CSV
    # literal. Drift here means the bronze table that backs the sink
    # is broken; the external sink target is validated separately by
    # the ``DLT Sink`` cells above.
    _expect_exact(
        f"{uc_catalog_name}.{bronze_schema}.iot_events", 5
    )

    # 3. Snapshot tables — fed by hardcoded CSV literals. The demo
    # runs the snapshot pipeline TWICE: once with LOAD_1, once after
    # LOAD_2 is copied over LOAD_1 (see "Snapshot V2" cells above).
    # Bounds below track the *final* state after the V2 run, not the
    # initial load:
    #   - ``snap_products`` is SCD Type 2 → history retained, so the
    #     final row count is ``>= LOAD_1 count`` (5). LOAD_2 keeps
    #     the same 5 keys but renames them; SCD2 inserts new rows
    #     for the changed values, so the actual count is closer to
    #     ~7-9 — we assert the lower bound (5).
    #   - ``snap_stores`` is SCD Type 1 → the demo deliberately drops
    #     stores 3 & 4 in LOAD_2 to show SCD1's delete-on-missing
    #     semantics, leaving exactly 2 rows. We assert ``>= 2`` (the
    #     LOAD_2 count) rather than exact 2 so future tweaks to the
    #     LOAD_2 fixture don't have to thread through here.
    _expect_at_least(
        f"{uc_catalog_name}.{bronze_schema}.snap_products", 5
    )
    _expect_at_least(
        f"{uc_catalog_name}.{bronze_schema}.snap_stores", 2
    )
    _expect_at_least(
        f"{uc_catalog_name}.{silver_schema}.snap_products", 5
    )
    _expect_at_least(
        f"{uc_catalog_name}.{silver_schema}.snap_stores", 2
    )

    # 4. Seeded bad records must appear in quarantine, or in Bronze
    # with diagnostics when annotation is selected.
    for domain in ("customers", "transactions", "products", "stores"):
        bronze_fqn = f"{uc_catalog_name}.{bronze_schema}.{domain}"
        quarantine_fqn = f"{bronze_fqn}_quarantine"
        if dqx_annotates:
            if spark.catalog.tableExists(quarantine_fqn):
                failures.append(f"{quarantine_fqn}: unexpected in DQX annotation mode")
            if not spark.table(bronze_fqn).where("COALESCE(size(_errors), 0) > 0").take(1):
                failures.append(f"{bronze_fqn}: no annotated rows with errors")
        else:
            _expect_nonempty(quarantine_fqn)

    # 5. Silver DQE without quarantine metadata — both flows contain
    # drop rules but no quarantine rules or targets. Onboarding must
    # retain the DQE without requiring quarantine metadata.
    try:
        optional_rows = {
            row.dataFlowId: row
            for row in spark.sql(
                f"""
                SELECT dataFlowId, dataQualityExpectations,
                       quarantineTargetDetails
                FROM {uc_catalog_name}.{uc_schema_name}.silver_dataflowspec
                WHERE dataFlowId IN ('100', '101')
                """
            ).collect()
        }
        if set(optional_rows) != {"100", "101"}:
            failures.append(
                "Silver DQE without quarantine: expected DataflowSpecs "
                "100 and 101"
            )
        else:
            customer_dqe = json.loads(
                optional_rows["100"].dataQualityExpectations
            )
            transaction_dqe = json.loads(
                optional_rows["101"].dataQualityExpectations
            )
            if customer_dqe.get("expect_or_quarantine"):
                failures.append(
                    "customers Silver DQE unexpectedly enables quarantine"
                )
            if transaction_dqe.get("expect_or_quarantine"):
                failures.append(
                    "transactions Silver DQE unexpectedly enables quarantine"
                )
            if optional_rows["100"].quarantineTargetDetails:
                failures.append(
                    "customers Silver quarantine metadata "
                    "should remain empty"
                )
            if optional_rows["101"].quarantineTargetDetails:
                failures.append(
                    "transactions Silver quarantine metadata "
                    "should remain empty"
                )
    except Exception as exc:
        failures.append(
            f"Silver DQE without quarantine validation failed: {exc}"
        )

    # 6. Customers / transactions / products / stores — count varies
    # with ``data_source``: ``github`` uses fixed CSVs from the
    # repo, ``dbdatagen`` uses random synthetic data with no fixed
    # seed. Existence + non-empty is the strongest universal check;
    # tightening to exact counts would require either pinning the
    # dbdatagen seed across the codebase or splitting this branch by
    # ``data_source``, neither of which is worth the complexity.
    for domain in ("customers", "transactions", "products", "stores"):
        _expect_nonempty(
            f"{uc_catalog_name}.{bronze_schema}.{domain}"
        )
        _expect_nonempty(
            f"{uc_catalog_name}.{silver_schema}.{domain}"
        )

    # 6. Selected quality engine — prove onboarding persisted the requested
    # immutable snapshot and that the runtime produced diagnostic columns.
    main_domains = {"customers", "transactions", "products", "stores"}
    quality_rows = (
        spark.table(
            f"{uc_catalog_name}.{uc_schema_name}.bronze_dataflowspec"
        )
        .select("targetDetails", "qualityConfig")
        .collect()
    )
    main_quality_rows = [
        row for row in quality_rows
        if row.targetDetails.get("table") in main_domains
    ]
    if len(main_quality_rows) != len(main_domains):
        failures.append(
            "bronze_dataflowspec: expected quality metadata for "
            f"{len(main_domains)} main feeds, got {len(main_quality_rows)}"
        )
    for row in main_quality_rows:
        table = row.targetDetails.get("table")
        raw_config = row.qualityConfig
        if quality_engine == "legacy":
            if raw_config:
                failures.append(
                    f"{table}: legacy mode unexpectedly persisted qualityConfig"
                )
            continue
        if not raw_config:
            failures.append(
                f"{table}: missing qualityConfig for {quality_engine}"
            )
            continue
        persisted = json.loads(raw_config)
        persisted_engine = persisted.get("engine")
        if persisted_engine != quality_engine:
            failures.append(
                f"{table}: qualityConfig engine={persisted_engine!r}, "
                f"expected {quality_engine!r}"
            )
        if quality_engine == "dqx":
            # DQX snapshots predating annotation always used split output.
            persisted_mode = persisted["engine_options"].get("output_mode", "quarantine")
            if persisted_mode != dqx_output_mode:
                failures.append(
                    f"{table}: qualityConfig output mode={persisted_mode!r}, "
                    f"expected {dqx_output_mode!r}"
                )

    if quality_engine in ("lakeflow", "dqx"):
        expected_diagnostics = (
            {"_errors"}
            if quality_engine == "lakeflow"
            else {"_errors", "_warnings"}
        )
        for domain in main_domains:
            table_fqn = f"{uc_catalog_name}.{bronze_schema}.{domain}"
            if not dqx_annotates:
                table_fqn += "_quarantine"
            actual_columns = set(spark.table(table_fqn).columns)
            missing_diagnostics = expected_diagnostics - actual_columns
            if missing_diagnostics:
                failures.append(
                    f"{table_fqn}: missing {quality_engine} diagnostic "
                    f"columns {sorted(missing_diagnostics)}"
                )
    # 7. Multi-source AUTO CDC (Stage 11) — every region seeds the
    # SAME shape: 3 INSERTs + 1 UPDATE + 1 DELETE = 5 raw bronze
    # rows. The silver target is SCD-1 with apply_as_deletes, so the
    # final live row count = (3 regions × 3 inserted) − (3 regions ×
    # 1 deleted) = 6. All counts come from hardcoded literals
    # (``msc_us_data`` / ``msc_eu_data`` / ``msc_apac_data``) and so
    # are deterministic regardless of the ``data_source`` widget.
    # Drift here means either the multi-source bronze fan-in or the
    # silver ``create_auto_cdc_flow`` fan-in is broken.
    for region in ("us", "eu", "apac"):
        _expect_exact(
            f"{uc_catalog_name}.{bronze_schema}"
            f".customers_{region}_cdc",
            5,
        )
    _expect_exact(
        f"{uc_catalog_name}.{silver_schema}.customers_regional",
        6,
    )

    # 8. Auto Loader inference/evolution (Stage 13) — deterministic
    # Phase 1 (3 rows) + Phase 2 (2 rows) yields exactly 5 rows. The
    # evolved column must be present on both Phase 2 rows, and the
    # incompatible hinted decimal must produce rescued data.
    inferred_smoke_fqn = (
        f"{uc_catalog_name}.{bronze_schema}.events_inferred"
    )
    _expect_exact(inferred_smoke_fqn, 5)
    try:
        inferred_smoke = spark.sql(f"""
            SELECT
                count_if(device_type IS NOT NULL)
                    AS evolved_column_rows,
                count_if(_rescued_data IS NOT NULL)
                    AS rescued_rows
            FROM {inferred_smoke_fqn}
        """).first()
        if inferred_smoke.evolved_column_rows != 2:
            failures.append(
                f"{inferred_smoke_fqn}: expected device_type on "
                "exactly 2 rows, got "
                f"{inferred_smoke.evolved_column_rows}"
            )
        if inferred_smoke.rescued_rows != 1:
            failures.append(
                f"{inferred_smoke_fqn}: expected exactly one "
                "non-null _rescued_data value, got "
                f"{inferred_smoke.rescued_rows}"
            )
        else:
            rescued_smoke_payload = spark.sql(f"""
                SELECT _rescued_data
                FROM {inferred_smoke_fqn}
                WHERE _rescued_data IS NOT NULL
            """).first()._rescued_data
            if "not-a-decimal" not in rescued_smoke_payload:
                failures.append(
                    f"{inferred_smoke_fqn}: rescued payload did not "
                    "preserve not-a-decimal"
                )
    except Exception as exc:
        failures.append(
            f"{inferred_smoke_fqn}: schema evolution validation "
            f"failed: {exc}"
        )

    if failures:
        raise AssertionError(
            "Demo final validation failed "
            f"({len(failures)} issue(s)):\n  - "
            + "\n  - ".join(failures)
        )
    print("Demo final validation passed: all expected tables present.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Cleanup (Optional)
# MAGIC
# MAGIC Drops per-run pipelines, runner notebooks, and schemas only when
# MAGIC the run's schema and pipeline ownership can be verified. Legacy,
# MAGIC incomplete, or mismatched pipeline records are left for manual
# MAGIC review along with the config volume. Gold is cleaned up only when
# MAGIC enabled and independently verified; its schema is dropped only
# MAGIC when empty. Controlled by the `cleanup` widget.
# MAGIC On failure, leave the notebook session attached, correct the reported
# MAGIC problem, and rerun this cell with `cleanup=true`. If the run failed
# MAGIC before the Gold helper cells ran, run the definition-only cells at the
# MAGIC start of Stages 13 and 14 first.
# MAGIC
# MAGIC Intentionally **does NOT drop the UC catalog** -- the catalog
# MAGIC is user-supplied (via the `uc_catalog_name` widget), is shared
# MAGIC across runs, and dropping it would clobber other concurrent
# MAGIC demos. If you want to drop the catalog too, do it manually:
# MAGIC `DROP CATALOG <name> CASCADE`.

# COMMAND ----------

def _cleanup_gold_resources(*, raise_on_error=False):
    """Return whether other cleanup may remove the config ownership record."""
    try:
        if not gold_enabled:
            # Keep the config volume if it has Gold ownership evidence.
            # Do not touch Gold's pipeline, schema, or workspace files.
            try:
                os.stat(gold_pipeline_id_file)
            except FileNotFoundError:
                return True
            raise RuntimeError("gold_enabled=false but Gold ownership evidence exists; enable Gold for the retry")

        record = _read_gold_record()
        if record is None:
            print("  Skipping Gold cleanup: no ownership record")
            return True

        pipeline = _owned_gold_pipeline(record)
        schema = _owned_gold_schema(record)
        owned_files = []
        if record["fallback_files"]:
            fallback_root = _gold_fallback_root(record)
            if record.get("fallback_root") != fallback_root:
                raise RuntimeError("Fallback Gold directory does not match the ownership record")
            for name, object_id in record["fallback_files"].items():
                path = f"{fallback_root}/{name}"
                try:
                    status = w.workspace.get_status(path)
                except NotFound:
                    continue
                if status.object_id != object_id:
                    raise RuntimeError(f"Fallback Gold model {path} no longer matches its saved ID")
                owned_files.append(path)

        outputs = {}
        saved_outputs = record.get("outputs", {})
        if schema is not None:
            # Drop the dependent view before its upstream customer_360.
            for model in ("high_value_customers", "customer_360", "product_performance", "store_performance"):
                outputs[model] = _verified_gold_output(
                    f"{_gold_schema_fqn()}.{model}", record.get("pipeline_id"), recorded_id=saved_outputs.get(model),
                )
        # If detaching the pipeline clears a view's pipeline metadata,
        # its previously verified immutable table ID remains evidence.
        verified_outputs = {**saved_outputs, **{name: table_id for name, table_id in outputs.items() if table_id}}
        if verified_outputs != saved_outputs:
            record["outputs"] = verified_outputs
            _write_gold_record(record)
        if pipeline is not None:
            try:
                # Do not let pipeline deletion cascade outside the four
                # expected model names, even if its libraries changed.
                w.pipelines.delete(pipeline_id=pipeline.pipeline_id, cascade=False)
            except NotFound:
                pass
            print(f"  Deleted owned Gold pipeline: {pipeline.pipeline_id}")
        if outputs and _owned_gold_schema(record) is not None:
            for model, table_id in outputs.items():
                _drop_gold_output(f"{_gold_schema_fqn()}.{model}", record.get("pipeline_id"), table_id)
            _drop_gold_materializations(_gold_schema_fqn(), record.get("pipeline_id"), tuple(verified_outputs))
        for path in owned_files:
            try:
                w.workspace.delete(path, recursive=False)
            except NotFound:
                continue
            print(f"  Deleted owned fallback Gold model: {path}")
        if _owned_gold_schema(record) is not None:
            # Do not force-drop: even a demo-created schema may now hold
            # tables created by something else.
            w.schemas.delete(_gold_schema_fqn(), force=False)
            print(f"  Dropped empty Gold schema: {_gold_schema_fqn()}")
        return True
    except Exception as exc:
        if raise_on_error:
            raise
        print(f"  Gold cleanup could not safely complete: {exc}")
        return False


def _cleanup_demo_resources():
    """Verify the run's schema IDs before cleaning up its resources."""
    print("=" * 78)
    print(
        f"Cleanup: dropping per-run resources for "
        f"{uc_catalog_name}.{uc_schema_name}"
    )
    print("=" * 78)

    incomplete = "Demo cleanup did not complete; preserving any remaining ownership records for review or retry"
    try:
        schema_ids = _read_demo_schema_record()
        if schema_ids is None:
            raise RuntimeError("no schema ownership record")
        # Missing output schemas are OK after partial cleanup, but a
        # missing or replaced config schema cannot anchor this run.
        for name in _non_gold_demo_schemas():
            schema = _verified_demo_schema(_demo_schema_fqn(name), schema_ids[name])
            if name == uc_schema_name and schema is None:
                raise RuntimeError("recorded config schema is missing")
        config_schema_id = schema_ids[uc_schema_name]
        if gold_enabled:
            _cleanup_standalone_gold(config_schema_id)
        else:
            # Do this before any deletion. The config schema holds both
            # recovery records and the standalone Gold inputs and outputs.
            try:
                os.stat(gold_pipeline_id_file)
            except FileNotFoundError:
                if _standalone_gold_recovery_record(config_schema_id) is not None:
                    raise RuntimeError("gold_enabled=false but standalone Gold ownership evidence exists; "
                                       "enable Gold for the retry")
            else:
                raise RuntimeError("gold_enabled=false but integrated Gold ownership evidence exists; "
                                   "enable Gold for the retry")
    except Exception as exc:
        raise RuntimeError(f"{incomplete}: {exc}") from exc

    failures = []
    for role in NON_GOLD_PIPELINE_FILES:
        try:
            _, record = _read_non_gold_pipeline_record(role, schema_ids[uc_schema_name])
            if record is None:
                continue
            pipeline = _owned_non_gold_pipeline(record)
            if pipeline is not None:
                try:
                    w.pipelines.delete(pipeline_id=pipeline.pipeline_id)
                except NotFound:
                    continue
                print(f"  Deleted owned {role} pipeline: {pipeline.pipeline_id}")
        except Exception as exc:
            failures.append(f"could not safely clean up the {role} pipeline: {exc}")

    if failures:
        raise RuntimeError(f"{incomplete}: " + "; ".join(failures))

    if gold_enabled:
        try:
            if not _cleanup_gold_resources(raise_on_error=True):
                raise RuntimeError("ownership verification did not complete")
        except Exception as exc:
            raise RuntimeError(f"{incomplete}: integrated Gold cleanup was blocked or failed: {exc}") from exc

    # Use durable receipts, not session variables or the old shared paths.
    for role in ("main", "snapshot"):
        try:
            _, nb_path, record = _read_demo_runner(role, config_schema_id)
            if record is not None and _owned_demo_runner(nb_path, record):
                w.workspace.delete(nb_path, recursive=False)
                print(f"  Deleted runner notebook: {nb_path}")
        except NotFound:
            pass
        except Exception as exc:
            failures.append(f"could not delete {role} runner notebook: {exc}")

    # Drop config last: its volume stores the ownership records, which
    # are needed to retry cleanup if anything prevents a schema drop.
    for name in (*_non_gold_demo_schemas()[1:], uc_schema_name):
        if name == uc_schema_name and failures:
            break
        fqn = _demo_schema_fqn(name)
        try:
            # The delete API uses the name, so verify the ID again at
            # the point of deletion, after pipeline/workspace cleanup.
            schema = _verified_demo_schema(fqn, schema_ids[name])
            if schema is not None:
                w.schemas.delete(fqn, force=True)
                print(f"  Dropped owned schema: {fqn}")
            elif name == uc_schema_name:
                raise RuntimeError("recorded config schema is missing")
        except Exception as exc:
            failures.append(f"could not drop schema {fqn}: {exc}")

    if failures:
        raise RuntimeError(f"{incomplete}: " + "; ".join(failures))
    print(
        f"Cleanup complete for run schema={uc_schema_name} "
        f"(catalog {uc_catalog_name} preserved)."
    )


if dbutils.widgets.get("cleanup").lower() == "true":
    gold_enabled = dbutils.widgets.get("gold_enabled").lower() == "true"
    _cleanup_demo_resources()
else:
    print(
        "Cleanup skipped (cleanup widget = false). "
        "Re-run with cleanup=true to drop per-run resources, "
        "or call _cleanup_demo_resources() manually."
    )
