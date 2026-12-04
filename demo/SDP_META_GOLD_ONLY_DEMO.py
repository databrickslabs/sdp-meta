# Databricks notebook source
# MAGIC %md
# MAGIC # From a YAML brief to a standalone Gold pipeline
# MAGIC
# MAGIC **Business question:** How many transactions did each customer make?
# MAGIC
# MAGIC Follow one model from an existing Unity Catalog input through a plain-English
# MAGIC brief, reviewed SQL, and a deployed Lakeflow Spark Declarative Pipeline.
# MAGIC SDP-META is used only for Gold: there are no Bronze or Silver pipelines,
# MAGIC onboarding jobs, or DataflowSpec tables here.
# MAGIC
# MAGIC The reviewed SQL is checked in for a reproducible walkthrough. In your
# MAGIC project, an agent can draft it from the brief, or you can write it yourself.

# COMMAND ----------

import re

dbutils.widgets.text("uc_catalog_name", "")
dbutils.widgets.text("uc_schema_name", "")
dbutils.widgets.text("whl_file_path", "")
dbutils.widgets.dropdown("cleanup", "false", ["false", "true"])
dbutils.widgets.dropdown("cleanup_only", "false", ["false", "true"])
wheel = dbutils.widgets.get("whl_file_path")
if not re.fullmatch(r"/Volumes/(?:[A-Za-z0-9_.-]+/){3,}[A-Za-z0-9_.+-]+\.whl", wheel):
    raise ValueError("Provide the Unity Catalog volume path to an SDP-META wheel.")

# COMMAND ----------

# MAGIC %pip install $wheel

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./_standalone_gold_helpers

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Inspect the input
# MAGIC
# MAGIC The demo seeds four transactions in a new Unity Catalog schema. Think of
# MAGIC this as a table already published by another team. The Gold bundle reads
# MAGIC it but does not manage or refresh it.

# COMMAND ----------

import json
import os  # noqa: F401 (used by the shared %run helpers)
from contextlib import contextmanager
from hashlib import sha256
from html import escape
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4  # noqa: F401 (UUID is used by the shared %run helpers)

import yaml  # noqa: F401 (used by the shared %run helpers)
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.workspace import ExportFormat, ImportFormat

from databricks.labs.sdp_meta.identifiers import validate_uc_identifier

w = WorkspaceClient()
uc_catalog_name = dbutils.widgets.get("uc_catalog_name")
uc_schema_name = dbutils.widgets.get("uc_schema_name")
for label, value in (("catalog", uc_catalog_name), ("schema", uc_schema_name)):
    validate_uc_identifier(value, kind=label)
    if value.endswith("\n"):
        raise ValueError(f"{label} must not contain a newline.")

namespace = f"{uc_catalog_name}.{uc_schema_name}"
input_table = f"{namespace}.standalone_gold_transactions"
output_table = f"{namespace}.customer_sales"
principal = w.current_user.me()
if not all(isinstance(value, str) and value for value in (principal.id, principal.user_name)):
    raise RuntimeError("Cannot determine the Gold-only deployment identity.")
# Keep the evidence outside the schema and the CLI state so neither a partial
# destroy nor a successful schema deletion can erase it before cleanup finishes.
evidence_dir = f"/Users/{principal.user_name}/sdp_meta_gold_recovery"
evidence = f"{evidence_dir}/{sha256(namespace.casefold().encode()).hexdigest()}.json"


def _read_gold_only_evidence(path):
    try:
        # Workspace Files are imported with RAW but exported with AUTO.
        with w.workspace.download(path, format=ExportFormat.AUTO) as fh:
            data = json.load(fh)
    except NotFound:
        return None
    if not isinstance(data, dict):
        raise RuntimeError(f"Invalid Gold-only recovery evidence at {path}")
    return data


def _write_gold_only_evidence(path, data):
    w.workspace.upload(path, json.dumps(data).encode(), format=ImportFormat.RAW, overwrite=False)


def _gold_only_schema(schema_id):
    try:
        schema = w.schemas.get(namespace)
    except NotFound:
        return None
    if schema.schema_id != schema_id:
        raise RuntimeError(f"Refusing to clean up changed schema: {namespace}")
    return schema


def _gold_only_deploy_marker(record):
    return f"{evidence}.{record['owner']}.deploy.json"


def _cleanup_gold_only(*, cli=None, bundle=None):
    record = _read_gold_only_evidence(evidence)
    if not isinstance(record, dict):
        raise RuntimeError(f"No verified Gold-only ownership record for {namespace} at {evidence}")
    schema_id = record.get("schema_id")
    _verify_standalone_gold_record(record, namespace, schema_id)  # noqa: F821
    _gold_only_schema(schema_id)
    deployment = _gold_only_deploy_marker(record)
    receipt_path = f"{evidence}.{record['owner']}.cleanup.json"
    marker = _read_gold_only_evidence(deployment)
    receipt = _read_gold_only_evidence(receipt_path)
    if marker is None and receipt is not None:
        raise RuntimeError("Gold-only cleanup receipt exists without a deploy marker")
    if marker is not None:
        if marker != {"owner": record["owner"]}:
            raise RuntimeError("Invalid Gold-only deploy marker")

        def destroy(cli, bundle):
            _destroy_standalone_gold_bundle(  # noqa: F821
                record, cli, bundle, receipt=receipt,
                save_receipt=lambda data: _write_gold_only_evidence(receipt_path, data),
                verify_schema=lambda: _gold_only_schema(schema_id),
            )

        if bundle is not None and cli is not None:
            destroy(cli, bundle)
        else:
            with TemporaryDirectory() as temp_dir:
                root = Path(temp_dir)
                retry_bundle = _prepare_standalone_gold_bundle(root, record, show_files=False)  # noqa: F821
                destroy(_install_standalone_gold_cli(root), retry_bundle)  # noqa: F821

    if _gold_only_schema(schema_id) is not None:
        if _verify_standalone_gold_input(input_table, record["owner"]) is not None:  # noqa: F821
            try:
                w.tables.delete(input_table)
            except NotFound:
                pass
        if _gold_only_schema(schema_id) is not None:
            # Unrelated objects that appeared in this namespace must survive.
            w.schemas.delete(namespace, force=False)
    for path in (receipt_path, deployment, evidence):
        try:
            w.workspace.delete(path)
        except NotFound:
            pass
    print(f"Removed the demo bundle and schema {namespace}.")


@contextmanager
def _gold_only_stage(*, cli=None, bundle=None, artifacts=None):
    try:
        yield
    except BaseException as run_error:
        try:
            if isinstance(run_error, Exception) and dbutils.widgets.get("cleanup") == "true":
                try:
                    _cleanup_gold_only(cli=cli, bundle=bundle)
                except Exception as cleanup_error:
                    raise RuntimeError(
                        f"Gold-only cleanup failed for {namespace}: {cleanup_error}. "
                        "Retry with cleanup_only=true using the same parameters and identity."
                    ) from run_error
        finally:
            # Keep the bundle available during remote teardown, but always
            # release driver-local artifacts if this cell aborts the run.
            if artifacts is not None:
                artifacts.cleanup()
        raise


def _request_gold_only_cleanup(*, cli=None, bundle=None):
    try:
        _cleanup_gold_only(cli=cli, bundle=bundle)
    except Exception as error:
        raise RuntimeError(
            f"Gold-only cleanup failed for {namespace}: {error}. "
            "Retry with cleanup_only=true using the same parameters and identity."
        ) from error


def _create_gold_only_run():
    if _read_gold_only_evidence(evidence) is not None:
        raise RuntimeError(f"Gold-only recovery record already exists for {namespace}; use cleanup_only=true.")
    w.workspace.mkdirs(evidence_dir)
    # Strict create: never write ownership evidence for an existing schema.
    schema = w.schemas.create(name=uc_schema_name, catalog_name=uc_catalog_name)
    record = {
        "workspace": w.config.host.rstrip("/"),
        "schema": namespace,
        "schema_id": schema.schema_id,
        "owner": str(uuid4()),
        "principal_id": principal.id,
        "principal_name": principal.user_name,
    }
    if not _is_demo_uuid(schema.schema_id):  # noqa: F821
        raise RuntimeError(f"No valid schema ID returned for {namespace}; no fixture or bundle was created.")
    try:
        _write_gold_only_evidence(evidence, record)
    except Exception as setup_error:
        # No fixture or remote bundle could have been created yet.
        try:
            if _gold_only_schema(schema.schema_id) is not None:
                w.schemas.delete(namespace, force=False)
        except Exception as rollback_error:
            raise RuntimeError(f"Could not roll back Gold-only schema {namespace}: {rollback_error}") from setup_error
        raise
    return record


if dbutils.widgets.get("cleanup_only") == "true":
    _request_gold_only_cleanup()
    dbutils.notebook.exit(f"Removed the demo bundle and schema {namespace}.")

record = _create_gold_only_run()
with _gold_only_stage():
    _verify_standalone_gold_input(input_table, record["owner"])  # noqa: F821
    _seed_standalone_gold(input_table, owner=record["owner"])  # noqa: F821
    _verify_standalone_gold_input(input_table, record["owner"])  # noqa: F821
    print(f"Input table: {input_table}")
    display(spark.table(input_table).orderBy("transaction_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Describe the model in YAML
# MAGIC
# MAGIC The brief names the input table, the output (`customer_sales`), and the
# MAGIC grain (one row per `customer_id`). The logic is written in plain English.
# MAGIC This is what you give the Gold builder skill to draft the model; the
# MAGIC pipeline itself runs SQL, not the YAML or an agent.

# COMMAND ----------


def show_artifact(path):
    content = (bundle / path).read_text(encoding="utf-8")
    displayHTML(f"<h4>{escape(path)}</h4><pre>{escape(content)}</pre>")


with _gold_only_stage():
    artifacts = TemporaryDirectory()
with _gold_only_stage(artifacts=artifacts):
    root = Path(artifacts.name)
    bundle = _prepare_standalone_gold_bundle(root, record, show_files=False)  # noqa: F821
    show_artifact("gold/specs/customer_sales.yml")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Review the SQL and the bundle
# MAGIC
# MAGIC The SQL groups the input by customer and counts transactions. Review and
# MAGIC commit this file as you would any other model. The generated bundle
# MAGIC declares a serverless pipeline and a job that refreshes it. Both bundle
# MAGIC targets passed SDP-META's local checks; only `dev` is deployed here.

# COMMAND ----------

with _gold_only_stage(artifacts=artifacts):
    show_artifact("gold/models/customer_sales.sql")
    show_artifact("resources/sdp_meta_pipelines.yml")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Deploy and refresh Gold
# MAGIC
# MAGIC The Databricks CLI validates and deploys the generated bundle, then runs
# MAGIC its `pipelines` job and waits for completion. At this point the model is
# MAGIC ordinary Lakeflow SQL; there is no special runtime for the YAML brief.

# COMMAND ----------

with _gold_only_stage(bundle=bundle, artifacts=artifacts):
    cli = _install_standalone_gold_cli(root)  # noqa: F821
with _gold_only_stage(cli=cli, bundle=bundle, artifacts=artifacts):
    for action, options in (("validate", ()), ("deploy", ("--auto-approve",)), ("run", ("pipelines",))):
        if action == "deploy":
            _write_gold_only_evidence(_gold_only_deploy_marker(record), {"owner": record["owner"]})
        print(f"Running: databricks bundle {action} --target dev {' '.join(options)}")
        _standalone_gold_bundle_command(cli, bundle, action, *options)  # noqa: F821
        print(f"Completed: {action}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verify the published result
# MAGIC
# MAGIC Four input transactions should produce three Gold rows:
# MAGIC `C001 → 2`, `C002 → 1`, `C003 → 1`. The notebook fails if any row is
# MAGIC missing, extra, or wrong. The table below comes directly from the
# MAGIC published materialized view.

# COMMAND ----------

with _gold_only_stage(cli=cli, bundle=bundle, artifacts=artifacts):
    print(f"Gold materialized view: {output_table}")
    _verify_standalone_gold(output_table)  # noqa: F821
    view = w.tables.get(output_table)
    pipeline_id = (view.properties or {}).get("pipelines.pipelineId")
    if pipeline_id:
        print(f"Lakeflow pipeline: {w.config.host.rstrip('/')}/#joblist/pipelines/{pipeline_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Try it with your own inputs
# MAGIC
# MAGIC Start with `databricks labs sdp-meta bundle-init-gold`, then use `gold-init`
# MAGIC to scaffold the YAML brief. Supply reviewed SQL, run `gold-validate`,
# MAGIC and deploy and run the bundle. You can point the brief at any existing
# MAGIC Unity Catalog table the pipeline can read.
# MAGIC
# MAGIC The default run leaves the view and pipeline available for inspection.
# MAGIC With `cleanup=true`, the notebook removes its bundle and schema,
# MAGIC including after a failed deploy, refresh, or verification when safe.
# MAGIC If cleanup cannot finish, rerun with `cleanup_only=true`, the original
# MAGIC catalog, schema and wheel, and the same workspace identity.

# COMMAND ----------

with artifacts:
    if dbutils.widgets.get("cleanup") == "true":
        _request_gold_only_cleanup(cli=cli, bundle=bundle)
    else:
        print(f"Kept {output_table} and its pipeline for inspection.")
