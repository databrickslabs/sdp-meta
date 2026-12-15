"""Resolve the remote quality dependency for the DataflowSpecs being deployed."""

import json
import logging
import os
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import (
    ExecuteStatementRequestOnWaitTimeout,
    StatementParameterListItem,
)
from databricks.labs.sdp_meta.quality.registry import (
    dependency_installs_supported_dqx,
    deployable_quality_engines,
)
from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name

from _config import _get_warehouse_id

from .quality_dependencies import QUALITY_DEPENDENCY_ENV, configured_quality_dependency

logger = logging.getLogger(__name__)


def _read_engines(client, warehouse_id, catalog, schema, table, group):
    # Rank before extracting qualityConfig, just as the Spark pipeline selects
    # one latest row per flow. Serializing the row also supports older tables
    # that have no qualityConfig column and therefore use built-in Lakeflow.
    result = client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=f"""
            WITH ranked AS (
                SELECT *,
                       row_number() OVER (
                           PARTITION BY dataFlowGroup, dataFlowId ORDER BY version DESC
                       ) AS app_quality_row_num
                FROM `{catalog}`.`{schema}`.`{table}`
                WHERE dataFlowGroup = :flow_group
            )
            SELECT DISTINCT lower(get_json_object(
                get_json_object(to_json(struct(ranked.*)), '$.qualityConfig'), '$.engine'
            )) AS engine
            FROM ranked
            WHERE app_quality_row_num = 1
        """,
        parameters=[StatementParameterListItem(name="flow_group", value=group, type="STRING")],
        wait_timeout="20s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
    )
    if result.status.state.value != "SUCCEEDED" or (
        result.manifest is None or result.manifest.truncated
    ):
        raise RuntimeError("DataflowSpec engine query did not complete")
    rows = result.result.data_array if result.result else None
    if rows is None:
        return set()
    if not isinstance(rows, (list, tuple)):
        raise RuntimeError("DataflowSpec engine query returned invalid data_array")
    engines = set()
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != 1:
            raise RuntimeError("DataflowSpec engine query returned a malformed row")
        engine = row[0]
        if engine is None:
            continue  # Older specs do not have a quality engine in their metadata.
        if not isinstance(engine, str) or not engine.strip():
            raise RuntimeError("DataflowSpec engine query returned an invalid engine value")
        if engine != "lakeflow":
            engines.add(engine)
    return engines


def _read_onboarding_details(cwd):
    try:
        details = json.loads((Path(cwd) / "onboarding_job_details.json").read_text())
    except (OSError, ValueError):
        return {}
    return details if isinstance(details, dict) else {}


def _reusable_dependency(dependency):
    if not isinstance(dependency, str) or not dependency:
        return None
    try:
        requirement = Requirement(dependency)
    except InvalidRequirement:
        return dependency  # A wheel path can also be an explicit dependency.
    if (
        canonicalize_name(requirement.name) == "databricks-labs-sdp-meta"
        and "dqx" in requirement.extras
        and not dependency_installs_supported_dqx(dependency)
    ):
        # Older App versions saved the hardcoded pin even for non-DQX jobs.
        return None
    return dependency


def _matches_onboarding_target(details, catalog, schema, specs):
    """Only reuse local onboarding metadata for the matching spec target."""
    if details.get("uc_catalog_name") != catalog or details.get(
        "sdp_meta_schema", details.get("dlt_meta_schema")
    ) != schema:
        return False
    return all(
        details.get(f"{layer}_dataflowspec_table") == table
        for layer, table, _ in specs
    )


def _pending_dependencies(details, catalog, schema, specs):
    """Collect matching migrations whose newly onboarded rows may not yet be visible."""
    scope = details.get("quality_migration_scope")
    if not isinstance(scope, dict):
        return {}
    pending = {}
    for layer, table, group in specs:
        target = scope.get(layer)
        if not (
            isinstance(target, dict)
            and target.get("uc_enabled")
            and (catalog, schema, table) == (
                target.get("uc_catalog_name"), target.get("sdp_meta_schema"),
                target.get("dataflowspec_table"),
            )
            and group in (target.get("groups") or ())
        ):
            continue
        spec = (layer, table, group)
        onboarding = target.get("onboarding")
        if isinstance(onboarding, dict) and "quality_engine_dependency" in onboarding:
            dep = onboarding["quality_engine_dependency"]
        elif _matches_onboarding_target(details, catalog, schema, [spec]):
            dep = details.get("quality_engine_dependency")
        else:
            continue
        usable = _reusable_dependency(dep)
        if not dep or usable:
            pending[spec] = usable
    return pending


def resolve_deploy_quality_dependency(cwd, catalog, schema, specs):
    """Inspect the selected specs, falling back when metadata is incomplete."""
    if not specs:
        return None
    details = _read_onboarding_details(cwd)
    persisted = (
        _reusable_dependency(details.get("quality_engine_dependency"))
        if _matches_onboarding_target(details, catalog, schema, specs)
        else None
    )
    pending = _pending_dependencies(details, catalog, schema, specs)
    pending_dependencies = {dep for dep in pending.values() if dep}
    specs_to_read = [spec for spec in specs if spec not in pending]
    engines = set()
    warehouse_id = _get_warehouse_id()
    metadata_complete = not specs_to_read
    if warehouse_id and specs_to_read:
        try:
            client = WorkspaceClient()
        except Exception:
            logger.warning("Could not initialize the App warehouse client", exc_info=True)
        else:
            metadata_complete = True
            for _, table, group in specs_to_read:
                try:
                    engines.update(
                        _read_engines(client, warehouse_id, catalog, schema, table, group)
                    )
                except Exception:
                    metadata_complete = False
                    logger.warning(
                        "Could not inspect deployment quality engines for %s.%s.%s. "
                        "Check the App warehouse and DataflowSpec read permissions.",
                        catalog, schema, table, exc_info=True,
                    )

    if metadata_complete and not engines and not pending_dependencies:
        # A saved dependency is a fallback for unreadable metadata, not
        # evidence that a confirmed Lakeflow-only selection needs it.
        return None

    explicit = os.getenv(QUALITY_DEPENDENCY_ENV)
    if len(pending_dependencies) > 1 and explicit is None:
        raise ValueError(
            "The selected migrations have different quality dependencies. "
            f"Set {QUALITY_DEPENDENCY_ENV} to a compatible requirement or deploy separately."
        )
    pending_dependency = next(iter(pending_dependencies), None)
    if not engines:
        if explicit is not None:
            return explicit or None
        # An unreadable selection may contain existing DQX specs. Preserve
        # their runtime unless the operator or scoped onboarding chose one.
        return pending_dependency or persisted or configured_quality_dependency()

    if explicit is not None or pending_dependency:
        candidates = (explicit if explicit is not None else pending_dependency,)
    else:
        candidates = (persisted, configured_quality_dependency())
    for dependency in candidates:
        if dependency and engines.issubset(deployable_quality_engines(dependency)):
            return dependency

    raise ValueError(
        f"No compatible remote dependency is configured for quality engine(s): "
        f"{', '.join(sorted(engines))}. Set {QUALITY_DEPENDENCY_ENV} "
        "to a compatible requirement before deploying."
    )
