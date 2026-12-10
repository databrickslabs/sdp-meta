"""Spark-free structural validation for quality-engine onboarding fields."""

from typing import Any, Iterable, List, Mapping, Optional, Sequence

from databricks.labs.sdp_meta.quality.fields import (
    DQX_ANNOTATE,
    DQX_MODES,
    DQX_QUARANTINE,
    quality_engine_field,
    quality_migration_field,
    quality_mode_field,
    quality_rules_path_field,
)
from databricks.labs.sdp_meta.quality.errors import InvalidQualityConfiguration


def _value(row: Mapping[str, Any], field: str):
    value = row.get(field)
    return value if value not in ("", None) else None


def _matching_value(
    row: Mapping[str, Any], prefix: str, env: Optional[str]
):
    if env is not None:
        return _value(row, f"{prefix}_{env}")
    return next(
        (
            value
            for key, value in row.items()
            if key.startswith(f"{prefix}_") and value not in ("", None)
        ),
        None,
    )


def _has_quarantine_option(value):
    # Spark may expand an empty properties object into a struct of null
    # fields when another row defines properties.
    if isinstance(value, Mapping):
        return any(item is not None for item in value.values())
    return bool(value)


def resolve_dqx_output_mode(row, layer, env, engine):
    """Resolve the onboarding default without changing old split files."""
    field = quality_mode_field(layer)
    mode = _value(row, field)
    if isinstance(mode, str):
        mode = mode.strip().lower()
    if engine != "dqx":
        if mode is not None:
            raise InvalidQualityConfiguration(f"{field} is supported only with DQX")
        return None

    has_target = (
        any(
            _has_quarantine_option(_value(row, f"{layer}_{suffix}"))
            for suffix in (
                "quarantine_table", "quarantine_table_properties",
                "quarantine_table_partitions", "quarantine_table_cluster_by",
                "quarantine_cluster_by", "quarantine_table_cluster_by_auto",
                "quarantine_table_comment", "quarantine_row_filter",
            )
        )
        or any(
            _matching_value(row, f"{layer}_{suffix}", env) is not None
            for suffix in (
                "database_quarantine", "catalog_quarantine", "quarantine_table_path",
            )
        )
    )
    if mode is None:
        return DQX_QUARANTINE if has_target else DQX_ANNOTATE
    if mode not in DQX_MODES:
        raise InvalidQualityConfiguration(f"{field} must be 'annotate' or 'quarantine'")
    if mode == DQX_ANNOTATE and has_target:
        raise InvalidQualityConfiguration(
            f"{field}='annotate' cannot configure a quarantine target"
        )
    return mode


def collect_quality_configuration_errors(
    rows: Iterable[Mapping[str, Any]],
    *,
    env: Optional[str],
    uc_enabled: bool,
    supported_engines: Optional[Sequence[str]] = None,
    layers: Optional[Sequence[str]] = None,
) -> List[str]:
    """Return all static quality configuration errors in onboarding rows."""
    errors = []
    supported = (
        {str(engine).lower() for engine in supported_engines}
        if supported_engines is not None
        else None
    )
    selected_layers = tuple(layers or ("bronze", "silver"))
    for index, row in enumerate(rows):
        if not isinstance(row, Mapping):
            continue
        flow_id = row.get("data_flow_id", index)
        prefix = f"Flow {flow_id}: "
        for layer in selected_layers:
            engine_field = quality_engine_field(layer)
            migration_field = quality_migration_field(layer)
            rules_prefix = quality_rules_path_field(layer, "").rstrip("_")
            legacy_prefix = f"{layer}_data_quality_expectations_json"
            configured_engine = _value(row, engine_field)
            engine = (
                str(configured_engine).lower()
                if configured_engine is not None
                else None
            )
            rules_path = _matching_value(row, rules_prefix, env)
            legacy_rules = _matching_value(row, legacy_prefix, env)
            migration = _value(row, migration_field)
            mode_valid = True
            try:
                mode = resolve_dqx_output_mode(row, layer, env, engine)
            except InvalidQualityConfiguration as err:
                errors.append(prefix + str(err))
                mode = None
                mode_valid = False

            if not engine:
                if rules_path or migration:
                    errors.append(
                        prefix
                        + f"{engine_field} is required when quality rules "
                        "or migration are configured"
                    )
                continue

            if supported is not None and engine not in supported:
                errors.append(
                    prefix
                    + f"{engine_field} must be one of "
                    f"{sorted(supported)}, got {configured_engine!r}"
                )
            if not rules_path:
                suffix = env if env is not None else "<env>"
                errors.append(
                    prefix
                    + f"{quality_rules_path_field(layer, suffix)} is "
                    f"required when {engine_field} is set"
                )
            if legacy_rules:
                errors.append(
                    prefix
                    + f"{engine_field} cannot combine with legacy "
                    "quality expectations"
                )
            if migration not in (None, "full_refresh"):
                errors.append(
                    prefix + f"{migration_field} must be 'full_refresh'"
                )

            unsupported = []
            if (
                layer == "bronze"
                and str(row.get("source_format", "")).lower() == "snapshot"
            ):
                errors.append(
                    prefix
                    + f"{engine_field} cannot be used with snapshot sources"
                )
            for field in (
                f"{layer}_cdc_apply_changes",
                f"{layer}_cdc_apply_changes_flows",
                f"{layer}_apply_changes_from_snapshot",
                f"{layer}_append_flows",
            ):
                if _value(row, field):
                    unsupported.append(field)
            if unsupported:
                errors.append(
                    prefix
                    + "quality engine does not support: "
                    + ", ".join(unsupported)
                )

            if not mode_valid:
                continue
            if mode == DQX_ANNOTATE:
                if migration is not None:
                    errors.append(
                        prefix + f"{migration_field} requires a quarantine output"
                    )
                continue

            suffix = env if env is not None else "<env>"
            required_targets = [
                f"{layer}_database_quarantine_{suffix}",
                f"{layer}_quarantine_table",
            ]
            missing_targets = []
            if not _matching_value(
                row, f"{layer}_database_quarantine", env
            ):
                missing_targets.append(required_targets[0])
            if not _value(row, required_targets[1]):
                missing_targets.append(required_targets[1])
            if not uc_enabled and not _matching_value(
                row, f"{layer}_quarantine_table_path", env
            ):
                missing_targets.append(
                    f"{layer}_quarantine_table_path_{suffix}"
                )
            if missing_targets:
                errors.append(
                    prefix
                    + "quality engine requires complete quarantine target "
                    "fields; missing: "
                    + ", ".join(missing_targets)
                )

            if layer == "silver":
                canonical = _value(
                    row, "silver_quarantine_table_cluster_by"
                )
                legacy_alias = _value(
                    row, "silver_quarantine_cluster_by"
                )
                if (
                    canonical
                    and legacy_alias
                    and canonical != legacy_alias
                ):
                    errors.append(
                        prefix
                        + "Conflicting silver_quarantine_table_cluster_by "
                        "and silver_quarantine_cluster_by values"
                    )
    return errors
