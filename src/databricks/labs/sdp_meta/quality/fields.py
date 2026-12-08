"""Shared onboarding and persisted-field names for quality engines."""

QUALITY_CONFIG_FIELD = "qualityConfig"
QUALITY_ENGINE_SUFFIX = "quality_engine"
QUALITY_RULES_PATH_SUFFIX = "quality_rules_path"
QUALITY_ENGINE_MIGRATION_SUFFIX = "quality_engine_migration"
DQX_ANNOTATE = "annotate"
DQX_QUARANTINE = "quarantine"
DQX_MODES = (DQX_ANNOTATE, DQX_QUARANTINE)
DQX_DIAGNOSTIC_COLUMNS = ("_errors", "_warnings", "_dq_info")

SUPPORTED_LAKEFLOW_GROUPS = (
    "expect",
    "expect_or_drop",
    "expect_or_fail",
    "expect_or_quarantine",
)

QUALITY_CONFIG_KEYS = (
    "engine",
    "spi_version",
    "plugin_package",
    "plugin_version",
    "engine_version",
    "diagnostic_schema_fingerprint",
    "rule_document",
    "normalized_rules",
    "rules_path",
    "content_hash",
    "validation_policy_version",
    "output_targets",
    "engine_options",
    "migration",
    "migration_fingerprint",
    "completed_migration_fingerprint",
)


def quality_engine_field(layer):
    return f"{layer}_{QUALITY_ENGINE_SUFFIX}"


def quality_rules_path_field(layer, env):
    return f"{layer}_{QUALITY_RULES_PATH_SUFFIX}_{env}"


def quality_migration_field(layer):
    return f"{layer}_{QUALITY_ENGINE_MIGRATION_SUFFIX}"


def quality_mode_field(layer):
    return f"{layer}_quality_mode"


def annotates_dqx(config):
    """Old snapshots without a mode retain their split output contract."""
    if not config or config.get("engine") != "dqx":
        return False
    options = config.get("engine_options", {})
    if not isinstance(options, dict):
        from databricks.labs.sdp_meta.quality.errors import InvalidQualityConfiguration

        raise InvalidQualityConfiguration("DQX qualityConfig.engine_options must be a JSON object")
    return options.get("output_mode") == DQX_ANNOTATE
