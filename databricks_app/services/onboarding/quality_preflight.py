"""Static quality-engine checks shared by App preview and submission."""

from databricks.labs.sdp_meta.quality.fields import quality_engine_field
from databricks.labs.sdp_meta.quality.onboarding_preflight import (
    collect_quality_configuration_errors,
)
from databricks.labs.sdp_meta.quality.registry import (
    deployable_quality_engines,
)

from services.quality_dependencies import configured_quality_dependency

from .path_resolver import _OnboardingFileError


def _verify_quality_configuration(parsed, env, uc_enabled=True, *, layer_choice=None):
    """Validate the selected layers and return the remote dependency if needed."""
    if not isinstance(parsed, list):
        return None
    layers = {"0": ("bronze",), "2": ("silver",)}.get(
        layer_choice, ("bronze", "silver")
    )
    dependency = configured_quality_dependency()
    supported_engines = deployable_quality_engines(dependency)
    errors = []
    uses_external_engine = False
    for layer in layers:
        rows = [row for row in parsed if isinstance(row, dict)]
        if layer_choice is not None:
            # Match the runtime's layer-specific row selection. In particular,
            # a silver fanout may reference a bronze target without producing it.
            # The combined selection still runs a separate pass for each layer.
            rows = [
                row for row in rows
                if row.get(f"{layer}_database_{env}")
                and (layer != "bronze" or row.get("source_details"))
            ]
        errors.extend(collect_quality_configuration_errors(
            rows,
            env=env,
            uc_enabled=uc_enabled,
            supported_engines=supported_engines,
            layers=(layer,),
        ))
        uses_external_engine |= any(
            str(row.get(quality_engine_field(layer)) or "").lower()
            not in ("", "lakeflow")
            for row in rows
        )
    if errors:
        raise _OnboardingFileError(
            "Invalid quality-engine configuration:\n- "
            + "\n- ".join(errors)
        )
    return dependency if uses_external_engine else None
