"""Quality dependencies for remote jobs launched by the App."""

import os

from databricks.labs.sdp_meta import __about__

QUALITY_DEPENDENCY_ENV = "SDP_META_QUALITY_ENGINE_DEPENDENCY"


def configured_quality_dependency():
    """Return the administrator's override, or the running release's DQX extra.

    The extra supplies both the supported DQX range and pandas, and its pin
    matches the base package that the CLI installs by default.
    """
    return os.getenv(
        QUALITY_DEPENDENCY_ENV,
        f"databricks-labs-sdp-meta[dqx]=={__about__.__version__}",
    )
