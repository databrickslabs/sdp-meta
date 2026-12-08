"""Silver projections over DQX-annotated Bronze data."""

import re

from databricks.labs.sdp_meta.quality.fields import DQX_DIAGNOSTIC_COLUMNS


_WILDCARD = re.compile(
    r"(?:(?:\w+|`[^`]+`)\s*\.\s*)*\*\s*(?:EXCEPT\s*\(([^()]*)\))?",
    re.IGNORECASE,
)
_COLUMN = re.compile(r"(?:\w+|`[^`]+`)(?:\s*\.\s*(?:\w+|`[^`]+`))*")


def wildcard_exclusions(expression):
    """Return exclusions for a simple wildcard, or None for other SQL."""
    match = _WILDCARD.fullmatch((expression or "").strip())
    if not match:
        return None
    if match[1] is None:
        return set()
    columns = [col.strip() for col in match[1].split(",")]
    if not all(_COLUMN.fullmatch(col) for col in columns):
        return None
    return {col.strip("`").casefold() for col in columns}


def select_silver_columns(df, expressions):
    """Keep normal SQL behavior except for a diagnostics-only star exclusion.

    DQX can omit _dq_info. Spark SQL EXCEPT requires every excluded name
    to exist, so use DataFrame.drop for this projection in every runtime.
    """
    if len(expressions) == 1 and (expressions[0] or "").lstrip().startswith("*"):
        exclusions = wildcard_exclusions(expressions[0])
        if exclusions and exclusions <= set(DQX_DIAGNOSTIC_COLUMNS):
            return df.drop(*sorted(exclusions))
    return df.selectExpr(*expressions)
