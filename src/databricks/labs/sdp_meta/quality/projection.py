"""Silver projections over DQX-annotated Bronze data."""

import re

from databricks.labs.sdp_meta.quality.fields import DQX_DIAGNOSTIC_COLUMNS


_WILDCARD = re.compile(
    r"((?:(?:\w+|`[^`]+`)\s*\.\s*)*\*)\s*(?:EXCEPT\s*\(([^()]*)\))?",
    re.IGNORECASE,
)
_COLUMN = re.compile(r"(?:\w+|`[^`]+`)(?:\s*\.\s*(?:\w+|`[^`]+`))*")
_DIAGNOSTICS = frozenset(DQX_DIAGNOSTIC_COLUMNS)


def _parse_wildcard(expression):
    match = _WILDCARD.fullmatch((expression or "").strip())
    if not match:
        return None
    columns = [col.strip() for col in match[2].split(",")] if match[2] is not None else []
    if not all(_COLUMN.fullmatch(col) for col in columns):
        return None
    return match[1], columns


def _column_name(column):
    return column.removeprefix("`").removesuffix("`").casefold()


def wildcard_exclusions(expression):
    """Return exclusions for a simple wildcard, or None for other SQL."""
    parsed = _parse_wildcard(expression)
    if parsed is None:
        return None
    return {_column_name(col) for col in parsed[1]}


def select_silver_columns(df, expressions):
    """Apply SQL projections, tolerating absent DQX diagnostics in EXCEPT."""
    available = None
    rewritten = []
    for expression in expressions:
        parsed = _parse_wildcard(expression)
        if parsed is None or not parsed[1]:
            rewritten.append(expression)
            continue
        star, exclusions = parsed
        if not any(_column_name(col) in _DIAGNOSTICS for col in exclusions):
            rewritten.append(expression)
            continue
        if available is None:
            available = {column.casefold() for column in df.columns}
        kept = [
            col for col in exclusions
            if _column_name(col) not in _DIAGNOSTICS or _column_name(col) in available
        ]
        if len(expressions) == 1 and star == "*" and all(
            _column_name(col) in _DIAGNOSTICS for col in exclusions
        ):
            # Keep supporting the generated projection on Spark versions
            # that don't implement SQL star EXCEPT.
            return df.drop(*(col.strip("`") for col in kept)) if kept else df
        if len(kept) == len(exclusions):
            rewritten.append(expression)
        else:
            rewritten.append(f"{star} EXCEPT ({', '.join(kept)})" if kept else star)
    return df.selectExpr(*rewritten)
