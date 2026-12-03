"""Scaffold a standalone native Lakeflow Spark Declarative Pipelines bundle."""

from __future__ import annotations

import re
import shutil
import sys
from pathlib import Path
from typing import Optional, TextIO, Union

import yaml

from databricks.labs.sdp_meta.identifiers import validate_uc_identifier

_MODELS_PATH = "gold/models"
_MAX_SCHEMA_LENGTH = 255
_README = """# {name}

This bundle runs a standalone, serverless Gold SQL pipeline. It does not create
or refresh its upstream tables.

1. Add native Lakeflow SQL files to `gold/models/`, for example definitions
   using `CREATE OR REFRESH MATERIALIZED VIEW`. Reference existing Unity Catalog
   inputs by their full `catalog.schema.table` names.
2. Verify that the pipeline run identity can read the upstream tables and write
   to its output namespace. By default, `dev` writes to `{catalog}.{schema}`
   and `prod` writes to `{catalog}.{prod_schema}`. To customize them, set
   `uc_catalog_name` and/or `gold_target_schema` under each target's `variables`
   in `databricks.yml`. Keep the two catalog/schema pairs distinct.
3. Run `databricks bundle validate --target dev` and then
   `databricks bundle deploy --target dev`.
4. Run `databricks bundle run --target dev pipelines` to refresh Gold after
   the upstream tables are ready.
"""


def _validate_names(name: str, catalog: str, schema: str) -> None:
    # Match the bundle template's path component rules (distinct from SQL names).
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,255}", name):
        raise ValueError("Bundle name must be 1–255 letters, digits, underscores or hyphens.")
    for kind, value in (("catalog", catalog), ("schema", schema)):
        validate_uc_identifier(value, kind=kind)
        # The shared identifier regex uses `$`, which accepts a final newline.
        if value.endswith("\n"):
            raise ValueError(f"{kind} must not contain a newline.")


def _production_schema(schema: str) -> str:
    suffix = "_prod"
    candidate = schema[:_MAX_SCHEMA_LENGTH - len(suffix)] + suffix
    if candidate.casefold() == schema.casefold():
        # A max-length schema can already end in _prod (UC ignores case).
        suffix = "_production"
        candidate = schema[:_MAX_SCHEMA_LENGTH - len(suffix)] + suffix
    return candidate


def _scaffold_files(name: str, catalog: str, schema: str) -> dict[str, str]:
    prod_schema = _production_schema(schema)
    bundle = {
        "bundle": {"name": name},
        "include": ["resources/*.yml"],
        "targets": {
            "dev": {"mode": "development", "default": True},
            "prod": {
                "mode": "production",
                "variables": {"gold_target_schema": prod_schema},
            },
        },
    }
    variables = {
        "variables": {
            "layer": {"description": "Scaffold marker; do not override.", "default": "gold"},
            "gold_enabled": {"description": "Scaffold marker; do not override.", "default": True},
            "uc_catalog_name": {
                "description": "Unity Catalog catalog where Gold writes its outputs.",
                "default": catalog,
            },
            "gold_target_schema": {
                "description": "Schema where Gold writes its outputs.",
                "default": schema,
            },
            "gold_models_path": {
                "description": "Bundle-relative path containing the Gold SQL models.",
                "default": _MODELS_PATH,
            },
        },
    }
    pipelines = {
        "resources": {
            "pipelines": {
                "gold": {
                    "name": "${bundle.name} - gold",
                    "catalog": "${var.uc_catalog_name}",
                    "schema": "${var.gold_target_schema}",
                    "serverless": True,
                    "root_path": "..",
                    "libraries": [{"glob": {"include": "../${var.gold_models_path}/**"}}],
                },
            },
            "jobs": {
                "pipelines": {
                    "name": "${bundle.name} - pipelines",
                    "tasks": [
                        {
                            "task_key": "gold",
                            "pipeline_task": {"pipeline_id": "${resources.pipelines.gold.id}"},
                        },
                    ],
                },
            },
        },
    }
    return {
        "databricks.yml": yaml.safe_dump(bundle, sort_keys=False),
        "resources/variables.yml": yaml.safe_dump(variables, sort_keys=False),
        "resources/sdp_meta_pipelines.yml": yaml.safe_dump(pipelines, sort_keys=False),
        "README.md": _README.format(name=name, catalog=catalog, schema=schema, prod_schema=prod_schema),
    }


def init_gold_bundle(
    output_dir: Union[str, Path],
    *,
    name: str,
    catalog: str,
    schema: str,
    output: Optional[TextIO] = None,
) -> int:
    """Create a Gold-only bundle locally; return 1 for invalid input or I/O errors."""
    error_output = output if output is not None else sys.stderr
    try:
        _validate_names(name, catalog, schema)
        parent = Path(output_dir).expanduser().resolve()
        parent.mkdir(parents=True, exist_ok=True)
        root = parent / name
        # Reserve the project directory without following existing symlinks.
        root.mkdir()
    except FileExistsError as exc:
        print(f"ERROR: Cannot scaffold Gold bundle; already exists: {exc.filename}", file=error_output)
        return 1
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        print(f"ERROR: Cannot scaffold Gold bundle: {exc}", file=error_output)
        return 1

    try:
        (root / "resources").mkdir()
        (root / _MODELS_PATH).mkdir(parents=True)
        for path, content in _scaffold_files(name, catalog, schema).items():
            with (root / path).open("x", encoding="utf-8") as handle:
                handle.write(content)
    except OSError as exc:
        shutil.rmtree(root, ignore_errors=True)
        print(f"ERROR: Cannot write Gold bundle at {root}: {exc}", file=error_output)
        return 1

    print(f"Gold bundle scaffolded at {root}. See README.md for next steps.", file=output)
    return 0
