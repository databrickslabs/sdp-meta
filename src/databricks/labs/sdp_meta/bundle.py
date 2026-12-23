"""CLI helpers that expose sdp-meta as a Declarative Automation Bundle.

The entry points consumed by the `databricks labs sdp-meta bundle-*`
commands are module-level functions:

- :func:`bundle_init` — scaffold a new bundle from the packaged template.
- :func:`bundle_prepare_wheel` — build and upload the local sdp-meta wheel
  to a UC volume for use as the bundle's ``sdp_meta_dependency``.
- :func:`bundle_validate` — run ``databricks bundle validate`` plus
  sdp-meta-specific sanity checks on a rendered bundle.
- :func:`bundle_add_flow` — append validated flows to onboarding config.
- :func:`bundle_add_pipeline` — add an independent pipeline topology and
  wire it into the bundle's pipelines job.

Only operations that need Databricks bundle functionality shell out to the
Databricks CLI; local mutation commands edit the rendered YAML/JSON directly.
Everything else is deliberately thin so behavior is easy to audit and mock.
"""

from __future__ import annotations

import csv
import copy
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, TextIO, Tuple

import yaml

from databricks.labs.sdp_meta.identifiers import (
    SUPPORTED_SOURCE_FORMATS,
    prompt_uc_identifier,
    validate_source_format,
    validate_uc_identifier,
)
from databricks.labs.sdp_meta.kafka_subscription import (
    EVENTHUB_NAME,
    SUBSCRIPTION_OPTIONS,
    kafka_subscription_errors,
    resolve_kafka_subscription,
)
from databricks.labs.sdp_meta.quality.fields import quality_rules_path_field
from databricks.labs.sdp_meta.quality.onboarding_preflight import (
    collect_quality_configuration_errors,
)
from databricks.labs.sdp_meta.quality.registry import (
    available_quality_engines,
)

logger = logging.getLogger("databricks.labs.sdp_meta")


TEMPLATE_DIR = Path(__file__).parent / "templates" / "dab"


def _template_path() -> Path:
    """Return the absolute path to the packaged bundle template.

    Raises FileNotFoundError with a helpful message if the template is missing
    (e.g. a bad install that stripped non-``.py`` files from the wheel).
    """
    if not TEMPLATE_DIR.is_dir():
        raise FileNotFoundError(
            f"sdp-meta bundle template not found at {TEMPLATE_DIR}. "
            "Reinstall the package (e.g. `pip install --force-reinstall "
            "databricks-labs-sdp-meta`) and try again."
        )
    schema = TEMPLATE_DIR / "databricks_template_schema.json"
    if not schema.is_file():
        raise FileNotFoundError(
            f"sdp-meta bundle template at {TEMPLATE_DIR} is missing "
            "databricks_template_schema.json."
        )
    return TEMPLATE_DIR


def _resolve_databricks_cli() -> str:
    """Return the path to the `databricks` CLI or raise with a usable hint."""
    path = shutil.which("databricks")
    if not path:
        raise RuntimeError(
            "Could not find the `databricks` CLI on PATH. Install it first: "
            "https://docs.databricks.com/en/dev-tools/cli/tutorial.html"
        )
    return path


def _run(
    cmd: List[str],
    *,
    cwd: Optional[Path] = None,
    check: bool = True,
    capture_output: bool = False,
) -> subprocess.CompletedProcess:
    """Thin wrapper around subprocess.run that logs the command."""
    logger.info("$ %s", " ".join(cmd))
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        check=check,
        stdout=subprocess.PIPE if capture_output else None,
        stderr=subprocess.STDOUT if capture_output else None,
        text=capture_output,
    )


def _write_process_output(
    result: subprocess.CompletedProcess, output: Optional[TextIO]
) -> None:
    """Forward captured subprocess output to a non-protocol stream."""
    if output is not None and result.stdout:
        print(result.stdout, file=output, end="")


# ---------------------------------------------------------------------------
# bundle init
# ---------------------------------------------------------------------------

@dataclass
class BundleInitCommand:
    """Parameters for `databricks labs sdp-meta bundle init`."""

    output_dir: str = "."
    config_file: Optional[str] = None
    profile: Optional[str] = None


def _discover_bundle_dir(output_dir: Path, config_file: Optional[str]) -> Optional[Path]:
    """Locate the folder ``databricks bundle init`` actually created.

    ``--output-dir`` is the *parent*; the template creates its project folder
    (named after the ``bundle_name`` answer) inside it, so the real bundle
    lives at ``output_dir / <bundle_name>``. The template's own success
    message prints ``cd <bundle_name>`` with no knowledge of ``--output-dir``,
    which is misleading whenever the two differ. Recover the true path so the
    wrapper can print an accurate ``cd``.

    Prefers the ``bundle_name`` recorded in the non-interactive config file
    (quickstart always writes one); falls back to the newest immediate
    subdirectory that contains a ``databricks.yml``.
    """
    if config_file:
        try:
            data = json.loads(Path(config_file).read_text())
            name = (data or {}).get("bundle_name")
            if name:
                candidate = output_dir / name
                if (candidate / "databricks.yml").is_file():
                    return candidate
        except (OSError, ValueError):
            pass
    try:
        candidates = [
            p for p in output_dir.iterdir()
            if p.is_dir() and (p / "databricks.yml").is_file()
        ]
    except OSError:
        return None
    if candidates:
        return max(candidates, key=lambda p: p.stat().st_mtime)
    return None


def _stamp_sdp_meta_version(bundle_dir: Path) -> None:
    """Replace the ``sdp_meta_version`` default in a scaffolded bundle.

    The template ships ``sdp_meta_version`` defaulting to the ``"true"``
    sentinel so a raw ``databricks bundle init`` still produces a discoverable
    (non-empty) ``sdp_meta`` pipeline tag. When the scaffold goes through the
    sdp-meta CLI we know the installed version, so stamp it in — that makes the
    bundle-deployed pipelines carry ``sdp_meta=<version>``, matching what
    ``sdp-meta deploy`` writes and letting the SDP-META App show the version.

    Best-effort: if the file or the sentinel default is missing (e.g. the
    template was customised), leave the scaffold untouched.
    """
    from databricks.labs.sdp_meta.__about__ import __version__

    variables_yml = bundle_dir / "resources" / "variables.yml"
    if not variables_yml.is_file():
        return
    text = variables_yml.read_text()
    # Anchor on the ``sdp_meta_version:`` key and rewrite the first ``default:``
    # that follows it (its own), stopping before the next 2-space top-level key.
    patched, count = re.subn(
        r'(^  sdp_meta_version:\n(?:.*\n)*?    default: )"true"',
        rf'\g<1>"{__version__}"',
        text,
        count=1,
        flags=re.MULTILINE,
    )
    if count:
        variables_yml.write_text(patched)


def bundle_init(cmd: BundleInitCommand, *, output: Optional[TextIO] = None) -> int:
    """Scaffold a new sdp-meta DAB from the packaged template.

    Delegates to ``databricks bundle init <template> --output-dir ...``.
    If ``config_file`` is provided, the template's prompts are pre-answered
    from that JSON file (used by tests and by non-interactive callers).
    """
    template_dir = _template_path()
    databricks_cli = _resolve_databricks_cli()

    output_dir = Path(cmd.output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    argv = [databricks_cli, "bundle", "init", str(template_dir), "--output-dir", str(output_dir)]
    if cmd.config_file:
        argv.extend(["--config-file", str(Path(cmd.config_file).resolve())])
    if cmd.profile:
        argv.extend(["--profile", cmd.profile])

    result = _run(argv, check=False, capture_output=output is not None)
    _write_process_output(result, output)
    if result.returncode != 0:
        logger.error("databricks bundle init failed with exit code %s", result.returncode)
        return result.returncode

    bundle_dir = _discover_bundle_dir(output_dir, cmd.config_file)
    if bundle_dir is not None:
        # Stamp the installed sdp-meta version into resources/variables.yml so
        # bundle-deployed pipelines carry sdp_meta=<version> (App discovery +
        # version display), matching `sdp-meta deploy`.
        _stamp_sdp_meta_version(bundle_dir)
        # Authoritative, output-dir-aware message. Note the template also
        # prints its own `cd <bundle_name>` hint above; that hint ignores
        # --output-dir, so this line is the one to trust.
        print(
            f"\nBundle scaffolded at {bundle_dir}.\n"
            "Next:\n"
            f"  cd {bundle_dir}\n"
            "  # edit conf/onboarding.* with your real sources, then:\n"
            "  databricks bundle deploy --target dev",
            file=output,
        )
    else:
        print(
            "\nBundle scaffolded under "
            f"{output_dir}. Next: edit conf/onboarding.* with your real sources, "
            "then `databricks bundle deploy --target dev`.",
            file=output,
        )
    return 0


# ---------------------------------------------------------------------------
# bundle prepare-wheel
# ---------------------------------------------------------------------------

@dataclass
class BundlePrepareWheelCommand:
    """Parameters for `databricks labs sdp-meta bundle prepare-wheel`."""

    uc_catalog: str
    uc_schema: str
    uc_volume: str
    profile: Optional[str] = None
    # Forwarded to `pip wheel` as `--index-url`. Use this to point at a private
    # pip mirror (e.g. https://pypi.internal.example.com/simple) when the
    # build host can't reach pypi.org. If unset, falls back to the PIP_INDEX_URL
    # environment variable; if that is also unset, pip uses its default index.
    pip_index_url: Optional[str] = None
    # Forwarded to `pip wheel` as one or more `--extra-index-url` flags. Useful
    # when the primary index is internal but a few packages still come from
    # pypi.org. Falls back to PIP_EXTRA_INDEX_URL when unset.
    pip_extra_index_urls: Optional[List[str]] = None
    # When True (the default) the schema and volume are auto-created if they
    # don't already exist under the (existing) catalog. Catalogs are never
    # auto-created since that almost always requires metastore-admin perms.
    # Set False if your principal is read-only on the schema namespace and
    # you want a hard failure instead of an attempted CREATE SCHEMA.
    create_if_missing: bool = True

    def __post_init__(self) -> None:
        # Reject illegal UC names up-front so we never try to splice a
        # hyphenated catalog into a CREATE SCHEMA / CREATE VOLUME later
        # (issue #261). Must mirror the strict regular-identifier rule used
        # by the rest of the input boundaries (CLI, DAB template).
        validate_uc_identifier(self.uc_catalog, kind="uc_catalog")
        validate_uc_identifier(self.uc_schema, kind="uc_schema")
        validate_uc_identifier(self.uc_volume, kind="uc_volume")


def bundle_prepare_wheel(cmd: BundlePrepareWheelCommand) -> str:
    """Build the local sdp-meta wheel and upload it to a UC volume.

    Returns the resulting ``/Volumes/...`` path which the caller should paste
    into ``resources/variables.yml`` as the default for ``sdp_meta_dependency``.
    """
    from databricks.sdk import WorkspaceClient  # local import keeps tests light
    from databricks.sdk.service.catalog import VolumeType

    from databricks.labs.sdp_meta.__about__ import __version__

    if not cmd.uc_catalog or not cmd.uc_schema or not cmd.uc_volume:
        raise ValueError("--uc-catalog, --uc-schema and --uc-volume are all required")

    repo_root = Path(__file__).resolve().parents[4]
    setup_py = repo_root / "setup.py"
    if not setup_py.is_file():
        raise FileNotFoundError(
            "setup.py not found — bundle prepare-wheel must be run from the "
            "sdp-meta source tree (where `setup.py` lives)."
        )

    dist_dir = repo_root / "dist"
    dist_dir.mkdir(exist_ok=True)
    logger.info("Building sdp-meta wheel in %s ...", dist_dir)

    # ``SDP_META_NO_BUILD_ISOLATION`` defaults to ``"1"`` here so the
    # pip wheel build skips PEP 517 build isolation and reuses the build
    # tools already installed in the active interpreter (setuptools +
    # wheel). With isolation ON, pip downloads a fresh setuptools into
    # an ephemeral venv on every invocation; that download routinely
    # fails on Databricks-internal pip proxies that lag the public
    # PyPI index for newly-published setuptools releases (404 on the
    # ``.metadata`` file). The mirror of this knob in ``install.py``
    # uses the same env var; both default-on so users don't have to
    # opt in.
    env = os.environ.copy()
    env.setdefault("SDP_META_NO_BUILD_ISOLATION", "1")

    pip_argv: List[str] = [
        sys.executable, "-m", "pip", "wheel", "--no-deps",
        "--wheel-dir", str(dist_dir),
    ]
    if env.get("SDP_META_NO_BUILD_ISOLATION", "").lower() in ("1", "true", "yes"):
        pip_argv.append("--no-build-isolation")
    index_url = cmd.pip_index_url or os.environ.get("PIP_INDEX_URL")
    if index_url:
        pip_argv.extend(["--index-url", index_url])
        logger.info("Using pip --index-url %s", index_url)
    extras = cmd.pip_extra_index_urls
    if not extras and os.environ.get("PIP_EXTRA_INDEX_URL"):
        # PIP_EXTRA_INDEX_URL accepts space-separated URLs per pip docs.
        extras = [u for u in os.environ["PIP_EXTRA_INDEX_URL"].split() if u]
    for extra in extras or []:
        pip_argv.extend(["--extra-index-url", extra])

    pip_argv.append(str(repo_root))
    _run(pip_argv)

    wheels = sorted(dist_dir.glob(f"databricks_labs_sdp_meta-{__version__}*.whl"))
    if not wheels:
        raise RuntimeError(
            f"Wheel build produced no file matching "
            f"databricks_labs_sdp_meta-{__version__}*.whl under {dist_dir}"
        )
    wheel = wheels[-1]

    ws = WorkspaceClient(profile=cmd.profile) if cmd.profile else WorkspaceClient()

    # Catalogs are never auto-created (it's almost always a metastore-admin
    # action), so surface a clear, actionable error if it's missing.
    try:
        ws.catalogs.get(name=cmd.uc_catalog)
    except Exception as exc:
        raise RuntimeError(
            f"Catalog {cmd.uc_catalog!r} not found or not accessible with the "
            f"current credentials: {exc}. Catalogs are not auto-created — ask "
            f"a metastore admin to create it, or pass a different --uc-catalog."
        ) from exc

    schema_full = f"{cmd.uc_catalog}.{cmd.uc_schema}"
    try:
        ws.schemas.get(full_name=schema_full)
        logger.info("Using existing schema %s", schema_full)
    except Exception as exc:
        if not cmd.create_if_missing:
            raise RuntimeError(
                f"Schema {schema_full} not found and create_if_missing=False: {exc}. "
                f"Either create it manually (CREATE SCHEMA {schema_full}) or re-run "
                f"with create_if_missing=True (the CLI default)."
            ) from exc
        logger.info("Schema %s does not exist; creating it (create_if_missing=True)",
                    schema_full)
        try:
            ws.schemas.create(name=cmd.uc_schema, catalog_name=cmd.uc_catalog)
        except Exception as create_exc:
            raise RuntimeError(
                f"Schema {schema_full} does not exist and could not be auto-created: "
                f"{create_exc}. Either create it manually or pass a different "
                f"--uc-schema."
            ) from create_exc

    try:
        ws.volumes.create(
            catalog_name=cmd.uc_catalog,
            schema_name=cmd.uc_schema,
            name=cmd.uc_volume,
            # Recent SDKs require the VolumeType enum (not the string "MANAGED");
            # passing a bare string raises "'str' object has no attribute 'value'".
            volume_type=VolumeType.MANAGED,
        )
        logger.info("Created MANAGED volume %s.%s.%s",
                    cmd.uc_catalog, cmd.uc_schema, cmd.uc_volume)
    except Exception as exc:  # pragma: no cover — ``exists`` path is tested via mock
        # `volumes.create` is the only "test by trying" path here because the
        # SDK has no `volumes.exists`. ALREADY_EXISTS is the expected case on
        # re-runs; everything else (PERMISSION_DENIED, INVALID_PARAMETER, ...)
        # we want to surface so the user actually sees it.
        msg = str(exc)
        if "already exists" in msg.lower() or "ALREADY_EXISTS" in msg:
            logger.info("Volume %s.%s.%s already exists; reusing it",
                        cmd.uc_catalog, cmd.uc_schema, cmd.uc_volume)
        else:
            raise RuntimeError(
                f"Failed to ensure volume {cmd.uc_catalog}.{cmd.uc_schema}."
                f"{cmd.uc_volume}: {exc}"
            ) from exc

    volume_path = f"/Volumes/{cmd.uc_catalog}/{cmd.uc_schema}/{cmd.uc_volume}/{wheel.name}"
    with wheel.open("rb") as fh:
        ws.files.upload(file_path=volume_path, contents=fh, overwrite=True)

    print(
        "\nUploaded wheel to:\n"
        f"  {volume_path}\n\n"
        "Paste this path into your bundle's resources/variables.yml as the\n"
        "default for `sdp_meta_dependency`:\n\n"
        "  sdp_meta_dependency:\n"
        f"    default: {volume_path}\n"
    )
    return volume_path


# ---------------------------------------------------------------------------
# bundle validate
# ---------------------------------------------------------------------------

@dataclass
class BundleValidateCommand:
    """Parameters for `databricks labs sdp-meta bundle validate`."""

    bundle_dir: str = "."
    target: Optional[str] = None
    profile: Optional[str] = None


def _load_yaml_or_json(path: Path):
    text = path.read_text()
    if path.suffix.lower() in (".yml", ".yaml"):
        return yaml.safe_load(text)
    return json.loads(text)


def _load_yaml_mapping(path: Path) -> Dict[str, Any]:
    """Load a YAML document and require a top-level mapping."""
    doc = yaml.safe_load(path.read_text()) or {}
    if not isinstance(doc, dict):
        raise ValueError(
            f"{path.name}: expected a top-level mapping, "
            f"got {type(doc).__name__}"
        )
    return doc


# Matches the convention used by every seeded onboarding placeholder
# (e.g. `<your-kafka-host>`, `<your-secret-name>`, `<your-eventhub-namespace>`).
# Validates only on the well-known prefix `your-` so it can't false-positive
# against a real value that legitimately contains angle brackets (rare, but
# possible in eg. JSON-typed comments).
_PLACEHOLDER_RE = re.compile(r"<your-[^>]+>")


def _find_edit_me_placeholders(
    onboarding_doc: List[Any],
) -> List[Tuple[Any, str, str]]:
    """Walk the parsed onboarding document and return every `<your-...>` hit.

    Each hit is a tuple of ``(data_flow_id, dotted_field_path, raw_value)``.
    Recurses into nested dicts (notably ``source_details``) but not into
    lists, since none of the per-flow keys we ship use list values for the
    affected placeholders.
    """
    hits: List[Tuple[Any, str, str]] = []

    def _walk(node: Any, prefix: str, flow_id: Any) -> None:
        if isinstance(node, dict):
            for k, v in node.items():
                _walk(v, f"{prefix}.{k}" if prefix else str(k), flow_id)
        elif isinstance(node, str) and _PLACEHOLDER_RE.search(node):
            hits.append((flow_id, prefix, node))

    for flow in onboarding_doc:
        if not isinstance(flow, dict):
            continue
        flow_id = flow.get("data_flow_id")
        for key, value in flow.items():
            _walk(value, str(key), flow_id)
    return hits


def _find_yaml_placeholders(doc: Any) -> List[Tuple[str, str]]:
    """Walk an arbitrary parsed YAML/JSON document and return `<your-...>` hits.

    Unlike :func:`_find_edit_me_placeholders` (which knows the onboarding
    schema and reports per-flow), this is a generic dotted-path walker used
    for files like ``databricks.yml`` where the schema is open-ended. PyYAML
    discards comments at parse time, so commented-out blocks (e.g. the
    suggested ``run_as:`` block in the prod target) are *not* flagged --
    placeholders only fire when the user uncomments and forgets to fill in
    the real value.

    Each hit is ``(dotted_path, raw_value)``. Recurses into both dicts and
    lists so deeply-nested structures (``targets.prod.run_as.service_principal_name``,
    ``permissions[0].user_name``, ...) are covered.
    """
    hits: List[Tuple[str, str]] = []

    def _walk(node: Any, prefix: str) -> None:
        if isinstance(node, dict):
            for k, v in node.items():
                _walk(v, f"{prefix}.{k}" if prefix else str(k))
        elif isinstance(node, list):
            for i, v in enumerate(node):
                _walk(v, f"{prefix}[{i}]")
        elif isinstance(node, str) and _PLACEHOLDER_RE.search(node):
            hits.append((prefix, node))

    _walk(doc, "")
    return hits


_VARIABLE_REF_RE = re.compile(r"^\$\{var\.([A-Za-z0-9_]+)\}$")
_PIPELINE_REF_RE = re.compile(
    r"^\$\{resources\.pipelines\.([A-Za-z0-9_-]+)\.id\}$"
)


def _pipeline_reference(task: Dict[str, Any]) -> Optional[str]:
    """Return the resource key referenced by a pipeline job task."""
    pipeline_task = task.get("pipeline_task")
    wheel = task.get("python_wheel_task")
    if isinstance(pipeline_task, dict):
        pipeline_id = pipeline_task.get("pipeline_id")
    elif isinstance(wheel, dict) and wheel.get("entry_point") == "quality_migrate":
        parameters = wheel.get("named_parameters")
        pipeline_id = parameters.get("pipeline_id") if isinstance(parameters, dict) else None
    else:
        return None
    match = (
        _PIPELINE_REF_RE.fullmatch(pipeline_id)
        if isinstance(pipeline_id, str)
        else None
    )
    return match.group(1) if match else None


def _resolved_variable(
    variables: Dict[str, Any],
    databricks_doc: Dict[str, Any],
    name: str,
    target: Optional[str],
) -> Any:
    """Resolve a bundle variable default with an optional target override."""
    node = variables.get(name) or {}
    value = node.get("default") if isinstance(node, dict) else None
    if target:
        targets = databricks_doc.get("targets") or {}
        if not isinstance(targets, dict):
            targets = {}
        target_doc = targets.get(target) or {}
        if not isinstance(target_doc, dict):
            target_doc = {}
        overrides = target_doc.get("variables") or {}
        if not isinstance(overrides, dict):
            overrides = {}
        if name in overrides:
            override = overrides[name]
            if isinstance(override, dict):
                value = override.get(
                    "value",
                    override.get("default", override),
                )
            else:
                value = override
    return value


def _resolve_bundle_reference(
    value: Any,
    variables: Dict[str, Any],
    databricks_doc: Dict[str, Any],
    target: Optional[str],
) -> Any:
    """Resolve a lone ``${var.name}`` reference for static sanity checks."""
    if not isinstance(value, str):
        return value
    match = _VARIABLE_REF_RE.fullmatch(value)
    if not match:
        return value
    return _resolved_variable(variables, databricks_doc, match.group(1), target)


def _legacy_topology_errors(
    layer: Optional[str],
    pipeline_mode: str,
    pipes: Dict[str, Any],
) -> List[str]:
    """Validate pre-#446 resource stubs that do not expose configuration."""
    errors: List[str] = []
    has_bronze = "bronze" in pipes
    has_silver = "silver" in pipes
    has_combined = "bronze_silver" in pipes
    if layer == "bronze" and (not has_bronze or has_silver or has_combined):
        errors.append(
            "layer=bronze but sdp_meta_pipelines.yml has "
            f"{'bronze' if has_bronze else 'no bronze'}, "
            f"{'silver' if has_silver else 'no silver'}, "
            f"{'bronze_silver' if has_combined else 'no bronze_silver'} pipelines"
        )
    elif layer == "silver" and (has_bronze or not has_silver or has_combined):
        errors.append(
            "layer=silver but sdp_meta_pipelines.yml has "
            f"{'bronze' if has_bronze else 'no bronze'}, "
            f"{'silver' if has_silver else 'no silver'}, "
            f"{'bronze_silver' if has_combined else 'no bronze_silver'} pipelines"
        )
    elif layer == "bronze_silver":
        if pipeline_mode == "combined" and (
            not has_combined or has_bronze or has_silver
        ):
            errors.append(
                "layer=bronze_silver, pipeline_mode=combined expects exactly "
                "one `bronze_silver` pipeline; got "
                f"bronze={has_bronze}, silver={has_silver}, "
                f"bronze_silver={has_combined}"
            )
        elif pipeline_mode != "combined" and (
            not (has_bronze and has_silver) or has_combined
        ):
            errors.append(
                "layer=bronze_silver, pipeline_mode=split expects both `bronze` "
                "and `silver` pipelines and no `bronze_silver` pipeline; got "
                f"bronze={has_bronze}, silver={has_silver}, "
                f"bronze_silver={has_combined}"
            )
    return errors


def _task_dependency_keys(task: Dict[str, Any]) -> List[str]:
    dependencies = task.get("depends_on")
    if not isinstance(dependencies, list):
        return []
    return [
        dep["task_key"] for dep in dependencies
        if isinstance(dep, dict) and isinstance(dep.get("task_key"), str) and dep["task_key"]
    ]


def _task_dependency_errors(tasks_by_key: Dict[str, Any]) -> List[str]:
    errors = []
    for key, task in tasks_by_key.items():
        dependencies = task.get("depends_on")
        if dependencies is not None and (
            not isinstance(dependencies, list)
            or len(_task_dependency_keys(task)) != len(dependencies)
        ):
            errors.append(f"Job task `{key}` has malformed `depends_on`; expected a list of task references")
    return errors


def _tasks_that_cannot_be_excluded(tasks_by_key: Dict[str, Dict[str, Any]]) -> Set[str]:
    """Prove which tasks cannot be skipped by outcomes or exclusion propagation."""
    roots = []
    dependents: Dict[str, List[str]] = {}
    for key, task in tasks_by_key.items():
        if task.get("disabled") or task.get("run_if") in ("AT_LEAST_ONE_FAILED", "ALL_FAILED"):
            continue
        dependencies = task.get("depends_on") or []
        if not isinstance(dependencies, list) or any(
            not isinstance(dep, dict) or dep.get("outcome") is not None for dep in dependencies
        ):
            continue
        keys = _task_dependency_keys(task)
        if not dependencies:
            roots.append(key)
        for dependency in keys:
            dependents.setdefault(dependency, []).append(key)

    # Lakeflow excludes a task when all its dependencies are excluded. One
    # guaranteed non-excluded dependency is enough to prevent that cascade.
    guaranteed: Set[str] = set()
    while roots:
        key = roots.pop()
        if key not in guaranteed:
            guaranteed.add(key)
            roots.extend(dependents.get(key, ()))
    return guaranteed


def _transitive_dependencies(
    task_key: str,
    task_by_key: Dict[str, Dict[str, Any]],
    *,
    success_gated: bool = False,
) -> Tuple[set[str], List[List[str]]]:
    """Return reachable dependencies and dependency cycles for a job task."""
    visited: set[str] = set()
    cycles: List[List[str]] = []
    non_excludable = _tasks_that_cannot_be_excluded(task_by_key) if success_gated else set()

    def _dependency_keys(current: str) -> List[str]:
        task = task_by_key.get(current) or {}
        keys = _task_dependency_keys(task)
        if not success_gated or not keys:
            return keys
        # A failed prerequisite blocks these modes. AT_LEAST_ONE_SUCCESS
        # only requires a particular prerequisite when there is no alternative.
        mode = task.get("run_if")
        if mode not in (None, "ALL_SUCCESS", "NONE_FAILED") and not (
            mode == "AT_LEAST_ONE_SUCCESS" and len(set(keys)) == 1
        ):
            return []
        # Lakeflow treats Excluded as successful for run_if. A path through
        # an excludable task cannot prove that its prerequisite actually ran.
        return [
            dep["task_key"] for dep in (task.get("depends_on") or [])
            if isinstance(dep, dict) and isinstance(dep.get("task_key"), str)
            and dep["task_key"] in non_excludable and dep.get("outcome") is None
        ]

    path = [task_key]
    path_indexes = {task_key: 0}
    stack = [(task_key, iter(_dependency_keys(task_key)))]
    while stack:
        _, dependencies = stack[-1]
        try:
            dependency_key = next(dependencies)
        except StopIteration:
            completed, _ = stack.pop()
            path_indexes.pop(completed, None)
            path.pop()
            continue

        if dependency_key in path_indexes:
            cycle = path[path_indexes[dependency_key]:] + [dependency_key]
            if cycle not in cycles:
                cycles.append(cycle)
            continue

        if dependency_key in visited:
            continue

        visited.add(dependency_key)
        if dependency_key in task_by_key:
            path_indexes[dependency_key] = len(path)
            path.append(dependency_key)
            stack.append((
                dependency_key,
                iter(_dependency_keys(dependency_key)),
            ))

    return visited, cycles


def _pipeline_configuration(spec: Any) -> Dict[str, Any]:
    """Return a pipeline's ``configuration`` mapping, or ``{}`` if absent/malformed.

    Hand-edited bundles can leave ``configuration`` as ``None`` or a scalar;
    those are reported by ``bundle-validate``, so callers must not crash on them.
    """
    config = spec.get("configuration") if isinstance(spec, dict) else None
    return config if isinstance(config, dict) else {}


def _pipeline_ownership_errors(
    configured: Dict[str, Dict[str, Any]],
    variables: Dict[str, Any],
    databricks_doc: Dict[str, Any],
    target: Optional[str] = None,
) -> List[str]:
    """Reject multiple pipelines owning the same group/layer pair."""
    owners: Dict[Tuple[str, str], List[Tuple[str, Any]]] = {}
    for key, spec in configured.items():
        # Malformed entries (e.g. a body-less ``extra:`` key) are reported by
        # the sanity checks that own them; skip them here instead of crashing.
        if not isinstance(spec, dict):
            continue
        config = _pipeline_configuration(spec)
        pipeline_layer = config.get("layer")
        if pipeline_layer not in ("bronze", "silver", "bronze_silver"):
            continue
        layers = (
            ("bronze", "silver")
            if pipeline_layer == "bronze_silver"
            else (pipeline_layer,)
        )
        for layer in layers:
            group = _resolve_bundle_reference(
                config.get(f"{layer}.group"),
                variables,
                databricks_doc,
                target,
            )
            if group is None or not str(group).strip():
                continue
            schema = _resolve_bundle_reference(
                config.get(
                    f"sdp_meta.{layer}TargetSchema",
                    spec.get("schema"),
                ),
                variables,
                databricks_doc,
                target,
            )
            owners.setdefault((layer, str(group)), []).append(
                (key, schema)
            )

    errors = []
    for (layer, group), layer_owners in sorted(owners.items()):
        if len(layer_owners) < 2:
            continue
        descriptions = ", ".join(
            f"`{key}` (target schema {schema!r})"
            for key, schema in layer_owners
        )
        errors.append(
            f"Duplicate {layer} ownership for dataflow group {group!r}: "
            f"{descriptions}. Each group/layer pair must be owned by exactly "
            "one pipeline; an intentional split may use one bronze owner and "
            "one silver owner."
        )
    return errors


def _deep_merge_mapping(
    base: Dict[str, Any],
    override: Dict[str, Any],
) -> Dict[str, Any]:
    """Recursively merge a bundle target override onto a base mapping."""
    merged = copy.deepcopy(base)
    for key, value in override.items():
        if isinstance(merged.get(key), dict) and isinstance(value, dict):
            merged[key] = _deep_merge_mapping(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _effective_pipeline_resources(
    pipelines: Dict[str, Any],
    databricks_doc: Dict[str, Any],
    target: Optional[str],
) -> Dict[str, Any]:
    """Return base pipelines with target resource overrides applied."""
    if target is None:
        return pipelines
    targets = databricks_doc.get("targets") or {}
    if not isinstance(targets, dict):
        return pipelines
    target_doc = targets.get(target) or {}
    if not isinstance(target_doc, dict):
        return pipelines
    target_resources = target_doc.get("resources") or {}
    target_pipelines = (
        target_resources.get("pipelines")
        if isinstance(target_resources, dict)
        else None
    )
    if not isinstance(target_pipelines, dict):
        return pipelines
    merged = copy.deepcopy(pipelines)
    for key, override in target_pipelines.items():
        if isinstance(merged.get(key), dict) and isinstance(override, dict):
            merged[key] = _deep_merge_mapping(merged[key], override)
        else:
            merged[key] = copy.deepcopy(override)
    return merged


def _pipeline_ownership_errors_across_targets(
    configured: Dict[str, Dict[str, Any]],
    variables: Dict[str, Any],
    databricks_doc: Dict[str, Any],
    target: Optional[str] = None,
    *,
    include_base: bool = True,
) -> List[str]:
    """Validate ownership for one target, or defaults plus every target."""
    raw_targets = databricks_doc.get("targets") or {}
    if not isinstance(raw_targets, dict):
        raw_targets = {}
    targets = (
        [target]
        if target is not None
        else ([None] if include_base or not raw_targets else []) + list(raw_targets.keys())
    )
    contexts: Dict[str, List[Optional[str]]] = {}
    for target_name in targets:
        effective_pipelines = _effective_pipeline_resources(
            configured,
            databricks_doc,
            target_name,
        )
        for error in _pipeline_ownership_errors(
            effective_pipelines,
            variables,
            databricks_doc,
            target_name,
        ):
            contexts.setdefault(error, []).append(target_name)

    errors = []
    for error, target_names in contexts.items():
        if target is not None or None in target_names:
            errors.append(error)
            continue
        labels = ", ".join(repr(name) for name in target_names)
        errors.append(f"Target(s) {labels}: {error}")
    return errors


def _effective_pipeline_tasks(
    tasks: List[Dict[str, Any]],
    databricks_doc: Dict[str, Any],
    target: Optional[str],
) -> List[Dict[str, Any]]:
    """Return target job tasks when explicitly overridden, otherwise base."""
    if target is None:
        return tasks
    targets = databricks_doc.get("targets") or {}
    if not isinstance(targets, dict):
        return tasks
    target_doc = targets.get(target) or {}
    if not isinstance(target_doc, dict):
        return tasks
    target_resources = target_doc.get("resources") or {}
    target_jobs = (
        target_resources.get("jobs")
        if isinstance(target_resources, dict)
        else None
    )
    pipeline_job = (
        target_jobs.get("pipelines")
        if isinstance(target_jobs, dict)
        else None
    )
    target_tasks = (
        pipeline_job.get("tasks")
        if isinstance(pipeline_job, dict)
        else None
    )
    if not isinstance(target_tasks, list):
        return tasks

    merged = copy.deepcopy(tasks)
    by_key = {
        task.get("task_key"): index
        for index, task in enumerate(merged)
        if isinstance(task, dict) and task.get("task_key")
    }
    for override in target_tasks:
        task_key = (
            override.get("task_key")
            if isinstance(override, dict)
            else None
        )
        if task_key in by_key:
            index = by_key[task_key]
            merged[index] = _deep_merge_mapping(
                merged[index],
                override,
            )
        else:
            merged.append(copy.deepcopy(override))
            if task_key:
                by_key[task_key] = len(merged) - 1
    return merged


def _split_dependency_errors(
    pipelines: Dict[str, Any],
    tasks: List[Dict[str, Any]],
    variables: Dict[str, Any],
    databricks_doc: Dict[str, Any],
    target: Optional[str],
    *,
    gold_merge: bool = False,
) -> List[str]:
    """Validate bronze-before-silver ordering for one effective target."""
    if gold_merge:
        from databricks.labs.sdp_meta.gold_bundle_config import effective_gold_workflow

        try:
            effective_pipelines, effective_tasks = effective_gold_workflow(pipelines, tasks, databricks_doc, target)
        except ValueError as exc:
            return [str(exc)]
    else:
        effective_pipelines = _effective_pipeline_resources(pipelines, databricks_doc, target)
        effective_tasks = _effective_pipeline_tasks(tasks, databricks_doc, target)
    layers: Dict[str, str] = {}
    groups: Dict[str, Any] = {}
    for key, spec in effective_pipelines.items():
        if not isinstance(spec, dict):
            continue
        config = _pipeline_configuration(spec)
        layer = config.get("layer")
        if layer not in ("bronze", "silver"):
            continue
        group = _resolve_bundle_reference(
            config.get(f"{layer}.group"),
            variables,
            databricks_doc,
            target,
        )
        if group is not None:
            layers[key] = layer
            groups[key] = group

    task_by_key = {
        task.get("task_key"): task
        for task in effective_tasks
        if isinstance(task, dict) and task.get("task_key")
    }
    refs: Dict[str, List[str]] = {}
    for task_key, task in task_by_key.items():
        pipeline_ref = _pipeline_reference(task)
        if pipeline_ref:
            refs.setdefault(pipeline_ref, []).append(task_key)

    errors = []
    for silver_key, layer in layers.items():
        if layer != "silver":
            continue
        matching_bronze = {
            key
            for key, candidate_layer in layers.items()
            if candidate_layer == "bronze"
            and groups.get(key) == groups.get(silver_key)
        }
        if not matching_bronze or silver_key not in refs:
            continue
        dependencies, _ = _transitive_dependencies(
            refs[silver_key][0], task_by_key
        )
        matching_tasks = {
            task_key
            for key in matching_bronze
            for task_key in refs.get(key, [])
        }
        if not dependencies.intersection(matching_tasks):
            errors.append(
                f"Silver pipeline `{silver_key}` shares dataflow group "
                f"{groups.get(silver_key)!r} with bronze pipeline(s) "
                f"{sorted(matching_bronze)} but its job task does not depend "
                "on a matching bronze task"
            )
    return errors


def _split_dependency_errors_across_targets(
    pipelines: Dict[str, Any],
    tasks: List[Dict[str, Any]],
    variables: Dict[str, Any],
    databricks_doc: Dict[str, Any],
    target: Optional[str],
    *,
    gold_merge: bool = False,
) -> List[str]:
    """Validate split dependencies for one target or every target."""
    raw_targets = databricks_doc.get("targets") or {}
    if not isinstance(raw_targets, dict):
        raw_targets = {}
    targets = (
        [target]
        if target is not None
        else ([None] if not gold_merge or not raw_targets else []) + list(raw_targets.keys())
    )
    contexts: Dict[str, List[Optional[str]]] = {}
    for target_name in targets:
        for error in _split_dependency_errors(
            pipelines,
            tasks,
            variables,
            databricks_doc,
            target_name,
            gold_merge=gold_merge,
        ):
            contexts.setdefault(error, []).append(target_name)

    errors = []
    for error, target_names in contexts.items():
        if target is not None or None in target_names:
            errors.append(error)
            continue
        labels = ", ".join(repr(name) for name in target_names)
        errors.append(f"Target(s) {labels}: {error}")
    return errors


_GOLD_DATASET_DECLARATION_RE = re.compile(
    r"\bCREATE\s+(?:OR\s+REFRESH\s+)?(?P<private>PRIVATE\s+)?"
    r"(?P<kind>MATERIALIZED\s+VIEW|STREAMING\s+TABLE)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?"
    r"(?P<name>\x00+|[A-Za-z_][A-Za-z0-9_]*)(?P<qualified>\s*\.)?",
    flags=re.IGNORECASE,
)
_GOLD_LIVE_TABLE_RE = re.compile(
    r"\bCREATE\s+(?:OR\s+REFRESH\s+)?(?:STREAMING\s+)?LIVE\s+TABLE\b",
    flags=re.IGNORECASE,
)
_GOLD_LIBRARY_GLOB = "${var.gold_models_path}/**"
_GOLD_PIPELINE_RESOURCE_ID = "${resources.pipelines.gold.id}"
_SQL_NON_CODE_RE = re.compile(
    r"(?P<identifier>`(?:``|[^`])*`)|(?P<comment>/\*|--[^\n]*)|"
    r"'(?:''|\\.|[^'\\])*'|\"(?:\"\"|\\.|[^\"\\])*\"",
    flags=re.DOTALL,
)
_SQL_BLOCK_COMMENT_BOUNDARY = re.compile(r"/\*|\*/")


def _gold_sql_code(sql: str) -> Tuple[str, List[str]]:
    """Mask quoted tokens and comments without shifting source offsets."""
    parts = []
    quoted_identifiers = []
    cursor = 0
    while (match := _SQL_NON_CODE_RE.search(sql, cursor)) is not None:
        start, end = match.span()
        parts.append(sql[cursor:start])
        if match["identifier"] is not None:
            char = "\x00"  # Matchable only in the declaration's name slot.
            quoted_identifiers.append(match[0])
        elif match["comment"] is not None:
            char = " "
            if match[0] == "/*":
                depth = 1
                for boundary in _SQL_BLOCK_COMMENT_BOUNDARY.finditer(sql, end):
                    depth += 1 if boundary[0] == "/*" else -1
                    if depth == 0:
                        end = boundary.end()
                        break
                if depth:
                    end = len(sql)
        else:
            char = "\x01"  # A literal cannot stand in for whitespace or a name.
        parts.append(char * (end - start))
        cursor = end
    parts.append(sql[cursor:])
    return "".join(parts), quoted_identifiers


def _path_is_within(path: Path, parent: Path) -> bool:
    try:
        path.relative_to(parent)
    except ValueError:
        return False
    return True


def _gold_pipeline_contract_errors(pipeline: Any, *, standalone: bool = False) -> List[str]:
    from databricks.labs.sdp_meta.gold_bundle_config import bundle_relative_path

    if not isinstance(pipeline, dict):
        return ["pipeline `gold` is missing or is not a mapping"]

    def local_path(value):
        if isinstance(value, str) and not Path(value).is_absolute():
            return bundle_relative_path(value, default_directory="resources")
        return None

    libraries = pipeline.get("libraries")
    has_glob = isinstance(libraries, list) and any(
        isinstance(item, dict)
        and isinstance(item.get("glob"), dict)
        and local_path(item["glob"].get("include")) == _GOLD_LIBRARY_GLOB
        for item in libraries
    )
    configuration = pipeline.get("configuration")
    errors: List[str] = []
    if local_path(pipeline.get("root_path")) != ".":
        errors.append("pipeline `gold` must set `root_path` to the bundle root relative to its defining YAML")
    if not has_glob:
        errors.append(
            f"pipeline `gold` must include library glob {_GOLD_LIBRARY_GLOB!r} relative to the bundle root"
        )
    if not standalone and (
        not isinstance(configuration, dict)
        or configuration.get("silver_catalog") != "${var.uc_catalog_name}"
        or configuration.get("silver_schema") != "${var.silver_target_schema}"
    ):
        errors.append(
            "pipeline `gold` must configure `silver_catalog` and "
            "`silver_schema` from the corresponding bundle variables"
        )
    if pipeline.get("catalog") != "${var.uc_catalog_name}":
        errors.append("pipeline `gold` must publish to `${var.uc_catalog_name}`")
    if pipeline.get("schema") != "${var.gold_target_schema}":
        errors.append("pipeline `gold` must publish to `${var.gold_target_schema}`")
    return errors


def _gold_task_contract_errors(
    task: Any, producer_tasks: Set[str], tasks_by_key: Dict[str, Any]
) -> List[str]:
    if not isinstance(task, dict):
        return ["Gold task is not a mapping"]
    errors: List[str] = []
    pipeline_task = task.get("pipeline_task")
    if (
        not isinstance(pipeline_task, dict)
        or pipeline_task.get("pipeline_id") != _GOLD_PIPELINE_RESOURCE_ID
    ):
        errors.append(
            "Gold task must be a pipeline task targeting "
            f"`{_GOLD_PIPELINE_RESOURCE_ID}`"
        )
    if producer_tasks and task.get("run_if") not in (None, "ALL_SUCCESS"):
        errors.append("Gold task must run only when its upstream tasks succeed")
    reached, cycles = _transitive_dependencies("gold", tasks_by_key)
    if cycles:
        errors.append("Gold task is part of a cyclic job dependency graph")
    if producer_tasks - reached:
        errors.append(
            "Gold task must depend on all Silver-producing tasks; missing "
            f"{sorted(producer_tasks - reached)}"
        )
    gated, _ = _transitive_dependencies("gold", tasks_by_key, success_gated=True)
    ungated_producers = (reached & producer_tasks) - gated
    if ungated_producers:
        errors.append(
            "Gold task must have a success-gated dependency path to all Silver-producing tasks; missing "
            f"{sorted(ungated_producers)}"
        )
    if reached - tasks_by_key.keys():
        errors.append(f"Gold workflow depends on unknown tasks: {sorted(reached - tasks_by_key.keys())}")
    return errors


def _silver_pipeline_keys(pipelines: Dict[str, Any]) -> Set[str]:
    return {
        key for key, spec in pipelines.items()
        if _pipeline_configuration(spec).get("layer") in ("silver", "bronze_silver")
        or (not _pipeline_configuration(spec) and key in ("silver", "bronze_silver"))
    }


def _gold_producer_tasks(pipelines, tasks) -> Set[str]:
    keys = _silver_pipeline_keys(pipelines)
    return {
        task["task_key"] for task in tasks
        if isinstance(task, dict) and isinstance(task.get("task_key"), str)
        and _pipeline_reference(task) in keys
    }


def _wire_gold_target_dependencies(local_doc, effective_doc):
    """Write keyed task fragments without editing the files that own custom tasks."""
    from databricks.labs.sdp_meta.gold_bundle_config import effective_gold_workflow

    def add_dependencies(section, missing):
        if not missing:
            return
        job = section.setdefault("resources", {}).setdefault("jobs", {}).setdefault("pipelines", {})
        tasks = job.setdefault("tasks", [])
        gold = next((task for task in tasks if task["task_key"] == "gold"), None)
        if gold is None:
            gold = {"task_key": "gold"}
            tasks.append(gold)
        dependencies = gold.get("depends_on") or []
        gold["depends_on"] = dependencies + [{"task_key": key} for key in sorted(missing)]

    base_pipes, base_tasks = _gold_base_workflow(effective_doc, {}, [])
    targets = list(effective_doc.get("targets") or {})
    missing_by_target = {}
    for target in targets or [None]:
        pipes, tasks = effective_gold_workflow(base_pipes, base_tasks, effective_doc, target)
        by_key = {task["task_key"]: task for task in tasks}
        gold = by_key.get("gold")
        if gold is None:
            continue  # The staged workflow check reports missing Gold tasks.
        if _task_dependency_errors({"gold": gold}):
            raise ValueError("Gold task depends_on must be a list of task references")
        gated, _ = _transitive_dependencies("gold", by_key, success_gated=True)
        missing_by_target[target] = _gold_producer_tasks(pipes, tasks) - set(_task_dependency_keys(gold)) - gated

    if not targets:
        add_dependencies(local_doc, missing_by_target.get(None, set()))
        return
    # Keep common edges in the base only if both endpoints are defined there.
    # Adding a target-specific edge to the base would affect every other target.
    shared = set()
    if len(missing_by_target) == len(targets) and any(t["task_key"] == "gold" for t in base_tasks):
        shared = _gold_producer_tasks(base_pipes, base_tasks).intersection(*missing_by_target.values())
        add_dependencies(local_doc, shared)
    for target, missing in missing_by_target.items():
        if missing - shared:
            add_dependencies(local_doc.setdefault("targets", {}).setdefault(target, {}), missing - shared)


def _gold_workflow_errors(pipes, tasks, *, standalone=False) -> List[str]:
    if not isinstance(pipes, dict) or not isinstance(tasks, list):
        return ["Gold pipelines must be a mapping and job tasks must be a list"]
    errors = _gold_pipeline_contract_errors(pipes.get("gold"), standalone=standalone)
    by_key = {
        task["task_key"]: task for task in tasks
        if isinstance(task, dict) and isinstance(task.get("task_key"), str)
    }
    errors.extend(_task_dependency_errors(by_key))
    gold_tasks = [
        task for task in tasks if isinstance(task, dict) and task.get("task_key") == "gold"
    ]
    if len(gold_tasks) != 1:
        return errors + ["the `pipelines` job must contain exactly one `gold` task"]
    if standalone:
        if gold_tasks[0].get("depends_on"):
            errors.append("Standalone Gold task must not depend on other tasks")
        producers = set()
    else:
        keys = _silver_pipeline_keys(pipes)
        if not keys:
            errors.append("Gold requires a Silver-producing pipeline; use bundle-init-gold for external inputs")
        producers = _gold_producer_tasks(pipes, tasks)
        missing = keys - {_pipeline_reference(by_key[key]) for key in producers}
        if missing:
            errors.append(f"Silver-producing pipelines have no job task: {sorted(missing)}")
    return errors + _gold_task_contract_errors(gold_tasks[0], producers, by_key)


def _gold_model_errors(
    bundle_dir, models_path, target_schema, target_catalog, *, standalone=False, excluded_from_sync=None,
):
    from databricks.labs.sdp_meta.gold_model_spec import gold_delivery_errors

    errors = []
    for label, value in (("gold_target_schema", target_schema), ("uc_catalog_name", target_catalog)):
        try:
            validate_uc_identifier(value, kind=label)
        except (TypeError, ValueError) as exc:
            errors.append(str(exc))
    if not isinstance(models_path, str) or not models_path.strip():
        return errors + ["`gold_models_path` must be a non-empty relative path"]
    configured = Path(models_path)
    bundle_root = bundle_dir.resolve()
    try:
        gold_dir = (bundle_root / configured).resolve()
    except (OSError, RuntimeError) as exc:
        return errors + [f"Invalid `gold_models_path`: {exc}"]
    if (configured.is_absolute() or ".." in configured.parts
            or gold_dir == bundle_root or not _path_is_within(gold_dir, bundle_root)
            or gold_dir != bundle_root / configured):
        return errors + ["`gold_models_path` must be a relative path inside the bundle without symlinks"]

    datasets = {}
    declarations_by_name = {}
    # The broad Gold library glob also matches notebooks; reject those only
    # when synced. Ancillary files such as README.md are not pipeline sources.
    sources = sorted(
        path for path in gold_dir.rglob("*")
        if path.suffix.lower() in {".sql", ".py", ".ipynb", ".r", ".scala"} and path.is_file()
    )
    sql_files = [path for path in sources if path.suffix.lower() == ".sql"]
    if not sql_files:
        errors.append(f"Gold model directory {models_path!r} contains no .sql files")
    for path in sources:
        rel = path.relative_to(bundle_root)
        try:
            if excluded_from_sync is not None and excluded_from_sync(path):
                if path.suffix.lower() == ".sql":
                    errors.append(f"{rel}: Gold model is excluded from bundle sync")
                continue
        except (OSError, UnicodeError) as exc:
            errors.append(f"{rel}: cannot check bundle sync rules ({exc})")
            continue
        if path.suffix.lower() != ".sql":
            errors.append(f"{rel}: only `.sql` source files are allowed")
            continue
        if path.resolve() != path:
            errors.append(f"{rel}: Gold model files must not be symlinks")
            continue
        try:
            raw_sql = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            errors.append(f"{rel}: cannot read Gold SQL ({exc})")
            continue
        if "\x00" in raw_sql:
            errors.append(f"{rel}: Gold SQL must not contain NUL characters")
            continue
        sql, quoted_identifiers = _gold_sql_code(raw_sql)
        if any(marker in sql for marker in ("{{", "{%", "{#")):
            errors.append(f"{rel}: unsupported external template marker; use SDP SQL `${{...}}`")
        if standalone and any(
            placeholder in sql or any(placeholder in name for name in quoted_identifiers)
            for placeholder in ("${silver_catalog}", "${silver_schema}")
        ):
            errors.append(f"{rel}: standalone Gold must use fully qualified Unity Catalog sources")
        if _GOLD_LIVE_TABLE_RE.search(sql):
            errors.append(f"{rel}: deprecated `LIVE TABLE` syntax is not supported")
        declarations = list(_GOLD_DATASET_DECLARATION_RE.finditer(sql))
        if len(declarations) != 1:
            errors.append(
                f"{rel}: expected exactly one materialized-view or streaming-table declaration, "
                f"found {len(declarations)}"
            )
            continue
        declaration = declarations[0]
        if declaration.group("qualified"):
            errors.append(f"{rel}: Gold output declarations must use an unqualified dataset name")
            continue
        start, end = declaration.span("name")
        name = raw_sql[start:end]
        if name.startswith("`"):
            name = name[1:-1].replace("``", "`")
        name = name.lower()
        kind = "_".join(declaration.group("kind").lower().split())
        if name in declarations_by_name:
            errors.append(f"{rel}: Gold dataset {name!r} is also declared in "
                          f"{declarations_by_name[name].relative_to(bundle_root)}")
        else:
            declarations_by_name[name] = path
            if not declaration.group("private"):
                datasets[name] = (path, kind)
    if sql_files and not datasets:
        errors.append("Gold model directory must declare at least one published dataset; private helpers do not count")
    return errors + gold_delivery_errors(bundle_root, models_path, datasets, standalone=standalone)


def _gold_variable_resolver(bundle_dir, variables, doc, target):
    """Resolve locally available DAB inputs without contacting the workspace."""
    from databricks.labs.sdp_meta.gold_bundle_config import target_variable_definition

    local = {}
    if target is not None:
        if not isinstance(target, str) or Path(target).name != target or target in ("", ".", ".."):
            raise ValueError(f"Invalid bundle target {target!r}")
        relative = Path(".databricks", "bundle", target, "variable-overrides.json")
        try:
            local = json.loads((bundle_dir / relative).read_text(encoding="utf-8"))
        except FileNotFoundError:
            pass
        except (OSError, UnicodeError, ValueError) as exc:
            raise ValueError(f"{relative}: invalid bundle variable overrides ({exc})") from exc
        if not isinstance(local, dict):
            raise ValueError(f"{relative}: expected a JSON object of bundle variable overrides")
    target_vars = (((doc.get("targets") or {}).get(target) or {}).get("variables") or {})

    def resolve(name):
        if name not in variables:
            return None
        definition = variables[name] or {}
        if not isinstance(definition, dict):
            return None
        if definition.get("value") is not None:
            return definition["value"]
        env_key = f"BUNDLE_VAR_{name}"
        if env_key in os.environ:
            if definition.get("type") == "complex":
                raise ValueError(f"{env_key} cannot set complex bundle variable {name!r}")
            return os.environ[env_key]
        if local.get(name) is not None:
            value = local[name]
            if isinstance(value, (dict, list)) != (definition.get("type") == "complex"):
                raise ValueError(f"{relative}: invalid type for bundle variable {name!r}")
            return value
        override = target_variable_definition(target_vars[name]) if name in target_vars else {}
        lookup = (
            override.get("lookup") if "lookup" in override or "default" in override
            else definition.get("lookup")
        )
        if lookup is not None:
            return None  # Resource lookups require a workspace.
        return override.get("default", definition.get("default"))

    return resolve


def _gold_target_names(doc, selected=None):
    # DAB synthesizes `default` when no targets are configured.
    return [selected] if selected is not None else list(doc.get("targets") or {"default": {}})


def _gold_errors_across_targets(bundle_dir, pipes, tasks, variables, doc, target, *, standalone=False):
    from databricks.labs.sdp_meta.gold_bundle_config import effective_gold_workflow
    from databricks.labs.sdp_meta.gold_sync import expand_gold_variables, gold_sync_filter, gold_sync_rules

    raw_targets = doc.get("targets") or {}
    if not isinstance(pipes, dict) or not isinstance(tasks, list):
        return ["Gold pipelines must be a mapping and job tasks must be a list"]
    errors = []
    checked_models = []
    for name in _gold_target_names(doc, target):
        label = f"Target {name!r}: "
        try:
            effective, effective_tasks = effective_gold_workflow(pipes, tasks, doc, name)
        except ValueError as exc:
            errors.append(f"{label}{exc}")
            continue
        errors.extend(label + error for error in _gold_workflow_errors(
            effective, effective_tasks, standalone=standalone
        ))
        target_doc = raw_targets.get(name) or {}
        try:
            resolve = _gold_variable_resolver(bundle_dir, variables, doc, name)

            def setting(key):
                value = resolve(key)
                if isinstance(value, str):
                    return expand_gold_variables(value, resolve, (key,), bundle_target=name)
                return value

            settings = tuple(setting(key) for key in ("gold_models_path", "gold_target_schema", "uc_catalog_name"))
            rules = gold_sync_rules(bundle_dir.resolve(), doc, target_doc, resolve_variable=resolve, bundle_target=name)
        except ValueError as exc:
            errors.append(f"{label}{exc}")
            continue
        model_context = (settings, rules)
        if model_context not in checked_models:
            checked_models.append(model_context)
            excluded = gold_sync_filter(bundle_dir.resolve(), doc, target_doc, rules=rules)
            errors.extend(label + error for error in _gold_model_errors(
                bundle_dir, *settings, standalone=standalone, excluded_from_sync=excluded,
            ))
    return list(dict.fromkeys(errors))


def _gold_base_workflow(doc, fallback_pipes, fallback_tasks):
    """Prefer the actual DAB resources when the bundle declares includes."""
    resources = doc.get("resources")
    if resources is None and "include" not in doc:  # Older minimal SDP-META bundles/tests.
        return fallback_pipes, fallback_tasks
    resources = resources or {}
    if not isinstance(resources, dict):
        return None, None
    jobs = resources.get("jobs") or {}
    job = jobs.get("pipelines") if isinstance(jobs, dict) else None
    tasks = (job.get("tasks") or []) if isinstance(job, dict) else []
    return resources.get("pipelines") or {}, tasks


def _gold_resources_declared(doc):
    for section in (doc, *(doc.get("targets") or {}).values()):
        pipelines, tasks = _gold_base_workflow(section, {}, [])
        if "gold" in pipelines or any(task.get("task_key") == "gold" for task in tasks):
            return True
    return False


def _gold_enabled_or_standalone(variables):
    return _var_default(variables, "gold_enabled") is True or _var_default(variables, "layer") == "gold"


def _onboarding_quality_environments(rows: List[Dict[str, Any]]) -> List[str]:
    """Find explicit environment suffixes when the bundle has no target names."""
    prefixes = tuple(
        prefix
        for layer in ("bronze", "silver")
        for prefix in (
            quality_rules_path_field(layer, ""),
            f"{layer}_data_quality_expectations_json_",
            f"{layer}_database_quarantine_",
            f"{layer}_catalog_quarantine_",
            f"{layer}_quarantine_table_path_",
            f"{layer}_database_",
        )
    )
    environments = set()
    for row in rows:
        for field_name in row:
            if not isinstance(field_name, str):
                continue
            for prefix in prefixes:
                # The quarantine database prefix must match before the main one.
                if field_name.startswith(prefix):
                    suffix = field_name[len(prefix):]
                    if suffix:
                        environments.add(suffix)
                    break
    return sorted(environments)


def _sdp_meta_sanity_checks(
    bundle_dir: Path,
    target: Optional[str] = None,
    *,
    warnings: Optional[List[str]] = None,
) -> List[str]:
    """sdp-meta-specific checks layered on top of `databricks bundle validate`.

    Returns a list of human-readable error strings (empty list = all good).
    These checks are all static: no workspace calls.
    """
    from databricks.labs.sdp_meta.gold_bundle_config import (
        effective_gold_workflow,
        load_gold_bundle_config,
        parse_bundle_yaml,
    )

    errors: List[str] = []
    warning_messages = warnings if warnings is not None else []
    conf_dir = bundle_dir / "conf"
    resources_dir = bundle_dir / "resources"

    # databricks.yml itself: catch un-filled `<your-...>` placeholders that
    # users may have introduced by uncommenting the run_as block (or any
    # other guidance comment we ship with placeholder values). PyYAML drops
    # comments at parse time, so this only fires once a user actually
    # uncomments and forgets to substitute their real value.
    databricks_yml = bundle_dir / "databricks.yml"
    db_yml_doc: Dict[str, Any] = {}
    if databricks_yml.is_file():
        try:
            db_yml_doc = parse_bundle_yaml(databricks_yml.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            errors.append(f"databricks.yml: invalid YAML ({exc})")
            db_yml_doc = {}
        if not isinstance(db_yml_doc, dict):
            errors.append("databricks.yml: expected a mapping at the top level")
            db_yml_doc = {}
        if db_yml_doc:
            for dotted_field, value in _find_yaml_placeholders(db_yml_doc):
                errors.append(
                    f"databricks.yml: field `{dotted_field}` is still the "
                    f"placeholder {value!r}. Replace it with a real value "
                    "before deploying (e.g. uncomment + fill in run_as."
                    "service_principal_name with your prod service principal "
                    "application_id)."
                )

    variables_yml = resources_dir / "variables.yml"
    if not variables_yml.is_file():
        errors.append(f"Missing {variables_yml.relative_to(bundle_dir)}")
        return errors

    try:
        variables_doc = parse_bundle_yaml(variables_yml.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        errors.append(f"{variables_yml.relative_to(bundle_dir)}: invalid YAML ({exc})")
        return errors
    if not isinstance(variables_doc, dict) or not isinstance(variables_doc.get("variables", {}), dict):
        return errors + ["variables.yml: expected a variables mapping"]

    variables = variables_doc.get("variables", {}) or {}
    local_gold = _gold_enabled_or_standalone(variables)
    root_variables = db_yml_doc.get("variables")
    root_gold = isinstance(root_variables, dict) and _gold_enabled_or_standalone(root_variables)
    merged_gold_resources = False
    if local_gold or root_gold or "include" in db_yml_doc or "resources" in db_yml_doc:
        try:
            merged = load_gold_bundle_config(bundle_dir, db_yml_doc)
            merged_variables = merged.get("variables") or {}
            merged_gold_resources = _gold_resources_declared(merged)
            if "include" in merged or "resources" in merged or root_gold:
                merged_gold = _gold_enabled_or_standalone(merged_variables)
                if (local_gold or root_gold) and _var_default(merged_variables, "gold_enabled") is not True:
                    return errors + ["The merged bundle does not enable Gold; check included variable definitions"]
                if merged_gold or local_gold or merged_gold_resources:
                    db_yml_doc, variables = merged, merged_variables
        except (OSError, ValueError, yaml.YAMLError) as exc:
            if local_gold or root_gold:
                return errors + [f"Cannot read included Gold bundle configuration: {exc}"]
            # Keep the existing non-Gold checks and let the DAB CLI report
            # include/configuration issues outside the Gold contract.

    raw_targets = db_yml_doc.get("targets") or {}
    if not isinstance(raw_targets, dict):
        errors.append("databricks.yml: `targets` must be a mapping")
        targets: Dict[str, Any] = {}
    else:
        targets = raw_targets
        for target_name, target_doc in targets.items():
            if not isinstance(target_doc, dict):
                errors.append(
                    f"databricks.yml: target `{target_name}` must be a mapping"
                )

    # Match Databricks bundle target precedence when --target is omitted:
    # current/legacy environment selection, declared default, then an only
    # configured target. Ownership and split-job checks still walk every
    # target unless the caller selected one via `--target` or environment.
    if target is None:
        target = (
            os.environ.get("DATABRICKS_BUNDLE_TARGET")
            or os.environ.get("DATABRICKS_BUNDLE_ENV")
        )
    requested_target = target
    if target is None:
        default_targets = [
            target_name
            for target_name, target_doc in targets.items()
            if isinstance(target_doc, dict) and target_doc.get("default") is True
        ]
        if len(default_targets) > 1:
            errors.append(
                "databricks.yml: multiple targets are marked `default: true`: "
                f"{sorted(default_targets)}"
            )
        elif len(default_targets) == 1:
            target = default_targets[0]
        elif len(targets) == 1:
            target = next(iter(targets))

    def _default(name: str):
        return _resolved_variable(variables, db_yml_doc, name, target)

    gold_enabled = _default("gold_enabled")
    if gold_enabled is not None and not isinstance(gold_enabled, bool):
        errors.append(
            "variables.yml: `gold_enabled` must be the immutable boolean "
            "recorded when the bundle was scaffolded"
        )
    for target_name, target_doc in targets.items():
        target_variables = (
            target_doc.get("variables") if isinstance(target_doc, dict) else None
        )
        if isinstance(target_variables, dict):
            immutable = {"gold_enabled"}
            if _var_default(variables, "layer") == "gold":
                immutable.add("layer")
            for name in sorted(immutable & target_variables.keys()):
                errors.append(f"databricks.yml: target `{target_name}` overrides immutable `{name}`")

    if _var_default(variables, "layer") == "gold":
        if gold_enabled is not True:
            errors.append("Standalone Gold bundles require `gold_enabled=true`")
        try:
            fallback_pipes, fallback_tasks = {}, []
            if "resources" not in db_yml_doc and "include" not in db_yml_doc:
                document = parse_bundle_yaml((resources_dir / "sdp_meta_pipelines.yml").read_text(encoding="utf-8"))
                resources = document["resources"]
                fallback_pipes, fallback_tasks = resources["pipelines"], resources["jobs"]["pipelines"]["tasks"]
            gold_pipes, gold_tasks = _gold_base_workflow(db_yml_doc, fallback_pipes, fallback_tasks)
            return errors + _gold_errors_across_targets(
                bundle_dir, gold_pipes, gold_tasks,
                variables, db_yml_doc, requested_target, standalone=True,
            )
        except (OSError, KeyError, TypeError, ValueError, yaml.YAMLError) as exc:
            return errors + [f"Invalid standalone Gold resources: {exc}"]

    if gold_enabled is True and target is None and targets:
        # Without a selected/default target there is no single effective
        # workflow, onboarding file, or set of variable values to validate.
        shared_errors = set(errors)
        for name in sorted(name for name, spec in targets.items() if isinstance(spec, dict)):
            label = f"Target {name!r}: "
            errors.extend(
                error if error.startswith(label) else label + error
                for error in _sdp_meta_sanity_checks(bundle_dir, name, warnings=warning_messages)
                if error not in shared_errors
            )
        return list(dict.fromkeys(errors))

    onboarding_by_file: Dict[Optional[str], List[Dict[str, Any]]] = {}

    def _onboarding_flows(file_name: Optional[str]) -> List[Dict[str, Any]]:
        if file_name in onboarding_by_file:
            return onboarding_by_file[file_name]
        flows: List[Dict[str, Any]] = []
        onboarding_by_file[file_name] = flows
        if not file_name:
            errors.append("variables.yml: `onboarding_file_name` has no default value")
            return flows

        onboarding_path = conf_dir / file_name
        rel = onboarding_path.relative_to(bundle_dir)
        if not onboarding_path.is_file():
            errors.append(
                f"Onboarding file {rel} referenced by variables.yml is missing"
            )
            return flows
        try:
            onboarding_doc = _load_yaml_or_json(onboarding_path)
        except (yaml.YAMLError, json.JSONDecodeError) as exc:
            errors.append(f"{rel}: invalid {onboarding_path.suffix} ({exc})")
            return flows
        if onboarding_doc is None:
            return flows
        if not isinstance(onboarding_doc, list):
            errors.append(f"{rel}: expected a list of flow dicts at the top level")
            return flows

        flows.extend(flow for flow in onboarding_doc if isinstance(flow, dict))
        for flow_id, dotted_field, value in _find_edit_me_placeholders(onboarding_doc):
            errors.append(
                f"{rel}: flow data_flow_id={flow_id!r} field "
                f"`{dotted_field}` is still the placeholder "
                f"{value!r}. Replace it with a real value before deploying."
            )
        for flow in flows:
            # A Silver-only row does not read its source, so skip the Bronze check.
            layers = ("bronze", "silver") if flow.get("bronze_table") else ("silver",)
            for layer in layers:
                errors.extend(
                    f"{rel}: {message}"
                    for message in kafka_subscription_errors(flow, layer)
                )
        return flows

    onboarding_file_name = _default("onboarding_file_name")
    onboarding_flows = _onboarding_flows(onboarding_file_name)
    groups_in_file = {flow.get("data_flow_group") for flow in onboarding_flows}

    # The generated onboarding job uses ${bundle.target} as its env. With no
    # resolved target, check each declared target's own file, or infer explicit
    # envs from the onboarding fields if there are no declared targets.
    quality_envs: List[Optional[str]]
    if target is not None:
        quality_envs = [target]
    elif targets:
        quality_envs = [
            name for name in targets if isinstance(name, str)
        ] or _onboarding_quality_environments(onboarding_flows) or [None]
    else:
        # None is safe only when there are no scoped fields to mix.
        quality_envs = _onboarding_quality_environments(onboarding_flows) or [None]

    supported_engines = available_quality_engines()
    for env in quality_envs:
        file_name = _resolved_variable(variables, db_yml_doc, "onboarding_file_name", env)
        flows = _onboarding_flows(file_name)
        if not flows:
            continue
        location = f"conf/{file_name}" + (f" (env={env!r})" if env is not None else "")
        errors.extend(
            f"{location}: {message}"
            for message in collect_quality_configuration_errors(
                flows, env=env, uc_enabled=True, supported_engines=supported_engines
            )
        )

    if gold_enabled is True:
        expected_silver_database = f"{_default('uc_catalog_name')}.{_default('silver_target_schema')}"
        for flow in onboarding_flows:
            flow_id = flow.get("data_flow_id")
            for key, value in flow.items():
                match = re.match(r"^silver_database_(?!quarantine_)(.+)$", key)
                if not match or not value:
                    continue
                sibling_catalog = flow.get(f"silver_catalog_{match.group(1)}")
                actual_silver_database = str(value)
                if sibling_catalog and "." not in actual_silver_database:
                    actual_silver_database = f"{sibling_catalog}.{actual_silver_database}"
                if actual_silver_database != expected_silver_database:
                    warning_messages.append(
                        f"conf/{onboarding_file_name}: flow data_flow_id={flow_id!r} field "
                        f"`{key}` resolves to {actual_silver_database!r}, but the Gold pipeline "
                        f"reads Silver from {expected_silver_database!r}. "
                        "Gold may not see the table written by onboarding "
                        "(compared against variables.yml defaults)."
                    )

    sdp_meta_dep = _default("sdp_meta_dependency")
    wheel_source = _default("wheel_source")
    if sdp_meta_dep == "__SET_ME__" or not sdp_meta_dep:
        errors.append(
            "variables.yml: `sdp_meta_dependency` is still the `__SET_ME__` "
            "sentinel. Replace it with either a PyPI coordinate (e.g. "
            "`databricks-labs-sdp-meta==0.2.0`) or a UC-volume wheel path "
            "(produced by `databricks labs sdp-meta bundle-prepare-wheel`)."
        )
    elif wheel_source == "volume_path" and not sdp_meta_dep.startswith("/Volumes/"):
        errors.append(
            f"variables.yml: wheel_source=volume_path but `sdp_meta_dependency` "
            f"({sdp_meta_dep!r}) does not start with `/Volumes/`. Run "
            "`databricks labs sdp-meta bundle-prepare-wheel` to upload the "
            "wheel, then paste the printed path here."
        )
    elif wheel_source == "pypi" and sdp_meta_dep.startswith("/Volumes/"):
        errors.append(
            f"variables.yml: wheel_source=pypi but `sdp_meta_dependency` "
            f"({sdp_meta_dep!r}) is a `/Volumes/` path. Either change "
            "wheel_source to `volume_path` or replace the dependency with a "
            "PyPI coordinate."
        )

    layer = _default("layer")
    pipeline_mode = _default("pipeline_mode") or "split"
    pipelines_yml = resources_dir / "sdp_meta_pipelines.yml"
    if not pipelines_yml.is_file():
        errors.append(f"Missing {pipelines_yml.relative_to(bundle_dir)}")
    else:
        try:
            pipelines_doc = parse_bundle_yaml(pipelines_yml.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            errors.append(f"{pipelines_yml.relative_to(bundle_dir)}: invalid YAML ({exc})")
            pipelines_doc = {}

        resources = pipelines_doc.get("resources") or {}
        pipes = resources.get("pipelines") or {}
        pipeline_job = (resources.get("jobs") or {}).get("pipelines") or {}
        all_tasks = pipeline_job.get("tasks") or []
        base_pipes, base_tasks = pipes, all_tasks
        if gold_enabled is True:
            base_pipes, base_tasks = _gold_base_workflow(db_yml_doc, pipes, all_tasks)
            try:
                # The base job need not be runnable on its own; its task
                # fragments can be completed by the selected target.
                pipes, all_tasks = effective_gold_workflow(
                    base_pipes, base_tasks, db_yml_doc, target,
                )
            except ValueError as exc:
                return errors + [str(exc)]
        sdp_pipes = {
            key: spec for key, spec in pipes.items() if key != "gold"
        }
        configured = {
            key: spec
            for key, spec in sdp_pipes.items()
            if isinstance(spec, dict) and isinstance(spec.get("configuration"), dict)
        }
        if sdp_pipes and not configured:
            # Keep compatibility with old/minimal bundles whose resource stubs
            # predate per-pipeline configuration. Fully rendered #446 bundles
            # use the configuration-driven validator below.
            errors.extend(_legacy_topology_errors(layer, pipeline_mode, sdp_pipes))
            dataflow_group = _default("dataflow_group")
            if dataflow_group and dataflow_group not in groups_in_file:
                errors.append(
                    f"dataflow_group `{dataflow_group}` (from variables.yml) "
                    "is not used by any onboarding flow; flows use: "
                    f"{sorted(g for g in groups_in_file if g)}"
                )
        else:
            if not sdp_pipes:
                errors.append("sdp_meta_pipelines.yml defines no pipeline resources")
            for key in sorted(set(sdp_pipes) - set(configured)):
                errors.append(
                    f"Pipeline `{key}` has no `configuration` mapping and cannot "
                    "be validated as an sdp-meta pipeline"
                )

            pipeline_layers: Dict[str, str] = {}
            for key, spec in configured.items():
                config = spec["configuration"]
                if not spec.get("schema"):
                    errors.append(
                        f"Pipeline `{key}` is missing its target `schema`"
                    )
                if not config.get("sdp_meta_dependency"):
                    errors.append(
                        f"Pipeline `{key}` is missing configuration "
                        "`sdp_meta_dependency`"
                    )
                pipeline_layer = config.get("layer")
                if pipeline_layer not in ("bronze", "silver", "bronze_silver"):
                    errors.append(
                        f"Pipeline `{key}` configuration.layer must be one of "
                        "bronze, silver, bronze_silver"
                    )
                    continue
                pipeline_layers[key] = pipeline_layer
                required_prefixes = (
                    ("bronze", "silver")
                    if pipeline_layer == "bronze_silver"
                    else (pipeline_layer,)
                )
                resolved_groups = []
                for prefix in required_prefixes:
                    table_key = f"{prefix}.dataflowspecTable"
                    group_key = f"{prefix}.group"
                    if not config.get(table_key):
                        errors.append(
                            f"Pipeline `{key}` ({pipeline_layer}) is missing "
                            f"configuration `{table_key}`"
                        )
                    raw_group = config.get(group_key)
                    if not raw_group:
                        errors.append(
                            f"Pipeline `{key}` ({pipeline_layer}) is missing "
                            f"configuration `{group_key}`"
                        )
                        continue
                    group = _resolve_bundle_reference(
                        raw_group, variables, db_yml_doc, target
                    )
                    resolved_groups.append(group)
                    if group not in groups_in_file:
                        errors.append(
                            f"Pipeline `{key}` references {group_key}={group!r}, "
                            "which is not used by any onboarding flow; flows use: "
                            f"{sorted(g for g in groups_in_file if g)}"
                        )
                    has_layer_row = any(
                        flow.get("data_flow_group") == group
                        and any(
                            field.startswith(f"{prefix}_database_")
                            and not field.startswith(
                                f"{prefix}_database_quarantine_"
                            )
                            and value
                            for field, value in flow.items()
                        )
                        and flow.get(f"{prefix}_table")
                        for flow in onboarding_flows
                    )
                    if group in groups_in_file and not has_layer_row:
                        errors.append(
                            f"Pipeline `{key}` references {group_key}={group!r}, "
                            f"but that group has no {prefix} onboarding row with "
                            f"`{prefix}_database_<environment>` and "
                            f"`{prefix}_table`"
                        )
                if len(set(resolved_groups)) > 1:
                    errors.append(
                        f"Pipeline `{key}` uses different bronze/silver groups "
                        f"{resolved_groups}; a combined pipeline must use one group"
                    )
            errors.extend(
                _pipeline_ownership_errors_across_targets(
                    {key: spec for key, spec in base_pipes.items() if key != "gold"},
                    variables, db_yml_doc, requested_target, include_base=gold_enabled is not True,
                )
            )

            required_onboarding_layers = set()
            for pipeline_layer in pipeline_layers.values():
                if pipeline_layer == "bronze_silver":
                    required_onboarding_layers.update(("bronze", "silver"))
                else:
                    required_onboarding_layers.add(pipeline_layer)
            configured_onboarding_layers = (
                {"bronze", "silver"}
                if layer == "bronze_silver"
                else {layer} if layer in ("bronze", "silver") else set()
            )
            missing_onboarding_layers = (
                required_onboarding_layers - configured_onboarding_layers
            )
            if missing_onboarding_layers:
                errors.append(
                    f"Onboarding layer={layer!r} does not cover pipeline layer(s) "
                    f"{sorted(missing_onboarding_layers)}"
                )

            onboarding_job_yml = (
                resources_dir / "sdp_meta_onboarding_job.yml"
            )
            if not onboarding_job_yml.is_file():
                errors.append(
                    f"Missing {onboarding_job_yml.relative_to(bundle_dir)}"
                )
            else:
                try:
                    onboarding_job_doc = (
                        yaml.safe_load(onboarding_job_yml.read_text()) or {}
                    )
                except yaml.YAMLError as exc:
                    errors.append(
                        f"{onboarding_job_yml.relative_to(bundle_dir)}: "
                        f"invalid YAML ({exc})"
                    )
                    onboarding_job_doc = {}
                onboarding_tasks = (
                    (((onboarding_job_doc.get("resources") or {}).get("jobs") or {})
                     .get("onboarding") or {}).get("tasks") or []
                )
                onboard_task = next(
                    (
                        task for task in onboarding_tasks
                        if isinstance(task, dict)
                        and task.get("task_key") == "onboard_dataflowspecs"
                    ),
                    {},
                )
                named_parameters = (
                    (onboard_task.get("python_wheel_task") or {})
                    .get("named_parameters") or {}
                )
                for required_layer in required_onboarding_layers:
                    parameter = f"{required_layer}_dataflowspec_table"
                    if not named_parameters.get(parameter):
                        errors.append(
                            "Onboarding task `onboard_dataflowspecs` is missing "
                            f"named parameter `{parameter}` required by configured "
                            "pipelines"
                        )

            tasks = all_tasks
            if configured and not isinstance(tasks, list):
                errors.append("Job `pipelines.tasks` must be a list")
                tasks = []
            task_by_key = {
                task.get("task_key"): task
                for task in tasks
                if isinstance(task, dict) and task.get("task_key")
            }
            errors.extend(_task_dependency_errors(task_by_key))
            refs: Dict[str, List[str]] = {}
            for task_key, task in task_by_key.items():
                pipeline_task = task.get("pipeline_task")
                if "pipeline_task" in task and not isinstance(pipeline_task, dict):
                    errors.append(
                        f"Job task `{task_key}` has malformed `pipeline_task`; "
                        "expected a mapping"
                    )
                elif isinstance(pipeline_task, dict) or _pipeline_reference(task):
                    ref = _pipeline_reference(task)
                    if not ref:
                        errors.append(
                            f"Job task `{task_key}` must reference a pipeline as "
                            "`${resources.pipelines.<key>.id}`"
                        )
                    else:
                        refs.setdefault(ref, []).append(task_key)
                        if ref not in pipes:
                            errors.append(
                                f"Job task `{task_key}` references unknown pipeline `{ref}`"
                            )
                dependencies = set(_task_dependency_keys(task))
                unknown_dependencies = dependencies - set(task_by_key)
                if unknown_dependencies:
                    errors.append(
                        f"Job task `{task_key}` depends on unknown task(s) "
                        f"{sorted(unknown_dependencies)}"
                    )

            reported_cycles: set[Tuple[str, ...]] = set()
            for task_key in task_by_key:
                _, cycles = _transitive_dependencies(task_key, task_by_key)
                for cycle in cycles:
                    cycle_nodes = cycle[:-1]
                    rotations = [
                        tuple(cycle_nodes[i:] + cycle_nodes[:i])
                        for i in range(len(cycle_nodes))
                    ]
                    canonical = min(rotations)
                    if canonical in reported_cycles:
                        continue
                    reported_cycles.add(canonical)
                    errors.append(
                        "Job `pipelines` contains a dependency cycle: "
                        + " -> ".join(cycle)
                    )

            for key in configured:
                count = len(refs.get(key, []))
                if count != 1:
                    errors.append(
                        f"Pipeline `{key}` must be referenced by exactly one task "
                        f"in job `pipelines`; found {count}"
                    )

            errors.extend(
                _split_dependency_errors_across_targets(
                    base_pipes,
                    base_tasks if gold_enabled is True else tasks,
                    variables,
                    db_yml_doc,
                    requested_target,
                    gold_merge=gold_enabled is True,
                )
            )

        if not isinstance(all_tasks, list):
            all_tasks = []
        gold_tasks = [
            task
            for task in all_tasks
            if isinstance(task, dict) and task.get("task_key") == "gold"
        ]
        has_gold_resources = merged_gold_resources or "gold" in pipes or bool(gold_tasks)
        if gold_enabled is None and has_gold_resources:
            errors.append(
                "variables.yml: Gold resources require the immutable "
                "`gold_enabled=true` scaffold marker"
            )
        if gold_enabled is False and has_gold_resources:
            errors.append(
                "variables.yml: immutable `gold_enabled=false` conflicts with "
                "Gold pipeline/task resources; re-scaffold the bundle or remove "
                "the inconsistent Gold resources"
            )

        if gold_enabled is True:
            errors.extend(_gold_errors_across_targets(
                bundle_dir, base_pipes, base_tasks, variables, db_yml_doc, requested_target
            ))

    return errors


def bundle_validate(
    cmd: BundleValidateCommand, *, output: Optional[TextIO] = None
) -> int:
    """Run `databricks bundle validate` plus sdp-meta sanity checks.

    Exit code is:
      - 0 if both the Databricks validator and the sdp-meta checks pass.
      - non-zero if either fails (Databricks exit code takes precedence).
    """
    bundle_dir = Path(cmd.bundle_dir).resolve()
    if not (bundle_dir / "databricks.yml").is_file():
        print(
            f"ERROR: {bundle_dir} does not look like a bundle (no databricks.yml)",
            file=output,
        )
        return 2

    warnings: List[str] = []
    errors = _sdp_meta_sanity_checks(
        bundle_dir, target=cmd.target, warnings=warnings
    )
    if warnings:
        print("sdp-meta sanity check warnings:", file=output)
        for warning in dict.fromkeys(warnings):
            print(f"  - {warning}", file=output)
    if errors:
        print("sdp-meta sanity checks FAILED:", file=output)
        for err in errors:
            print(f"  - {err}", file=output)
    else:
        print("sdp-meta sanity checks: OK", file=output)

    databricks_cli = _resolve_databricks_cli()
    argv = [databricks_cli, "bundle", "validate"]
    if cmd.target:
        argv.extend(["--target", cmd.target])
    if cmd.profile:
        argv.extend(["--profile", cmd.profile])

    result = _run(
        argv,
        cwd=bundle_dir,
        check=False,
        capture_output=output is not None,
    )
    _write_process_output(result, output)

    if result.returncode == 0 and not errors:
        print("\nAll checks passed.", file=output)
        return 0
    if result.returncode != 0:
        return result.returncode
    return 1


# ---------------------------------------------------------------------------
# bundle add-pipeline
# ---------------------------------------------------------------------------

_BUNDLE_RESOURCE_KEY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


@dataclass
class PipelineSpec:
    """One independently configured sdp-meta pipeline topology."""

    name: str
    layer: str
    dataflow_group: str
    pipeline_mode: str = "split"
    bronze_target_schema: Optional[str] = None
    silver_target_schema: Optional[str] = None

    def __post_init__(self) -> None:
        if not _BUNDLE_RESOURCE_KEY_RE.fullmatch(self.name):
            raise ValueError(
                "pipeline name must start with a letter and contain only "
                "letters, numbers, and underscores"
            )
        if self.layer not in ("bronze", "silver", "bronze_silver"):
            raise ValueError("layer must be one of: bronze, silver, bronze_silver")
        if self.pipeline_mode not in ("split", "combined"):
            raise ValueError("pipeline_mode must be one of: split, combined")
        if self.layer != "bronze_silver" and self.pipeline_mode != "split":
            raise ValueError(
                "pipeline_mode=combined is only valid with layer=bronze_silver"
            )
        if not str(self.dataflow_group).strip():
            raise ValueError("dataflow_group must be non-empty")
        if self.bronze_target_schema:
            validate_uc_identifier(
                self.bronze_target_schema, kind="bronze_target_schema"
            )
        if self.silver_target_schema:
            validate_uc_identifier(
                self.silver_target_schema, kind="silver_target_schema"
            )


@dataclass
class BundleAddPipelineCommand:
    """Parameters for `databricks labs sdp-meta bundle-add-pipeline`."""

    bundle_dir: str = "."
    pipeline: Optional[PipelineSpec] = None
    dry_run: bool = False


def _pipeline_resource(
    *,
    display_name: str,
    layer: str,
    group: str,
    schema: str,
    bronze_target_schema: Optional[str] = None,
    silver_target_schema: Optional[str] = None,
) -> Dict[str, Any]:
    config: Dict[str, Any] = {
        "layer": layer,
        "sdp_meta_dependency": "${var.sdp_meta_dependency}",
    }
    if layer in ("bronze", "bronze_silver"):
        config.update({
            "bronze.dataflowspecTable": (
                "${var.uc_catalog_name}.${var.sdp_meta_schema}."
                "${var.bronze_dataflowspec_table}"
            ),
            "bronze.group": group,
        })
    if layer in ("silver", "bronze_silver"):
        config.update({
            "silver.dataflowspecTable": (
                "${var.uc_catalog_name}.${var.sdp_meta_schema}."
                "${var.silver_dataflowspec_table}"
            ),
            "silver.group": group,
        })
    if bronze_target_schema:
        config["sdp_meta.bronzeTargetSchema"] = bronze_target_schema
    if silver_target_schema:
        config["sdp_meta.silverTargetSchema"] = silver_target_schema
    return {
        "name": f"${{bundle.name}} - {display_name}",
        "tags": {"sdp_meta": "${var.sdp_meta_version}"},
        "catalog": "${var.uc_catalog_name}",
        "schema": schema,
        "development": "${var.development_enabled}",
        "photon": "${var.photon_enabled}",
        "serverless": "${var.serverless}",
        "libraries": [{
            "notebook": {
                "path": "${workspace.file_path}/notebooks/init_sdp_meta_pipeline"
            }
        }],
        "configuration": config,
    }


def _pipeline_entries(spec: PipelineSpec) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    bronze_schema = spec.bronze_target_schema or "${var.bronze_target_schema}"
    silver_schema = spec.silver_target_schema or "${var.silver_target_schema}"
    resources: Dict[str, Any] = {}
    tasks: List[Dict[str, Any]] = []

    def add(layer: str, schema: str, depends_on: Optional[str] = None) -> str:
        key = f"{spec.name}_{layer}"
        resources[key] = _pipeline_resource(
            display_name=f"{spec.name} - {layer.replace('_', '+')}",
            layer=layer,
            group=spec.dataflow_group,
            schema=schema,
            bronze_target_schema=(
                bronze_schema if layer in ("bronze", "bronze_silver") else None
            ),
            silver_target_schema=(
                silver_schema if layer in ("silver", "bronze_silver") else None
            ),
        )
        task: Dict[str, Any] = {
            "task_key": key,
            "pipeline_task": {
                "pipeline_id": f"${{resources.pipelines.{key}.id}}",
                "full_refresh": False,
            },
        }
        if depends_on:
            task["depends_on"] = [{"task_key": depends_on}]
        tasks.append(task)
        return key

    if spec.layer == "bronze":
        add("bronze", bronze_schema)
    elif spec.layer == "silver":
        add("silver", silver_schema)
    elif spec.pipeline_mode == "combined":
        add("bronze_silver", bronze_schema)
    else:
        bronze_key = add("bronze", bronze_schema)
        add("silver", silver_schema, depends_on=bronze_key)
    return resources, tasks


def _wire_split_pipeline_dependencies(
    pipelines: Dict[str, Any],
    tasks: List[Dict[str, Any]],
    new_pipeline_keys: Set[str],
    variables: Dict[str, Any],
    databricks_doc: Dict[str, Any],
) -> None:
    """Wire intentional same-group bronze/silver owners in execution order."""
    tasks_by_pipeline = {}
    for task in tasks:
        if not isinstance(task, dict):
            continue
        pipeline_ref = _pipeline_reference(task)
        if pipeline_ref:
            tasks_by_pipeline[pipeline_ref] = task

    split_pairs = set()
    target_names = [None] + list(
        (databricks_doc.get("targets") or {}).keys()
    )
    for target_name in target_names:
        owners: Dict[Tuple[str, str], str] = {}
        effective_pipelines = _effective_pipeline_resources(
            pipelines,
            databricks_doc,
            target_name,
        )
        for key, spec in effective_pipelines.items():
            if not isinstance(spec, dict):
                continue
            config = _pipeline_configuration(spec)
            layer = config.get("layer")
            if layer not in ("bronze", "silver"):
                continue
            group = _resolve_bundle_reference(
                config.get(f"{layer}.group"),
                variables,
                databricks_doc,
                target_name,
            )
            if group:
                owners[(layer, str(group))] = key
        for group in {group for _layer, group in owners}:
            bronze_key = owners.get(("bronze", group))
            silver_key = owners.get(("silver", group))
            if bronze_key and silver_key:
                split_pairs.add((bronze_key, silver_key))

    for bronze_key, silver_key in sorted(split_pairs):
        if (
            not {bronze_key, silver_key}.intersection(new_pipeline_keys)
        ):
            continue
        bronze_task = tasks_by_pipeline.get(bronze_key)
        silver_task = tasks_by_pipeline.get(silver_key)
        if not bronze_task or not silver_task:
            continue
        bronze_task_key = bronze_task.get("task_key")
        dependencies = silver_task.get("depends_on")
        if dependencies is None:
            dependencies = []
            silver_task["depends_on"] = dependencies
        elif not isinstance(dependencies, list):
            raise ValueError(
                f"Job task {silver_task.get('task_key')!r} has malformed "
                "`depends_on`; expected a list"
            )
        if bronze_task_key and not any(
            isinstance(dep, dict)
            and dep.get("task_key") == bronze_task_key
            for dep in dependencies
        ):
            dependencies.append({"task_key": bronze_task_key})


def _onboarding_layer_updates(
    bundle_dir: Path,
    pipelines: Dict[str, Any],
    pipeline_spec: PipelineSpec,
    *,
    gold: bool = False,
) -> List[Tuple[Path, str]]:
    """Prepare variables/job updates so onboarding covers all pipeline layers."""
    variables_path = bundle_dir / "resources" / "variables.yml"
    onboarding_job_path = (
        bundle_dir / "resources" / "sdp_meta_onboarding_job.yml"
    )
    if not variables_path.is_file() or not onboarding_job_path.is_file():
        raise FileNotFoundError(
            "resources/variables.yml and resources/sdp_meta_onboarding_job.yml "
            "are required to add a pipeline"
        )

    from databricks.labs.sdp_meta.gold_bundle_config import parse_bundle_yaml, patch_bundle_yaml

    def read(path):
        text = path.read_bytes().decode("utf-8")
        original = parse_bundle_yaml(text) if gold else yaml.safe_load(text) or {}
        return text, original, copy.deepcopy(original) if gold else original

    def render(text, original, updated):
        return patch_bundle_yaml(text, original, updated) if gold else yaml.safe_dump(updated, sort_keys=False)

    variables_text, original_variables, variables_doc = read(variables_path)
    variables = variables_doc.get("variables") or {}
    current_layer = _var_default(variables, "layer")
    required = set()
    if current_layer == "bronze_silver":
        required.update(("bronze", "silver"))
    elif current_layer in ("bronze", "silver"):
        required.add(current_layer)
    for pipeline in pipelines.values():
        if not isinstance(pipeline, dict):
            continue
        pipeline_layer = _pipeline_configuration(pipeline).get("layer")
        if pipeline_layer == "bronze_silver":
            required.update(("bronze", "silver"))
        elif pipeline_layer in ("bronze", "silver"):
            required.add(pipeline_layer)
    onboarding_layer = (
        "bronze_silver" if required == {"bronze", "silver"}
        else next(iter(required), current_layer)
    )
    layer_node = variables.get("layer")
    if not isinstance(layer_node, dict):
        raise ValueError("resources/variables.yml: variable `layer` is missing")
    layer_node["default"] = onboarding_layer

    job_text, original_job, job_doc = read(onboarding_job_path)
    jobs = (job_doc.get("resources") or {}).get("jobs") or {}
    tasks = (jobs.get("onboarding") or {}).get("tasks") or []
    onboard_task = next(
        (
            task for task in tasks
            if isinstance(task, dict)
            and task.get("task_key") == "onboard_dataflowspecs"
        ),
        None,
    )
    if onboard_task is None:
        raise ValueError(
            "resources/sdp_meta_onboarding_job.yml is missing task "
            "`onboard_dataflowspecs`"
        )
    named_parameters = (
        onboard_task.setdefault("python_wheel_task", {})
        .setdefault("named_parameters", {})
    )
    named_parameters["onboard_layer"] = "${var.layer}"
    if "bronze" in required:
        named_parameters["bronze_dataflowspec_table"] = (
            "${var.bronze_dataflowspec_table}"
        )
    if "silver" in required:
        named_parameters["silver_dataflowspec_table"] = (
            "${var.silver_dataflowspec_table}"
        )
    updates = [
        (variables_path, render(variables_text, original_variables, variables_doc)),
        (onboarding_job_path, render(job_text, original_job, job_doc)),
    ]
    onboarding_path = _resolve_onboarding_path(bundle_dir, None, variables, require_local=gold)
    onboarding_rows = _load_existing_flows(onboarding_path)
    catalog = _var_default(variables, "uc_catalog_name") or "main"
    bronze_schema = (
        pipeline_spec.bronze_target_schema
        or _var_default(variables, "bronze_target_schema")
        or "sdp_meta_bronze"
    )
    silver_schema = (
        pipeline_spec.silver_target_schema
        or _var_default(variables, "silver_target_schema")
        or "sdp_meta_silver"
    )
    onboarding_ext = (
        "yml"
        if onboarding_path.suffix.lower() in (".yml", ".yaml")
        else "json"
    )
    changed = False
    silver_tables = []
    matched_rows = 0
    for row in onboarding_rows:
        if (
            not isinstance(row, dict)
            or row.get("data_flow_group") != pipeline_spec.dataflow_group
        ):
            continue
        matched_rows += 1
        original_row = dict(row)
        if pipeline_spec.layer in ("bronze", "bronze_silver"):
            bronze_table = (
                row.get("bronze_table")
                or row.get("silver_table")
                or (row.get("source_details") or {}).get("source_table")
            )
            if not bronze_table:
                raise ValueError(
                    f"Cannot add bronze pipeline for data_flow_group="
                    f"{pipeline_spec.dataflow_group!r}: flow "
                    f"{row.get('data_flow_id')!r} has no bronze_table, "
                    "silver_table, or source_details.source_table to use"
                )
            row.setdefault("bronze_table", bronze_table)
            row.setdefault("bronze_reader_options", {})
            row.setdefault("bronze_table_path_dev", "")
            row.setdefault("bronze_partition_columns", "")
            target = f"{catalog}.{bronze_schema}"
            previous_main = row.get("bronze_database_dev")
            if previous_main != target:
                row["bronze_database_dev"] = target
                changed = True
            if "bronze_database_quarantine_dev" in row:
                # Only follow the main schema when quarantine rows were still
                # routed alongside it; keep a user-isolated quarantine schema.
                current_quarantine = row.get("bronze_database_quarantine_dev")
                if not current_quarantine or current_quarantine == previous_main:
                    row["bronze_database_quarantine_dev"] = target
        if pipeline_spec.layer in ("silver", "bronze_silver"):
            silver_table = (
                row.get("silver_table")
                or row.get("bronze_table")
                or (row.get("source_details") or {}).get("source_table")
            )
            if not silver_table:
                raise ValueError(
                    f"Cannot add silver pipeline for data_flow_group="
                    f"{pipeline_spec.dataflow_group!r}: flow "
                    f"{row.get('data_flow_id')!r} has no silver_table, "
                    "bronze_table, or source_details.source_table to use"
                )
            row.setdefault("silver_table", silver_table)
            row.setdefault("silver_table_path_dev", "")
            row.setdefault("silver_partition_columns", "")
            row.setdefault(
                "silver_transformation_json_dev",
                (
                    "${workspace.file_path}/conf/"
                    f"silver_transformations.{onboarding_ext}"
                ),
            )
            if silver_table not in silver_tables:
                silver_tables.append(silver_table)
            target = f"{catalog}.{silver_schema}"
            previous_main = row.get("silver_database_dev")
            if previous_main != target:
                row["silver_database_dev"] = target
                changed = True
            if "silver_database_quarantine_dev" in row:
                current_quarantine = row.get("silver_database_quarantine_dev")
                if not current_quarantine or current_quarantine == previous_main:
                    row["silver_database_quarantine_dev"] = target
        if row != original_row:
            changed = True
    if matched_rows == 0:
        raise ValueError(
            "Cannot add pipeline for data_flow_group="
            f"{pipeline_spec.dataflow_group!r}: the onboarding file "
            f"{onboarding_path.name!r} contains no matching rows"
        )
    if changed:
        if onboarding_path.suffix.lower() in (".yml", ".yaml"):
            onboarding_text = yaml.safe_dump(onboarding_rows, sort_keys=False)
        else:
            onboarding_text = json.dumps(onboarding_rows, indent=2)
        updates.append((onboarding_path, onboarding_text))
    if silver_tables:
        transformations_path = (
            bundle_dir / "conf" / f"silver_transformations.{onboarding_ext}"
        )
        if transformations_path.is_file():
            transformations = _load_yaml_or_json(transformations_path) or []
        else:
            transformations = []
        if not isinstance(transformations, list):
            raise ValueError(
                f"{transformations_path.name}: expected a top-level list"
            )
        existing_tables = {
            row.get("target_table")
            for row in transformations
            if isinstance(row, dict)
        }
        for table in silver_tables:
            if table not in existing_tables:
                transformations.append({
                    "target_table": table,
                    "select_exp": ["*"],
                })
        if onboarding_ext == "yml":
            transformations_text = yaml.safe_dump(
                transformations, sort_keys=False
            )
        else:
            transformations_text = json.dumps(transformations, indent=2)
        updates.append((transformations_path, transformations_text))
    return updates


def _staged_gold_pipeline_errors(staged):
    """Check the actual staged DAB topology, including sibling and target task fragments."""
    from databricks.labs.sdp_meta.gold_bundle_config import effective_gold_workflow

    variables = staged.get("variables") or {}
    if _var_default(variables, "gold_enabled") is not True:
        return ["the merged bundle does not enable Gold; check included variable definitions"]
    if _var_default(variables, "layer") == "gold":
        return ["cannot add an SDP-META producer to a standalone Gold bundle"]

    pipes, tasks = _gold_base_workflow(staged, {}, [])
    targets = staged.get("targets") or {}
    errors = _pipeline_ownership_errors_across_targets(pipes, variables, staged, include_base=False)
    errors.extend(_split_dependency_errors_across_targets(pipes, tasks, variables, staged, None, gold_merge=True))
    for target in targets or [None]:
        target_doc = targets.get(target) or {}
        label = "Base" if target is None else f"Target {target!r}"
        if "gold_enabled" in (target_doc.get("variables") or {}):
            errors.append(f"{label} overrides immutable `gold_enabled`")
        effective_pipes, effective_tasks = effective_gold_workflow(pipes, tasks, staged, target)
        errors.extend(f"{label}: {error}" for error in _gold_workflow_errors(effective_pipes, effective_tasks))
    return list(dict.fromkeys(errors))


def bundle_add_pipeline(
    cmd: BundleAddPipelineCommand, *, output: Optional[TextIO] = None
) -> int:
    """Add one independently configured topology and its job task wiring."""
    from databricks.labs.sdp_meta.gold_bundle_config import (
        effective_gold_workflow,
        load_gold_bundle_config,
        parse_bundle_yaml,
        patch_bundle_yaml,
    )

    bundle_dir = Path(cmd.bundle_dir).resolve()
    if not (bundle_dir / "databricks.yml").is_file():
        print(
            f"ERROR: {bundle_dir} does not look like a bundle (no databricks.yml)",
            file=output,
        )
        return 2
    if cmd.pipeline is None:
        print("ERROR: pipeline specification is required", file=output)
        return 2

    pipelines_path = bundle_dir / "resources" / "sdp_meta_pipelines.yml"
    if not pipelines_path.is_file():
        print(
            "ERROR: resources/sdp_meta_pipelines.yml not found; run this command "
            "from a bundle scaffolded by bundle-init",
            file=output,
        )
        return 2
    try:
        pipelines_text = pipelines_path.read_bytes().decode("utf-8")
        original_doc = parse_bundle_yaml(pipelines_text)
        if not isinstance(original_doc, dict):
            raise ValueError(f"{pipelines_path.name}: expected a top-level mapping")
        doc = copy.deepcopy(original_doc)
        resources_doc = doc.setdefault("resources", {})
        if not isinstance(resources_doc, dict):
            raise ValueError(
                "sdp_meta_pipelines.yml: `resources` must be a mapping"
            )
        pipelines = resources_doc.setdefault("pipelines", {})
        jobs = resources_doc.setdefault("jobs", {})
        if not isinstance(pipelines, dict) or not isinstance(jobs, dict):
            raise ValueError(
                "sdp_meta_pipelines.yml: `resources.pipelines` and "
                "`resources.jobs` must be mappings"
            )
        pipeline_job = jobs.setdefault(
            "pipelines",
            {
                "name": "${bundle.name} - run pipelines",
                "description": (
                    "Runs the sdp-meta SDP Pipeline(s) end-to-end."
                ),
                "tasks": [],
            },
        )
        if not isinstance(pipeline_job, dict):
            raise ValueError(
                "sdp_meta_pipelines.yml: `resources.jobs.pipelines` "
                "must be a mapping"
            )
        tasks = pipeline_job.setdefault("tasks", [])
        if not isinstance(tasks, list):
            raise ValueError(
                "sdp_meta_pipelines.yml: "
                "`resources.jobs.pipelines.tasks` must be a list"
            )
    except (OSError, ValueError, yaml.YAMLError) as exc:
        print(
            f"ERROR: {exc}",
            file=output,
        )
        return 2

    new_resources, new_tasks = _pipeline_entries(cmd.pipeline)
    collisions = sorted(set(pipelines).intersection(new_resources))
    existing_task_keys = {
        task.get("task_key") for task in tasks if isinstance(task, dict)
    }
    task_collisions = sorted(
        task["task_key"] for task in new_tasks
        if task["task_key"] in existing_task_keys
    )
    if collisions or task_collisions:
        print(
            "ERROR: pipeline topology already exists; resource collisions="
            f"{collisions}, task collisions={task_collisions}",
            file=output,
        )
        return 2

    keys = list(new_resources)
    merged_pipelines = {**pipelines, **new_resources}
    try:
        variables_path = bundle_dir / "resources" / "variables.yml"
        variables_doc = _load_yaml_mapping(variables_path)
        variables = variables_doc.get("variables") or {}
        if not isinstance(variables, dict):
            raise ValueError(
                "variables.yml: `variables` must be a mapping"
            )
        databricks_doc = _load_yaml_mapping(
            bundle_dir / "databricks.yml"
        )
        gold_config = None
        locally_gold = (
            _gold_enabled_or_standalone(variables) or "gold" in pipelines
            or "gold" in existing_task_keys
        )
        if locally_gold or any(key in databricks_doc for key in ("include", "resources", "variables", "targets")):
            root = parse_bundle_yaml((bundle_dir / "databricks.yml").read_text(encoding="utf-8"))
            included_files = set()
            candidate = load_gold_bundle_config(bundle_dir, root, included_files=included_files)
            candidate_variables = candidate.get("variables") or {}
            if (locally_gold or _gold_enabled_or_standalone(candidate_variables)
                    or _gold_resources_declared(candidate)):
                if _var_default(candidate_variables, "layer") == "gold":
                    raise ValueError("cannot add an SDP-META producer to a standalone Gold bundle")
                if pipelines_path not in included_files or pipelines_path.resolve() != pipelines_path:
                    raise ValueError("Gold workflow requires resources/sdp_meta_pipelines.yml to be included "
                                     "and not a symlink")
                gold_config = candidate
                variables, databricks_doc = candidate_variables, candidate
                base_pipes, base_tasks = _gold_base_workflow(candidate, {}, [])
                original_jobs = ((original_doc.get("resources") or {}).get("jobs") or {})
                merged_jobs = ((candidate.get("resources") or {}).get("jobs") or {})
                if "pipelines" not in original_jobs and "pipelines" in merged_jobs:
                    pipeline_job.pop("name")
                    pipeline_job.pop("description")
                for target in [None, *(candidate.get("targets") or {})]:
                    existing_pipes, existing_tasks = effective_gold_workflow(base_pipes, base_tasks, candidate, target)
                    resource_conflicts = existing_pipes.keys() & new_resources.keys()
                    task_conflicts = {task["task_key"] for task in existing_tasks} & {
                        task["task_key"] for task in new_tasks
                    }
                    if resource_conflicts or task_conflicts:
                        raise ValueError(f"pipeline topology already exists for target {target!r}; "
                                         f"resource collisions={sorted(resource_conflicts)}, "
                                         f"task collisions={sorted(task_conflicts)}")
                merged_pipelines = {**base_pipes, **new_resources}

        # Fail closed on the entire merged topology, including every target
        # override. A pre-existing conflict must be repaired before another
        # pipeline can be added; otherwise this command would preserve an
        # already ambiguous ownership map.
        ownership_errors = _pipeline_ownership_errors_across_targets(
            merged_pipelines, variables, databricks_doc, include_base=gold_config is None,
        )
        if ownership_errors:
            for error in ownership_errors:
                print(
                    "ERROR: merged pipeline topology is invalid: "
                    f"{error}",
                    file=output,
                )
            return 2
        pending_tasks = tasks + new_tasks
        _wire_split_pipeline_dependencies(
            merged_pipelines,
            pending_tasks,
            set(new_resources),
            variables,
            databricks_doc,
        )
        if gold_config is not None:
            pipelines.update(new_resources)
            tasks.extend(new_tasks)
            pending = load_gold_bundle_config(bundle_dir, root, staged={
                pipelines_path: patch_bundle_yaml(pipelines_text, original_doc, doc),
            })
            _wire_gold_target_dependencies(doc, pending)
            pipeline_text = patch_bundle_yaml(pipelines_text, original_doc, doc)
            onboarding_updates = _onboarding_layer_updates(bundle_dir, merged_pipelines, cmd.pipeline, gold=True)
            updates = [(pipelines_path, pipeline_text), *onboarding_updates]
            for path, _ in updates:
                if path.resolve() != path or not _path_is_within(path, bundle_dir):
                    raise ValueError(f"cannot update symlinked or out-of-bundle path {path}")
            staged = load_gold_bundle_config(bundle_dir, root, staged=dict(updates))
            dependency_errors = _staged_gold_pipeline_errors(staged)
        else:
            dependency_errors = _split_dependency_errors_across_targets(
                merged_pipelines, pending_tasks, variables, databricks_doc, None,
            )
        if dependency_errors:
            for error in dependency_errors:
                print(
                    "ERROR: merged pipeline topology is invalid: "
                    f"{error}",
                    file=output,
                )
            return 2
        if gold_config is None:
            onboarding_updates = _onboarding_layer_updates(bundle_dir, merged_pipelines, cmd.pipeline)
            pipelines.update(new_resources)
            tasks.extend(new_tasks)
            updates = [(pipelines_path, yaml.safe_dump(doc, sort_keys=False)), *onboarding_updates]
    except (OSError, ValueError, yaml.YAMLError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=output)
        return 2

    if cmd.dry_run:
        print(
            f"Would add pipeline resource(s) {keys} for group "
            f"{cmd.pipeline.dataflow_group!r}; no files changed.",
            file=output,
        )
        return 0

    if gold_config is not None:
        try:
            _write_text_files_transactionally(updates)
        except OSError as exc:
            print(f"ERROR: failed to write pipeline changes; prior files were restored where possible ({exc})",
                  file=output)
            return 2
    else:
        for path, text in updates:
            path.write_text(text)
    print(
        f"Added pipeline resource(s) {keys} and {len(new_tasks)} job task(s) "
        f"for dataflow_group={cmd.pipeline.dataflow_group!r}. "
        "Run `databricks labs sdp-meta bundle-validate` to confirm.",
        file=output,
    )
    return 0


# ---------------------------------------------------------------------------
# bundle add-gold
# ---------------------------------------------------------------------------

_GOLD_VARIABLE_BLOCKS = {
    "gold_enabled": (
        "\n  gold_enabled:\n"
        "    description: Immutable scaffold marker; do not override after bundle-init.\n"
        "    default: true\n"
    ),
    "gold_target_schema": (
        "\n  gold_target_schema:\n"
        "    description: Schema where the Gold SDP SQL pipeline writes materialized views.\n"
        "    default: sdp_meta_gold\n"
    ),
    "gold_models_path": (
        "\n  gold_models_path:\n"
        "    description: Relative path inside the bundle containing Gold SDP SQL models.\n"
        "    default: gold/models\n"
    ),
}

_GOLD_PIPELINE_BLOCK = """
    gold:
      name: "${bundle.name} - gold"
      catalog: ${var.uc_catalog_name}
      schema: ${var.gold_target_schema}
      development: ${var.development_enabled}
      photon: ${var.photon_enabled}
      serverless: ${var.serverless}
      root_path: ..
      libraries:
        - glob:
            include: ../${var.gold_models_path}/**
      configuration:
        silver_catalog: ${var.uc_catalog_name}
        silver_schema: ${var.silver_target_schema}
      tags:
        sdp_meta: ${var.sdp_meta_version}
        sdp_meta_layer: gold

"""


@dataclass
class BundleAddGoldCommand:
    """Parameters for idempotently enabling Gold in an existing bundle."""

    bundle_dir: str = "."


def _find_variable_references(value):
    if isinstance(value, dict):
        for item in value.values():
            yield from _find_variable_references(item)
    elif isinstance(value, list):
        for item in value:
            yield from _find_variable_references(item)
    elif isinstance(value, str):
        yield from re.findall(r"\$\{var\.([A-Za-z0-9_-]+)(?:\.[^}]+)?\}", value)


def _write_text_files_transactionally(updates: List[Tuple[Path, str]]) -> None:
    """Stage text updates and roll back replacements if a later write fails."""
    staged: List[Tuple[Path, Path]] = []
    originals: Dict[Path, Optional[Tuple[bytes, int]]] = {}
    replaced: List[Path] = []

    def _stage(target: Path, content: bytes, mode: int) -> Path:
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent)
        )
        staged_path = Path(name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(staged_path, mode)
            return staged_path
        except Exception:
            staged_path.unlink(missing_ok=True)
            raise

    try:
        for target, content in updates:
            if target.exists():
                originals[target] = (
                    target.read_bytes(),
                    target.stat().st_mode & 0o777,
                )
                mode = originals[target][1]
            else:
                originals[target] = None
                mode = 0o644
            staged.append((target, _stage(target, content.encode(), mode)))
        for target, staged_path in staged:
            os.replace(staged_path, target)
            replaced.append(target)
    except Exception:
        for target in reversed(replaced):
            original = originals[target]
            try:
                if original is None:
                    target.unlink(missing_ok=True)
                else:
                    content, mode = original
                    os.replace(_stage(target, content, mode), target)
            except Exception:
                logger.exception("Failed to roll back bundle file %s", target)
        raise
    finally:
        for _, staged_path in staged:
            staged_path.unlink(missing_ok=True)


def bundle_add_gold(
    cmd: BundleAddGoldCommand, *, output: Optional[TextIO] = None
) -> int:
    """Add the optional Gold pipeline, task, and variables."""
    from databricks.labs.sdp_meta.gold_bundle_config import (
        effective_gold_workflow,
        load_gold_bundle_config,
        parse_bundle_yaml,
        patch_bundle_yaml,
    )
    from databricks.labs.sdp_meta.gold_sync import expand_gold_variables

    bundle_dir = Path(cmd.bundle_dir).resolve()
    variables_path = bundle_dir / "resources" / "variables.yml"
    pipelines_path = bundle_dir / "resources" / "sdp_meta_pipelines.yml"
    if not (bundle_dir / "databricks.yml").is_file():
        print(
            f"ERROR: {bundle_dir} does not look like a bundle (no databricks.yml)",
            file=output,
        )
        return 2
    if not variables_path.is_file() or not pipelines_path.is_file():
        print(
            "ERROR: expected resources/variables.yml and "
            "resources/sdp_meta_pipelines.yml from an SDP-META bundle",
            file=output,
        )
        return 2
    try:
        root = parse_bundle_yaml((bundle_dir / "databricks.yml").read_text(encoding="utf-8"))
        included_files = set()
        merged = load_gold_bundle_config(bundle_dir, root, included_files=included_files)
        for path in (variables_path, pipelines_path):
            if path not in included_files:
                raise ValueError(f"{path.relative_to(bundle_dir)} is not included by databricks.yml")
            if path.resolve() != path:
                raise ValueError(f"{path.relative_to(bundle_dir)} must not be a symlink")
        variables_text = variables_path.read_bytes().decode("utf-8")
        pipelines_text = pipelines_path.read_bytes().decode("utf-8")
        original_variables = parse_bundle_yaml(variables_text)
        original_pipelines = parse_bundle_yaml(pipelines_text)
        variables_doc = copy.deepcopy(original_variables)
        pipelines_doc = copy.deepcopy(original_pipelines)
        variables = variables_doc.get("variables", {})
        resources = pipelines_doc.get("resources", {})
        pipelines = resources.get("pipelines", {})
        jobs = resources.get("jobs", {})
        job = jobs.get("pipelines", {})
        tasks = job.get("tasks", [])
        if not isinstance(variables, dict) or not isinstance(pipelines, dict) or not isinstance(tasks, list):
            raise ValueError("expected variables and pipelines mappings and resources.jobs.pipelines.tasks list")
        merged_variables = merged.get("variables") or {}
        standalone = _var_default(merged_variables, "layer") == "gold"
        merged_pipelines, merged_tasks = _gold_base_workflow(merged, {}, [])
        merged_tasks = merged_tasks or []
        producers = _gold_producer_tasks(merged_pipelines, merged_tasks)
        if not standalone and not producers and not any(
            _gold_producer_tasks(*effective_gold_workflow(merged_pipelines, merged_tasks, merged, target))
            for target in _gold_target_names(merged)
        ):
            raise ValueError("no upstream Silver-producing task; use bundle-init-gold if the inputs "
                             "are managed outside this bundle")

        for name, block in _GOLD_VARIABLE_BLOCKS.items():
            if name not in merged_variables:
                variables.update(parse_bundle_yaml(block))
        if _var_default(merged_variables, "gold_enabled") is not True:
            marker = variables.setdefault("gold_enabled", {})
            if not isinstance(marker, dict):
                raise ValueError("gold_enabled must be a variable mapping")
            marker["default"] = True
        if variables:
            variables_doc["variables"] = variables

        target_names = _gold_target_names(merged)
        workflows = {
            target: effective_gold_workflow(merged_pipelines, merged_tasks, merged, target)
            for target in target_names
        }

        def add_gold_pipeline(section):
            from databricks.labs.sdp_meta.__about__ import __version__

            pipeline = parse_bundle_yaml(_GOLD_PIPELINE_BLOCK)["gold"]
            for name, default in {
                "development_enabled": True, "photon_enabled": True, "serverless": True,
                "sdp_meta_version": __version__,
            }.items():
                if name not in merged_variables:
                    variables.setdefault(name, {"default": default})
            if standalone:
                pipeline.pop("configuration", None)
            section.setdefault("resources", {}).setdefault("pipelines", {})["gold"] = pipeline

        def add_gold_task(section):
            target_jobs = section.setdefault("resources", {}).setdefault("jobs", {})
            target_tasks = target_jobs.setdefault("pipelines", {}).setdefault("tasks", [])
            task = next((task for task in target_tasks if task["task_key"] == "gold"), None)
            if task is None:
                task = {"task_key": "gold"}
                target_tasks.append(task)
            task["pipeline_task"] = {"pipeline_id": _GOLD_PIPELINE_RESOURCE_ID, "full_refresh": False}

        def add_where_missing(add, missing):
            if len(missing) == len(workflows):
                add(pipelines_doc)
            else:
                for target in missing:
                    add(pipelines_doc.setdefault("targets", {}).setdefault(target, {}))

        if "gold" not in merged_pipelines:
            if not any(
                not _gold_pipeline_contract_errors(effective.get("gold"), standalone=standalone)
                for effective, _ in workflows.values()
            ):
                # Incomplete target fragments (for example a name override)
                # depend on the base pipeline definition being added here.
                add_gold_pipeline(pipelines_doc)
            else:
                add_where_missing(add_gold_pipeline, [
                    target for target, (effective, _) in workflows.items() if "gold" not in effective
                ])
        add_where_missing(add_gold_task, [
            target for target, (_, effective) in workflows.items()
            if not any(
                task["task_key"] == "gold" and any(key.endswith("_task") for key in task)
                for task in effective
            )
        ])

        updates = {}
        if variables_doc != original_variables:
            updates[variables_path] = patch_bundle_yaml(variables_text, original_variables, variables_doc)
        if pipelines_doc != original_pipelines:
            updates[pipelines_path] = patch_bundle_yaml(pipelines_text, original_pipelines, pipelines_doc)
        proposed = load_gold_bundle_config(bundle_dir, root, staged=updates)
        if not standalone:
            _wire_gold_target_dependencies(pipelines_doc, proposed)
            if pipelines_doc != original_pipelines:
                updates[pipelines_path] = patch_bundle_yaml(pipelines_text, original_pipelines, pipelines_doc)
                proposed = load_gold_bundle_config(bundle_dir, root, staged=updates)
        proposed_variables = proposed.get("variables") or {}
        if _var_default(proposed_variables, "gold_enabled") is not True:
            raise ValueError("the merged bundle does not enable Gold; check other variable definitions")
        proposed_pipelines, proposed_tasks = _gold_base_workflow(proposed, {}, [])
        contract_errors = []
        missing_models = set()
        for target in _gold_target_names(proposed):
            effective, effective_tasks = effective_gold_workflow(proposed_pipelines, proposed_tasks, proposed, target)
            contract_errors.extend(f"Target {target!r}: {error}" for error in _gold_workflow_errors(
                effective, effective_tasks, standalone=standalone,
            ))
            for reference in sorted(set(_find_variable_references(effective.get("gold"))) - proposed_variables.keys()):
                contract_errors.append(f"Target {target!r}: Gold pipeline references undeclared variable `{reference}`")
            target_vars = ((proposed.get("targets") or {}).get(target) or {}).get("variables") or {}
            for name in sorted(target_vars.keys() & ({"gold_enabled", "layer"} if standalone else {"gold_enabled"})):
                contract_errors.append(f"Target {target!r} overrides immutable `{name}`")
            resolve = _gold_variable_resolver(bundle_dir, proposed_variables, proposed, target)
            models_path = resolve("gold_models_path")
            if not isinstance(models_path, str) or not models_path.strip():
                raise ValueError(f"Target {target!r}: gold_models_path must be a non-empty relative path")
            models_path = expand_gold_variables(models_path, resolve, ("gold_models_path",), bundle_target=target)
            configured_path = Path(models_path)
            models_dir = (bundle_dir / configured_path).resolve()
            if (configured_path.is_absolute() or ".." in configured_path.parts
                    or models_dir == bundle_dir or models_dir != bundle_dir / configured_path):
                raise ValueError(f"Target {target!r}: gold_models_path {models_path!r} must stay inside the bundle")
            if not any(models_dir.rglob("*.sql")):
                missing_models.add(models_path)
        if contract_errors:
            raise ValueError("; ".join(contract_errors))
    except (OSError, RuntimeError, TypeError, AttributeError, ValueError, yaml.YAMLError) as exc:
        print(f"ERROR: cannot enable Gold; no files were changed ({exc})", file=output)
        return 2
    try:
        _write_text_files_transactionally(list(updates.items()))
    except OSError as exc:
        print(
            "ERROR: failed to write Gold bundle changes; prior file contents "
            f"were restored where possible ({exc})",
            file=output,
        )
        return 2
    if updates:
        print("Gold enabled:", file=output)
        if producers:
            print(f"  - waits for {', '.join(sorted(producers))}", file=output)
    else:
        print("Gold is already enabled; no changes needed.", file=output)
    for models_path in sorted(missing_models):
        print(
            "NEXT: add at least one Silver-compatible native SDP SQL model under "
            f"{models_path!r}, then run bundle-validate.",
            file=output,
        )
    return 0


# ---------------------------------------------------------------------------
# bundle add-flow
# ---------------------------------------------------------------------------

# Field name → CSV column alias accepted by --from-csv. Anything not listed
# here is ignored when reading CSV rows so users can keep extra columns.
_CSV_FIELD_ALIASES = {
    "source_format": ["source_format"],
    "source_path": ["source_path", "source_path_dev"],
    "source_database": ["source_database", "src_db"],
    "source_table": ["source_table", "src_table"],
    "source_schema_path": ["source_schema_path"],
    "kafka_bootstrap_servers": ["kafka_bootstrap_servers", "bootstrap_servers"],
    "kafka_topic": ["kafka_topic", "subscribe", "topic"],
    "kafka_subscribe_pattern": ["kafka_subscribe_pattern", "subscribePattern"],
    "kafka_assign": ["kafka_assign", "assign"],
    "bronze_table": ["bronze_table"],
    "silver_table": ["silver_table"],
    "layer": ["layer"],
    "bronze_target_schema": ["bronze_target_schema"],
    "silver_target_schema": ["silver_target_schema"],
    "data_flow_id": ["data_flow_id", "id"],
    "data_flow_group": ["data_flow_group", "group"],
    "source_system": ["source_system"],
    "snapshot_format": ["snapshot_format"],
    "starting_offsets": ["starting_offsets", "startingOffsets"],
    # Per-flow override for the cloudFiles file format (json|csv|parquet|avro|...).
    # Defaults to "json" when omitted, matching prior behavior.
    "cloudfiles_format": ["cloudfiles_format", "cloudFiles.format", "format"],
}


@dataclass
class FlowSpec:
    """A single flow's user-supplied parameters. Field defaults map to the
    same shape that the seeded `conf/onboarding.{yml,json}` template uses."""

    source_format: str = "cloudFiles"
    source_path: Optional[str] = None
    source_database: Optional[str] = None
    source_table: Optional[str] = None
    source_schema_path: Optional[str] = None
    kafka_bootstrap_servers: Optional[str] = None
    # Kafka/Event Hubs flows set exactly one of the next three fields.
    # kafka_topic is `subscribe` for kafka and `eventhub.name` for eventhub.
    kafka_topic: Optional[str] = None
    kafka_subscribe_pattern: Optional[str] = None
    kafka_assign: Optional[str] = None
    starting_offsets: str = "earliest"
    snapshot_format: str = "delta"
    bronze_table: Optional[str] = None
    silver_table: Optional[str] = None
    layer: Optional[str] = None
    bronze_target_schema: Optional[str] = None
    silver_target_schema: Optional[str] = None
    data_flow_id: str = "auto"
    data_flow_group: Optional[str] = None
    source_system: str = "auto_added"
    # Per-flow override for cloudFiles.format (only used when source_format ==
    # "cloudFiles"). Defaults to "json" so existing CSVs that omit this column
    # behave identically to before.
    cloudfiles_format: str = "json"

    def __post_init__(self) -> None:
        # Interactive and CSV callers represent an omitted schema override as
        # an empty string. Normalize that form so pipeline defaults still win
        # over the broader variables.yml fallback.
        if self.bronze_target_schema == "":
            self.bronze_target_schema = None
        if self.silver_target_schema == "":
            self.silver_target_schema = None
        if self.layer and self.layer not in ("bronze", "silver", "bronze_silver"):
            raise ValueError("layer must be one of: bronze, silver, bronze_silver")
        if self.bronze_target_schema:
            validate_uc_identifier(
                self.bronze_target_schema, kind="bronze_target_schema"
            )
        if self.silver_target_schema:
            validate_uc_identifier(
                self.silver_target_schema, kind="silver_target_schema"
            )


@dataclass
class BundleAddFlowCommand:
    """Parameters for `databricks labs sdp-meta bundle add-flow`."""

    bundle_dir: str = "."
    onboarding_file: Optional[str] = None  # auto-detect from variables.yml if None
    flows: List[FlowSpec] = field(default_factory=list)
    from_csv: Optional[str] = None
    dry_run: bool = False


def _read_variables_yml(bundle_dir: Path) -> Dict[str, Any]:
    variables_yml = bundle_dir / "resources" / "variables.yml"
    if not variables_yml.is_file():
        raise FileNotFoundError(
            f"{variables_yml.relative_to(bundle_dir)} not found. "
            "`bundle-add-flow` must be run from a bundle scaffolded by "
            "`databricks labs sdp-meta bundle-init`."
        )
    doc = yaml.safe_load(variables_yml.read_text()) or {}
    return (doc.get("variables") or {})


def _var_default(variables: Dict[str, Any], name: str) -> Optional[str]:
    node = variables.get(name) or {}
    return node.get("default") if isinstance(node, dict) else None


def _resolve_onboarding_path(
    bundle_dir: Path, override: Optional[str], variables: Dict[str, Any], *, require_local: bool = False,
) -> Path:
    name = override or _var_default(variables, "onboarding_file_name")
    if not name:
        raise ValueError(
            "Cannot determine onboarding file. Either pass --onboarding-file or set "
            "`onboarding_file_name` in resources/variables.yml."
        )
    candidate = bundle_dir / "conf" / name
    path = candidate.resolve()
    if require_local and (not _path_is_within(path, bundle_dir) or Path(os.path.abspath(candidate)) != path):
        raise ValueError(f"onboarding path must be a non-symlinked file inside the bundle: {name}")
    if not path.is_file():
        raise FileNotFoundError(
            f"Onboarding file not found at {path.relative_to(bundle_dir.resolve())}."
        )
    return path


def _load_existing_flows(path: Path) -> List[Dict[str, Any]]:
    text = path.read_text().strip()
    if not text:
        return []
    if path.suffix.lower() in (".yml", ".yaml"):
        doc = yaml.safe_load(text)
    else:
        doc = json.loads(text)
    if doc is None:
        return []
    if not isinstance(doc, list):
        raise ValueError(
            f"{path.name}: expected a top-level list of flow dicts, got {type(doc).__name__}"
        )
    return doc


def _next_data_flow_id(existing: List[Dict[str, Any]]) -> int:
    """Return max existing numeric id + 1, or 100 if no numeric ids exist.

    Non-numeric ids are ignored for the auto-increment purpose; collisions
    against them are still detected separately by the caller.
    """
    ids: List[int] = []
    for flow in existing:
        if not isinstance(flow, dict):
            continue
        raw = flow.get("data_flow_id")
        try:
            ids.append(int(str(raw)))
        except (TypeError, ValueError):
            continue
    return max(ids) + 1 if ids else 100


def _flow_to_dict(spec: FlowSpec, variables: Dict[str, Any], assigned_id: str) -> Dict[str, Any]:
    """Build a flow entry mirroring the shape produced by the seeded template.

    Pulls bundle-wide defaults (uc_catalog_name, target schemas, layer,
    onboarding_file_format, dataflow_group) from variables.yml so the new
    flow matches the surrounding bundle's conventions.
    """
    # Single source of truth lives in identifiers.py so the bundle CLI,
    # DAB template, and onboarding pre-flight all agree on the supported
    # set; ValueError message format is preserved for any caller that
    # was matching on it. The validator accepts case variants (v0.0.10
    # compat, issue #370) and returns the canonical spelling — write it
    # back onto the spec, because ``_build_source_details`` and the
    # cloudFiles-only reader-options branch compare exactly and would
    # otherwise fail with ``unhandled source_format`` on an input the
    # validator just accepted.
    spec.source_format = validate_source_format(spec.source_format)

    layer = (
        spec.layer or _var_default(variables, "layer") or "bronze_silver"
    ).lower()
    onboarding_format = (_var_default(variables, "onboarding_file_format") or "yaml").lower()
    catalog = _var_default(variables, "uc_catalog_name") or "main"
    bronze_schema = (
        spec.bronze_target_schema
        or _var_default(variables, "bronze_target_schema")
        or "sdp_meta_bronze"
    )
    silver_schema = (
        spec.silver_target_schema
        or _var_default(variables, "silver_target_schema")
        or "sdp_meta_silver"
    )
    bundle_group = _var_default(variables, "dataflow_group")

    # Validate any UC identifiers we read out of the bundle's
    # `variables.yml` before splicing them into onboarding rows. This
    # catches the case where the bundle was scaffolded outside of
    # `bundle-init` (e.g. hand-edited / generated from an older sdp-meta
    # version) and a hyphenated catalog snuck through (issue #261).
    validate_uc_identifier(catalog, kind="variables.yml uc_catalog_name")
    validate_uc_identifier(bronze_schema, kind="variables.yml bronze_target_schema")
    validate_uc_identifier(silver_schema, kind="variables.yml silver_target_schema")

    bronze_table = spec.bronze_table
    silver_table = spec.silver_table
    if layer in ("bronze", "bronze_silver") and not bronze_table:
        raise ValueError(
            "bronze_table is required when layer is `bronze` or `bronze_silver`."
        )
    if layer in ("silver", "bronze_silver") and not silver_table:
        # Mirror bronze name when the user only declared the bronze side.
        silver_table = bronze_table
        if not silver_table:
            raise ValueError(
                "silver_table is required when layer is `silver` (no bronze fallback)."
            )

    # Bronze/silver table names eventually get spliced unquoted into SQL
    # (`spark.read.table(...)`), so reject anything that isn't a regular
    # SQL identifier here at the input boundary (issue #261).
    if bronze_table:
        validate_uc_identifier(bronze_table, kind="bronze_table")
    if silver_table:
        validate_uc_identifier(silver_table, kind="silver_table")

    table_for_paths = bronze_table or silver_table
    ext = "yml" if onboarding_format == "yaml" else "json"

    flow: Dict[str, Any] = {
        "data_flow_id": assigned_id,
        "data_flow_group": spec.data_flow_group or bundle_group or "A1",
        "source_system": spec.source_system,
        "source_format": spec.source_format,
        "source_details": _build_source_details(spec, catalog),
    }

    if layer in ("bronze", "bronze_silver"):
        flow.update({
            "bronze_database_dev": f"{catalog}.{bronze_schema}",
            "bronze_table": bronze_table,
            "bronze_table_comment": f"bronze table for {bronze_table}",
            "bronze_reader_options": _bronze_reader_options(spec),
            "bronze_table_path_dev": "",
            "bronze_partition_columns": "",
            "bronze_data_quality_expectations_json_dev": (
                f"${{workspace.file_path}}/conf/dqe/{table_for_paths}/bronze_expectations.{ext}"
            ),
        })

    if layer in ("silver", "bronze_silver"):
        flow.update({
            "silver_database_dev": f"{catalog}.{silver_schema}",
            "silver_table": silver_table,
            "silver_table_comment": f"silver table for {silver_table}",
            "silver_partition_columns": "",
            "silver_table_path_dev": "",
            "silver_transformation_json_dev": (
                f"${{workspace.file_path}}/conf/silver_transformations.{ext}"
            ),
        })

    return flow


def _flow_subscription(spec: FlowSpec) -> Dict[str, str]:
    """Return the validated subscription entry for a Kafka or Event Hubs flow."""
    topic_field = EVENTHUB_NAME if spec.source_format == "eventhub" else "subscribe"
    flow_fields = {
        topic_field: ("kafka_topic", spec.kafka_topic),
        "subscribePattern": ("kafka_subscribe_pattern", spec.kafka_subscribe_pattern),
        "assign": ("kafka_assign", spec.kafka_assign),
    }
    supplied = {
        option: value for option, (_, value) in flow_fields.items() if value
    }
    if len(supplied) != 1:
        choices = ", ".join(
            f"{name} ({option})" for option, (name, _) in flow_fields.items()
        )
        raise ValueError(
            f"exactly one of {choices} is required for "
            f"source_format={spec.source_format}; got "
            f"{', '.join(flow_fields[option][0] for option in supplied) or 'none'}"
        )
    resolved = resolve_kafka_subscription(
        spec.source_format, supplied, kind=f"source_format={spec.source_format}"
    )
    # Keep eventhub.name in the onboarding file for backward compatibility.
    return supplied if topic_field in supplied else resolved


def _build_source_details(spec: FlowSpec, catalog: str) -> Dict[str, Any]:
    sf = spec.source_format
    if sf == "cloudFiles":
        details: Dict[str, Any] = {
            "source_database": spec.source_database or "landing",
            "source_table": spec.source_table or (spec.bronze_table or "example_table"),
            "source_path_dev": spec.source_path or (
                f"/Volumes/{catalog}/landing/files/{spec.bronze_table or 'example_table'}/"
            ),
        }
        if spec.source_schema_path:
            details["source_schema_path"] = spec.source_schema_path
        return details
    if sf == "delta":
        details = {
            "source_database": spec.source_database or f"{catalog}.landing",
            "source_table": spec.source_table or (spec.bronze_table or "example_table"),
            "source_path_dev": spec.source_path or "",
        }
        return details
    if sf == "kafka":
        if not spec.kafka_bootstrap_servers:
            raise ValueError(
                "kafka_bootstrap_servers and one of kafka_topic, "
                "kafka_subscribe_pattern or kafka_assign are required for "
                "source_format=kafka"
            )
        details = {
            "kafka.bootstrap.servers": spec.kafka_bootstrap_servers,
            **_flow_subscription(spec),
            "startingOffsets": spec.starting_offsets,
        }
        if spec.source_schema_path:
            details["source_schema_path"] = spec.source_schema_path
        return details
    if sf == "eventhub":
        details = {
            "eventhub.namespace": spec.kafka_bootstrap_servers or "<your-eventhub-namespace>",
            **_flow_subscription(spec),
            "eventhub.port": "9093",
            "eventhub.accessKeyName": "<your-sas-policy-name>",
            "eventhub.accessKeySecretName": "<your-secret-name>",
            "eventhub.secretsScopeName": "<your-secret-scope>",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.security.protocol": "SASL_SSL",
        }
        if spec.source_schema_path:
            details["source_schema_path"] = spec.source_schema_path
        return details
    if sf == "snapshot":
        return {
            "source_path_dev": spec.source_path or (
                f"/Volumes/{catalog}/landing/snapshots/{spec.bronze_table or 'example_table'}/"
            ),
            "snapshot_format": spec.snapshot_format,
        }
    raise ValueError(f"unhandled source_format={sf!r}")  # pragma: no cover


def _bronze_reader_options(spec: FlowSpec) -> Dict[str, Any]:
    if spec.source_format != "cloudFiles":
        return {}
    return {
        "cloudFiles.format": spec.cloudfiles_format or "json",
        "cloudFiles.inferColumnTypes": "true",
        "cloudFiles.rescuedDataColumn": "_rescued_data",
    }


def _flows_from_csv(csv_path: Path) -> List[FlowSpec]:
    """Read a CSV file into a list of FlowSpec.

    Recognized columns are listed in `_CSV_FIELD_ALIASES`. Unknown columns
    are silently ignored so users can carry through arbitrary metadata.

    Blank lines and comment lines (whose first non-space character is ``#``)
    are skipped before parsing, so the shipped ``conf/samples/flows.csv`` can
    stay self-documenting. The first surviving line is the header row. Original
    file line numbers are preserved in error messages.
    """
    raw_lines = csv_path.read_text().splitlines(keepends=True)
    # (original 1-based line number, text) for every non-blank, non-comment line.
    kept = [
        (lineno, line)
        for lineno, line in enumerate(raw_lines, start=1)
        if line.strip() and not line.lstrip().startswith("#")
    ]
    if not kept:
        raise ValueError(f"{csv_path.name} contains no rows")

    # csv.DictReader accepts any iterable of strings; feed it only the surviving
    # lines. kept[0] is the header; kept[1:] map row-by-row to data lines.
    reader = csv.DictReader([line for _, line in kept])
    data_line_numbers = [lineno for lineno, _ in kept[1:]]

    flows: List[FlowSpec] = []
    for idx, row in enumerate(reader):
        lineno = data_line_numbers[idx] if idx < len(data_line_numbers) else kept[0][0]
        kwargs: Dict[str, Any] = {}
        for field_name, aliases in _CSV_FIELD_ALIASES.items():
            for alias in aliases:
                if alias in row and row[alias] != "":
                    kwargs[field_name] = row[alias]
                    break
        try:
            flows.append(FlowSpec(**kwargs))
        except TypeError as exc:  # pragma: no cover — defensive
            raise ValueError(f"{csv_path.name}:{lineno}: {exc}") from exc
    if not flows:
        raise ValueError(f"{csv_path.name} contains no rows")
    return flows


def _load_pipeline_resources(bundle_dir: Path) -> Dict[str, Any]:
    """Load ``resources.pipelines`` from ``sdp_meta_pipelines.yml``.

    Returns an empty mapping when the file is absent. Raises ``ValueError`` or
    ``yaml.YAMLError`` when the document is present but malformed; callers such
    as ``bundle_add_flow`` catch those and surface ``ERROR:`` + exit 2.
    """
    pipelines_path = bundle_dir / "resources" / "sdp_meta_pipelines.yml"
    if not pipelines_path.is_file():
        return {}
    doc = yaml.safe_load(pipelines_path.read_text())
    if doc is None:
        return {}
    if not isinstance(doc, dict):
        raise ValueError(
            f"{pipelines_path.name}: document root must be a mapping"
        )
    resources = doc.get("resources")
    if resources is None:
        return {}
    if not isinstance(resources, dict):
        raise ValueError(
            f"{pipelines_path.name}: `resources` must be a mapping"
        )
    pipelines = resources.get("pipelines")
    if pipelines is None:
        return {}
    if not isinstance(pipelines, dict):
        raise ValueError(
            f"{pipelines_path.name}: `resources.pipelines` must be a mapping"
        )
    return pipelines


def _apply_pipeline_defaults(
    variables: Dict[str, Any],
    spec: FlowSpec,
    pipelines: Dict[str, Any],
) -> None:
    """Fill a flow's layer/schemas from the pipeline serving its group.

    ``pipelines`` is the pre-loaded ``resources.pipelines`` mapping so a batch
    of flows does not re-parse the YAML once per entry. Resolved target schemas
    are validated with ``validate_uc_identifier`` before assignment, because
    ``FlowSpec.__post_init__`` has already run by the time this helper fills
    them in.
    """
    group = spec.data_flow_group or _var_default(variables, "dataflow_group")
    if not group or not pipelines:
        return
    layers = set()
    bronze_schemas = set()
    silver_schemas = set()
    for pipeline in pipelines.values():
        if not isinstance(pipeline, dict):
            continue
        config = _pipeline_configuration(pipeline)
        resolved_groups = set()
        for key in ("bronze.group", "silver.group"):
            raw_group = config.get(key)
            if raw_group in (None, ""):
                continue
            if not isinstance(raw_group, str):
                raise ValueError(
                    f"pipeline configuration `{key}` must be a string"
                )
            match = _VARIABLE_REF_RE.fullmatch(raw_group)
            resolved_group = (
                _var_default(variables, match.group(1))
                if match
                else raw_group
            )
            if not isinstance(resolved_group, str):
                raise ValueError(
                    f"pipeline configuration `{key}` must resolve to a string"
                )
            resolved_groups.add(resolved_group)
        if group not in resolved_groups:
            continue
        layer = config.get("layer")
        if layer == "bronze_silver":
            layers.update(("bronze", "silver"))
        elif layer in ("bronze", "silver"):
            layers.add(layer)
        bronze_schema = config.get("sdp_meta.bronzeTargetSchema")
        silver_schema = config.get("sdp_meta.silverTargetSchema")
        # Validate after resolving: values copied into flow rows must be real
        # UC identifiers, not an unresolved ``${var.x}_bronze`` fragment.
        if spec.bronze_target_schema is None and bronze_schema:
            bronze_schemas.add(validate_uc_identifier(
                _resolve_bundle_reference(bronze_schema, variables, {}, None),
                kind="bronze_target_schema",
            ))
        if spec.silver_target_schema is None and silver_schema:
            silver_schemas.add(validate_uc_identifier(
                _resolve_bundle_reference(silver_schema, variables, {}, None),
                kind="silver_target_schema",
            ))
    if len(bronze_schemas) > 1 or len(silver_schemas) > 1:
        raise ValueError(
            f"data_flow_group={group!r} is served by pipelines with conflicting "
            "target schemas; set flow schema overrides explicitly"
        )
    if spec.layer is None and layers:
        spec.layer = (
            "bronze_silver" if layers == {"bronze", "silver"}
            else next(iter(layers))
        )
    if spec.bronze_target_schema is None and bronze_schemas:
        spec.bronze_target_schema = next(iter(bronze_schemas))
    if spec.silver_target_schema is None and silver_schemas:
        spec.silver_target_schema = next(iter(silver_schemas))


def bundle_add_flow(
    cmd: BundleAddFlowCommand, *, output: Optional[TextIO] = None
) -> int:
    """Append one or more flow entries to a bundle's onboarding file.

    Reads bundle defaults from `resources/variables.yml`, auto-increments
    `data_flow_id` when the user passes `auto`, refuses to write on id
    collisions, and preserves the file's existing format (YAML or JSON).
    Returns 0 on success, non-zero on validation errors.
    """
    bundle_dir = Path(cmd.bundle_dir).resolve()
    if not (bundle_dir / "databricks.yml").is_file():
        print(
            f"ERROR: {bundle_dir} does not look like a bundle (no databricks.yml)",
            file=output,
        )
        return 2

    variables = _read_variables_yml(bundle_dir)
    onboarding_path = _resolve_onboarding_path(bundle_dir, cmd.onboarding_file, variables)
    # The resolved onboarding file is authoritative for companion file
    # references. This matters when --onboarding-file overrides the bundle
    # default or variables.yml has drifted: add-flow and add-pipeline must
    # update the same silver_transformations.{yml,json} file.
    variables = dict(variables)
    format_node = variables.get("onboarding_file_format")
    format_node = dict(format_node) if isinstance(format_node, dict) else {}
    format_node["default"] = (
        "yaml"
        if onboarding_path.suffix.lower() in (".yml", ".yaml")
        else "json"
    )
    variables["onboarding_file_format"] = format_node
    existing = _load_existing_flows(onboarding_path)

    pending: List[FlowSpec] = list(cmd.flows)
    if cmd.from_csv:
        csv_path = Path(cmd.from_csv).resolve()
        if not csv_path.is_file():
            print(f"ERROR: --from-csv path not found: {csv_path}", file=output)
            return 2
        pending.extend(_flows_from_csv(csv_path))

    if not pending:
        print(
            "ERROR: no flows to add. Pass at least one FlowSpec or --from-csv.",
            file=output,
        )
        return 2

    next_id = _next_data_flow_id(existing)
    existing_ids = {
        str(flow.get("data_flow_id"))
        for flow in existing
        if isinstance(flow, dict) and flow.get("data_flow_id") is not None
    }

    try:
        pipelines = _load_pipeline_resources(bundle_dir)
    except (OSError, ValueError, yaml.YAMLError, AttributeError) as exc:
        print(f"ERROR: {exc}", file=output)
        return 2

    new_entries: List[Dict[str, Any]] = []
    for spec in pending:
        try:
            _apply_pipeline_defaults(variables, spec, pipelines)
            if spec.data_flow_id == "auto":
                assigned = str(next_id)
                next_id += 1
            else:
                assigned = str(spec.data_flow_id)
            if assigned in existing_ids:
                print(
                    f"ERROR: data_flow_id={assigned!r} already exists in "
                    f"{onboarding_path.name}. Pick a different id or use `auto`.",
                    file=output,
                )
                return 2
            existing_ids.add(assigned)
            new_entries.append(_flow_to_dict(spec, variables, assigned))
        except (ValueError, yaml.YAMLError, AttributeError) as exc:
            print(f"ERROR: {exc}", file=output)
            return 2

    if cmd.dry_run:
        print(
            f"Would append {len(new_entries)} flow(s) to "
            f"{onboarding_path.relative_to(bundle_dir)}:",
            file=output,
        )
        for entry in new_entries:
            print(
                f"  - data_flow_id={entry['data_flow_id']!r}, "
                f"source_format={entry['source_format']!r}, "
                f"bronze={entry.get('bronze_table')!r}, "
                f"silver={entry.get('silver_table')!r}",
                file=output,
            )
        return 0

    merged = existing + new_entries
    if onboarding_path.suffix.lower() in (".yml", ".yaml"):
        onboarding_path.write_text(yaml.safe_dump(merged, sort_keys=False))
    else:
        onboarding_path.write_text(json.dumps(merged, indent=2))

    # Keep silver_transformations in sync. The seeded transformations file
    # only ships with a `target_table: example_table` row; without a matching
    # row for each silver_table in onboarding.yml, the onboarding job's INNER
    # join (`silver_transformation_json_df.target_table == silverDataflowSpec
    # .targetDetails.table`) drops the row, the silver dataflowspec table is
    # written with zero rows, and the silver SDP Pipeline blows up at startup
    # with `[NO_TABLES_IN_PIPELINE] Pipelines are expected to have at least
    # one table defined`. Auto-seeding a `select_exp: ["*"]` row per new
    # silver_table makes the demo (and any auto-generated bundle) runnable
    # out of the box; users can always edit the row to add real projections.
    seeded = _ensure_silver_transformation_entries(bundle_dir, variables, new_entries)

    msg = f"Appended {len(new_entries)} flow(s) to {onboarding_path.relative_to(bundle_dir)}."
    if seeded:
        msg += f" Seeded {seeded} default silver transformation row(s) in conf/."
    print(
        msg + " Run `databricks labs sdp-meta bundle-validate` to confirm.",
        file=output,
    )
    return 0


def _ensure_silver_transformation_entries(
    bundle_dir: Path,
    variables: Dict[str, Any],
    new_entries: List[Dict[str, Any]],
) -> int:
    """Append a default `target_table: <silver_table>, select_exp: ["*"]`
    row to the bundle's silver_transformations.{yml,json} for each newly
    appended onboarding row that has a `silver_table` and isn't already
    represented. Returns the number of rows appended.

    If the canonical transformations file does not exist, it is created with
    the required defaults. Per-flow layer overrides take precedence over the
    bundle's original global layer, so the entries themselves are the source
    of truth. Returns without writing only when no new silver table needs an
    entry; all other failures bubble up so users see them.
    """
    onboarding_format = (_var_default(variables, "onboarding_file_format") or "yaml").lower()
    ext = "yml" if onboarding_format == "yaml" else "json"
    transformations_path = bundle_dir / "conf" / f"silver_transformations.{ext}"
    silver_tables_to_add: List[str] = []
    for entry in new_entries:
        table = entry.get("silver_table")
        if table and table not in silver_tables_to_add:
            silver_tables_to_add.append(table)
    if not silver_tables_to_add:
        return 0

    text = (
        transformations_path.read_text().strip()
        if transformations_path.is_file()
        else ""
    )
    if not text:
        existing_rows: List[Dict[str, Any]] = []
    elif ext == "yml":
        existing_rows = yaml.safe_load(text) or []
    else:
        existing_rows = json.loads(text)
    if not isinstance(existing_rows, list):
        raise ValueError(
            f"{transformations_path.name}: expected a top-level list of "
            f"transformation entries, got {type(existing_rows).__name__}"
        )

    already_present = {
        row.get("target_table")
        for row in existing_rows
        if isinstance(row, dict) and row.get("target_table")
    }

    new_rows = [
        {"target_table": tbl, "select_exp": ["*"]}
        for tbl in silver_tables_to_add
        if tbl not in already_present
    ]
    if not new_rows:
        return 0

    merged_rows = existing_rows + new_rows
    if ext == "yml":
        transformations_path.write_text(yaml.safe_dump(merged_rows, sort_keys=False))
    else:
        transformations_path.write_text(json.dumps(merged_rows, indent=2))
    return len(new_rows)


# ---------------------------------------------------------------------------
# wiring helpers used by cli.py
# ---------------------------------------------------------------------------

# Backwards-compatible alias for the canonical prompt helper. Existing
# bundle.py call sites read ``_ident_prompt(wsi, text, kind=...)``;
# routing through :func:`prompt_uc_identifier` keeps the retry / error-
# print behavior in lockstep with ``cli.py::SDPMeta._ident_question``
# so a future tweak (e.g. softening the regex, changing the retry
# count) updates both call paths at once. See identifiers.py for the
# implementation.
_ident_prompt = prompt_uc_identifier


def _load_bundle_init_config(wsi) -> BundleInitCommand:
    """Interactive loader used by `databricks labs sdp-meta bundle init`."""
    output_dir = wsi._question("Output directory for the new bundle", default=".")
    return BundleInitCommand(output_dir=output_dir)


# Developer-friendly defaults used by `bundle-init --quickstart`. These mirror
# the schema's `default` values for everything except `sdp_meta_dependency`,
# which the user must still resolve (PyPI coordinate or `bundle-prepare-wheel`
# output) before deploy. Keeping the values here in one place means both the
# CLI wrapper and the test that asserts the produced config-file is sound
# read from the same source of truth.
QUICKSTART_BUNDLE_INIT_DEFAULTS: Dict[str, Any] = {
    "bundle_name": "my_sdp_meta_pipeline",
    "uc_catalog_name": "main",
    "sdp_meta_schema": "sdp_meta_dataflowspecs",
    "bronze_target_schema": "sdp_meta_bronze",
    "silver_target_schema": "sdp_meta_silver",
    "layer": "bronze_silver",
    "pipeline_mode": "split",
    "source_format": "cloudFiles",
    "onboarding_file_format": "yaml",
    "quality_engine": "none",
    "managed_quality_migrations": False,
    "gold_enabled": False,
    "gold_target_schema": "sdp_meta_gold",
    "gold_models_path": "gold/models",
    "dataflow_group": "my_group",
    "wheel_source": "pypi",
    "sdp_meta_dependency": "__SET_ME__",
    "author": "sdp-meta-user",
}


# Per-key validation for caller-supplied quickstart overrides. Each entry
# validates the override value and returns it unchanged on success (or raises
# ValueError). Keys not listed here (e.g. ``dataflow_group``, ``author``,
# ``sdp_meta_dependency``) accept any non-empty string. Only keys present in
# QUICKSTART_BUNDLE_INIT_DEFAULTS may be overridden at all.
_BUNDLE_NAME_RE = re.compile(r"^[A-Za-z0-9_\-]+$")


def _enum_override_validator(field: str, allowed):
    allowed = tuple(allowed)

    def _validate(value):
        if value not in allowed:
            raise ValueError(
                f"quickstart override {field}={value!r} is invalid; "
                f"allowed values: {list(allowed)}"
            )
        return value

    return _validate


def _nonempty_str_override(field: str):
    def _validate(value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"quickstart override {field} must be a non-empty string, "
                f"got {value!r}"
            )
        return value

    return _validate


def _bool_override(field: str):
    def _validate(value):
        if not isinstance(value, bool):
            raise ValueError(
                f"quickstart override {field} must be a boolean, got {value!r}"
            )
        return value

    return _validate


def _bundle_name_override(value):
    if not isinstance(value, str) or not _BUNDLE_NAME_RE.match(value):
        raise ValueError(
            f"quickstart override bundle_name={value!r} is invalid; only "
            f"letters, digits, underscores and hyphens are allowed."
        )
    return value


def _relative_bundle_path_override(field: str):
    def _validate(value):
        value = _nonempty_str_override(field)(value)
        path = Path(value)
        if path.is_absolute() or any(part in ("", ".", "..") for part in path.parts):
            raise ValueError(
                f"quickstart override {field}={value!r} must be a relative "
                "path inside the bundle"
            )
        return value

    return _validate


_QUICKSTART_OVERRIDE_VALIDATORS: Dict[str, Any] = {
    "bundle_name": _bundle_name_override,
    "uc_catalog_name": lambda v: validate_uc_identifier(v, kind="uc_catalog_name"),
    "sdp_meta_schema": lambda v: validate_uc_identifier(v, kind="sdp_meta_schema"),
    "bronze_target_schema": lambda v: validate_uc_identifier(v, kind="bronze_target_schema"),
    "silver_target_schema": lambda v: validate_uc_identifier(v, kind="silver_target_schema"),
    "layer": _enum_override_validator("layer", ("bronze", "silver", "bronze_silver")),
    "pipeline_mode": _enum_override_validator("pipeline_mode", ("split", "combined")),
    "source_format": lambda v: validate_source_format(v, kind="source_format"),
    "onboarding_file_format": _enum_override_validator("onboarding_file_format", ("yaml", "json")),
    "quality_engine": _enum_override_validator(
        "quality_engine", ("none", "lakeflow", "dqx")
    ),
    "managed_quality_migrations": _bool_override(
        "managed_quality_migrations"
    ),
    "gold_enabled": _bool_override("gold_enabled"),
    "gold_target_schema": lambda v: validate_uc_identifier(
        v, kind="gold_target_schema"
    ),
    "gold_models_path": _relative_bundle_path_override(
        "gold_models_path"
    ),
    "dataflow_group": _nonempty_str_override("dataflow_group"),
    "author": _nonempty_str_override("author"),
    "sdp_meta_dependency": _nonempty_str_override("sdp_meta_dependency"),
}


def _validated_quickstart_overrides(overrides: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Validate caller-supplied quickstart overrides against the schema.

    Rejects unknown keys (so a typo like ``uc_catalog`` fails loudly instead
    of silently doing nothing) and validates each value with the same rules
    the template's ``databricks_template_schema.json`` enforces, so a bad
    catalog name is caught here rather than at deploy time. Returns the
    validated dict (empty when ``overrides`` is falsy).
    """
    if not overrides:
        return {}
    if not isinstance(overrides, dict):
        raise ValueError(
            f"quickstart overrides must be a mapping of "
            f"{{field: value}}, got {type(overrides).__name__}"
        )
    unknown = set(overrides) - set(QUICKSTART_BUNDLE_INIT_DEFAULTS)
    if unknown:
        raise ValueError(
            f"unknown quickstart override key(s): {sorted(unknown)}. "
            f"Overridable keys: {sorted(QUICKSTART_BUNDLE_INIT_DEFAULTS)}"
        )
    validated: Dict[str, Any] = {}
    for key, raw in overrides.items():
        validator = _QUICKSTART_OVERRIDE_VALIDATORS.get(key)
        validated[key] = validator(raw) if validator else raw
    return validated


def write_quickstart_config_file(
    dest_dir: Path, overrides: Optional[Dict[str, Any]] = None
) -> Path:
    """Write a `databricks bundle init --config-file` JSON to ``dest_dir``.

    The JSON pre-answers every prompt declared in
    ``databricks_template_schema.json`` with the developer-friendly defaults
    in :data:`QUICKSTART_BUNDLE_INIT_DEFAULTS`, so the user can scaffold a
    runnable-modulo-credentials bundle in one shot without wading through
    14 prompts. They still need to point ``sdp_meta_dependency`` at a real
    PyPI coordinate or wheel before deploy (the schema's default is the
    sentinel ``__SET_ME__`` and ``bundle-validate`` rejects it).

    ``overrides`` lets a caller change individual answers (e.g.
    ``{"uc_catalog_name": "acme_prod"}``) while keeping every other default,
    so quickstart stays one-shot even when the target catalog/schema isn't
    ``main``. Each override is validated against the schema's rules; unknown
    keys are rejected.

    Returns the path to the written file. Caller is responsible for cleanup
    if the file lives in a tmp dir.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    merged = dict(QUICKSTART_BUNDLE_INIT_DEFAULTS)
    merged.update(_validated_quickstart_overrides(overrides))
    cfg_path = dest_dir / "sdp_meta_quickstart.json"
    cfg_path.write_text(json.dumps(merged, indent=2))
    return cfg_path


def _load_bundle_prepare_wheel_config(wsi) -> BundlePrepareWheelCommand:
    uc_catalog = _ident_prompt(wsi, "Unity Catalog catalog name", kind="uc_catalog")
    uc_schema = _ident_prompt(
        wsi, "UC schema for the wheel volume",
        kind="uc_schema", default="sdp_meta_dataflowspecs",
    )
    uc_volume = _ident_prompt(
        wsi, "UC volume name", kind="uc_volume", default="sdp_meta_wheels",
    )
    # Defaults come from the standard pip env vars so users on networks that
    # require an internal mirror (e.g. PIP_INDEX_URL=https://pypi.internal...)
    # don't have to type the URL again here.
    pip_index_url = wsi._question(
        "pip --index-url (blank to use default / $PIP_INDEX_URL)",
        default=os.environ.get("PIP_INDEX_URL", ""),
    )
    pip_extra_index = wsi._question(
        "pip --extra-index-url (space-separated, blank for none)",
        default=os.environ.get("PIP_EXTRA_INDEX_URL", ""),
    )
    extras = [u for u in pip_extra_index.split() if u] if pip_extra_index else None
    create_choice = wsi._choice(
        "Auto-create the schema and volume if they don't exist?",
        ["True", "False"],
    )
    return BundlePrepareWheelCommand(
        uc_catalog=uc_catalog,
        uc_schema=uc_schema,
        uc_volume=uc_volume,
        pip_index_url=pip_index_url or None,
        pip_extra_index_urls=extras,
        create_if_missing=(create_choice == "True"),
    )


def _load_bundle_validate_config(wsi) -> BundleValidateCommand:
    bundle_dir = wsi._question("Bundle directory", default=".")
    target = wsi._question("Bundle target (blank for default)", default="")
    return BundleValidateCommand(
        bundle_dir=bundle_dir,
        target=target or None,
    )


def _load_bundle_add_pipeline_config(wsi) -> BundleAddPipelineCommand:
    """Interactive loader for `bundle-add-pipeline`."""
    bundle_dir = wsi._question("Bundle directory", default=".")
    name = wsi._question(
        "Pipeline name (letters, numbers, underscores)", default="additional"
    )
    layer = wsi._choice("Layer", ["bronze", "silver", "bronze_silver"])
    pipeline_mode = "split"
    if layer == "bronze_silver":
        pipeline_mode = wsi._choice("Pipeline mode", ["split", "combined"])
    dataflow_group = wsi._question("data_flow_group", default="additional_group")
    bronze_schema = None
    silver_schema = None
    if layer in ("bronze", "bronze_silver"):
        bronze_schema = wsi._question(
            "Bronze target schema (blank = bundle default)", default=""
        ) or None
    if layer in ("silver", "bronze_silver"):
        silver_schema = wsi._question(
            "Silver target schema (blank = bundle default)", default=""
        ) or None
    dry_run = (
        wsi._choice("Dry run (preview only, no file write)?", ["False", "True"])
        == "True"
    )
    return BundleAddPipelineCommand(
        bundle_dir=bundle_dir,
        pipeline=PipelineSpec(
            name=name,
            layer=layer,
            pipeline_mode=pipeline_mode,
            dataflow_group=dataflow_group,
            bronze_target_schema=bronze_schema,
            silver_target_schema=silver_schema,
        ),
        dry_run=dry_run,
    )


def _ask_subscription(wsi, topic_question: str) -> Dict[str, str]:
    """Ask for a Kafka/Event Hubs subscription strategy, then only its value."""
    strategy = wsi._choice("Subscription strategy", list(SUBSCRIPTION_OPTIONS))
    if strategy == "subscribePattern":
        return {
            "kafka_subscribe_pattern": wsi._question(
                "subscribePattern (Java regular expression)"
            )
        }
    if strategy == "assign":
        return {
            "kafka_assign": wsi._question(
                'assign (JSON, e.g. {"orders":[0,1]})'
            )
        }
    return {"kafka_topic": wsi._question(topic_question)}


def _load_bundle_add_flow_config(wsi) -> BundleAddFlowCommand:
    """Interactive loader for `bundle-add-flow`.

    Two routes:
    - ``from-csv`` for batch additions (one prompt for the CSV path).
    - single-flow interactive prompts that depend on the chosen source format.
    """
    bundle_dir = wsi._question("Bundle directory", default=".")
    mode = wsi._choice("Add a single flow or batch from CSV?", ["single", "csv"])
    dry_run_choice = wsi._choice("Dry run (preview only, no file write)?", ["False", "True"])
    dry_run = dry_run_choice == "True"

    if mode == "csv":
        # Default to the shipped sample's real location so hitting Enter from
        # the bundle root just works (the file lives under conf/samples/, not
        # the bundle root).
        csv_path = wsi._question("Path to CSV file", default="conf/samples/flows.csv")
        return BundleAddFlowCommand(
            bundle_dir=bundle_dir,
            from_csv=csv_path,
            dry_run=dry_run,
        )

    source_format = wsi._choice("Source format", sorted(SUPPORTED_SOURCE_FORMATS))
    bronze_table = wsi._question("Bronze table name (leave blank if silver-only)", default="")
    silver_table = wsi._question("Silver table name (blank = same as bronze)", default="")
    data_flow_id = wsi._question("data_flow_id (use `auto` to auto-increment)", default="auto")
    data_flow_group = wsi._question("data_flow_group (blank = use bundle default)", default="")
    flow_layer = wsi._question(
        "Flow layer (blank = use bundle default)", default=""
    )
    if flow_layer and flow_layer not in ("bronze", "silver", "bronze_silver"):
        raise ValueError(
            "Flow layer must be blank or one of: bronze, silver, bronze_silver"
        )
    bronze_target_schema = wsi._question(
        "Bronze target schema (blank = use bundle default)", default=""
    )
    silver_target_schema = wsi._question(
        "Silver target schema (blank = use bundle default)", default=""
    )

    spec_kwargs: Dict[str, Any] = {
        "source_format": source_format,
        "bronze_table": bronze_table or None,
        "silver_table": silver_table or None,
        "data_flow_id": data_flow_id,
        "data_flow_group": data_flow_group or None,
        "layer": flow_layer or None,
        "bronze_target_schema": bronze_target_schema or None,
        "silver_target_schema": silver_target_schema or None,
    }

    if source_format == "cloudFiles":
        spec_kwargs["source_path"] = wsi._question(
            "Source path (e.g. /Volumes/raw/landing/orders/)", default=""
        ) or None
        spec_kwargs["source_schema_path"] = wsi._question(
            "Source schema DDL path (blank to skip)", default=""
        ) or None
    elif source_format == "delta":
        spec_kwargs["source_database"] = wsi._question("Source database", default="") or None
        spec_kwargs["source_table"] = wsi._question("Source table", default="") or None
    elif source_format == "kafka":
        spec_kwargs["kafka_bootstrap_servers"] = wsi._question(
            "kafka.bootstrap.servers", default="<your-kafka-host>:9092"
        )
        spec_kwargs.update(_ask_subscription(wsi, "subscribe (topic name)"))
    elif source_format == "eventhub":
        spec_kwargs["kafka_bootstrap_servers"] = wsi._question(
            "eventhub.namespace", default="<your-eventhub-namespace>"
        )
        spec_kwargs.update(_ask_subscription(wsi, EVENTHUB_NAME))
    elif source_format == "snapshot":
        spec_kwargs["source_path"] = wsi._question(
            "Snapshot source path (e.g. /Volumes/raw/snapshots/orders/)", default=""
        ) or None

    return BundleAddFlowCommand(
        bundle_dir=bundle_dir,
        flows=[FlowSpec(**spec_kwargs)],
        dry_run=dry_run,
    )
