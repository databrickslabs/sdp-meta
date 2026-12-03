"""Local contract validation for SQL Gold models; not a pipeline runtime."""

import argparse
import re
from collections.abc import Mapping
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

import yaml


_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_DEFAULT_MODEL_DIR = Path("gold/models")
_SPEC_DIR = Path("gold/specs")


class _UniqueKeyLoader(yaml.SafeLoader):
    def flatten_mapping(self, node):
        # PyYAML normally discards merge keys when it expands them.
        merge_seen = False
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                if merge_seen:
                    raise yaml.constructor.ConstructorError(
                        "while constructing a mapping", node.start_mark,
                        "found duplicate key '<<'", key_node.start_mark,
                    )
                merge_seen = True
        super().flatten_mapping(node)

    def construct_mapping(self, node, deep=False):
        if not isinstance(node, yaml.MappingNode):
            return super().construct_mapping(node, deep=deep)
        self.flatten_mapping(node)
        mapping = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            try:
                duplicate = key in mapping
            except TypeError as exc:
                raise yaml.constructor.ConstructorError(
                    "while constructing a mapping", node.start_mark,
                    "found unhashable key", key_node.start_mark,
                ) from exc
            if duplicate:
                raise yaml.constructor.ConstructorError(
                    "while constructing a mapping", node.start_mark,
                    f"found duplicate key {key!r}", key_node.start_mark,
                )
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


def _mapping(value, label, *, required=(), optional=()):
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be a mapping")
    if required:
        missing = set(required) - value.keys()
        unknown = value.keys() - set(required) - set(optional)
        if missing or unknown:
            raise ValueError(
                f"{label}: missing {sorted(missing)}, "
                f"unknown {sorted(map(str, unknown))}"
            )
    return value


def _identifier(value, label):
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise ValueError(f"{label} must be a regular SQL identifier")


def _input_alias(kind, name, label):
    if kind == "uc_table":
        parts = name.split(".") if isinstance(name, str) else []
        if len(parts) != 3 or not all(_NAME.fullmatch(part) for part in parts):
            raise ValueError(
                f"{label} must be a fully qualified catalog.schema.table "
                "using regular SQL identifiers"
            )
        return parts[-1]
    _identifier(name, label)
    return name


def _bundle_path(root, relative, label):
    """Return a lexical path under the resolved bundle root, without symlink hops."""
    relative = Path(relative)
    if relative.is_absolute() or relative.drive or relative.root or ".." in relative.parts:
        raise ValueError(f"{label} must be a bundle-relative path without '..'")
    path = root
    for part in relative.parts:
        path /= part
        if path.is_symlink():
            raise ValueError(f"{label} must not resolve through a symlink: {path}")
    return path


def _model_path(root, model_dir, name):
    if not isinstance(model_dir, (str, Path)) or not str(model_dir).strip():
        raise ValueError("model_dir must be a bundle-relative path")
    directory = _bundle_path(root, model_dir, "model_dir")
    if directory == root:
        raise ValueError("model_dir must be a directory below the bundle root")
    if directory.exists() and not directory.is_dir():
        raise ValueError(f"model_dir must be a directory: {model_dir}")
    relative = directory.relative_to(root) / f"{name}.sql"
    return _bundle_path(root, relative, "model.path")


def _columns(value, label):
    if not isinstance(value, list) or not value:
        raise ValueError(f"{label} must be a non-empty list of column names")
    for column in value:
        _identifier(column, label)
    if len({column.casefold() for column in value}) != len(value):
        raise ValueError(f"{label} contains duplicate columns")


def load_gold_model_spec(spec_path, bundle_dir, *, model_dir=_DEFAULT_MODEL_DIR, require_model=False):
    """Validate a v1 spec; require_model checks file existence, not SQL declarations."""
    with Path(spec_path).open(encoding="utf-8") as handle:
        spec = yaml.load(handle, Loader=_UniqueKeyLoader)
    return _validate_gold_model_spec(
        spec, bundle_dir, model_dir=model_dir, require_model=require_model
    )


def _validate_gold_model_spec(spec, bundle_dir, *, model_dir, require_model=False):
    spec = _mapping(
        spec,
        "Gold spec",
        required=("version", "name", "inputs", "output", "model"),
        optional=("tests",),
    )
    if type(spec["version"]) is not int or spec["version"] != 1:
        raise ValueError("Gold spec version must be 1")
    _identifier(spec["name"], "Gold model name")
    inputs = _mapping(spec["inputs"], "inputs")
    if not inputs:
        raise ValueError("Declare at least one input")
    aliases = set()
    for alias, source in inputs.items():
        _identifier(alias, "input alias")
        if alias.casefold() in aliases:
            raise ValueError(f"Duplicate input alias: {alias}")
        aliases.add(alias.casefold())
        source = _mapping(source, f"input {alias}")
        if set(source) not in ({"silver_table"}, {"gold_model"}, {"uc_table"}):
            raise ValueError(f"input {alias} must declare one of silver_table, gold_model, or uc_table")
        kind, name = next(iter(source.items()))
        _input_alias(kind, name, f"input {alias}.{kind}")
        if kind == "gold_model" and name.casefold() == spec["name"].casefold():
            raise ValueError("A Gold model cannot reference itself")

    output = _mapping(
        spec["output"], "output", required=("type", "grain"), optional=("columns",)
    )
    if output["type"] != "materialized_view":
        raise ValueError("v1 supports materialized_view outputs only")
    _columns(output["grain"], "output.grain")
    if "columns" in output:
        columns = _mapping(output["columns"], "output.columns")
        _columns(list(columns), "output.columns")
        if any(not isinstance(kind, str) or not kind.strip() for kind in columns.values()):
            raise ValueError("output.columns must map column names to SQL types")
        if not set(output["grain"]).issubset(columns):
            raise ValueError("output.columns must include every grain column")
    model = _mapping(
        spec["model"], "model", required=("mode", "path"), optional=("description",)
    )
    if model["mode"] == "agent_authored":
        description = model.get("description")
        if not isinstance(description, str) or not description.strip():
            raise ValueError("agent_authored models require a prose description")
    elif model["mode"] != "bring_your_own":
        raise ValueError("v1 supports agent_authored and bring_your_own models")

    root = Path(bundle_dir).resolve()
    expected_path = _model_path(root, model_dir, spec["name"])
    expected = expected_path.relative_to(root).as_posix()
    if model["path"] != expected:
        raise ValueError(f"model.path must be {expected}")
    if require_model and not expected_path.is_file():
        raise ValueError(f"Missing native model: {expected}")

    tests = spec.get("tests", [])
    if not isinstance(tests, list):
        raise ValueError("tests must be a list")
    for test in tests:
        test = _mapping(test, "test")
        if set(test) not in ({"unique"}, {"not_null"}):
            raise ValueError("v1 tests support unique or not_null")
        kind, columns = next(iter(test.items()))
        _columns(columns, f"test {kind}")
        if "columns" in output and not set(columns).issubset(output["columns"]):
            raise ValueError(f"test {kind} references undeclared output columns")
    return spec


def init_gold_model_spec(
    bundle_dir, *, name, grain, silver_inputs=(), gold_inputs=(), uc_inputs=(),
    mode="agent_authored", description=None, model_dir=_DEFAULT_MODEL_DIR,
):
    """Write a valid model spec without replacing existing files."""
    _identifier(name, "Gold model name")
    inputs = {}
    aliases = set()
    for kind, names in (
        ("silver_table", silver_inputs), ("gold_model", gold_inputs), ("uc_table", uc_inputs)
    ):
        for source in names:
            alias = _input_alias(kind, source, f"{kind} input")
            if alias.casefold() in aliases:
                raise ValueError(f"Duplicate input alias: {alias}")
            aliases.add(alias.casefold())
            inputs[alias] = {kind: source}
    root = Path(bundle_dir).resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"Bundle root is not a directory: {root}")
    spec = {
        "version": 1,
        "name": name,
        "inputs": inputs,
        "output": {"type": "materialized_view", "grain": grain},
        "model": {
            "mode": mode,
            "path": _model_path(root, model_dir, name).relative_to(root).as_posix(),
        },
    }
    if description is not None:
        spec["model"]["description"] = description
    _validate_gold_model_spec(spec, root, model_dir=model_dir)
    path = _bundle_path(root, _SPEC_DIR / f"{name}.yml", "Gold spec path")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("x", encoding="utf-8") as handle:
            handle.write(yaml.safe_dump(spec, sort_keys=False))
    except FileExistsError as exc:
        raise ValueError(f"Gold spec already exists: {path}") from exc
    return path


def gold_delivery_errors(
    bundle_dir: str | Path, model_dir: str | Path, datasets: Mapping[str, tuple[Path, str]],
    *, standalone: bool = False,
) -> list[str]:
    """Check immediate gold/specs YAML files against the bundle's native dataset registry.

    Dataset keys are lowercase names; values are absolute source paths and normalized SQL kinds.
    """
    try:
        root = Path(bundle_dir).resolve()
        spec_dir = _bundle_path(root, _SPEC_DIR, "Gold spec directory")
        if not spec_dir.exists():
            return []
        paths = sorted(path for path in spec_dir.iterdir() if path.suffix.lower() in {".yml", ".yaml"})
    except (OSError, RuntimeError, ValueError) as exc:
        return [f"{_SPEC_DIR.as_posix()}: {exc}"]

    errors = []
    specs = {}
    for path in paths:
        relative = path.relative_to(root)
        prefix = relative.as_posix()
        try:
            _bundle_path(root, relative, "Gold spec path")
            if not path.is_file():
                raise ValueError("Gold spec must be a regular file")
            spec = load_gold_model_spec(path, root, model_dir=model_dir)
        except (OSError, ValueError, yaml.YAMLError) as exc:
            errors.append(f"{prefix}: {exc}")
            continue

        name = spec["name"].lower()
        if name in specs:
            other, _ = specs[name]
            errors.append(f"{prefix}: duplicate Gold spec name {spec['name']!r} (also in {other})")
            continue
        specs[name] = (prefix, spec)

        dataset = datasets.get(name)
        if dataset is None:
            errors.append(f"{prefix}: missing native dataset declaration for {spec['name']!r}")
            continue
        actual_path, actual_kind = dataset
        expected_path = root / spec["model"]["path"]
        expected_kind = spec["output"]["type"]
        if actual_kind != expected_kind:
            errors.append(f"{prefix}: dataset {spec['name']!r} has type {actual_kind}, expected {expected_kind}")
        if actual_path != expected_path:
            actual_path = actual_path.relative_to(root) if actual_path.is_relative_to(root) else actual_path
            errors.append(
                f"{prefix}: dataset {spec['name']!r} is declared in {actual_path}, "
                f"expected {spec['model']['path']}"
            )

    graph = TopologicalSorter()
    for name, (prefix, spec) in specs.items():
        graph.add(name)
        for alias, source in spec["inputs"].items():
            if standalone and "silver_table" in source:
                errors.append(f"{prefix}: standalone Gold input {alias!r} must use uc_table")
            if "gold_model" not in source:
                continue
            dependency = source["gold_model"]
            key = dependency.lower()
            if key not in datasets:
                errors.append(f"{prefix}: input {alias!r} references missing Gold dataset {dependency!r}")
            if key in specs:
                graph.add(name, key)
    try:
        graph.prepare()
    except CycleError as exc:
        cycle = " -> ".join(specs[name][1]["name"] for name in exc.args[1])
        errors.append(f"Gold spec dependency cycle: {cycle}")
    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spec", type=Path)
    parser.add_argument("--bundle-dir", type=Path, default=Path("."))
    parser.add_argument("--model-dir", type=Path, default=_DEFAULT_MODEL_DIR)
    parser.add_argument("--require-model", action="store_true", help="require the native SQL file to exist")
    args = parser.parse_args(argv)
    try:
        spec = load_gold_model_spec(
            args.spec, args.bundle_dir, model_dir=args.model_dir, require_model=args.require_model
        )
    except (OSError, ValueError, yaml.YAMLError) as exc:
        parser.error(str(exc))
    print(f"Gold model spec is valid: {spec['name']}")


if __name__ == "__main__":
    main()
