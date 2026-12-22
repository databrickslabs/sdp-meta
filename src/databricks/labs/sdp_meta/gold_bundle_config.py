"""Offline DAB configuration loading for Gold validation."""

import os
import posixpath
import re
from pathlib import Path

import yaml


class _UniqueKeyLoader(yaml.SafeLoader):
    # PyYAML's default YAML 1.1 rules treat unquoted names such as `on` and
    # `no` as booleans; DAB's YAML loader treats these as strings.
    yaml_implicit_resolvers = {
        key: [rule for rule in rules if rule[0] != "tag:yaml.org,2002:bool"]
        for key, rules in yaml.SafeLoader.yaml_implicit_resolvers.items()
    }

    def flatten_mapping(self, node):
        # Check the explicit keys before PyYAML expands `<<` merges. Explicit
        # keys may override anchor defaults, but may not override one another.
        if not getattr(node, "_explicit_keys_checked", False):
            node._explicit_keys_checked = True
            seen = set()
            for key_node, _ in node.value:
                is_merge = key_node.tag == "tag:yaml.org,2002:merge"
                key = "<<" if is_merge else self.construct_object(key_node)
                if not isinstance(key, str):
                    raise yaml.YAMLError(f"{key_node.start_mark}: expected a string mapping key")
                identity = (key, is_merge)
                if identity in seen:
                    raise yaml.YAMLError(f"{key_node.start_mark}: duplicate key {key!r}")
                seen.add(identity)
        super().flatten_mapping(node)


_UniqueKeyLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool", re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"), "tTfF"
)


def parse_bundle_yaml(text):
    """Parse bundle YAML without YAML 1.1's legacy boolean spellings."""
    doc = yaml.load(text, Loader=_UniqueKeyLoader)
    return {} if doc is None else doc


class _LocatedPath(str):
    def __new__(cls, value, directory="."):
        instance = super().__new__(cls, value)
        instance.directory = directory
        return instance


def bundle_relative_path(value, *, default_directory="."):
    """Apply the DAB path base while leaving substitutions intact."""
    directory = getattr(value, "directory", default_directory)
    # Go filepath.Join (used for sync) does not discard an earlier component
    # when a later component starts with a slash.
    prefix = "" if directory == "." else directory + "/"
    return posixpath.normpath((prefix + value).lstrip("/") or ".")


def _record_path_origins(doc, source):
    directory = posixpath.dirname(source) or "."
    for section in (doc, *(doc.get("targets") or {}).values()):
        sync = section.get("sync") or {}
        for field in ("paths", "include", "exclude"):
            if sync.get(field) is not None:
                sync[field] = [_LocatedPath(value, directory) for value in sync[field]]
        for pipeline in ((section.get("resources") or {}).get("pipelines") or {}).values():
            path = pipeline.get("root_path")
            if isinstance(path, str):
                pipeline["root_path"] = _LocatedPath(path, directory)
            libraries = pipeline.get("libraries")
            if isinstance(libraries, list):
                for library in libraries:
                    glob = library.get("glob") if isinstance(library, dict) else None
                    if isinstance(glob, dict) and isinstance(glob.get("include"), str):
                        glob["include"] = _LocatedPath(glob["include"], directory)


def _copy_tree(value, where, active=None):
    """Make an independent tree, rejecting recursive aliases."""
    if not isinstance(value, (dict, list)):
        return value
    active = set() if active is None else active
    if id(value) in active:
        raise ValueError(f"{where}: recursive YAML alias")
    active.add(id(value))
    try:
        if isinstance(value, dict):
            result = {}
            for key, child in value.items():
                if not isinstance(key, str):
                    raise ValueError(f"{where}: expected a string mapping key, got {key!r}")
                result[key] = _copy_tree(child, f"{where}.{key}", active)
            return result
        return [_copy_tree(child, f"{where}[{i}]", active) for i, child in enumerate(value)]
    finally:
        active.remove(id(value))


def _mapping(value, where):
    if not isinstance(value, dict):
        raise ValueError(f"{where}: expected a mapping")
    return value


def _strings(value, where):
    if not isinstance(value, list) or any(
        not isinstance(item, str) or not item.strip() for item in value
    ):
        raise ValueError(f"{where}: expected a list of non-empty strings")
    return value


def _tasks_by_key(value, where):
    if not isinstance(value, list):
        raise ValueError(f"{where}: expected a task list")
    result = {}
    for i, task in enumerate(value):
        task_where = f"{where}[{i}]"
        key = _mapping(task, task_where).get("task_key")
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{task_where}: expected a non-empty task_key")
        if key in result:
            raise ValueError(f"{task_where}: duplicate task_key {key!r}")
        result[key] = task
    return result


def _validate_sections(doc, where):
    for section in ("resources", "sync", "variables"):
        if section in doc and doc[section] is not None:
            _mapping(doc[section], f"{where}.{section}")
    sync = doc.get("sync") or {}
    for field in ("paths", "include", "exclude"):
        if field in sync and sync[field] is not None:
            _strings(sync[field], f"{where}.sync.{field}")
    resources = doc.get("resources") or {}
    for kind in ("jobs", "pipelines"):
        if resources.get(kind) is None:
            continue
        kind_where = f"{where}.resources.{kind}"
        for key, resource in _mapping(resources[kind], kind_where).items():
            resource_where = f"{kind_where}.{key}"
            _mapping(resource, resource_where)
            if kind == "jobs" and key == "pipelines" and resource.get("tasks") is not None:
                _tasks_by_key(resource["tasks"], f"{resource_where}.tasks")


def _validate_document(doc, where):
    _mapping(doc, where)
    if doc.get("include") is not None:
        _strings(doc["include"], f"{where}.include")
    _validate_sections(doc, where)
    if doc.get("targets") is not None:
        for name, target in _mapping(doc["targets"], f"{where}.targets").items():
            target_where = f"{where}.targets.{name}"
            _validate_sections(_mapping(target, target_where), target_where)


def _is_job_tasks(path):
    if len(path) >= 2 and path[0] == "targets":
        path = path[2:]
    return len(path) == 4 and path[:2] == ("resources", "jobs") and path[3] == "tasks"


def target_variable_definition(value):
    # DAB desugars target variable assignments before merging files. Preserve
    # shorthand in the output when no other file defines the same assignment.
    allowed = (
        {"default", "type", "description"}, {"default", "type"}, {"default", "description"},
        {"lookup", "description"}, {"default"}, {"lookup"},
    )
    if isinstance(value, dict) and value.keys() in allowed:
        return value
    return {"default": value}


def _merge(left, right, source, path=()):
    if left is None or right is None:
        return right if left is None else left
    where = f"{source}: {'.'.join(path)}"
    if len(path) == 4 and path[0] == "targets" and path[2] == "variables":
        left, right = target_variable_definition(left), target_variable_definition(right)
    if _is_job_tasks(path) and path[-2] != "pipelines" and not (
        isinstance(left, list) and isinstance(right, list)
    ):
        # Other jobs can use complex-variable references for their task lists.
        # Gold never inspects them; leave substitutions unresolved.
        return right
    if isinstance(left, dict) and isinstance(right, dict):
        result = dict(left)
        for key, value in right.items():
            result[key] = _merge(result.get(key), value, source, (*path, key))
        return result
    if isinstance(left, list) and isinstance(right, list):
        if _is_job_tasks(path):
            result = _tasks_by_key(left, where)
            for key, task in _tasks_by_key(right, where).items():
                result[key] = _merge(result.get(key), task, source, (*path, key))
            return list(result.values())
        return left + right
    if isinstance(left, (dict, list)) or isinstance(right, (dict, list)):
        raise ValueError(
            f"{where}: cannot merge {type(left).__name__} with {type(right).__name__}"
        )
    return right


def _glob_component(part):
    # DAB uses Go filepath.Glob: stars never cross a path separator, including
    # `**`, and dotfiles are not implicitly excluded.
    tokens = []
    i = 0
    while i < len(part):
        char = part[i]
        i += 1
        if char in "*?":
            tokens.append(".*" if char == "*" else ".")
        elif char == "[":
            end = part.find("]", i)
            if end < 0:
                raise ValueError("unclosed character class")
            members = part[i:end]
            negated = members.startswith("^")
            members = members[negated:]
            if not members:
                raise ValueError("empty character class")
            ranges = re.escape(members).replace(r"\-", "-")
            tokens.append("[" + ("^" if negated else "") + ranges + "]")
            i = end + 1
        else:
            tokens.append(re.escape(char))
    return re.compile("".join(tokens), re.DOTALL)


def _include_files(bundle_dir, pattern):
    where = f"databricks.yml: include {pattern!r}"
    if Path(pattern).is_absolute() or Path(pattern).root:
        raise ValueError(f"{where}: expected a relative path")
    if "\\" in pattern or "\x00" in pattern:
        raise ValueError(f"{where}: unsupported path escape")
    parts = Path(os.path.normpath(pattern)).parts
    if not parts or parts[0] == "..":
        raise ValueError(f"{where}: expected a path within the bundle directory")
    try:
        # Validate all components even if an earlier directory does not exist.
        components = [
            _glob_component(part) if any(c in part for c in "*?[") else None
            for part in parts
        ]
    except (ValueError, re.error) as exc:
        raise ValueError(f"{where}: invalid glob ({exc})") from exc

    matches = [bundle_dir]
    try:
        for part, matcher in zip(parts, components):
            next_matches = []
            for parent in matches:
                if not parent.is_dir():
                    continue
                candidates = (
                    (entry for entry in parent.iterdir() if matcher.fullmatch(entry.name))
                    if matcher is not None else (parent / part,)
                )
                for candidate in candidates:
                    if not candidate.resolve().is_relative_to(bundle_dir):
                        relative = candidate.relative_to(bundle_dir)
                        raise ValueError(f"{where}: {relative} escapes the bundle directory")
                    if candidate.exists() or candidate.is_symlink():
                        next_matches.append(candidate)
            matches = next_matches
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"{where}: {exc}") from exc
    if not matches and not any(components):
        raise ValueError(f"{where}: does not match any files")
    return sorted(matches)


def load_gold_bundle_config(bundle_dir: Path, root: dict, *, staged=None, included_files=None) -> dict:
    """Merge root and explicitly included files, preserving target overlays.

    Only the caller-provided databricks.yml's include list is expanded; included
    documents cannot include more files. Patterns are processed in declaration
    order, with matches sorted within each pattern and confined to the bundle
    directory. No target is selected and no variable interpolation, workspace
    access, or sync traversal is performed.

    `staged` supplies proposed text for already existing files without writing
    it to disk. Includes through a symlink see the staged text for its target,
    but keep their own path origin. `included_files` receives expanded Paths.
    Raises ValueError with the source and field for malformed configuration.
    """
    doc = _copy_tree(root, "databricks.yml")
    _validate_document(doc, "databricks.yml")
    _record_path_origins(doc, "databricks.yml")
    bundle_dir = bundle_dir.resolve()
    staged_by_path = {path.resolve(): text for path, text in (staged or {}).items()}
    seen = {bundle_dir / "databricks.yml", bundle_dir / "databricks.yaml"}
    for pattern in doc.get("include") or []:
        for path in _include_files(bundle_dir, pattern):
            source = path.relative_to(bundle_dir).as_posix()
            if path in seen:
                continue
            seen.add(path)
            if path.suffix not in {".yml", ".yaml", ".json"} or not path.is_file():
                raise ValueError(f"{source}: included configuration must be a YAML or JSON file")
            try:
                text = staged_by_path.get(path.resolve())
                if text is None:
                    text = path.read_text(encoding="utf-8")
                included = parse_bundle_yaml(text)
            except (OSError, UnicodeError, yaml.YAMLError, RecursionError) as exc:
                raise ValueError(f"{source}: could not read included configuration ({exc})") from exc
            included = _copy_tree(included, source)
            _validate_document(included, source)
            _record_path_origins(included, source)
            included.pop("include", None)
            doc = _merge(doc, included, source)
            if included_files is not None:
                included_files.add(path)
    return doc


def effective_gold_workflow(pipelines, tasks, doc, target):
    """Apply DAB overlays, including additive libraries and keyed job tasks."""
    section = (doc.get("targets") or {}).get(target) or {}
    resources = section.get("resources") or {}
    job = (resources.get("jobs") or {}).get("pipelines") or {}
    return (
        _merge(pipelines, resources.get("pipelines"), "target override", ("resources", "pipelines")),
        _merge(tasks, job.get("tasks"), "target override", ("resources", "jobs", "pipelines", "tasks")),
    )


def patch_bundle_yaml(text, before, after):
    """Apply additive mapping/list edits and scalar replacements to YAML text.

    Only the new fragments are dumped. The original comments, scalar styles,
    aliases, ordering and other bytes are never reserialized. If a desired
    change is inherited through a YAML merge or shares an alias and cannot
    be made locally, fail closed before any file is written.
    """
    edits = []
    newline = "\r\n" if "\r\n" in text else "\n"

    def dump(value, *, flow=False):
        return yaml.safe_dump(value, sort_keys=False, default_flow_style=flow, width=10**9).rstrip()

    def add(node, additions, path):
        if not additions:
            return
        if node.flow_style:
            fragments = dump(additions, flow=True)[1:-1]
            if isinstance(node, yaml.MappingNode):
                # Locate '{' after any anchor/tag attached to the collection.
                offset = text.index("{", node.start_mark.index, node.end_mark.index) + 1
                edits.append((offset, offset, fragments + (", " if node.value else "")))
            else:
                offset = node.value[-1].end_mark.index if node.value else node.end_mark.index - 1
                edits.append((offset, offset, (", " if node.value else "") + fragments))
            return
        end = node.end_mark
        offset = end.index - end.column
        prefix = ""
        if end.index == len(text) and end.column:
            offset = end.index
            prefix = newline
        if isinstance(node, yaml.MappingNode):
            column = node.value[0][0].start_mark.column
        else:
            # A block sequence's node starts at its first '-' (or its anchor).
            column = node.start_mark.column
            if text[node.start_mark.index] != "-":
                raise ValueError(f"{path}: cannot edit an anchored block sequence")
        rendered = newline.join(" " * column + line for line in dump(additions).splitlines())
        edits.append((offset, offset, prefix + rendered + newline))

    def visit(node, old, new, path):
        if old == new:
            return
        if isinstance(node, yaml.MappingNode) and isinstance(old, dict) and isinstance(new, dict):
            nodes = {key.value: value for key, value in node.value if isinstance(key, yaml.ScalarNode)}
            for key, value in old.items():
                if key not in new or (value != new[key] and key not in nodes):
                    raise ValueError(f"{path}.{key}: cannot edit an inherited or removed YAML key")
                if value != new[key]:
                    visit(nodes[key], value, new[key], f"{path}.{key}")
            add(node, {key: value for key, value in new.items() if key not in old}, path)
        elif isinstance(node, yaml.SequenceNode) and isinstance(old, list) and isinstance(new, list):
            if len(new) < len(old):
                raise ValueError(f"{path}: cannot remove YAML sequence items")
            for i, (child, a, b) in enumerate(zip(node.value, old, new)):
                visit(child, a, b, f"{path}[{i}]")
            add(node, new[len(old):], path)
        elif isinstance(node, yaml.ScalarNode) and not isinstance(new, (dict, list)):
            value = dump(new).removesuffix("\n...")
            if node.style in ("|", ">"):
                value += newline
            edits.append((node.start_mark.index, node.end_mark.index, value))
        else:
            raise ValueError(f"{path}: cannot make a local YAML edit")

    visit(yaml.compose(text, Loader=_UniqueKeyLoader), before, after, "bundle YAML")
    offset = 0
    parts = []
    for start, end, value in sorted(edits, key=lambda edit: edit[0]):
        if start < offset:
            raise ValueError("Bundle YAML edits overlap")
        parts.extend((text[offset:start], value))
        offset = end
    parts.append(text[offset:])
    result = "".join(parts)
    if parse_bundle_yaml(result) != after:
        raise ValueError("Cannot preserve bundle YAML semantics while applying Gold changes")
    return result
