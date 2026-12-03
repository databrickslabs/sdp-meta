"""Offline sync filtering for local Gold model paths."""

import os
import posixpath
import re
from dataclasses import dataclass
from fnmatch import fnmatchcase
from functools import lru_cache
from pathlib import Path

from databricks.labs.sdp_meta.gold_bundle_config import bundle_relative_path


_SUBSTITUTION = re.compile(r"\$\{([^{}]*)\}")


def _match_path(pattern: tuple[str, ...], parts: tuple[str, ...]) -> bool:
    @lru_cache(maxsize=None)
    def match(i, j):
        if i == len(pattern):
            return j == len(parts)
        if pattern[i] == "**":
            # A trailing '/**' matches entries inside a directory, not the
            # directory itself. A bare '**' matches all entries.
            if i == len(pattern) - 1:
                return j < len(parts)
            return match(i + 1, j) or (j < len(parts) and match(i, j + 1))
        return j < len(parts) and fnmatchcase(parts[j], pattern[i]) and match(i + 1, j + 1)

    return match(0, 0)


def _matches(pattern: str, parts: tuple[str, ...], *, directory=False) -> bool:
    """Match a bundle-root-relative path using Git-style glob components."""
    directory_only = pattern.endswith("/")
    anchored = pattern.startswith("/")
    pattern = pattern.strip("/")
    if not pattern:
        return False
    tokens = tuple(pattern.split("/"))
    if anchored or len(tokens) > 1:
        end = len(parts) if directory_only and not directory else len(parts) + 1
        return any(_match_path(tokens, parts[:length]) for length in range(1, end))
    candidates = parts[:-1] if directory_only and not directory else parts
    return any(fnmatchcase(part, pattern) for part in candidates)


def _pattern_result(patterns, parts, *, directory=False):
    result = False
    for pattern in patterns:
        if not pattern or pattern.startswith("#"):
            continue
        negative = pattern.startswith("!")
        value = pattern[1:] if negative or pattern.startswith(("\\!", "\\#")) else pattern
        if _matches(value, parts, directory=directory):
            result = not negative
    return result


def _sync_patterns(config: dict, key: str) -> list[str]:
    sync = config.get("sync") or {}
    if not isinstance(sync, dict):
        raise ValueError("Bundle `sync` must be a mapping")
    patterns = sync.get(key) or []
    if not isinstance(patterns, list) or not all(isinstance(item, str) for item in patterns):
        raise ValueError(f"Bundle `sync.{key}` must be a list of path patterns")
    return patterns


def expand_gold_variables(pattern, resolve_variable, seen=(), *, bundle_target=None):
    def substitute(match):
        reference = match[1]
        if reference == "bundle.target" and bundle_target is not None:
            return bundle_target
        if not reference.startswith("var.") or resolve_variable is None:
            raise ValueError(f"unresolved substitution {match[0]}")
        name = reference[4:]
        if name in seen:
            raise ValueError(f"cyclic variable reference {match[0]}")
        value = resolve_variable(name)
        if not isinstance(value, str):
            raise ValueError(f"unresolved substitution {match[0]}")
        return expand_gold_variables(value, resolve_variable, (*seen, name), bundle_target=bundle_target)

    result = _SUBSTITUTION.sub(substitute, pattern)
    if "${" in result:
        raise ValueError(f"invalid substitution in {result!r}")
    return result


@dataclass(frozen=True)
class _SyncRules:
    root: Path
    paths: tuple[Path, ...]
    include: tuple[str, ...]
    exclude: tuple[str, ...]


def gold_sync_rules(root, config, target_config, *, resolve_variable=None, bundle_target=None):
    """Resolve the CLI's sync root, explicit scan paths and filter patterns."""
    def raw_paths(key):
        return tuple(bundle_relative_path(value) for value in
                     _sync_patterns(config, key) + _sync_patterns(target_config, key))

    def expand(value, key):
        try:
            return expand_gold_variables(value, resolve_variable, bundle_target=bundle_target)
        except ValueError as exc:
            raise ValueError(f"Cannot check bundle `sync.{key}`: {exc}") from exc

    paths = raw_paths("paths")
    if not any((section.get("sync") or {}).get("paths") is not None for section in (config, target_config)):
        paths = (".",)
    # The CLI infers the common ancestor before interpolating variables.
    sync_root = Path(os.path.commonpath([root, *(os.path.normpath(root / p) for p in paths)]))
    prefix = root.relative_to(sync_root).as_posix()

    def rebase(path, key):
        return expand(posixpath.normpath(posixpath.join(prefix, path)), key)

    resolved_paths = tuple(Path(os.path.normpath(sync_root / rebase(p, "paths"))) for p in paths)
    if any(not path.is_relative_to(sync_root) for path in resolved_paths):
        raise ValueError("Cannot check bundle `sync.paths`: resolved path escapes the sync root")
    return _SyncRules(sync_root, resolved_paths,
                      tuple(rebase(p, "include") for p in raw_paths("include")),
                      tuple(rebase(p, "exclude") for p in raw_paths("exclude")))


def gold_sync_patterns(config, target_config, *, resolve_variable=None, bundle_target=None):
    """Return resolved include/exclude patterns for a bundle-root sync."""
    rules = gold_sync_rules(
        Path.cwd(), config, target_config, resolve_variable=resolve_variable, bundle_target=bundle_target,
    )
    return rules.include, rules.exclude


def _repository_exclude(git_root: Path) -> Path | None:
    git_dir = git_root / ".git"
    if git_dir.is_file():
        # A linked worktree keeps repository-wide ignores in its common Git directory.
        git_dir_value = next(
            (line.removeprefix("gitdir: ").strip() for line in git_dir.read_text(encoding="utf-8").splitlines()
             if line.startswith("gitdir: ")),
            "",
        )
        if not git_dir_value:
            return None
        git_dir = git_root / git_dir_value
        try:
            common_dir = (git_dir / "commondir").read_text(encoding="utf-8").partition("\n")[0].strip()
        except FileNotFoundError:
            return None
        git_dir = git_dir / common_dir
    return git_dir / "info/exclude"


def gold_sync_filter(root: Path, config: dict, target_config: dict, *, rules=None):
    """Return a predicate for models excluded by bundle/target sync rules."""
    rules = rules if rules is not None else gold_sync_rules(root, config, target_config)
    git_root = next((p for p in (root, *root.parents) if (p / ".git").exists()), rules.root)
    repo_exclude = _repository_exclude(git_root)

    @lru_cache(maxsize=None)
    def ignore_patterns(file):
        try:
            return tuple(line.rstrip() for line in file.read_text(encoding="utf-8").splitlines())
        except FileNotFoundError:
            return ()

    def excluded_from_sync(path: Path) -> bool:
        parts = path.relative_to(rules.root).parts
        if _pattern_result(rules.exclude, parts):
            return True
        if _pattern_result(rules.include, parts):
            return False
        if not any(path.is_relative_to(parent) for parent in rules.paths):
            return True

        git_parts = path.relative_to(git_root).parts
        scopes = [(0, repo_exclude)] if repo_exclude is not None else []
        for depth in range(len(git_parts)):
            parent = git_root.joinpath(*git_parts[:depth])
            scopes.append((depth, parent / ".gitignore"))
            # Native sync treats each ignore file independently: a negation can
            # cancel a rule in that file, but cannot undo another file's match.
            if any(
                _pattern_result(
                    ignore_patterns(file), git_parts[scope_depth:depth + 1],
                    directory=depth < len(git_parts) - 1,
                )
                for scope_depth, file in scopes
            ):
                # The sync walk does not descend into an ignored directory.
                return True
        return False

    return excluded_from_sync
