"""Discovery and compatibility checks for installed quality engines."""

from __future__ import annotations

import importlib.metadata
import inspect
import logging
import warnings
from dataclasses import dataclass
from typing import Optional
from urllib.parse import unquote, urlsplit
from packaging.requirements import InvalidRequirement, Requirement
from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.utils import (
    InvalidWheelFilename,
    canonicalize_name,
    parse_wheel_filename,
)
from packaging.version import InvalidVersion, Version

from databricks.labs.sdp_meta.quality.spi import (
    QUALITY_ENGINE_ENTRY_POINT_GROUP,
    SPI_API_VERSION,
    QualityEnginePlugin,
    plugin_diagnostic_schema_fingerprint,
)
from databricks.labs.sdp_meta.__about__ import __version__
from databricks.labs.sdp_meta.quality.errors import InvalidQualityConfiguration


logger = logging.getLogger("databricks.labs.sdp_meta")


class QualityEngineNotAvailable(InvalidQualityConfiguration):
    """Raised when a configured quality-engine plugin cannot be resolved."""


def _entry_points():
    discovered = importlib.metadata.entry_points()
    if hasattr(discovered, "select"):
        return discovered.select(group=QUALITY_ENGINE_ENTRY_POINT_GROUP)
    return discovered.get(QUALITY_ENGINE_ENTRY_POINT_GROUP, ())


def _discovered_plugin_distributions():
    """Return ``{engine name: canonical distribution name}`` for plugins."""
    builtins = ("lakeflow", "dqx")
    discovered = {}
    for ep in _entry_points():
        if ep.name.casefold() in builtins:
            continue
        dist = getattr(ep, "dist", None)
        dist_name = getattr(dist, "name", None)
        discovered[ep.name] = (
            canonicalize_name(dist_name) if dist_name else None
        )
    return discovered


def available_quality_engines():
    """Return built-in and installed plugin engine names."""
    builtins = ("lakeflow", "dqx")
    discovered = {
        name.casefold(): name for name in _discovered_plugin_distributions()
    }
    return builtins + tuple(
        discovered[name] for name in sorted(discovered)
    )


_DQX_DISTRIBUTION = "databricks-labs-dqx"
_SDP_META_DISTRIBUTION = "databricks-labs-sdp-meta"


@dataclass(frozen=True)
class _DependencySpec:
    """What a single pip dependency spec installs, as far as it can be known."""

    name: Optional[str]
    extras: frozenset = frozenset()
    specifier: Optional[SpecifierSet] = None
    version: Optional[Version] = None


def _wheel_name_and_version(location):
    """Return ``(name, version)`` for a wheel path or URL, else ``(None, None)``.

    URLs are parsed with ``urlsplit`` so query strings and fragments (for
    example signed-URL tokens) do not hide the ``.whl`` filename.
    """
    path = location.strip()
    if "://" in path:
        path = unquote(urlsplit(path).path)
    filename = path.rstrip("/").rsplit("/", 1)[-1]
    if not filename.endswith(".whl"):
        return None, None
    try:
        name, version, _, _ = parse_wheel_filename(filename)
    except InvalidWheelFilename:
        return None, None
    return canonicalize_name(name), version


def _parse_dependency(dependency):
    """Describe what a pip dependency spec verifiably installs.

    Supported forms are PEP 508 requirements (``databricks-labs-dqx>=0.14,
    <0.17``, ``databricks-labs-sdp-meta[dqx]==0.2.0``, ``name @ url``) and
    bare wheel paths or URLs. A spec whose effect cannot be verified here
    yields ``name=None`` so callers fail closed:

    - requirements with environment markers, because they are evaluated in
      the remote job environment and pip may skip the install;
    - direct references whose wheel filename names another distribution;
    - bare paths with an ``[extras]`` suffix, which are not valid job
      library specs.
    """
    spec = str(dependency).strip()
    # A wheel filename without a directory is also a valid bare wheel
    # dependency. Parse wheel artifacts before ``Requirement`` because
    # packaging otherwise accepts the filename as a distribution name.
    name, version = _wheel_name_and_version(spec)
    if (
        name is not None
        and "/" not in spec
        and "\\" not in spec
        and "://" not in spec
    ):
        return _DependencySpec(name=name, version=version)
    try:
        requirement = Requirement(spec)
    except InvalidRequirement:
        requirement = None
    if requirement is not None:
        if requirement.marker is not None:
            return _DependencySpec(name=None)
        name = canonicalize_name(requirement.name)
        extras = frozenset(
            canonicalize_name(extra) for extra in requirement.extras
        )
        if not requirement.url:
            return _DependencySpec(
                name=name, extras=extras, specifier=requirement.specifier
            )
        url_name, version = _wheel_name_and_version(requirement.url)
        if url_name is not None and url_name != name:
            return _DependencySpec(name=None)
        return _DependencySpec(name=name, extras=extras, version=version)

    name, version = _wheel_name_and_version(spec)
    return _DependencySpec(name=name, version=version)


def _next_release(release):
    """Return the smallest version above every ``release`` prefix match."""
    bumped = list(release)
    bumped[-1] += 1
    return Version(".".join(str(part) for part in bumped))


def _specifier_bounds(specifier):
    """Return the tightest ``(lower, upper)`` bounds of a specifier set.

    Each bound is ``(Version, inclusive)`` or ``None`` when unbounded.
    ``!=`` clauses only exclude versions and never widen the range, so they
    are ignored. Raises ``InvalidVersion`` for non-version operands.
    """
    lower = upper = None

    def tighter_lower(candidate):
        nonlocal lower
        if lower is None or candidate[0] > lower[0] or (
            candidate[0] == lower[0] and not candidate[1]
        ):
            lower = candidate

    def tighter_upper(candidate):
        nonlocal upper
        if upper is None or candidate[0] < upper[0] or (
            candidate[0] == upper[0] and not candidate[1]
        ):
            upper = candidate

    for clause in specifier:
        operator = clause.operator
        text = clause.version
        if operator == "!=":
            continue
        if operator in ("==", "===") and text.endswith(".*"):
            prefix = Version(text[:-2])
            tighter_lower((prefix, True))
            tighter_upper((_next_release(prefix.release), False))
            continue
        version = Version(text)
        if operator in ("==", "==="):
            tighter_lower((version, True))
            tighter_upper((version, True))
        elif operator == ">=":
            tighter_lower((version, True))
        elif operator == ">":
            tighter_lower((version, False))
        elif operator == "<=":
            tighter_upper((version, True))
        elif operator == "<":
            tighter_upper((version, False))
        elif operator == "~=":
            tighter_lower((version, True))
            tighter_upper((_next_release(version.release[:-1]), False))
    return lower, upper


def _specifier_satisfiable(specifier):
    """Return True when at least one version satisfies ``specifier``.

    An empty specifier (unpinned) is satisfiable. Contradictions such as
    ``==0.16,!=0.16``, ``>=1,<1`` or ``>=0.16,<0.15`` are not. Wildcard
    exclusions (``!=0.16.*``) on anything other than an exact pin are
    rejected because they can remove the whole range. Non-version operands
    are rejected.
    """
    if not specifier:
        return True
    try:
        lower, upper = _specifier_bounds(specifier)
    except InvalidVersion:
        return False
    if lower is not None and upper is not None:
        if lower[0] > upper[0]:
            return False
        if lower[0] == upper[0]:
            return (
                lower[1]
                and upper[1]
                and specifier.contains(lower[0], prereleases=True)
            )
    return not any(
        clause.operator == "!=" and clause.version.endswith(".*")
        for clause in specifier
    )


def _specifier_within(requested, supported):
    """Return True when ``requested`` is satisfiable and within ``supported``.

    The requested range must be bounded on both sides and satisfiable (see
    :func:`_specifier_satisfiable`).
    """
    if not _specifier_satisfiable(requested):
        return False
    try:
        req_lower, req_upper = _specifier_bounds(requested)
        sup_lower, sup_upper = _specifier_bounds(supported)
    except InvalidVersion:
        return False
    if req_lower is None or req_upper is None:
        return False
    if sup_lower is not None:
        if req_lower[0] < sup_lower[0]:
            return False
        if req_lower[0] == sup_lower[0] and req_lower[1] and not sup_lower[1]:
            return False
    if sup_upper is not None:
        if req_upper[0] > sup_upper[0]:
            return False
        if req_upper[0] == sup_upper[0] and req_upper[1] and not sup_upper[1]:
            return False
        # PEP 440's ``<V`` excludes prereleases of V unless V is itself a
        # prerelease. Version ordering alone would incorrectly treat an
        # upper bound such as 0.17rc1 as contained by ``<0.17``.
        if (
            req_upper[0].is_prerelease
            and Version(req_upper[0].base_version)
            == Version(sup_upper[0].base_version)
            and not supported.contains(req_upper[0], prereleases=True)
        ):
            return False
    return True


def _supported_dqx_specifier():
    """Return SDP-META's supported DQX range, or ``None`` if unknown."""
    from databricks.labs.sdp_meta.quality.dqx_engine import (
        _supported_dqx_versions,
    )

    try:
        return SpecifierSet(_supported_dqx_versions())
    except (QualityEngineNotAvailable, InvalidSpecifier):
        return None


def _pins_running_sdp_meta(spec):
    """Return True when ``spec`` installs exactly the running SDP-META."""
    try:
        running = Version(__version__)
    except InvalidVersion:
        return False
    if spec.version is not None:
        return spec.version == running
    if spec.specifier is not None:
        return _specifier_within(
            spec.specifier, SpecifierSet(f"=={running}")
        )
    return False


def dependency_installs_supported_dqx(dependency):
    """Return True when ``dependency`` installs a supported DQX runtime.

    A ``databricks-labs-dqx`` requirement must be bounded within the DQX
    range SDP-META supports (an exact pin, or lower and upper bounds inside
    that range); a DQX wheel's version must fall inside it. The
    ``databricks-labs-sdp-meta[dqx]`` extra is accepted only when it pins
    the running SDP-META version, because only that release's extra is
    known to declare a compatible DQX range.
    """
    if not dependency:
        return False
    spec = _parse_dependency(dependency)
    if spec.name == _SDP_META_DISTRIBUTION:
        if "dqx" not in spec.extras:
            return False
        accepted = _pins_running_sdp_meta(spec)
        if not accepted:
            logger.warning(
                "Quality-engine dependency %r does not pin the running "
                "SDP-META version %s; DQX is not available for App-launched "
                "jobs.",
                str(dependency),
                __version__,
            )
        return accepted
    if spec.name != _DQX_DISTRIBUTION:
        return False
    supported = _supported_dqx_specifier()
    if supported is None:
        logger.warning(
            "Cannot determine the supported DQX version range; DQX is not "
            "available for App-launched jobs."
        )
        return False
    if spec.version is not None:
        accepted = supported.contains(spec.version, prereleases=True)
    elif spec.specifier is not None:
        accepted = _specifier_within(spec.specifier, supported)
    else:
        accepted = False
    if not accepted:
        logger.warning(
            "Quality-engine dependency %r does not pin DQX within the "
            "supported range %s; DQX is not available for App-launched jobs.",
            str(dependency),
            supported,
        )
    return accepted


def deployable_quality_engines(plugin_dependency=None):
    """Return engines that an App-launched remote job can install.

    Lakeflow ships with sdp-meta. DQX is only usable when the configured
    quality-engine dependency installs a supported DQX version (see
    :func:`dependency_installs_supported_dqx`). An external plugin is only
    usable when the dependency names the distribution that provides its
    entry point with a satisfiable version range.
    """
    if not plugin_dependency:
        return ("lakeflow",)
    spec = _parse_dependency(plugin_dependency)
    dependency_name = spec.name
    if spec.specifier is not None and not _specifier_satisfiable(
        spec.specifier
    ):
        logger.warning(
            "Quality-engine dependency %r has a version range no release "
            "can satisfy; no external plugin is available for App-launched "
            "jobs.",
            str(plugin_dependency),
        )
        dependency_name = None
    engines = ["lakeflow"]
    if dependency_installs_supported_dqx(plugin_dependency):
        engines.append("dqx")
    plugins = _discovered_plugin_distributions()
    engines.extend(
        name
        for name in sorted(plugins, key=str.casefold)
        if dependency_name is not None and plugins[name] == dependency_name
    )
    return tuple(engines)


def _instantiate(target, spark):
    if inspect.isclass(target):
        return target(spark)
    if callable(target) and not isinstance(target, QualityEnginePlugin):
        return target(spark)
    return target


def _validate_supported_engine_version(plugin, version, source):
    supported = getattr(plugin, "supported_engine_versions", None)
    if not supported:
        return
    if not version:
        raise QualityEngineNotAvailable(
            f"{source} quality engine version is missing; adapter requires "
            f"{supported}"
        )
    try:
        compatible = Version(str(version)) in SpecifierSet(str(supported))
    except (InvalidVersion, InvalidSpecifier) as err:
        raise QualityEngineNotAvailable(
            f"Cannot validate {source.lower()} quality engine version "
            f"{version!r} against adapter range {supported!r}"
        ) from err
    if not compatible:
        raise QualityEngineNotAvailable(
            f"{source} quality engine version {version} is outside adapter "
            f"range {supported}"
        )


def resolve_quality_engine(name, spark):
    """Resolve a built-in or installed quality-engine implementation."""
    canonical_name = str(name).casefold()
    if canonical_name == "lakeflow":
        from databricks.labs.sdp_meta.quality.lakeflow_engine import (
            LakeflowQualityEngine,
        )

        return LakeflowQualityEngine(spark)
    if canonical_name == "dqx":
        from databricks.labs.sdp_meta.quality.dqx_engine import (
            DQXQualityEngine,
            _load_dqx_engine,
        )

        plugin = DQXQualityEngine(spark)
        _validate_supported_engine_version(
            plugin, plugin.engine_version, "Installed"
        )
        _load_dqx_engine()
        return plugin
    matches = [
        ep for ep in _entry_points()
        if ep.name.casefold() == canonical_name
    ]
    if not matches:
        raise QualityEngineNotAvailable(
            f"Quality engine '{name}' is not installed. Available engines: "
            f"{', '.join(available_quality_engines())}"
        )
    if len(matches) > 1:
        raise QualityEngineNotAvailable(
            f"Multiple installed plugins register quality engine '{name}'"
        )
    plugin = _instantiate(matches[0].load(), spark)
    if not isinstance(plugin, QualityEnginePlugin):
        raise QualityEngineNotAvailable(
            f"Quality engine '{name}' does not implement QualityEnginePlugin"
        )
    if plugin.api_version != SPI_API_VERSION:
        raise QualityEngineNotAvailable(
            f"Quality engine '{name}' requires SPI {plugin.api_version}; "
            f"SDP-META provides {SPI_API_VERSION}"
        )
    _validate_supported_engine_version(
        plugin, getattr(plugin, "engine_version", None), "Installed"
    )
    return plugin


def validate_plugin_snapshot(plugin, config):
    """Validate persisted plugin identity, warning on adapter patch drift."""
    if config.get("spi_version") != SPI_API_VERSION:
        raise QualityEngineNotAvailable(
            f"Persisted SPI {config.get('spi_version')!r} is incompatible "
            f"with {SPI_API_VERSION}"
        )
    installed = getattr(plugin, "plugin_version", None)
    persisted = config.get("plugin_version")
    strict = bool(config.get("engine_options", {}).get("strict_version"))
    if (
        not getattr(plugin, "is_builtin", False)
        and installed
        and persisted
        and installed != persisted
    ):
        message = (
            f"Quality engine adapter version drift: snapshot={persisted}, "
            f"installed={installed}"
        )
        if strict:
            raise QualityEngineNotAvailable(message)
        warnings.warn(message, RuntimeWarning, stacklevel=2)
    _validate_supported_engine_version(
        plugin, config.get("engine_version"), "Persisted"
    )
    _validate_supported_engine_version(
        plugin, getattr(plugin, "engine_version", None), "Installed"
    )
    current_fingerprint = plugin_diagnostic_schema_fingerprint(plugin)
    if config.get("diagnostic_schema_fingerprint") != current_fingerprint:
        raise QualityEngineNotAvailable(
            "Installed quality engine diagnostic schema differs from the "
            "onboarding snapshot; re-onboard with an explicit migration"
        )
