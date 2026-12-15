"""Governance commands preserve the Labs CLI flag and failure contracts."""

import json
from unittest.mock import Mock

import pytest

from databricks.labs.sdp_meta import cli
from databricks.labs.sdp_meta.governance.tagging import applier, generator


@pytest.mark.parametrize(
    "flags,expected",
    [
        (None, []),
        ({}, []),
        ({"source_id": "file-a", "dry_run": "true"}, ["--source-id", "file-a", "--dry-run"]),
        ({"source-id": "file-b", "source_id": "ignored"}, ["--source-id", "file-b"]),
        ({"source-id": None, "source_id": "file-c"}, ["--source-id", "file-c"]),
        ({"source-id": "", "source_id": "ignored"}, []),
        ({"source-id": 123}, ["--source-id", "123"]),
        ({"dry-run": False, "dry_run": True}, []),
        ({"dry-run": None, "dry_run": True}, ["--dry-run"]),
        ({"dry-run": "false"}, []),
        ({"dry-run": "0"}, []),
        ({"dry-run": "yes"}, ["--dry-run"]),
        ({"dry-run": ""}, []),
    ],
)
def test_governance_flags_support_aliases_and_boolean_values(flags, expected):
    before = dict(flags) if flags is not None else None
    assert cli._governance_command_argv(flags, ("source-id",), ("dry-run",)) == expected
    assert flags == before


COMMANDS = [
    (
        "apply-tags", cli.apply_tags, applier,
        {
            "tags-file": "/tmp/tags with spaces.yml", "catalog": "main", "schema": "bronze",
            "source-id": "deployment-a", "state-table": "main.meta.tags",
            "warehouse-id": "warehouse-123", "dry-run": "true", "transfer-ownership": "1",
        },
        [
            "--tags-file", "/tmp/tags with spaces.yml", "--catalog", "main",
            "--schema", "bronze", "--source-id", "deployment-a",
            "--state-table", "main.meta.tags", "--warehouse-id", "warehouse-123",
            "--dry-run", "--transfer-ownership",
        ],
    ),
    (
        "generate-tags", cli.generate_tags, generator,
        {
            "input": "/tmp/onboarding.json", "output": "/tmp/tags.yml",
            "environment": "prod", "catalog": "main", "schema": "bronze",
            "source-id": "deployment-a", "overwrite": "true",
        },
        [
            "--input", "/tmp/onboarding.json", "--output", "/tmp/tags.yml",
            "--environment", "prod", "--catalog", "main", "--schema", "bronze",
            "--source-id", "deployment-a", "--overwrite",
        ],
    ),
]


@pytest.mark.parametrize("command,wrapper,module,flags,expected", COMMANDS)
@pytest.mark.parametrize("status", [0, 1, 2, 3])
def test_governance_wrappers_forward_flags_and_propagate_status(
    monkeypatch, command, wrapper, module, flags, expected, status
):
    main = Mock(return_value=status)
    monkeypatch.setattr(module, "main", main)
    before = dict(flags)
    if status:
        with pytest.raises(RuntimeError, match=f"{command} failed with exit code {status}"):
            wrapper(None, flags)
    else:
        assert wrapper(None, flags) is None
    main.assert_called_once_with(expected)
    assert flags == before


@pytest.mark.parametrize("command,wrapper,module,flags,expected", COMMANDS)
def test_governance_wrappers_accept_omitted_flags(
    monkeypatch, command, wrapper, module, flags, expected
):
    main = Mock(return_value=0)
    monkeypatch.setattr(module, "main", main)
    wrapper(None)
    main.assert_called_once_with([])


@pytest.mark.parametrize("command,wrapper,module,flags,expected", COMMANDS)
@pytest.mark.parametrize("status", [0, 3])
def test_labs_main_dispatches_governance_commands(
    monkeypatch, command, wrapper, module, flags, expected, status
):
    main = Mock(return_value=status)
    workspace = Mock()
    sdp_meta = Mock()
    monkeypatch.setattr(module, "main", main)
    monkeypatch.setattr(cli, "WorkspaceClient", workspace)
    monkeypatch.setattr(cli, "SDPMeta", sdp_meta)
    payload = json.dumps({
        "command": command,
        "flags": {**flags, "profile": "unit-test-profile", "log_level": "disabled"},
    })
    if status:
        with pytest.raises(RuntimeError, match=f"{command} failed with exit code {status}"):
            cli.main(payload)
    else:
        cli.main(payload)
    main.assert_called_once_with(expected)
    workspace.assert_called_once_with(
        product="sdp-meta", product_version=cli.__about__.__version__, profile="unit-test-profile"
    )
    sdp_meta.assert_called_once_with(workspace.return_value)


def test_governance_dispatch_preserves_existing_commands_without_flags(monkeypatch):
    workspace = Mock()
    sdp_meta = Mock()
    handler = Mock()
    monkeypatch.setattr(cli, "WorkspaceClient", workspace)
    monkeypatch.setattr(cli, "SDPMeta", sdp_meta)
    monkeypatch.setitem(cli.MAPPING, "mcp", handler)

    cli.main(json.dumps({"command": "mcp", "flags": {"log_level": "disabled"}}))

    handler.assert_called_once_with(sdp_meta.return_value)
