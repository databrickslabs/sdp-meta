"""Wheel-task runners must observe governance command failure statuses."""

from unittest.mock import Mock

import pytest

from databricks.labs.sdp_meta.governance.tagging import applier, generator


@pytest.mark.parametrize("module", [applier, generator])
@pytest.mark.parametrize("status", [1, 2, 3])
def test_wheel_entrypoint_raises_for_nonzero_status(monkeypatch, module, status):
    main = Mock(return_value=status)
    monkeypatch.setattr(module, "main", main)
    with pytest.raises(SystemExit) as exc:
        module.entrypoint()
    assert exc.value.code == status
    main.assert_called_once_with()


@pytest.mark.parametrize("module", [applier, generator])
def test_wheel_entrypoint_returns_normally_on_success(monkeypatch, module):
    monkeypatch.setattr(module, "main", Mock(return_value=0))
    assert module.entrypoint() is None
