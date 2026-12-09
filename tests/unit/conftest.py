# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Shared fixtures for the Scenario-based unit tests."""

import pathlib
import time
from types import SimpleNamespace
from unittest import mock

import pytest
import yaml
from ops.testing import Context

from charm import TrinoK8SCharm

_CHARM_ROOT = pathlib.Path(__file__).parents[2]
_CHARMCRAFT = yaml.safe_load((_CHARM_ROOT / "charmcraft.yaml").read_text())

# Keys from the unified `charmcraft.yaml` that make up the charm metadata.
_META_KEYS = (
    "name",
    "summary",
    "description",
    "assumes",
    "containers",
    "resources",
    "storage",
    "requires",
    "provides",
    "peers",
)


def _charm_meta() -> dict:
    """Build the charm metadata mapping from `charmcraft.yaml`."""
    return {key: _CHARMCRAFT[key] for key in _META_KEYS if key in _CHARMCRAFT}


@pytest.fixture(autouse=True)
def _clear_juju_proxy_env(monkeypatch):
    """Ensure Juju model proxy env vars are unset unless a test sets them.

    Guards proxy derivation tests against leaking `os.environ` state
    between tests (and against these variables being set in the outer shell).
    """
    for var in ("JUJU_CHARM_HTTP_PROXY", "JUJU_CHARM_HTTPS_PROXY", "JUJU_CHARM_NO_PROXY"):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture(autouse=True)
def _low_bcrypt_cost(monkeypatch):
    """Hash at bcrypt's minimum cost so tests that write `password.db` stay fast."""
    monkeypatch.setattr("utils.BCRYPT_COST", 4)


@pytest.fixture(autouse=True)
def gateway_sleep(monkeypatch):
    """Replace the wait before confirming Gateway users with a mock, keeping the real clock."""
    sleep = mock.Mock()
    monkeypatch.setattr(
        "relations.trino_gateway_integration.time", SimpleNamespace(time=time.time, sleep=sleep)
    )
    return sleep


@pytest.fixture
def ctx():
    """Return a Scenario `Context` for the Trino charm.

    The Kubernetes statefulset patches are mocked for the duration of the test so
    that charm initialisation does not reach out to a real cluster.
    """
    with mock.patch("charm.KubernetesStatefulsetPatch"), mock.patch("charm.PodSysctlPatch"):
        yield Context(
            TrinoK8SCharm,
            meta=_charm_meta(),
            config=_CHARMCRAFT["config"],
            actions=_CHARMCRAFT["actions"],
        )
