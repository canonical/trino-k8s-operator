# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for the `tcp-keepalive-time` sysctls on the application's StatefulSet."""

from unittest import mock

import httpx
import pytest
from lightkube import ApiError
from lightkube.models.apps_v1 import StatefulSetSpec
from lightkube.models.core_v1 import PodSecurityContext, PodSpec, PodTemplateSpec, Sysctl
from lightkube.models.meta_v1 import LabelSelector
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.types import PatchType
from ops.model import BlockedStatus
from ops.testing import Context

from charm import TrinoK8SCharm
from tests.unit.conftest import _CHARMCRAFT, _charm_meta
from tests.unit.helpers import MODEL_NAME, build_coordinator_state

APP_NAME = "trino-k8s"
KEEPALIVE_60 = [
    {"name": "net.ipv4.tcp_keepalive_intvl", "value": "10"},
    {"name": "net.ipv4.tcp_keepalive_probes", "value": "6"},
    {"name": "net.ipv4.tcp_keepalive_time", "value": "60"},
]
FOREIGN = {"name": "net.ipv4.ip_local_port_range", "value": "1024 65535"}


@pytest.fixture
def sysctl_ctx():
    """Return a Scenario `Context` with the real sysctl patch and a mocked lightkube client."""
    with (
        mock.patch("charm.KubernetesStatefulsetPatch"),
        mock.patch("pod_sysctls.Client") as client_cls,
    ):
        ctx = Context(
            TrinoK8SCharm,
            meta=_charm_meta(),
            config=_CHARMCRAFT["config"],
            actions=_CHARMCRAFT["actions"],
            app_name=APP_NAME,
        )
        yield ctx, client_cls.return_value


def _statefulset(sysctls=None):
    """Build the StatefulSet that the cluster returns, with the given pod sysctls."""
    security_context = (
        PodSecurityContext(sysctls=[Sysctl(name=s["name"], value=s["value"]) for s in sysctls])
        if sysctls is not None
        else None
    )
    return StatefulSet(
        spec=StatefulSetSpec(
            selector=LabelSelector(),
            serviceName=APP_NAME,
            template=PodTemplateSpec(
                spec=PodSpec(containers=[], securityContext=security_context)
            ),
        )
    )


def _patched_sysctls(client):
    """Return the sysctls sent in the single patch call, after checking how it was sent."""
    client.patch.assert_called_once()
    args, kwargs = client.patch.call_args
    assert args == (StatefulSet,)
    assert kwargs["name"] == APP_NAME
    assert kwargs["namespace"] == MODEL_NAME
    assert kwargs["patch_type"] == PatchType.MERGE
    return kwargs["obj"]["spec"]["template"]["spec"]["securityContext"]["sysctls"]


def test_sets_keepalive_sysctls_when_configured(sysctl_ctx):
    """A non-zero tcp-keepalive-time adds the three keepalive sysctls to the pod template."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset()
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.config_changed(), state_in)

    assert _patched_sysctls(client) == KEEPALIVE_60


def test_keeps_sysctls_it_does_not_manage(sysctl_ctx):
    """Sysctls set by someone else stay on the pod template."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset([FOREIGN])
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.update_status(), state_in)

    assert _patched_sysctls(client) == [FOREIGN, *KEEPALIVE_60]


def test_no_patch_when_the_template_already_matches(sysctl_ctx):
    """An unchanged template is not patched, so the pods are not restarted."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset([*reversed(KEEPALIVE_60), FOREIGN])
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.update_status(), state_in)

    client.patch.assert_not_called()


def test_new_value_replaces_the_old_one(sysctl_ctx):
    """Changing tcp-keepalive-time rewrites the managed value."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset(KEEPALIVE_60)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 120})

    ctx.run(ctx.on.config_changed(), state_in)

    assert {"name": "net.ipv4.tcp_keepalive_time", "value": "120"} in _patched_sysctls(client)


def test_unset_removes_only_the_managed_sysctls(sysctl_ctx):
    """Setting tcp-keepalive-time back to 0 removes the keepalive sysctls and keeps the rest."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset([FOREIGN, *KEEPALIVE_60])
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 0})

    ctx.run(ctx.on.config_changed(), state_in)

    assert _patched_sysctls(client) == [FOREIGN]


def test_unset_drops_the_field_when_nothing_is_left(sysctl_ctx):
    """With no other sysctls, the merge patch sends null to delete the field."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset(KEEPALIVE_60)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 0})

    ctx.run(ctx.on.config_changed(), state_in)

    assert _patched_sysctls(client) is None


def test_default_config_leaves_the_template_alone(sysctl_ctx):
    """With the default of 0 and no managed sysctls present, nothing is patched."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset()
    state_in, _ = build_coordinator_state()

    ctx.run(ctx.on.config_changed(), state_in)

    client.patch.assert_not_called()


def test_only_the_leader_patches(sysctl_ctx):
    """Followers do not touch the StatefulSet."""
    ctx, client = sysctl_ctx
    state_in, _ = build_coordinator_state(leader=False, config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.config_changed(), state_in)

    client.get.assert_not_called()
    client.patch.assert_not_called()


@pytest.mark.parametrize("value", [-1, 32768])
def test_out_of_range_value_blocks_and_is_not_applied(sysctl_ctx, value):
    """A value the kernel rejects blocks the unit and never reaches the pod template."""
    ctx, client = sysctl_ctx
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": value})

    state_out = ctx.run(ctx.on.config_changed(), state_in)

    assert state_out.unit_status == BlockedStatus(
        f"tcp-keepalive-time must be between 0 and 32767; got {value}"
    )
    client.patch.assert_not_called()


def test_api_error_fails_the_hook(sysctl_ctx):
    """A rejected patch fails the hook so that Juju retries it and the error is visible."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset()
    request = httpx.Request("PATCH", "https://k8s/apis/apps/v1/statefulsets/trino-k8s")
    response = httpx.Response(403, json={"code": 403, "message": "forbidden"}, request=request)
    client.patch.side_effect = ApiError(request=request, response=response)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    with pytest.raises(Exception) as excinfo:
        ctx.run(ctx.on.config_changed(), state_in)

    assert isinstance(excinfo.value.__cause__, ApiError)
