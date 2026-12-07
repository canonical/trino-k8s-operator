# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for the `tcp-keepalive-time` sysctls on the application's StatefulSet."""

from unittest import mock

import httpx
import pytest
from lightkube import ApiError
from lightkube.models.apps_v1 import StatefulSetSpec
from lightkube.models.core_v1 import PodSecurityContext, PodSpec, PodTemplateSpec, Sysctl
from lightkube.models.meta_v1 import LabelSelector, ObjectMeta
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.types import PatchType
from ops.model import BlockedStatus
from ops.testing import Context

from charm import TrinoK8SCharm
from pod_sysctls import OWNED_ANNOTATION, PATCH_ATTEMPTS
from tests.unit.conftest import _CHARMCRAFT, _charm_meta
from tests.unit.helpers import MODEL_NAME, build_coordinator_state, build_worker_state

APP_NAME = "trino-k8s"
KEEPALIVE_60 = [
    {"name": "net.ipv4.tcp_keepalive_intvl", "value": "10"},
    {"name": "net.ipv4.tcp_keepalive_probes", "value": "6"},
    {"name": "net.ipv4.tcp_keepalive_time", "value": "60"},
]
OWNED = "net.ipv4.tcp_keepalive_intvl,net.ipv4.tcp_keepalive_probes,net.ipv4.tcp_keepalive_time"
ADMIN_KEEPALIVE = [{"name": "net.ipv4.tcp_keepalive_time", "value": "300"}]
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


def _statefulset(sysctls=None, owned=None, resource_version="7"):
    """Build the StatefulSet that the cluster returns.

    Args:
        sysctls: The pod sysctls, or None for no security context.
        owned: The value of the ownership annotation, or None for no annotation.
        resource_version: The object's resourceVersion.

    Returns:
        A lightkube `StatefulSet`.
    """
    security_context = (
        PodSecurityContext(sysctls=[Sysctl(name=s["name"], value=s["value"]) for s in sysctls])
        if sysctls is not None
        else None
    )
    return StatefulSet(
        metadata=ObjectMeta(
            name=APP_NAME,
            resourceVersion=resource_version,
            annotations={OWNED_ANNOTATION: owned} if owned is not None else None,
        ),
        spec=StatefulSetSpec(
            selector=LabelSelector(),
            serviceName=APP_NAME,
            template=PodTemplateSpec(
                spec=PodSpec(containers=[], securityContext=security_context)
            ),
        ),
    )


def _api_error(code):
    """Build the `ApiError` that lightkube raises for an HTTP status code."""
    request = httpx.Request("PATCH", "https://k8s/apis/apps/v1/statefulsets/trino-k8s")
    response = httpx.Response(code, json={"code": code, "message": "error"}, request=request)
    return ApiError(request=request, response=response)


def _patch_body(client):
    """Return the body of the single patch call, after checking how it was sent."""
    client.patch.assert_called_once()
    args, kwargs = client.patch.call_args
    assert args == (StatefulSet,)
    assert kwargs["name"] == APP_NAME
    assert kwargs["namespace"] == MODEL_NAME
    assert kwargs["patch_type"] == PatchType.MERGE
    return kwargs["obj"]


def _sysctls(body):
    """Return the sysctls in a patch body."""
    return body["spec"]["template"]["spec"]["securityContext"]["sysctls"]


def test_sets_keepalive_sysctls_and_records_them(sysctl_ctx):
    """A non-zero value adds the three sysctls and records them as owned by the charm."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset()
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.config_changed(), state_in)

    body = _patch_body(client)
    assert _sysctls(body) == KEEPALIVE_60
    assert body["metadata"] == {
        "resourceVersion": "7",
        "annotations": {OWNED_ANNOTATION: OWNED},
    }


def test_worker_sets_keepalive_sysctls_from_its_own_config(sysctl_ctx):
    """A worker application's leader patches its own StatefulSet from its own config."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset()
    state_in, _ = build_worker_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.config_changed(), state_in)

    body = _patch_body(client)
    assert _sysctls(body) == KEEPALIVE_60
    assert body["metadata"]["annotations"] == {OWNED_ANNOTATION: OWNED}


def test_keeps_sysctls_it_does_not_manage(sysctl_ctx):
    """Sysctls set by someone else stay on the pod template."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset([FOREIGN])
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.update_status(), state_in)

    assert _sysctls(_patch_body(client)) == [FOREIGN, *KEEPALIVE_60]


def test_enabling_takes_over_a_keepalive_value_set_outside_the_charm(sysctl_ctx):
    """A non-zero value replaces a keepalive sysctl the charm did not set, and then owns it."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset(ADMIN_KEEPALIVE)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.config_changed(), state_in)

    body = _patch_body(client)
    assert _sysctls(body) == KEEPALIVE_60
    assert body["metadata"]["annotations"] == {OWNED_ANNOTATION: OWNED}


def test_no_patch_when_the_template_and_record_already_match(sysctl_ctx):
    """An unchanged StatefulSet is not patched, so the pods are not restarted."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset([*reversed(KEEPALIVE_60), FOREIGN], owned=OWNED)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.update_status(), state_in)

    client.patch.assert_not_called()


def test_matching_sysctls_without_a_record_only_add_the_record(sysctl_ctx):
    """When the values already match, the patch records ownership and leaves the template as is."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset([FOREIGN, *KEEPALIVE_60])
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.update_status(), state_in)

    body = _patch_body(client)
    assert _sysctls(body) == [FOREIGN, *KEEPALIVE_60]
    assert body["metadata"]["annotations"] == {OWNED_ANNOTATION: OWNED}


def test_new_value_replaces_the_old_one(sysctl_ctx):
    """Changing tcp-keepalive-time rewrites the managed value."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset(KEEPALIVE_60, owned=OWNED)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 120})

    ctx.run(ctx.on.config_changed(), state_in)

    assert {"name": "net.ipv4.tcp_keepalive_time", "value": "120"} in _sysctls(_patch_body(client))


def test_unset_removes_only_the_sysctls_the_charm_set(sysctl_ctx):
    """Setting the value back to 0 removes the owned sysctls and the record, keeping the rest."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset([FOREIGN, *KEEPALIVE_60], owned=OWNED)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 0})

    ctx.run(ctx.on.config_changed(), state_in)

    body = _patch_body(client)
    assert _sysctls(body) == [FOREIGN]
    assert body["metadata"]["annotations"] == {OWNED_ANNOTATION: None}


def test_unset_drops_the_field_when_nothing_is_left(sysctl_ctx):
    """With no other sysctls, the merge patch sends null to delete the field."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset(KEEPALIVE_60, owned=OWNED)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 0})

    ctx.run(ctx.on.config_changed(), state_in)

    assert _sysctls(_patch_body(client)) is None


@pytest.mark.parametrize("sysctls", [None, ADMIN_KEEPALIVE, [FOREIGN, *KEEPALIVE_60]])
def test_default_never_touches_sysctls_the_charm_did_not_set(sysctl_ctx, sysctls):
    """With the default of 0 and no ownership record, nothing is patched or removed."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset(sysctls)
    state_in, _ = build_coordinator_state()

    ctx.run(ctx.on.upgrade_charm(), state_in)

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


def test_conflict_is_retried_from_a_fresh_read(sysctl_ctx):
    """A 409 from a concurrent change makes the leader read again and patch the new version."""
    ctx, client = sysctl_ctx
    client.get.side_effect = [
        _statefulset(resource_version="7"),
        _statefulset([FOREIGN], resource_version="8"),
    ]
    client.patch.side_effect = [_api_error(409), None]
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    ctx.run(ctx.on.config_changed(), state_in)

    assert client.patch.call_count == 2
    retried = client.patch.call_args.kwargs["obj"]
    assert retried["metadata"]["resourceVersion"] == "8"
    assert _sysctls(retried) == [FOREIGN, *KEEPALIVE_60]


def test_repeated_conflicts_fail_the_hook(sysctl_ctx):
    """After PATCH_ATTEMPTS conflicts the hook fails, so Juju retries it later."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset()
    client.patch.side_effect = _api_error(409)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    with pytest.raises(Exception) as excinfo:
        ctx.run(ctx.on.config_changed(), state_in)

    assert isinstance(excinfo.value.__cause__, ApiError)
    assert client.patch.call_count == PATCH_ATTEMPTS


def test_other_api_errors_fail_the_hook_without_retrying(sysctl_ctx):
    """A rejected patch fails the hook at once so that the error is visible."""
    ctx, client = sysctl_ctx
    client.get.return_value = _statefulset()
    client.patch.side_effect = _api_error(403)
    state_in, _ = build_coordinator_state(config={"tcp-keepalive-time": 60})

    with pytest.raises(Exception) as excinfo:
        ctx.run(ctx.on.config_changed(), state_in)

    assert isinstance(excinfo.value.__cause__, ApiError)
    client.patch.assert_called_once()
