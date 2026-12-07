# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Pod sysctls on the StatefulSet that Juju creates for the application."""

import logging

from lightkube import ApiError, Client  # pyright: ignore
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.types import PatchType
from ops.charm import CharmBase
from ops.framework import Object
from pydantic import ValidationError

logger = logging.getLogger(__name__)

TCP_KEEPALIVE_INTVL = "10"
TCP_KEEPALIVE_PROBES = "6"
MANAGED_SYSCTLS = (
    "net.ipv4.tcp_keepalive_time",
    "net.ipv4.tcp_keepalive_intvl",
    "net.ipv4.tcp_keepalive_probes",
)


def desired_sysctls(tcp_keepalive_time: int) -> dict:
    """Return the managed sysctls for a `tcp-keepalive-time` value.

    Args:
        tcp_keepalive_time: Seconds of silence before the first probe; 0 sets nothing.

    Returns:
        A mapping of sysctl name to value, empty when `tcp_keepalive_time` is 0.
    """
    if not tcp_keepalive_time:
        return {}
    return {
        "net.ipv4.tcp_keepalive_time": str(tcp_keepalive_time),
        "net.ipv4.tcp_keepalive_intvl": TCP_KEEPALIVE_INTVL,
        "net.ipv4.tcp_keepalive_probes": TCP_KEEPALIVE_PROBES,
    }


def merged_sysctls(current: list, desired: dict) -> list:
    """Return the pod sysctls with the managed ones replaced by `desired`.

    Args:
        current: The pod's sysctls as `{"name": ..., "value": ...}` dicts.
        desired: The managed sysctls to set, as returned by `desired_sysctls`.

    Returns:
        The sysctls not managed here, unchanged, followed by `desired`.
    """
    kept = [s for s in current if s["name"] not in MANAGED_SYSCTLS]
    return kept + [{"name": k, "value": v} for k, v in sorted(desired.items())]


class PodSysctlPatch(Object):
    """Keep the `tcp-keepalive-time` sysctls on the application's pod template.

    Juju owns the StatefulSet and may rewrite its pod template on `juju refresh`, so the leader
    reapplies the sysctls on `update-status` as well as on config and upgrade events. A change
    to the template restarts the pods one at a time.
    """

    def __init__(self, charm: CharmBase):
        """Observe the events that reapply the sysctls.

        Args:
            charm: The charm whose StatefulSet is patched.
        """
        super().__init__(charm, "pod-sysctl-patch")
        self.charm = charm
        for event in (
            charm.on.install,
            charm.on.upgrade_charm,
            charm.on.config_changed,
            charm.on.leader_elected,
            charm.on.update_status,
        ):
            self.framework.observe(event, self._patch)

    def _patch(self, _event) -> None:
        """Patch the pod template when its managed sysctls differ from the config."""
        if not self.charm.unit.is_leader():
            return
        try:
            tcp_keepalive_time = self.charm.config.tcp_keepalive_time
        except ValidationError:
            # The collect-status handler reports the invalid config.
            return

        name, namespace = self.charm.app.name, self.model.name
        client = Client()
        try:
            statefulset = client.get(StatefulSet, name=name, namespace=namespace)
            security_context = statefulset.spec.template.spec.securityContext
            current = [
                {"name": s.name, "value": s.value}
                for s in (security_context.sysctls if security_context else None) or []
            ]
            wanted = merged_sysctls(current, desired_sysctls(tcp_keepalive_time))
            if sorted((s["name"], s["value"]) for s in current) == sorted(
                (s["name"], s["value"]) for s in wanted
            ):
                return
            security_context_patch = {"sysctls": wanted or None}
            patch = {"spec": {"template": {"spec": {"securityContext": security_context_patch}}}}
            client.patch(
                StatefulSet,
                name=name,
                obj=patch,
                namespace=namespace,
                patch_type=PatchType.MERGE,
            )
        except ApiError as err:
            logger.error("Failed to patch the sysctls of StatefulSet %r: %s", name, err)
            raise
        logger.info("Patched StatefulSet %r with sysctls %s", name, wanted)
