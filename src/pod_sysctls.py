# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Pod sysctls on the StatefulSet that Juju creates for the application."""

import logging
from typing import Optional

from lightkube import ApiError, Client  # pyright: ignore
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.types import PatchType
from ops.charm import CharmBase
from ops.framework import Object
from pydantic import ValidationError

logger = logging.getLogger(__name__)

TCP_KEEPALIVE_INTVL = "10"
TCP_KEEPALIVE_PROBES = "6"
OWNED_ANNOTATION = "trino-k8s/managed-sysctls"
PATCH_ATTEMPTS = 3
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


def merged_sysctls(current: list, desired: dict, owned: set) -> list:
    """Return the pod sysctls with the charm's ones replaced by `desired`.

    Args:
        current: The pod's sysctls as `{"name": ..., "value": ...}` dicts.
        desired: The managed sysctls to set, as returned by `desired_sysctls`.
        owned: The names the charm set earlier, as recorded in `OWNED_ANNOTATION`.

    Returns:
        The current sysctls without those named in `desired` or `owned`, followed by `desired`.
    """
    replaced = set(desired) | (owned & set(MANAGED_SYSCTLS))
    kept = [s for s in current if s["name"] not in replaced]
    return kept + [{"name": k, "value": v} for k, v in sorted(desired.items())]


class PodSysctlPatch(Object):
    """Keep the `tcp-keepalive-time` sysctls on the application's pod template.

    Juju owns the StatefulSet and may rewrite its pod template on `juju refresh`, so the leader
    reapplies the sysctls on `update-status` as well as on config and upgrade events. A change
    to the template restarts the pods one at a time.

    The names the charm sets are recorded in `OWNED_ANNOTATION`, so a value of 0 removes only
    those and leaves sysctls set outside the charm alone. Each patch carries the
    `resourceVersion` it read, so a concurrent change to the StatefulSet makes it fail with 409
    instead of being overwritten, and the read is repeated.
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
        """Patch the StatefulSet when its managed sysctls differ from the config."""
        if not self.charm.unit.is_leader():
            return
        try:
            tcp_keepalive_time = self.charm.config.tcp_keepalive_time
        except ValidationError:
            # The collect-status handler reports the invalid config.
            return

        name, namespace = self.charm.app.name, self.model.name
        desired = desired_sysctls(tcp_keepalive_time)
        client = Client()
        for attempt in range(1, PATCH_ATTEMPTS + 1):
            try:
                wanted = self._patch_once(client, name, namespace, desired)
            except ApiError as err:
                if err.status.code == 409 and attempt < PATCH_ATTEMPTS:
                    logger.info(
                        "StatefulSet %r changed while patching its sysctls; retrying", name
                    )
                    continue
                logger.error("Failed to patch the sysctls of StatefulSet %r: %s", name, err)
                raise
            if wanted is not None:
                logger.info("Patched StatefulSet %r with sysctls %s", name, wanted)
            return

    @staticmethod
    def _patch_once(client: Client, name: str, namespace: str, desired: dict) -> Optional[list]:
        """Read the StatefulSet and patch it if its sysctls or ownership record differ.

        Args:
            client: The lightkube client.
            name: The StatefulSet's name.
            namespace: The StatefulSet's namespace.
            desired: The managed sysctls to set, as returned by `desired_sysctls`.

        Returns:
            The sysctls sent in the patch, or None when nothing needed patching.
        """
        statefulset = client.get(StatefulSet, name=name, namespace=namespace)
        annotations = statefulset.metadata.annotations or {}
        owned = {n for n in annotations.get(OWNED_ANNOTATION, "").split(",") if n}
        security_context = statefulset.spec.template.spec.securityContext
        current = [
            {"name": s.name, "value": s.value}
            for s in (security_context.sysctls if security_context else None) or []
        ]
        wanted = merged_sysctls(current, desired, owned)
        wanted_owned = ",".join(sorted(desired)) or None

        unchanged = sorted((s["name"], s["value"]) for s in current) == sorted(
            (s["name"], s["value"]) for s in wanted
        )
        if unchanged and annotations.get(OWNED_ANNOTATION) == wanted_owned:
            return None

        patch = {
            "metadata": {
                "resourceVersion": statefulset.metadata.resourceVersion,
                "annotations": {OWNED_ANNOTATION: wanted_owned},
            },
            "spec": {"template": {"spec": {"securityContext": {"sysctls": wanted or None}}}},
        }
        client.patch(
            StatefulSet, name=name, obj=patch, namespace=namespace, patch_type=PatchType.MERGE
        )
        return wanted
