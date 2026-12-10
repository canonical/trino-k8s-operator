#!/usr/bin/env python3
# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Charm the service.

Refer to the following post for a quick-start guide that will help you
develop a new k8s charm using the Operator Framework:

https://discourse.charmhub.io/t/4208
"""

# pylint: disable=too-many-lines

import logging
import os
import socket
import subprocess  # nosec B404
from pathlib import Path

import yaml
from charms.comsys_libs.v0.kubernetes_statefulset_patch import (
    KubernetesStatefulsetPatch,
)
from charms.data_platform_libs.v0.data_interfaces import OpenSearchRequires
from charms.data_platform_libs.v0.data_models import TypedCharmBase
from charms.grafana_k8s.v0.grafana_dashboard import GrafanaDashboardProvider
from charms.loki_k8s.v1.loki_push_api import LogForwarder
from charms.prometheus_k8s.v0.prometheus_scrape import MetricsEndpointProvider
from charms.traefik_k8s.v2.ingress import IngressPerAppRequirer
from ops.charm import CollectStatusEvent, PebbleReadyEvent
from ops.main import main
from ops.model import (
    ActiveStatus,
    BlockedStatus,
    MaintenanceStatus,
    ModelError,
    SecretNotFoundError,
    WaitingStatus,
)
from ops.pebble import CheckStatus, ExecError, PathError
from pydantic import ValidationError

from catalog_manager import (
    BigqueryCatalog,
    GsheetCatalog,
    HiveCatalog,
    OpenSearchCatalog,
    PrometheusCatalog,
)
from catalog_planner import DesiredCatalogs, reconcile_catalogs
from config import CatalogConfigError, CharmConfig, parse_log_level_overrides
from dashboard import render_dashboard
from literals import (
    CACERTS_MANIFEST,
    CACERTS_PATH,
    CATALOG_DIR,
    CATALOG_SCHEMA,
    CERTIFICATE_NAME,
    CONF_DIR,
    CONFIG_FILES,
    CREDENTIAL_DIR,
    DEFAULT_CREDENTIALS,
    DEFAULT_JVM_OPTIONS,
    GATEWAY_WORKER_BLOCKED_MESSAGE,
    INDEX_NAME,
    INGRESS_RELATION_NAME,
    INT_COMMS_SECRET_LABEL,
    JAVA_HOME,
    JMX_PORT,
    LEGACY_STATE_KEYS,
    METRICS_PORT,
    OAUTH_RELATION_NAME,
    OPENSEARCH_RELATION_NAME,
    PASSWORD_DB,
    PASSWORD_DB_REFRESH_SECONDS,
    PEER_RELATION_NAME,
    POLICY_RELATION_NAME,
    POSTGRESQL_RELATION_NAME,
    RANGER_AUDIT_FILE,
    RUN_TRINO_COMMAND,
    TRINO_CATALOG_RELATION_NAME,
    TRINO_COORDINATOR_RELATION_NAME,
    TRINO_GATEWAY_RELATION_NAME,
    TRINO_HOME,
    TRINO_PORTS,
    TRINO_WORKER_RELATION_NAME,
    TRUSTSTORE_MANIFEST,
    TRUSTSTORE_SECRET_LABEL,
)
from log import log_event_handler
from pod_sysctls import PodSysctlPatch
from relations.oauth import ClientConfigError, OAuthRelationHandler
from relations.opensearch import OpensearchRelationHandler
from relations.policy import PolicyRelationHandler
from relations.postgresql_catalog import PostgresqlCatalogRelationHandler
from relations.trino_catalog import TrinoCatalogRelationHandler
from relations.trino_coordinator import TrinoCoordinator
from relations.trino_gateway_integration import TrinoGatewayRelationHandler
from relations.trino_worker import TrinoWorker
from sql_catalog import RedshiftCatalog, SqlCatalog
from state import State
from utils import (
    ProxyConfigError,
    SecretReadError,
    content_hash,
    generate_password,
    invalid_usernames,
    jvm_proxy_options,
    oauth_proxy_properties,
    parse_proxy_url,
    reconcile_truststore,
    render,
    truststore_manifest_hash,
    update_opts,
    validate_jvm_proxy_overrides,
    validate_keys,
)

# Log messages can be retrieved using juju debug-log
logger = logging.getLogger(__name__)


def _format_config_error(err: ValidationError) -> str:
    """Return the first validation error message for use in BlockedStatus."""
    errors = err.errors()
    if not errors:
        return str(err)
    return errors[0]["msg"]


class TrinoK8SCharm(TypedCharmBase[CharmConfig]):
    """Charm the service.

    Attrs:
        state: Used to store data that is persisted across invocations.
        trino_abs_path: The absolute path for Trino home directory.
        catalog_abs_path: The absolute path for the catalog directory.
        conf_abs_path: The absolute path for the conf directory.
        credential_abs_path: The absolute path for the connector credentials directory.
        truststore_abs_path: The absolute path for the truststore.
    """

    config_type = CharmConfig

    @property
    def _cluster_local_coordinator_uri(self):
        """Return the cluster-local service URI for the Trino coordinator."""
        host = self.app.name
        namespace = self.model.name
        port = TRINO_PORTS["HTTP"]
        return f"http://{host}.{namespace}.svc.cluster.local:{port}"

    @property
    def _coordinator_discovery_uri(self):
        """Return the effective discovery URI advertised to Trino workers.

        Uses the operator-supplied `discovery-uri` config value when set,
        so that deployments where workers cannot reach the coordinator's
        in-cluster service DNS (e.g. cross-cluster topologies) can supply a
        reachable override.  Falls back to the cluster-local Kubernetes service
        FQDN for same-cluster deployments, which requires no manual
        configuration.
        """
        return self.config.discovery_uri or self._cluster_local_coordinator_uri

    @property
    def trino_abs_path(self):
        """Return the catalog absolute path."""
        return Path(TRINO_HOME)

    @property
    def catalog_abs_path(self):
        """Return the catalog absolute path."""
        return self.trino_abs_path.joinpath(CATALOG_DIR)

    @property
    def conf_abs_path(self):
        """Return the catalog absolute path."""
        return self.trino_abs_path.joinpath(CONF_DIR)

    @property
    def credential_abs_path(self):
        """Return the connector credentials absolute path."""
        return self.trino_abs_path.joinpath(CREDENTIAL_DIR)

    @property
    def truststore_abs_path(self):
        """Return the truststore absolute path."""
        return self.conf_abs_path.joinpath("truststore.jks")

    def __init__(self, *args):
        """Construct.

        Args:
            args: Ignore.
        """
        super().__init__(*args)
        self.name = "trino"
        self.state = State(self.app, lambda: self.model.get_relation(PEER_RELATION_NAME))
        self.policy = PolicyRelationHandler(self)
        self.trino_coordinator = TrinoCoordinator(self)
        self.trino_worker = TrinoWorker(self)
        self.trino_catalog = TrinoCatalogRelationHandler(self)
        self.oauth = OAuthRelationHandler(self)
        self.trino_gateway = TrinoGatewayRelationHandler(self)

        # Every hook converges through a single idempotent reconciler; unit
        # status is derived separately by collect-unit-status.
        self.framework.observe(self.on.trino_pebble_ready, self._on_pebble_ready)
        self.framework.observe(self.on.config_changed, self._reconcile_hook)
        self.framework.observe(self.on.update_status, self._reconcile_hook)
        self.framework.observe(self.on.peer_relation_changed, self._reconcile_hook)
        self.framework.observe(self.on.secret_changed, self._reconcile_hook)
        self.framework.observe(self.on.collect_unit_status, self._on_collect_unit_status)

        # Actions
        self.framework.observe(self.on.restart_action, self._on_restart)
        self.framework.observe(self.on.list_system_users_action, self._on_list_system_users)

        # Relation events are centralized here; handlers expose logic methods
        # invoked by the reconciler rather than observing events themselves.
        for endpoint in (
            TRINO_COORDINATOR_RELATION_NAME,
            TRINO_WORKER_RELATION_NAME,
            POLICY_RELATION_NAME,
            POSTGRESQL_RELATION_NAME,
            TRINO_GATEWAY_RELATION_NAME,
        ):
            self.framework.observe(self.on[endpoint].relation_created, self._reconcile_hook)
            self.framework.observe(self.on[endpoint].relation_changed, self._reconcile_hook)
            self.framework.observe(self.on[endpoint].relation_broken, self._reconcile_hook)
        self.framework.observe(
            self.on[TRINO_CATALOG_RELATION_NAME].relation_created, self._reconcile_hook
        )
        self.framework.observe(
            self.on[TRINO_CATALOG_RELATION_NAME].relation_broken,
            self._on_trino_catalog_relation_broken,
        )
        self.framework.observe(
            self.on[OPENSEARCH_RELATION_NAME].relation_broken, self._reconcile_hook
        )
        self.framework.observe(self.on[OAUTH_RELATION_NAME].relation_created, self._reconcile_hook)
        self.framework.observe(self.oauth.requirer.on.oauth_info_changed, self._reconcile_hook)
        self.framework.observe(self.oauth.requirer.on.oauth_info_removed, self._reconcile_hook)
        self.framework.observe(
            self.oauth.requirer.on.invalid_client_config,
            self._on_invalid_oauth_client_config,
        )

        # Handle Ingress
        self.ingress = IngressPerAppRequirer(
            self,
            relation_name=INGRESS_RELATION_NAME,
            port=TRINO_PORTS["HTTP"],
            scheme="http",
            strip_prefix=True,
            redirect_https=True,
        )
        self.framework.observe(self.ingress.on.ready, self._reconcile_hook)
        self.framework.observe(self.ingress.on.revoked, self._reconcile_hook)

        # Prometheus
        self._prometheus_scraping = MetricsEndpointProvider(
            self,
            relation_name="metrics-endpoint",
            jobs=[
                {"static_configs": [{"targets": [f"{socket.getfqdn()}:{METRICS_PORT}"]}]},
            ],
            refresh_event=self.on.config_changed,
        )

        # Loki
        self.log_proxy = LogForwarder(self, relation_name="logging")

        # Grafana
        self._grafana_dashboards = GrafanaDashboardProvider(
            self, relation_name="grafana-dashboard"
        )
        # Drop dashboards kept in stored state by earlier renders, then publish
        # the candidate next to the one still loaded from src/grafana_dashboards/.
        self._grafana_dashboards.remove_non_builtin_dashboards()
        self._grafana_dashboards.add_dashboard(
            render_dashboard(
                Path(__file__).parent / "grafana_dashboards" / "trino-monitoring.json.tmpl",
                self.model.name,
                self.model.uuid,
                self.meta.name,
                candidate=True,
            )
        )

        self.opensearch_relation = OpenSearchRequires(
            self,
            relation_name=OPENSEARCH_RELATION_NAME,
            index=INDEX_NAME,
            extra_user_roles="admin",
        )
        self.opensearch_relation_handler = OpensearchRelationHandler(self)
        self.postgresql_catalog_handler = PostgresqlCatalogRelationHandler(self)
        self.framework.observe(self.opensearch_relation.on.index_created, self._reconcile_hook)
        self.framework.observe(self.opensearch_relation.on.endpoints_changed, self._reconcile_hook)
        self.framework.observe(
            self.opensearch_relation.on.authentication_updated, self._reconcile_hook
        )

        raw = self.model.config
        resources = {
            "memory": {
                "requests": raw.get("workload-memory-requests"),
                "limits": raw.get("workload-memory-limits"),
            },
            "cpu": {
                "requests": raw.get("workload-cpu-requests"),
                "limits": raw.get("workload-cpu-limits"),
            },
        }
        resources = {k: v for k, v in resources.items() if v is not None}

        self.k8s_resources = KubernetesStatefulsetPatch(
            self,
            resource_updates={self.name: resources},
            refresh_event=[self.on.trino_pebble_ready, self.on.config_changed],
        )
        self.pod_sysctls = PodSysctlPatch(self)

    def _reconcile_hook(self, event):
        """Route any observed hook through the single reconciler.

        Args:
            event: The triggering Juju event (unused; state is read from the model).
        """
        self._reconcile()

    def _warn_deprecated_config(self):
        """Log deprecation warnings if obsolete config options are still set."""
        cfg = self.model.config
        if cfg.get("external-hostname"):
            logger.warning(
                "Config option 'external-hostname' is deprecated and has no effect. "
                "The ingress hostname is now managed by the ingress provider charm."
            )
        if cfg.get("tls-secret-name"):
            logger.warning(
                "Config option 'tls-secret-name' is deprecated and has no effect. "
                "TLS is now managed by the ingress provider charm."
            )

    @log_event_handler(logger)
    def _on_pebble_ready(self, event: PebbleReadyEvent):
        """Record the workload version, then reconcile.

        Args:
            event: The pebble-ready event.
        """
        container = self.unit.get_container(self.name)
        if container.can_connect():
            try:
                meta_file = container.pull("/rockcraft.yaml")
                meta = yaml.safe_load(meta_file)
                if meta and "version" in meta:
                    self.unit.set_workload_version(meta["version"])
            except (PathError, yaml.YAMLError) as e:
                logger.debug("Could not get workload version: %s", str(e))

        self._reconcile()

    @log_event_handler(logger)
    def _on_trino_catalog_relation_broken(self, event):
        """Remove the departing relation's secret, then reconcile.

        Args:
            event: The trino-catalog relation-broken event.
        """
        self.trino_catalog.remove_relation_secret(event.relation.id)
        self._reconcile()

    @log_event_handler(logger)
    def _on_invalid_oauth_client_config(self, event):
        """Log invalid client configuration reported by the OAuth library.

        Args:
            event: The OAuth library validation event.
        """
        logger.error("Invalid OAuth client configuration: %s", event.error)

    def _on_collect_unit_status(self, event: CollectStatusEvent):  # noqa: C901
        """Derive terminal unit status from the current model and workload health.

        Args:
            event: The collect-unit-status event to add derived statuses to.
        """
        try:
            cfg = self.config
        except ValidationError as err:
            event.add_status(BlockedStatus(_format_config_error(err)))
            return

        if not self.state.is_ready():
            event.add_status(WaitingStatus("waiting for peer relation"))
            return

        container = self.unit.get_container(self.name)
        if not container.can_connect():
            event.add_status(WaitingStatus("waiting for container"))
            return

        try:
            self._validate_relations()
        except (RuntimeError, ValueError) as err:
            event.add_status(BlockedStatus(str(err)))
            return

        if error := self._catalog_config_error():
            event.add_status(BlockedStatus(error))
            return

        duplicates = self._duplicate_catalog_names()
        if duplicates is None:
            event.add_status(BlockedStatus("invalid catalog configuration"))
            return
        if duplicates:
            event.add_status(
                BlockedStatus(
                    "catalog name(s) claimed by both static and dynamic state: "
                    f"{', '.join(sorted(duplicates))}"
                )
            )
            return

        try:
            self._validate_proxy_config(cfg.additional_jvm_options)
        except ProxyConfigError as err:
            event.add_status(BlockedStatus(str(err)))
            return

        if self.trino_gateway.is_related and cfg.charm_function == "worker":
            event.add_status(BlockedStatus(GATEWAY_WORKER_BLOCKED_MESSAGE))
            return

        try:
            self.opensearch_relation_handler.gather_connection()
            self.opensearch_relation_handler.gather_certificate()
        except SecretReadError as err:
            event.add_status(BlockedStatus(str(err)))
            return

        if self.trino_gateway.read_error is not None:
            event.add_status(BlockedStatus(str(self.trino_gateway.read_error)))
            return

        if self.oauth.is_related:
            if cfg.charm_function == "worker":
                event.add_status(BlockedStatus("oauth relation requires a coordinator"))
                return
            ingress_url = self.ingress.url
            if not ingress_url:
                event.add_status(WaitingStatus("waiting for ingress URL for OAuth"))
                return
            if not ingress_url.startswith("https://"):
                event.add_status(BlockedStatus("OAuth requires an HTTPS ingress URL"))
                return
            try:
                provider = self.oauth.provider_info
            except SecretReadError as err:
                event.add_status(BlockedStatus(str(err)))
                return
            if provider is None:
                event.add_status(WaitingStatus("waiting for OAuth provider registration"))
                return

        try:
            configured_credentials = self._configured_credentials()
        except ValueError as err:
            event.add_status(BlockedStatus(str(err)))
            return
        invalid_users = invalid_usernames(configured_credentials)
        if invalid_users:
            event.add_status(
                BlockedStatus(f"invalid users in user secret: {', '.join(invalid_users)}")
            )
            return

        if cfg.charm_function in ("coordinator", "all"):
            if self._get_int_comms_secret_value() is None:
                event.add_status(
                    WaitingStatus("waiting for leader to create internal communication secret")
                )
                return

        if cfg.charm_function == "worker" and self.model.relations[TRINO_WORKER_RELATION_NAME]:
            if self._get_int_comms_secret_value() is None:
                event.add_status(
                    WaitingStatus(
                        "waiting for coordinator to publish internal communication secret"
                    )
                )
                return

        if cfg.charm_function in ("coordinator", "all"):
            try:
                check = container.get_check("up")
            except ModelError:
                event.add_status(MaintenanceStatus("waiting for workload"))
                return
            if check.status != CheckStatus.UP:
                event.add_status(MaintenanceStatus("Status check: DOWN"))
                return

        if self._postgresql_relation_needs_dynamic():
            event.add_status(
                BlockedStatus("postgresql relation requires catalog-management=dynamic")
            )
            return

        event.add_status(ActiveStatus("Status check: UP"))

    def _restart_trino(self):
        """Restart Trino."""
        container = self.unit.get_container(self.name)
        if not container.can_connect():
            return

        container.restart(self.name)

    @log_event_handler(logger)
    def _on_restart(self, event):
        """Restart Trino, action handler.

        Args:
            event:The event triggered by the restart action
        """
        self.unit.status = MaintenanceStatus("restarting trino")
        self._restart_trino()

        event.set_results({"result": "trino successfully restarted"})

    @log_event_handler(logger)
    def _on_list_system_users(self, event):
        """List all Trino users, action handler.

        Args:
            event: The event triggered by the list-system-users action.
        """
        secret_id = self._effective_user_secret_id()
        if secret_id:
            try:
                content = self._get_secret_content(secret_id)
                configured_users = [str(user) for user in yaml.safe_load(content["users"]).keys()]
            except Exception:
                configured_users = ["(error reading secret)"]
        else:
            configured_users = list(DEFAULT_CREDENTIALS.keys())

        relation_creds = self.trino_catalog.get_relation_credentials()

        try:
            plan = self.trino_gateway.plan(
                self.unit.get_container(self.name), self._compute_credentials()
            )
            gateway_users = ", ".join(plan.gateway_users) or "(none)"
        except ValueError:
            gateway_users = "(error reading secret)"

        event.set_results(
            {
                "configured-users": ", ".join(configured_users),
                "relation-users": (
                    ", ".join(relation_creds.keys()) if relation_creds else "(none)"
                ),
                "gateway-users": gateway_users,
            }
        )

    def _ensure_truststore_password(self):
        """Return the stable truststore password backed by an app Juju secret.

        The leader creates the secret once, migrating any legacy peer-stored
        value, so the password no longer rotates on every reconcile and the
        catalog property files that embed it stay stable.

        Returns:
            The truststore password, or None when a non-leader unit cannot yet
            read the leader-created secret.
        """
        try:
            secret = self.model.get_secret(label=TRUSTSTORE_SECRET_LABEL)
            return secret.get_content(refresh=True).get("password")
        except SecretNotFoundError:
            pass

        if not self.unit.is_leader():
            return None

        # Reuse any legacy peer-stored value so the truststore password stays
        # compatible across charm revisions during upgrade.
        password = self.state.java_truststore_pwd or generate_password()
        self.app.add_secret({"password": password}, label=TRUSTSTORE_SECRET_LABEL)
        return password

    def set_java_truststore_password(self, truststore_pwd):
        """Set the JVM `cacerts` password to the stable truststore password.

        Idempotent: re-running once the password is already applied fails with
        an "incorrect password" error from keytool, which is ignored.

        Args:
            truststore_pwd: The stable truststore password.
        """
        container = self.unit.get_container(self.name)
        if not container.can_connect():
            return

        command = [
            "keytool",
            "-storepass",
            "changeit",
            "-storepasswd",
            "-new",
            truststore_pwd,
            "-keystore",
            f"{JAVA_HOME}/{CACERTS_PATH}",
        ]
        try:
            container.exec(command).wait_output()
        except (subprocess.CalledProcessError, ExecError) as e:
            if e.stderr and "password was incorrect" in e.stderr:
                return
            if e.stderr and "Warning" in e.stderr:
                return
            logger.debug(f"Unable to update truststore password {e.stderr}")

    def _purge_legacy_state_values(self):
        """Remove obsolete peer-state keys left over from before the reconciler.

        Leader-only. Inert keys (now read from config or live relations) are
        dropped unconditionally. The two upgrade-fallback keys are dropped only
        once their backing app Juju secret is confirmed, so a partially migrated
        unit never discards a fallback before its replacement exists.

        NOTE: Dropping the fallbacks means a downgrade to a pre-secret charm
        revision would rotate the secret/password rather than reuse the old peer
        value. This is an accepted trade-off; downgrades across the secret
        boundary are already unsupported.
        """
        if not self.unit.is_leader():
            return

        for key in LEGACY_STATE_KEYS:
            if getattr(self.state, key) is not None:
                delattr(self.state, key)

        self._purge_confirmed_fallback(TRUSTSTORE_SECRET_LABEL, "java_truststore_pwd")
        self._purge_confirmed_fallback(INT_COMMS_SECRET_LABEL, "int_comms_secret")

    def _purge_confirmed_fallback(self, secret_label, state_key):
        """Delete a legacy fallback peer key once its app secret is confirmed.

        Args:
            secret_label: The app Juju secret label whose presence gates deletion.
            state_key: The peer-state attribute to remove.
        """
        if getattr(self.state, state_key) is None:
            return
        try:
            self.model.get_secret(label=secret_label)
        except SecretNotFoundError:
            return
        delattr(self.state, state_key)

    def _get_secret_content(self, secret_id):
        """Get the content of a Juju secret.

        Args:
            secret_id: the juju secret id.

        Returns:
            content: the content of the secret.

        Raises:
            SecretNotFoundError: in case the secret cannot be found.
        """
        try:
            secret = self.model.get_secret(id=secret_id)
            content = secret.get_content(refresh=True)
        except SecretNotFoundError:
            logger.error(f"secret {secret_id!r} not found.")
            raise
        return content

    def _compute_credentials(self):
        """Return the configured or default users plus the `trino-catalog` users.

        These are the users written to `password.db` besides the Trino Gateway users.

        Returns:
            Mapping of username to plaintext password.

        Raises:
            ValueError: if the configured user secret is unreadable or malformed.
        """
        credentials = self._configured_credentials()
        credentials.update(self.trino_catalog.get_relation_credentials())
        return credentials

    def _configured_credentials(self):
        """Return the users from `user-secret-id`, or the default users without it.

        Invalid users are returned as they are; `password.db` skips them and the charm is
        blocked.

        Returns:
            Mapping of username to plaintext password.

        Raises:
            ValueError: if the configured user secret is unreadable or malformed.
        """
        secret_id = self._effective_user_secret_id()
        if secret_id:
            try:
                credentials = yaml.safe_load(self._get_secret_content(secret_id)["users"])
            except (yaml.YAMLError, KeyError, SecretNotFoundError) as e:
                logger.error(f"Error reading secret {secret_id!r}: {e}")
                raise ValueError(f"invalid user secret {secret_id!r}") from None
            if not isinstance(credentials, dict):
                raise ValueError(f"invalid user secret {secret_id!r}: 'users' must be a mapping")
        else:
            credentials = dict(DEFAULT_CREDENTIALS)
        return credentials

    def _render_catalogs(self):
        """Render the desired static catalog properties, credentials, certs and env.

        Pure: never touches the container. The catalog planner applies the
        result to the workload filesystem.

        Returns:
            A tuple of (desired `.properties` text keyed by catalog name,
            desired credential file content keyed by file name, desired
            truststore certificates keyed by alias, catalog passwords keyed
            by the environment variable their properties reference).
        """
        catalog_index = yaml.safe_load(self._effective_catalog_config() or "")
        if catalog_index is None:
            catalog_index = {
                "catalogs": {},
                "backends": {},
            }
        catalogs, backends = (
            catalog_index["catalogs"],
            catalog_index["backends"],
        )

        static, credentials, certs, env = {}, {}, {}, {}
        for name, info in catalogs.items():
            validate_keys(info, CATALOG_SCHEMA)
            backend = backends[info["backend"]]
            catalog_instance = self._create_catalog_instance(name, info, backend)
            rendered = catalog_instance.render()
            static.update(rendered.properties)
            credentials.update(rendered.credentials)
            certs.update(rendered.certs)
            env.update(rendered.env)

        return static, credentials, certs, env

    def _create_catalog_instance(self, name, info, backend):
        """Create catalog instances based on connector type.

        Args:
            name: the catalog name.
            info: the catalog specific information.
            backend: the backend template for configuration.

        Returns:
            the appropriate connector class.

        Raises:
            ValueError: in case the backend type is not supported.
        """
        catalog_map = {
            "postgresql": SqlCatalog,
            "mysql": SqlCatalog,
            "redshift": RedshiftCatalog,
            "bigquery": BigqueryCatalog,
            "gsheets": GsheetCatalog,
            "hive": HiveCatalog,
            "prometheus": PrometheusCatalog,
            "opensearch": OpenSearchCatalog,
        }
        catalog_cls = catalog_map.get(backend["connector"], None)

        if catalog_cls is not None:
            return catalog_cls(self, name, info, backend)

        raise ValueError(f"Unsupported backend: {backend}")

    def _hash_key(self, filename):
        """Return the Pebble-plan env var name that carries a file's content hash.

        Args:
            filename: The managed file name.

        Returns:
            The `HASH_<FILE>` env var name.
        """
        return f"HASH_{filename.upper().replace('.', '_').replace('-', '_')}"

    def _configure_trino(self, container, env):
        """Render and push the core Trino config files.

        Args:
            container: The Trino container.
            env: Environment variables for Jinja templating.

        Returns:
            Mapping of per-file content-hash env vars for the Pebble plan.
        """
        hashes = {}
        context = {
            **env,
            "LOG_LEVEL_OVERRIDES": parse_log_level_overrides(self.config.log_level_overrides),
        }
        for template, file in CONFIG_FILES.items():
            path = self.trino_abs_path.joinpath(file)
            content = render(template, context)
            container.push(path, content, make_dirs=True, permissions=0o644)
            hashes[self._hash_key(file)] = content_hash(content)
        return hashes

    def _configure_file_based_manager(
        self,
        container,
        env,
        manager_config,
        template_name,
        properties_filename,
        config_filename,
    ):
        """Configure a file-based Trino manager from charm config.

        Args:
            container: The Trino container.
            env: Environment variables for Jinja templating.
            manager_config: The raw JSON configuration string (or None/empty).
            template_name: The template used to render the manager properties.
            properties_filename: The properties file written under
                `TRINO_HOME`.
            config_filename: The JSON config file written under `TRINO_HOME`.

        Returns:
            Mapping of per-file content-hash env vars for the Pebble plan.
        """
        properties_path = self.trino_abs_path.joinpath(properties_filename)
        config_path = self.trino_abs_path.joinpath(config_filename)

        if manager_config:
            properties_content = render(template_name, env)
            container.push(
                properties_path,
                properties_content,
                make_dirs=True,
                permissions=0o644,
            )
            container.push(
                config_path,
                manager_config,
                make_dirs=True,
                permissions=0o644,
            )
            logger.info("%s configuration applied", properties_filename)
            return {
                self._hash_key(properties_filename): content_hash(properties_content),
                self._hash_key(config_filename): content_hash(manager_config),
            }

        try:
            container.remove_path(properties_path)
            logger.info("%s properties removed", properties_filename)
        except PathError:
            pass

        try:
            container.remove_path(config_path)
            logger.info("%s configuration removed", config_filename)
        except PathError:
            pass

        return {}

    def _configure_resource_groups(self, container, env):
        """Configure resource groups if provided.

        Args:
            container: The Trino container.
            env: Environment variables containing resource groups config.

        Returns:
            Mapping of per-file content-hash env vars for the Pebble plan.
        """
        return self._configure_file_based_manager(
            container=container,
            env=env,
            manager_config=self.config.resource_groups_config,
            template_name="resource-groups.jinja",
            properties_filename="resource-groups.properties",
            config_filename="resource-groups.json",
        )

    def _configure_session_property_manager(self, container, env):
        """Configure the session property manager if provided.

        Args:
            container: The Trino container.
            env: Environment variables containing session property manager
                config.

        Returns:
            Mapping of per-file content-hash env vars for the Pebble plan.
        """
        return self._configure_file_based_manager(
            container=container,
            env=env,
            manager_config=self.config.session_property_manager_config,
            template_name="session-property-config.jinja",
            properties_filename="session-property-config.properties",
            config_filename="session-property-config.json",
        )

    def _duplicate_catalog_names(self):
        """Return catalog names claimed by both static and dynamic desired state.

        Static names are taken from the rendered desired state so that
        connectors which expand into several catalogs, such as SQL replicas,
        are compared under the names they actually claim.

        Returns:
            The set of catalog names claimed by both sources, or None when the
            static catalogs could not be rendered.
        """
        static = self._render_catalogs_safe()
        if static is None:
            return None
        static_names = static[0]
        dynamic_names = set(self.postgresql_catalog_handler.render_dynamic_catalogs())
        return set(static_names) & dynamic_names

    def _catalog_config_error(self):
        """Return the actionable message for an invalid Prometheus or OpenSearch catalog.

        Recomputed from the model on every call because a hook's status cannot
        rely on state carried over from an earlier hook.

        Returns:
            The error message, or None when no such catalog is invalid.
        """
        try:
            self._render_catalogs()
        except CatalogConfigError as e:
            return str(e)
        except Exception:
            # Other failures are logged by `_render_catalogs_safe`.
            return None
        return None

    def _render_catalogs_safe(self):
        """Render the static catalogs, reporting failure instead of raising.

        Returns:
            The `_render_catalogs` result, or None when rendering failed so
            that the caller can leave the workload untouched.
        """
        try:
            return self._render_catalogs()
        except Exception as e:
            # Rendering failures can carry secret content, so only the failure
            # type is recorded.
            logger.error("Unable to render catalog configuration: %s", type(e).__name__)
            return None

    def _validate_relations(self):
        """Validate that required relations are valid and ready.

        Raises:
            ValueError: in case of invalid configuration.
        """
        if not self.state.is_ready():
            raise ValueError("peer relation not ready")

        if self.config.charm_function == "worker":
            self.trino_worker._validate()

        if self.config.charm_function == "coordinator":
            self.trino_coordinator._validate()

    def _get_int_comms_secret_value(self) -> str | None:
        """Return the internal communication shared secret value.

        For coordinator/all: creates or retrieves the singleton app-owned Juju secret.
        For worker: resolves the secret by the ID stored in peer state (written by
        the worker gathering coordinator data after the secret has been published).

        Returns:
            The shared secret string, or None if not yet available.
        """
        cfg = self.config
        if cfg.charm_function in ("coordinator", "all"):
            if self.unit.is_leader():
                secret = self.trino_coordinator._get_or_create_int_comms_secret()
            else:
                try:
                    secret = self.model.get_secret(label=INT_COMMS_SECRET_LABEL)
                except SecretNotFoundError:
                    return None
            if secret is None:
                return None
            return secret.get_content(refresh=True).get("secret")
        elif cfg.charm_function == "worker":
            secret_id = self.trino_worker.get_coordinator_data()["int_comms_secret_id"]
            if not secret_id:
                return None
            return self.trino_worker._resolve_int_comms_secret(secret_id)
        return None

    def _effective_discovery_uri(self):
        """Return the discovery URI for this unit's role.

        Coordinators advertise their own discovery URI; workers read the value
        published by the coordinator on the trino-worker relation.

        Returns:
            The discovery URI, or None when a worker has no coordinator data yet.
        """
        if self.config.charm_function == "worker":
            return self.trino_worker.get_coordinator_data()["discovery_uri"]
        return self._coordinator_discovery_uri

    def _effective_catalog_config(self):
        """Return the catalog config for this unit's role.

        Coordinators use their own config value; workers read the catalogs
        published by the coordinator on the trino-worker relation.

        Returns:
            The catalog config string (possibly empty or None).
        """
        if self.config.charm_function == "worker":
            return self.trino_worker.get_coordinator_data()["catalog_config"]
        return self.config.catalog_config or ""

    def _postgresql_relation_needs_dynamic(self):
        """Return whether the postgresql relation exists while catalogs are static.

        The relation's catalogs are created with `CREATE CATALOG`, which Trino
        only accepts with `catalog.management=dynamic`.

        Returns:
            True on a coordinator set to `catalog-management=static` while the
            postgresql relation exists.
        """
        return (
            self.config.charm_function != "worker"
            and self.config.catalog_management == "static"
            and bool(self.model.relations[POSTGRESQL_RELATION_NAME])
        )

    def _effective_catalog_management(self):
        """Return the Trino `catalog.management` mode for this unit's role.

        Workers follow the mode the coordinator publishes, since a worker in
        the other mode cannot find the coordinator's catalogs.

        Returns:
            `dynamic` or `static`; a worker treats a missing or unrecognised
            published value as `dynamic`, the mode of coordinators that
            publish none.
        """
        if self.config.charm_function == "worker":
            published = self.trino_worker.get_coordinator_data()["catalog_management"]
            return published if published in ("dynamic", "static") else "dynamic"
        return self.config.catalog_management

    def _warn_worker_catalog_management(self):
        """Log an unrecognised catalog-management value published by the coordinator."""
        if self.config.charm_function != "worker":
            return
        published = self.trino_worker.get_coordinator_data()["catalog_management"]
        if published not in (None, "dynamic", "static"):
            logger.warning(
                "Ignoring unrecognised catalog-management %r from the coordinator; using dynamic",
                published,
            )

    def _effective_user_secret_id(self):
        """Return the user secret id for this unit's role.

        Coordinators use their own config value; workers read the id published
        by the coordinator on the trino-worker relation.

        Returns:
            The user secret id string (possibly empty or None).
        """
        if self.config.charm_function == "worker":
            return self.trino_worker.get_coordinator_data()["user_secret_id"]
        return self.config.user_secret_id or ""

    def _validate_proxy_config(self, user_opts):
        """Validate model proxy config and overrides without deriving flags.

        Args:
            user_opts: The raw `additional-jvm-options` value.

        Raises:
            ProxyConfigError: If a model proxy URL or override is invalid.
        """
        validate_jvm_proxy_overrides(user_opts)
        parse_proxy_url(os.environ.get("JUJU_CHARM_HTTP_PROXY"), "juju-http-proxy")
        parse_proxy_url(os.environ.get("JUJU_CHARM_HTTPS_PROXY"), "juju-https-proxy")

    def _derive_proxy_config(self, user_opts):
        """Derive JVM proxy flags and OAuth proxy properties from model config.

        Reads the Juju model's own proxy settings from the charm container's
        hook environment; these are not part of `CharmConfig` since they
        are not charm config. `additional-jvm-options` is validated for
        complete host/port override pairs but does not influence the
        OAuth property.

        Args:
            user_opts: The raw `additional-jvm-options` value.

        Returns:
            A `(jvm_proxy_flags, oauth_proxy_properties)` tuple.

        Raises:
            ProxyConfigError: If a model proxy URL or override is invalid.
        """
        http_proxy = os.environ.get("JUJU_CHARM_HTTP_PROXY")
        https_proxy = os.environ.get("JUJU_CHARM_HTTPS_PROXY")
        no_proxy = os.environ.get("JUJU_CHARM_NO_PROXY")

        validate_jvm_proxy_overrides(user_opts)
        flags = jvm_proxy_options(http_proxy, https_proxy, no_proxy)
        properties = oauth_proxy_properties(http_proxy, https_proxy)
        return flags, properties

    def _build_base_environment(
        self, truststore_pwd, int_comms_secret, ranger_enabled, catalog_env
    ):
        """Build the Trino service environment without per-file hash triggers.

        Args:
            truststore_pwd: The stable truststore password.
            int_comms_secret: The internal communication shared secret value.
            ranger_enabled: Whether a Ranger policy relation is active.
            catalog_env: `catalog-config` passwords keyed by the environment
                variable their catalog properties reference.

        Returns:
            env: a dictionary of trino environment variables.

        Raises:
            ProxyConfigError: If a model proxy URL or override is invalid.
        """
        cfg = self.config
        db_path = self.trino_abs_path.joinpath(PASSWORD_DB)
        user_opts = cfg.additional_jvm_options

        proxy_flags, oauth_proxy_props = self._derive_proxy_config(user_opts)

        default_opts = " ".join(DEFAULT_JVM_OPTIONS)
        if proxy_flags:
            default_opts = f"{default_opts} {proxy_flags}"

        jvm_opts = update_opts(default_opts, user_opts) if user_opts else default_opts

        env = {
            "LOG_LEVEL": cfg.log_level,
            "OAUTH_USER_MAPPING": cfg.oauth_user_mapping,
            "OAUTH_HTTP_PROXY": oauth_proxy_props.get("http_proxy"),
            "OAUTH_HTTP_PROXY_SECURE": oauth_proxy_props.get("secure"),
            "CHARM_FUNCTION": cfg.charm_function,
            "DISCOVERY_URI": self._effective_discovery_uri() or self._coordinator_discovery_uri,
            "CATALOG_MANAGEMENT": self._effective_catalog_management(),
            "APPLICATION_NAME": self.app.name,
            "PASSWORD_DB_PATH": str(db_path),
            "PASSWORD_DB_REFRESH_SECONDS": PASSWORD_DB_REFRESH_SECONDS,
            "TRINO_HOME": str(self.trino_abs_path),
            "METRICS_PORT": METRICS_PORT,
            "JMX_PORT": JMX_PORT,
            "RANGER_RELATION": ranger_enabled,
            "ACL_ACCESS_MODE": cfg.acl_mode_default,
            "ACL_USER_PATTERN": cfg.acl_user_pattern,
            "ACL_CATALOG_PATTERN": cfg.acl_catalog_pattern,
            "JAVA_TRUSTSTORE_PWD": truststore_pwd,
            "INT_COMMS_SECRET": int_comms_secret,
            "USER_SECRET_ID": cfg.user_secret_id,
            "JVM_OPTIONS": jvm_opts,
            "COORDINATOR_REQUEST_TIMEOUT": cfg.coordinator_request_timeout,
            "COORDINATOR_CONNECT_TIMEOUT": cfg.coordinator_connect_timeout,
            "WORKER_REQUEST_TIMEOUT": cfg.worker_request_timeout,
            "MAX_CONCURRENT_QUERIES": cfg.max_concurrent_queries,
            "QUERY_MAX_CPU_TIME": cfg.query_max_cpu_time,
            "QUERY_MAX_RUN_TIME": cfg.query_max_run_time,
            "QUERY_MAX_MEMORY_PER_NODE": cfg.query_max_memory_per_node,
            "QUERY_MAX_MEMORY": cfg.query_max_memory,
            "QUERY_MAX_TOTAL_MEMORY": cfg.query_max_total_memory,
            "MEMORY_HEAP_HEADROOM_PER_NODE": cfg.memory_heap_headroom_per_node,
            "RESOURCE_GROUPS_CONFIG": cfg.resource_groups_config,
            "SESSION_PROPERTY_MANAGER_CONFIG": cfg.session_property_manager_config,
        }

        if cfg.charm_function != "worker":
            env.update(self._get_oauth_config())

        # Merge PostgreSQL password env vars (derived at runtime)
        if cfg.charm_function in ("coordinator", "all"):
            pg_secrets = self.postgresql_catalog_handler.get_postgresql_env_vars()
        elif cfg.charm_function == "worker":
            pg_secrets = self.trino_worker.get_postgresql_secrets_from_coordinator()
        else:
            pg_secrets = {}
        if pg_secrets:
            env.update(pg_secrets)

        env.update(catalog_env)
        return env

    def _get_oauth_config(self):
        """Return OAuth provider information as workload environment values.

        When the client secret cannot be read, the deployed values are kept.
        Pebble stores a None value as an empty string, so those map back to None.
        """
        try:
            provider, unreadable = self.oauth.provider_info, None
        except SecretReadError as err:
            provider, unreadable = None, err
        config = {
            "OAUTH_ISSUER_URL": provider.issuer_url if provider else None,
            "OAUTH_AUTHORIZATION_ENDPOINT": (
                provider.authorization_endpoint if provider else None
            ),
            "OAUTH_TOKEN_ENDPOINT": provider.token_endpoint if provider else None,
            "OAUTH_USERINFO_ENDPOINT": provider.userinfo_endpoint if provider else None,
            "OAUTH_JWKS_ENDPOINT": provider.jwks_endpoint if provider else None,
            "OAUTH_SCOPES": provider.scope if provider else None,
            "OAUTH_CLIENT_ID": provider.client_id if provider else None,
            "OAUTH_CLIENT_SECRET": provider.client_secret if provider else None,
        }
        if unreadable is None:
            return config
        logger.warning("Using the deployed OAuth settings: %s", unreadable)
        deployed = self._deployed_environment()
        return {key: deployed.get(key) or None for key in config}

    def _reconcile_truststores(self, container, truststore_pwd, conf_certs, opensearch):
        """Reconcile both truststores in place and return their plan hashes.

        Args:
            container: The Trino container.
            truststore_pwd: The stable truststore password.
            conf_certs: Desired {alias: PEM} certificates for `conf/truststore.jks`.
                Prometheus and OpenSearch catalog CA aliases are also installed in the JVM
                default store.
            opensearch: `_read_opensearch()`; None keeps the deployed `cacerts`.

        Returns:
            Mapping of truststore manifest-hash env vars for the Pebble plan.
        """
        reconcile_truststore(
            container,
            str(self.truststore_abs_path),
            truststore_pwd,
            conf_certs,
            str(self.conf_abs_path),
            str(self.conf_abs_path.joinpath(TRUSTSTORE_MANIFEST)),
        )

        hashes = {"HASH_TRUSTSTORE_JKS": truststore_manifest_hash(conf_certs)}
        deployed = self._deployed_environment()
        if opensearch is None and "HASH_CACERTS" in deployed:
            hashes["HASH_CACERTS"] = deployed["HASH_CACERTS"]
            return hashes

        connection, certificate = opensearch or ({}, None)
        cacerts_certs = {
            alias: cert
            for alias, cert in conf_certs.items()
            if alias.startswith(("prometheus-ca-", "opensearch-catalog-ca-"))
        }
        if connection.get("is_enabled") and certificate:
            cacerts_certs[CERTIFICATE_NAME] = certificate

        reconcile_truststore(
            container,
            f"{JAVA_HOME}/{CACERTS_PATH}",
            truststore_pwd,
            cacerts_certs,
            str(self.conf_abs_path),
            str(self.conf_abs_path.joinpath(CACERTS_MANIFEST)),
        )

        hashes["HASH_CACERTS"] = truststore_manifest_hash(cacerts_certs)
        return hashes

    def _clean_catalog_dir(self, container):
        """Remove the charm-owned catalog directories when no worker relation is present.

        Args:
            container: The Trino container.
        """
        for path in (self.catalog_abs_path, self.credential_abs_path):
            try:
                container.remove_path(path, recursive=True)
            except PathError:
                pass

    def _pebble_layer(self, env, is_coordinator):
        """Build the Trino Pebble layer.

        Args:
            env: The service environment (including per-file hash triggers).
            is_coordinator: Whether this unit runs the coordinator role.

        Returns:
            The Pebble layer definition.
        """
        layer = {
            "summary": "trino layer",
            "description": "pebble config layer for trino",
            "services": {
                self.name: {
                    "override": "replace",
                    "summary": "trino server",
                    "command": RUN_TRINO_COMMAND,
                    "startup": "enabled",
                    "environment": env,
                    "on-check-failure": {"up": "restart"},
                }
            },
        }
        if is_coordinator:
            layer["checks"] = {
                "up": {
                    "override": "replace",
                    "period": "30s",
                    "http": {"url": "http://localhost:8080/"},
                }
            }
        return layer

    def _deployed_environment(self):
        """Return the environment of the planned Trino service, empty when none is planned.

        Optional relation data that cannot be read is taken from here, so the
        replan sees the values the running Trino was started with.
        """
        service = self.unit.get_container(self.name).get_plan().services.get(self.name)
        return dict(service.environment) if service else {}

    def _read_opensearch(self):
        """Return the OpenSearch connection and CA, or None when a secret cannot be read."""
        handler = self.opensearch_relation_handler
        try:
            return handler.gather_connection(), handler.gather_certificate()
        except SecretReadError as err:
            logger.warning("Using the deployed OpenSearch settings: %s", err)
            return None

    def _reconcile(self):  # noqa: C901
        """Converge the Trino workload to the desired state read from the model.

        Idempotent: applies configuration, reconciles truststores in place, and
        lets Pebble decide restarts via per-file content hashes in the plan.
        Guards return early without deferring; convergence resumes on the next
        hook and terminal status is reported by collect-unit-status.
        """
        container = self.unit.get_container(self.name)
        if not container.can_connect():
            return

        try:
            cfg = self.config
        except ValidationError:
            return

        if not self.state.is_ready():
            return

        function = cfg.charm_function
        is_coordinator = function in ("coordinator", "all")

        # A former coordinator must not leave its Gateway reply behind, whatever stops the
        # reconcile below.
        if function == "worker":
            self.trino_gateway.publish_url()

        # A worker with no coordinator relation has nothing to serve; drop any
        # stale catalogs and stop. This runs before relation validation, which
        # treats a missing coordinator relation as a blocking error.
        if function == "worker" and not self.model.relations[TRINO_WORKER_RELATION_NAME]:
            self._clean_catalog_dir(container)
            return

        try:
            self._validate_relations()
        except (RuntimeError, ValueError):
            return

        self._warn_deprecated_config()
        self._warn_worker_catalog_management()

        int_comms_secret = self._get_int_comms_secret_value()
        if is_coordinator and int_comms_secret is None:
            return
        if (
            function == "worker"
            and self.model.relations[TRINO_WORKER_RELATION_NAME]
            and int_comms_secret is None
        ):
            return

        if self.oauth.is_related and function != "worker":
            ingress_url = self.ingress.url
            if ingress_url and ingress_url.startswith("https://"):
                try:
                    self.oauth.publish_client_config()
                except ClientConfigError as err:
                    logger.error("Invalid OAuth client configuration: %s", err)

        truststore_pwd = self._ensure_truststore_password()
        if truststore_pwd is None:
            return
        self.set_java_truststore_password(truststore_pwd)

        # Obsolete peer-state keys are removed now that all values come from
        # config or live relations; the two upgrade fallbacks are dropped only
        # once their backing app secret exists.
        self._purge_legacy_state_values()

        if is_coordinator:
            self.policy.publish_service_data()

        ranger_enabled = bool(self.policy.read_policy_manager_url()) if is_coordinator else False

        # Per-relation users must exist before password.db is rebuilt.
        self.trino_catalog.reconcile_trino_catalog_relations()

        # Gateway users and the reply to each Gateway follow the published
        # trino-catalog URL, and do not depend on later configuration errors.
        # Without readable credentials, only the URL is kept in sync.
        try:
            credentials = self._compute_credentials()
        except ValueError as err:
            logger.error(err)
            credentials = None
            self.trino_gateway.publish_url()
        else:
            self.trino_gateway.reconcile(container, credentials)

        # Static catalog properties, credentials and certs are rendered
        # (pure); the PG relation databag write is a pure write too and must
        # happen regardless of Trino readiness, so the provider can start
        # provisioning while the live SQL below waits for a reachable server.
        rendered_static = self._render_catalogs_safe()
        if rendered_static is None:
            return
        static_catalogs, catalog_credentials, conf_certs, catalog_env = rendered_static
        if is_coordinator:
            self.postgresql_catalog_handler._write_databag()

        conf_certs.update(self.postgresql_catalog_handler.get_desired_tls_certs())
        opensearch = self._read_opensearch()
        file_hashes = self._reconcile_truststores(
            container, truststore_pwd, conf_certs, opensearch
        )

        # Dynamic SQL runs against the still-running service from the
        # previous replan; this cycle's replan happens only after it settles.
        desired_dynamic = self.postgresql_catalog_handler.render_dynamic_catalogs()
        desired_catalogs = DesiredCatalogs(
            static=static_catalogs, credentials=catalog_credentials, dynamic=desired_dynamic
        )
        catalog_result = reconcile_catalogs(
            container,
            self.postgresql_catalog_handler,
            desired_catalogs,
            str(self.catalog_abs_path),
            str(self.credential_abs_path),
            str(self.trino_abs_path),
            dynamic_enabled=is_coordinator,
            dynamic_mode=self._effective_catalog_management() == "dynamic",
        )
        if catalog_result.duplicates or catalog_result.failed:
            return

        # Render and push managed config files, hashing each for the plan.
        try:
            env = self._build_base_environment(
                truststore_pwd, int_comms_secret, ranger_enabled, catalog_env
            )
        except ProxyConfigError as err:
            logger.error(str(err))
            return
        file_hashes.update(self._configure_trino(container, env))
        file_hashes.update(self._configure_resource_groups(container, env))
        file_hashes.update(self._configure_session_property_manager(container, env))

        # Credentials are computed before the catalogs so a bad user secret does not hold back
        # the Gateway reconcile; returning only here lets catalogs, truststores and config
        # files still converge, and skips only the replan.
        if credentials is None:
            return

        if is_coordinator and ranger_enabled:
            audit_key = self._hash_key(RANGER_AUDIT_FILE)
            deployed = self._deployed_environment()
            if opensearch is None and audit_key in deployed:
                file_hashes[audit_key] = deployed[audit_key]
                connection = None
            else:
                connection = opensearch[0] if opensearch else {"is_enabled": False}
            rendered = self.policy._configure_ranger_plugin(container, connection)
            for name, content in (rendered or {}).items():
                file_hashes[self._hash_key(name)] = content_hash(content)

        env["CATALOG_STATE_HASH"] = catalog_result.state_hash
        env.update(file_hashes)

        if is_coordinator:
            self.model.unit.open_port(port=8080, protocol="tcp")
        else:
            self.model.unit.close_port(port=8080, protocol="tcp")

        container.add_layer(self.name, self._pebble_layer(env, is_coordinator), combine=True)
        container.replan()

        # Publishing coordinator relation data is a pure databag write and is
        # always safe to perform after the restart.
        if is_coordinator and self.unit.is_leader():
            self.trino_coordinator.update_coordinator_relation_data()


if __name__ == "__main__":
    main(TrinoK8SCharm)
