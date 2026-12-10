#!/usr/bin/env python3
# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Literals used by the Trino K8s charm."""

APP_NAME = "trino-k8s"
PEER_RELATION_NAME = "peer"
POSTGRESQL_RELATION_NAME = "postgresql"
TRINO_COORDINATOR_RELATION_NAME = "trino-coordinator"
TRINO_WORKER_RELATION_NAME = "trino-worker"
TRINO_CATALOG_RELATION_NAME = "trino-catalog"
POLICY_RELATION_NAME = "policy"
OPENSEARCH_RELATION_NAME = "opensearch"
INGRESS_RELATION_NAME = "ingress"
OAUTH_RELATION_NAME = "oauth"
TRINO_GATEWAY_RELATION_NAME = "trino-gateway-integration"
TRINO_PORTS = {
    "HTTPS": 443,
    "HTTP": 8080,
}

# Observability literals
METRICS_PORT = 9090
JMX_PORT = 9081

# Configuration literals
TRINO_HOME = "/usr/lib/trino/etc"
# JAVA_HOME is baked into the rock image (see trino_rock/rockcraft.yaml); update
# this literal when the rock's bundled JDK version changes.
JAVA_HOME = "/usr/lib/jvm/java-25-openjdk-amd64"
CONFIG_FILES = {
    "config.jinja": "config.properties",
    "logging.jinja": "log.properties",
    "password-authenticator.jinja": "password-authenticator.properties",
    "access-control.jinja": "access-control.properties",
    "rules.jinja": "rules.json",
    "jvm.jinja": "jvm.config",
}

CONF_DIR = "conf"
CATALOG_DIR = "catalog"
CREDENTIAL_DIR = "credentials"
RUN_TRINO_COMMAND = "./entrypoint.sh"
TRINO_PLUGIN_DIR = "/usr/lib/trino/plugin"

# Authentication literals
PASSWORD_DB = "password.db"  # nosec
PASSWORD_DB_REFRESH_SECONDS = 5
OAUTH_SCOPE = "openid profile email"
OAUTH_GRANT_TYPES = ["authorization_code"]
OIDC_CALLBACK_PATH = "/oauth2/callback"
BCRYPT_COST = 10
BCRYPT_MAX_PASSWORD_BYTES = 72

# Trino Gateway relation literals
GATEWAY_REQUESTED_USERS_KEY = "requested_users"
GATEWAY_TRINO_URL_KEY = "trino_url"
GATEWAY_REGISTERED_USERS_KEY = "registered_users"
GATEWAY_REFUSED_USERS_KEY = "refused_users"
GATEWAY_REFUSAL_EXISTING_USER = "username already exists on this Trino"
GATEWAY_REFUSAL_MULTIPLE_GATEWAYS = "username requested by more than one Trino Gateway"
GATEWAY_REFUSAL_INVALID_USERNAME = "invalid username"
GATEWAY_REFUSAL_LONG_PASSWORD = "password longer than 72 bytes"  # nosec
GATEWAY_REFUSAL_MISSING_SECRET = "missing secret ID"  # nosec
GATEWAY_WORKER_BLOCKED_MESSAGE = "trino-gateway-integration requires a coordinator"

# Ranger plugin literals
RANGER_AUDIT_FILE = "ranger-trino-audit.xml"
RANGER_PLUGIN_FILES = {
    "access-control.jinja": "access-control.properties",
    "ranger-trino-security.jinja": "ranger-trino-security.xml",
    "ranger-trino-audit.jinja": RANGER_AUDIT_FILE,
}

SECRET_LABEL = "catalog-config"  # nosec


# OpenSearch literals
INDEX_NAME = "ranger_audits"
CERTIFICATE_NAME = "opensearch-ca"

DEFAULT_CREDENTIALS = {"trino": "trinoR0cks!"}

DEFAULT_JVM_OPTIONS = [
    "-Xmx2G",
    "-XX:InitialRAMPercentage=80",
    "-XX:+ExplicitGCInvokesConcurrent",
    "-XX:-OmitStackTraceInFastThrow",
    "-Djdk.attach.allowAttachSelf=true",
    "-Dfile.encoding=UTF-8",
    "-XX:+ExitOnOutOfMemoryError",
    "-XX:+HeapDumpOnOutOfMemoryError",
    # Required by the BigQuery connector, which refuses to load without it.
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
]
USER_SECRET_LABEL = "trino-user-management"  # nosec
TRINO_CATALOG_SECRET_PREFIX = "trino-catalog-user-"  # nosec
INT_COMMS_SECRET_LABEL = "trino-int-comms-secret"  # nosec
INT_COMMS_SECRET_RELATION_KEY = "int-comms-secret-id"  # nosec
POSTGRESQL_SECRET_LABEL = "trino-postgresql-secrets"  # nosec
POSTGRESQL_SECRET_RELATION_KEY = "postgresql-secrets-id"  # nosec
TRUSTSTORE_SECRET_LABEL = "trino-truststore-password"  # nosec

# Obsolete peer-state keys purged by the reconciler (leader-only) now that all
# reads come from config or live relation data. The two upgrade-fallback keys
# (java_truststore_pwd, int_comms_secret) are purged separately, gated on their
# backing app secret existing, and so are intentionally absent from this list.
LEGACY_STATE_KEYS = (
    "opensearch",
    "opensearch_certificate",
    "discovery_uri",
    "catalog_config",
    "user_secret_id",
    "int_comms_secret_id",
    "ranger_enabled",
    "policy_manager_url",
)

# Sidecar manifests tracking managed truststore aliases (under CONF_DIR).
TRUSTSTORE_MANIFEST = ".truststore-manifest.json"  # nosec
CACERTS_MANIFEST = ".cacerts-manifest.json"  # nosec
CACERTS_PATH = "lib/security/cacerts"  # nosec
CATALOG_SCHEMA = {
    "backend": {"type": "string"},
    "database": {"type": "string", "nullable": True},
    "project": {"type": "string", "nullable": True},
    "metasheet-id": {"type": "string", "nullable": True},
    "secret-id": {"type": "string"},
}

SQL_BACKEND_SCHEMA = {
    "connector": {"type": "string"},
    "url": {"type": "string"},
    "params": {"type": "string"},
    "config": {"type": "string", "nullable": True},
}

REPLICA_SCHEMA = {
    "user": {"type": "string"},
    "password": {"type": "string"},
    "suffix": {"type": "string", "nullable": True},
    "params": {"type": "string", "nullable": True},
}

BIGQUERY_BACKEND_SCHEMA = {
    "connector": {"type": "string"},
    "config": {"type": "string", "nullable": True},
}

GSHEETS_BACKEND_SCHEMA = {
    "connector": {"type": "string"},
    "config": {"type": "string", "nullable": True},
}

PROMETHEUS_BACKEND_SCHEMA = {
    "connector": {"type": "string"},
    "url": {"type": "string"},
    "config": {"type": "string", "nullable": True},
}

OPENSEARCH_BACKEND_SCHEMA = {
    "connector": {"type": "string"},
    "url": {"type": "string"},
    "config": {"type": "string", "nullable": True},
}
