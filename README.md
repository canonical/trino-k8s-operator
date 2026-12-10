# Trino K8s Operator
The Charmed Trino K8s Operator delivers automated management on [Trino](https://trino.io/) data virtualization software on top of a Kubernetes cluster. Trino is a distributed SQL query engine designed to query large data sets distributed over one or more heterogeneous data sources.

## Usage
Note: This operator requires the use of juju >= 3.3. More information on setting up your environment can be found [here](CONTRIBUTING.md).

### Single node deployment
To deploy a single node of Trino which acts as both the coordinator and the worker run the below command.
```
# deploy Trino operator:
juju deploy trino-k8s --config charm-function=all
```
### Scalable deployment
To deploy Trino in a production environment you will need to deploy the coordinator and worker separately, and then relate them. The relation serves the purpose of communicating the `catalog-config` from the coordinator to the worker.
```
juju deploy trino-k8s --trust --channel=latest/edge --config charm-function=coordinator
juju deploy trino-k8s --trust --channel=latest/edge --config charm-function=worker trino-k8s-worker

# Relate the two applications
juju relate trino-k8s:trino-coordinator trino-k8s-worker:trino-worker
```
The coordinator automatically derives its Kubernetes service address and publishes it to workers through the relation. No `discovery-uri` configuration is needed for same-cluster deployments.

For deployments where workers cannot reach the coordinator through the cluster-local service DNS (e.g. cross-cluster or multi-network topologies), set `discovery-uri` on the coordinator to the reachable address:
```
juju config trino-k8s discovery-uri=https://trino-coordinator.example.com
```

A coordinator application runs a single unit: only that unit authenticates clients, and the charm confirms users to [Trino Gateway](#trino-gateway-relation) based on that unit. Scale the worker application to add capacity.

## HTTPS
The Trino Charm is configured to secure communications via a load balancer or proxy server that
terminates TLS. The ingress provider accepts TLS connections from clients and forwards plain HTTP
to the Trino coordinator on port 8080. Client tools access Trino through the URL exposed by the
ingress provider.

Trino is configured with `http-server.process-forwarded=true` so that it reads the
`X-Forwarded-Proto` and `X-Forwarded-Host` headers injected by the ingress provider and behaves
as though the connection is HTTPS (correct OAuth2 redirects, cookie flags, etc.).

![trino-communication](trino-tls.svg)

### Ingress
The Trino operator exposes its HTTP port using a charm that provides the `ingress`
charm-relation-interface. Two supported options are:

- [traefik-k8s](https://charmhub.io/traefik-k8s) (requires `routing_mode=subdomain`)
- [gateway-api-integrator](https://charmhub.io/gateway-api-integrator) (host-based routing by default)

Both charms handle TLS termination via their own `certificates` relation (e.g. related to
`self-signed-certificates` for development or a production CA charm). No TLS configuration is
required on the Trino charm itself.

To deploy with traefik-k8s:

```
# Deploy traefik with subdomain-based routing so each app gets its own hostname
juju deploy traefik-k8s --config routing_mode=subdomain --config external_hostname=example.com
juju deploy self-signed-certificates
juju integrate traefik-k8s self-signed-certificates

# Relate Trino to traefik
juju integrate trino-k8s:ingress traefik-k8s:ingress
```

To deploy with gateway-api-integrator:

```
# Ensure a Gateway API controller is installed in the cluster (e.g. Cilium on Canonical K8s)
juju config gateway-api-integrator gateway-class=cilium
juju deploy gateway-api-integrator --config external-hostname=example.com
juju deploy self-signed-certificates
juju integrate gateway-api-integrator self-signed-certificates

# Relate Trino to the gateway
juju integrate trino-k8s:ingress gateway-api-integrator:gateway
```

Once related, the ingress provider advertises the external URL to the Trino charm. The charm
publishes this URL (as `host:port`) to any connected `trino-catalog` relation consumers so they
can reach Trino externally.

> **Note:** Only host-based (subdomain) routing is supported. Path-based routing (where the
> ingress URL contains a path prefix such as `/model-app`) is not supported and will be logged
> as a warning.

## Trino catalogs
Catalogs that require user or service account credentials use Juju secrets.

### Juju secrets
Juju secrets are used to manage connector credentials. The format of these differ by connector type. Note: the same secret can be shared by multiple trino catalogs.

For PostgreSQL, MySQL or Redshift (`postgresql-user-creds.yaml`, `mysql-user-creds.yaml` or `redshift-user-creds.yaml`):
```
rw: 
  user: trino
  password: "pwd1" 
  suffix: _developer
  params: ssl=true&sslmode=require&sslrootcert={SSL_PATH}&sslrootcertpassword={SSL_PWD}&targetServerType=primary
ro:
  user: trino_ro
  password: "pwd2"
  params: ssl=true&sslmode=require&sslrootcert={SSL_PATH}&sslrootcertpassword={SSL_PWD}&targetServerType=preferSecondary
```

Each replica can declare its own `params` to override the backend-level `params` for that catalog file. This is the recommended pattern for controlling JDBC routing per replica where the rw replica targets the primary and the ro replica routes to secondaries. The backend-level `params` is used as a fallback for replicas that do not set their own.

If `params` is omitted from a replica, the backend's `params` applies to that replica unchanged.

For PostgreSQL certificates (`certificates.yaml`):
```
postgresql-cert: |
  -----BEGIN CERTIFICATE-----
  YOUR CERTIFICATE CONTENT
  -----END CERTIFICATE-----
```

For BigQuery (`bigquery-service-accounts.yaml`):
```
<your-project-id>: |
    {
      "type": "service_account",
      "project_id": "example-project",
      "private_key_id": "key123",
      "private_key": "-----BEGIN PRIVATE KEY-----\YOUR PRIVATE KEY\n-----END PRIVATE KEY-----",
      "client_email": "test-380@example-project.iam.gserviceaccount.com",
      "client_id": "12345",
      "auth_uri": "https://accounts.google.com/o/oauth2/auth",
      "token_uri": "https://oauth2.googleapis.com/token",
      "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
      "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/test-380.project.iam.gserviceaccount.com",
      "universe_domain": "googleapis.com"
    }
```
For Google sheets (`gsheets-service-accounts.yaml`):
```
<catalog-name>: |
    {
      "type": "service_account",
      "project_id": "example-project",
      "private_key_id": "key123",
      "private_key": "-----BEGIN PRIVATE KEY-----\YOUR PRIVATE KEY\n-----END PRIVATE KEY-----",
      "client_email": "test-380@example-project.iam.gserviceaccount.com",
      "client_id": "12345",
      "auth_uri": "https://accounts.google.com/o/oauth2/auth",
      "token_uri": "https://oauth2.googleapis.com/token",
      "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
      "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/test-380.project.iam.gserviceaccount.com",
      "universe_domain": "googleapis.com"
    }
```
These secrets can be created by running the following:
```
juju add-secret postgresql-credentials replicas#file=postgresql-user-creds.yaml cert#file=certificates.yaml
juju add-secret mysql-credentials replicas#file=mysql-user-creds.yaml
juju add-secret redshift-credentials replicas#file=redshift-user-creds.yaml
juju add-secret bigquery-service-accounts service-accounts#file=bigquery-service-accounts.yaml
juju add-secret gsheets-service-accounts service-accounts#file=gsheets-service-accounts.yaml
```
And access granted to trino coordinator and worker with the following:
```
juju grant-secret <secret-id> trino-k8s
juju grant-secret <secret-id> trino-k8s-worker
```

### The config file
To add or remove catalogs the configuration parameter `catalog-config` should be updated.
The below is an example of the `catalog_config.yaml`. It lists the catalogs to add, and points to a juju secret in which the credentials are stored. Any commonality is included as part of the `backend` these configuration properties will be applied to all catalogs with the same backend.
```
catalogs:
  example: 
    backend: dwh
    database: example  
    secret-id: crt7gpnmp25c760ji150
  mysql_example: 
    backend: mysql
    secret-id: crt7gpnmp25c760ji150
  redshift_example: 
    backend: redshift
    secret-id: crt7gpnmp25c760ji150
  ge_bigquery:
    backend: bigquery
    project: <project-id>
    secret-id: crt7d1vmp25c760ji14g
  gsheet-1:
    backend: gsheets
    metasheet-id: 1Es4HhWALUQjoa-bQh4a8B5HROz7dpGMfq_HbfoaW5LM
    secret-id: csp2ccvmp25c77vadfcg
  metastore_example:
    backend: hive_metastore
backends: 
  dwh:
    connector: postgresql
    url: jdbc:postgresql://<database-host>:5432
    params: ssl=true&sslmode=require&sslrootcert={SSL_PATH}&sslrootcertpassword={SSL_PWD}
    config: |
      case-insensitive-name-matching=true
      decimal-mapping=allow_overflow
      decimal-rounding-mode=HALF_UP
  mysql:
    connector: mysql
    url: jdbc:mysql://<database-host>:3306
    params: sslMode=REQUIRED
    config: |
      case-insensitive-name-matching=true
      decimal-mapping=allow_overflow
      decimal-rounding-mode=HALF_UP
  redshift:
    connector: redshift
    url: jdbc:redshift://<database-host>:5439/<database-name>
    params: SSL=TRUE
    config: |
      case-insensitive-name-matching=true
  bigquery:
    connector: bigquery
    config: |
      bigquery.case-insensitive-name-matching=true
  gsheets:
    connector: gsheets
  hive_metastore:
    connector: hive
    url: thrift://<hive-metastore-host>:9083
```

Note: the allowed fields change significantly by connector, see the Trino documentation on this [here](https://trino.io/docs/current/connector.html).

The charm replaces `{SSL_PATH}` with the truststore path and `{SSL_PWD}` with `${ENV:JAVA_TRUSTSTORE_PWD}`, a reference that Trino resolves to the truststore password.

The catalog-config can be applied with the following:

```
juju config trino-k8s catalog-config=@catalog_config.yaml
```

The charm owns the catalog files it renders from this configuration. Catalog properties are
written to `/usr/lib/trino/etc/catalog/` and connector credential files, such as BigQuery and
Google Sheets service accounts, to `/usr/lib/trino/etc/credentials/`. Both directories are
managed by the charm: files that are no longer described by `catalog-config` are removed, and
manual edits are reverted on the next configuration change. Trino is restarted only when the
rendered catalog content or a catalog password actually changes.

Catalog files hold no passwords. Every catalog's `password` is written as
`${ENV:CATALOG_PASS_<NAME>}`, which Trino resolves from the service environment that the charm
sets. `<NAME>` is the catalog name in upper case, with `_` doubled and any other character that is
not a letter or digit written as `_` and its hex code: the password of `postgresql-1_developer` is in `CATALOG_PASS_POSTGRESQL_2D1__DEVELOPER`. Anything
written literally into a backend's `params` or `config` is stored as written, so keep secrets out
of both (see [Catalog management mode](#catalog-management-mode)).

### Prometheus catalogs

The read-only [Prometheus connector](https://trino.io/docs/479/connector/prometheus.html)
queries an existing Prometheus 2.15.1 or later instance. It needs no Prometheus relation, and the
endpoint must be reachable from the coordinator and every worker.

Merge an entry like this into your existing `catalog-config`:

```yaml
catalogs:
  metrics:
    backend: monitoring
backends:
  monitoring:
    connector: prometheus
    url: http://prometheus.example.com:9090
    config: |
      prometheus.query.chunk.size.duration=10m
      prometheus.max.query.range.duration=1h
```

- **Endpoint and tuning:** use an HTTP(S) URL. Optional connector properties go in `config`;
  omitted ones keep the Trino defaults, and the durations above are examples, not defaults. The
  maximum range must be at least the chunk size, and queries should use timestamp predicates.
- **Authentication (optional):** put either `user` and `password`, or `bearer-token`, in a Juju
  secret, never both. These are direct fields, not the SQL connectors' `replicas` YAML, and must be
  nonempty single-line strings. Set the secret's ID as `secret-id` under `catalogs.metrics` and
  grant it to every Trino application with `juju grant-secret <secret-id> <application>`.
- **Credential storage:** the basic authentication user is rendered in the managed properties
  file and its password is read from the Trino service environment; bearer tokens are rendered in
  `/usr/lib/trino/etc/credentials/metrics.token`. Keep credentials out of `catalog-config`,
  including `prometheus.http.additional-headers`, and use HTTPS for authenticated remote endpoints.
- **Private CA (optional):** add a `tls-ca` field with the PEM certificate to the same secret. A
  secret containing only `tls-ca` works for HTTPS without authentication. `tls-ca` requires an
  `https` URL and is rejected with `http`. The certificate is installed in the JVM default
  truststore, which is shared across the workload; TLS verification stays enabled.
- **Apply:** `juju config <coordinator-app> catalog-config=@catalog_config.yaml`.
- **Validation:** invalid settings, authentication fields or certificates block the unit with a
  message and keep the last working catalog files and Pebble plan. Endpoint reachability and
  whether the server accepts the credentials are not checked.
- **Updates:** later property changes and secret revisions are applied automatically and restart
  Trino when the rendered catalog changes, which can briefly interrupt queries. Removing the
  catalog, or switching away from bearer authentication, removes the obsolete token file.

### OpenSearch catalogs

The read-only [OpenSearch connector](https://trino.io/docs/479/connector/opensearch.html)
queries an existing OpenSearch 1.1.0 or later cluster. It needs no OpenSearch relation (the
`opensearch` relation only serves Ranger audit), and every data node must be reachable from the
coordinator and every worker.

Merge an entry like this into your existing `catalog-config`:

```yaml
catalogs:
  logs:
    backend: search
    secret-id: <secret-id>
backends:
  search:
    connector: opensearch
    url: https://opensearch.example.com:9200
    config: |
      opensearch.request-timeout=30s
      opensearch.scroll-size=500
```

- **Endpoint and tuning:** use an HTTP(S) URL with a host and port, and no path. The charm sets
  the host, port and TLS properties from it. Optional connector properties go in `config`; omitted
  ones keep the Trino defaults, and the values above are examples, not defaults. Every duration
  must be at least 1ms.
- **Authentication (optional):** put `user` and `password` in a Juju secret, set its ID as
  `secret-id` under the catalog and grant it to every Trino application with
  `juju grant-secret <secret-id> <application>`. The user is rendered in the managed properties
  file and the password is read from the Trino service environment. Keep credentials out of
  `catalog-config`, including `config`, and use HTTPS.
- **Private CA (optional):** add a `tls-ca` field with the PEM certificate to the same secret. A
  secret containing only `tls-ca` works for HTTPS without authentication. `tls-ca` requires an
  `https` URL and is rejected with `http`. The certificate is installed in the JVM default
  truststore, which is shared across the workload, so a CA added for one catalog is trusted by all
  of them; certificate verification stays enabled.
- **Node addresses:** Trino discovers the data nodes and queries them at the addresses they
  publish, so the certificates must cover the URL host and those addresses (use the DNS name, not
  a pod IP). If the addresses are unreachable, set `opensearch.ignore-publish-address=true`; if
  the certificates do not cover them, set `opensearch.tls.verify-hostnames=false`.
- **Permissions and functions:** observed with OpenSearch 2.19, a restricted user needs
  `cluster:monitor/nodes/info` and, on its indices, `read`, `indices:admin/get`,
  `indices:admin/mappings/get` and `indices:admin/shards/search_shards`; `SHOW TABLES` also needs
  `indices:monitor/settings/get` on all indices. The charm's access rules currently deny table
  functions such as `raw_query`.
- **Apply:** `juju config <coordinator-app> catalog-config=@catalog_config.yaml`.
- **Validation:** invalid settings, credentials or certificates block the unit with a message and
  keep the last working catalog files and Pebble plan.
- **Updates:** property changes and secret revisions are applied automatically and restart Trino
  when the rendered catalog changes, which can briefly interrupt queries.

### Catalog management mode

The `catalog-management` option sets Trino's `catalog.management`. The default, `static`, loads
catalogs from their files when Trino starts; Trino does not start if a catalog fails to load, so a
broken `catalog-config` entry stops the node rather than only that catalog. `dynamic` also lets
catalogs be created and dropped at runtime, which the PostgreSQL relation requires:

```bash
juju config trino-k8s catalog-management=dynamic
```

Changing the mode restarts Trino. Set it on the coordinator: workers follow the coordinator's
mode and ignore their own. Workers on a revision without this option always run dynamic, so
refresh worker applications before their coordinator. With the `postgresql` relation in place
and `catalog-management=static`, the relation's catalogs are removed and the unit is blocked with
`postgresql relation requires catalog-management=dynamic` until the mode is set to `dynamic` or the
relation is removed.

### Resource group manager

Trino's built-in file-based resource group manager can be enabled with the
`resource-groups-config` charm config. The value must be JSON matching the
resource group manager format documented [here](https://trino.io/docs/current/admin/resource-groups.html).

Example `resource_groups.json`:

```json
{
  "rootGroups": [
    {
      "name": "global",
      "softMemoryLimit": "80%",
      "maxQueued": 1000,
      "hardConcurrencyLimit": 100,
      "subGroups": [
        {
          "name": "interactive",
          "softMemoryLimit": "50%",
          "hardConcurrencyLimit": 50,
          "maxQueued": 500
        },
        {
          "name": "pipeline",
          "softMemoryLimit": "30%",
          "hardConcurrencyLimit": 20,
          "maxQueued": 100
        }
      ]
    }
  ],
  "selectors": [
    {
      "user": ".*",
      "group": "global.interactive"
    },
    {
      "clientTags": ["etl"],
      "group": "global.pipeline"
    }
  ]
}
```

Apply it with:

```bash
juju config trino-k8s resource-groups-config=@resource_groups.json
```

### Session property manager

Trino's built-in file-based session property manager can be enabled with the
`session-property-manager-config` charm config. The value must be a JSON array
of match rules, following the Trino documentation [here](https://trino.io/docs/current/admin/session-property-managers.html).

Example `session_property_manager.json`:

```json
[
  {
    "group": "global.*",
    "sessionProperties": {
      "query_max_execution_time": "8h"
    }
  },
  {
    "group": "global.pipeline.*",
    "clientTags": ["etl"],
    "sessionProperties": {
      "scale_writers": "true",
      "hive.insert_existing_partitions_behavior": "overwrite"
    }
  }
]
```

Apply it with:

```bash
juju config trino-k8s session-property-manager-config=@session_property_manager.json
```

### Additional information for Google sheets connector
For the google sheets connector it is worth noting that the sheet that is connected to Trino is not the sheet with the data, but rather a metadata sheet following [this format](https://docs.google.com/spreadsheets/d/1Es4HhWALUQjoa-bQh4a8B5HROz7dpGMfq_HbfoaW5LM/edit?gid=0#gid=0). This sheet serves the purpose of mapping other google sheets by id to Trino tables.

In order to add this connector, follow the documentation [here](https://trino.io/docs/current/connector/googlesheets.html) for setting up a Google service account and providing access to that service account to the metasheet and also any listed data sheets.

### Additional information for Hive connector
The Hive connector is currently intended to enable virtual views (i.e. `CREATE VIEW`) with the use of Hive Metastore. Intended use case for now is for a co-located Hive Metastore deployment to be used where only a URL is needed. Since the only data stored on Hive Metastore is encrypted view definitions, authentication is not necessary for the moment and no credentials are needed.

### Charm relation
The `trino-catalog` relation allows external applications to discover and connect to Trino catalogs programmatically. When a relation is established, Trino automatically creates a per-relation user and shares credentials via a Juju secret granted to the requirer. The server URL and available catalogs are shared via the relation databag.

```bash
# Deploy a requirer application and create the relation
juju deploy <requirer-app>
juju relate trino-k8s <requirer-app>
```

No manual secret granting is required. Each requirer gets a unique username in the format `app-<requirer-app-name>-<relation-id>` with an auto-generated password. This works across both same-model and cross-model relations.

New and removed relation users take effect within a few seconds (Trino reloads `password.db` every 5 seconds), without restarting Trino.

## User management
By default, password authentication is enabled for Charmed Trino. Trino can use
OAuth and password authentication at the same time. We recommend passwords for
application users that do not support OAuth and OAuth for interactive users.

### OAuth and OpenID Connect

The charm receives OIDC provider details and client credentials through the
standard `oauth` relation. It can relate directly to Hydra in the Canonical
Identity Platform or to `oauth-external-idp-integrator` for another OIDC
provider.

```bash
# Canonical Identity Platform
juju integrate trino-k8s:oauth hydra:oauth

# Or an external OIDC provider
juju deploy oauth-external-idp-integrator --config /path/to/idp-config.yaml
juju integrate trino-k8s:oauth oauth-external-idp-integrator:oauth
```

The provider automatically registers
`https://<trino-ingress-host>/oauth2/callback` as the callback and supplies the
client credentials. The ingress relation must publish an HTTPS URL before OAuth
can be enabled; relate the ingress provider to a certificates provider when
necessary. Removing the `oauth` relation disables OAuth while leaving password
authentication enabled.

The charm configures Trino with the authorization, token, user-info, and JWKS
endpoints published by the provider and disables OIDC discovery, so Trino does
not depend on the provider metadata document at startup.

The charm requests the `openid`, `profile`, and `email` scopes and uses the
`email` claim as the Trino principal. Use `oauth-user-mapping` to transform that
principal into a Trino username when required.

### User/password
Additionally user/password authentication can be enabled via a Juju secret.

```
# Create the secret and grant access to Trino.
juju add-secret trino-user-management users#file=/path/to/user-secrets.yaml
juju grant-secret trino-user-management trino-k8s
juju grant-secret trino-user-management trino-k8s-worker

# Get the secret id and pass this to the charm via the config.
juju show-secret trino-user-management
juju config trino-k8s user-secret-id=<juju-secret-id>
```

Where the `user-secrets.yaml` has the below format:
```
<user>:<password>
<another-user>:<another-password>
```

Credential changes for any user (added, removed or rotated) take effect within a few seconds of the charm's next hook, without restarting Trino. The charm writes the bcrypt hashes to `password.db`, and Trino reloads the file every 5 seconds. A removed or rotated password keeps working until Trino reloads the file.

Notes:
- The `gw-` username prefix is reserved for [Trino Gateway](#trino-gateway-relation) users. Do not create users with this prefix in `user-secret-id`: a configured user with the same name as a Gateway user is kept, whichever was created first, and the Gateway user is refused and removed from Trino.
- Users whose name is invalid (empty, or containing a colon, whitespace or a control character) or whose password is longer than 72 bytes (bcrypt limit) are not written. The charm is `blocked` and lists them, and every other user still works.

## Trino Gateway relation
The `trino-gateway-integration` relation lets [Trino Gateway](https://github.com/canonical/trino-gateway-k8s-operator) request the users it needs to authenticate against this Trino. The relation is optional, and Trino can be related to several Gateways.

```bash
juju integrate trino-k8s:trino-gateway-integration trino-gateway-k8s:trino-gateway-integration
```

The Gateway requests users and grants each user's credentials as a Juju secret. Trino:
- writes each requested user to `password.db`;
- confirms the users it wrote and refuses, with a reason, the ones it cannot register;
- publishes its URL to the Gateway, the same one it publishes on `trino-catalog`. The two always match, including while the `user-secret-id` secret cannot be read.

Trino keeps no record of who owns a username; every hook recomputes the outcome from the current configuration and relation data. A request is refused when:
- the name already belongs to a `user-secret-id`, default or `trino-catalog` user ("username already exists on this Trino");
- the same name is requested by more than one Gateway ("username requested by more than one Trino Gateway"), in which case it is refused on all of them;
- the name is empty or contains a colon, whitespace or a control character ("invalid username");
- the password is longer than 72 bytes ("password longer than 72 bytes").

A user whose secret cannot be read yet is neither confirmed nor refused until a later hook can read it.

Gateway users are subject to the same access control rules and Ranger policies as any other user.

Trino confirms a user only after it has had time to reload `password.db`, so a confirmed user can log in immediately; the charm waits a few seconds after a change before confirming. Changes on the Gateway are applied on the next hook.

Only coordinator (or `all`) applications can be related. A relation to a worker application is not supported: the worker is `blocked` and publishes nothing.

The `list-system-users` action reports the Gateway users in `gateway-users` when run on a coordinator (or `all`) unit. On a worker it is always `(none)`.

## Policy
### Ranger
Ranger acts as a fine-grained authorization manager for the Trino charm. It is an optional relation in order to provide access control on the data connected to Trino.

```
# deploy ranger-k8s charm
juju deploy ranger-k8s --channel beta

# deploy ranger charm metadata database
juju deploy postgresql-k8s

# relate ranger charm and postgresql charm
juju relate ranger-k8s postgresql-k8s

# relate trino-k8s ranger-k8s
juju relate trino-k8s ranger-k8s
```
By default Trino has an allow all access control policy. If you're using an alternative to Trino's built-in ACLs (ie Ranger) then you can configure the default Trino policy to default to `none`. This will deny all access in the case that Ranger is unavailable.

## Trino CLI

Trino provides an interactive shell for running queries. The full installation and user guide can be found [here](https://trino.io/docs/current/client/cli.html).

Depending on how the authentication is set up, the CLI can be run as follows:

```
# username and password authentication
./trino --server https://trino.example.com --user=exampleusername --password

# or SSO authentication
./trino --server https://trino.example.com --user=exampleusername --external-authentication
```

## Charmed OpenSearch relation
[Charmed OpenSearch](https://charmhub.io/opensearch) should be integrated with the Charmed Trino to enable auditing functionality for data access. 
Pre-requisites:
- A Charmed Ranger relation has been implemented
- Charmed OpenSearch is deployed and scaled to at least 2 units.
- The `opensearch_client` endpoint is offered and can be consumed by Charmed Trino.
- Charmed Ranger is related to Charmed OpenSearch

Instructions on implementing the above pre-requisites can be found [here](https://github.com/canonical/ranger-k8s-operator/blob/main/README.md). With additional details on the OpenSearch setup process can be found [here](https://charmhub.io/opensearch/docs/t-overview).

Consume opensearch offer:
```
juju consume lxd-controller:admin/opensearch.opensearch
```

Finally, relate the applications:
```
juju relate trino-k8s opensearch
```

When Ranger fails to deliver an audit event, it logs the full event (user, client IP and query
text) at `WARN` through the `org.apache.ranger.audit.provider.BaseAuditHandler` logger. To keep
this personal data out of Trino's logs, the charm sets that logger to `error` by default. Failed
deliveries still log an `ERROR` line ("Error sending message to ElasticSearch") without the event
contents. You can change the level of any logger except `io.trino`, which only `log-level`
controls, with `log-level-overrides`. Setting `BaseAuditHandler` below `error` turns the event
dumps back on:
```
juju config trino-k8s log-level-overrides="org.apache.ranger.audit.provider.BaseAuditHandler=warn"
```

## Egress proxy

Trino's outbound connections are configured from the **Juju model** proxy settings:
`juju-http-proxy`, `juju-https-proxy` and `juju-no-proxy`. The `additional-jvm-options` charm
config can override the resulting JVM options per property, see
[Overriding the JVM options](#overriding-the-jvm-options).

```bash
juju model-config juju-https-proxy=http://proxy.example.com:3128
juju model-config juju-http-proxy=http://proxy.example.com:3128
juju model-config juju-no-proxy=localhost,127.0.0.1,.svc.cluster.local
```

> **Note:** the `web-proxy` charm config option has been removed. Any value previously set is
> discarded on refresh. Move the setting to the model configuration shown above, adding the
> `http://` or `https://` scheme that `web-proxy` did not require.

### Accepted proxy URLs

A proxy URL must be a bare authority carrying an explicit scheme, for example
`http://proxy.example.com:3128`. The following are rejected and put the unit into `blocked`:

| Rejected value                                | Reason                                          |
| --------------------------------------------- | ----------------------------------------------- |
| `proxy.example.com:3128`                      | No scheme; `http://` or `https://` is required. |
| `socks5://proxy.example.com:1080`             | Only HTTP `CONNECT` proxies are supported.      |
| `http://proxy.example.com:3128/pac`           | A path, query or fragment is not supported.     |
| `http://user:password@proxy.example.com:3128` | Authenticated proxies are not supported.        |

The blocked status message names the offending model setting and never contains credential
values.

If the port is omitted it is derived from the **proxy URL's own scheme**: `http://` yields `80`
and `https://` yields `443`. This is the scheme of the proxy itself, not of the destination, so
`juju-https-proxy=http://proxy.example.com` means a plaintext proxy on port `80` that is used
to reach HTTPS destinations.

IPv6 proxy hosts are supported, for example `http://[::1]:3128`.

### What the settings control

The model settings are translated into JVM proxy system properties in `jvm.config` on **every**
unit, coordinator and worker alike, since workers open their own connections to data sources:

| Model setting      | Resulting JVM options                                                      |
| ------------------ | -------------------------------------------------------------------------- |
| `juju-http-proxy`  | `-Dhttp.proxyHost`, `-Dhttp.proxyPort`                                     |
| `juju-https-proxy` | `-Dhttps.proxyHost`, `-Dhttps.proxyPort`                                   |
| `juju-no-proxy`    | `-Dhttp.nonProxyHosts` (entries converted as below, then pipe-separated)   |

`-Dhttp.nonProxyHosts` accepts literal hosts and leading/trailing `*` wildcards only, so
`juju-no-proxy` entries are converted:

- IPv4 CIDRs become wildcards: an octet-aligned range becomes a single wildcard
  (`10.0.0.0/8` becomes `10.*`), a non-aligned range is expanded exactly into several entries
  (`172.16.0.0/12` becomes `172.16.*` to `172.31.*`) and a `/32` becomes the literal IP.
- `0.0.0.0/0` is ignored with a warning in the unit log. Use `*` to bypass the proxy for all
  destinations.
- IPv6 CIDRs and invalid CIDRs are dropped with a warning in the unit log.
- Bare IPv6 addresses are wrapped in brackets in compressed form (`::1` becomes `[::1]`,
  `fd00:0::1` becomes `[fd00::1]`).
- Bare IPv6 exclusions are matched literally, so IPv6 addresses in application URLs must use the
  same compressed form.
- Entries with a leading dot match the domain and its subdomains (`.example.com` becomes
  `example.com` and `*.example.com`).
- Other entries are passed through unchanged.

Matching is done on the host as written in the URL, without DNS resolution: a hostname that
resolves into a listed CIDR range is still proxied.

Nothing is added to `juju-no-proxy` implicitly. If you set a proxy but leave `juju-no-proxy`
unset, in-cluster traffic such as worker-to-coordinator communication is routed through the
proxy. List `localhost`, `127.0.0.1` and your cluster-internal domains to avoid this.

When the `oauth` relation is present, the coordinator also proxies its JWKS fetches. Trino's
internal HTTP client does not use the JVM properties above, so it is configured separately from
the same model settings, preferring `juju-https-proxy` and falling back to `juju-http-proxy`.
If the selected URL uses `https://`, the connection to the proxy itself is made over TLS.

### Overriding the JVM options

`additional-jvm-options` takes precedence over the model-derived JVM options, one property at a
time:

```bash
juju config trino-k8s additional-jvm-options="-Dhttps.proxyHost=other-proxy -Dhttps.proxyPort=8080"
```

This affects `jvm.config` only; the OAuth JWKS proxy always follows the model configuration.
Supplying a `proxyHost` without its matching `proxyPort`, or the reverse, puts the unit into
`blocked`.

### Applying changes

Model configuration changes do not fire `config-changed`. The charm picks up new proxy settings
on the next `update-status`, so allow up to one update-status interval for a change to take
effect. Proxy settings are part of the workload environment, so applying them restarts Trino.

## Observability

The Trino charm can be related to the
[Canonical Observability Stack](https://charmhub.io/topics/canonical-observability-stack)
in order to collect logs and telemetry.
To deploy cos-lite and expose its endpoints as offers, follow these steps:

```bash
# Deploy the cos-lite bundle:
juju add-model cos
juju deploy cos-lite --trust
```

```bash
# Expose the cos integration endpoints:
juju offer prometheus:metrics-endpoint
juju offer loki:logging
juju offer grafana:grafana-dashboard

# Relate trino to the cos-lite apps:
juju relate trino-k8s admin/cos.grafana
juju relate trino-k8s admin/cos.loki
juju relate trino-k8s admin/cos.prometheus
```

```bash
# Access grafana with username "admin" and password:
juju run grafana/0 -m cos get-admin-password --wait 1m
# Grafana is listening on port 3000 of the app ip address.
# Dashboard can be accessed under "Trino Server Metrics", make sure to select the juju model which contains your Trino charm.
```

## PostgreSQL Integration

This guide describes how to connect Trino to [PostgreSQL](https://charmhub.io/postgresql-k8s), enabling users to query PostgreSQL databases through Trino catalogs. The integration uses the `postgresql_client` relation interface, which automatically creates and maintains Trino catalogs backed by PostgreSQL. 

This integration depends on the PostgreSQL charm feature that allows to discover existing databases through prefix matching. The feature is available only on the `16/edge` track as of the writing of this doc.

On Trino's side, [dynamic catalog management](https://trino.io/docs/current/admin/properties-catalog.html) has been enabled to be able to execute CREATE/DROP CATALOG statements that update Trino's catalog list without having to restart the service. 

### Deploy the charms

```bash
juju deploy trino-k8s trino-coordinator --config charm-function=coordinator --trust
juju deploy trino-k8s trino-worker --config charm-function=worker --trust
juju relate trino-coordinator:trino-coordinator trino-worker:trino-worker

juju deploy postgresql-k8s --channel=16/edge --trust
```

### Create the database

The PostgreSQL relation uses prefix matching (`database_prefix: testdb*`) to discover databases. The database must be created beforehand, the simplest way is via `data-integrator`:

```bash
juju deploy data-integrator --channel=latest/edge --config database-name=testdb
juju relate postgresql-k8s data-integrator
```

### Configure the PostgreSQL catalog

Set the `postgresql-catalog-config` on the Trino coordinator. Each top-level key must match the name of a related PostgreSQL app:

```bash
juju config trino-coordinator postgresql-catalog-config="
postgresql-k8s:
  database_prefix: testdb*
  ro_catalog_name: mydb_ro
"
```

#### Config fields

| Field | Required | Description |
|-------|----------|-------------|
| `database_prefix` | Yes | Must end with `*`. Used for prefix matching against existing PG databases. |
| `ro_catalog_name` | Yes | Name of the read-only Trino catalog. Routes queries to replicas via `targetServerType=preferSecondary`. |
| `rw_catalog_name` | No | Name of an optional read-write catalog. Routes queries to the primary via `targetServerType=primary`. |
| `config` | No | Extra key=value lines added to the catalog properties (e.g., `case-insensitive-name-matching=true`). |

#### Example with all options

```bash
juju config trino-coordinator postgresql-catalog-config="
postgresql-k8s:
  database_prefix: testdb*
  ro_catalog_name: testcatalog
  rw_catalog_name: testcatalog_developer
  config: |
    case-insensitive-name-matching=true
    decimal-mapping=allow_overflow
"
```

### Establish the relation

The relation's catalogs are created at runtime, which needs dynamic catalog management (see
[Catalog management mode](#catalog-management-mode)):

```bash
juju config trino-coordinator catalog-management=dynamic
juju relate trino-coordinator postgresql-k8s
```

After the relation is established and PostgreSQL responds with credentials and endpoints, Trino will automatically create the configured catalogs.

### Verify the integration

Check that the catalogs appear in Trino by running `SHOW CATALOGS`.

You can also inspect the catalog properties file:

```bash
juju ssh --container trino trino-coordinator/0 \
  cat /usr/lib/trino/etc/catalog/mydb_ro.properties
```

### Coexistence with static catalogs

The `postgresql-catalog-config` (SQL-managed catalogs via relations) and `catalog-config` (static `.properties` catalogs) coexist. Both types of catalogs appear in `SHOW CATALOGS` and are independently queryable.

Removing a static catalog from `catalog-config` does not affect relation-managed catalogs, and vice versa.

A catalog name can be claimed by only one of the two sources. If both claim the same name, the unit blocks and names the conflicting catalogs until the configuration is corrected.

### Credential rotation

If PostgreSQL rotates credentials, the charm updates the corresponding Pebble environment
variable and restarts Trino once to pick up the new password. The catalog definition itself is
unchanged, so no `CREATE`/`DROP CATALOG` statements are issued for a password-only rotation. No
manual intervention is required.

### Authorization

The charm manages catalogs via Trino's HTTP API on `localhost:8080`. Authentication is bypassed over HTTP (`allow-insecure-over-http=true`), but authorization still applies:

- **Without Ranger**: the file-based ACL (`acl-mode-default=owner`) grants catalog management to the catalog owner. The charm uses the first user from `user-secret-id`, or falls back to the default credentials.
- **With Ranger**: the user must have `CREATE`/`DROP` catalog permissions configured in Ranger policies.

Note: The [file-based ACL documentation](https://trino.io/docs/current/security/file-system-access-control.html) does not provide any information on CREATE/DROP CATALOG permissions and the full scope of the "owner" mode is not properly documented either. This could be due to the dynamic catalog management currently being an experimental feature. However, this [issue](https://github.com/trinodb/trino/issues/22022) provides some details on it. 

### TLS

SSL parameters are auto-deduced from the PostgreSQL provider's TLS data:
- **TLS enabled with CA**: `ssl=true&sslmode=require` with CA cert imported into the Java truststore
- **TLS enabled without CA**: `ssl=true&sslmode=require`
- **TLS disabled**: `ssl=false`

No manual SSL configuration is needed.

### Troubleshooting

1. Verify the relation exists and both apps are active:
   ```bash
   juju status --relations
   ```

2. Check that the `postgresql-catalog-config` key matches the PG app name exactly:
   ```bash
   juju config trino-coordinator postgresql-catalog-config
   ```

3. Check Trino logs for errors:
   ```bash
   juju debug-log --include trino-coordinator
   ```

   Common errors:
   - `Invalid or missing database_prefix`: prefix must end with `*`
   - `Missing ro_catalog_name`: required field
   - `No postgresql-catalog-config entry for <app>`: config key doesn't match app name
   - `Multiple prefix databases returned`: only one database should match the prefix


## Contributing
Please see the [Juju SDK documentation](https://juju.is/docs/sdk) for more information about developing and improving charms and [Contributing](CONTRIBUTING.md) for developer guidance.

## License
The Charmed Trino K8s Operator is free software, distributed under the Apache Software License, version 2.0. See [License](LICENSE) for more details. 
