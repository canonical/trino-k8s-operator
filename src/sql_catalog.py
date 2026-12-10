# Copyright 2023 Canonical Ltd.
# See LICENSE file for licensing details.

"""Trino catalog classes."""

import logging
import textwrap

import yaml

from catalog_manager import CatalogBase, password_env_var, password_reference
from literals import REPLICA_SCHEMA, SQL_BACKEND_SCHEMA
from utils import validate_keys

logger = logging.getLogger(__name__)


def _merge_params(backend_params, entry_params):
    """Add one entry's JDBC params to the backend's.

    If the entry sets a param that the backend also sets, the entry's value
    replaces the backend's. Params that only the entry sets are added at the
    end.

    Args:
        backend_params: the backend-level `params` string (possibly empty).
        entry_params: the entry's `params` from catalog-config (possibly empty).

    Returns:
        The merged `params` string, empty when both inputs yield no pairs.
    """
    merged = {
        pair.split("=", 1)[0]: pair
        for pair in [*backend_params.split("&"), *entry_params.split("&")]
        if pair
    }
    return "&".join(merged.values())


class SqlCatalog(CatalogBase):
    """Class for handling the PostgreSQL, MySQL and Redshift connectors.

    Attrs:
        db_url: Database url for the catalog
    """

    @property
    def db_url(self):
        """Get database URL for the connection."""
        return f"{self.backend['url']}/{self.info.get('database', '')}"

    def _get_credentials(self):
        """Handle PostgreSQL/MySQL/Redshift catalog configuration.

        Returns:
            A tuple of (the database replica configuration, truststore
            certificates keyed by alias).
        """
        validate_keys(self.backend, SQL_BACKEND_SCHEMA)
        secret = self._get_secret_content(self.info["secret-id"])
        replicas = yaml.safe_load(secret["replicas"])
        certs = yaml.safe_load(secret.get("cert", "")) or {}
        return replicas, certs

    def _create_properties(self, replicas):
        """Create the PostgreSQL/MySQL/Redshift connector catalog files.

        If the catalog sets `params` in catalog-config, the charm adds each
        entry's params to the backend's and ignores any `params` in the
        secret. If it does not, an entry's `params` in the secret replace the
        backend's, as before.

        Args:
            replicas: the database replica configuration.

        Returns:
            A tuple of (catalog name to configuration, an empty credentials
            mapping, each catalog's password keyed by its environment
            variable).

        Raises:
            ValueError: when a catalog-config `params` key names no secret
                entry.
        """
        catalogs, env = {}, {}
        catalog_params = self.info.get("params") or {}
        if catalog_params:
            unknown = sorted(set(catalog_params) - set(replicas))
            if unknown:
                raise ValueError(
                    f"catalog {self.name!r}: 'params' key(s) {', '.join(unknown)} "
                    "do not name a replica entry in its secret"
                )
        elif any(replica_info.get("params") for replica_info in replicas.values()):
            logger.warning(
                "catalog %r: 'params' in secret entries is deprecated; "
                "set 'params' in catalog-config instead",
                self.name,
            )

        for entry_name, replica_info in replicas.items():
            validate_keys(replica_info, REPLICA_SCHEMA)
            user_name = replica_info.get("user")
            user_pwd = replica_info.get("password")
            suffix = replica_info.get("suffix", "")

            catalog_name = f"{self.name}{suffix}"
            url = self.db_url
            if catalog_params:
                params = _merge_params(
                    self.backend.get("params") or "", catalog_params.get(entry_name) or ""
                )
            else:
                params = replica_info.get("params") or self.backend.get("params")
            if params:
                url = f"{url}?{params}"

            catalog_content = textwrap.dedent(
                f"""\
                connector.name={self.backend["connector"]}
                connection-url={url}
                connection-user={user_name}
                connection-password={password_reference(catalog_name)}
                """
            )
            catalog_content += self.backend.get("config", "")
            catalogs[catalog_name] = catalog_content
            env[password_env_var(catalog_name)] = user_pwd
        return catalogs, {}, env


class RedshiftCatalog(SqlCatalog):
    """Class for handling the Redshift connector.

    Attrs:
        db_url: Database url for the catalog
    """

    @property
    def db_url(self):
        """Get database URL for the connection."""
        return f"{self.backend['url']}"
