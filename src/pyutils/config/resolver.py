"""
CredentialResolver: three-tier credential lookup strategy.

Resolution order (first match wins):
  1. Databricks Secrets (dbutils.secrets.get) — preferred in production Databricks
  2. Environment variables
  3. Explicit keyword argument ``explicit_value`` (dev/test only)

Usage:
    resolver = CredentialResolver(
        scope="myapp-prod",     # Databricks secret scope name
        prefix="mssql_",        # e.g. resolves "password" as secret key "mssql_password"
        dbutils=dbutils,        # Databricks-injected global; pass None outside Databricks
    )
    password = resolver.get("password", env_var="MSSQL_PASSWORD")

Security note:
    Never log resolved credential values. This module logs only key names and tiers.
    The ``explicit_value`` path is intentionally last in the public API to discourage
    hard-coding credentials in notebook code.
"""

import logging
import os
from typing import Any, Optional

from pyutils.config.exceptions import CredentialNotFoundError

logger = logging.getLogger(__name__)


class CredentialResolver:
    """
    Resolves credentials from Databricks Secrets, environment variables,
    or explicit values — in that priority order.

    Args:
        scope: Databricks secret scope name. Required for Databricks Secrets tier.
        prefix: Key prefix applied when looking up Databricks secrets.
                e.g. prefix="mssql_" means resolver.get("password") looks for
                secret key "mssql_password".
        dbutils: The Databricks ``dbutils`` object. When None, the resolver
                 attempts to auto-detect it from the IPython kernel globals.
                 Pass ``None`` explicitly in tests to disable auto-detection.
    """

    def __init__(
        self,
        scope: Optional[str] = None,
        prefix: str = "",
        dbutils: Optional[Any] = None,
    ) -> None:
        self._scope = scope
        self._prefix = prefix
        # None sentinel distinguishes "not provided" from "provided as None"
        self._dbutils = dbutils if dbutils is not None else self._try_get_dbutils()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(
        self,
        key: str,
        env_var: Optional[str] = None,
        default: Optional[str] = None,
        explicit_value: Optional[str] = None,
    ) -> str:
        """
        Resolve a credential value for ``key``.

        Args:
            key: Logical credential name (e.g. "password", "host").
            env_var: Override the environment variable name to check.
                     Defaults to ``{PREFIX}{KEY}`` uppercased.
            default: Value returned when no tier resolves successfully.
                     If None and all tiers miss, CredentialNotFoundError is raised.
            explicit_value: Hard-coded value for development/testing only.
                            Takes lowest priority to discourage production use.

        Returns:
            Resolved credential string.

        Raises:
            CredentialNotFoundError: When no tier resolves the key and no default.
        """
        # Tier 1: Databricks Secrets (highest priority in production)
        value = self._from_databricks(key)
        if value is not None:
            return value

        # Tier 2: Environment variables
        value = self._from_env(key, env_var)
        if value is not None:
            return value

        # Tier 3: Explicit value (dev/test override — lowest priority)
        if explicit_value is not None:
            logger.debug("Using explicit value for credential key '%s'", key)
            return explicit_value

        if default is not None:
            logger.debug("Using default value for credential key '%s'", key)
            return default

        effective_env = env_var or f"{self._prefix.upper()}{key.upper()}"
        secret_key = f"{self._prefix}{key}"
        raise CredentialNotFoundError(
            f"Could not resolve credential '{key}'. "
            f"Tried: Databricks secret '{secret_key}' in scope '{self._scope}', "
            f"environment variable '{effective_env}'. "
            "Set the environment variable or pass explicit_value= for local development."
        )

    def get_optional(
        self,
        key: str,
        env_var: Optional[str] = None,
        explicit_value: Optional[str] = None,
    ) -> Optional[str]:
        """Like get(), but returns None instead of raising when not found."""
        try:
            return self.get(key, env_var=env_var, explicit_value=explicit_value)
        except CredentialNotFoundError:
            return None

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _from_databricks(self, key: str) -> Optional[str]:
        """Attempt Tier 1: Databricks Secrets lookup."""
        if not self._scope or self._dbutils is None:
            return None
        secret_key = f"{self._prefix}{key}"
        try:
            value = self._dbutils.secrets.get(scope=self._scope, key=secret_key)
            if value:
                logger.debug(
                    "Resolved '%s' from Databricks secret scope '%s' (key: '%s')",
                    key,
                    self._scope,
                    secret_key,
                )
                return value
        except Exception as exc:
            logger.warning(
                "Failed to fetch Databricks secret '%s' from scope '%s': %s",
                secret_key,
                self._scope,
                exc,
            )
        return None

    def _from_env(self, key: str, env_var: Optional[str]) -> Optional[str]:
        """Attempt Tier 2: environment variable lookup."""
        env_key = env_var or f"{self._prefix.upper()}{key.upper()}"
        value = os.environ.get(env_key)
        if value:
            logger.debug("Resolved '%s' from environment variable '%s'", key, env_key)
            return value
        return None

    @staticmethod
    def _try_get_dbutils() -> Optional[Any]:
        """
        Auto-detect ``dbutils`` from the IPython kernel when running on Databricks.
        Returns None silently in non-Databricks environments.
        """
        try:
            from IPython import get_ipython  # type: ignore[import]

            ip = get_ipython()
            if ip is not None:
                return ip.user_ns.get("dbutils")
        except ImportError:
            pass
        return None
