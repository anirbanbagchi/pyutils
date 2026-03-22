"""
Unit tests for CredentialResolver.

Tests cover all three resolution tiers:
  1. Databricks Secrets (via mock dbutils)
  2. Environment variables
  3. Explicit values (dev/test override)

And error handling:
  - CredentialNotFoundError when all tiers miss
  - get_optional() returning None instead of raising
"""

import pytest

from pyutils.config.exceptions import CredentialNotFoundError
from pyutils.config.resolver import CredentialResolver
from tests.fixtures.mock_secrets import make_mock_dbutils


class TestCredentialResolverDatabricksSecrets:
    def test_resolves_from_databricks_secrets(self):
        dbutils = make_mock_dbutils({"mssql_password": "db-secret-pass"})
        resolver = CredentialResolver(scope="test-scope", prefix="mssql_", dbutils=dbutils)
        assert resolver.get("password") == "db-secret-pass"

    def test_databricks_takes_priority_over_env(self, monkeypatch):
        monkeypatch.setenv("MSSQL_PASSWORD", "env-pass")
        dbutils = make_mock_dbutils({"mssql_password": "db-secret-pass"})
        resolver = CredentialResolver(scope="test-scope", prefix="mssql_", dbutils=dbutils)
        assert resolver.get("password", env_var="MSSQL_PASSWORD") == "db-secret-pass"

    def test_databricks_takes_priority_over_explicit(self):
        dbutils = make_mock_dbutils({"mssql_password": "db-secret-pass"})
        resolver = CredentialResolver(scope="test-scope", prefix="mssql_", dbutils=dbutils)
        assert resolver.get("password", explicit_value="explicit-pass") == "db-secret-pass"

    def test_falls_back_to_env_when_secret_missing(self, monkeypatch):
        monkeypatch.setenv("MSSQL_PASSWORD", "env-pass")
        dbutils = make_mock_dbutils({})  # no secrets
        resolver = CredentialResolver(scope="test-scope", prefix="mssql_", dbutils=dbutils)
        assert resolver.get("password", env_var="MSSQL_PASSWORD") == "env-pass"

    def test_no_scope_skips_databricks_tier(self, monkeypatch):
        monkeypatch.setenv("MSSQL_PASSWORD", "env-pass")
        resolver = CredentialResolver(scope=None, dbutils=None)
        assert resolver.get("password", env_var="MSSQL_PASSWORD") == "env-pass"


class TestCredentialResolverEnvironmentVariables:
    def test_resolves_from_env(self, monkeypatch):
        monkeypatch.setenv("MY_KEY", "env-value")
        resolver = CredentialResolver(dbutils=None)
        assert resolver.get("key", env_var="MY_KEY") == "env-value"

    def test_auto_constructs_env_var_name_from_prefix_and_key(self, monkeypatch):
        monkeypatch.setenv("MSSQL_PASSWORD", "auto-env-pass")
        resolver = CredentialResolver(prefix="mssql_", dbutils=None)
        assert resolver.get("password") == "auto-env-pass"

    def test_env_takes_priority_over_explicit(self, monkeypatch):
        monkeypatch.setenv("MY_TOKEN", "env-token")
        resolver = CredentialResolver(dbutils=None)
        assert resolver.get("token", env_var="MY_TOKEN", explicit_value="explicit") == "env-token"


class TestCredentialResolverExplicitValue:
    def test_resolves_explicit_value_when_no_other_source(self):
        resolver = CredentialResolver(scope=None, dbutils=None)
        assert resolver.get("key", explicit_value="explicit-val") == "explicit-val"


class TestCredentialResolverDefault:
    def test_returns_default_when_all_tiers_miss(self):
        resolver = CredentialResolver(scope=None, dbutils=None)
        assert resolver.get("missing", default="fallback") == "fallback"

    def test_raises_when_no_default_and_all_tiers_miss(self):
        resolver = CredentialResolver(scope=None, dbutils=None)
        with pytest.raises(CredentialNotFoundError, match="missing_key"):
            resolver.get("missing_key")

    def test_get_optional_returns_none_instead_of_raising(self):
        resolver = CredentialResolver(scope=None, dbutils=None)
        assert resolver.get_optional("nonexistent_key") is None

    def test_get_optional_returns_value_when_found(self, monkeypatch):
        monkeypatch.setenv("FOUND_KEY", "found")
        resolver = CredentialResolver(dbutils=None)
        assert resolver.get_optional("key", env_var="FOUND_KEY") == "found"
