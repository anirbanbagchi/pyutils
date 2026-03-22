"""
Custom exceptions for configuration and credential resolution.
"""


class ConfigError(Exception):
    """Raised when a configuration value is invalid or missing."""


class CredentialNotFoundError(ConfigError):
    """
    Raised when a credential cannot be resolved from any of the three tiers:
    Databricks Secrets, environment variables, or explicit kwargs.
    """
