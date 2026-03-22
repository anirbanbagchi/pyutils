"""
Mock dbutils for testing CredentialResolver without a live Databricks cluster.
"""

from unittest.mock import MagicMock


def make_mock_dbutils(secrets: dict) -> MagicMock:
    """
    Create a mock dbutils object that returns values from the ``secrets`` dict.

    Args:
        secrets: Dict mapping secret key names to their values.

    Returns:
        MagicMock that behaves like dbutils.secrets.get().

    Example:
        dbutils = make_mock_dbutils({"mssql_host": "localhost", "mssql_password": "s3cr3t"})
        resolver = CredentialResolver(scope="test", prefix="mssql_", dbutils=dbutils)
    """
    mock_dbutils = MagicMock()

    def _get_secret(scope: str, key: str) -> str:
        if key in secrets:
            return secrets[key]
        raise Exception(f"Secret '{key}' not found in scope '{scope}'")

    mock_dbutils.secrets.get.side_effect = _get_secret
    mock_dbutils.secrets.list.return_value = [MagicMock(key=k) for k in secrets.keys()]
    return mock_dbutils
