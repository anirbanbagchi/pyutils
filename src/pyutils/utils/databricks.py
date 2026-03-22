"""
Databricks-specific utility helpers.

These functions are optional and fail gracefully when called outside of
a Databricks environment. They are useful for notebook code that needs
to interact with Databricks Secrets or Spark directly.

None of these functions are required for the connectors themselves —
use CredentialResolver for credential management instead.
"""

import logging
from typing import Any, List, Optional

logger = logging.getLogger(__name__)


def get_dbutils() -> Optional[Any]:
    """
    Retrieve the ``dbutils`` object from the IPython kernel globals.

    Returns:
        The Databricks ``dbutils`` object, or None when not running on Databricks.
        Never raises an exception.

    Example:
        dbutils = get_dbutils()
        if dbutils:
            token = dbutils.secrets.get("my-scope", "api-token")
    """
    try:
        from IPython import get_ipython  # type: ignore[import]

        ip = get_ipython()
        if ip is not None and "dbutils" in ip.user_ns:
            return ip.user_ns["dbutils"]
    except Exception:
        pass
    return None


def get_secret(scope: str, key: str, dbutils: Optional[Any] = None) -> str:
    """
    Retrieve a secret value from a Databricks Secret scope.

    Args:
        scope: Databricks secret scope name.
        key: Secret key within the scope.
        dbutils: Optional dbutils object. Auto-detected if not provided.

    Returns:
        Secret value as a string.

    Raises:
        RuntimeError: If not running on Databricks and dbutils is unavailable.

    Example:
        token = get_secret("my-app-scope", "github-pat")
    """
    _dbutils = dbutils or get_dbutils()
    if _dbutils is None:
        raise RuntimeError(
            "dbutils is not available. Are you running on Databricks? "
            "Pass dbutils explicitly if running in a Databricks Jobs context."
        )
    return _dbutils.secrets.get(scope=scope, key=key)


def list_secrets(scope: str, dbutils: Optional[Any] = None) -> List[str]:
    """
    List the secret key names in a Databricks secret scope.

    Note: Databricks API never returns secret values from this call — only key names.

    Args:
        scope: Databricks secret scope name.
        dbutils: Optional dbutils object. Auto-detected if not provided.

    Returns:
        List of secret key name strings. Empty list if dbutils is unavailable.

    Example:
        keys = list_secrets("my-app-scope")
        print(keys)  # ["mssql_host", "mssql_password", ...]
    """
    _dbutils = dbutils or get_dbutils()
    if _dbutils is None:
        logger.warning("dbutils not available; returning empty secret list.")
        return []
    return [s.key for s in _dbutils.secrets.list(scope=scope)]


def get_spark() -> Optional[Any]:
    """
    Retrieve the active SparkSession.

    Resolution order:
      1. IPython kernel globals (Databricks notebooks / interactive sessions)
      2. ``SparkSession.getActiveSession()`` (Databricks Jobs, standalone PySpark)

    Returns:
        SparkSession or None if not available.

    Example:
        spark = get_spark()
        if spark:
            df = spark.read.table("my_catalog.my_schema.my_table")
    """
    # 1. Try notebook globals (Databricks interactive)
    try:
        from IPython import get_ipython  # type: ignore[import]

        ip = get_ipython()
        if ip is not None and "spark" in ip.user_ns:
            return ip.user_ns["spark"]
    except Exception:
        pass

    # 2. Try SparkSession.getActiveSession() (Spark 3+, Databricks Jobs, unit tests)
    try:
        from pyspark.sql import SparkSession  # type: ignore[import]

        session = SparkSession.getActiveSession()
        if session is not None:
            return session
    except Exception:
        pass

    return None


def get_or_create_spark(app_name: str = "pyutils-de") -> Any:
    """
    Get the active SparkSession, or create one for local development / unit tests.

    On Databricks this always returns the pre-created cluster session.
    In local Python scripts it creates a new local-mode SparkSession.

    Args:
        app_name: Application name set on the SparkSession when creating one.

    Returns:
        SparkSession

    Raises:
        ImportError: If pyspark is not installed.

    Example:
        spark = get_or_create_spark()
        df = spark.read.parquet("s3://my-bucket/data/")
    """
    try:
        from pyspark.sql import SparkSession  # type: ignore[import]
    except ImportError as exc:
        raise ImportError(
            "pyspark is required. Install it with: pip install pyutils-de[spark]"
        ) from exc

    existing = get_spark()
    if existing is not None:
        return existing

    return SparkSession.builder.appName(app_name).getOrCreate()
