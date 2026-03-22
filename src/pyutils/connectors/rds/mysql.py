"""
MySQLConnector: MySQL and MariaDB connector via mysql-connector-python.

Install:
    pip install pyutils-de[mysql]

Usage:
    from pyutils import MySQLConnector, CredentialResolver

    resolver = CredentialResolver(scope="my-scope", prefix="mysql_", dbutils=dbutils)
    with MySQLConnector.from_resolver(resolver) as conn:
        rows = conn.select("orders", where="status = %s", params=["ACTIVE"])
        conn.insert("logs", {"event": "run", "ts": "2025-01-01"})
"""

from typing import Any, Dict, List, Optional, Sequence

from pyutils.config.models import MySQLConfig
from pyutils.config.resolver import CredentialResolver
from pyutils.connectors.rds.base_rds import RDSBaseConnector
from pyutils.crud.operations import CRUDMixin
from pyutils.utils.retry import with_retry


class MySQLConnector(CRUDMixin, RDSBaseConnector):
    """
    MySQL / MariaDB connector using mysql-connector-python.

    mysql-connector-python uses "%s" as the parameterized query placeholder,
    matching the psycopg2 convention. This class overrides ``_placeholder()``
    accordingly.

    Args:
        config: A MySQLConfig instance.
    """

    def __init__(self, config: MySQLConfig) -> None:
        super().__init__(config)

    def _placeholder(self) -> str:
        return "%s"

    @with_retry(max_attempts=3, exceptions=(Exception,))
    def connect(self) -> "MySQLConnector":
        """
        Open the MySQL connection.

        Raises:
            ImportError: If mysql-connector-python is not installed.
            mysql.connector.Error: If the connection fails.
        """
        try:
            import mysql.connector  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "mysql-connector-python is required for MySQLConnector. "
                "Install it with: pip install pyutils-de[mysql]"
            ) from exc

        cfg: MySQLConfig = self._config
        self._connection = mysql.connector.connect(
            host=cfg.host,
            port=cfg.port,
            database=cfg.database,
            user=cfg.username,
            password=cfg.password,
            charset=cfg.charset,
            collation=cfg.collation,
            use_unicode=cfg.use_unicode,
            ssl_disabled=not cfg.ssl_enabled,
            connection_timeout=cfg.connect_timeout,
            autocommit=False,
        )
        self._logger.info(
            "Connected to MySQL: %s:%d/%s", cfg.host, cfg.port, cfg.database
        )
        return self

    def disconnect(self) -> None:
        """Close the MySQL connection."""
        if self._connection:
            try:
                self._connection.close()
            except Exception:
                pass
            finally:
                self._connection = None
                self._logger.info("Disconnected from MySQL")

    def execute(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Any:
        cursor = self._connection.cursor(dictionary=False)
        cursor.execute(statement, params or [])
        return cursor

    def fetch_all(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> List[Dict[str, Any]]:
        """Execute a query and return all rows as column-keyed dicts."""
        # Use dictionary=True cursor for automatic column-keyed dicts
        cursor = self._connection.cursor(dictionary=True)
        cursor.execute(statement, params or [])
        rows = cursor.fetchall()
        cursor.close()
        return rows or []

    def fetch_one(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        results = self.fetch_all(statement, params)
        return results[0] if results else None

    def upsert(
        self,
        table: str,
        data: Dict[str, Any],
        key_columns: List[str],
    ) -> str:
        """
        Atomic upsert for MySQL via ``INSERT ... ON DUPLICATE KEY UPDATE``.

        Requires that ``key_columns`` match a PRIMARY KEY or UNIQUE index.

        Args:
            table: Table name (may include schema, e.g. "mydb.orders").
            data: Dict of column names to values (must include key columns).
            key_columns: Columns that form the PRIMARY KEY / UNIQUE index.

        Returns:
            ``"upserted"``
        """
        all_columns = list(data.keys())
        value_columns = [c for c in all_columns if c not in key_columns]
        ph = self._placeholder()

        cols_str = ", ".join(f"`{c}`" for c in all_columns)
        placeholders = ", ".join(ph for _ in all_columns)

        if value_columns:
            update_set = ", ".join(f"`{c}` = VALUES(`{c}`)" for c in value_columns)
            on_dup = f"ON DUPLICATE KEY UPDATE {update_set}"
        else:
            # Only key columns — use INSERT IGNORE
            on_dup = ""
            sql = f"INSERT IGNORE INTO {table} ({cols_str}) VALUES ({placeholders})"
            self.execute(sql, list(data.values()))
            self.commit()
            return "upserted"

        sql = f"INSERT INTO {table} ({cols_str}) VALUES ({placeholders}) {on_dup}"
        self.execute(sql, list(data.values()))
        self.commit()
        return "upserted"

    @classmethod
    def from_resolver(
        cls,
        resolver: CredentialResolver,
        **kwargs: Any,
    ) -> "MySQLConnector":
        """
        Build a MySQLConnector by resolving credentials from ``resolver``.

        Databricks Secrets keys (given prefix "mysql_"):
            mysql_host, mysql_port, mysql_database, mysql_username, mysql_password

        Environment variable fallbacks:
            MYSQL_HOST, MYSQL_PORT, MYSQL_DATABASE, MYSQL_USERNAME, MYSQL_PASSWORD
        """
        config = MySQLConfig(
            host=resolver.get("host", env_var="MYSQL_HOST"),
            database=resolver.get("database", env_var="MYSQL_DATABASE"),
            username=resolver.get("username", env_var="MYSQL_USERNAME"),
            password=resolver.get("password", env_var="MYSQL_PASSWORD"),
            port=int(resolver.get("port", env_var="MYSQL_PORT", default="3306")),
            **{k: v for k, v in kwargs.items() if k in MySQLConfig.__dataclass_fields__},
        )
        return cls(config)
