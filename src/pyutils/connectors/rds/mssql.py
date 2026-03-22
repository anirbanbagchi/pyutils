"""
MSSQLConnector: Microsoft SQL Server connector via pyodbc.

Prerequisites on the host system:
    - ODBC Driver 18 for SQL Server (or compatible version)
    - pyodbc Python package (install via: pip install pyutils-de[mssql])

On Databricks, the ODBC driver must be installed via a cluster init script.
See docs/databricks_setup.rst for the complete init script.

Databricks install:
    %pip install pyutils-de[mssql]

Usage:
    from pyutils import MSSQLConnector, CredentialResolver

    resolver = CredentialResolver(scope="my-scope", prefix="mssql_", dbutils=dbutils)
    with MSSQLConnector.from_resolver(resolver) as conn:
        rows = conn.select("dbo.orders", where="status = ?", params=["ACTIVE"])
        df = conn.query("SELECT * FROM dbo.products WHERE price > ?", params=[100])
"""

from typing import Any, Dict, List, Optional, Sequence

from pyutils.config.models import MSSQLConfig
from pyutils.config.resolver import CredentialResolver
from pyutils.connectors.rds.base_rds import RDSBaseConnector
from pyutils.crud.operations import CRUDMixin
from pyutils.utils.retry import with_retry


class MSSQLConnector(CRUDMixin, RDSBaseConnector):
    """
    Microsoft SQL Server connector.

    Connection uses ODBC Driver 18 which supports TLS 1.2 encryption.
    All queries are parameterized (pyodbc uses "?" as the placeholder).

    Args:
        config: A MSSQLConfig instance with host, port, database, credentials.
    """

    def __init__(self, config: MSSQLConfig) -> None:
        super().__init__(config)

    @with_retry(max_attempts=3, exceptions=(Exception,))
    def connect(self) -> "MSSQLConnector":
        """
        Open the SQL Server connection.

        Raises:
            ImportError: If pyodbc is not installed.
            pyodbc.Error: If the connection fails (e.g. wrong credentials, host unreachable).
        """
        try:
            import pyodbc  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "pyodbc is required for MSSQLConnector. "
                "Install it with: pip install pyutils-de[mssql]"
            ) from exc

        cfg: MSSQLConfig = self._config
        conn_str = (
            f"DRIVER={{{cfg.driver}}};"
            f"SERVER={cfg.host},{cfg.port};"
            f"DATABASE={cfg.database};"
            f"UID={cfg.username};"
            f"PWD={cfg.password};"
            f"Connect Timeout={cfg.connect_timeout};"
            f"TrustServerCertificate={'yes' if cfg.trust_server_certificate else 'no'};"
            f"Encrypt={'yes' if cfg.ssl_enabled else 'no'};"
            f"APP={cfg.application_name};"
        )
        self._connection = pyodbc.connect(conn_str, autocommit=False)
        self._logger.info(
            "Connected to SQL Server: %s:%d/%s", cfg.host, cfg.port, cfg.database
        )
        return self

    def disconnect(self) -> None:
        """Close the SQL Server connection."""
        if self._connection:
            try:
                self._connection.close()
            except Exception:
                pass
            finally:
                self._connection = None
                self._logger.info("Disconnected from SQL Server")

    def execute(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Any:
        """Execute a parameterized statement and return the cursor."""
        cursor = self._connection.cursor()
        cursor.execute(statement, params or [])
        return cursor

    def fetch_all(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> List[Dict[str, Any]]:
        """Execute a query and return all rows as column-keyed dicts."""
        cursor = self.execute(statement, params)
        return self._cursor_to_dicts(cursor)

    def fetch_one(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """Execute a query and return the first row as a dict, or None."""
        results = self.fetch_all(statement, params)
        return results[0] if results else None

    def select(
        self,
        table: str,
        columns: Sequence[str] = ("*",),
        where: Optional[str] = None,
        params: Optional[Sequence[Any]] = None,
        limit: Optional[int] = None,
        order_by: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        SQL Server-aware SELECT with TOP N syntax instead of FETCH FIRST.

        Overrides CRUDMixin.select() to use T-SQL's TOP clause.
        """
        col_str = ", ".join(columns)
        top_clause = f"TOP {limit} " if limit is not None else ""
        sql = f"SELECT {top_clause}{col_str} FROM {table}"
        if where:
            sql += f" WHERE {where}"
        if order_by:
            sql += f" ORDER BY {order_by}"
        return self.fetch_all(sql, params)

    def insert(
        self,
        table: str,
        data: Dict[str, Any],
        return_id: bool = False,
        id_column: Optional[str] = None,
    ) -> Optional[Any]:
        """
        Insert a row. Uses ``OUTPUT INSERTED.[col]`` to return the generated PK.

        Args:
            table: Table name (may include schema, e.g. "dbo.orders").
            data: Dict mapping column names to values.
            return_id: If True, return the generated primary key value.
            id_column: Auto-generated PK column name (required for return_id on MSSQL).

        Returns:
            Generated PK value if return_id=True and id_column is set, else None.
        """
        if return_id and id_column:
            columns = list(data.keys())
            placeholders = self._placeholder_list(len(columns))
            sql = (
                f"INSERT INTO {table} ({', '.join(columns)}) "
                f"OUTPUT INSERTED.[{id_column}] "
                f"VALUES ({placeholders})"
            )
            cursor = self.execute(sql, list(data.values()))
            self.commit()
            row = cursor.fetchone()
            return row[0] if row else None
        return super().insert(table, data, return_id=return_id, id_column=id_column)

    def upsert(
        self,
        table: str,
        data: Dict[str, Any],
        key_columns: List[str],
    ) -> str:
        """
        Atomic MERGE INTO upsert for SQL Server (T-SQL).

        Uses ``MERGE INTO target USING (VALUES ...) AS source ON key_match
        WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...``.

        Args:
            table: Table name (may include schema, e.g. "dbo.orders").
            data: Dict of column names to values (must include key columns).
            key_columns: Columns that uniquely identify the row.

        Returns:
            ``"merged"`` (MERGE always runs as a single atomic statement).
        """
        all_columns = list(data.keys())
        value_columns = [c for c in all_columns if c not in key_columns]
        ph = self._placeholder()

        # Build VALUES row: (?, ?, ...)
        values_placeholders = ", ".join(ph for _ in all_columns)
        source_cols = ", ".join(f"S.[{c}]" for c in all_columns)
        source_alias = ", ".join(f"[{c}]" for c in all_columns)

        # ON clause
        on_clause = " AND ".join(f"T.[{k}] = S.[{k}]" for k in key_columns)

        if value_columns:
            update_clause = ", ".join(f"T.[{c}] = S.[{c}]" for c in value_columns)
            update_part = f"WHEN MATCHED THEN UPDATE SET {update_clause}"
        else:
            update_part = ""

        insert_cols = ", ".join(f"[{c}]" for c in all_columns)
        insert_vals = ", ".join(f"S.[{c}]" for c in all_columns)

        sql = (
            f"MERGE INTO {table} AS T "
            f"USING (VALUES ({values_placeholders})) AS S ({source_alias}) "
            f"ON {on_clause} "
            f"{update_part} "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals});"
        )
        self.execute(sql, list(data.values()))
        self.commit()
        return "merged"

    @classmethod
    def from_resolver(
        cls,
        resolver: CredentialResolver,
        **kwargs: Any,
    ) -> "MSSQLConnector":
        """
        Build an MSSQLConnector by resolving credentials from ``resolver``.

        Databricks Secrets keys (given prefix "mssql_"):
            mssql_host, mssql_port, mssql_database, mssql_username, mssql_password

        Environment variable fallbacks:
            MSSQL_HOST, MSSQL_PORT, MSSQL_DATABASE, MSSQL_USERNAME, MSSQL_PASSWORD

        Args:
            resolver: Configured CredentialResolver instance.
            **kwargs: Override any config field (e.g. trust_server_certificate=True).

        Returns:
            Unconnected MSSQLConnector ready for use as a context manager.
        """
        config = MSSQLConfig(
            host=resolver.get("host", env_var="MSSQL_HOST"),
            database=resolver.get("database", env_var="MSSQL_DATABASE"),
            username=resolver.get("username", env_var="MSSQL_USERNAME"),
            password=resolver.get("password", env_var="MSSQL_PASSWORD"),
            port=int(resolver.get("port", env_var="MSSQL_PORT", default="1433")),
            **{k: v for k, v in kwargs.items() if k in MSSQLConfig.__dataclass_fields__},
        )
        return cls(config)
