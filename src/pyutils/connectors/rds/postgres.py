"""
PostgreSQLConnector: PostgreSQL connector via psycopg2.

Install:
    pip install pyutils-de[postgres]

psycopg2-binary ships its own libpq so no system library is required on
Databricks worker nodes (unlike the plain psycopg2 package).

Usage:
    from pyutils import PostgreSQLConnector, CredentialResolver

    resolver = CredentialResolver(scope="my-scope", prefix="pg_", dbutils=dbutils)
    with PostgreSQLConnector.from_resolver(resolver) as conn:
        rows = conn.select("public.users", where="active = %s", params=[True])
        affected = conn.update(
            "public.users",
            data={"tier": "gold"},
            where="id = %s",
            where_params=[42],
        )
"""

from typing import Any, Dict, List, Optional, Sequence

from pyutils.config.models import PostgreSQLConfig
from pyutils.config.resolver import CredentialResolver
from pyutils.connectors.rds.base_rds import RDSBaseConnector
from pyutils.crud.operations import CRUDMixin
from pyutils.utils.retry import with_retry


class PostgreSQLConnector(CRUDMixin, RDSBaseConnector):
    """
    PostgreSQL connector using psycopg2.

    psycopg2 uses "%s" as the parameterized query placeholder.
    This class overrides ``_placeholder()`` from RDSBaseConnector.

    Args:
        config: A PostgreSQLConfig instance.
    """

    def __init__(self, config: PostgreSQLConfig) -> None:
        super().__init__(config)

    def _placeholder(self) -> str:
        return "%s"

    @with_retry(max_attempts=3, exceptions=(Exception,))
    def connect(self) -> "PostgreSQLConnector":
        """
        Open the PostgreSQL connection.

        Raises:
            ImportError: If psycopg2 is not installed.
            psycopg2.OperationalError: If the connection fails.
        """
        try:
            import psycopg2  # type: ignore[import]
            import psycopg2.extras  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "psycopg2-binary is required for PostgreSQLConnector. "
                "Install it with: pip install pyutils-de[postgres]"
            ) from exc

        cfg: PostgreSQLConfig = self._config
        self._connection = psycopg2.connect(
            host=cfg.host,
            port=cfg.port,
            dbname=cfg.database,
            user=cfg.username,
            password=cfg.password,
            sslmode=cfg.sslmode,
            connect_timeout=cfg.connect_timeout,
            application_name=cfg.application_name,
            options=f"-c search_path={cfg.schema}",
        )
        self._connection.autocommit = False
        self._logger.info(
            "Connected to PostgreSQL: %s:%d/%s (schema: %s)",
            cfg.host,
            cfg.port,
            cfg.database,
            cfg.schema,
        )
        return self

    def disconnect(self) -> None:
        """Close the PostgreSQL connection."""
        if self._connection:
            try:
                self._connection.close()
            except Exception:
                pass
            finally:
                self._connection = None
                self._logger.info("Disconnected from PostgreSQL")

    def execute(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Any:
        cursor = self._connection.cursor()
        cursor.execute(statement, params or [])
        return cursor

    def fetch_all(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> List[Dict[str, Any]]:
        """Execute a query and return all rows as column-keyed dicts."""
        import psycopg2.extras  # type: ignore[import]

        cursor = self._connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute(statement, params or [])
        rows = cursor.fetchall()
        cursor.close()
        return [dict(row) for row in rows]

    def fetch_one(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        results = self.fetch_all(statement, params)
        return results[0] if results else None

    def insert(
        self,
        table: str,
        data: Dict[str, Any],
        return_id: bool = False,
        id_column: Optional[str] = None,
    ) -> Optional[Any]:
        """
        Insert a row. Uses ``RETURNING`` to return the generated PK.

        Args:
            table: Table name (may include schema, e.g. "public.orders").
            data: Dict mapping column names to values.
            return_id: If True, return the generated primary key value.
            id_column: Auto-generated PK column name (required for return_id on PostgreSQL).

        Returns:
            Generated PK value if return_id=True and id_column is set, else None.
        """
        if return_id and id_column:
            columns = list(data.keys())
            placeholders = self._placeholder_list(len(columns))
            sql = (
                f"INSERT INTO {table} ({', '.join(columns)}) "
                f"VALUES ({placeholders}) "
                f"RETURNING {id_column}"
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
        Atomic upsert for PostgreSQL via ``INSERT ... ON CONFLICT DO UPDATE``.

        Args:
            table: Table name (may include schema, e.g. "public.orders").
            data: Dict of column names to values (must include key columns).
            key_columns: Columns that form the UNIQUE constraint / primary key.

        Returns:
            ``"upserted"``
        """
        all_columns = list(data.keys())
        value_columns = [c for c in all_columns if c not in key_columns]
        ph = self._placeholder()

        cols_str = ", ".join(all_columns)
        placeholders = ", ".join(ph for _ in all_columns)
        conflict_cols = ", ".join(key_columns)

        if value_columns:
            update_set = ", ".join(f"{c} = EXCLUDED.{c}" for c in value_columns)
            conflict_action = f"DO UPDATE SET {update_set}"
        else:
            conflict_action = "DO NOTHING"

        sql = (
            f"INSERT INTO {table} ({cols_str}) VALUES ({placeholders}) "
            f"ON CONFLICT ({conflict_cols}) {conflict_action}"
        )
        self.execute(sql, list(data.values()))
        self.commit()
        return "upserted"

    @classmethod
    def from_resolver(
        cls,
        resolver: CredentialResolver,
        **kwargs: Any,
    ) -> "PostgreSQLConnector":
        """
        Build a PostgreSQLConnector by resolving credentials from ``resolver``.

        Databricks Secrets keys (given prefix "pg_"):
            pg_host, pg_port, pg_database, pg_username, pg_password

        Environment variable fallbacks:
            PG_HOST, PG_PORT, PG_DATABASE, PG_USERNAME, PG_PASSWORD
            (also supports: PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD)
        """
        config = PostgreSQLConfig(
            host=resolver.get("host", env_var="PG_HOST"),
            database=resolver.get("database", env_var="PG_DATABASE"),
            username=resolver.get("username", env_var="PG_USERNAME"),
            password=resolver.get("password", env_var="PG_PASSWORD"),
            port=int(resolver.get("port", env_var="PG_PORT", default="5432")),
            **{k: v for k, v in kwargs.items() if k in PostgreSQLConfig.__dataclass_fields__},
        )
        return cls(config)
