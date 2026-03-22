"""
RDSBaseConnector: shared logic for all relational (SQL) database backends.

Provides:
  - Transaction context manager (begin / commit / rollback)
  - Batch execute (executemany)
  - Cursor-to-dict normalization
  - Placeholder style helpers overridden per dialect
"""

import logging
from contextlib import contextmanager
from typing import Any, Dict, Generator, List, Optional, Sequence

from pyutils.connectors.base import AbstractBaseConnector


class TransactionContext:
    """Context manager for explicit transaction blocks."""

    def __init__(self, connector: "RDSBaseConnector") -> None:
        self._connector = connector

    def __enter__(self) -> "TransactionContext":
        return self

    def __exit__(
        self,
        exc_type: Optional[type],
        exc_val: Optional[BaseException],
        exc_tb: Optional[Any],
    ) -> bool:
        if exc_type is None:
            self._connector.commit()
        else:
            self._connector.rollback()
        return False


class RDSBaseConnector(AbstractBaseConnector):
    """
    Intermediate base class shared by all SQL connectors.

    Adds transaction management, batch execution, and row normalization
    on top of the abstract interface defined in AbstractBaseConnector.

    Concrete subclasses (MSSQLConnector, MySQLConnector, PostgreSQLConnector)
    implement connect(), disconnect(), execute(), fetch_all(), and fetch_one().
    """

    def begin(self) -> TransactionContext:
        """
        Start an explicit transaction block.

        Usage:
            with conn.begin():
                conn.insert("orders", data)
                conn.update("inventory", {...}, where="id = ?", where_params=[1])
            # commit on success, rollback on exception
        """
        return TransactionContext(self)

    def commit(self) -> None:
        """Commit the current transaction."""
        if self._connection:
            self._connection.commit()

    def rollback(self) -> None:
        """Roll back the current transaction."""
        if self._connection:
            self._connection.rollback()

    def executemany(
        self,
        statement: str,
        params_seq: List[Sequence[Any]],
    ) -> int:
        """
        Execute a parameterized statement for each parameter set in ``params_seq``.

        Useful for bulk inserts or batch updates. All rows are committed
        as a single transaction.

        Args:
            statement: Parameterized SQL string.
            params_seq: List of parameter sequences, one per execution.

        Returns:
            Total row count affected.
        """
        if not params_seq:
            return 0
        cursor = self._connection.cursor()
        cursor.executemany(statement, params_seq)
        self._connection.commit()
        return cursor.rowcount

    def _cursor_to_dicts(self, cursor: Any) -> List[Dict[str, Any]]:
        """
        Normalize a DB-API 2.0 cursor result to a list of column-keyed dicts.

        Args:
            cursor: An executed DB-API 2.0 cursor object.

        Returns:
            List of dicts. Empty list if the cursor returned no rows.
        """
        if cursor.description is None:
            return []
        columns = [col[0] for col in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]

    def _placeholder(self) -> str:
        """
        SQL parameter placeholder for this dialect.

        Returns "?" for MSSQL and MySQL (pyodbc / mysql-connector-python).
        PostgreSQL (psycopg2) overrides this to return "%s".
        """
        return "?"

    def _placeholder_list(self, n: int) -> str:
        """Return a comma-separated placeholder string for n parameters."""
        return ", ".join(self._placeholder() for _ in range(n))

    def ping(self) -> bool:
        """
        Check that the database connection is alive.

        Executes ``SELECT 1`` and returns ``True`` on success, ``False``
        if the connection is down or raises an exception.

        Returns:
            True if the server is reachable, False otherwise.

        Example:
            if not conn.ping():
                conn.connect()  # reconnect
        """
        try:
            self.fetch_one("SELECT 1")
            return True
        except Exception:
            return False
