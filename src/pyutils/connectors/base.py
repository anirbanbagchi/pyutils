"""
AbstractBaseConnector: the interface contract for all database connectors.

Every backend (MSSQL, MySQL, PostgreSQL, DynamoDB) implements this interface.
All connectors are context managers — use them with the ``with`` statement to
guarantee connection cleanup even on exceptions.

Example:
    with MSSQLConnector.from_resolver(resolver) as conn:
        rows = conn.fetch_all("SELECT * FROM dbo.users WHERE active = ?", [1])
"""

import logging
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence

if TYPE_CHECKING:
    from pyutils.config.resolver import CredentialResolver


class AbstractBaseConnector(ABC):
    """
    Abstract base for all database connectors in pyutils-de.

    Subclasses MUST implement:
        connect()    — open the connection, return self
        disconnect() — close and release the connection
        execute()    — run a statement, return the backend cursor/response
        fetch_all()  — run a query, return all rows as List[Dict]
        fetch_one()  — run a query, return first row as Dict or None
        from_resolver() — class method factory using CredentialResolver

    Subclasses inherit CRUD convenience methods via CRUDMixin or DynamoDBCRUDMixin.
    """

    def __init__(self, config: Any) -> None:
        self._config = config
        self._connection: Optional[Any] = None
        self._logger = logging.getLogger(self.__class__.__module__)

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    @abstractmethod
    def connect(self) -> "AbstractBaseConnector":
        """
        Open the database connection.

        Returns:
            self, enabling use as a context manager entry value.

        Raises:
            ConnectionError: If the connection cannot be established.
        """

    @abstractmethod
    def disconnect(self) -> None:
        """Close the connection and release all resources."""

    def __enter__(self) -> "AbstractBaseConnector":
        return self.connect()

    def __exit__(
        self,
        exc_type: Optional[type],
        exc_val: Optional[BaseException],
        exc_tb: Optional[Any],
    ) -> bool:
        self.disconnect()
        return False  # never suppress exceptions

    @property
    def is_connected(self) -> bool:
        """True if the connection is currently open."""
        return self._connection is not None

    # ------------------------------------------------------------------
    # Low-level execution (SQL backends)
    # ------------------------------------------------------------------

    @abstractmethod
    def execute(
        self,
        statement: str,
        params: Optional[Sequence[Any]] = None,
    ) -> Any:
        """
        Execute a SQL statement and return the backend cursor or response object.

        All parameters MUST be passed via ``params`` to prevent SQL injection.
        Never format values directly into ``statement``.

        Args:
            statement: Parameterized SQL string.
            params: Sequence of values bound to statement placeholders.

        Returns:
            Backend-specific cursor or response object.
        """

    @abstractmethod
    def fetch_all(
        self,
        statement: str,
        params: Optional[Sequence[Any]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Execute a query and return all rows as a list of column-keyed dicts.

        Args:
            statement: Parameterized SQL string.
            params: Sequence of values bound to statement placeholders.

        Returns:
            List of dicts, one per row. Empty list if no rows.
        """

    @abstractmethod
    def fetch_one(
        self,
        statement: str,
        params: Optional[Sequence[Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Execute a query and return the first row as a dict, or None.

        Args:
            statement: Parameterized SQL string.
            params: Sequence of values bound to statement placeholders.

        Returns:
            First row as a dict, or None if the result set is empty.
        """

    # ------------------------------------------------------------------
    # Factory (must be implemented by subclasses)
    # ------------------------------------------------------------------

    @classmethod
    @abstractmethod
    def from_resolver(
        cls,
        resolver: "CredentialResolver",
        **kwargs: Any,
    ) -> "AbstractBaseConnector":
        """
        Construct a connector instance by resolving credentials from a CredentialResolver.

        This is the preferred factory method for production use. Credentials are
        never hard-coded; they come from Databricks Secrets or environment variables.

        Args:
            resolver: A configured CredentialResolver instance.
            **kwargs: Optional overrides for individual config fields.

        Returns:
            A new, unconnected connector instance.
            Call connect() or use as a context manager to open the connection.
        """
