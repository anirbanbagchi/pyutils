"""
Unit tests for AbstractBaseConnector and RDSBaseConnector.
"""

import pytest
from unittest.mock import MagicMock, patch, call

from pyutils.connectors.rds.base_rds import RDSBaseConnector, TransactionContext


class ConcreteRDSConnector(RDSBaseConnector):
    """Minimal concrete implementation for testing base class behavior."""

    def connect(self):
        self._connection = MagicMock()
        return self

    def disconnect(self):
        self._connection = None

    def execute(self, statement, params=None):
        return self._connection.cursor()

    def fetch_all(self, statement, params=None):
        return []

    def fetch_one(self, statement, params=None):
        return None

    @classmethod
    def from_resolver(cls, resolver, **kwargs):
        from pyutils.config.models import RDSConfig
        cfg = RDSConfig(host="h", database="db", username="u", password="p", port=5432)
        return cls(cfg)


class TestAbstractBaseConnector:
    def test_context_manager_calls_connect_and_disconnect(self):
        from pyutils.config.models import RDSConfig
        cfg = RDSConfig(host="h", database="db", username="u", password="p", port=5432)
        connector = ConcreteRDSConnector(cfg)
        assert not connector.is_connected
        with connector as conn:
            assert conn.is_connected
        assert not connector.is_connected

    def test_context_manager_disconnects_on_exception(self):
        from pyutils.config.models import RDSConfig
        cfg = RDSConfig(host="h", database="db", username="u", password="p", port=5432)
        connector = ConcreteRDSConnector(cfg)
        with pytest.raises(ValueError):
            with connector:
                raise ValueError("test error")
        assert not connector.is_connected

    def test_is_connected_false_before_connect(self):
        from pyutils.config.models import RDSConfig
        cfg = RDSConfig(host="h", database="db", username="u", password="p", port=5432)
        connector = ConcreteRDSConnector(cfg)
        assert connector.is_connected is False

    def test_is_connected_true_after_connect(self):
        from pyutils.config.models import RDSConfig
        cfg = RDSConfig(host="h", database="db", username="u", password="p", port=5432)
        connector = ConcreteRDSConnector(cfg)
        connector.connect()
        assert connector.is_connected is True


class TestRDSBaseConnector:
    def setup_method(self):
        from pyutils.config.models import RDSConfig
        cfg = RDSConfig(host="h", database="db", username="u", password="p", port=5432)
        self.connector = ConcreteRDSConnector(cfg)
        self.connector.connect()

    def test_commit_calls_connection_commit(self):
        self.connector.commit()
        self.connector._connection.commit.assert_called_once()

    def test_rollback_calls_connection_rollback(self):
        self.connector.rollback()
        self.connector._connection.rollback.assert_called_once()

    def test_transaction_context_commits_on_success(self):
        with self.connector.begin():
            pass
        self.connector._connection.commit.assert_called_once()

    def test_transaction_context_rolls_back_on_exception(self):
        with pytest.raises(RuntimeError):
            with self.connector.begin():
                raise RuntimeError("something went wrong")
        self.connector._connection.rollback.assert_called_once()
        self.connector._connection.commit.assert_not_called()

    def test_cursor_to_dicts_normalizes_rows(self):
        mock_cursor = MagicMock()
        mock_cursor.description = [("id",), ("name",)]
        mock_cursor.fetchall.return_value = [(1, "Alice"), (2, "Bob")]
        result = self.connector._cursor_to_dicts(mock_cursor)
        assert result == [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

    def test_cursor_to_dicts_returns_empty_for_no_description(self):
        mock_cursor = MagicMock()
        mock_cursor.description = None
        result = self.connector._cursor_to_dicts(mock_cursor)
        assert result == []

    def test_placeholder_default(self):
        assert self.connector._placeholder() == "?"

    def test_placeholder_list(self):
        assert self.connector._placeholder_list(3) == "?, ?, ?"

    def test_executemany_returns_zero_for_empty_params(self):
        count = self.connector.executemany("INSERT INTO t VALUES (?)", [])
        assert count == 0

    def test_ping_returns_true_when_connection_alive(self):
        # fetch_one returns None (no rows) — still a successful query
        self.connector.fetch_one = MagicMock(return_value=None)
        assert self.connector.ping() is True

    def test_ping_returns_false_when_connection_raises(self):
        self.connector.fetch_one = MagicMock(side_effect=Exception("connection reset"))
        assert self.connector.ping() is False


class TestMSSQLInsertReturnId:
    """Test MSSQL-specific insert() with OUTPUT INSERTED."""

    def test_insert_return_id_uses_output_inserted(self):
        from pyutils.connectors.rds.mssql import MSSQLConnector
        from pyutils.config.models import MSSQLConfig

        config = MSSQLConfig(
            host="h", database="db", username="u", password="p", port=1433
        )
        conn = MSSQLConnector(config)
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (99,)
        conn._connection = MagicMock()
        conn.execute = MagicMock(return_value=mock_cursor)
        conn.commit = MagicMock()

        result = conn.insert(
            "orders",
            {"status": "PENDING", "total": 10.0},
            return_id=True,
            id_column="order_id",
        )

        assert result == 99
        sql = conn.execute.call_args[0][0]
        assert "OUTPUT INSERTED.[order_id]" in sql

    def test_insert_without_return_id_falls_back_to_super(self):
        from pyutils.connectors.rds.mssql import MSSQLConnector
        from pyutils.config.models import MSSQLConfig

        config = MSSQLConfig(
            host="h", database="db", username="u", password="p", port=1433
        )
        conn = MSSQLConnector(config)
        mock_cursor = MagicMock()
        conn._connection = MagicMock()
        conn.execute = MagicMock(return_value=mock_cursor)
        conn.commit = MagicMock()

        result = conn.insert("orders", {"status": "PENDING"}, return_id=False)
        assert result is None
        sql = conn.execute.call_args[0][0]
        assert "OUTPUT" not in sql


class TestPostgreSQLInsertReturnId:
    """Test PostgreSQL-specific insert() with RETURNING."""

    def test_insert_return_id_uses_returning(self):
        from pyutils.connectors.rds.postgres import PostgreSQLConnector
        from pyutils.config.models import PostgreSQLConfig

        config = PostgreSQLConfig(
            host="h", database="db", username="u", password="p", port=5432
        )
        conn = PostgreSQLConnector(config)
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (77,)
        conn._connection = MagicMock()
        conn.execute = MagicMock(return_value=mock_cursor)
        conn.commit = MagicMock()

        result = conn.insert(
            "orders",
            {"status": "PENDING", "total": 10.0},
            return_id=True,
            id_column="order_id",
        )

        assert result == 77
        sql = conn.execute.call_args[0][0]
        assert "RETURNING order_id" in sql

    def test_insert_without_id_column_falls_back_to_super(self):
        from pyutils.connectors.rds.postgres import PostgreSQLConnector
        from pyutils.config.models import PostgreSQLConfig

        config = PostgreSQLConfig(
            host="h", database="db", username="u", password="p", port=5432
        )
        conn = PostgreSQLConnector(config)
        mock_cursor = MagicMock()
        conn._connection = MagicMock()
        conn.execute = MagicMock(return_value=mock_cursor)
        conn.commit = MagicMock()

        result = conn.insert("orders", {"status": "PENDING"}, return_id=False)
        assert result is None
        sql = conn.execute.call_args[0][0]
        assert "RETURNING" not in sql
