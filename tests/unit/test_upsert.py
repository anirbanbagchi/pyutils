"""
Unit tests for upsert() and upsert_many() in CRUDMixin and dialect overrides.
"""

from unittest.mock import MagicMock, call, patch

import pytest

from pyutils.crud.operations import CRUDMixin


# ---------------------------------------------------------------------------
# Base CRUDMixin upsert (non-atomic SELECT-then-UPDATE-or-INSERT)
# ---------------------------------------------------------------------------

class FakeCRUDConnector(CRUDMixin):
    """Minimal controllable connector for testing the base upsert logic."""

    def __init__(self):
        self._fetch_all_result = []
        self._fetch_one_result = None
        self._update_result = 0
        self._inserted = []
        self._updated = []

    def fetch_all(self, sql, params=None):
        return self._fetch_all_result

    def fetch_one(self, sql, params=None):
        return self._fetch_one_result

    def execute(self, sql, params=None):
        return MagicMock()

    def commit(self):
        pass

    def _placeholder(self):
        return "?"

    def _placeholder_list(self, n):
        return ", ".join("?" for _ in range(n))

    def update(self, table, data, where, where_params):
        self._updated.append((table, data, where, where_params))
        return self._update_result

    def insert(self, table, data, return_id=False):
        self._inserted.append((table, data))
        return None


class TestBaseUpsert:
    def test_upsert_inserts_when_no_match(self):
        conn = FakeCRUDConnector()
        conn._update_result = 0  # no rows updated → insert
        result = conn.upsert("orders", {"id": 1, "status": "NEW"}, key_columns=["id"])
        assert result == "inserted"
        assert len(conn._inserted) == 1

    def test_upsert_updates_when_match(self):
        conn = FakeCRUDConnector()
        conn._update_result = 1  # row exists
        result = conn.upsert("orders", {"id": 1, "status": "SHIPPED"}, key_columns=["id"])
        assert result == "updated"
        assert len(conn._updated) == 1
        _, data, _, _ = conn._updated[0]
        assert data == {"status": "SHIPPED"}  # only non-key columns

    def test_upsert_key_only_no_match_inserts(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = []  # no existing row
        result = conn.upsert("tags", {"tag_id": 99}, key_columns=["tag_id"])
        assert result == "inserted"

    def test_upsert_key_only_exists_updates(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = [{"1": 1}]  # row exists
        result = conn.upsert("tags", {"tag_id": 99}, key_columns=["tag_id"])
        assert result == "updated"


class TestUpsertMany:
    def test_upsert_many_counts(self):
        conn = FakeCRUDConnector()
        # First two rows → update, last → insert
        call_count = [0]

        def fake_upsert(table, data, key_columns):
            call_count[0] += 1
            return "updated" if call_count[0] <= 2 else "inserted"

        conn.upsert = fake_upsert  # type: ignore[method-assign]
        rows = [
            {"id": 1, "v": "a"},
            {"id": 2, "v": "b"},
            {"id": 3, "v": "c"},
        ]
        counts = conn.upsert_many("orders", rows, key_columns=["id"])
        assert counts == {"inserted": 1, "updated": 2}

    def test_upsert_many_empty_rows(self):
        conn = FakeCRUDConnector()
        counts = conn.upsert_many("orders", [], key_columns=["id"])
        assert counts == {"inserted": 0, "updated": 0}


# ---------------------------------------------------------------------------
# MSSQL dialect upsert (MERGE INTO)
# ---------------------------------------------------------------------------

class TestMSSQLUpsert:
    def _make_connector(self):
        from pyutils.config.models import MSSQLConfig
        from pyutils.connectors.rds.mssql import MSSQLConnector

        cfg = MSSQLConfig.__new__(MSSQLConfig)
        cfg.host = "h"
        cfg.database = "d"
        cfg.username = "u"
        cfg.password = "p"
        cfg.port = 1433
        cfg.connect_timeout = 30
        cfg.pool_size = 5
        cfg.ssl_enabled = True
        cfg.driver = "ODBC Driver 18 for SQL Server"
        cfg.trust_server_certificate = False
        cfg.application_name = "pyutils-de"
        conn = MSSQLConnector.__new__(MSSQLConnector)
        conn._config = cfg
        conn._connection = MagicMock()
        import logging
        conn._logger = logging.getLogger("test")
        return conn

    def test_mssql_upsert_uses_merge(self):
        conn = self._make_connector()
        executed_sql = []

        def fake_execute(sql, params=None):
            executed_sql.append(sql)
            return MagicMock()

        conn.execute = fake_execute
        conn.commit = MagicMock()

        result = conn.upsert(
            "dbo.orders",
            {"order_id": 1, "status": "NEW", "total": 99.0},
            key_columns=["order_id"],
        )
        assert result == "merged"
        assert len(executed_sql) == 1
        sql = executed_sql[0]
        assert "MERGE" in sql.upper()
        assert "WHEN MATCHED" in sql.upper()
        assert "WHEN NOT MATCHED" in sql.upper()

    def test_mssql_upsert_key_only(self):
        conn = self._make_connector()
        executed_sql = []

        conn.execute = lambda sql, params=None: executed_sql.append(sql) or MagicMock()
        conn.commit = MagicMock()

        result = conn.upsert("dbo.tags", {"tag_id": 42}, key_columns=["tag_id"])
        assert result == "merged"
        # No update clause when only key columns
        assert "UPDATE SET" not in executed_sql[0].upper()


# ---------------------------------------------------------------------------
# PostgreSQL dialect upsert (ON CONFLICT)
# ---------------------------------------------------------------------------

class TestPostgreSQLUpsert:
    def _make_connector(self):
        from pyutils.config.models import PostgreSQLConfig
        from pyutils.connectors.rds.postgres import PostgreSQLConnector

        cfg = PostgreSQLConfig.__new__(PostgreSQLConfig)
        cfg.host = "h"
        cfg.database = "d"
        cfg.username = "u"
        cfg.password = "p"
        cfg.port = 5432
        cfg.connect_timeout = 30
        cfg.pool_size = 5
        cfg.ssl_enabled = True
        cfg.schema = "public"
        cfg.sslmode = "require"
        cfg.application_name = "pyutils-de"
        conn = PostgreSQLConnector.__new__(PostgreSQLConnector)
        conn._config = cfg
        conn._connection = MagicMock()
        import logging
        conn._logger = logging.getLogger("test")
        return conn

    def test_postgres_upsert_uses_on_conflict(self):
        conn = self._make_connector()
        executed_sql = []
        conn.execute = lambda sql, params=None: executed_sql.append(sql) or MagicMock()
        conn.commit = MagicMock()

        result = conn.upsert(
            "public.orders",
            {"order_id": 1, "status": "NEW"},
            key_columns=["order_id"],
        )
        assert result == "upserted"
        assert "ON CONFLICT" in executed_sql[0]
        assert "DO UPDATE SET" in executed_sql[0]

    def test_postgres_upsert_key_only_do_nothing(self):
        conn = self._make_connector()
        executed_sql = []
        conn.execute = lambda sql, params=None: executed_sql.append(sql) or MagicMock()
        conn.commit = MagicMock()

        conn.upsert("public.tags", {"tag_id": 1}, key_columns=["tag_id"])
        assert "DO NOTHING" in executed_sql[0]


# ---------------------------------------------------------------------------
# MySQL dialect upsert (ON DUPLICATE KEY UPDATE)
# ---------------------------------------------------------------------------

class TestMySQLUpsert:
    def _make_connector(self):
        from pyutils.config.models import MySQLConfig
        from pyutils.connectors.rds.mysql import MySQLConnector

        cfg = MySQLConfig.__new__(MySQLConfig)
        cfg.host = "h"
        cfg.database = "d"
        cfg.username = "u"
        cfg.password = "p"
        cfg.port = 3306
        cfg.connect_timeout = 30
        cfg.pool_size = 5
        cfg.ssl_enabled = True
        cfg.charset = "utf8mb4"
        cfg.collation = "utf8mb4_unicode_ci"
        cfg.use_unicode = True
        conn = MySQLConnector.__new__(MySQLConnector)
        conn._config = cfg
        conn._connection = MagicMock()
        import logging
        conn._logger = logging.getLogger("test")
        return conn

    def test_mysql_upsert_uses_on_duplicate_key(self):
        conn = self._make_connector()
        executed_sql = []
        conn.execute = lambda sql, params=None: executed_sql.append(sql) or MagicMock()
        conn.commit = MagicMock()

        result = conn.upsert(
            "orders", {"order_id": 1, "status": "NEW"}, key_columns=["order_id"]
        )
        assert result == "upserted"
        assert "ON DUPLICATE KEY UPDATE" in executed_sql[0]

    def test_mysql_upsert_key_only_insert_ignore(self):
        conn = self._make_connector()
        executed_sql = []
        conn.execute = lambda sql, params=None: executed_sql.append(sql) or MagicMock()
        conn.commit = MagicMock()

        conn.upsert("tags", {"tag_id": 1}, key_columns=["tag_id"])
        assert "INSERT IGNORE" in executed_sql[0]
