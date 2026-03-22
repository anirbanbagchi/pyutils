"""
Unit tests for CRUDMixin and DynamoDBCRUDMixin.
"""

import pytest
from unittest.mock import MagicMock, patch, call

from pyutils.crud.operations import CRUDMixin, DynamoDBCRUDMixin


class ConcreteSQLConnector(CRUDMixin):
    """Minimal connector for testing CRUDMixin SQL generation."""

    def __init__(self):
        self._executed_statements = []
        self._committed = False
        self._mock_cursor = MagicMock()
        self._mock_cursor.rowcount = 1

    def fetch_all(self, statement, params=None):
        self._executed_statements.append((statement, params))
        return []

    def execute(self, statement, params=None):
        self._executed_statements.append((statement, params))
        return self._mock_cursor

    def commit(self):
        self._committed = True

    def _placeholder(self):
        return "?"

    def _placeholder_list(self, n):
        return ", ".join("?" for _ in range(n))


class TestCRUDMixin:
    def setup_method(self):
        self.conn = ConcreteSQLConnector()

    def test_select_all_columns(self):
        self.conn.select("orders")
        stmt, params = self.conn._executed_statements[-1]
        assert "SELECT * FROM orders" in stmt
        assert params is None

    def test_select_with_specific_columns(self):
        self.conn.select("orders", columns=["id", "total"])
        stmt, _ = self.conn._executed_statements[-1]
        assert "SELECT id, total FROM orders" in stmt

    def test_select_with_where(self):
        self.conn.select("orders", where="status = ?", params=["ACTIVE"])
        stmt, params = self.conn._executed_statements[-1]
        assert "WHERE status = ?" in stmt
        assert params == ["ACTIVE"]

    def test_select_with_limit(self):
        self.conn.select("orders", limit=10)
        stmt, _ = self.conn._executed_statements[-1]
        assert "FETCH FIRST 10 ROWS ONLY" in stmt

    def test_select_with_order_by(self):
        self.conn.select("orders", order_by="created_at DESC")
        stmt, _ = self.conn._executed_statements[-1]
        assert "ORDER BY created_at DESC" in stmt

    def test_insert_generates_correct_sql(self):
        self.conn.insert("orders", {"status": "PENDING", "total": 99.99})
        stmt, params = self.conn._executed_statements[-1]
        assert "INSERT INTO orders" in stmt
        assert "VALUES (?, ?)" in stmt
        assert "PENDING" in params
        assert 99.99 in params
        assert self.conn._committed

    def test_update_generates_correct_sql(self):
        self.conn.update("orders", data={"status": "SHIPPED"}, where="id = ?", where_params=[42])
        stmt, params = self.conn._executed_statements[-1]
        assert "UPDATE orders SET status = ?" in stmt
        assert "WHERE id = ?" in stmt
        assert params == ["SHIPPED", 42]
        assert self.conn._committed

    def test_delete_generates_correct_sql(self):
        self.conn.delete("orders", where="status = ?", params=["CANCELLED"])
        stmt, params = self.conn._executed_statements[-1]
        assert "DELETE FROM orders WHERE status = ?" in stmt
        assert params == ["CANCELLED"]
        assert self.conn._committed

    def test_query_passes_through(self):
        sql = "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.cid"
        self.conn.query(sql, params=[1])
        stmt, params = self.conn._executed_statements[-1]
        assert stmt == sql
        assert params == [1]

    def test_insert_returns_none_by_default(self):
        result = self.conn.insert("orders", {"status": "PENDING"})
        assert result is None

    def test_insert_return_id_fallback_to_lastrowid(self):
        self.conn._mock_cursor.lastrowid = 42
        result = self.conn.insert("orders", {"status": "PENDING"}, return_id=True)
        assert result == 42

    def test_insert_many_generates_correct_sql(self):
        rows = [
            {"status": "PENDING", "total": 10.0},
            {"status": "ACTIVE",  "total": 20.0},
        ]
        # Patch executemany to capture calls
        called = []
        def fake_executemany(stmt, params_seq):
            called.append((stmt, params_seq))
            return len(params_seq)

        self.conn.executemany = fake_executemany
        count = self.conn.insert_many("orders", rows)
        assert count == 2
        stmt, params_seq = called[0]
        assert "INSERT INTO orders" in stmt
        assert len(params_seq) == 2

    def test_insert_many_empty_list_returns_zero(self):
        count = self.conn.insert_many("orders", [])
        assert count == 0

    def test_truncate_generates_correct_sql(self):
        self.conn.truncate("orders")
        stmt, _ = self.conn._executed_statements[-1]
        assert "TRUNCATE TABLE orders" in stmt
        assert self.conn._committed


class TestDynamoDBCRUDMixin:
    def setup_method(self):
        self.mixin = DynamoDBCRUDMixin()
        self.mock_table = MagicMock()
        self.mock_resource = MagicMock()
        self.mock_resource.Table.return_value = self.mock_table
        self.mixin._resource = self.mock_resource

    def test_get_item_calls_table(self):
        self.mock_table.get_item.return_value = {"Item": {"id": "123", "name": "test"}}
        result = self.mixin.get_item("users", key={"id": "123"})
        self.mock_resource.Table.assert_called_with("users")
        self.mock_table.get_item.assert_called_with(Key={"id": "123"})
        assert result == {"id": "123", "name": "test"}

    def test_get_item_returns_none_when_not_found(self):
        self.mock_table.get_item.return_value = {}
        result = self.mixin.get_item("users", key={"id": "missing"})
        assert result is None

    def test_query_table_basic(self):
        from boto3.dynamodb.conditions import Key
        self.mock_table.query.return_value = {"Items": [{"id": "1"}]}
        items = self.mixin.query_table("events", key_condition_expression=Key("id").eq("1"))
        assert items == [{"id": "1"}]

    def test_scan_table_paginates(self):
        # Simulate two pages
        self.mock_table.scan.side_effect = [
            {"Items": [{"id": "1"}], "LastEvaluatedKey": {"id": "1"}},
            {"Items": [{"id": "2"}]},
        ]
        items = self.mixin.scan_table("events")
        assert len(items) == 2
        assert self.mock_table.scan.call_count == 2

    def test_scan_table_respects_max_items(self):
        self.mock_table.scan.return_value = {
            "Items": [{"id": str(i)} for i in range(10)]
        }
        items = self.mixin.scan_table("events", max_items=5)
        assert len(items) == 5

    def test_put_item_called(self):
        item = {"id": "new", "value": 42}
        self.mixin.put_item("products", item=item)
        self.mock_table.put_item.assert_called_with(Item=item)

    def test_delete_item_called(self):
        self.mixin.delete_item("sessions", key={"session_id": "abc"})
        self.mock_table.delete_item.assert_called_with(Key={"session_id": "abc"})

    def test_batch_write_calls_batch_writer(self):
        mock_batch = MagicMock()
        self.mock_table.batch_writer.return_value.__enter__ = MagicMock(return_value=mock_batch)
        self.mock_table.batch_writer.return_value.__exit__ = MagicMock(return_value=False)
        items = [{"id": "1"}, {"id": "2"}]
        self.mixin.batch_write("events", items=items)
        assert mock_batch.put_item.call_count == 2
