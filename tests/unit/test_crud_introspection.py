"""
Unit tests for CRUDMixin introspection methods:
    count(), list_tables(), describe_table(), table_exists()
"""

from unittest.mock import MagicMock, patch

import pytest

from pyutils.crud.operations import CRUDMixin


class FakeCRUDConnector(CRUDMixin):
    """Minimal CRUDMixin implementation backed by controlled mock data."""

    def __init__(self):
        self._fetch_all_result = []
        self._fetch_one_result = None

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


class TestCount:
    def test_count_all(self):
        conn = FakeCRUDConnector()
        conn._fetch_one_result = {"row_count": 42}
        assert conn.count("orders") == 42

    def test_count_with_where(self):
        conn = FakeCRUDConnector()
        conn._fetch_one_result = {"row_count": 7}
        assert conn.count("orders", where="status = ?", params=["ACTIVE"]) == 7

    def test_count_empty_result(self):
        conn = FakeCRUDConnector()
        conn._fetch_one_result = None
        assert conn.count("orders") == 0


class TestListTables:
    def test_list_tables_no_schema(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = [
            {"TABLE_NAME": "customers"},
            {"TABLE_NAME": "orders"},
        ]
        tables = conn.list_tables()
        assert tables == ["customers", "orders"]

    def test_list_tables_with_schema(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = [{"TABLE_NAME": "orders"}]
        tables = conn.list_tables(schema="dbo")
        assert tables == ["orders"]

    def test_list_tables_empty(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = []
        assert conn.list_tables() == []


class TestDescribeTable:
    def test_describe_table(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = [
            {
                "ordinal_position": 1,
                "column_name": "id",
                "data_type": "int",
                "is_nullable": "NO",
                "character_maximum_length": None,
                "numeric_precision": 10,
                "numeric_scale": 0,
            },
            {
                "ordinal_position": 2,
                "column_name": "name",
                "data_type": "varchar",
                "is_nullable": "YES",
                "character_maximum_length": 255,
                "numeric_precision": None,
                "numeric_scale": None,
            },
        ]
        cols = conn.describe_table("orders")
        assert len(cols) == 2
        assert cols[0]["column_name"] == "id"
        assert cols[1]["data_type"] == "varchar"

    def test_describe_table_with_schema(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = [{"ordinal_position": 1, "column_name": "id",
                                    "data_type": "int", "is_nullable": "NO",
                                    "character_maximum_length": None,
                                    "numeric_precision": 10, "numeric_scale": 0}]
        cols = conn.describe_table("orders", schema="dbo")
        assert cols[0]["column_name"] == "id"


class TestTableExists:
    def test_table_exists_true(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = [{"ordinal_position": 1, "column_name": "id",
                                    "data_type": "int", "is_nullable": "NO",
                                    "character_maximum_length": None,
                                    "numeric_precision": 10, "numeric_scale": 0}]
        assert conn.table_exists("orders") is True

    def test_table_exists_false(self):
        conn = FakeCRUDConnector()
        conn._fetch_all_result = []
        assert conn.table_exists("nonexistent") is False
