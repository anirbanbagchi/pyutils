"""
Unit tests for ResultSet.
"""

import pytest

from pyutils.crud.result import ResultSet


SAMPLE_ROWS = [
    {"id": 1, "name": "Alice", "score": 95.5},
    {"id": 2, "name": "Bob", "score": 87.0},
    {"id": 3, "name": "Charlie", "score": 72.3},
]


class TestResultSet:
    def test_len(self):
        rs = ResultSet(SAMPLE_ROWS)
        assert len(rs) == 3

    def test_empty_is_falsy(self):
        assert not ResultSet([])

    def test_non_empty_is_truthy(self):
        assert ResultSet(SAMPLE_ROWS)

    def test_iter(self):
        rs = ResultSet(SAMPLE_ROWS)
        rows = list(rs)
        assert rows == SAMPLE_ROWS

    def test_to_dicts(self):
        rs = ResultSet(SAMPLE_ROWS)
        assert rs.to_dicts() == SAMPLE_ROWS

    def test_first_returns_first_row(self):
        rs = ResultSet(SAMPLE_ROWS)
        assert rs.first() == {"id": 1, "name": "Alice", "score": 95.5}

    def test_first_returns_none_for_empty(self):
        rs = ResultSet([])
        assert rs.first() is None

    def test_column_extracts_values(self):
        rs = ResultSet(SAMPLE_ROWS)
        assert rs.column("name") == ["Alice", "Bob", "Charlie"]

    def test_repr(self):
        rs = ResultSet(SAMPLE_ROWS)
        assert "3 rows" in repr(rs)

    def test_to_dataframe(self):
        pytest.importorskip("pandas")
        rs = ResultSet(SAMPLE_ROWS)
        df = rs.to_dataframe()
        assert list(df.columns) == ["id", "name", "score"]
        assert len(df) == 3

    def test_to_dataframe_raises_without_pandas(self, monkeypatch):
        import sys
        monkeypatch.setitem(sys.modules, "pandas", None)
        rs = ResultSet(SAMPLE_ROWS)
        with pytest.raises(ImportError, match="pandas"):
            rs.to_dataframe()

    def test_to_spark_dataframe_delegates_to_spark(self):
        from unittest.mock import MagicMock
        spark = MagicMock()
        expected_df = MagicMock()
        spark.createDataFrame.return_value = expected_df
        rs = ResultSet(SAMPLE_ROWS)
        result = rs.to_spark_dataframe(spark)
        spark.createDataFrame.assert_called_once()
        assert result is expected_df

    def test_to_spark_dataframe_empty_uses_schema(self):
        from unittest.mock import MagicMock
        spark = MagicMock()
        expected_df = MagicMock()
        spark.createDataFrame.return_value = expected_df
        schema = MagicMock()
        rs = ResultSet([])
        rs.to_spark_dataframe(spark, schema=schema)
        spark.createDataFrame.assert_called_once_with([], schema=schema)

    def test_to_json_returns_json_string(self):
        import json
        rs = ResultSet(SAMPLE_ROWS)
        result = rs.to_json()
        parsed = json.loads(result)
        assert parsed == SAMPLE_ROWS

    def test_to_json_with_indent(self):
        rs = ResultSet(SAMPLE_ROWS)
        result = rs.to_json(indent=2)
        assert "\n" in result  # indented JSON has newlines

    def test_to_json_serializes_non_json_types(self):
        import json
        from datetime import date
        rs = ResultSet([{"date": date(2026, 3, 21)}])
        result = rs.to_json()
        parsed = json.loads(result)
        assert parsed[0]["date"] == "2026-03-21"

    def test_to_json_empty_result_set(self):
        import json
        rs = ResultSet([])
        assert json.loads(rs.to_json()) == []
