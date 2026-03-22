"""
Unit tests for DataQualityChecker.
"""

import pytest

from pyutils.etl.data_quality import DataQualityChecker, DataQualityError


SAMPLE = [
    {"id": 1, "name": "Alice", "status": "ACTIVE", "score": 95.5},
    {"id": 2, "name": "Bob",   "status": "CLOSED", "score": 87.0},
    {"id": 3, "name": None,    "status": "ACTIVE", "score": None},
    {"id": 4, "name": "Dave",  "status": "ACTIVE", "score": 72.3},
    {"id": 4, "name": "Eve",   "status": "PENDING", "score": 60.0},  # duplicate id
]


class TestRowCount:
    def test_row_count(self):
        assert DataQualityChecker(SAMPLE).row_count() == 5

    def test_empty_row_count(self):
        assert DataQualityChecker([]).row_count() == 0


class TestColumnNames:
    def test_columns(self):
        checker = DataQualityChecker(SAMPLE)
        assert checker.column_names() == ["id", "name", "status", "score"]

    def test_empty_columns(self):
        assert DataQualityChecker([]).column_names() == []


class TestNullCounts:
    def test_null_counts(self):
        counts = DataQualityChecker(SAMPLE).null_counts()
        assert counts["name"] == 1
        assert counts["score"] == 1
        assert counts["id"] == 0

    def test_null_rates(self):
        rates = DataQualityChecker(SAMPLE).null_rates()
        assert rates["name"] == pytest.approx(1 / 5)
        assert rates["id"] == 0.0


class TestDuplicateCount:
    def test_duplicate_on_id(self):
        assert DataQualityChecker(SAMPLE).duplicate_count(["id"]) == 1

    def test_no_duplicates_on_status_score_combo(self):
        # All status+score combos are unique
        checker = DataQualityChecker([
            {"id": 1, "status": "A", "score": 1},
            {"id": 2, "status": "B", "score": 2},
        ])
        assert checker.duplicate_count(["status", "score"]) == 0


class TestColumnStats:
    def test_numeric_stats(self):
        stats = DataQualityChecker(SAMPLE).column_stats("score")
        assert stats["type"] == "numeric"
        assert stats["min"] == pytest.approx(60.0)
        assert stats["max"] == pytest.approx(95.5)
        assert stats["non_null_count"] == 4

    def test_categorical_stats(self):
        stats = DataQualityChecker(SAMPLE).column_stats("status")
        assert stats["type"] == "categorical"
        assert stats["distinct_count"] == 3
        assert stats["top_value"] == "ACTIVE"
        assert stats["top_count"] == 3


class TestReport:
    def test_report_keys(self):
        report = DataQualityChecker(SAMPLE).report()
        assert "row_count" in report
        assert "null_counts" in report
        assert "null_rates" in report
        assert report["row_count"] == 5


class TestAssertions:
    def test_assert_no_nulls_passes(self):
        checker = DataQualityChecker(SAMPLE)
        checker.assert_no_nulls(["id", "status"])  # no exception

    def test_assert_no_nulls_fails(self):
        checker = DataQualityChecker(SAMPLE)
        with pytest.raises(DataQualityError, match="name"):
            checker.assert_no_nulls(["name"])

    def test_assert_unique_passes(self):
        checker = DataQualityChecker(SAMPLE)
        checker.assert_unique(["id", "name"])  # combo is unique

    def test_assert_unique_fails(self):
        checker = DataQualityChecker(SAMPLE)
        with pytest.raises(DataQualityError, match="duplicate"):
            checker.assert_unique(["id"])

    def test_assert_row_count_passes(self):
        DataQualityChecker(SAMPLE).assert_row_count(min_rows=1, max_rows=10)

    def test_assert_row_count_too_few(self):
        with pytest.raises(DataQualityError, match="below minimum"):
            DataQualityChecker(SAMPLE).assert_row_count(min_rows=100)

    def test_assert_row_count_too_many(self):
        with pytest.raises(DataQualityError, match="exceeds maximum"):
            DataQualityChecker(SAMPLE).assert_row_count(max_rows=3)

    def test_assert_column_values_passes(self):
        DataQualityChecker(SAMPLE).assert_column_values(
            "status", allowed={"ACTIVE", "CLOSED", "PENDING"}
        )

    def test_assert_column_values_fails(self):
        with pytest.raises(DataQualityError, match="invalid values"):
            DataQualityChecker(SAMPLE).assert_column_values(
                "status", allowed={"ACTIVE", "CLOSED"}
            )

    def test_assert_no_duplicates_alias(self):
        with pytest.raises(DataQualityError):
            DataQualityChecker(SAMPLE).assert_no_duplicates(["id"])

    def test_chaining(self):
        checker = DataQualityChecker(SAMPLE)
        # Methods return self for chaining
        result = checker.assert_no_nulls(["id"]).assert_row_count(min_rows=1)
        assert result is checker

    def test_label_in_error_message(self):
        with pytest.raises(DataQualityError, match=r"\[my_table\]"):
            DataQualityChecker(SAMPLE).assert_no_nulls(["name"], label="my_table")


class TestAssertReferentialIntegrity:
    ROWS = [
        {"order_id": 1, "customer_id": 10},
        {"order_id": 2, "customer_id": 20},
        {"order_id": 3, "customer_id": 99},  # orphan
    ]

    def test_passes_when_all_fk_values_present(self):
        checker = DataQualityChecker(self.ROWS[:2])
        checker.assert_referential_integrity("customer_id", {10, 20})  # no exception

    def test_fails_when_orphan_present(self):
        checker = DataQualityChecker(self.ROWS)
        with pytest.raises(DataQualityError, match="customer_id"):
            checker.assert_referential_integrity("customer_id", {10, 20})

    def test_null_ignored_by_default(self):
        rows = [{"customer_id": None}, {"customer_id": 10}]
        DataQualityChecker(rows).assert_referential_integrity("customer_id", {10})

    def test_null_rejected_when_ignore_nulls_false(self):
        rows = [{"customer_id": None}]
        with pytest.raises(DataQualityError):
            DataQualityChecker(rows).assert_referential_integrity(
                "customer_id", {10}, ignore_nulls=False
            )

    def test_returns_self_for_chaining(self):
        checker = DataQualityChecker(self.ROWS[:2])
        result = checker.assert_referential_integrity("customer_id", {10, 20})
        assert result is checker

    def test_label_in_error_message(self):
        with pytest.raises(DataQualityError, match=r"\[orders\]"):
            DataQualityChecker(self.ROWS).assert_referential_integrity(
                "customer_id", {10, 20}, label="orders"
            )

    def test_error_message_shows_count_and_examples(self):
        with pytest.raises(DataQualityError, match="99"):
            DataQualityChecker(self.ROWS).assert_referential_integrity(
                "customer_id", {10, 20}
            )


class TestAssertValueRange:
    ROWS = [
        {"score": 0},
        {"score": 50},
        {"score": 100},
    ]

    def test_passes_within_range(self):
        DataQualityChecker(self.ROWS).assert_value_range("score", min_val=0, max_val=100)

    def test_fails_below_min(self):
        rows = [{"score": -1}]
        with pytest.raises(DataQualityError, match="score"):
            DataQualityChecker(rows).assert_value_range("score", min_val=0)

    def test_fails_above_max(self):
        rows = [{"score": 101}]
        with pytest.raises(DataQualityError, match="score"):
            DataQualityChecker(rows).assert_value_range("score", max_val=100)

    def test_null_ignored_by_default(self):
        rows = [{"score": None}, {"score": 50}]
        DataQualityChecker(rows).assert_value_range("score", min_val=0, max_val=100)

    def test_null_rejected_when_ignore_nulls_false(self):
        rows = [{"score": None}]
        with pytest.raises(DataQualityError):
            DataQualityChecker(rows).assert_value_range(
                "score", min_val=0, ignore_nulls=False
            )

    def test_returns_self_for_chaining(self):
        checker = DataQualityChecker(self.ROWS)
        result = checker.assert_value_range("score", min_val=0, max_val=100)
        assert result is checker

    def test_only_min_bound(self):
        DataQualityChecker(self.ROWS).assert_value_range("score", min_val=0)

    def test_only_max_bound(self):
        DataQualityChecker(self.ROWS).assert_value_range("score", max_val=100)

    def test_error_shows_example_values(self):
        rows = [{"score": 200}]
        with pytest.raises(DataQualityError, match="200"):
            DataQualityChecker(rows).assert_value_range("score", max_val=100)
