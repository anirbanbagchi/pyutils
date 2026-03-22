"""
DataQualityChecker: in-memory data quality validation for ETL pipelines.

Validates lists of row dicts (as returned by connector CRUD methods or
ResultSet.to_dicts()) without requiring a live database connection or Spark.

Typical usage pattern:
    rows = conn.select("dbo.orders", limit=100_000)
    checker = DataQualityChecker(rows)
    report = checker.report()
    checker.assert_no_nulls(["order_id", "customer_id"])
    checker.assert_unique(["order_id"])
    checker.assert_row_count(min_rows=1)
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional, Set

logger = logging.getLogger(__name__)


class DataQualityError(Exception):
    """Raised when a data quality assertion fails."""


class DataQualityChecker:
    """
    Run data quality checks against a list of row dicts.

    Args:
        rows: List of column-keyed dicts, as returned by ``conn.select()``
              or ``ResultSet.to_dicts()``.

    Example:
        from pyutils.etl import DataQualityChecker

        rows = conn.select("dbo.orders")
        checker = DataQualityChecker(rows)

        # Get a full quality report
        report = checker.report()
        print(report)

        # Assert specific rules (raise DataQualityError on failure)
        checker.assert_no_nulls(["order_id", "customer_id"])
        checker.assert_unique(["order_id"])
        checker.assert_row_count(min_rows=1000)
        checker.assert_column_values("status", allowed={"ACTIVE", "CLOSED", "PENDING"})
    """

    def __init__(self, rows: List[Dict[str, Any]]) -> None:
        self._rows = rows

    # ------------------------------------------------------------------
    # Basic metrics
    # ------------------------------------------------------------------

    def row_count(self) -> int:
        """Return the number of rows."""
        return len(self._rows)

    def column_names(self) -> List[str]:
        """Return column names derived from the first row. Empty list for empty data."""
        if not self._rows:
            return []
        return list(self._rows[0].keys())

    def null_counts(self) -> Dict[str, int]:
        """
        Count null / None values per column.

        Returns:
            Dict mapping column name → count of null/None values.

        Example:
            nulls = checker.null_counts()
            # {"order_id": 0, "description": 142, "discount": 7}
        """
        counts: Dict[str, int] = {col: 0 for col in self.column_names()}
        for row in self._rows:
            for col, val in row.items():
                if val is None:
                    counts[col] = counts.get(col, 0) + 1
        return counts

    def null_rates(self) -> Dict[str, float]:
        """
        Null rate (0.0–1.0) per column.

        Returns:
            Dict mapping column name → fraction of rows where the value is null.
        """
        total = self.row_count()
        if total == 0:
            return {col: 0.0 for col in self.column_names()}
        return {col: cnt / total for col, cnt in self.null_counts().items()}

    def duplicate_count(self, columns: List[str]) -> int:
        """
        Count rows that have a duplicate key across ``columns``.

        Args:
            columns: Column names that together form the key.

        Returns:
            Number of rows that are NOT the first occurrence of their key.

        Example:
            dupes = checker.duplicate_count(["order_id"])
        """
        seen: Set[tuple] = set()
        dupes = 0
        for row in self._rows:
            key = tuple(row.get(col) for col in columns)
            if key in seen:
                dupes += 1
            else:
                seen.add(key)
        return dupes

    def column_stats(self, column: str) -> Dict[str, Any]:
        """
        Compute basic statistics for a numeric or string column.

        For numeric columns: min, max, mean, non_null_count.
        For non-numeric columns: distinct_count, top_value, non_null_count.

        Args:
            column: Column name.

        Returns:
            Dict with statistical summary.

        Example:
            stats = checker.column_stats("total")
            # {"column": "total", "type": "numeric", "min": 0.5, "max": 9999.0,
            #  "mean": 247.3, "non_null_count": 9982}
        """
        values = [row[column] for row in self._rows if row.get(column) is not None]
        non_null_count = len(values)

        # Try numeric path
        try:
            nums = [float(v) for v in values]
            return {
                "column": column,
                "type": "numeric",
                "non_null_count": non_null_count,
                "null_count": self.row_count() - non_null_count,
                "min": min(nums) if nums else None,
                "max": max(nums) if nums else None,
                "mean": sum(nums) / len(nums) if nums else None,
            }
        except (TypeError, ValueError):
            pass

        # String / categorical path
        from collections import Counter

        counter: Counter = Counter(str(v) for v in values)
        top_value, top_count = counter.most_common(1)[0] if counter else (None, 0)
        return {
            "column": column,
            "type": "categorical",
            "non_null_count": non_null_count,
            "null_count": self.row_count() - non_null_count,
            "distinct_count": len(counter),
            "top_value": top_value,
            "top_count": top_count,
        }

    def report(self) -> Dict[str, Any]:
        """
        Generate a full data quality report.

        Returns:
            Dict with keys:
                ``row_count``, ``column_count``, ``columns``,
                ``null_counts``, ``null_rates``

        Example:
            report = checker.report()
            # {
            #   "row_count": 9982,
            #   "column_count": 6,
            #   "columns": ["order_id", "customer_id", ...],
            #   "null_counts": {"order_id": 0, "description": 142},
            #   "null_rates":  {"order_id": 0.0, "description": 0.014},
            # }
        """
        return {
            "row_count": self.row_count(),
            "column_count": len(self.column_names()),
            "columns": self.column_names(),
            "null_counts": self.null_counts(),
            "null_rates": self.null_rates(),
        }

    # ------------------------------------------------------------------
    # Assertion helpers (raise DataQualityError on failure)
    # ------------------------------------------------------------------

    def assert_no_nulls(
        self,
        columns: Optional[List[str]] = None,
        *,
        label: str = "",
    ) -> "DataQualityChecker":
        """
        Assert that none of the specified columns contain null values.

        Args:
            columns: Column names to check. Defaults to all columns.
            label: Optional label for the error message (e.g. table name).

        Returns:
            self, for method chaining.

        Raises:
            DataQualityError: If any null is found.

        Example:
            checker.assert_no_nulls(["order_id", "customer_id"])
        """
        cols_to_check = columns or self.column_names()
        null_counts = self.null_counts()
        violations = {col: null_counts[col] for col in cols_to_check if null_counts.get(col, 0) > 0}
        if violations:
            prefix = f"[{label}] " if label else ""
            raise DataQualityError(
                f"{prefix}Null values found in required columns: {violations}"
            )
        return self

    def assert_unique(
        self,
        columns: List[str],
        *,
        label: str = "",
    ) -> "DataQualityChecker":
        """
        Assert that the combination of ``columns`` is unique across all rows.

        Args:
            columns: Columns that should form a unique key.
            label: Optional label for the error message.

        Returns:
            self, for method chaining.

        Raises:
            DataQualityError: If any duplicate key is found.

        Example:
            checker.assert_unique(["order_id"])
            checker.assert_unique(["customer_id", "product_id"])
        """
        dupes = self.duplicate_count(columns)
        if dupes > 0:
            prefix = f"[{label}] " if label else ""
            raise DataQualityError(
                f"{prefix}Found {dupes} duplicate rows on columns {columns}"
            )
        return self

    def assert_row_count(
        self,
        min_rows: Optional[int] = None,
        max_rows: Optional[int] = None,
        *,
        label: str = "",
    ) -> "DataQualityChecker":
        """
        Assert that the number of rows is within the specified bounds.

        Args:
            min_rows: Minimum acceptable row count (inclusive).
            max_rows: Maximum acceptable row count (inclusive).
            label: Optional label for the error message.

        Returns:
            self, for method chaining.

        Raises:
            DataQualityError: If row count is outside the bounds.

        Example:
            checker.assert_row_count(min_rows=1)              # must not be empty
            checker.assert_row_count(min_rows=100, max_rows=200_000)
        """
        count = self.row_count()
        prefix = f"[{label}] " if label else ""
        if min_rows is not None and count < min_rows:
            raise DataQualityError(
                f"{prefix}Row count {count} is below minimum {min_rows}"
            )
        if max_rows is not None and count > max_rows:
            raise DataQualityError(
                f"{prefix}Row count {count} exceeds maximum {max_rows}"
            )
        return self

    def assert_column_values(
        self,
        column: str,
        allowed: Set[Any],
        *,
        ignore_nulls: bool = True,
        label: str = "",
    ) -> "DataQualityChecker":
        """
        Assert that all non-null values in ``column`` are in ``allowed``.

        Args:
            column: Column name to validate.
            allowed: Set of acceptable values.
            ignore_nulls: Skip null values (default True). Set to False to
                          also reject nulls.
            label: Optional label for the error message.

        Returns:
            self, for method chaining.

        Raises:
            DataQualityError: If any out-of-range value is found.

        Example:
            checker.assert_column_values("status", allowed={"ACTIVE", "CLOSED"})
        """
        invalid: Set[Any] = set()
        for row in self._rows:
            val = row.get(column)
            if val is None:
                if not ignore_nulls:
                    invalid.add(None)
            elif val not in allowed:
                invalid.add(val)
        if invalid:
            prefix = f"[{label}] " if label else ""
            raise DataQualityError(
                f"{prefix}Column '{column}' contains invalid values: {invalid}. "
                f"Allowed: {allowed}"
            )
        return self

    def assert_no_duplicates(
        self,
        columns: List[str],
        *,
        label: str = "",
    ) -> "DataQualityChecker":
        """Alias for assert_unique(). Raises DataQualityError if duplicates exist."""
        return self.assert_unique(columns, label=label)

    def assert_referential_integrity(
        self,
        column: str,
        reference_values: Set[Any],
        *,
        ignore_nulls: bool = True,
        label: str = "",
    ) -> "DataQualityChecker":
        """
        Assert that all values in ``column`` exist in ``reference_values``.

        Useful for validating foreign-key relationships without a live DB
        connection — load the parent table's key set once, then check children.

        Args:
            column: Column name to validate (foreign key column).
            reference_values: Set of valid key values from the parent table.
            ignore_nulls: Skip null values (default True).
            label: Optional label for the error message.

        Returns:
            self, for method chaining.

        Raises:
            DataQualityError: If any value is not in ``reference_values``.

        Example:
            valid_customer_ids = set(conn.select("dbo.customers", columns=["id"]))
            checker.assert_referential_integrity("customer_id", valid_customer_ids)
        """
        invalid: Set[Any] = set()
        for row in self._rows:
            val = row.get(column)
            if val is None:
                if not ignore_nulls:
                    invalid.add(None)
            elif val not in reference_values:
                invalid.add(val)
        if invalid:
            prefix = f"[{label}] " if label else ""
            raise DataQualityError(
                f"{prefix}Column '{column}' contains {len(invalid)} value(s) not found "
                f"in reference set. Examples: {list(invalid)[:5]}"
            )
        return self

    def assert_value_range(
        self,
        column: str,
        min_val: Any = None,
        max_val: Any = None,
        *,
        ignore_nulls: bool = True,
        label: str = "",
    ) -> "DataQualityChecker":
        """
        Assert that all values in ``column`` fall within [min_val, max_val].

        Works with any comparable type: int, float, date, datetime, Decimal, str.

        Args:
            column: Column name to validate.
            min_val: Minimum acceptable value (inclusive). None means no lower bound.
            max_val: Maximum acceptable value (inclusive). None means no upper bound.
            ignore_nulls: Skip null values (default True).
            label: Optional label for the error message.

        Returns:
            self, for method chaining.

        Raises:
            DataQualityError: If any value is outside the specified range.

        Example:
            checker.assert_value_range("score", min_val=0, max_val=100)
            checker.assert_value_range("order_date", min_val=date(2020, 1, 1))
        """
        violations: List[Any] = []
        for row in self._rows:
            val = row.get(column)
            if val is None:
                if not ignore_nulls:
                    violations.append(val)
                continue
            if min_val is not None and val < min_val:
                violations.append(val)
            elif max_val is not None and val > max_val:
                violations.append(val)
        if violations:
            prefix = f"[{label}] " if label else ""
            bounds = []
            if min_val is not None:
                bounds.append(f">= {min_val}")
            if max_val is not None:
                bounds.append(f"<= {max_val}")
            raise DataQualityError(
                f"{prefix}Column '{column}' has {len(violations)} value(s) outside "
                f"range [{', '.join(bounds)}]. Examples: {violations[:5]}"
            )
        return self
