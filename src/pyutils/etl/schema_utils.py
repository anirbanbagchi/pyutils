"""
SchemaValidator: column-level schema comparison and enforcement for ETL pipelines.

Use this to validate that a dataset (list of row dicts or pandas/Spark DataFrame)
matches an expected schema — catching missing columns, extra columns, and
type mismatches before they cause silent data corruption downstream.

Typical usage:
    expected = {
        "order_id":   int,
        "customer_id": int,
        "total":      float,
        "status":     str,
        "created_at": str,
    }
    rows = conn.select("dbo.orders")
    validator = SchemaValidator(expected)
    validator.validate(rows)                           # raises on mismatch
    result = validator.validate_report(rows)           # returns a report dict
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional, Set, Type

logger = logging.getLogger(__name__)


class SchemaValidationError(Exception):
    """Raised when a dataset does not match the expected schema."""


class SchemaValidator:
    """
    Validate the schema of a dataset against an expected column → type mapping.

    Args:
        expected_schema: Dict mapping column name (str) to expected Python type.
            Supported types: ``int``, ``float``, ``str``, ``bool``.
            Use ``object`` or ``Any`` to skip type-checking for a column.
        strict: If True (default), fail on extra columns in the dataset.
                If False, only check that expected columns are present.

    Example:
        from pyutils.etl import SchemaValidator

        expected = {
            "order_id":    int,
            "customer_id": int,
            "total":       float,
            "status":      str,
        }
        validator = SchemaValidator(expected)

        rows = conn.select("dbo.orders")
        validator.validate(rows)                   # raises SchemaValidationError

        report = validator.validate_report(rows)   # returns dict, never raises
        if not report["valid"]:
            print(report["errors"])
    """

    _TYPE_ALIASES: Dict[str, Type] = {
        "int": int,
        "integer": int,
        "bigint": int,
        "smallint": int,
        "tinyint": int,
        "float": float,
        "double": float,
        "real": float,
        "decimal": float,
        "numeric": float,
        "varchar": str,
        "nvarchar": str,
        "char": str,
        "text": str,
        "ntext": str,
        "string": str,
        "bool": bool,
        "boolean": bool,
        "bit": bool,
    }

    def __init__(
        self,
        expected_schema: Dict[str, Any],
        strict: bool = True,
    ) -> None:
        self._schema = expected_schema
        self._strict = strict

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def validate(
        self,
        rows: List[Dict[str, Any]],
        *,
        label: str = "",
        sample_size: int = 100,
    ) -> None:
        """
        Validate ``rows`` against the expected schema.

        Checks are:
          - All expected columns are present in the data.
          - No extra columns exist (only when ``strict=True``).
          - Non-null values match the declared Python type (checked on a sample).

        Args:
            rows: List of column-keyed dicts.
            label: Optional label for error messages (e.g. table name).
            sample_size: Number of rows to type-check. Defaults to 100.

        Raises:
            SchemaValidationError: If the data does not match the schema.
        """
        report = self.validate_report(rows, label=label, sample_size=sample_size)
        if not report["valid"]:
            errors = "\n  • ".join(report["errors"])
            raise SchemaValidationError(
                f"Schema validation failed:\n  • {errors}"
            )

    def validate_report(
        self,
        rows: List[Dict[str, Any]],
        *,
        label: str = "",
        sample_size: int = 100,
    ) -> Dict[str, Any]:
        """
        Validate ``rows`` and return a report dict instead of raising.

        Args:
            rows: List of column-keyed dicts.
            label: Optional label for error messages.
            sample_size: Number of rows to type-check.

        Returns:
            Dict with keys:
                ``valid`` (bool), ``errors`` (List[str]),
                ``missing_columns`` (List[str]), ``extra_columns`` (List[str]),
                ``type_errors`` (List[str])
        """
        errors: List[str] = []
        missing_columns: List[str] = []
        extra_columns: List[str] = []
        type_errors: List[str] = []
        prefix = f"[{label}] " if label else ""

        if not rows:
            # No rows — can only check against expected schema for column presence
            # with an empty dataset we cannot infer actual columns
            return {
                "valid": True,
                "errors": [],
                "missing_columns": [],
                "extra_columns": [],
                "type_errors": [],
                "row_count": 0,
            }

        actual_columns: Set[str] = set(rows[0].keys())
        expected_columns: Set[str] = set(self._schema.keys())

        # Missing columns
        missing = expected_columns - actual_columns
        if missing:
            msg = f"{prefix}Missing expected columns: {sorted(missing)}"
            errors.append(msg)
            missing_columns = sorted(missing)

        # Extra columns (strict mode only)
        if self._strict:
            extra = actual_columns - expected_columns
            if extra:
                msg = f"{prefix}Unexpected extra columns: {sorted(extra)}"
                errors.append(msg)
                extra_columns = sorted(extra)

        # Type checking on a sample
        sample = rows[:sample_size]
        for col, expected_type in self._schema.items():
            if col not in actual_columns:
                continue  # already reported as missing
            if expected_type is object or expected_type is Any:
                continue  # skip type check
            col_errors = self._check_column_types(col, expected_type, sample, prefix)
            type_errors.extend(col_errors)
            errors.extend(col_errors)

        return {
            "valid": len(errors) == 0,
            "errors": errors,
            "missing_columns": missing_columns,
            "extra_columns": extra_columns,
            "type_errors": type_errors,
            "row_count": len(rows),
        }

    @classmethod
    def from_db_describe(
        cls,
        describe_rows: List[Dict[str, Any]],
        strict: bool = True,
    ) -> "SchemaValidator":
        """
        Build a SchemaValidator from the output of ``conn.describe_table()``.

        Translates SQL data types to Python types using ``_TYPE_ALIASES``.
        Unknown SQL types are mapped to ``str``.

        Args:
            describe_rows: Output of ``conn.describe_table(table)``.
            strict: Passed to SchemaValidator constructor.

        Returns:
            A ready-to-use SchemaValidator instance.

        Example:
            cols = conn.describe_table("orders", schema="dbo")
            validator = SchemaValidator.from_db_describe(cols)
            validator.validate(rows)
        """
        schema: Dict[str, Any] = {}
        for row in describe_rows:
            col_name = row.get("column_name") or row.get("COLUMN_NAME", "")
            data_type = str(row.get("data_type") or row.get("DATA_TYPE", "")).lower()
            py_type = cls._TYPE_ALIASES.get(data_type, str)
            schema[col_name] = py_type
        return cls(schema, strict=strict)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _check_column_types(
        self,
        column: str,
        expected_type: Any,
        sample: List[Dict[str, Any]],
        prefix: str,
    ) -> List[str]:
        errors: List[str] = []
        mismatches: List[str] = []
        for i, row in enumerate(sample):
            val = row.get(column)
            if val is None:
                continue  # nulls are allowed; use DataQualityChecker.assert_no_nulls for that
            if not isinstance(val, expected_type):
                mismatches.append(
                    f"row {i}: got {type(val).__name__!r} ({val!r}), expected {expected_type.__name__!r}"
                )
                if len(mismatches) >= 3:
                    break  # stop collecting after 3 examples

        if mismatches:
            errors.append(
                f"{prefix}Column '{column}' type mismatch — "
                + "; ".join(mismatches)
            )
        return errors

    def add_column(self, column: str, expected_type: Any) -> "SchemaValidator":
        """
        Add or update a column rule in-place.

        Returns:
            self, for method chaining.
        """
        self._schema[column] = expected_type
        return self

    def drop_column(self, column: str) -> "SchemaValidator":
        """
        Remove a column from the expected schema.

        Returns:
            self, for method chaining.
        """
        self._schema.pop(column, None)
        return self

    @property
    def columns(self) -> List[str]:
        """Sorted list of expected column names."""
        return sorted(self._schema.keys())
