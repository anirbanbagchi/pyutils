"""
ResultSet: a thin wrapper around a list of row dicts.

Provides convenience converters for the most common Databricks use cases:
pandas DataFrame, Spark DataFrame, and raw dict access.
"""

import json as _json
from typing import Any, Dict, Iterator, List, Optional


class ResultSet:
    """
    Wraps a list of column-keyed dicts returned by connector CRUD methods.

    Args:
        rows: List of row dicts as returned by fetch_all() or select().

    Example:
        result = ResultSet(conn.select("orders", limit=1000))
        df = result.to_dataframe()
        spark_df = result.to_spark_dataframe(spark)
    """

    def __init__(self, rows: List[Dict[str, Any]]) -> None:
        self._rows = rows

    def to_dicts(self) -> List[Dict[str, Any]]:
        """Return the raw list of row dicts."""
        return self._rows

    def to_dataframe(self) -> Any:
        """
        Convert to a pandas DataFrame.

        pandas is always available on Databricks Runtime clusters.
        For local development, install it with: pip install pyutils-de[pandas]

        Returns:
            pandas.DataFrame with one column per database column.

        Raises:
            ImportError: If pandas is not installed.
        """
        try:
            import pandas as pd  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "pandas is required for ResultSet.to_dataframe(). "
                "Install it with: pip install pyutils-de[pandas]"
            ) from exc
        return pd.DataFrame(self._rows)

    def to_spark_dataframe(self, spark: Any, schema: Any = None) -> Any:
        """
        Convert to a Spark DataFrame using an injected SparkSession.

        Requires a live SparkSession. On Databricks, pass the ``spark`` global.
        When a Spark schema is provided or pyspark is available, the conversion
        is done natively (no pandas round-trip). Falls back to pandas otherwise.

        Args:
            spark: An active SparkSession instance.
            schema: Optional ``pyspark.sql.types.StructType`` schema. When provided,
                    column types are enforced exactly. Useful to preserve integer /
                    decimal precision that Spark's inference may widen.

        Returns:
            pyspark.sql.DataFrame

        Example:
            result = ResultSet(conn.select("orders"))
            sdf = result.to_spark_dataframe(spark)
            sdf.createOrReplaceTempView("orders")

            # With explicit schema:
            from pyspark.sql.types import StructType, StructField, StringType, LongType
            schema = StructType([
                StructField("order_id", LongType()),
                StructField("status", StringType()),
            ])
            sdf = result.to_spark_dataframe(spark, schema=schema)
        """
        if not self._rows:
            # Return empty DataFrame; use schema if provided, else infer from empty list
            try:
                return spark.createDataFrame([], schema=schema)
            except Exception:
                pass

        # Prefer native pyspark path (Row-based, no pandas dependency)
        try:
            if schema is not None:
                return spark.createDataFrame(self._rows, schema=schema)
            # createDataFrame accepts List[Dict] directly in Spark 3+
            return spark.createDataFrame(self._rows)
        except Exception:
            pass

        # Fallback: pandas round-trip (Spark 2.x compatibility)
        pandas_df = self.to_dataframe()
        return spark.createDataFrame(pandas_df, schema=schema)

    def to_json(self, indent: Optional[int] = None) -> str:
        """
        Serialize the result set to a JSON string.

        Non-serializable values (e.g. ``datetime``, ``Decimal``) are converted
        to strings automatically.

        Args:
            indent: JSON indentation level. None produces compact JSON.

        Returns:
            JSON string of the row list.

        Example:
            print(ResultSet(rows).to_json(indent=2))
        """
        return _json.dumps(self._rows, indent=indent, default=str)

    def first(self) -> Optional[Dict[str, Any]]:
        """Return the first row as a dict, or None if the result set is empty."""
        return self._rows[0] if self._rows else None

    def column(self, name: str) -> List[Any]:
        """
        Extract all values for a single column.

        Args:
            name: Column name.

        Returns:
            List of values for the column, one per row.

        Example:
            order_ids = ResultSet(rows).column("order_id")
        """
        return [row[name] for row in self._rows]

    def __len__(self) -> int:
        return len(self._rows)

    def __iter__(self) -> Iterator[Dict[str, Any]]:
        return iter(self._rows)

    def __bool__(self) -> bool:
        return bool(self._rows)

    def __repr__(self) -> str:
        return f"ResultSet({len(self._rows)} rows)"
