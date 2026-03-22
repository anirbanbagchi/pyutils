"""
Delta Lake ETL helpers for Databricks Lakehouse patterns.

Provides three complementary tools:

  DeltaHelper          — SCD Type 1 MERGE INTO (overwrite matching rows)
  PartitionedWriter    — Write Delta tables partitioned by date or arbitrary columns
  SlowChangingDimension — SCD Type 2 with valid_from / valid_to / is_current tracking

All classes require a live SparkSession and a Delta-enabled cluster.
Delta Lake is available by default on Databricks Runtime 7.0+.

Example — full SCD2 pipeline:
    from pyutils.etl import SlowChangingDimension

    scd = SlowChangingDimension(spark, "gold.dim_customers")
    scd.apply(
        source_df=new_customers_df,
        key_cols=["customer_id"],
        tracking_cols=["name", "email", "tier"],
    )
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

_PATH_PREFIXES = ("dbfs:", "s3a:", "s3:", "abfss:", "gs:", "wasbs:")


def _is_path(target: str) -> bool:
    """Return True if target looks like a file path rather than a table name."""
    return "/" in target or target.startswith(_PATH_PREFIXES)


class DeltaHelper:
    """
    SCD Type 1 MERGE INTO helper for Delta Lake.

    Overwrites matching rows (upsert semantics). Rows present in the source but
    not the target are inserted. Rows in the target but not the source are left
    unchanged. Use SlowChangingDimension for history-preserving (SCD2) semantics.

    Args:
        spark: Active SparkSession (always available on Databricks).
        target_table: Delta table name, e.g. ``"gold.dim_products"`` or a
                      DBFS path like ``"dbfs:/mnt/lake/gold/dim_products"``.

    Example:
        from pyutils.etl import DeltaHelper

        helper = DeltaHelper(spark, "gold.dim_products")
        helper.merge(
            source_df=new_products_df,
            merge_keys=["product_id"],
        )
    """

    def __init__(self, spark: Any, target_table: str) -> None:
        self._spark = spark
        self._target = target_table

    def merge(
        self,
        source_df: Any,
        merge_keys: List[str],
        update_columns: Optional[List[str]] = None,
        insert_all: bool = True,
        delete_unmatched: bool = False,
        source_alias: str = "source",
        target_alias: str = "target",
    ) -> Dict[str, int]:
        """
        Perform a Delta MERGE INTO (SCD Type 1 — overwrite on match).

        Args:
            source_df: Spark DataFrame containing new/updated rows.
            merge_keys: Column names used to match source rows to target rows.
            update_columns: Columns to update on match. Defaults to all non-key
                            columns in the source DataFrame.
            insert_all: If True (default), insert rows from source that have no
                        match in the target.
            delete_unmatched: If True, delete target rows that have no match in
                              source. Use with caution — this is a full sync.
            source_alias: Alias for the source table in generated SQL.
            target_alias: Alias for the target table in generated SQL.

        Returns:
            Dict with keys ``"num_inserted"``, ``"num_updated"``, ``"num_deleted"``.

        Example:
            counts = helper.merge(
                source_df=df,
                merge_keys=["product_id"],
                update_columns=["price", "description", "updated_at"],
            )
            print(counts)  # {"num_inserted": 12, "num_updated": 305, "num_deleted": 0}
        """
        from delta.tables import DeltaTable  # type: ignore[import]

        delta_table = DeltaTable.forName(self._spark, self._target)

        all_cols = [f.name for f in source_df.schema.fields]
        if update_columns is None:
            update_columns = [c for c in all_cols if c not in merge_keys]

        # ON condition
        on_condition = " AND ".join(
            f"{target_alias}.{k} = {source_alias}.{k}" for k in merge_keys
        )

        merger = (
            delta_table.alias(target_alias)
            .merge(source_df.alias(source_alias), on_condition)
        )

        if update_columns:
            update_map = {c: f"{source_alias}.{c}" for c in update_columns}
            merger = merger.whenMatchedUpdate(set=update_map)
        else:
            merger = merger.whenMatchedUpdateAll()

        if insert_all:
            merger = merger.whenNotMatchedInsertAll()

        if delete_unmatched:
            merger = merger.whenNotMatchedBySourceDelete()

        merger.execute()

        history = delta_table.history(1).collect()[0]
        op_metrics = history.operationMetrics or {}
        result = {
            "num_inserted": int(op_metrics.get("numTargetRowsInserted", 0)),
            "num_updated": int(op_metrics.get("numTargetRowsUpdated", 0)),
            "num_deleted": int(op_metrics.get("numTargetRowsDeleted", 0)),
        }
        logger.info(
            "MERGE INTO %s: inserted=%d updated=%d deleted=%d",
            self._target,
            result["num_inserted"],
            result["num_updated"],
            result["num_deleted"],
        )
        return result

    def overwrite(self, df: Any) -> None:
        """
        Overwrite the entire target Delta table with ``df``.

        Args:
            df: Spark DataFrame to write as the new table state.
        """
        df.write.format("delta").mode("overwrite").saveAsTable(self._target)
        logger.info("Overwritten Delta table: %s", self._target)

    def append(self, df: Any) -> None:
        """
        Append rows to the target Delta table.

        Args:
            df: Spark DataFrame rows to append.
        """
        df.write.format("delta").mode("append").saveAsTable(self._target)
        logger.info("Appended to Delta table: %s", self._target)

    def vacuum(self, retention_hours: int = 168) -> None:
        """
        Run VACUUM to delete old Delta files beyond ``retention_hours``.

        Default retention is 168 hours (7 days) — the Delta Lake minimum.

        Args:
            retention_hours: Hours of history to retain.
        """
        self._spark.sql(f"VACUUM {self._target} RETAIN {retention_hours} HOURS")
        logger.info("VACUUMed %s (retention: %dh)", self._target, retention_hours)

    def optimize(self, z_order_by: Optional[List[str]] = None) -> None:
        """
        Run OPTIMIZE (and optional ZORDER BY) on the target Delta table.

        Args:
            z_order_by: Columns to Z-order by. Improves data-skipping for
                        common filter columns. Requires Databricks Runtime 8+.
        """
        sql = f"OPTIMIZE {self._target}"
        if z_order_by:
            sql += " ZORDER BY (" + ", ".join(z_order_by) + ")"
        self._spark.sql(sql)
        logger.info("OPTIMIZEd %s (zorder: %s)", self._target, z_order_by)

    def describe_history(self, limit: int = 10) -> Any:
        """
        Return Delta transaction history as a Spark DataFrame.

        Args:
            limit: Maximum number of history entries to return (most recent first).

        Returns:
            pyspark.sql.DataFrame with Delta operation history.

        Example:
            history_df = helper.describe_history(limit=5)
            history_df.show()
        """
        return self._spark.sql(f"DESCRIBE HISTORY {self._target} LIMIT {limit}")

    def time_travel(
        self,
        version: Optional[int] = None,
        timestamp: Optional[str] = None,
    ) -> Any:
        """
        Read a historical version of the Delta table.

        Provide exactly one of ``version`` or ``timestamp``.

        Args:
            version: Delta commit version number (integer).
            timestamp: ISO timestamp string, e.g. ``"2026-03-01 00:00:00"``.

        Returns:
            pyspark.sql.DataFrame as of the specified version or timestamp.

        Raises:
            ValueError: If neither or both arguments are provided.

        Example:
            df_v5 = helper.time_travel(version=5)
            df_march = helper.time_travel(timestamp="2026-03-01")
        """
        if version is not None and timestamp is not None:
            raise ValueError("Provide exactly one of version or timestamp, not both.")
        if version is None and timestamp is None:
            raise ValueError("Must provide version or timestamp.")
        reader = self._spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", version)
        else:
            reader = reader.option("timestampAsOf", timestamp)
        return reader.table(self._target)

    def restore(
        self,
        version: Optional[int] = None,
        timestamp: Optional[str] = None,
    ) -> None:
        """
        Restore the Delta table to a previous version or timestamp.

        Provide exactly one of ``version`` or ``timestamp``.

        Args:
            version: Delta commit version number to restore to.
            timestamp: ISO timestamp to restore to, e.g. ``"2026-03-01"``.

        Raises:
            ValueError: If neither or both arguments are provided.

        Example:
            helper.restore(version=5)
            helper.restore(timestamp="2026-03-01 00:00:00")
        """
        if version is not None and timestamp is not None:
            raise ValueError("Provide exactly one of version or timestamp, not both.")
        if version is None and timestamp is None:
            raise ValueError("Must provide version or timestamp.")
        if version is not None:
            self._spark.sql(
                f"RESTORE TABLE {self._target} TO VERSION AS OF {version}"
            )
            logger.info("Restored %s to version %d", self._target, version)
        else:
            self._spark.sql(
                f"RESTORE TABLE {self._target} TO TIMESTAMP AS OF '{timestamp}'"
            )
            logger.info("Restored %s to timestamp %s", self._target, timestamp)


class PartitionedWriter:
    """
    Write Spark DataFrames to partitioned Delta (or Parquet) tables.

    Handles the common ETL pattern of writing data partitioned by date or
    business keys, automatically replacing only the affected partitions.

    Args:
        spark: Active SparkSession.
        target_table: Delta table name or file path (DBFS, S3, ADLS, GCS).
        partition_columns: Column names to partition by.
        format: Storage format — ``"delta"`` (default) or ``"parquet"``.
        is_path: If True, ``target_table`` is treated as a file path and
                 ``save()`` is used instead of ``saveAsTable()``. When None
                 (default), auto-detected from the target string.

    Example:
        from pyutils.etl import PartitionedWriter

        writer = PartitionedWriter(spark, "bronze.raw_events", ["event_date", "region"])
        writer.write(df, mode="overwrite")        # replace matching partitions
        writer.write(df, mode="append")           # add rows to existing partitions
        writer.write_date_partition(df, date="2026-03-21")  # write one date partition
    """

    def __init__(
        self,
        spark: Any,
        target_table: str,
        partition_columns: List[str],
        format: str = "delta",
        is_path: Optional[bool] = None,
    ) -> None:
        self._spark = spark
        self._target = target_table
        self._partition_cols = partition_columns
        self._format = format
        # Auto-detect or honour explicit flag
        if is_path is not None:
            self._is_path = is_path
        else:
            self._is_path = _is_path(target_table)

    def write(
        self,
        df: Any,
        mode: str = "overwrite",
        replace_where: Optional[str] = None,
    ) -> None:
        """
        Write ``df`` to the partitioned table.

        When ``mode="overwrite"`` and ``replace_where`` is set, only the
        matching partitions are replaced (Delta dynamic overwrite). Other
        partitions are left untouched.

        Args:
            df: Spark DataFrame to write.
            mode: Write mode — ``"overwrite"`` (default) or ``"append"``.
            replace_where: Optional partition filter for dynamic overwrite,
                e.g. ``"event_date = '2026-03-21'"`` or
                ``"event_date BETWEEN '2026-03-01' AND '2026-03-31'"``.

        Example:
            writer.write(daily_df, replace_where="event_date = '2026-03-21'")
        """
        w = df.write.format(self._format).partitionBy(*self._partition_cols)
        if replace_where and self._format == "delta":
            w = w.option("replaceWhere", replace_where)
        if self._is_path:
            w.mode(mode).save(self._target)
        else:
            w.mode(mode).saveAsTable(self._target)
        logger.info(
            "Wrote to %s (format=%s, mode=%s, partitions=%s, filter=%s)",
            self._target, self._format, mode, self._partition_cols, replace_where,
        )

    def write_date_partition(
        self,
        df: Any,
        date: str,
        date_column: Optional[str] = None,
    ) -> None:
        """
        Write a single date partition, replacing any existing data for that date.

        Args:
            df: Spark DataFrame for this date.
            date: ISO date string, e.g. ``"2026-03-21"``.
            date_column: Name of the date partition column. Defaults to the first
                         element of ``partition_columns``.

        Example:
            writer.write_date_partition(df, date="2026-03-21")
        """
        col = date_column or self._partition_cols[0]
        self.write(df, mode="overwrite", replace_where=f"{col} = '{date}'")

    def write_incremental(
        self,
        df: Any,
        watermark_column: str,
        watermark_value: Any,
    ) -> None:
        """
        Append rows newer than ``watermark_value`` in ``watermark_column``.

        Uses the PySpark Column API to avoid SQL injection.

        Args:
            df: Full or incremental source DataFrame.
            watermark_column: Column to filter on (e.g. ``"updated_at"``).
            watermark_value: Only rows with ``watermark_column > watermark_value``
                             are written (e.g. a timestamp string or numeric value).

        Example:
            writer.write_incremental(df, "updated_at", "2026-03-20 00:00:00")
        """
        from pyspark.sql import functions as F  # type: ignore[import]

        incremental = df.filter(F.col(watermark_column) > watermark_value)
        self.write(incremental, mode="append")
        logger.info(
            "Incremental write to %s (watermark: %s > %s)",
            self._target, watermark_column, watermark_value,
        )

    def write_streaming(
        self,
        df: Any,
        checkpoint_path: str,
        output_mode: str = "append",
        trigger_once: bool = False,
    ) -> Any:
        """
        Write a Spark Structured Streaming DataFrame to the partitioned table.

        Args:
            df: Streaming Spark DataFrame (``isStreaming == True``).
            checkpoint_path: Path for Spark streaming checkpoint metadata,
                e.g. ``"dbfs:/checkpoints/bronze_events"``.
            output_mode: Streaming output mode — ``"append"`` (default),
                ``"complete"``, or ``"update"``.
            trigger_once: If True, process all available data once and stop
                          (``trigger(once=True)``). Useful for scheduled batch runs.

        Returns:
            A ``StreamingQuery`` object.

        Example:
            query = writer.write_streaming(
                streaming_df,
                checkpoint_path="dbfs:/checkpoints/events",
                trigger_once=True,
            )
            query.awaitTermination()
        """
        writer = (
            df.writeStream
            .format(self._format)
            .partitionBy(*self._partition_cols)
            .option("checkpointLocation", checkpoint_path)
            .outputMode(output_mode)
        )
        if trigger_once:
            writer = writer.trigger(once=True)
        if self._is_path:
            query = writer.start(self._target)
        else:
            query = writer.toTable(self._target)
        logger.info(
            "Started streaming write to %s (mode=%s, once=%s)",
            self._target, output_mode, trigger_once,
        )
        return query


class SlowChangingDimension:
    """
    SCD Type 2 implementation using Delta Lake MERGE.

    Tracks the full history of dimension changes by:
      - Adding a new row whenever tracked columns change (with new valid_from)
      - Closing the previous row by setting valid_to and is_current = False
      - Keeping unchanged rows untouched

    Requires Delta Lake (pre-installed on Databricks Runtime 7+).

    Args:
        spark: Active SparkSession.
        target_table: Delta table name, e.g. ``"gold.dim_customers"``.
        valid_from_col: Name of the start-of-validity column (default ``"valid_from"``).
        valid_to_col: Name of the end-of-validity column (default ``"valid_to"``).
        is_current_col: Name of the current-record flag (default ``"is_current"``).
        end_of_time: Sentinel value used for ``valid_to`` on current rows.
                     Defaults to ``"9999-12-31"``.

    Example:
        from pyutils.etl import SlowChangingDimension

        scd = SlowChangingDimension(spark, "gold.dim_customers")
        scd.apply(
            source_df=new_customers_df,
            key_cols=["customer_id"],
            tracking_cols=["name", "email", "tier"],
        )
    """

    def __init__(
        self,
        spark: Any,
        target_table: str,
        valid_from_col: str = "valid_from",
        valid_to_col: str = "valid_to",
        is_current_col: str = "is_current",
        end_of_time: str = "9999-12-31",
    ) -> None:
        self._spark = spark
        self._target = target_table
        self._valid_from = valid_from_col
        self._valid_to = valid_to_col
        self._is_current = is_current_col
        self._end_of_time = end_of_time

    def apply(
        self,
        source_df: Any,
        key_cols: List[str],
        tracking_cols: List[str],
        effective_date: Optional[str] = None,
    ) -> Dict[str, int]:
        """
        Apply SCD2 changes from ``source_df`` to the target Delta table.

        Algorithm:
          1. Join source to current target rows on ``key_cols``.
          2. Pass 1 — MERGE to expire old rows where tracked columns changed.
          3. Pass 2 — INSERT new rows for changed records and brand-new records.
          4. Leave unchanged rows untouched.

        Args:
            source_df: DataFrame with new values. Must contain ``key_cols``
                       and ``tracking_cols``.
            key_cols: Business key columns that identify a dimension member.
            tracking_cols: Columns whose changes trigger a new SCD2 record.
            effective_date: ISO date string for valid_from on new rows.
                            Defaults to today (UTC).

        Returns:
            Dict with keys ``"new_records"`` and ``"expired_records"``.

        Example:
            scd.apply(
                source_df=spark.read.table("staging.customers"),
                key_cols=["customer_id"],
                tracking_cols=["name", "email", "tier"],
                effective_date="2026-03-21",
            )
        """
        from delta.tables import DeltaTable  # type: ignore[import]
        from pyspark.sql import functions as F  # type: ignore[import]

        today = effective_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")

        source_alias = "source"
        target_alias = "target"

        # ON clause: match on business key AND is_current = true
        on_clause = " AND ".join(
            f"{target_alias}.{k} = {source_alias}.{k}" for k in key_cols
        )
        on_clause += f" AND {target_alias}.{self._is_current} = true"

        # Condition: any tracked column has changed value
        changed_condition = " OR ".join(
            f"source.{c} != target.{c}" for c in tracking_cols
        )

        # Build new rows with SCD2 columns added
        new_rows = source_df.withColumn(self._valid_from, F.lit(today))
        new_rows = new_rows.withColumn(self._valid_to, F.lit(self._end_of_time))
        new_rows = new_rows.withColumn(self._is_current, F.lit(True))

        # Track row count before changes
        try:
            before_count = self._spark.table(self._target).count()
        except Exception:
            before_count = 0

        # Pass 1: Expire rows where tracked columns changed
        expire_update = {
            self._valid_to: F.lit(today),
            self._is_current: F.lit(False),
        }
        delta_table = DeltaTable.forName(self._spark, self._target)
        (
            delta_table.alias(target_alias)
            .merge(
                new_rows.alias(source_alias),
                f"{on_clause} AND ({changed_condition})",
            )
            .whenMatchedUpdate(set=expire_update)
            .execute()
        )

        # Capture expired count from Delta history
        try:
            exp_history = DeltaTable.forName(
                self._spark, self._target
            ).history(1).collect()[0]
            exp_metrics = exp_history.operationMetrics or {}
            expired_count = int(exp_metrics.get("numTargetRowsUpdated", 0))
        except Exception:
            expired_count = 0

        # Pass 2: Insert new rows for changed records and brand-new records
        # Exclude source rows that already have a current record dated today
        # (i.e., rows that were unchanged and already current)
        existing_current = (
            self._spark.table(self._target)
            .filter(
                (F.col(self._is_current) == True) &  # noqa: E712
                (F.col(self._valid_from) == today)
            )
            .select(*key_cols)
        )

        rows_to_insert = new_rows.join(
            existing_current,
            on=key_cols,
            how="left_anti",
        )

        rows_to_insert.write.format("delta").mode("append").saveAsTable(self._target)

        try:
            after_count = self._spark.table(self._target).count()
        except Exception:
            after_count = before_count

        new_records = max(0, after_count - before_count)
        logger.info(
            "SCD2 applied to %s: +%d new records, %d expired, effective_date=%s",
            self._target, new_records, expired_count, today,
        )
        return {"new_records": new_records, "expired_records": expired_count}

    def get_current(self) -> Any:
        """
        Return a Spark DataFrame of only the current (active) dimension rows.

        Returns:
            pyspark.sql.DataFrame filtered to ``is_current = True``.
        """
        from pyspark.sql import functions as F  # type: ignore[import]

        return (
            self._spark.table(self._target)
            .filter(F.col(self._is_current) == True)  # noqa: E712
        )

    def get_history(self, key_values: Dict[str, Any]) -> Any:
        """
        Return the full history for a single dimension member.

        Args:
            key_values: Dict mapping key column names to their values,
                        e.g. ``{"customer_id": 42}``.

        Returns:
            pyspark.sql.DataFrame ordered by ``valid_from`` ascending.

        Example:
            history = scd.get_history({"customer_id": 42})
            history.show()
        """
        from pyspark.sql import functions as F  # type: ignore[import]

        df = self._spark.table(self._target)
        for col, val in key_values.items():
            df = df.filter(F.col(col) == val)
        return df.orderBy(self._valid_from)
