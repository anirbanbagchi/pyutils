"""
Unit tests for DeltaHelper, PartitionedWriter, and SlowChangingDimension.

Delta Lake and PySpark are not available in the unit test environment,
so all Spark, DeltaTable, and pyspark.sql.functions calls are mocked via
sys.modules injection.
"""

import sys
from unittest.mock import MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# sys.modules mock for delta + pyspark (not installed in unit test env)
# ---------------------------------------------------------------------------

def make_spark():
    spark = MagicMock()
    spark.conf = MagicMock()
    spark.sparkContext = MagicMock()
    return spark


def make_df(schema_fields=None):
    df = MagicMock()
    writer = MagicMock()
    writer.format.return_value = writer
    writer.option.return_value = writer
    writer.mode.return_value = writer
    writer.partitionBy.return_value = writer
    writer.save.return_value = None
    writer.saveAsTable.return_value = None
    df.write = writer
    df.schema = MagicMock()
    df.schema.fields = schema_fields or []
    df.filter.return_value = df
    df.count.return_value = 5
    df.withColumn.return_value = df
    df.join.return_value = df
    return df


def _mock_delta_modules():
    """Return a dict to patch into sys.modules for delta + pyspark."""
    mock_delta_table = MagicMock()

    # Build a mock DeltaTable instance
    hist_row = MagicMock()
    hist_row.operationMetrics = {
        "numTargetRowsInserted": "5",
        "numTargetRowsUpdated": "10",
        "numTargetRowsDeleted": "0",
    }
    mock_instance = MagicMock()
    mock_instance.history.return_value.collect.return_value = [hist_row]
    merger = MagicMock()
    merger.whenMatchedUpdate.return_value = merger
    merger.whenMatchedUpdateAll.return_value = merger
    merger.whenNotMatchedInsertAll.return_value = merger
    merger.whenNotMatchedBySourceDelete.return_value = merger
    merger.execute.return_value = None
    mock_instance.alias.return_value.merge.return_value = merger
    mock_delta_table.forName.return_value = mock_instance
    mock_delta_table.return_value = mock_instance

    # pyspark.sql.functions mock
    mock_F = MagicMock()
    mock_F.col.return_value = MagicMock()
    mock_F.lit.return_value = MagicMock()

    mock_pyspark = MagicMock()
    mock_pyspark_sql = MagicMock()
    mock_pyspark_sql_functions = mock_F
    mock_pyspark_sql_types = MagicMock()

    mock_delta = MagicMock()
    mock_delta.tables = MagicMock()
    mock_delta.tables.DeltaTable = mock_delta_table

    return {
        "delta": mock_delta,
        "delta.tables": mock_delta.tables,
        "pyspark": mock_pyspark,
        "pyspark.sql": mock_pyspark_sql,
        "pyspark.sql.functions": mock_pyspark_sql_functions,
        "pyspark.sql.types": mock_pyspark_sql_types,
    }, mock_delta_table, mock_instance, merger


# ---------------------------------------------------------------------------
# DeltaHelper tests
# ---------------------------------------------------------------------------

class TestDeltaHelper:
    def test_merge_executes(self):
        mocks, mock_dt_cls, mock_instance, merger = _mock_delta_modules()
        with patch.dict(sys.modules, mocks):
            from pyutils.etl.delta import DeltaHelper
            spark = make_spark()
            df = make_df()

            helper = DeltaHelper(spark, "gold.dim_products")
            result = helper.merge(df, merge_keys=["product_id"])

            assert result["num_inserted"] == 5
            assert result["num_updated"] == 10
            assert result["num_deleted"] == 0
            mock_dt_cls.forName.assert_called_once_with(spark, "gold.dim_products")

    def test_merge_with_update_columns(self):
        mocks, mock_dt_cls, mock_instance, merger = _mock_delta_modules()
        with patch.dict(sys.modules, mocks):
            from importlib import reload
            import pyutils.etl.delta as delta_mod
            reload(delta_mod)
            from pyutils.etl.delta import DeltaHelper

            spark = make_spark()

            # DataFrame with named schema fields
            f1, f2 = MagicMock(), MagicMock()
            f1.name, f2.name = "product_id", "price"
            df = make_df(schema_fields=[f1, f2])

            helper = DeltaHelper(spark, "gold.dim")
            helper.merge(
                df,
                merge_keys=["product_id"],
                update_columns=["price"],
            )
            merger.whenMatchedUpdate.assert_called_once()

    def test_merge_with_delete_unmatched(self):
        mocks, mock_dt_cls, mock_instance, merger = _mock_delta_modules()
        with patch.dict(sys.modules, mocks):
            from importlib import reload
            import pyutils.etl.delta as delta_mod
            reload(delta_mod)
            from pyutils.etl.delta import DeltaHelper

            spark = make_spark()
            df = make_df()
            helper = DeltaHelper(spark, "gold.dim")
            helper.merge(df, merge_keys=["id"], delete_unmatched=True)
            merger.whenNotMatchedBySourceDelete.assert_called_once()

    def test_overwrite(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import DeltaHelper
        helper = DeltaHelper(spark, "gold.dim_products")
        helper.overwrite(df)
        df.write.format.assert_called_with("delta")
        df.write.mode.assert_called_with("overwrite")
        df.write.saveAsTable.assert_called_with("gold.dim_products")

    def test_append(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import DeltaHelper
        helper = DeltaHelper(spark, "gold.dim_products")
        helper.append(df)
        df.write.mode.assert_called_with("append")

    def test_vacuum(self):
        spark = make_spark()
        from pyutils.etl.delta import DeltaHelper
        helper = DeltaHelper(spark, "gold.dim_products")
        helper.vacuum(retention_hours=48)
        spark.sql.assert_called_once()
        assert "VACUUM" in spark.sql.call_args[0][0]
        assert "48" in spark.sql.call_args[0][0]

    def test_optimize_with_zorder(self):
        spark = make_spark()
        from pyutils.etl.delta import DeltaHelper
        helper = DeltaHelper(spark, "gold.dim")
        helper.optimize(z_order_by=["product_id", "category"])
        sql = spark.sql.call_args[0][0]
        assert "OPTIMIZE" in sql
        assert "ZORDER BY" in sql

    def test_optimize_without_zorder(self):
        spark = make_spark()
        from pyutils.etl.delta import DeltaHelper
        helper = DeltaHelper(spark, "gold.dim")
        helper.optimize()
        sql = spark.sql.call_args[0][0]
        assert "OPTIMIZE" in sql
        assert "ZORDER" not in sql


# ---------------------------------------------------------------------------
# PartitionedWriter tests
# ---------------------------------------------------------------------------

class TestPartitionedWriter:
    def test_write_delta_table(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "bronze.events", ["event_date"])
        writer.write(df, mode="overwrite")
        df.write.format.assert_called_with("delta")
        df.write.partitionBy.assert_called_with("event_date")

    def test_write_parquet_format(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "dbfs:/mnt/lake/events",
                                   ["event_date"], format="parquet")
        writer.write(df)
        df.write.format.assert_called_with("parquet")

    def test_write_with_replace_where(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "bronze.events", ["event_date"])
        writer.write(df, replace_where="event_date = '2026-03-21'")
        option_calls = str(df.write.option.call_args_list)
        assert "replaceWhere" in option_calls

    def test_write_path_uses_save(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "dbfs:/mnt/lake/events", ["date"])
        writer.write(df)
        df.write.save.assert_called_once()

    def test_write_table_uses_saveAsTable(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "bronze.events", ["date"])
        writer.write(df)
        df.write.saveAsTable.assert_called_with("bronze.events")

    def test_write_date_partition(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "bronze.events", ["event_date"])
        writer.write_date_partition(df, date="2026-03-21")
        option_calls = str(df.write.option.call_args_list)
        assert "2026-03-21" in option_calls

    def test_write_date_partition_custom_column(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "bronze.events", ["ts_date"])
        writer.write_date_partition(df, date="2026-03-21", date_column="ts_date")
        option_calls = str(df.write.option.call_args_list)
        assert "ts_date" in option_calls

    def test_write_incremental(self):
        from unittest.mock import patch, MagicMock
        spark = make_spark()
        df = make_df()
        df.filter.return_value = df  # filter returns the same mock df

        # Stub that supports comparison operators (Python 3.14 MagicMock no longer does)
        class FakeColumn:
            def __gt__(self, other):
                return FakeColumn()

        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "bronze.events", ["date"])
        with patch("pyspark.sql.functions.col", return_value=FakeColumn()):
            writer.write_incremental(df, "updated_at", "2026-03-20 00:00:00")
        df.filter.assert_called_once()

    def test_multi_partition_columns(self):
        spark = make_spark()
        df = make_df()
        from pyutils.etl.delta import PartitionedWriter
        writer = PartitionedWriter(spark, "bronze.events", ["region", "event_date"])
        writer.write(df)
        df.write.partitionBy.assert_called_with("region", "event_date")


# ---------------------------------------------------------------------------
# SlowChangingDimension tests
# ---------------------------------------------------------------------------

class TestSlowChangingDimension:
    def test_init_defaults(self):
        from pyutils.etl.delta import SlowChangingDimension
        scd = SlowChangingDimension(MagicMock(), "gold.dim_customers")
        assert scd._valid_from == "valid_from"
        assert scd._valid_to == "valid_to"
        assert scd._is_current == "is_current"
        assert scd._end_of_time == "9999-12-31"

    def test_custom_column_names(self):
        from pyutils.etl.delta import SlowChangingDimension
        scd = SlowChangingDimension(
            MagicMock(), "gold.dim",
            valid_from_col="start_date",
            valid_to_col="end_date",
            is_current_col="active",
            end_of_time="2099-12-31",
        )
        assert scd._valid_from == "start_date"
        assert scd._valid_to == "end_date"
        assert scd._is_current == "active"
        assert scd._end_of_time == "2099-12-31"

    def test_get_current_filters(self):
        mocks, *_ = _mock_delta_modules()
        with patch.dict(sys.modules, mocks):
            from importlib import reload
            import pyutils.etl.delta as delta_mod
            reload(delta_mod)
            from pyutils.etl.delta import SlowChangingDimension

            spark = make_spark()
            mock_table = MagicMock()
            spark.table.return_value = mock_table
            mock_table.filter.return_value = mock_table

            scd = SlowChangingDimension(spark, "gold.dim_customers")
            result = scd.get_current()
            mock_table.filter.assert_called_once()

    def test_get_history_orders_by_valid_from(self):
        mocks, *_ = _mock_delta_modules()
        with patch.dict(sys.modules, mocks):
            from importlib import reload
            import pyutils.etl.delta as delta_mod
            reload(delta_mod)
            from pyutils.etl.delta import SlowChangingDimension

            spark = make_spark()
            mock_table = MagicMock()
            spark.table.return_value = mock_table
            mock_table.filter.return_value = mock_table
            mock_table.orderBy.return_value = mock_table

            scd = SlowChangingDimension(spark, "gold.dim_customers")
            scd.get_history({"customer_id": 42})
            mock_table.orderBy.assert_called_once_with("valid_from")
