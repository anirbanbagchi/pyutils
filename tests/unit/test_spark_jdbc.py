"""
Unit tests for SparkJDBCHelper factory methods and URL construction.
No live SparkSession is required — read/write calls are verified via mocks.
"""

from unittest.mock import MagicMock, call

import pytest

from pyutils.etl.spark_jdbc import SparkJDBCHelper


def make_spark():
    """Return a mock SparkSession."""
    spark = MagicMock()
    # Simulate fluent reader/writer chains
    reader = MagicMock()
    reader.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = MagicMock(name="DataFrame")
    spark.read = reader

    writer = MagicMock()
    writer.format.return_value = writer
    writer.option.return_value = writer
    writer.mode.return_value = writer
    writer.save.return_value = None
    # DataFrame.write returns writer
    df = MagicMock()
    df.write = writer
    return spark, df


class TestFactoryMethods:
    def test_for_mssql_url(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_mssql(
            spark, host="sql.example.com", database="mydb",
            username="sa", password="pass"
        )
        assert "sqlserver" in helper._url
        assert "sql.example.com" in helper._url
        assert "mydb" in helper._url
        assert helper._props["user"] == "sa"
        assert helper._props["driver"] == SparkJDBCHelper.DRIVERS["mssql"]

    def test_for_mysql_url(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_mysql(
            spark, host="mysql.example.com", database="db",
            username="u", password="p"
        )
        assert "mysql" in helper._url
        assert "3306" in helper._url
        assert helper._props["driver"] == SparkJDBCHelper.DRIVERS["mysql"]

    def test_for_postgres_url(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_postgres(
            spark, host="pg.example.com", database="db",
            username="u", password="p"
        )
        assert "postgresql" in helper._url
        assert "pg.example.com" in helper._url
        assert helper._props["driver"] == SparkJDBCHelper.DRIVERS["postgres"]

    def test_mssql_trust_cert_in_url(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_mssql(
            spark, host="h", database="d", username="u", password="p",
            trust_server_certificate=True,
        )
        assert "trustServerCertificate=true" in helper._url

    def test_custom_port(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_mssql(
            spark, host="h", database="d", username="u", password="p", port=1234
        )
        assert "1234" in helper._url


class TestFromResolver:
    def _make_resolver(self):
        resolver = MagicMock()
        resolver.get.side_effect = lambda key, env_var=None, default=None: {
            "host": "sql.test",
            "database": "mydb",
            "username": "user",
            "password": "pass",
            "port": "1433",
        }.get(key, default)
        return resolver

    def test_from_resolver_mssql(self):
        spark, _ = make_spark()
        resolver = self._make_resolver()
        helper = SparkJDBCHelper.from_resolver_mssql(spark, resolver)
        assert "sql.test" in helper._url
        assert "mydb" in helper._url

    def test_from_resolver_postgres(self):
        spark, _ = make_spark()
        resolver = MagicMock()
        resolver.get.side_effect = lambda key, env_var=None, default=None: {
            "host": "pg.test", "database": "pgdb",
            "username": "pguser", "password": "pgpass", "port": "5432",
        }.get(key, default)
        helper = SparkJDBCHelper.from_resolver_postgres(spark, resolver)
        assert "pg.test" in helper._url

    def test_from_resolver_mysql(self):
        spark, _ = make_spark()
        resolver = MagicMock()
        resolver.get.side_effect = lambda key, env_var=None, default=None: {
            "host": "mysql.test", "database": "mdb",
            "username": "mu", "password": "mp", "port": "3306",
        }.get(key, default)
        helper = SparkJDBCHelper.from_resolver_mysql(spark, resolver)
        assert "mysql.test" in helper._url


class TestReadTable:
    def test_read_table_simple(self):
        spark, _ = make_spark()
        reader = spark.read
        helper = SparkJDBCHelper.for_mssql(spark, "h", "d", "u", "p")
        helper.read_table("dbo.orders")
        reader.format.assert_called_once_with("jdbc")
        reader.load.assert_called_once()

    def test_read_table_with_partitions(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_mssql(spark, "h", "d", "u", "p")
        helper.read_table(
            "dbo.orders",
            num_partitions=4,
            partition_column="order_id",
            lower_bound=1,
            upper_bound=1_000_000,
        )
        # Verify partitionColumn option was set
        option_calls = [str(c) for c in spark.read.option.call_args_list]
        assert any("partitionColumn" in c for c in option_calls)

    def test_read_table_missing_bounds_raises(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_mssql(spark, "h", "d", "u", "p")
        with pytest.raises(ValueError, match="lower_bound"):
            helper.read_table("orders", num_partitions=4, partition_column="id")

    def test_read_query(self):
        spark, _ = make_spark()
        helper = SparkJDBCHelper.for_postgres(spark, "h", "d", "u", "p")
        helper.read_query("SELECT * FROM orders WHERE active = true")
        spark.read.load.assert_called_once()


class TestWriteTable:
    def test_write_table_append(self):
        spark, df = make_spark()
        helper = SparkJDBCHelper.for_mssql(spark, "h", "d", "u", "p")
        helper.write_table(df, "dbo.staging", mode="append")
        df.write.format.assert_called_once_with("jdbc")
        df.write.mode.assert_called_once_with("append")
        df.write.save.assert_called_once()

    def test_write_table_truncate_sets_property(self):
        spark, df = make_spark()
        helper = SparkJDBCHelper.for_mssql(spark, "h", "d", "u", "p")
        helper.write_table(df, "dbo.staging", mode="overwrite", truncate=True)
        option_calls = [str(c) for c in df.write.option.call_args_list]
        assert any("truncate" in c for c in option_calls)
