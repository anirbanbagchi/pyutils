"""
Unit tests for S3Helper and ADLSHelper.
No live cloud resources required — all Spark and boto3 calls are mocked.
"""

from unittest.mock import MagicMock, call, patch

import pytest

from pyutils.etl.storage import ADLSHelper, S3Helper


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_spark():
    spark = MagicMock()
    spark.conf = MagicMock()
    reader = MagicMock()
    reader.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = MagicMock(name="DataFrame")
    spark.read = reader

    writer = MagicMock()
    writer.format.return_value = writer
    writer.option.return_value = writer
    writer.mode.return_value = writer
    writer.partitionBy.return_value = writer
    writer.save.return_value = None
    writer.saveAsTable.return_value = None
    df = MagicMock()
    df.write = writer
    return spark, df


# ---------------------------------------------------------------------------
# S3Helper tests
# ---------------------------------------------------------------------------

class TestS3HelperURI:
    def test_uri_no_prefix(self):
        spark, _ = make_spark()
        s3 = S3Helper(spark, bucket="my-bucket")
        assert s3.uri("bronze/orders/") == "s3a://my-bucket/bronze/orders/"

    def test_uri_with_prefix(self):
        spark, _ = make_spark()
        s3 = S3Helper(spark, bucket="my-bucket", prefix="warehouse")
        uri = s3.uri("bronze/orders/")
        assert uri == "s3a://my-bucket/warehouse/bronze/orders/"

    def test_uri_strips_leading_slash(self):
        spark, _ = make_spark()
        s3 = S3Helper(spark, bucket="b", prefix="")
        assert s3.uri("/data/file.parquet") == "s3a://b/data/file.parquet"


class TestS3HelperFromResolver:
    def test_from_resolver(self):
        spark, _ = make_spark()
        resolver = MagicMock()
        resolver.get_optional.return_value = None
        resolver.get.return_value = "us-east-1"
        s3 = S3Helper.from_resolver(spark, resolver, bucket="my-bucket")
        assert s3._bucket == "my-bucket"
        assert s3._region == "us-east-1"


class TestS3HelperReads:
    def test_read_parquet_calls_spark(self):
        spark, _ = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.read_parquet("raw/data/")
        spark.read.format.assert_called_with("parquet")
        spark.read.load.assert_called_once()

    def test_read_csv_sets_options(self):
        spark, _ = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.read_csv("raw/file.csv", header=False, delimiter="|")
        option_calls = str(spark.read.option.call_args_list)
        assert "header" in option_calls
        assert "delimiter" in option_calls

    def test_read_json_multiline(self):
        spark, _ = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.read_json("raw/events.json", multiline=True)
        option_calls = str(spark.read.option.call_args_list)
        assert "multiline" in option_calls

    def test_read_delta(self):
        spark, _ = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.read_delta("gold/fact_orders/")
        spark.read.format.assert_called_with("delta")


class TestS3HelperWrites:
    def test_write_parquet_mode_overwrite(self):
        spark, df = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.write_parquet(df, "silver/orders/", mode="overwrite")
        df.write.format.assert_called_with("parquet")
        df.write.mode.assert_called_with("overwrite")
        df.write.save.assert_called_once()

    def test_write_parquet_with_partition(self):
        spark, df = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.write_parquet(df, "silver/orders/", partition_by=["order_date"])
        df.write.partitionBy.assert_called_with("order_date")

    def test_write_csv(self):
        spark, df = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.write_csv(df, "export/report.csv", delimiter=";")
        df.write.format.assert_called_with("csv")

    def test_write_delta(self):
        spark, df = make_spark()
        s3 = S3Helper(spark, bucket="b")
        s3.write_delta(df, "gold/dim_products/")
        df.write.format.assert_called_with("delta")


class TestS3HelperBoto3:
    @patch("boto3.client")
    def test_list_objects(self, mock_client_cls):
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        paginator = MagicMock()
        mock_client.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "data/file1.parquet"}, {"Key": "data/file2.parquet"}]}
        ]
        s3 = S3Helper(None, bucket="b")
        keys = s3.list_objects("data/", suffix=".parquet")
        assert len(keys) == 2
        assert all(k.endswith(".parquet") for k in keys)

    @patch("boto3.client")
    def test_upload_file(self, mock_client_cls):
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        s3 = S3Helper(None, bucket="b", prefix="warehouse")
        s3.upload_file("/tmp/report.csv", "exports/report.csv")
        mock_client.upload_file.assert_called_once_with(
            "/tmp/report.csv", "b", "warehouse/exports/report.csv"
        )

    @patch("boto3.client")
    def test_download_file(self, mock_client_cls):
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        s3 = S3Helper(None, bucket="b")
        s3.download_file("configs/pipeline.json", "/tmp/pipeline.json")
        mock_client.download_file.assert_called_once_with(
            "b", "configs/pipeline.json", "/tmp/pipeline.json"
        )

    @patch("boto3.client")
    def test_delete_objects(self, mock_client_cls):
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        paginator = MagicMock()
        mock_client.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "data/old.parquet"}]}
        ]
        s3 = S3Helper(None, bucket="b")
        count = s3.delete_objects("data/")
        assert count == 1
        mock_client.delete_objects.assert_called_once()


# ---------------------------------------------------------------------------
# ADLSHelper tests
# ---------------------------------------------------------------------------

class TestADLSHelperURI:
    def test_uri_no_prefix(self):
        spark, _ = make_spark()
        adls = ADLSHelper(spark, account="myaccount", container="datalake")
        uri = adls.uri("bronze/orders/")
        assert uri == "abfss://datalake@myaccount.dfs.core.windows.net/bronze/orders/"

    def test_uri_with_prefix(self):
        spark, _ = make_spark()
        adls = ADLSHelper(spark, account="myaccount", container="dl", prefix="warehouse")
        uri = adls.uri("bronze/orders/")
        assert "warehouse/bronze/orders/" in uri

    def test_abfss_scheme(self):
        spark, _ = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        assert adls.uri("path").startswith("abfss://")


class TestADLSHelperFromResolver:
    def test_from_resolver(self):
        spark, _ = make_spark()
        resolver = MagicMock()
        resolver.get_optional.return_value = None
        adls = ADLSHelper.from_resolver(
            spark, resolver, account="myacc", container="mycont"
        )
        assert adls._account == "myacc"
        assert adls._container == "mycont"


class TestADLSHelperReads:
    def test_read_parquet(self):
        spark, _ = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.read_parquet("bronze/orders/")
        spark.read.format.assert_called_with("parquet")
        spark.read.load.assert_called_once()

    def test_read_csv(self):
        spark, _ = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.read_csv("raw/data.csv", delimiter="\t")
        option_calls = str(spark.read.option.call_args_list)
        assert "delimiter" in option_calls

    def test_read_delta(self):
        spark, _ = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.read_delta("gold/dim/")
        spark.read.format.assert_called_with("delta")


class TestADLSHelperWrites:
    def test_write_parquet(self):
        spark, df = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.write_parquet(df, "silver/orders/")
        df.write.format.assert_called_with("parquet")
        df.write.save.assert_called_once()

    def test_write_delta_saves_and_registers(self):
        spark, df = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.write_delta(df, "gold/dim_products/", table_name="gold.dim_products")
        df.write.format.assert_called_with("delta")
        df.write.save.assert_called_once()
        spark.sql.assert_called_once()
        assert "CREATE TABLE" in spark.sql.call_args[0][0]

    def test_write_csv(self):
        spark, df = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.write_csv(df, "export/data.csv", delimiter="|")
        df.write.format.assert_called_with("csv")

    def test_write_json(self):
        spark, df = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.write_json(df, "raw/events/")
        df.write.format.assert_called_with("json")

    def test_write_parquet_with_partition(self):
        spark, df = make_spark()
        adls = ADLSHelper(spark, account="acc", container="cont")
        adls.write_parquet(df, "bronze/events/", partition_by=["event_date", "region"])
        df.write.partitionBy.assert_called_with("event_date", "region")
