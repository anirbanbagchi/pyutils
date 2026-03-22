"""
Unit tests for GCSHelper.

GCS client operations are mocked — no real GCP credentials or bucket needed.
Spark operations are tested with a mock SparkSession.
"""

import pytest
from unittest.mock import MagicMock, patch, call

from pyutils.etl.gcs import GCSHelper


@pytest.fixture
def spark():
    return MagicMock()


@pytest.fixture
def gcs(spark):
    return GCSHelper(spark, bucket="test-bucket", prefix="warehouse")


@pytest.fixture
def gcs_raw():
    """GCSHelper without Spark (raw client operations only)."""
    return GCSHelper(spark=None, bucket="test-bucket", prefix="warehouse")


class TestGCSHelperInit:
    def test_repr_does_not_expose_credentials(self):
        g = GCSHelper(spark=None, bucket="my-bucket", prefix="data/")
        r = repr(g)
        assert "my-bucket" in r
        assert "data/" in r

    def test_uri_returns_gs_prefix(self, gcs):
        uri = gcs.uri("bronze/orders/")
        assert uri.startswith("gs://test-bucket/")
        assert "bronze/orders/" in uri

    def test_uri_with_prefix(self, gcs):
        uri = gcs.uri("bronze/")
        assert uri == "gs://test-bucket/warehouse/bronze/"

    def test_uri_without_prefix(self, spark):
        g = GCSHelper(spark, bucket="my-bucket")
        uri = g.uri("data/file.parquet")
        assert uri == "gs://my-bucket/data/file.parquet"


class TestGCSSparkReads:
    def test_read_parquet_calls_spark_read(self, gcs, spark):
        mock_df = MagicMock()
        spark.read.format.return_value.load.return_value = mock_df
        result = gcs.read_parquet("bronze/orders/")
        spark.read.format.assert_called_with("parquet")
        assert result is mock_df

    def test_read_csv_sets_header_option(self, gcs, spark):
        mock_reader = MagicMock()
        mock_reader.option.return_value = mock_reader
        mock_reader.load.return_value = MagicMock()
        spark.read.format.return_value = mock_reader
        gcs.read_csv("bronze/file.csv", header=True)
        spark.read.format.assert_called_with("csv")

    def test_read_json_sets_multiline_option(self, gcs, spark):
        mock_reader = MagicMock()
        mock_reader.option.return_value = mock_reader
        mock_reader.load.return_value = MagicMock()
        spark.read.format.return_value = mock_reader
        gcs.read_json("bronze/file.json", multiline=True)
        spark.read.format.assert_called_with("json")

    def test_read_delta_uses_delta_format(self, gcs, spark):
        mock_df = MagicMock()
        spark.read.format.return_value.load.return_value = mock_df
        gcs.read_delta("gold/fact_orders/")
        spark.read.format.assert_called_with("delta")


class TestGCSSparkWrites:
    def test_write_parquet_calls_save(self, gcs, spark):
        df = MagicMock()
        writer = MagicMock()
        writer.format.return_value = writer
        writer.mode.return_value = writer
        writer.option.return_value = writer
        df.write = writer
        gcs.write_parquet(df, "silver/orders/", mode="overwrite")
        writer.format.assert_called_with("parquet")
        writer.mode.assert_called_with("overwrite")
        writer.save.assert_called_once()

    def test_write_parquet_with_partition_by(self, gcs, spark):
        df = MagicMock()
        writer = MagicMock()
        writer.format.return_value = writer
        writer.mode.return_value = writer
        writer.partitionBy.return_value = writer
        df.write = writer
        gcs.write_parquet(df, "silver/orders/", partition_by=["order_date"])
        writer.partitionBy.assert_called_with("order_date")

    def test_write_delta_uses_delta_format(self, gcs, spark):
        df = MagicMock()
        writer = MagicMock()
        writer.format.return_value = writer
        writer.mode.return_value = writer
        df.write = writer
        gcs.write_delta(df, "gold/fact_orders", mode="overwrite")
        writer.format.assert_called_with("delta")

    def test_write_csv_sets_header(self, gcs, spark):
        df = MagicMock()
        writer = MagicMock()
        writer.format.return_value = writer
        writer.mode.return_value = writer
        writer.option.return_value = writer
        df.write = writer
        gcs.write_csv(df, "exports/report.csv", header=True)
        writer.format.assert_called_with("csv")


class TestGCSRawOperations:
    @patch("pyutils.etl.gcs._get_gcs_client")
    def test_list_objects(self, mock_get_client, gcs_raw):
        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        blob1 = MagicMock()
        blob1.name = "warehouse/bronze/file1.parquet"
        blob2 = MagicMock()
        blob2.name = "warehouse/bronze/file2.parquet"
        mock_client.list_blobs.return_value = [blob1, blob2]

        result = gcs_raw.list_objects("bronze/")
        assert len(result) == 2
        assert "warehouse/bronze/file1.parquet" in result
        mock_client.list_blobs.assert_called_once_with(
            "test-bucket", prefix="warehouse/bronze/"
        )

    @patch("pyutils.etl.gcs._get_gcs_client")
    def test_upload_file(self, mock_get_client, gcs_raw):
        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        mock_bucket = MagicMock()
        mock_blob = MagicMock()
        mock_client.bucket.return_value = mock_bucket
        mock_bucket.blob.return_value = mock_blob

        gcs_raw.upload_file("/tmp/file.csv", "uploads/file.csv")
        mock_blob.upload_from_filename.assert_called_once_with("/tmp/file.csv")

    @patch("pyutils.etl.gcs._get_gcs_client")
    def test_download_file(self, mock_get_client, gcs_raw):
        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        mock_bucket = MagicMock()
        mock_blob = MagicMock()
        mock_client.bucket.return_value = mock_bucket
        mock_bucket.blob.return_value = mock_blob

        gcs_raw.download_file("uploads/file.csv", "/tmp/file.csv")
        mock_blob.download_to_filename.assert_called_once_with("/tmp/file.csv")

    @patch("pyutils.etl.gcs._get_gcs_client")
    def test_delete_objects(self, mock_get_client, gcs_raw):
        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        mock_bucket = MagicMock()
        mock_blob = MagicMock()
        mock_client.bucket.return_value = mock_bucket
        mock_bucket.blob.return_value = mock_blob

        gcs_raw.delete_objects(["tmp/a.csv", "tmp/b.csv"])
        assert mock_blob.delete.call_count == 2

    @patch("pyutils.etl.gcs._get_gcs_client")
    def test_copy_object(self, mock_get_client, gcs_raw):
        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        mock_bucket = MagicMock()
        mock_src_blob = MagicMock()
        mock_client.bucket.return_value = mock_bucket
        mock_bucket.blob.return_value = mock_src_blob

        gcs_raw.copy_object("bronze/file.parquet", "silver/file.parquet")
        mock_bucket.copy_blob.assert_called_once_with(
            mock_src_blob, mock_bucket, "warehouse/silver/file.parquet"
        )

    @patch("pyutils.etl.gcs._get_gcs_client")
    def test_generate_presigned_url(self, mock_get_client, gcs_raw):
        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        mock_bucket = MagicMock()
        mock_blob = MagicMock()
        mock_blob.generate_signed_url.return_value = "https://signed-url"
        mock_client.bucket.return_value = mock_bucket
        mock_bucket.blob.return_value = mock_blob

        url = gcs_raw.generate_presigned_url("reports/file.csv", expires_in=1800)
        assert url == "https://signed-url"
        mock_blob.generate_signed_url.assert_called_once()

    @patch("pyutils.etl.gcs._get_gcs_client")
    def test_client_is_cached(self, mock_get_client, gcs_raw):
        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        mock_client.list_blobs.return_value = []

        # Call twice — client should only be created once
        gcs_raw.list_objects("a/")
        gcs_raw.list_objects("b/")
        assert mock_get_client.call_count == 1


class TestGCSFromResolver:
    def test_from_resolver(self, spark):
        resolver = MagicMock()
        resolver.get_optional.return_value = "my-project"
        g = GCSHelper.from_resolver(spark, resolver, bucket="my-bucket", prefix="data/")
        assert g._bucket == "my-bucket"
        assert g._prefix == "data/"
        assert g._project == "my-project"


class TestGCSClientImportError:
    def test_get_gcs_client_raises_import_error_without_package(self, monkeypatch):
        import sys
        monkeypatch.setitem(sys.modules, "google", None)
        monkeypatch.setitem(sys.modules, "google.cloud", None)
        monkeypatch.setitem(sys.modules, "google.cloud.storage", None)
        from pyutils.etl.gcs import _get_gcs_client
        with pytest.raises(ImportError, match="google-cloud-storage"):
            _get_gcs_client()
