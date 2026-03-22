"""
GCSHelper: read/write data on Google Cloud Storage using Spark or google-cloud-storage.

Provides a consistent read/write interface mirroring S3Helper and ADLSHelper,
with support for Parquet, CSV, JSON, and Delta formats via Spark, plus raw
object operations via the ``google-cloud-storage`` client library.

Spark reads/writes use ``gs://`` URIs and require the GCS connector JAR on the
cluster (``com.google.cloud.bigdataoss:gcs-connector``), which is pre-installed
on Databricks clusters with GCS mount support.

Install:
    pip install pyutils-de[gcs]
    # or: pip install google-cloud-storage>=2.0

Example:
    from pyutils.etl import GCSHelper

    gcs = GCSHelper(spark, bucket="my-datalake", prefix="warehouse/")
    df = gcs.read_parquet("bronze/orders/2026-03-21/")
    gcs.write_delta(df, "gold/fact_orders", mode="overwrite")

    # Raw object operations (no Spark required)
    gcs_raw = GCSHelper(spark=None, bucket="my-datalake")
    gcs_raw.upload_file("local_file.csv", "uploads/file.csv")
    objects = gcs_raw.list_objects("uploads/")
"""

from __future__ import annotations

import logging
from typing import Any, List, Optional

logger = logging.getLogger(__name__)


def _get_gcs_client(credentials: Optional[Any] = None) -> Any:
    """Import and return a google.cloud.storage.Client. Raises ImportError if not installed."""
    try:
        from google.cloud import storage  # type: ignore[import]
    except ImportError as exc:
        raise ImportError(
            "google-cloud-storage is required for GCSHelper raw operations. "
            "Install it with: pip install pyutils-de[gcs]"
        ) from exc
    if credentials is not None:
        return storage.Client(credentials=credentials)
    return storage.Client()


class GCSHelper:
    """
    Read and write data on Google Cloud Storage using Spark or google-cloud-storage.

    Args:
        spark: Active SparkSession (required for Spark-based reads/writes).
               Pass None to use raw GCS client operations only.
        bucket: GCS bucket name (without ``gs://`` prefix).
        prefix: Optional path prefix applied to all operations, e.g. ``"warehouse/"``.
        credentials: Optional ``google.oauth2.credentials.Credentials`` or service account
                     object. When None, uses Application Default Credentials (ADC).
        project: Optional GCP project ID. Inferred from ADC when None.

    Example:
        gcs = GCSHelper(spark, bucket="my-datalake", prefix="warehouse/")
        df = gcs.read_parquet("bronze/orders/")
        gcs.write_parquet(df, "silver/orders/", mode="overwrite")
    """

    def __init__(
        self,
        spark: Optional[Any],
        bucket: str,
        prefix: str = "",
        credentials: Optional[Any] = None,
        project: Optional[str] = None,
    ) -> None:
        self._spark = spark
        self._bucket = bucket
        self._prefix = prefix.lstrip("/")
        self._credentials = credentials
        self._project = project
        self._client: Optional[Any] = None  # lazy GCS client cache

    def __repr__(self) -> str:
        return f"GCSHelper(bucket={self._bucket!r}, prefix={self._prefix!r})"

    @classmethod
    def from_resolver(
        cls,
        spark: Any,
        resolver: Any,
        bucket: str,
        prefix: str = "",
    ) -> "GCSHelper":
        """
        Build a GCSHelper from a CredentialResolver.

        Resolves ``project`` from Databricks Secrets or environment variables.
        GCS credentials are typically provided via Application Default Credentials
        (ADC) on GCP or Databricks clusters with Workload Identity configured.

        Args:
            spark: Active SparkSession.
            resolver: CredentialResolver instance.
            bucket: GCS bucket name.
            prefix: Optional path prefix.

        Example:
            resolver = CredentialResolver(scope="myapp", prefix="gcs_", dbutils=dbutils)
            gcs = GCSHelper.from_resolver(spark, resolver, bucket="my-datalake")
        """
        project = resolver.get_optional("project", env_var="GOOGLE_CLOUD_PROJECT")
        return cls(spark=spark, bucket=bucket, prefix=prefix, project=project)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _gcs_client(self) -> Any:
        """Return a cached google.cloud.storage.Client."""
        if self._client is None:
            self._client = _get_gcs_client(self._credentials)
        return self._client

    def _gs_uri(self, path: str) -> str:
        """Build a full ``gs://`` URI from a relative path."""
        full_path = (self._prefix + "/" + path.lstrip("/")).lstrip("/")
        return f"gs://{self._bucket}/{full_path}"

    def _full_key(self, path: str) -> str:
        """Return the full GCS object key (bucket-relative path)."""
        return (self._prefix + "/" + path.lstrip("/")).lstrip("/")

    def uri(self, path: str) -> str:
        """
        Return the full ``gs://`` URI for ``path``.

        Args:
            path: Relative path within the bucket/prefix.

        Returns:
            Full ``gs://`` URI string.

        Example:
            gcs.uri("bronze/orders/")  # "gs://my-datalake/warehouse/bronze/orders/"
        """
        return self._gs_uri(path)

    # ------------------------------------------------------------------
    # Spark reads
    # ------------------------------------------------------------------

    def read_parquet(self, path: str, **options: Any) -> Any:
        """
        Read Parquet files from GCS into a Spark DataFrame.

        Args:
            path: Relative path (folder or file) within the bucket/prefix.
            **options: Extra Spark reader options (e.g. ``mergeSchema=True``).

        Returns:
            pyspark.sql.DataFrame

        Example:
            df = gcs.read_parquet("bronze/orders/2026-03-21/")
        """
        uri = self._gs_uri(path)
        reader = self._spark.read.format("parquet")
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("GCS read parquet: %s", uri)
        return reader.load(uri)

    def read_csv(
        self,
        path: str,
        header: bool = True,
        infer_schema: bool = True,
        delimiter: str = ",",
        **options: Any,
    ) -> Any:
        """
        Read CSV files from GCS into a Spark DataFrame.

        Args:
            path: Relative path within the bucket/prefix.
            header: Whether the first row is a header (default True).
            infer_schema: Auto-detect column types (default True).
            delimiter: Field delimiter (default ``","``).
            **options: Extra Spark reader options.

        Returns:
            pyspark.sql.DataFrame
        """
        uri = self._gs_uri(path)
        reader = (
            self._spark.read.format("csv")
            .option("header", str(header).lower())
            .option("inferSchema", str(infer_schema).lower())
            .option("delimiter", delimiter)
        )
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("GCS read csv: %s", uri)
        return reader.load(uri)

    def read_json(self, path: str, multiline: bool = False, **options: Any) -> Any:
        """
        Read JSON files from GCS into a Spark DataFrame.

        Args:
            path: Relative path within the bucket/prefix.
            multiline: Set True for JSON files where each document spans
                       multiple lines (default False — one JSON object per line).
            **options: Extra Spark reader options.

        Returns:
            pyspark.sql.DataFrame
        """
        uri = self._gs_uri(path)
        reader = (
            self._spark.read.format("json")
            .option("multiline", str(multiline).lower())
        )
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("GCS read json: %s", uri)
        return reader.load(uri)

    def read_delta(self, path: str, **options: Any) -> Any:
        """
        Read a Delta table stored on GCS.

        Args:
            path: Relative path to the Delta table root within the bucket/prefix.
            **options: Extra Spark reader options.

        Returns:
            pyspark.sql.DataFrame
        """
        uri = self._gs_uri(path)
        reader = self._spark.read.format("delta")
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("GCS read delta: %s", uri)
        return reader.load(uri)

    # ------------------------------------------------------------------
    # Spark writes
    # ------------------------------------------------------------------

    def write_parquet(
        self,
        df: Any,
        path: str,
        mode: str = "append",
        partition_by: Optional[List[str]] = None,
        **options: Any,
    ) -> None:
        """
        Write a Spark DataFrame to GCS as Parquet.

        Args:
            df: Spark DataFrame to write.
            path: Relative destination path within the bucket/prefix.
            mode: Spark write mode — ``"append"``, ``"overwrite"``, ``"ignore"``,
                  ``"error"`` (default ``"append"``).
            partition_by: Optional list of columns to partition by.
            **options: Extra Spark writer options.

        Example:
            gcs.write_parquet(df, "silver/orders/", mode="overwrite")
        """
        uri = self._gs_uri(path)
        writer = df.write.format("parquet").mode(mode)
        for k, v in options.items():
            writer = writer.option(k, v)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        logger.info("GCS write parquet: %s (mode=%s)", uri, mode)
        writer.save(uri)

    def write_csv(
        self,
        df: Any,
        path: str,
        mode: str = "append",
        header: bool = True,
        **options: Any,
    ) -> None:
        """
        Write a Spark DataFrame to GCS as CSV.

        Args:
            df: Spark DataFrame to write.
            path: Relative destination path within the bucket/prefix.
            mode: Spark write mode (default ``"append"``).
            header: Write column names as first row (default True).
            **options: Extra Spark writer options.
        """
        uri = self._gs_uri(path)
        writer = (
            df.write.format("csv")
            .mode(mode)
            .option("header", str(header).lower())
        )
        for k, v in options.items():
            writer = writer.option(k, v)
        logger.info("GCS write csv: %s (mode=%s)", uri, mode)
        writer.save(uri)

    def write_json(self, df: Any, path: str, mode: str = "append", **options: Any) -> None:
        """
        Write a Spark DataFrame to GCS as JSON (one JSON object per line).

        Args:
            df: Spark DataFrame to write.
            path: Relative destination path within the bucket/prefix.
            mode: Spark write mode (default ``"append"``).
            **options: Extra Spark writer options.
        """
        uri = self._gs_uri(path)
        writer = df.write.format("json").mode(mode)
        for k, v in options.items():
            writer = writer.option(k, v)
        logger.info("GCS write json: %s (mode=%s)", uri, mode)
        writer.save(uri)

    def write_delta(
        self,
        df: Any,
        path: str,
        mode: str = "append",
        partition_by: Optional[List[str]] = None,
        **options: Any,
    ) -> None:
        """
        Write a Spark DataFrame to GCS as a Delta table.

        Requires the Delta Lake package on the cluster.

        Args:
            df: Spark DataFrame to write.
            path: Relative destination path (Delta table root) within the bucket/prefix.
            mode: Spark write mode — ``"append"`` or ``"overwrite"`` (default ``"append"``).
            partition_by: Optional list of columns to partition by.
            **options: Extra Spark writer options.

        Example:
            gcs.write_delta(df, "gold/fact_orders", mode="overwrite",
                            partition_by=["order_date"])
        """
        uri = self._gs_uri(path)
        writer = df.write.format("delta").mode(mode)
        for k, v in options.items():
            writer = writer.option(k, v)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        logger.info("GCS write delta: %s (mode=%s)", uri, mode)
        writer.save(uri)

    # ------------------------------------------------------------------
    # Raw GCS object operations (google-cloud-storage)
    # ------------------------------------------------------------------

    def list_objects(self, path: str = "") -> List[str]:
        """
        List object names under ``path`` in the bucket.

        Args:
            path: Relative path prefix to filter by (empty string lists all objects
                  under the configured prefix).

        Returns:
            List of object names relative to the bucket root.

        Example:
            files = gcs.list_objects("bronze/orders/")
            # ["bronze/orders/2026-03-01/part-00000.parquet", ...]
        """
        client = self._gcs_client()
        prefix = self._full_key(path) if path else self._prefix
        blobs = client.list_blobs(self._bucket, prefix=prefix)
        return [blob.name for blob in blobs]

    def upload_file(self, local_path: str, gcs_path: str) -> None:
        """
        Upload a local file to GCS.

        Args:
            local_path: Absolute or relative path to the local file.
            gcs_path: Relative destination path within the bucket/prefix.

        Example:
            gcs.upload_file("/tmp/report.csv", "uploads/report.csv")
        """
        client = self._gcs_client()
        full_key = self._full_key(gcs_path)
        bucket = client.bucket(self._bucket)
        blob = bucket.blob(full_key)
        blob.upload_from_filename(local_path)
        logger.info("GCS upload: %s → gs://%s/%s", local_path, self._bucket, full_key)

    def download_file(self, gcs_path: str, local_path: str) -> None:
        """
        Download a GCS object to a local file.

        Args:
            gcs_path: Relative source path within the bucket/prefix.
            local_path: Local path to write the downloaded file to.

        Example:
            gcs.download_file("uploads/report.csv", "/tmp/report.csv")
        """
        client = self._gcs_client()
        full_key = self._full_key(gcs_path)
        bucket = client.bucket(self._bucket)
        blob = bucket.blob(full_key)
        blob.download_to_filename(local_path)
        logger.info("GCS download: gs://%s/%s → %s", self._bucket, full_key, local_path)

    def delete_objects(self, paths: List[str]) -> None:
        """
        Delete one or more GCS objects.

        Args:
            paths: List of relative paths within the bucket/prefix to delete.

        Example:
            gcs.delete_objects(["tmp/old_file.csv", "tmp/scratch.parquet"])
        """
        client = self._gcs_client()
        bucket = client.bucket(self._bucket)
        for path in paths:
            full_key = self._full_key(path)
            blob = bucket.blob(full_key)
            blob.delete()
            logger.info("GCS delete: gs://%s/%s", self._bucket, full_key)

    def copy_object(self, src_path: str, dst_path: str) -> None:
        """
        Copy a GCS object within the same bucket.

        Args:
            src_path: Relative source path within the bucket/prefix.
            dst_path: Relative destination path within the bucket/prefix.

        Example:
            gcs.copy_object("bronze/file.parquet", "silver/file.parquet")
        """
        client = self._gcs_client()
        src_key = self._full_key(src_path)
        dst_key = self._full_key(dst_path)
        src_bucket = client.bucket(self._bucket)
        src_blob = src_bucket.blob(src_key)
        src_bucket.copy_blob(src_blob, src_bucket, dst_key)
        logger.info(
            "GCS copy: gs://%s/%s → gs://%s/%s",
            self._bucket, src_key, self._bucket, dst_key,
        )

    def generate_presigned_url(self, path: str, expires_in: int = 3600) -> str:
        """
        Generate a signed URL for temporary public read access to a GCS object.

        Requires the service account to have the ``iam.serviceAccountTokenCreator``
        role, or explicit signing credentials.

        Args:
            path: Relative path within the bucket/prefix.
            expires_in: Expiry duration in seconds (default 3600 = 1 hour).

        Returns:
            Signed URL string.

        Example:
            url = gcs.generate_presigned_url("reports/summary.csv", expires_in=3600)
        """
        import datetime  # local import to avoid top-level overhead

        client = self._gcs_client()
        full_key = self._full_key(path)
        bucket = client.bucket(self._bucket)
        blob = bucket.blob(full_key)
        url = blob.generate_signed_url(
            expiration=datetime.timedelta(seconds=expires_in),
            method="GET",
            version="v4",
        )
        return url
