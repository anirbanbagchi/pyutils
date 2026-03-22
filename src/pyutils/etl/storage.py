"""
Cloud storage helpers: AWS S3 and Azure Data Lake Storage Gen2 (ADLS).

Provides two parallel classes with consistent read/write interfaces:

  S3Helper    — Read/write Parquet, CSV, JSON, Delta on AWS S3 via Spark or boto3
  ADLSHelper  — Read/write on Azure ADLS Gen2 via Spark (abfss:// URIs)

Both classes support:
  - Spark-based bulk reads and writes (recommended for large datasets)
  - Path construction helpers (s3:// / abfss:// URIs)
  - Integration with pyutils CredentialResolver

Prerequisites:
  Spark-based operations require Databricks Runtime or a PySpark cluster with the
  appropriate cloud storage jars/mounts configured.

  For boto3-based S3 operations (non-Spark), boto3 is a core pyutils dependency.

AWS S3 Example:
    from pyutils.etl import S3Helper

    s3 = S3Helper(spark, bucket="my-datalake", prefix="warehouse/")
    df = s3.read_parquet("bronze/orders/2026-03-21/")
    s3.write_parquet(df, "silver/orders_clean/", mode="overwrite")

Azure ADLS Example:
    from pyutils.etl import ADLSHelper

    adls = ADLSHelper(spark, account="myaccount", container="datalake")
    df = adls.read_parquet("bronze/orders/2026-03-21/")
    adls.write_delta(df, "gold/fact_orders", mode="overwrite")
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class S3Helper:
    """
    Read and write data on AWS S3 using Spark or boto3.

    Args:
        spark: Active SparkSession (required for Spark-based reads/writes).
               Pass None to use boto3-only operations.
        bucket: S3 bucket name (without ``s3://`` prefix).
        prefix: Optional path prefix applied to all operations, e.g. ``"warehouse/"``.
        aws_access_key_id: Optional explicit AWS credentials. When None, boto3 /
                           Spark use the default credential chain (IAM role, env vars).
        aws_secret_access_key: Optional explicit AWS secret. Required when
                               ``aws_access_key_id`` is provided.
        aws_session_token: Optional session token for temporary credentials.
        region_name: AWS region (default ``"us-east-1"``).
        endpoint_url: Custom S3 endpoint URL (for LocalStack, MinIO, etc.).

    Raises:
        ValueError: If ``aws_access_key_id`` is provided without ``aws_secret_access_key``.

    Example:
        s3 = S3Helper(spark, bucket="my-datalake", prefix="warehouse/")
        df = s3.read_parquet("bronze/orders/")
        s3.write_parquet(df, "silver/orders/", mode="overwrite")
    """

    def __init__(
        self,
        spark: Optional[Any],
        bucket: str,
        prefix: str = "",
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        aws_session_token: Optional[str] = None,
        region_name: str = "us-east-1",
        endpoint_url: Optional[str] = None,
    ) -> None:
        if aws_access_key_id and not aws_secret_access_key:
            raise ValueError(
                "aws_secret_access_key is required when aws_access_key_id is provided."
            )
        self._spark = spark
        self._bucket = bucket
        self._prefix = prefix.lstrip("/")
        self._key_id = aws_access_key_id
        self._secret = aws_secret_access_key
        self._token = aws_session_token
        self._region = region_name
        self._endpoint_url = endpoint_url
        self._client: Optional[Any] = None  # lazy boto3 client cache

        # Configure Spark Hadoop credentials if provided
        if spark and aws_access_key_id:
            self._configure_spark_credentials(spark)

    def __repr__(self) -> str:
        return (
            f"S3Helper(bucket={self._bucket!r}, prefix={self._prefix!r}, "
            f"region={self._region!r})"
        )

    @classmethod
    def from_resolver(
        cls,
        spark: Any,
        resolver: Any,
        bucket: str,
        prefix: str = "",
    ) -> "S3Helper":
        """
        Build an S3Helper from a CredentialResolver.

        Resolves: ``aws_access_key_id``, ``aws_secret_access_key``, ``aws_session_token``,
        ``region`` from Databricks Secrets or environment variables.

        Args:
            spark: Active SparkSession.
            resolver: CredentialResolver instance.
            bucket: S3 bucket name.
            prefix: Optional path prefix.

        Example:
            resolver = CredentialResolver(scope="myapp", prefix="s3_", dbutils=dbutils)
            s3 = S3Helper.from_resolver(spark, resolver, bucket="my-datalake")
        """
        return cls(
            spark=spark,
            bucket=bucket,
            prefix=prefix,
            aws_access_key_id=resolver.get_optional("aws_access_key_id", env_var="AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=resolver.get_optional("aws_secret_access_key", env_var="AWS_SECRET_ACCESS_KEY"),
            aws_session_token=resolver.get_optional("aws_session_token", env_var="AWS_SESSION_TOKEN"),
            region_name=resolver.get("region", env_var="AWS_DEFAULT_REGION", default="us-east-1"),
        )

    def _configure_spark_credentials(self, spark: Any) -> None:
        """Set Hadoop-level S3 credentials on the SparkContext."""
        try:
            sc = spark.sparkContext
            hadoop_conf = sc._jsc.hadoopConfiguration()
            hadoop_conf.set("fs.s3a.access.key", self._key_id or "")
            hadoop_conf.set("fs.s3a.secret.key", self._secret or "")
            if self._token:
                hadoop_conf.set("fs.s3a.session.token", self._token)
            if self._endpoint_url:
                hadoop_conf.set("fs.s3a.endpoint", self._endpoint_url)
                hadoop_conf.set("fs.s3a.path.style.access", "true")
        except Exception as exc:
            logger.warning("Could not configure Spark S3 credentials: %s", exc)

    def _s3_uri(self, path: str, protocol: str = "s3a") -> str:
        """Build a full S3 URI from a relative path."""
        full_path = (self._prefix + "/" + path.lstrip("/")).lstrip("/")
        return f"{protocol}://{self._bucket}/{full_path}"

    def uri(self, path: str) -> str:
        """
        Return the full S3 URI for ``path``.

        Args:
            path: Relative path within the bucket/prefix.

        Returns:
            Full ``s3a://`` URI string.

        Example:
            s3.uri("bronze/orders/")  # "s3a://my-datalake/warehouse/bronze/orders/"
        """
        return self._s3_uri(path)

    # ------------------------------------------------------------------
    # Spark reads
    # ------------------------------------------------------------------

    def read_parquet(self, path: str, **options: Any) -> Any:
        """
        Read Parquet files from S3 into a Spark DataFrame.

        Args:
            path: Relative path (folder or file) within the bucket/prefix.
            **options: Extra Spark reader options (e.g. ``mergeSchema=True``).

        Returns:
            pyspark.sql.DataFrame

        Example:
            df = s3.read_parquet("bronze/orders/2026-03-21/")
            df = s3.read_parquet("bronze/orders/", mergeSchema=True)
        """
        uri = self._s3_uri(path)
        reader = self._spark.read.format("parquet")
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("S3 read parquet: %s", uri)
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
        Read CSV files from S3 into a Spark DataFrame.

        Args:
            path: Relative path within the bucket/prefix.
            header: Whether the first row is a header (default True).
            infer_schema: Auto-detect column types (default True).
            delimiter: Field delimiter (default ``","``).
            **options: Extra Spark reader options.

        Returns:
            pyspark.sql.DataFrame
        """
        uri = self._s3_uri(path)
        reader = (
            self._spark.read.format("csv")
            .option("header", str(header).lower())
            .option("inferSchema", str(infer_schema).lower())
            .option("delimiter", delimiter)
        )
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("S3 read csv: %s", uri)
        return reader.load(uri)

    def read_json(self, path: str, multiline: bool = False, **options: Any) -> Any:
        """
        Read JSON files from S3 into a Spark DataFrame.

        Args:
            path: Relative path within the bucket/prefix.
            multiline: Set True for JSON files where each document spans
                       multiple lines (default False — one JSON object per line).
            **options: Extra Spark reader options.

        Returns:
            pyspark.sql.DataFrame
        """
        uri = self._s3_uri(path)
        reader = (
            self._spark.read.format("json")
            .option("multiline", str(multiline).lower())
        )
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("S3 read json: %s", uri)
        return reader.load(uri)

    def read_delta(self, path: str, **options: Any) -> Any:
        """
        Read a Delta table stored on S3.

        Args:
            path: Relative path to the Delta table root within the bucket/prefix.
            **options: Extra Spark reader options.

        Returns:
            pyspark.sql.DataFrame
        """
        uri = self._s3_uri(path)
        reader = self._spark.read.format("delta")
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("S3 read delta: %s", uri)
        return reader.load(uri)

    # ------------------------------------------------------------------
    # Spark writes
    # ------------------------------------------------------------------

    def write_parquet(
        self,
        df: Any,
        path: str,
        mode: str = "overwrite",
        partition_by: Optional[List[str]] = None,
        **options: Any,
    ) -> None:
        """
        Write a Spark DataFrame to S3 as Parquet.

        Args:
            df: Spark DataFrame to write.
            path: Relative destination path within the bucket/prefix.
            mode: Write mode — ``"overwrite"`` (default) or ``"append"``.
            partition_by: Optional list of columns to partition by.
            **options: Extra Spark writer options.
        """
        uri = self._s3_uri(path)
        writer = df.write.format("parquet").mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        for k, v in options.items():
            writer = writer.option(k, v)
        writer.save(uri)
        logger.info("S3 wrote parquet: %s (mode=%s)", uri, mode)

    def write_csv(
        self,
        df: Any,
        path: str,
        mode: str = "overwrite",
        header: bool = True,
        delimiter: str = ",",
        **options: Any,
    ) -> None:
        """Write a Spark DataFrame to S3 as CSV."""
        uri = self._s3_uri(path)
        writer = (
            df.write.format("csv")
            .mode(mode)
            .option("header", str(header).lower())
            .option("delimiter", delimiter)
        )
        for k, v in options.items():
            writer = writer.option(k, v)
        writer.save(uri)
        logger.info("S3 wrote csv: %s (mode=%s)", uri, mode)

    def write_delta(
        self,
        df: Any,
        path: str,
        mode: str = "overwrite",
        partition_by: Optional[List[str]] = None,
        **options: Any,
    ) -> None:
        """Write a Spark DataFrame to S3 as a Delta table."""
        uri = self._s3_uri(path)
        writer = df.write.format("delta").mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        for k, v in options.items():
            writer = writer.option(k, v)
        writer.save(uri)
        logger.info("S3 wrote delta: %s (mode=%s)", uri, mode)

    # ------------------------------------------------------------------
    # boto3 operations (no Spark required)
    # ------------------------------------------------------------------

    def _boto3_client(self) -> Any:
        """Return a cached boto3 S3 client."""
        if self._client is None:
            import boto3  # type: ignore[import]

            kwargs: Dict[str, Any] = {"region_name": self._region}
            if self._key_id:
                kwargs["aws_access_key_id"] = self._key_id
                kwargs["aws_secret_access_key"] = self._secret
                if self._token:
                    kwargs["aws_session_token"] = self._token
            if self._endpoint_url:
                kwargs["endpoint_url"] = self._endpoint_url
            self._client = boto3.client("s3", **kwargs)
        return self._client

    def list_objects(self, path: str = "", suffix: str = "") -> List[str]:
        """
        List object keys in the bucket/prefix/path.

        Args:
            path: Relative path to list within bucket/prefix.
            suffix: Optional filter — only return keys ending with this suffix,
                    e.g. ``".parquet"`` or ``".csv"``.

        Returns:
            List of full S3 key strings.

        Example:
            keys = s3.list_objects("bronze/orders/", suffix=".parquet")
        """
        client = self._boto3_client()
        full_prefix = (self._prefix + "/" + path.lstrip("/")).lstrip("/")
        paginator = client.get_paginator("list_objects_v2")
        keys: List[str] = []
        for page in paginator.paginate(Bucket=self._bucket, Prefix=full_prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not suffix or key.endswith(suffix):
                    keys.append(key)
        return keys

    def upload_file(self, local_path: str, s3_key: str) -> None:
        """
        Upload a local file to S3.

        Args:
            local_path: Absolute local file path.
            s3_key: Destination S3 key (relative to bucket/prefix).
        """
        client = self._boto3_client()
        full_key = (self._prefix + "/" + s3_key.lstrip("/")).lstrip("/")
        client.upload_file(local_path, self._bucket, full_key)
        logger.info("Uploaded %s → s3://%s/%s", local_path, self._bucket, full_key)

    def download_file(self, s3_key: str, local_path: str) -> None:
        """
        Download an S3 object to a local file.

        Args:
            s3_key: S3 key to download (relative to bucket/prefix).
            local_path: Local destination path.
        """
        client = self._boto3_client()
        full_key = (self._prefix + "/" + s3_key.lstrip("/")).lstrip("/")
        client.download_file(self._bucket, full_key, local_path)
        logger.info("Downloaded s3://%s/%s → %s", self._bucket, full_key, local_path)

    def delete_objects(self, path: str, suffix: str = "") -> int:
        """
        Delete all objects at ``path`` (optionally filtered by ``suffix``).

        Args:
            path: Relative path prefix to delete.
            suffix: Only delete keys ending with this suffix.

        Returns:
            Number of objects deleted.
        """
        keys = self.list_objects(path, suffix=suffix)
        if not keys:
            return 0
        client = self._boto3_client()
        objects = [{"Key": k} for k in keys]
        # S3 delete_objects accepts max 1000 keys per call
        deleted = 0
        for i in range(0, len(objects), 1000):
            batch = objects[i:i + 1000]
            client.delete_objects(Bucket=self._bucket, Delete={"Objects": batch})
            deleted += len(batch)
        logger.info("Deleted %d objects from s3://%s/%s", deleted, self._bucket, path)
        return deleted

    def copy_object(self, src_key: str, dst_key: str) -> None:
        """
        Server-side copy of an S3 object (no download required).

        Args:
            src_key: Source S3 key (relative to bucket/prefix).
            dst_key: Destination S3 key (relative to bucket/prefix).

        Example:
            s3.copy_object("staging/report.csv", "archive/2026-03-21/report.csv")
        """
        client = self._boto3_client()
        full_src = (self._prefix + "/" + src_key.lstrip("/")).lstrip("/")
        full_dst = (self._prefix + "/" + dst_key.lstrip("/")).lstrip("/")
        copy_source = {"Bucket": self._bucket, "Key": full_src}
        client.copy_object(CopySource=copy_source, Bucket=self._bucket, Key=full_dst)
        logger.info(
            "Copied s3://%s/%s → s3://%s/%s",
            self._bucket, full_src, self._bucket, full_dst,
        )

    def generate_presigned_url(self, key: str, expires_in: int = 3600) -> str:
        """
        Generate a pre-signed URL for temporary read access to an S3 object.

        Args:
            key: S3 key (relative to bucket/prefix).
            expires_in: URL validity in seconds (default 3600 = 1 hour).

        Returns:
            Pre-signed HTTPS URL string.

        Example:
            url = s3.generate_presigned_url("exports/report.csv", expires_in=86400)
        """
        client = self._boto3_client()
        full_key = (self._prefix + "/" + key.lstrip("/")).lstrip("/")
        return client.generate_presigned_url(
            "get_object",
            Params={"Bucket": self._bucket, "Key": full_key},
            ExpiresIn=expires_in,
        )


class ADLSHelper:
    """
    Read and write data on Azure Data Lake Storage Gen2 (ADLS) using Spark.

    Uses ``abfss://`` URIs which are the standard for Databricks + ADLS Gen2.
    Authentication is handled via the cluster's Azure AD service principal or
    managed identity (configured at the Databricks workspace level).

    Args:
        spark: Active SparkSession.
        account: ADLS storage account name (e.g. ``"mydatalake"``).
        container: Container (filesystem) name (e.g. ``"raw"`` or ``"datalake"``).
        prefix: Optional path prefix applied to all operations, e.g. ``"warehouse/"``.
        tenant_id: Azure AD tenant ID (for explicit SP auth).
        client_id: Service principal client ID.
        client_secret: Service principal secret.

    Example:
        adls = ADLSHelper(spark, account="mydatalake", container="datalake")
        df = adls.read_parquet("bronze/orders/2026-03-21/")
        adls.write_delta(df, "gold/fact_orders", mode="overwrite")
    """

    def __init__(
        self,
        spark: Any,
        account: str,
        container: str,
        prefix: str = "",
        tenant_id: Optional[str] = None,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
    ) -> None:
        self._spark = spark
        self._account = account
        self._container = container
        self._prefix = prefix.strip("/")
        self._tenant_id = tenant_id
        self._client_id = client_id
        self._client_secret = client_secret

        if client_id and client_secret and tenant_id:
            self._configure_spark_auth()

    def __repr__(self) -> str:
        return (
            f"ADLSHelper(account={self._account!r}, container={self._container!r}, "
            f"prefix={self._prefix!r})"
        )

    @classmethod
    def from_resolver(
        cls,
        spark: Any,
        resolver: Any,
        account: str,
        container: str,
        prefix: str = "",
    ) -> "ADLSHelper":
        """
        Build an ADLSHelper from a CredentialResolver.

        Resolves: ``tenant_id``, ``client_id``, ``client_secret`` from
        Databricks Secrets or environment variables.
        """
        return cls(
            spark=spark,
            account=account,
            container=container,
            prefix=prefix,
            tenant_id=resolver.get_optional("tenant_id", env_var="AZURE_TENANT_ID"),
            client_id=resolver.get_optional("client_id", env_var="AZURE_CLIENT_ID"),
            client_secret=resolver.get_optional("client_secret", env_var="AZURE_CLIENT_SECRET"),
        )

    def _configure_spark_auth(self) -> None:
        """Configure OAuth2 service principal auth on the Spark Hadoop config."""
        try:
            conf = self._spark.conf
            oauth_provider = "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
            conf.set(
                f"fs.azure.account.auth.type.{self._account}.dfs.core.windows.net",
                "OAuth",
            )
            conf.set(
                f"fs.azure.account.oauth.provider.type.{self._account}.dfs.core.windows.net",
                oauth_provider,
            )
            conf.set(
                f"fs.azure.account.oauth2.client.id.{self._account}.dfs.core.windows.net",
                self._client_id or "",
            )
            conf.set(
                f"fs.azure.account.oauth2.client.secret.{self._account}.dfs.core.windows.net",
                self._client_secret or "",
            )
            conf.set(
                f"fs.azure.account.oauth2.client.endpoint.{self._account}.dfs.core.windows.net",
                f"https://login.microsoftonline.com/{self._tenant_id}/oauth2/token",
            )
        except Exception as exc:
            logger.warning("Could not configure Spark ADLS credentials: %s", exc)

    def _abfss_uri(self, path: str) -> str:
        """Build a full abfss:// URI from a relative path."""
        parts = [p for p in [self._prefix, path.lstrip("/")] if p]
        full_path = "/".join(parts)
        return f"abfss://{self._container}@{self._account}.dfs.core.windows.net/{full_path}"

    def uri(self, path: str) -> str:
        """
        Return the full abfss:// URI for ``path``.

        Example:
            adls.uri("bronze/orders/")
            # "abfss://datalake@mydatalake.dfs.core.windows.net/warehouse/bronze/orders/"
        """
        return self._abfss_uri(path)

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------

    def read_parquet(self, path: str, **options: Any) -> Any:
        """Read Parquet files from ADLS into a Spark DataFrame."""
        uri = self._abfss_uri(path)
        reader = self._spark.read.format("parquet")
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("ADLS read parquet: %s", uri)
        return reader.load(uri)

    def read_csv(
        self,
        path: str,
        header: bool = True,
        infer_schema: bool = True,
        delimiter: str = ",",
        **options: Any,
    ) -> Any:
        """Read CSV files from ADLS into a Spark DataFrame."""
        uri = self._abfss_uri(path)
        reader = (
            self._spark.read.format("csv")
            .option("header", str(header).lower())
            .option("inferSchema", str(infer_schema).lower())
            .option("delimiter", delimiter)
        )
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("ADLS read csv: %s", uri)
        return reader.load(uri)

    def read_json(self, path: str, multiline: bool = False, **options: Any) -> Any:
        """Read JSON files from ADLS into a Spark DataFrame."""
        uri = self._abfss_uri(path)
        reader = (
            self._spark.read.format("json")
            .option("multiline", str(multiline).lower())
        )
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("ADLS read json: %s", uri)
        return reader.load(uri)

    def read_delta(self, path: str, **options: Any) -> Any:
        """Read a Delta table from ADLS."""
        uri = self._abfss_uri(path)
        reader = self._spark.read.format("delta")
        for k, v in options.items():
            reader = reader.option(k, v)
        logger.info("ADLS read delta: %s", uri)
        return reader.load(uri)

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------

    def write_parquet(
        self,
        df: Any,
        path: str,
        mode: str = "overwrite",
        partition_by: Optional[List[str]] = None,
        **options: Any,
    ) -> None:
        """Write a Spark DataFrame to ADLS as Parquet."""
        uri = self._abfss_uri(path)
        writer = df.write.format("parquet").mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        for k, v in options.items():
            writer = writer.option(k, v)
        writer.save(uri)
        logger.info("ADLS wrote parquet: %s (mode=%s)", uri, mode)

    def write_csv(
        self,
        df: Any,
        path: str,
        mode: str = "overwrite",
        header: bool = True,
        delimiter: str = ",",
        **options: Any,
    ) -> None:
        """Write a Spark DataFrame to ADLS as CSV."""
        uri = self._abfss_uri(path)
        writer = (
            df.write.format("csv")
            .mode(mode)
            .option("header", str(header).lower())
            .option("delimiter", delimiter)
        )
        for k, v in options.items():
            writer = writer.option(k, v)
        writer.save(uri)
        logger.info("ADLS wrote csv: %s (mode=%s)", uri, mode)

    def write_delta(
        self,
        df: Any,
        path: str,
        mode: str = "overwrite",
        partition_by: Optional[List[str]] = None,
        table_name: Optional[str] = None,
        **options: Any,
    ) -> None:
        """
        Write a Spark DataFrame to ADLS as a Delta table.

        Args:
            df: Spark DataFrame to write.
            path: Relative destination path.
            mode: Write mode.
            partition_by: Optional partition columns.
            table_name: If set, also register as a Delta table in the metastore.
        """
        uri = self._abfss_uri(path)
        writer = df.write.format("delta").mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        for k, v in options.items():
            writer = writer.option(k, v)
        writer.save(uri)
        if table_name:
            self._spark.sql(
                f"CREATE TABLE IF NOT EXISTS {table_name} "
                f"USING DELTA LOCATION '{uri}'"
            )
        logger.info("ADLS wrote delta: %s (mode=%s, table=%s)", uri, mode, table_name)

    def write_json(
        self,
        df: Any,
        path: str,
        mode: str = "overwrite",
        **options: Any,
    ) -> None:
        """Write a Spark DataFrame to ADLS as JSON (one object per line)."""
        uri = self._abfss_uri(path)
        writer = df.write.format("json").mode(mode)
        for k, v in options.items():
            writer = writer.option(k, v)
        writer.save(uri)
        logger.info("ADLS wrote json: %s (mode=%s)", uri, mode)
