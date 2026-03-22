"""
SparkJDBCHelper: Spark JDBC bulk read and write for ETL pipelines on Databricks.

Provides high-throughput parallel JDBC reads and writes using Spark's built-in
JDBC data source. Much faster than row-by-row connector reads for large tables.

Supports all JDBC-compatible databases (SQL Server, MySQL, PostgreSQL) and
Delta Lake write modes for Databricks lakehouse patterns.

Prerequisites:
    - A running SparkSession (always available on Databricks)
    - JDBC driver JAR on the cluster classpath, or managed via cluster libraries
    - pyspark (pip install pyutils-de[spark] for local use)

Cluster library JARs (add to Databricks cluster Libraries):
    SQL Server:  com.microsoft.sqlserver:mssql-jdbc:12.4.2.jre11
    MySQL:       mysql:mysql-connector-java:8.0.33
    PostgreSQL:  org.postgresql:postgresql:42.6.0

Example:
    from pyutils.etl import SparkJDBCHelper
    from pyutils import CredentialResolver

    resolver = CredentialResolver(scope="my-scope", prefix="mssql_", dbutils=dbutils)
    helper = SparkJDBCHelper.from_resolver_mssql(spark, resolver)

    # Bulk read with parallelism
    df = helper.read_table("dbo.orders", num_partitions=8, partition_column="order_id")
    df.write.format("delta").mode("overwrite").saveAsTable("bronze.orders")

    # Write a Spark DataFrame back to SQL Server
    helper.write_table(df, "dbo.orders_staging", mode="overwrite")
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class SparkJDBCHelper:
    """
    Wraps Spark's JDBC data source for bulk database reads and writes.

    Args:
        spark: Active SparkSession.
        jdbc_url: Full JDBC connection URL.
        connection_properties: Dict of JDBC connection properties
            (user, password, driver class name, etc.).

    Example:
        helper = SparkJDBCHelper(
            spark=spark,
            jdbc_url="jdbc:sqlserver://host:1433;databaseName=mydb;encrypt=true",
            connection_properties={
                "user": "sa",
                "password": "s3cr3t",
                "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            },
        )
    """

    # JDBC driver class names for common databases
    DRIVERS = {
        "mssql": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "mysql": "com.mysql.cj.jdbc.Driver",
        "postgres": "org.postgresql.Driver",
    }

    def __init__(
        self,
        spark: Any,
        jdbc_url: str,
        connection_properties: Dict[str, Any],
    ) -> None:
        self._spark = spark
        self._url = jdbc_url
        self._props = connection_properties

    # ------------------------------------------------------------------
    # Factory methods (one per database type)
    # ------------------------------------------------------------------

    @classmethod
    def for_mssql(
        cls,
        spark: Any,
        host: str,
        database: str,
        username: str,
        password: str,
        port: int = 1433,
        encrypt: bool = True,
        trust_server_certificate: bool = False,
    ) -> "SparkJDBCHelper":
        """
        Create a SparkJDBCHelper for Microsoft SQL Server.

        Args:
            spark: Active SparkSession.
            host: SQL Server hostname or IP.
            database: Database name.
            username: Login name.
            password: Login password.
            port: TCP port (default 1433).
            encrypt: Enable TLS encryption (default True).
            trust_server_certificate: Skip certificate validation (default False;
                set True only for dev/test with self-signed certs).

        Example:
            helper = SparkJDBCHelper.for_mssql(
                spark, host="sql.example.com", database="mydb",
                username="etl_user", password=secret,
            )
            df = helper.read_table("dbo.orders")
        """
        encrypt_str = "true" if encrypt else "false"
        trust_str = "true" if trust_server_certificate else "false"
        url = (
            f"jdbc:sqlserver://{host}:{port};"
            f"databaseName={database};"
            f"encrypt={encrypt_str};"
            f"trustServerCertificate={trust_str}"
        )
        props = {
            "user": username,
            "password": password,
            "driver": cls.DRIVERS["mssql"],
        }
        return cls(spark, url, props)

    @classmethod
    def for_mysql(
        cls,
        spark: Any,
        host: str,
        database: str,
        username: str,
        password: str,
        port: int = 3306,
        ssl_enabled: bool = True,
    ) -> "SparkJDBCHelper":
        """
        Create a SparkJDBCHelper for MySQL / MariaDB.

        Example:
            helper = SparkJDBCHelper.for_mysql(
                spark, host="mysql.example.com", database="mydb",
                username="etl_user", password=secret,
            )
        """
        ssl_str = "REQUIRED" if ssl_enabled else "DISABLED"
        url = (
            f"jdbc:mysql://{host}:{port}/{database}"
            f"?useSSL={'true' if ssl_enabled else 'false'}"
            f"&requireSSL={ssl_str}"
            f"&serverTimezone=UTC"
        )
        props = {
            "user": username,
            "password": password,
            "driver": cls.DRIVERS["mysql"],
        }
        return cls(spark, url, props)

    @classmethod
    def for_postgres(
        cls,
        spark: Any,
        host: str,
        database: str,
        username: str,
        password: str,
        port: int = 5432,
        sslmode: str = "require",
    ) -> "SparkJDBCHelper":
        """
        Create a SparkJDBCHelper for PostgreSQL.

        Example:
            helper = SparkJDBCHelper.for_postgres(
                spark, host="pg.example.com", database="mydb",
                username="etl_user", password=secret,
            )
        """
        url = (
            f"jdbc:postgresql://{host}:{port}/{database}"
            f"?sslmode={sslmode}"
        )
        props = {
            "user": username,
            "password": password,
            "driver": cls.DRIVERS["postgres"],
        }
        return cls(spark, url, props)

    @classmethod
    def from_resolver_mssql(
        cls,
        spark: Any,
        resolver: Any,
        **kwargs: Any,
    ) -> "SparkJDBCHelper":
        """
        Build a SQL Server SparkJDBCHelper from a CredentialResolver.

        Resolves the same keys as MSSQLConnector.from_resolver():
        host, database, username, password, port.

        Args:
            spark: Active SparkSession.
            resolver: Configured CredentialResolver.
            **kwargs: Override any parameter of for_mssql().

        Example:
            resolver = CredentialResolver(scope="myapp", prefix="mssql_")
            helper = SparkJDBCHelper.from_resolver_mssql(spark, resolver)
        """
        return cls.for_mssql(
            spark=spark,
            host=resolver.get("host", env_var="MSSQL_HOST"),
            database=resolver.get("database", env_var="MSSQL_DATABASE"),
            username=resolver.get("username", env_var="MSSQL_USERNAME"),
            password=resolver.get("password", env_var="MSSQL_PASSWORD"),
            port=int(resolver.get("port", env_var="MSSQL_PORT", default="1433")),
            **kwargs,
        )

    @classmethod
    def from_resolver_postgres(
        cls,
        spark: Any,
        resolver: Any,
        **kwargs: Any,
    ) -> "SparkJDBCHelper":
        """
        Build a PostgreSQL SparkJDBCHelper from a CredentialResolver.

        Resolves: host, database, username, password, port.

        Example:
            resolver = CredentialResolver(scope="myapp", prefix="pg_")
            helper = SparkJDBCHelper.from_resolver_postgres(spark, resolver)
        """
        return cls.for_postgres(
            spark=spark,
            host=resolver.get("host", env_var="PG_HOST"),
            database=resolver.get("database", env_var="PG_DATABASE"),
            username=resolver.get("username", env_var="PG_USERNAME"),
            password=resolver.get("password", env_var="PG_PASSWORD"),
            port=int(resolver.get("port", env_var="PG_PORT", default="5432")),
            **kwargs,
        )

    @classmethod
    def from_resolver_mysql(
        cls,
        spark: Any,
        resolver: Any,
        **kwargs: Any,
    ) -> "SparkJDBCHelper":
        """
        Build a MySQL SparkJDBCHelper from a CredentialResolver.

        Example:
            resolver = CredentialResolver(scope="myapp", prefix="mysql_")
            helper = SparkJDBCHelper.from_resolver_mysql(spark, resolver)
        """
        return cls.for_mysql(
            spark=spark,
            host=resolver.get("host", env_var="MYSQL_HOST"),
            database=resolver.get("database", env_var="MYSQL_DATABASE"),
            username=resolver.get("username", env_var="MYSQL_USERNAME"),
            password=resolver.get("password", env_var="MYSQL_PASSWORD"),
            port=int(resolver.get("port", env_var="MYSQL_PORT", default="3306")),
            **kwargs,
        )

    # ------------------------------------------------------------------
    # Read operations
    # ------------------------------------------------------------------

    def read_table(
        self,
        table: str,
        num_partitions: Optional[int] = None,
        partition_column: Optional[str] = None,
        lower_bound: Optional[int] = None,
        upper_bound: Optional[int] = None,
        fetch_size: int = 10_000,
    ) -> Any:
        """
        Read a full table into a Spark DataFrame via JDBC.

        For large tables, supply ``partition_column``, ``lower_bound``,
        ``upper_bound``, and ``num_partitions`` to enable parallel reads.
        Databricks workers will each fetch a partition independently.

        Args:
            table: Table name (may include schema, e.g. "dbo.orders").
            num_partitions: Number of Spark partitions / parallel JDBC connections.
                Recommended: 4–16 for typical Databricks clusters.
            partition_column: Integer column used for range partitioning.
                Must be an integer or date column.
            lower_bound: Minimum value of the partition column.
                Can be below the actual minimum — just sets the range.
            upper_bound: Maximum value of the partition column.
            fetch_size: Rows fetched per JDBC roundtrip (default 10,000).

        Returns:
            pyspark.sql.DataFrame

        Example:
            # Simple (single partition — OK for small tables)
            df = helper.read_table("dbo.dim_products")

            # Parallel (recommended for > 1M rows)
            df = helper.read_table(
                "dbo.fact_orders",
                num_partitions=8,
                partition_column="order_id",
                lower_bound=1,
                upper_bound=10_000_000,
            )
            df.write.format("delta").mode("overwrite").saveAsTable("bronze.orders")
        """
        props = dict(self._props)
        props["fetchSize"] = str(fetch_size)

        reader = self._spark.read.format("jdbc").option("url", self._url)
        for k, v in props.items():
            reader = reader.option(k, str(v))
        reader = reader.option("dbtable", table)

        if num_partitions and partition_column:
            if lower_bound is None or upper_bound is None:
                raise ValueError(
                    "lower_bound and upper_bound are required when "
                    "num_partitions and partition_column are set."
                )
            reader = (
                reader
                .option("numPartitions", str(num_partitions))
                .option("partitionColumn", partition_column)
                .option("lowerBound", str(lower_bound))
                .option("upperBound", str(upper_bound))
            )

        logger.info("SparkJDBC reading table: %s (partitions=%s)", table, num_partitions)
        return reader.load()

    def read_query(
        self,
        query: str,
        alias: str = "subquery",
        fetch_size: int = 10_000,
    ) -> Any:
        """
        Read the result of an arbitrary SQL query into a Spark DataFrame.

        The query is pushed down to the database engine as a subquery.
        Use this for filtered reads, joins, or aggregations that are faster
        in the source database than in Spark.

        Args:
            query: Full SELECT statement (without trailing semicolon).
            alias: Alias for the subquery (required by Spark JDBC).
            fetch_size: Rows fetched per JDBC roundtrip.

        Returns:
            pyspark.sql.DataFrame

        Example:
            df = helper.read_query(
                "SELECT order_id, total FROM dbo.orders WHERE status = 'ACTIVE'"
            )
        """
        subquery = f"({query}) AS {alias}"
        props = dict(self._props)
        props["fetchSize"] = str(fetch_size)

        reader = self._spark.read.format("jdbc").option("url", self._url)
        for k, v in props.items():
            reader = reader.option(k, str(v))
        reader = reader.option("dbtable", subquery)

        logger.info("SparkJDBC reading query (alias=%s)", alias)
        return reader.load()

    # ------------------------------------------------------------------
    # Write operations
    # ------------------------------------------------------------------

    def write_table(
        self,
        df: Any,
        table: str,
        mode: str = "append",
        batch_size: int = 10_000,
        truncate: bool = False,
        create_table_options: str = "",
    ) -> None:
        """
        Write a Spark DataFrame to a database table via JDBC.

        Args:
            df: Spark DataFrame to write.
            table: Target table name (may include schema, e.g. "dbo.orders_stg").
            mode: Write mode — "append", "overwrite", "ignore", or "error".
                  Note: "overwrite" by default re-creates the table. Use
                  ``truncate=True`` with ``mode="overwrite"`` to truncate
                  instead of drop/recreate (preserving indexes and constraints).
            batch_size: Rows per JDBC write batch (default 10,000).
            truncate: When True and mode is "overwrite", truncate the table
                      instead of dropping and recreating it.
            create_table_options: Extra DDL options passed to CREATE TABLE
                (e.g. "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" for MySQL).

        Example:
            # Append new rows to existing table
            helper.write_table(df, "dbo.orders_staging", mode="append")

            # Overwrite table contents without dropping the table
            helper.write_table(df, "dbo.orders_staging", mode="overwrite", truncate=True)
        """
        props = dict(self._props)
        props["batchsize"] = str(batch_size)
        if truncate:
            props["truncate"] = "true"
        if create_table_options:
            props["createTableOptions"] = create_table_options

        writer = df.write.format("jdbc").option("url", self._url)
        for k, v in props.items():
            writer = writer.option(k, str(v))
        writer = (
            writer
            .option("dbtable", table)
            .mode(mode)
        )

        logger.info(
            "SparkJDBC writing to %s (mode=%s, batch_size=%d)", table, mode, batch_size
        )
        writer.save()

    def write_delta_then_jdbc(
        self,
        df: Any,
        delta_path: str,
        jdbc_table: str,
        delta_mode: str = "overwrite",
        jdbc_mode: str = "overwrite",
        truncate: bool = True,
    ) -> None:
        """
        Write a Spark DataFrame to Delta Lake first, then write to a JDBC target.

        Useful for the medallion lakehouse pattern where you want to persist
        data in the lakehouse and simultaneously sync it back to a transactional
        database (e.g. for downstream BI tools that query SQL Server directly).

        Args:
            df: Spark DataFrame to write.
            delta_path: Delta Lake path or table name (e.g. "bronze.orders" or
                        "dbfs:/mnt/datalake/bronze/orders").
            jdbc_table: Target JDBC table name.
            delta_mode: Delta write mode (default "overwrite").
            jdbc_mode: JDBC write mode (default "overwrite").
            truncate: Truncate JDBC table instead of drop/recreate (default True).

        Example:
            helper.write_delta_then_jdbc(
                df=transformed_df,
                delta_path="silver.orders_clean",
                jdbc_table="dbo.orders_clean",
            )
        """
        # Step 1: Write to Delta
        if delta_path.startswith("dbfs:/") or "/" in delta_path:
            df.write.format("delta").mode(delta_mode).save(delta_path)
        else:
            df.write.format("delta").mode(delta_mode).saveAsTable(delta_path)
        logger.info("Written to Delta: %s (mode=%s)", delta_path, delta_mode)

        # Step 2: Write to JDBC
        self.write_table(df, jdbc_table, mode=jdbc_mode, truncate=truncate)
        logger.info("Written to JDBC: %s (mode=%s)", jdbc_table, jdbc_mode)

    # ------------------------------------------------------------------
    # Utility
    # ------------------------------------------------------------------

    def list_tables_spark(self, schema: str) -> List[str]:
        """
        List tables in a schema via Spark JDBC using INFORMATION_SCHEMA.

        Args:
            schema: Schema / owner name.

        Returns:
            Sorted list of table name strings.

        Example:
            tables = helper.list_tables_spark("dbo")
        """
        df = self.read_query(
            f"SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
            f"WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = '{schema}' "
            f"ORDER BY TABLE_NAME"
        )
        return sorted(row["TABLE_NAME"] for row in df.collect())
