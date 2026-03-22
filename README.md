# pyutils-de

**Data Engineering utility library for Databricks**

A Python package providing production-ready database connectors for Microsoft SQL Server, MySQL, PostgreSQL, and AWS DynamoDB — designed for use in Databricks notebooks and jobs.

[![Pipeline](https://dev.azure.com/yourorg/pyutils/_apis/build/status/pyutils-main?branchName=main)](https://dev.azure.com/yourorg/pyutils/_build)

---

## Features

**Database connectors**
- **Unified interface** — All connectors implement `select / insert / insert_many / update / delete / query / count / truncate`
- **Table introspection** — `list_tables()`, `describe_table()`, `table_exists()` via INFORMATION_SCHEMA
- **Context manager lifecycle** — Connections are always cleaned up, even on exceptions
- **Parameterized queries** — SQL injection-safe; raw string formatting into queries is never used
- **Exponential backoff** — Transient network failures retried automatically on `connect()`
- **Health check** — `ping()` on all SQL connectors; returns `True`/`False` without raising
- **Dialect-native PK retrieval** — `insert(return_id=True, id_column="id")` uses `OUTPUT INSERTED` (MSSQL) or `RETURNING` (PostgreSQL)

**Credential management**
- **Three-tier resolution** — Databricks Secrets → environment variables → explicit values
- **Databricks-native** — Works with `dbutils.secrets` and auto-detects `dbutils` in notebooks

**Spark / Databricks integration**
- **SparkJDBCHelper** — Parallel bulk reads and writes via Spark JDBC (no pandas round-trip)
- **ResultSet** — Convert query results to pandas or Spark DataFrames in one call; `to_json()` serialisation
- **get_spark() / get_or_create_spark()** — Portable SparkSession access for notebooks and jobs
- **Direct Spark writes** — `ResultSet.to_spark_dataframe()` uses native Spark 3 row creation

**ETL utilities**
- **DataQualityChecker** — Null checks, uniqueness, row count, column stats, value range assertions, referential integrity checks
- **SchemaValidator** — Column presence, type compatibility, and strict/lenient schema comparison
- **Upsert (all dialects)** — Atomic MERGE (MSSQL), ON CONFLICT (PostgreSQL), ON DUPLICATE KEY (MySQL)

**Delta Lake (Databricks)**
- **DeltaHelper** — SCD Type 1 MERGE INTO, OPTIMIZE, VACUUM, overwrite/append, `time_travel()`, `describe_history()`, `restore()`
- **PartitionedWriter** — Dynamic partition overwrite, incremental writes, multi-column partitioning, `write_streaming()` for Structured Streaming
- **SlowChangingDimension** — SCD Type 2 with valid_from / valid_to / is_current tracking

**Cloud storage**
- **S3Helper** — Read/write Parquet, CSV, JSON, Delta on AWS S3 (Spark + boto3); `copy_object()`, `generate_presigned_url()`; lazy boto3 client cache
- **ADLSHelper** — Read/write on Azure Data Lake Storage Gen2 via Spark (abfss:// URIs)
- **GCSHelper** — Read/write Parquet, CSV, JSON, Delta on Google Cloud Storage (Spark + GCS client); `copy_object()`, `generate_presigned_url()`

**Operations**
- **DataLineageLogger** — ETL audit trail (SQL table or Delta backend, context manager); `to_dataframe()` export
- **ColumnEncryptor** — Fernet AES-128 PII column encryption for row dicts, pandas, and Spark DataFrames; `rotate_key()` for zero-plaintext key rotation

**Package design**
- **Optional dependencies** — Install only the drivers you need; DynamoDB (boto3) is always included
- **Typed** — Full type annotations; `py.typed` marker for mypy strict mode

---

## Installation

### From Azure Artifacts (production)

```bash
# Full install (all RDBMS drivers)
pip install \
  --index-url https://yourorg:YOUR_PAT@pkgs.dev.azure.com/yourorg/_packaging/pyutils-feed/pypi/simple/ \
  --extra-index-url https://pypi.org/simple/ \
  "pyutils-de[all]"

# Selective installs
pip install "pyutils-de[mssql]"      # SQL Server only
pip install "pyutils-de[postgres]"   # PostgreSQL only
pip install "pyutils-de[mysql]"      # MySQL / MariaDB only
pip install "pyutils-de[spark]"      # PySpark (local dev only — pre-installed on Databricks)
pip install "pyutils-de[encryption]" # Column encryption (cryptography / Fernet)
pip install "pyutils-de[gcs]"        # Google Cloud Storage (google-cloud-storage)
# DynamoDB and S3 boto3 are always included (boto3 is a core dependency)
```

### In a Databricks notebook

```python
# Run this in a cell before importing pyutils
%pip install \
  --index-url https://yourorg:$(dbutils.secrets.get('pyutils-scope','azure-artifacts-pat'))@pkgs.dev.azure.com/yourorg/_packaging/pyutils-feed/pypi/simple/ \
  --extra-index-url https://pypi.org/simple/ \
  "pyutils-de[mssql,postgres]"
```

### On a Databricks cluster (recommended)

Upload `scripts/databricks-init.sh` to DBFS and reference it as a cluster init script:
```
dbfs cp scripts/databricks-init.sh dbfs:/cluster-init/pyutils-init.sh
```
Then set it in **Cluster > Advanced Options > Init Scripts**.

---

## Quickstart

### SQL Server

```python
from pyutils import MSSQLConnector, CredentialResolver

# Credentials from Databricks Secrets (scope: "myapp", prefix: "mssql_")
resolver = CredentialResolver(scope="myapp", prefix="mssql_", dbutils=dbutils)

with MSSQLConnector.from_resolver(resolver) as conn:
    # SELECT
    rows = conn.select(
        table="dbo.orders",
        columns=["order_id", "customer_id", "total"],
        where="status = ? AND total > ?",
        params=["ACTIVE", 100],
        limit=1000,
        order_by="created_date DESC",
    )

    # Raw SQL query (JOINs, CTEs, stored procs)
    rows = conn.query(
        """
        SELECT o.order_id, c.name, o.total
        FROM dbo.orders o
        JOIN dbo.customers c ON c.id = o.customer_id
        WHERE o.status = ? AND o.created_date > ?
        """,
        params=["ACTIVE", "2025-01-01"],
    )

    # INSERT
    conn.insert("dbo.orders", data={"customer_id": 42, "total": 99.99, "status": "PENDING"})

    # UPDATE
    affected = conn.update(
        "dbo.orders",
        data={"status": "SHIPPED"},
        where="order_id = ?",
        where_params=[12345],
    )

    # DELETE
    conn.delete("dbo.orders", where="status = ? AND created_date < ?", params=["CANCELLED", "2024-01-01"])

    # Transaction block (commit on success, rollback on exception)
    with conn.begin():
        conn.insert("dbo.orders", {"customer_id": 1, "total": 50.0, "status": "NEW"})
        conn.update("dbo.inventory", {"qty": 9}, where="product_id = ?", where_params=[7])
```

### Convert results to Spark DataFrame

```python
from pyutils import ResultSet

with MSSQLConnector.from_resolver(resolver) as conn:
    rows = conn.select("dbo.orders", limit=10000)
    result = ResultSet(rows)

    # To pandas
    df = result.to_dataframe()

    # To Spark (native — no pandas round-trip for Spark 3+)
    spark_df = result.to_spark_dataframe(spark)
    spark_df.createOrReplaceTempView("orders")

    # With an explicit schema to enforce types
    from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType
    schema = StructType([
        StructField("order_id", LongType()),
        StructField("status",   StringType()),
        StructField("total",    DoubleType()),
    ])
    spark_df = result.to_spark_dataframe(spark, schema=schema)

    # Serialize to JSON (datetime and Decimal auto-converted to strings)
    json_str = result.to_json(indent=2)
```

### Table introspection

```python
with MSSQLConnector.from_resolver(resolver) as conn:
    # List tables in a schema
    tables = conn.list_tables(schema="dbo")
    # ["customers", "orders", "products"]

    # Describe column metadata
    cols = conn.describe_table("orders", schema="dbo")
    for col in cols:
        print(col["column_name"], col["data_type"], col["is_nullable"])

    # Check table existence before DDL operations
    if conn.table_exists("orders_staging", schema="dbo"):
        conn.delete("dbo.orders_staging", where="1 = 1", params=[])

    # Quick row count
    total = conn.count("dbo.orders")
    active = conn.count("dbo.orders", where="status = ?", params=["ACTIVE"])
```

### PostgreSQL

```python
from pyutils import PostgreSQLConnector, CredentialResolver

resolver = CredentialResolver(scope="myapp", prefix="pg_", dbutils=dbutils)

with PostgreSQLConnector.from_resolver(resolver) as conn:
    rows = conn.select("public.users", where="active = %s", params=[True])
    conn.insert("public.audit_log", {"event": "login", "user_id": 42, "ts": "2025-03-21"})
```

### MySQL

```python
from pyutils import MySQLConnector, CredentialResolver

resolver = CredentialResolver(scope="myapp", prefix="mysql_", dbutils=dbutils)

with MySQLConnector.from_resolver(resolver) as conn:
    rows = conn.query("SELECT * FROM products WHERE price > %s", params=[50.0])
```

### DynamoDB

```python
from pyutils import DynamoDBConnector
from pyutils.config.models import DynamoDBConfig
from boto3.dynamodb.conditions import Key, Attr

# With IAM instance profile (no credentials needed):
cfg = DynamoDBConfig(region_name="us-east-1")

# With explicit credentials:
# cfg = DynamoDBConfig(region_name="us-east-1", aws_access_key_id="...", aws_secret_access_key="...")

with DynamoDBConnector(cfg) as ddb:
    # Get single item
    user = ddb.get_item("users", key={"user_id": "u-123"})

    # Query by partition key
    events = ddb.query_table(
        "user-events",
        key_condition_expression=Key("user_id").eq("u-123"),
        scan_index_forward=False,  # newest first
        limit=50,
    )

    # Scan with filter
    active_products = ddb.scan_table(
        "products",
        filter_expression=Attr("status").eq("ACTIVE"),
    )

    # Put item
    ddb.put_item("users", item={"user_id": "u-456", "name": "Alice", "tier": "standard"})

    # Update specific attributes
    ddb.update_item(
        "users",
        key={"user_id": "u-456"},
        update_expression="SET tier = :t, updated_at = :ts",
        expression_attribute_values={":t": "gold", ":ts": "2025-03-21"},
    )

    # Delete
    ddb.delete_item("users", key={"user_id": "u-old"})

    # Batch write (auto-chunks at 25 items)
    ddb.batch_write("events", items=[{"event_id": f"e-{i}", "ts": "2025-03-21"} for i in range(100)])
```

### Data Quality Checks

```python
from pyutils.etl import DataQualityChecker, DataQualityError

with MSSQLConnector.from_resolver(resolver) as conn:
    rows = conn.select("dbo.orders")

checker = DataQualityChecker(rows)

# Get a full report
report = checker.report()
print(report)
# {
#   "row_count": 9982,
#   "column_count": 6,
#   "null_counts": {"order_id": 0, "description": 142},
#   "null_rates":  {"order_id": 0.0, "description": 0.014},
# }

# Column-level statistics
stats = checker.column_stats("total")
# {"type": "numeric", "min": 0.5, "max": 9999.0, "mean": 247.3, ...}

# Assert rules (raise DataQualityError on failure)
checker.assert_no_nulls(["order_id", "customer_id"])
checker.assert_unique(["order_id"])
checker.assert_row_count(min_rows=1000)
checker.assert_column_values("status", allowed={"ACTIVE", "CLOSED", "PENDING"})

# Referential integrity — FK-style check against a known set of values
valid_customer_ids = {row["customer_id"] for row in conn.select("dbo.customers")}
checker.assert_referential_integrity("customer_id", valid_customer_ids)

# Value range — works with numbers, dates, and any comparable type
checker.assert_value_range("total", min_val=0.0, max_val=100_000.0)
checker.assert_value_range("order_date", min_val="2020-01-01", max_val="2030-12-31")

# Chaining
checker \
    .assert_row_count(min_rows=1) \
    .assert_no_nulls(["order_id"]) \
    .assert_unique(["order_id"]) \
    .assert_referential_integrity("status", {"ACTIVE", "CLOSED", "PENDING"}) \
    .assert_value_range("total", min_val=0.0)
```

### Schema Validation

```python
from pyutils.etl import SchemaValidator

expected = {
    "order_id":    int,
    "customer_id": int,
    "total":       float,
    "status":      str,
}
validator = SchemaValidator(expected)

rows = conn.select("dbo.orders")
validator.validate(rows)  # raises SchemaValidationError if mismatch

# Or get a report without raising
report = validator.validate_report(rows)
if not report["valid"]:
    print(report["errors"])

# Build validator directly from describe_table() output
cols = conn.describe_table("orders", schema="dbo")
validator = SchemaValidator.from_db_describe(cols)
validator.validate(rows)
```

### Bulk Spark JDBC Reads and Writes

```python
from pyutils.etl import SparkJDBCHelper

# Create helper from CredentialResolver (same secrets as MSSQLConnector)
resolver = CredentialResolver(scope="myapp", prefix="mssql_", dbutils=dbutils)
helper = SparkJDBCHelper.from_resolver_mssql(spark, resolver)

# Bulk read with parallelism (recommended for tables > 1M rows)
df = helper.read_table(
    "dbo.fact_orders",
    num_partitions=8,
    partition_column="order_id",
    lower_bound=1,
    upper_bound=10_000_000,
)
df.write.format("delta").mode("overwrite").saveAsTable("bronze.orders")

# Push-down SQL query (filtering/joining in the source DB)
df = helper.read_query(
    "SELECT o.order_id, c.name, o.total "
    "FROM dbo.orders o "
    "JOIN dbo.customers c ON c.id = o.customer_id "
    "WHERE o.status = 'ACTIVE'"
)

# Write a Spark DataFrame back to SQL Server
helper.write_table(df, "dbo.orders_staging", mode="overwrite", truncate=True)

# Write to Delta first, then sync to JDBC (medallion pattern)
helper.write_delta_then_jdbc(
    df=transformed_df,
    delta_path="silver.orders_clean",
    jdbc_table="dbo.orders_clean",
)

# PostgreSQL
pg_helper = SparkJDBCHelper.from_resolver_postgres(spark, pg_resolver)
df = pg_helper.read_table("public.events", num_partitions=4,
                           partition_column="id", lower_bound=1, upper_bound=5_000_000)

# Or construct directly
helper = SparkJDBCHelper.for_mssql(
    spark, host="sql.example.com", database="mydb",
    username="etl_user", password=secret, encrypt=True,
)
```

> **Cluster JDBC JARs** — Add the relevant Maven coordinate to your Databricks cluster Libraries:
> - SQL Server: `com.microsoft.sqlserver:mssql-jdbc:12.4.2.jre11`
> - MySQL: `mysql:mysql-connector-java:8.0.33`
> - PostgreSQL: `org.postgresql:postgresql:42.6.0`

### SparkSession Utilities

```python
from pyutils.utils.databricks import get_spark, get_or_create_spark

# Notebook / Job: returns existing cluster session (never creates a new one)
spark = get_spark()

# Works in both notebook and local scripts:
spark = get_or_create_spark(app_name="my-etl-job")
```

### Upsert (atomic, dialect-native)

```python
# SQL Server — MERGE INTO
conn.upsert(
    "dbo.customers",
    data={"customer_id": 42, "name": "Alice", "tier": "gold"},
    key_columns=["customer_id"],
)

# PostgreSQL — INSERT ... ON CONFLICT DO UPDATE
conn.upsert(
    "public.customers",
    data={"customer_id": 42, "name": "Alice", "tier": "gold"},
    key_columns=["customer_id"],
)

# MySQL — INSERT ... ON DUPLICATE KEY UPDATE
conn.upsert(
    "customers",
    data={"customer_id": 42, "name": "Alice"},
    key_columns=["customer_id"],
)

# Batch upsert
counts = conn.upsert_many(
    "dbo.customers",
    rows=[{"customer_id": i, "name": f"User {i}"} for i in range(1000)],
    key_columns=["customer_id"],
)
print(counts)  # {"inserted": 800, "updated": 200}
```

### Bulk insert, truncate, and health check

```python
# Bulk insert (executemany — one round-trip for all rows)
conn.insert_many(
    "dbo.orders",
    rows=[
        {"customer_id": 1, "total": 49.99, "status": "NEW"},
        {"customer_id": 2, "total": 129.00, "status": "NEW"},
    ],
)
# Returns: number of rows inserted

# Truncate (faster than DELETE with no WHERE)
conn.truncate("dbo.orders_staging")

# Health check (returns True/False, never raises)
if not conn.ping():
    raise RuntimeError("Database connection lost before ETL job")
```

### Return inserted primary key

```python
# SQL Server — uses OUTPUT INSERTED.[col]
order_id = conn.insert(
    "dbo.orders",
    data={"customer_id": 42, "total": 99.99, "status": "PENDING"},
    return_id=True,
    id_column="order_id",
)
print(order_id)  # e.g. 12345

# PostgreSQL — uses RETURNING col
user_id = conn.insert(
    "public.users",
    data={"email": "alice@example.com", "tier": "standard"},
    return_id=True,
    id_column="id",
)
```

### Delta Lake ETL

```python
from pyutils.etl import DeltaHelper, PartitionedWriter, SlowChangingDimension

# SCD Type 1 — overwrite matching rows
helper = DeltaHelper(spark, "gold.dim_products")
counts = helper.merge(
    source_df=new_products_df,
    merge_keys=["product_id"],
    update_columns=["price", "description", "updated_at"],
)
print(counts)  # {"num_inserted": 12, "num_updated": 305, "num_deleted": 0}

# Maintenance
helper.optimize(z_order_by=["product_id", "category"])
helper.vacuum(retention_hours=168)

# Partitioned writes (dynamic partition overwrite)
writer = PartitionedWriter(spark, "bronze.raw_events", ["event_date", "region"])
writer.write(daily_df, replace_where="event_date = '2026-03-21'")
writer.write_date_partition(daily_df, date="2026-03-21")
writer.write_incremental(df, watermark_column="updated_at", watermark_value="2026-03-20")

# SCD Type 2 — full history tracking
scd = SlowChangingDimension(spark, "gold.dim_customers")
scd.apply(
    source_df=new_customers_df,
    key_cols=["customer_id"],
    tracking_cols=["name", "email", "tier"],
    effective_date="2026-03-21",
)
current_df = scd.get_current()
history_df = scd.get_history({"customer_id": 42})
```

### AWS S3

```python
from pyutils.etl import S3Helper

# Direct construction
s3 = S3Helper(spark, bucket="my-datalake", prefix="warehouse/")

# From CredentialResolver (reads aws_access_key_id / aws_secret_access_key)
resolver = CredentialResolver(scope="myapp", prefix="s3_", dbutils=dbutils)
s3 = S3Helper.from_resolver(spark, resolver, bucket="my-datalake")

# Spark reads
df = s3.read_parquet("bronze/orders/2026-03-21/")
df = s3.read_parquet("bronze/orders/", mergeSchema=True)
df = s3.read_csv("raw/products.csv", delimiter="|")
df = s3.read_json("events/", multiline=True)
df = s3.read_delta("gold/fact_orders/")

# Spark writes
s3.write_parquet(df, "silver/orders/", mode="overwrite", partition_by=["order_date"])
s3.write_delta(df, "gold/dim_products/", mode="overwrite")
s3.write_csv(df, "export/report.csv")

# boto3 metadata operations (no Spark required)
keys = s3.list_objects("bronze/orders/", suffix=".parquet")
s3.upload_file("/tmp/report.csv", "exports/monthly/report.csv")
s3.download_file("configs/pipeline.json", "/tmp/pipeline.json")
count = s3.delete_objects("staging/tmp/")

# URI helper
print(s3.uri("bronze/orders/"))  # s3a://my-datalake/warehouse/bronze/orders/

# Medallion pattern
s3.write_parquet(bronze_df, "bronze/orders/", partition_by=["order_date"])
s3.write_parquet(silver_df, "silver/orders_clean/", partition_by=["order_date"])
s3.write_delta(gold_df, "gold/fact_orders/")
```

### Azure ADLS Gen2

```python
from pyutils.etl import ADLSHelper

# Direct construction (uses workspace managed identity by default)
adls = ADLSHelper(spark, account="mydatalake", container="datalake", prefix="warehouse/")

# From CredentialResolver (reads tenant_id, client_id, client_secret)
resolver = CredentialResolver(scope="myapp", prefix="adls_", dbutils=dbutils)
adls = ADLSHelper.from_resolver(spark, resolver, account="mydatalake", container="datalake")

# Spark reads
df = adls.read_parquet("bronze/orders/")
df = adls.read_csv("raw/products.csv", delimiter="|")
df = adls.read_json("events/", multiline=True)
df = adls.read_delta("gold/fact_orders/")

# Spark writes
adls.write_parquet(df, "silver/orders/", partition_by=["order_date"])
adls.write_delta(df, "gold/dim_products/", table_name="gold.dim_products")  # + register in metastore
adls.write_csv(df, "export/report.csv")
adls.write_json(df, "raw/events/")

# URI helper
print(adls.uri("bronze/orders/"))
# abfss://datalake@mydatalake.dfs.core.windows.net/warehouse/bronze/orders/
```

### Google Cloud Storage

```python
from pyutils.etl import GCSHelper

# Direct construction
gcs = GCSHelper(spark, bucket="my-datalake", prefix="warehouse/")

# From CredentialResolver (reads project ID from secrets)
resolver = CredentialResolver(scope="myapp", prefix="gcs_", dbutils=dbutils)
gcs = GCSHelper.from_resolver(spark, resolver, bucket="my-datalake", prefix="warehouse/")

# Spark reads (gs:// URIs — requires GCS connector JAR on the cluster)
df = gcs.read_parquet("bronze/orders/2026-03-21/")
df = gcs.read_csv("raw/products.csv", delimiter="|")
df = gcs.read_json("events/", multiline=True)
df = gcs.read_delta("gold/fact_orders/")

# Spark writes
gcs.write_parquet(df, "silver/orders/", mode="overwrite", partition_by=["order_date"])
gcs.write_delta(df, "gold/dim_products/", mode="overwrite")
gcs.write_csv(df, "export/report.csv")

# GCS client operations (no Spark required — uses google-cloud-storage)
keys = gcs.list_objects("bronze/orders/")
gcs.upload_file("/tmp/report.csv", "exports/monthly/report.csv")
gcs.download_file("configs/pipeline.json", "/tmp/pipeline.json")
gcs.delete_objects(["staging/tmp/a.parquet", "staging/tmp/b.parquet"])
gcs.copy_object("bronze/file.parquet", "silver/file.parquet")
url = gcs.generate_presigned_url("reports/summary.csv", expires_in=3600)

# URI helper
print(gcs.uri("bronze/orders/"))  # gs://my-datalake/warehouse/bronze/orders/
```

> **Cluster setup** — Add the GCS connector JAR to your Databricks cluster Libraries:
> - Maven: `com.google.cloud.bigdataoss:gcs-connector:hadoop3-2.2.16`
> - Set Spark config: `spark.hadoop.fs.gs.impl = com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem`

### ETL Audit Lineage

```python
from pyutils.etl import DataLineageLogger

# SQL backend (any pyutils-de connector)
with MSSQLConnector.from_resolver(resolver) as conn:
    # Create table (once — idempotent)
    DataLineageLogger.create_sql_table(conn, "dbo.etl_audit_log")

    lineage = DataLineageLogger(
        "customers_etl",
        sql_connector=conn,
        sql_table="dbo.etl_audit_log",
    )

    with lineage.run("dbo.customers", "gold.dim_customers") as run:
        rows = conn.select("dbo.customers")
        run.rows_read = len(rows)
        # ... transform ...
        run.rows_written = len(output)
        run.rows_skipped = run.rows_read - run.rows_written
        run.set_metadata(env="prod", data_date="2026-03-21")

# Delta backend (Databricks)
lineage = DataLineageLogger(
    "orders_etl",
    delta_table="ops.etl_audit_log",
    spark=spark,
)
with lineage.run("dbo.orders", "gold.fact_orders") as run:
    run.rows_read = df.count()

# View all runs from this session
for r in lineage.history:
    print(r.pipeline_name, r.status, r.duration_s)

# Export run history to a DataFrame (pandas or Spark)
pdf = lineage.to_dataframe()                  # pandas
sdf = lineage.to_dataframe(spark=spark)       # Spark
```

### PII Column Encryption

```python
from pyutils.etl import ColumnEncryptor

# Generate and store a key (one-time setup)
key = ColumnEncryptor.generate_key()
# Store in Databricks Secrets:
# databricks secrets put --scope myapp --key encryption-key
# Then retrieve at runtime:
raw_key = dbutils.secrets.get("myapp", "encryption-key")
key = ColumnEncryptor.key_from_secret(raw_key)

encryptor = ColumnEncryptor(key)

# Encrypt PII columns in row dicts (connector output)
rows = conn.select("dbo.customers")
encrypted_rows = encryptor.encrypt_rows(rows, columns=["email", "phone", "ssn"])

# Write encrypted rows to the lake (PII is now opaque)
ResultSet(encrypted_rows).to_spark_dataframe(spark).write \
    .format("delta").saveAsTable("bronze.customers_encrypted")

# Decrypt for authorized notebooks
decrypted = encryptor.decrypt_rows(encrypted_rows, columns=["email", "phone", "ssn"])

# Pandas DataFrames
encrypted_df = encryptor.encrypt_dataframe(df, ["email", "ssn"])
decrypted_df  = encryptor.decrypt_dataframe(encrypted_df, ["email", "ssn"])

# Spark UDFs for SQL pipelines
encryptor.register_spark_udfs(spark, prefix="pii_")
spark.sql("""
    SELECT id, pii_encrypt(email) AS email, pii_encrypt(phone) AS phone
    FROM staging.customers
""").write.format("delta").saveAsTable("bronze.customers_encrypted")

# Spark DataFrame columns
encrypted_sdf = encryptor.encrypt_spark_columns(df, ["email", "ssn"])

# Key rotation — re-encrypt without ever persisting plaintext
new_key = ColumnEncryptor.generate_key()
rotated_rows = encryptor.rotate_key(new_key, encrypted_rows, columns=["email", "ssn"])
# rotated_rows are now encrypted with new_key; old key can be retired
```

---

## Credential Management

`CredentialResolver` resolves credentials in this priority order:

| Priority | Tier | Description |
|----------|------|-------------|
| 1 (highest) | Databricks Secrets | `dbutils.secrets.get(scope, prefix+key)` |
| 2 | Environment variables | `{PREFIX}{KEY}` uppercased (e.g. `MSSQL_PASSWORD`) |
| 3 (lowest) | Explicit value | `resolver.get("key", explicit_value="...")` — dev/test only |

```python
from pyutils.config.resolver import CredentialResolver

resolver = CredentialResolver(
    scope="myapp-prod",   # Databricks secret scope
    prefix="mssql_",      # key "password" looks for secret "mssql_password"
    dbutils=dbutils,      # pass None outside Databricks
)

# Resolves: Databricks secret "mssql_password" → env var "MSSQL_PASSWORD" → raises
password = resolver.get("password")

# With custom env var name
host = resolver.get("host", env_var="CUSTOM_DB_HOST")

# Optional (returns None instead of raising)
token = resolver.get_optional("optional_token")
```

### Setting up Databricks secrets

```bash
# Using the Databricks CLI (one-time admin setup per environment)

databricks secrets create-scope --scope myapp-prod

# SQL Server credentials
databricks secrets put --scope myapp-prod --key mssql_host
databricks secrets put --scope myapp-prod --key mssql_port       # default: 1433
databricks secrets put --scope myapp-prod --key mssql_database
databricks secrets put --scope myapp-prod --key mssql_username
databricks secrets put --scope myapp-prod --key mssql_password

# PostgreSQL credentials
databricks secrets put --scope myapp-prod --key pg_host
databricks secrets put --scope myapp-prod --key pg_database
databricks secrets put --scope myapp-prod --key pg_username
databricks secrets put --scope myapp-prod --key pg_password

# Azure Artifacts PAT (for init script)
databricks secrets put --scope myapp-prod --key azure-artifacts-pat
```

---

## Databricks Cluster Setup

### Step 1: Upload the init script

```bash
databricks fs cp scripts/databricks-init.sh dbfs:/cluster-init/pyutils-init.sh
```

### Step 2: Configure the cluster

In the Databricks cluster configuration:

1. **Advanced Options → Init Scripts**: Add `dbfs:/cluster-init/pyutils-init.sh`
2. The script installs the MSSQL ODBC Driver 18 and `pyutils-de` automatically

### Step 3: Use in notebooks

```python
# Notebooks can import pyutils immediately — no %pip needed with init script
import pyutils
from pyutils import MSSQLConnector, CredentialResolver

print(pyutils.__version__)  # 0.3.0
```

---

## Configuration Reference

### MSSQLConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `host` | str | required | SQL Server hostname or IP |
| `port` | int | `1433` | TCP port |
| `database` | str | required | Database name |
| `username` | str | required | Login username |
| `password` | str | required | Login password |
| `driver` | str | `"ODBC Driver 18 for SQL Server"` | ODBC driver name |
| `ssl_enabled` | bool | `True` | Enable TLS encryption |
| `trust_server_certificate` | bool | `False` | Skip certificate verification (dev only) |
| `connect_timeout` | int | `30` | Connection timeout in seconds |

### PostgreSQLConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `host` | str | required | PostgreSQL hostname |
| `port` | int | `5432` | TCP port |
| `database` | str | required | Database name |
| `username` | str | required | Username |
| `password` | str | required | Password |
| `schema` | str | `"public"` | Default search path schema |
| `sslmode` | str | `"require"` | SSL mode (`disable\|allow\|prefer\|require\|verify-ca\|verify-full`) |

### MySQLConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `host` | str | required | MySQL hostname |
| `port` | int | `3306` | TCP port |
| `database` | str | required | Database name |
| `username` | str | required | Username |
| `password` | str | required | Password |
| `charset` | str | `"utf8mb4"` | Character set |

### DynamoDBConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `region_name` | str | required | AWS region (e.g. `"us-east-1"`) |
| `aws_access_key_id` | str | `None` | AWS key ID (omit to use IAM role) |
| `aws_secret_access_key` | str | `None` | AWS secret (omit to use IAM role) |
| `aws_session_token` | str | `None` | Session token for temporary credentials |
| `endpoint_url` | str | `None` | Custom endpoint (LocalStack, DynamoDB Local) |
| `connect_timeout` | int | `30` | Connection timeout in seconds |
| `read_timeout` | int | `30` | Read timeout in seconds |

---

## Development

### Setup

```bash
git clone https://dev.azure.com/yourorg/pyutils/_git/pyutils
cd pyutils
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pre-commit install
```

### Running tests

```bash
# Unit tests (default — runs with mocked AWS via moto)
pytest

# With verbose output
pytest -v

# Integration tests (requires live infrastructure — see tests/integration/README.md)
pytest tests/integration/ -v -m integration
```

### Code style

```bash
black src/ tests/        # format
isort src/ tests/        # sort imports
flake8 src/ tests/       # lint
mypy src/                # type check
```

### Releasing a new version

1. Update `src/pyutils/_version.py`
2. Add an entry to `CHANGELOG.md`
3. Commit and merge to `main`
4. The CI/CD pipeline automatically builds and publishes to Azure Artifacts

---

## Project Structure

```
pyutils/
├── src/pyutils/
│   ├── __init__.py              # Public API surface
│   ├── _version.py              # Single source of version truth
│   ├── config/
│   │   ├── models.py            # Typed config dataclasses per connector
│   │   ├── resolver.py          # CredentialResolver (3-tier lookup)
│   │   └── exceptions.py        # CredentialNotFoundError, ConfigError
│   ├── connectors/
│   │   ├── base.py              # AbstractBaseConnector (ABC)
│   │   ├── rds/
│   │   │   ├── base_rds.py      # RDSBaseConnector (transactions, batch)
│   │   │   ├── mssql.py         # MSSQLConnector
│   │   │   ├── mysql.py         # MySQLConnector
│   │   │   └── postgres.py      # PostgreSQLConnector
│   │   └── nosql/
│   │       └── dynamodb.py      # DynamoDBConnector
│   ├── crud/
│   │   ├── operations.py        # CRUDMixin (+count, list_tables, describe_table)
│   │   └── result.py            # ResultSet (pandas + Spark DataFrame conversion)
│   ├── etl/
│   │   ├── data_quality.py      # DataQualityChecker — null/unique/value/FK assertions
│   │   ├── schema_utils.py      # SchemaValidator — column + type comparison
│   │   ├── spark_jdbc.py        # SparkJDBCHelper — parallel bulk reads/writes
│   │   ├── delta.py             # DeltaHelper, PartitionedWriter, SlowChangingDimension
│   │   ├── lineage.py           # DataLineageLogger, PipelineRun — ETL audit trail
│   │   ├── storage.py           # S3Helper, ADLSHelper — cloud storage I/O
│   │   ├── gcs.py               # GCSHelper — Google Cloud Storage (Spark + GCS client)
│   │   └── encryption.py        # ColumnEncryptor — Fernet AES-128 PII encryption + key rotation
│   └── utils/
│       ├── retry.py             # with_retry exponential backoff decorator
│       ├── logging.py           # NullHandler library logging setup
│       └── databricks.py        # get_dbutils, get_secret, get_spark, get_or_create_spark
├── tests/
│   ├── unit/                    # Mocked unit tests (run in CI, 307 tests)
│   └── integration/             # Live infra tests (manual)
├── scripts/
│   └── databricks-init.sh       # Cluster init script
├── azure-pipelines.yml          # CI/CD: main branch → publish
├── azure-pipelines-pr.yml       # CI: PR validation only
├── pyproject.toml               # Package metadata + tool config
├── LICENSE                      # MIT License
└── CHANGELOG.md
```

---

## CI/CD Pipeline

The Azure DevOps pipeline (`azure-pipelines.yml`) has three stages:

```
merge to main
      │
      ▼
┌─────────────────────────────────────┐
│  Stage 1: Validate                  │
│  ├─ Lint (black, isort, flake8)    │
│  ├─ Type check (mypy)              │
│  └─ Unit tests (Python 3.8–3.12)   │
└─────────────────────────────────────┘
      │ (all pass)
      ▼
┌─────────────────────────────────────┐
│  Stage 2: Build                     │
│  ├─ python -m build (.whl + .tar.gz)│
│  ├─ twine check                    │
│  └─ Version gate (skip duplicates) │
└─────────────────────────────────────┘
      │ (new version)
      ▼
┌─────────────────────────────────────┐
│  Stage 3: Publish                   │
│  ├─ Manual approval gate (ADO env) │
│  └─ twine upload → Azure Artifacts │
└─────────────────────────────────────┘
```

PRs trigger `azure-pipelines-pr.yml` which runs Stage 1 only (no build or publish).

---

## License

MIT — see [LICENSE](LICENSE) for details.
