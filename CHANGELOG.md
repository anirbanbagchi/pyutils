# Changelog

All notable changes to `pyutils-de` are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).
This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Version bumps in `src/pyutils/_version.py` are the sole trigger for publishing
a new package to the Azure Artifacts feed.

---

## [Unreleased]

---

## [0.3.0] — 2026-03-21

### Added

**GCS support (`pyutils.etl.GCSHelper`)**
- New `GCSHelper` class with Spark-based reads/writes (Parquet, CSV, JSON, Delta) via `gs://` URIs
- Raw GCS client operations: `list_objects`, `upload_file`, `download_file`, `delete_objects`, `copy_object`, `generate_presigned_url`
- `from_resolver()` factory method for Databricks Secrets integration
- New optional dependency group `[gcs]` — `google-cloud-storage>=2.0`
- Exported from `pyutils.etl` and top-level `pyutils`

**Delta Lake — `DeltaHelper`**
- `time_travel(version, timestamp)` — read a historical snapshot of a Delta table
- `describe_history(limit)` — return the Delta operation history as a Spark DataFrame
- `restore(version, timestamp)` — restore a Delta table to a prior version or timestamp

**Delta Lake — `PartitionedWriter`**
- `is_path` constructor parameter — explicit override for table-vs-path detection (replaces fragile `"/" in target` heuristic)
- `write_streaming(df, checkpoint_path, output_mode, trigger_once)` — Spark Structured Streaming output

**CRUD operations**
- `CRUDMixin.insert_many(table, rows)` — bulk insert via `executemany`; returns row count
- `CRUDMixin.truncate(table)` — `TRUNCATE TABLE` with auto-commit
- `CRUDMixin.insert(table, data, return_id, id_column)` — `id_column` parameter now supported
- `MSSQLConnector.insert(return_id, id_column)` override — uses `OUTPUT INSERTED.[col]` for reliable PK retrieval
- `PostgreSQLConnector.insert(return_id, id_column)` override — uses `RETURNING col` for reliable PK retrieval

**Connectors**
- `RDSBaseConnector.ping()` — `SELECT 1` health check; returns `True`/`False`

**DataQualityChecker**
- `assert_referential_integrity(column, reference_values)` — validates FK relationships in-memory
- `assert_value_range(column, min_val, max_val)` — validates numeric/date/string ranges; works with any comparable type

**ColumnEncryptor**
- `rotate_key(new_key, rows, columns)` — re-encrypt row dicts from old key to new key without persisting plaintext
- Cached Spark UDFs as instance attributes (`_enc_udf`, `_dec_udf`) — created once per encryptor instance
- `encrypt_dataframe` / `decrypt_dataframe` — fixed redundant null-check lambda; now delegates directly to `encrypt_value` / `decrypt_value`

**DataLineageLogger**
- `to_dataframe(spark)` — export run history to pandas or Spark DataFrame

**ResultSet**
- `to_json(indent)` — serialize result set to JSON string; non-serializable types (datetime, Decimal) auto-converted to strings

**S3Helper**
- `copy_object(src_key, dst_key)` — server-side copy within the same bucket
- `generate_presigned_url(key, expires_in)` — generate temporary signed URLs
- Lazy boto3 client cache — client created once on first use, not per call
- `__repr__` — shows bucket, prefix, region without exposing credentials
- Credential pair validation — raises `ValueError` if `aws_access_key_id` is provided without `aws_secret_access_key`

### Fixed

- **SCD2 `expired_records` count** — was incorrectly returning `new_records` value; now reads `numTargetRowsUpdated` from Delta MERGE history
- **Dead `changed_or_new_condition` variable** in `SlowChangingDimension.apply()` — computed but never used; removed
- **SQL injection in `PartitionedWriter.write_incremental`** — watermark filter changed from f-string to `F.col(watermark_column) > watermark_value` (PySpark Column API)
- **`DataLineageLogger._log_summary` TypeError** — `None` duration now formatted as `"n/a"` instead of crashing with `:.1f` format spec
- **Dual `datetime.now()` in `PipelineRun`** — `_start_ts` and `started_at` now derived from a single timestamp call
- **`DataLineageLogger.create_sql_table` schema stripping** — `table_exists` now called with `(table_name, schema=schema_name)` instead of the full `schema.table` string
- **`upsert_many` KeyError** — MSSQL/PostgreSQL `upsert()` overrides return `"merged"`/`"upserted"` instead of `"updated"`; normalised to the `"updated"` bucket

### Changed

- `_is_path()` module-level helper and `_PATH_PREFIXES` tuple replace fragile `"/" in target` string check throughout `delta.py`

### Package

- Version bumped to `0.3.0`
- Optional dependency group `[gcs]` — `google-cloud-storage>=2.0`
- `[all]` extra updated to include `google-cloud-storage>=2.0`
- Unit test suite expanded from 244 → 307 tests

---

## [0.2.0] — 2026-03-21

### Added

**ETL module (`pyutils.etl`)**
- `DeltaHelper` — SCD Type 1 MERGE INTO with Delta Lake; `optimize()` with optional ZORDER; `vacuum()` with configurable retention; `overwrite()` / `append()` helpers
- `PartitionedWriter` — Dynamic partition overwrite via `replaceWhere`; `write_date_partition()` for daily loads; `write_incremental()` for watermark-based writes; multi-column partitioning
- `SlowChangingDimension` — SCD Type 2 with `valid_from` / `valid_to` / `is_current` tracking; `get_current()` and `get_history(key_values)` readers
- `DataLineageLogger` — ETL audit trail via context manager; SQL backend (any pyutils connector) or Delta Lake backend; `create_sql_table()` with dialect-aware DDL (MSSQL, PostgreSQL, MySQL)
- `PipelineRun` — Tracks `rows_read`, `rows_written`, `rows_skipped`, `status`, `duration_s`, `error_message`, arbitrary `metadata`; serialises to `to_dict()` for SQL/Delta writes
- `S3Helper` — Spark-based read/write (Parquet, CSV, JSON, Delta) via `s3a://` URIs; boto3 metadata ops (`list_objects`, `upload_file`, `download_file`, `delete_objects`) with no SparkSession required; `from_resolver()` for Databricks Secrets integration
- `ADLSHelper` — Spark-based read/write on Azure ADLS Gen2 via `abfss://` URIs; OAuth2 Service Principal auth via Spark Hadoop conf; optional metastore registration on Delta writes via `table_name`; `from_resolver()` integration
- `ColumnEncryptor` — Fernet (AES-128-CBC + HMAC-SHA256) PII column encryption; `generate_key()` / `key_from_secret()`; `encrypt/decrypt_value()`, `encrypt/decrypt_rows()`, `encrypt/decrypt_dataframe()` (pandas), `encrypt/decrypt_spark_columns()` (Spark); `register_spark_udfs()` for SQL pipeline integration; null passthrough mode

**Dialect-native upsert**
- `CRUDMixin.upsert(table, data, key_columns)` — base non-atomic UPDATE-then-INSERT fallback
- `CRUDMixin.upsert_many(table, rows, key_columns)` — bulk upsert returning `{"inserted": N, "updated": M}`
- `MSSQLConnector.upsert()` override — atomic T-SQL `MERGE INTO ... USING ... ON ... WHEN MATCHED ... WHEN NOT MATCHED`
- `PostgreSQLConnector.upsert()` override — atomic `INSERT ... ON CONFLICT (...) DO UPDATE SET`
- `MySQLConnector.upsert()` override — atomic `INSERT ... ON DUPLICATE KEY UPDATE` (or `INSERT IGNORE` for key-only rows)

**Table introspection**
- `CRUDMixin.count(table, where, params)` — `SELECT COUNT(*)`
- `CRUDMixin.list_tables(schema)` — queries `INFORMATION_SCHEMA.TABLES`
- `CRUDMixin.describe_table(table, schema)` — queries `INFORMATION_SCHEMA.COLUMNS` with ordinal position, data type, nullability, and precision
- `CRUDMixin.table_exists(table, schema)` — boolean check via `describe_table`

**Spark / Databricks**
- `get_spark()` now tries `SparkSession.getActiveSession()` (Spark 3+) as a second path for Databricks Jobs before returning `None`
- `get_or_create_spark(app_name)` — creates or returns a local SparkSession; helpful for local development and testing
- `ResultSet.to_spark_dataframe(spark, schema)` — accepts optional `schema`; uses native Spark 3 row creation; falls back to pandas bridge only if needed

**Package**
- `LICENSE` — MIT License 2026
- Optional dependency group `[encryption]` — `cryptography>=41`
- Optional dependency group `[spark]` — `pyspark>=3.3` (local dev; pre-installed on Databricks)
- Updated `[all]` extra to include `cryptography`
- Updated `[dev]` extra to include `moto[dynamodb,s3]>=4`, `boto3-stubs[dynamodb,s3]`, `cryptography>=41`
- Unit test suite expanded from 83 → 244 tests

---

## [0.1.0] — 2026-03-21

### Added
- `MSSQLConnector` — Microsoft SQL Server connector via pyodbc (ODBC Driver 18)
- `MySQLConnector` — MySQL / MariaDB connector via mysql-connector-python
- `PostgreSQLConnector` — PostgreSQL connector via psycopg2-binary
- `DynamoDBConnector` — AWS DynamoDB connector via boto3 with full CRUD support
- `CredentialResolver` — Three-tier credential resolution (Databricks Secrets → env vars → explicit)
- `CRUDMixin` — `select`, `insert`, `update`, `delete`, `query` for all SQL connectors
- `DynamoDBCRUDMixin` — `get_item`, `query_table`, `scan_table`, `put_item`, `update_item`, `delete_item`, `batch_write`, `batch_delete`
- `ResultSet` — Result wrapper with `.to_dataframe()` and `.to_spark_dataframe(spark)` converters
- `with_retry` decorator — Exponential backoff for transient connection failures
- `TransactionContext` — Context manager for explicit SQL transaction blocks
- Databricks cluster init script (`scripts/databricks-init.sh`)
- Azure DevOps CI/CD pipelines (`azure-pipelines.yml`, `azure-pipelines-pr.yml`)
- Unit test suite with moto-based DynamoDB mocking
- Optional dependency groups: `[mssql]`, `[mysql]`, `[postgres]`, `[pandas]`, `[all]`, `[dev]`
