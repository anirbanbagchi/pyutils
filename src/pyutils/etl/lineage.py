"""
DataLineageLogger: ETL audit trail for tracking data pipeline runs.

Records source-to-target movement with row counts, timing, status, and
custom metadata. Supports two storage backends:

  - SQL table (any pyutils-de connector — good for transactional databases)
  - Delta Lake table (recommended for Databricks lakehouses)
  - Console/Python logging (fallback with zero dependencies)

The audit schema is:
    run_id        UUID of this pipeline run
    pipeline_name Human-readable name of the pipeline
    source        Source identifier (table, file, topic, etc.)
    target        Target identifier
    rows_read     Rows read from source
    rows_written  Rows written to target
    rows_skipped  Rows skipped (duplicates, quality failures, etc.)
    status        "running" | "success" | "failed"
    started_at    ISO timestamp
    finished_at   ISO timestamp (None while running)
    duration_s    Wall-clock seconds
    error_message Error string if status == "failed"
    metadata      JSON string of custom key/value pairs

Example:
    from pyutils.etl import DataLineageLogger

    logger = DataLineageLogger(pipeline_name="customers_etl")

    with logger.run("dbo.customers", "gold.dim_customers") as run:
        rows = conn.select("dbo.customers")
        run.rows_read = len(rows)

        # ... transform ...
        run.rows_written = len(transformed)
        run.rows_skipped = len(rows) - len(transformed)
"""

from __future__ import annotations

import json
import logging as _logging
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Generator, List, Optional

logger = _logging.getLogger(__name__)


class PipelineRun:
    """
    Represents a single ETL pipeline execution.

    Do not instantiate directly — use ``DataLineageLogger.run()`` context manager.
    """

    def __init__(
        self,
        run_id: str,
        pipeline_name: str,
        source: str,
        target: str,
    ) -> None:
        self.run_id = run_id
        self.pipeline_name = pipeline_name
        self.source = source
        self.target = target
        self.rows_read: int = 0
        self.rows_written: int = 0
        self.rows_skipped: int = 0
        self.status: str = "running"
        # Use a single timestamp so started_at and _start_ts are identical
        self._start_ts: datetime = datetime.now(timezone.utc)
        self.started_at: str = self._start_ts.isoformat()
        self.finished_at: Optional[str] = None
        self.duration_s: Optional[float] = None
        self.error_message: Optional[str] = None
        self._metadata: Dict[str, Any] = {}

    def set_metadata(self, **kwargs: Any) -> "PipelineRun":
        """
        Attach arbitrary key/value metadata to this run.

        Returns:
            self, for method chaining.

        Example:
            run.set_metadata(env="prod", data_date="2026-03-21", version="1.2")
        """
        self._metadata.update(kwargs)
        return self

    def _finalize(self, error: Optional[Exception] = None) -> None:
        now = datetime.now(timezone.utc)
        self.finished_at = now.isoformat()
        self.duration_s = (now - self._start_ts).total_seconds()
        if error:
            self.status = "failed"
            self.error_message = str(error)
        else:
            self.status = "success"

    def to_dict(self) -> Dict[str, Any]:
        """Return the run as a flat dict suitable for inserting into an audit table."""
        return {
            "run_id": self.run_id,
            "pipeline_name": self.pipeline_name,
            "source": self.source,
            "target": self.target,
            "rows_read": self.rows_read,
            "rows_written": self.rows_written,
            "rows_skipped": self.rows_skipped,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_s": self.duration_s,
            "error_message": self.error_message,
            "metadata": json.dumps(self._metadata) if self._metadata else None,
        }


class DataLineageLogger:
    """
    ETL audit logger that records pipeline run metadata.

    Supports three storage backends (configure one or more):
      - SQL connector (any pyutils-de RDS connector)
      - Delta Lake table (Databricks)
      - Console/Python logging (always-on fallback)

    Args:
        pipeline_name: Human-readable name for this pipeline.
        sql_connector: Optional pyutils-de SQL connector for writing to an
                       audit SQL table (table must exist).
        sql_table: Table name for SQL backend (default ``"etl_audit_log"``).
        delta_table: Delta table name for Databricks backend.
        spark: SparkSession required when ``delta_table`` is set.
        log_to_console: Always log run summaries via Python logging (default True).

    Example:
        # SQL backend
        lineage = DataLineageLogger(
            pipeline_name="orders_etl",
            sql_connector=conn,
            sql_table="dbo.etl_audit_log",
        )

        # Delta backend (Databricks)
        lineage = DataLineageLogger(
            pipeline_name="orders_etl",
            delta_table="ops.etl_audit_log",
            spark=spark,
        )

        # Context manager — handles timing, status, and errors automatically
        with lineage.run("dbo.orders", "gold.fact_orders") as run:
            rows = conn.select("dbo.orders")
            run.rows_read = len(rows)
            # ... transform ...
            run.rows_written = len(output_rows)
    """

    def __init__(
        self,
        pipeline_name: str,
        sql_connector: Optional[Any] = None,
        sql_table: str = "etl_audit_log",
        delta_table: Optional[str] = None,
        spark: Optional[Any] = None,
        log_to_console: bool = True,
    ) -> None:
        self._pipeline = pipeline_name
        self._sql_connector = sql_connector
        self._sql_table = sql_table
        self._delta_table = delta_table
        self._spark = spark
        self._log_to_console = log_to_console
        self._history: List[PipelineRun] = []

    @contextmanager
    def run(
        self,
        source: str,
        target: str,
        run_id: Optional[str] = None,
    ) -> Generator[PipelineRun, None, None]:
        """
        Context manager for a pipeline run. Handles timing and error capture.

        Args:
            source: Source identifier (table name, S3 path, topic, etc.).
            target: Target identifier.
            run_id: Optional custom run ID (UUID string). Auto-generated if None.

        Yields:
            PipelineRun instance. Mutate ``rows_read``, ``rows_written``,
            ``rows_skipped``, and call ``set_metadata()`` as needed.

        Example:
            with lineage.run("dbo.orders", "gold.fact_orders") as run:
                rows = conn.select("dbo.orders")
                run.rows_read = len(rows)
                processed = transform(rows)
                run.rows_written = len(processed)
                run.set_metadata(data_date="2026-03-21")
        """
        rid = run_id or str(uuid.uuid4())
        pipeline_run = PipelineRun(rid, self._pipeline, source, target)
        error: Optional[Exception] = None
        try:
            yield pipeline_run
        except Exception as exc:
            error = exc
            raise
        finally:
            pipeline_run._finalize(error)
            self._history.append(pipeline_run)
            self._persist(pipeline_run)
            if self._log_to_console:
                self._log_summary(pipeline_run)

    def _persist(self, run: PipelineRun) -> None:
        """Write the completed run to configured backends."""
        row = run.to_dict()

        # SQL backend
        if self._sql_connector is not None:
            try:
                self._sql_connector.insert(self._sql_table, row)
            except Exception as exc:
                logger.warning("DataLineageLogger: SQL write failed: %s", exc)

        # Delta backend
        if self._delta_table and self._spark:
            try:
                df = self._spark.createDataFrame([row])
                df.write.format("delta").mode("append").saveAsTable(self._delta_table)
            except Exception as exc:
                logger.warning("DataLineageLogger: Delta write failed: %s", exc)

    def _log_summary(self, run: PipelineRun) -> None:
        duration = f"{run.duration_s:.1f}s" if run.duration_s is not None else "n/a"
        msg = (
            f"[{run.pipeline_name}] {run.source} → {run.target} | "
            f"status={run.status} read={run.rows_read} written={run.rows_written} "
            f"skipped={run.rows_skipped} duration={duration}"
        )
        if run.status == "failed":
            logger.error(msg + f" error={run.error_message}")
        else:
            logger.info(msg)

    @staticmethod
    def create_sql_table(connector: Any, table: str = "etl_audit_log") -> None:
        """
        Create the audit log table in a SQL database.

        Dialect-specific DDL is chosen based on the connector type.
        Safe to call multiple times — checks for existence first.

        Args:
            connector: A connected pyutils-de SQL connector.
            table: Table name to create, optionally schema-qualified
                   (e.g. ``"dbo.etl_audit_log"`` or ``"public.etl_audit_log"``).

        Example:
            with MSSQLConnector.from_resolver(resolver) as conn:
                DataLineageLogger.create_sql_table(conn, "dbo.etl_audit_log")
        """
        connector_type = type(connector).__name__

        # Split schema.table correctly so table_exists uses both parts
        parts = table.split(".")
        table_name = parts[-1]
        schema_name = parts[-2] if len(parts) >= 2 else None

        if connector.table_exists(table_name, schema=schema_name):
            return

        if "MSSQL" in connector_type:
            ddl = f"""
            CREATE TABLE {table} (
                run_id          NVARCHAR(36)    NOT NULL,
                pipeline_name   NVARCHAR(255)   NOT NULL,
                source          NVARCHAR(500),
                target          NVARCHAR(500),
                rows_read       BIGINT          DEFAULT 0,
                rows_written    BIGINT          DEFAULT 0,
                rows_skipped    BIGINT          DEFAULT 0,
                status          NVARCHAR(20),
                started_at      NVARCHAR(50),
                finished_at     NVARCHAR(50),
                duration_s      FLOAT,
                error_message   NVARCHAR(MAX),
                metadata        NVARCHAR(MAX),
                CONSTRAINT PK_{table.replace('.', '_')} PRIMARY KEY (run_id)
            )"""
        elif "PostgreSQL" in connector_type:
            ddl = f"""
            CREATE TABLE {table} (
                run_id          VARCHAR(36)     NOT NULL PRIMARY KEY,
                pipeline_name   VARCHAR(255)    NOT NULL,
                source          VARCHAR(500),
                target          VARCHAR(500),
                rows_read       BIGINT          DEFAULT 0,
                rows_written    BIGINT          DEFAULT 0,
                rows_skipped    BIGINT          DEFAULT 0,
                status          VARCHAR(20),
                started_at      VARCHAR(50),
                finished_at     VARCHAR(50),
                duration_s      FLOAT,
                error_message   TEXT,
                metadata        TEXT
            )"""
        else:  # MySQL
            ddl = f"""
            CREATE TABLE {table} (
                run_id          VARCHAR(36)     NOT NULL PRIMARY KEY,
                pipeline_name   VARCHAR(255)    NOT NULL,
                source          VARCHAR(500),
                target          VARCHAR(500),
                rows_read       BIGINT          DEFAULT 0,
                rows_written    BIGINT          DEFAULT 0,
                rows_skipped    BIGINT          DEFAULT 0,
                status          VARCHAR(20),
                started_at      VARCHAR(50),
                finished_at     VARCHAR(50),
                duration_s      DOUBLE,
                error_message   LONGTEXT,
                metadata        LONGTEXT
            )"""
        connector.execute(ddl)
        connector.commit()
        logger.info("Created ETL audit table: %s", table)

    @property
    def history(self) -> List[PipelineRun]:
        """Return all PipelineRun records logged in this session."""
        return list(self._history)

    def summary(self) -> List[Dict[str, Any]]:
        """Return run history as a list of dicts."""
        return [r.to_dict() for r in self._history]

    def to_dataframe(self, spark: Optional[Any] = None) -> Any:
        """
        Export run history to a pandas or Spark DataFrame.

        Args:
            spark: Optional SparkSession. When provided, returns a Spark DataFrame.
                   When None, returns a pandas DataFrame.

        Returns:
            pandas.DataFrame or pyspark.sql.DataFrame of audit records.

        Raises:
            ImportError: If pandas is not installed and spark is None.

        Example:
            # Pandas (local / notebook)
            df = lineage.to_dataframe()

            # Spark (Databricks)
            spark_df = lineage.to_dataframe(spark=spark)
            spark_df.write.format("delta").saveAsTable("ops.lineage_audit")
        """
        rows = self.summary()
        if spark is not None:
            return spark.createDataFrame(rows)
        try:
            import pandas as pd  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "pandas is required for to_dataframe() without spark. "
                "Install with: pip install pyutils-de[pandas]"
            ) from exc
        return pd.DataFrame(rows)
