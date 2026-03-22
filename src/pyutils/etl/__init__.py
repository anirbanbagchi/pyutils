"""
pyutils.etl — Data Engineering ETL utilities.

Modules:
    data_quality  DataQualityChecker  — null checks, row counts, duplicate detection
    schema_utils  SchemaValidator     — column-level schema comparison and enforcement
    spark_jdbc    SparkJDBCHelper     — bulk reads and writes via Spark JDBC
    delta         DeltaHelper         — SCD1 MERGE INTO for Delta Lake
                  PartitionedWriter   — partitioned Delta writes
                  SlowChangingDimension — SCD2 with valid_from/valid_to/is_current
    lineage       DataLineageLogger   — ETL audit trail (SQL or Delta backend)
    storage       S3Helper            — AWS S3 read/write (Spark + boto3)
                  ADLSHelper          — Azure ADLS Gen2 read/write (Spark)
    gcs           GCSHelper           — Google Cloud Storage read/write (Spark + GCS client)
    encryption    ColumnEncryptor     — PII column encryption/decryption (Fernet)
"""

from pyutils.etl.data_quality import DataQualityChecker, DataQualityError
from pyutils.etl.delta import DeltaHelper, PartitionedWriter, SlowChangingDimension
from pyutils.etl.encryption import ColumnEncryptor
from pyutils.etl.gcs import GCSHelper
from pyutils.etl.lineage import DataLineageLogger, PipelineRun
from pyutils.etl.schema_utils import SchemaValidationError, SchemaValidator
from pyutils.etl.spark_jdbc import SparkJDBCHelper
from pyutils.etl.storage import ADLSHelper, S3Helper

__all__ = [
    # Data quality
    "DataQualityChecker",
    "DataQualityError",
    # Schema
    "SchemaValidator",
    "SchemaValidationError",
    # Spark JDBC
    "SparkJDBCHelper",
    # Delta
    "DeltaHelper",
    "PartitionedWriter",
    "SlowChangingDimension",
    # Lineage
    "DataLineageLogger",
    "PipelineRun",
    # Storage
    "S3Helper",
    "ADLSHelper",
    "GCSHelper",
    # Encryption
    "ColumnEncryptor",
]
