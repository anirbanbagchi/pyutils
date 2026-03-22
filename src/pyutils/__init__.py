"""
pyutils-de: Data Engineering utility library for Databricks.

Provides connectors for Microsoft SQL Server, MySQL, PostgreSQL, and DynamoDB,
with a consistent CRUD interface, Databricks-aware credential resolution,
and a full suite of ETL utilities for data quality, schema validation,
cloud storage I/O, Delta Lake, audit lineage, and PII encryption.

Quickstart:
    from pyutils import MSSQLConnector, CredentialResolver

    resolver = CredentialResolver(scope="my-scope", prefix="mssql_", dbutils=dbutils)
    with MSSQLConnector.from_resolver(resolver) as conn:
        rows = conn.select("dbo.orders", where="status = ?", params=["ACTIVE"])

ETL utilities:
    from pyutils.etl import (
        DataQualityChecker, SchemaValidator, SparkJDBCHelper,
        DeltaHelper, PartitionedWriter, SlowChangingDimension,
        DataLineageLogger, S3Helper, ADLSHelper, ColumnEncryptor,
    )
"""

from pyutils._version import __version__
from pyutils.config.resolver import CredentialResolver
from pyutils.connectors.nosql.dynamodb import DynamoDBConnector
from pyutils.connectors.rds.mssql import MSSQLConnector
from pyutils.connectors.rds.mysql import MySQLConnector
from pyutils.connectors.rds.postgres import PostgreSQLConnector
from pyutils.crud.result import ResultSet
from pyutils.etl.data_quality import DataQualityChecker, DataQualityError
from pyutils.etl.delta import DeltaHelper, PartitionedWriter, SlowChangingDimension
from pyutils.etl.encryption import ColumnEncryptor
from pyutils.etl.lineage import DataLineageLogger, PipelineRun
from pyutils.etl.schema_utils import SchemaValidationError, SchemaValidator
from pyutils.etl.spark_jdbc import SparkJDBCHelper
from pyutils.etl.gcs import GCSHelper
from pyutils.etl.storage import ADLSHelper, S3Helper

__all__ = [
    "__version__",
    # Connectors
    "MSSQLConnector",
    "MySQLConnector",
    "PostgreSQLConnector",
    "DynamoDBConnector",
    # Credential management
    "CredentialResolver",
    # Result wrapper
    "ResultSet",
    # ETL — data quality
    "DataQualityChecker",
    "DataQualityError",
    # ETL — schema
    "SchemaValidator",
    "SchemaValidationError",
    # ETL — Spark JDBC
    "SparkJDBCHelper",
    # ETL — Delta Lake
    "DeltaHelper",
    "PartitionedWriter",
    "SlowChangingDimension",
    # ETL — lineage
    "DataLineageLogger",
    "PipelineRun",
    # ETL — cloud storage
    "S3Helper",
    "ADLSHelper",
    "GCSHelper",
    # ETL — encryption
    "ColumnEncryptor",
]
