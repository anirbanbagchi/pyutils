"""
Database connectors for pyutils-de.

Available connectors:
    - MSSQLConnector   — Microsoft SQL Server (via pyodbc)
    - MySQLConnector   — MySQL / MariaDB (via mysql-connector-python)
    - PostgreSQLConnector — PostgreSQL (via psycopg2)
    - DynamoDBConnector   — AWS DynamoDB (via boto3)
"""

from pyutils.connectors.base import AbstractBaseConnector
from pyutils.connectors.nosql.dynamodb import DynamoDBConnector
from pyutils.connectors.rds.mssql import MSSQLConnector
from pyutils.connectors.rds.mysql import MySQLConnector
from pyutils.connectors.rds.postgres import PostgreSQLConnector

__all__ = [
    "AbstractBaseConnector",
    "MSSQLConnector",
    "MySQLConnector",
    "PostgreSQLConnector",
    "DynamoDBConnector",
]
