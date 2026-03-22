"""
Shared pytest fixtures for pyutils-de unit tests.
"""

import pytest

from tests.fixtures.mock_secrets import make_mock_dbutils


@pytest.fixture
def mock_dbutils():
    """A mock dbutils with a pre-populated set of secrets."""
    return make_mock_dbutils(
        {
            "mssql_host": "sql-server.example.com",
            "mssql_port": "1433",
            "mssql_database": "testdb",
            "mssql_username": "sa",
            "mssql_password": "SuperSecret1!",
            "mysql_host": "mysql.example.com",
            "mysql_port": "3306",
            "mysql_database": "testdb",
            "mysql_username": "root",
            "mysql_password": "rootpass",
            "pg_host": "postgres.example.com",
            "pg_port": "5432",
            "pg_database": "testdb",
            "pg_username": "pguser",
            "pg_password": "pgpass",
            "ddb_region": "us-east-1",
        }
    )


@pytest.fixture
def mssql_env(monkeypatch):
    """Set MSSQL environment variables for resolver testing."""
    monkeypatch.setenv("MSSQL_HOST", "env-sql.example.com")
    monkeypatch.setenv("MSSQL_PORT", "1433")
    monkeypatch.setenv("MSSQL_DATABASE", "envdb")
    monkeypatch.setenv("MSSQL_USERNAME", "envuser")
    monkeypatch.setenv("MSSQL_PASSWORD", "envpass")


@pytest.fixture
def pg_env(monkeypatch):
    """Set PostgreSQL environment variables for resolver testing."""
    monkeypatch.setenv("PG_HOST", "env-pg.example.com")
    monkeypatch.setenv("PG_PORT", "5432")
    monkeypatch.setenv("PG_DATABASE", "envdb")
    monkeypatch.setenv("PG_USERNAME", "envuser")
    monkeypatch.setenv("PG_PASSWORD", "envpass")


@pytest.fixture
def aws_env(monkeypatch):
    """Set AWS environment variables for DynamoDB resolver testing."""
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
