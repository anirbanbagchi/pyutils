"""
Unit tests for configuration dataclasses.
"""

import pytest

from pyutils.config.models import (
    DynamoDBConfig,
    MSSQLConfig,
    MySQLConfig,
    PostgreSQLConfig,
    RDSConfig,
)


class TestRDSConfig:
    def test_valid_config(self):
        cfg = RDSConfig(
            host="db.example.com",
            database="mydb",
            username="user",
            password="pass",
            port=5432,
        )
        assert cfg.host == "db.example.com"
        assert cfg.ssl_enabled is True  # default

    def test_empty_host_raises(self):
        with pytest.raises(ValueError, match="host"):
            RDSConfig(host="", database="db", username="u", password="p", port=5432)

    def test_invalid_port_raises(self):
        with pytest.raises(ValueError, match="port"):
            RDSConfig(host="h", database="db", username="u", password="p", port=99999)

    def test_port_zero_raises(self):
        with pytest.raises(ValueError, match="port"):
            RDSConfig(host="h", database="db", username="u", password="p", port=0)


class TestMSSQLConfig:
    def test_default_port(self):
        cfg = MSSQLConfig(
            host="sql.example.com",
            database="mydb",
            username="sa",
            password="pass",
        )
        assert cfg.port == 1433
        assert cfg.driver == "ODBC Driver 18 for SQL Server"

    def test_trust_server_certificate_default_false(self):
        cfg = MSSQLConfig(host="h", database="db", username="u", password="p")
        assert cfg.trust_server_certificate is False


class TestMySQLConfig:
    def test_default_charset(self):
        cfg = MySQLConfig(host="mysql.example.com", database="db", username="u", password="p")
        assert cfg.charset == "utf8mb4"


class TestPostgreSQLConfig:
    def test_default_sslmode(self):
        cfg = PostgreSQLConfig(host="pg.example.com", database="db", username="u", password="p")
        assert cfg.sslmode == "require"

    def test_default_schema(self):
        cfg = PostgreSQLConfig(host="h", database="db", username="u", password="p")
        assert cfg.schema == "public"


class TestDynamoDBConfig:
    def test_valid_config_no_credentials(self):
        cfg = DynamoDBConfig(region_name="us-east-1")
        assert cfg.region_name == "us-east-1"
        assert cfg.aws_access_key_id is None

    def test_valid_config_with_credentials(self):
        cfg = DynamoDBConfig(
            region_name="us-east-1",
            aws_access_key_id="AKID",
            aws_secret_access_key="secret",
        )
        assert cfg.aws_access_key_id == "AKID"

    def test_empty_region_raises(self):
        with pytest.raises(ValueError, match="region_name"):
            DynamoDBConfig(region_name="")

    def test_partial_credentials_raises(self):
        with pytest.raises(ValueError, match="together"):
            DynamoDBConfig(
                region_name="us-east-1",
                aws_access_key_id="AKID",
                # aws_secret_access_key missing
            )
