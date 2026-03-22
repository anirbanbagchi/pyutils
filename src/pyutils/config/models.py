"""
Typed configuration dataclasses for each database backend.

Each dataclass validates its inputs in __post_init__ and provides
sensible defaults for optional fields (ports, SSL modes, etc.).
"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class RDSConfig:
    """Base configuration for all relational database backends."""

    # Required fields first (no defaults) — ordering matters for dataclass inheritance.
    # port comes after the other required fields so subclasses can safely add a default
    # (e.g. port: int = 1433) without triggering "non-default follows default" errors.
    host: str
    database: str
    username: str
    password: str
    port: int = 0               # subclasses set their dialect default (1433, 3306, 5432)
    connect_timeout: int = 30
    pool_size: int = 5
    ssl_enabled: bool = True

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError("host must not be empty")
        if not (1 <= self.port <= 65535):
            raise ValueError(f"Invalid port: {self.port}. Must be between 1 and 65535.")
        if not self.database:
            raise ValueError("database must not be empty")
        if not self.username:
            raise ValueError("username must not be empty")


@dataclass
class MSSQLConfig(RDSConfig):
    """
    Configuration for Microsoft SQL Server connections via pyodbc.

    The ODBC driver must be installed on the host system. On Databricks,
    use the cluster init script in docs/databricks_setup.rst.
    """

    port: int = 1433
    driver: str = "ODBC Driver 18 for SQL Server"
    trust_server_certificate: bool = False
    application_name: str = "pyutils-de"

    def __post_init__(self) -> None:
        if self.port == 0:
            self.port = 1433
        super().__post_init__()


@dataclass
class MySQLConfig(RDSConfig):
    """Configuration for MySQL / MariaDB connections via mysql-connector-python."""

    port: int = 3306
    charset: str = "utf8mb4"
    collation: str = "utf8mb4_unicode_ci"
    use_unicode: bool = True

    def __post_init__(self) -> None:
        if self.port == 0:
            self.port = 3306
        super().__post_init__()


@dataclass
class PostgreSQLConfig(RDSConfig):
    """Configuration for PostgreSQL connections via psycopg2."""

    port: int = 5432
    schema: str = "public"
    # disable | allow | prefer | require | verify-ca | verify-full
    sslmode: str = "require"
    application_name: str = "pyutils-de"

    def __post_init__(self) -> None:
        if self.port == 0:
            self.port = 5432
        super().__post_init__()


@dataclass
class DynamoDBConfig:
    """
    Configuration for AWS DynamoDB connections via boto3.

    When running on Databricks with an IAM instance profile, credentials are
    resolved automatically from the instance metadata service and
    aws_access_key_id / aws_secret_access_key should be left as None.
    """

    region_name: str
    aws_access_key_id: Optional[str] = None
    aws_secret_access_key: Optional[str] = None
    aws_session_token: Optional[str] = None
    # Set endpoint_url for local DynamoDB / LocalStack in development:
    endpoint_url: Optional[str] = None
    connect_timeout: int = 30
    read_timeout: int = 30
    max_retry_attempts: int = 3

    def __post_init__(self) -> None:
        if not self.region_name:
            raise ValueError("region_name must not be empty")
        # Ensure both key and secret are provided together
        key_provided = self.aws_access_key_id is not None
        secret_provided = self.aws_secret_access_key is not None
        if key_provided != secret_provided:
            raise ValueError(
                "aws_access_key_id and aws_secret_access_key must be provided together, "
                "or both omitted to use the IAM instance profile / environment credentials."
            )
