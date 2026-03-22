"""
DynamoDBConnector: AWS DynamoDB connector via boto3.

boto3 is a core dependency of pyutils-de (always installed).

Credential priority for AWS:
  1. IAM Instance Profile on the EC2 node (preferred — no secrets needed)
  2. Databricks Secrets → CredentialResolver → explicit boto3 credentials
  3. Environment variables: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_DEFAULT_REGION

Usage:
    from pyutils import DynamoDBConnector
    from pyutils.config.models import DynamoDBConfig
    from boto3.dynamodb.conditions import Key

    # With IAM instance profile (credentials from EC2 role, nothing to configure):
    cfg = DynamoDBConfig(region_name="us-east-1")
    with DynamoDBConnector(cfg) as ddb:
        items = ddb.query_table(
            "user-events",
            key_condition_expression=Key("user_id").eq("u-123"),
        )

    # With explicit credentials (dev/test):
    from pyutils import CredentialResolver
    resolver = CredentialResolver(scope="my-scope", prefix="ddb_", dbutils=dbutils)
    with DynamoDBConnector.from_resolver(resolver) as ddb:
        item = ddb.get_item("products", key={"product_id": "p-42"})
"""

from typing import Any, Dict, Iterator, List, Optional, Sequence

import boto3  # type: ignore[import]
from botocore.config import Config as BotoConfig  # type: ignore[import]

from pyutils.config.models import DynamoDBConfig
from pyutils.config.resolver import CredentialResolver
from pyutils.connectors.base import AbstractBaseConnector
from pyutils.crud.operations import DynamoDBCRUDMixin


class DynamoDBConnector(DynamoDBCRUDMixin, AbstractBaseConnector):
    """
    AWS DynamoDB connector.

    Unlike SQL connectors, DynamoDB is not cursor-based. The SQL-oriented
    abstract methods (execute, fetch_all, fetch_one) raise NotImplementedError
    with guidance toward the correct DynamoDB CRUD methods.

    All DynamoDB operations are available via DynamoDBCRUDMixin:
        get_item, query_table, scan_table, put_item, update_item,
        delete_item, batch_write

    Args:
        config: A DynamoDBConfig instance.
    """

    def __init__(self, config: DynamoDBConfig) -> None:
        super().__init__(config)
        self._resource: Optional[Any] = None

    def connect(self) -> "DynamoDBConnector":
        """
        Initialize the boto3 DynamoDB resource.

        boto3 resources are lazy HTTP clients, so this does not make a network
        call. The first actual operation validates connectivity.
        """
        cfg: DynamoDBConfig = self._config
        boto_cfg = BotoConfig(
            connect_timeout=cfg.connect_timeout,
            read_timeout=cfg.read_timeout,
            retries={"max_attempts": cfg.max_retry_attempts, "mode": "adaptive"},
        )
        session_kwargs: Dict[str, Any] = {"region_name": cfg.region_name}
        if cfg.aws_access_key_id:
            session_kwargs.update(
                {
                    "aws_access_key_id": cfg.aws_access_key_id,
                    "aws_secret_access_key": cfg.aws_secret_access_key,
                    "aws_session_token": cfg.aws_session_token,
                }
            )
        resource_kwargs = dict(session_kwargs)
        if cfg.endpoint_url:
            resource_kwargs["endpoint_url"] = cfg.endpoint_url

        self._resource = boto3.resource("dynamodb", config=boto_cfg, **resource_kwargs)
        self._connection = self._resource  # satisfy is_connected property
        self._logger.info(
            "DynamoDB resource initialized (region: %s, endpoint: %s)",
            cfg.region_name,
            cfg.endpoint_url or "default",
        )
        return self

    def disconnect(self) -> None:
        """Release the boto3 resource reference."""
        self._connection = None
        self._resource = None
        self._logger.info("DynamoDB resource released")

    def execute(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Any:
        raise NotImplementedError(
            "DynamoDB does not support SQL statements. "
            "Use DynamoDB CRUD methods: get_item(), query_table(), scan_table(), "
            "put_item(), update_item(), delete_item(), batch_write()."
        )

    def fetch_all(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> List[Dict[str, Any]]:
        raise NotImplementedError(
            "Use query_table() for key-based queries or scan_table() for full table scans."
        )

    def fetch_one(
        self, statement: str, params: Optional[Sequence[Any]] = None
    ) -> Optional[Dict[str, Any]]:
        raise NotImplementedError("Use get_item() to retrieve a single DynamoDB item by key.")

    @classmethod
    def from_resolver(
        cls,
        resolver: CredentialResolver,
        **kwargs: Any,
    ) -> "DynamoDBConnector":
        """
        Build a DynamoDBConnector by resolving credentials from ``resolver``.

        When running on Databricks with an IAM instance profile, boto3 resolves
        credentials from the instance metadata service automatically. In that case,
        aws_access_key_id and aws_secret_access_key are not required and can be
        omitted from the secret scope.

        Databricks Secrets keys (given prefix "ddb_"):
            ddb_region, ddb_aws_access_key_id, ddb_aws_secret_access_key

        Environment variable fallbacks:
            AWS_DEFAULT_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
        """
        config = DynamoDBConfig(
            region_name=resolver.get("region", env_var="AWS_DEFAULT_REGION"),
            aws_access_key_id=resolver.get_optional(
                "aws_access_key_id", env_var="AWS_ACCESS_KEY_ID"
            ),
            aws_secret_access_key=resolver.get_optional(
                "aws_secret_access_key", env_var="AWS_SECRET_ACCESS_KEY"
            ),
            **{k: v for k, v in kwargs.items() if k in DynamoDBConfig.__dataclass_fields__},
        )
        return cls(config)
