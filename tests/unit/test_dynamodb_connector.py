"""
Unit tests for DynamoDBConnector using moto (AWS mock).

moto intercepts boto3 HTTP calls and simulates DynamoDB locally.
No real AWS credentials or infrastructure required.
"""

import pytest

pytest.importorskip("moto", reason="moto required for DynamoDB tests")
pytest.importorskip("boto3", reason="boto3 required for DynamoDB tests")

import boto3
from moto import mock_aws  # type: ignore[import]
from boto3.dynamodb.conditions import Key, Attr

from pyutils.config.models import DynamoDBConfig
from pyutils.connectors.nosql.dynamodb import DynamoDBConnector
from pyutils.config.resolver import CredentialResolver


TABLE_NAME = "test-users"
REGION = "us-east-1"


def _create_table(dynamodb_resource):
    """Helper: create a test DynamoDB table."""
    return dynamodb_resource.create_table(
        TableName=TABLE_NAME,
        KeySchema=[
            {"AttributeName": "user_id", "KeyType": "HASH"},
            {"AttributeName": "created_at", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "user_id", "AttributeType": "S"},
            {"AttributeName": "created_at", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )


class TestDynamoDBConnectorConnect:
    @mock_aws
    def test_connect_returns_self(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        connector = DynamoDBConnector(cfg)
        result = connector.connect()
        assert result is connector
        assert connector.is_connected
        connector.disconnect()

    @mock_aws
    def test_context_manager_lifecycle(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            assert ddb.is_connected
        assert not ddb.is_connected

    def test_sql_methods_raise_not_implemented(self):
        cfg = DynamoDBConfig(region_name=REGION)
        connector = DynamoDBConnector(cfg)
        connector._connection = object()  # fake connected state
        with pytest.raises(NotImplementedError, match="SQL"):
            connector.execute("SELECT 1")
        with pytest.raises(NotImplementedError):
            connector.fetch_all("SELECT 1")
        with pytest.raises(NotImplementedError):
            connector.fetch_one("SELECT 1")


class TestDynamoDBConnectorCRUD:
    @mock_aws
    def test_put_and_get_item(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            _create_table(ddb._resource)
            ddb.put_item(TABLE_NAME, item={"user_id": "u-1", "created_at": "2025-01-01", "name": "Alice"})
            item = ddb.get_item(TABLE_NAME, key={"user_id": "u-1", "created_at": "2025-01-01"})
            assert item is not None
            assert item["name"] == "Alice"

    @mock_aws
    def test_get_item_returns_none_when_not_found(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            _create_table(ddb._resource)
            item = ddb.get_item(TABLE_NAME, key={"user_id": "nonexistent", "created_at": "2025-01-01"})
            assert item is None

    @mock_aws
    def test_query_table(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            _create_table(ddb._resource)
            ddb.put_item(TABLE_NAME, item={"user_id": "u-1", "created_at": "2025-01-01", "event": "login"})
            ddb.put_item(TABLE_NAME, item={"user_id": "u-1", "created_at": "2025-01-02", "event": "purchase"})
            ddb.put_item(TABLE_NAME, item={"user_id": "u-2", "created_at": "2025-01-01", "event": "login"})

            items = ddb.query_table(TABLE_NAME, key_condition_expression=Key("user_id").eq("u-1"))
            assert len(items) == 2

    @mock_aws
    def test_scan_table(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            _create_table(ddb._resource)
            for i in range(5):
                ddb.put_item(TABLE_NAME, item={"user_id": f"u-{i}", "created_at": "2025-01-01"})
            items = ddb.scan_table(TABLE_NAME)
            assert len(items) == 5

    @mock_aws
    def test_update_item(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            _create_table(ddb._resource)
            ddb.put_item(TABLE_NAME, item={"user_id": "u-1", "created_at": "2025-01-01", "tier": "standard"})
            ddb.update_item(
                TABLE_NAME,
                key={"user_id": "u-1", "created_at": "2025-01-01"},
                update_expression="SET tier = :t",
                expression_attribute_values={":t": "gold"},
            )
            item = ddb.get_item(TABLE_NAME, key={"user_id": "u-1", "created_at": "2025-01-01"})
            assert item["tier"] == "gold"

    @mock_aws
    def test_delete_item(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            _create_table(ddb._resource)
            ddb.put_item(TABLE_NAME, item={"user_id": "u-1", "created_at": "2025-01-01"})
            ddb.delete_item(TABLE_NAME, key={"user_id": "u-1", "created_at": "2025-01-01"})
            item = ddb.get_item(TABLE_NAME, key={"user_id": "u-1", "created_at": "2025-01-01"})
            assert item is None

    @mock_aws
    def test_batch_write(self):
        cfg = DynamoDBConfig(
            region_name=REGION,
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        with DynamoDBConnector(cfg) as ddb:
            _create_table(ddb._resource)
            items = [{"user_id": f"u-{i}", "created_at": "2025-01-01"} for i in range(30)]
            ddb.batch_write(TABLE_NAME, items=items)
            all_items = ddb.scan_table(TABLE_NAME)
            assert len(all_items) == 30


class TestDynamoDBConnectorFromResolver:
    def test_from_resolver_with_env(self, monkeypatch):
        monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")
        resolver = CredentialResolver(dbutils=None)
        connector = DynamoDBConnector.from_resolver(resolver)
        assert connector._config.region_name == "eu-west-1"
        assert connector._config.aws_access_key_id is None
