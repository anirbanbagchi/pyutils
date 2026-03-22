"""
Integration tests for DynamoDBConnector against a real DynamoDB endpoint.

Requires:
    AWS_DEFAULT_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
    (or a LocalStack endpoint via DYNAMODB_ENDPOINT_URL)

Run with:
    pytest tests/integration/test_dynamodb_integration.py -v -m integration
"""

import os
import pytest

from pyutils.config.models import DynamoDBConfig
from pyutils.connectors.nosql.dynamodb import DynamoDBConnector

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def ddb_connector():
    cfg = DynamoDBConfig(
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        endpoint_url=os.environ.get("DYNAMODB_ENDPOINT_URL"),
    )
    with DynamoDBConnector(cfg) as conn:
        yield conn


@pytest.mark.integration
def test_put_and_retrieve_item(ddb_connector):
    table = os.environ.get("DYNAMODB_TEST_TABLE", "pyutils-integration-test")
    ddb_connector.put_item(table, item={"pk": "integration-test", "sk": "v1", "data": "hello"})
    item = ddb_connector.get_item(table, key={"pk": "integration-test", "sk": "v1"})
    assert item is not None
    assert item["data"] == "hello"
    ddb_connector.delete_item(table, key={"pk": "integration-test", "sk": "v1"})
