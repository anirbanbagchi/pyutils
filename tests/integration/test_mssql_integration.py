"""
Integration tests for MSSQLConnector against a real SQL Server instance.

Requires environment variables:
    MSSQL_HOST, MSSQL_PORT, MSSQL_DATABASE, MSSQL_USERNAME, MSSQL_PASSWORD

Run with:
    pytest tests/integration/test_mssql_integration.py -v -m integration
"""

import os
import pytest

from pyutils.config.models import MSSQLConfig
from pyutils.connectors.rds.mssql import MSSQLConnector

pytestmark = pytest.mark.integration

pytest.importorskip("pyodbc", reason="pyodbc required for MSSQL integration tests")


@pytest.fixture(scope="module")
def mssql_connector():
    cfg = MSSQLConfig(
        host=os.environ["MSSQL_HOST"],
        port=int(os.environ.get("MSSQL_PORT", "1433")),
        database=os.environ["MSSQL_DATABASE"],
        username=os.environ["MSSQL_USERNAME"],
        password=os.environ["MSSQL_PASSWORD"],
        trust_server_certificate=True,
    )
    with MSSQLConnector(cfg) as conn:
        yield conn


@pytest.mark.integration
def test_select_one(mssql_connector):
    row = mssql_connector.fetch_one("SELECT 1 AS val")
    assert row is not None
    assert row["val"] == 1


@pytest.mark.integration
def test_create_insert_select_delete(mssql_connector):
    mssql_connector.execute(
        "IF OBJECT_ID('dbo.pyutils_test', 'U') IS NULL "
        "CREATE TABLE dbo.pyutils_test (id INT IDENTITY PRIMARY KEY, name NVARCHAR(100))"
    )
    mssql_connector.commit()
    mssql_connector.insert("dbo.pyutils_test", data={"name": "integration_test_row"})
    rows = mssql_connector.select("dbo.pyutils_test", where="name = ?", params=["integration_test_row"])
    assert len(rows) >= 1
    mssql_connector.delete("dbo.pyutils_test", where="name = ?", params=["integration_test_row"])
    mssql_connector.execute("DROP TABLE dbo.pyutils_test")
    mssql_connector.commit()
