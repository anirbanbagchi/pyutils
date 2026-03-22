# Integration Tests

Integration tests require live database infrastructure. They are **excluded from the default pytest run** and CI pipeline unit test stages.

## Running Integration Tests

### Prerequisites

Set the following environment variables before running:

**SQL Server:**
```bash
export MSSQL_HOST=your-sql-server.database.windows.net
export MSSQL_PORT=1433
export MSSQL_DATABASE=testdb
export MSSQL_USERNAME=testuser
export MSSQL_PASSWORD=YourPassword123!
```

**MySQL:**
```bash
export MYSQL_HOST=your-mysql.rds.amazonaws.com
export MYSQL_PORT=3306
export MYSQL_DATABASE=testdb
export MYSQL_USERNAME=admin
export MYSQL_PASSWORD=yourpassword
```

**PostgreSQL:**
```bash
export PG_HOST=your-postgres.rds.amazonaws.com
export PG_PORT=5432
export PG_DATABASE=testdb
export PG_USERNAME=postgres
export PG_PASSWORD=yourpassword
```

**DynamoDB:**
```bash
export AWS_DEFAULT_REGION=us-east-1
export AWS_ACCESS_KEY_ID=AKID...
export AWS_SECRET_ACCESS_KEY=secret...
# Or use IAM instance profile — no env vars needed
```

### Run integration tests

```bash
pytest tests/integration/ -v -m integration
```

### Run against a local DynamoDB (LocalStack)

```bash
# Start LocalStack
docker run -d -p 4566:4566 localstack/localstack

# Run tests with local endpoint
export AWS_DEFAULT_REGION=us-east-1
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export DYNAMODB_ENDPOINT_URL=http://localhost:4566

pytest tests/integration/test_dynamodb_integration.py -v
```
