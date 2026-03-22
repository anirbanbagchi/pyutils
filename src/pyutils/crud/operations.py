"""
CRUD mixin classes for SQL and DynamoDB connectors.

CRUDMixin:          Mixed into all RDS connectors (MSSQL, MySQL, PostgreSQL).
DynamoDBCRUDMixin:  Mixed into DynamoDBConnector.

Security: All SQL operations are parameterized. Never pass user-controlled
values by string formatting into SQL statements.
"""

from typing import Any, Dict, List, Optional, Sequence


class CRUDMixin:
    """
    SQL CRUD convenience methods.

    Mixed into all RDS connectors via Python MRO. These methods call
    self.fetch_all(), self.execute(), self.commit(), and self._placeholder()
    which are provided by RDSBaseConnector and the concrete connector.

    All column and table names are injected as string literals (not parameters)
    because DB-API 2.0 does not support parameterized identifiers. Caller code
    is responsible for validating table and column names before passing them here.
    Row values are always parameterized.
    """

    def select(
        self,
        table: str,
        columns: Sequence[str] = ("*",),
        where: Optional[str] = None,
        params: Optional[Sequence[Any]] = None,
        limit: Optional[int] = None,
        order_by: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Execute a SELECT query and return matching rows.

        Args:
            table: Table name (may include schema, e.g. "dbo.orders").
            columns: Column names to select. Defaults to all columns ("*").
            where: WHERE clause string with parameterized placeholders,
                   e.g. "status = ? AND created_date > ?".
            params: Values bound to WHERE clause placeholders.
            limit: Maximum number of rows to return. Uses ANSI FETCH FIRST syntax;
                   MSSQLConnector overrides this to use TOP N.
            order_by: ORDER BY clause, e.g. "created_date DESC".

        Returns:
            List of column-keyed dicts, one per row.

        Example:
            rows = conn.select(
                "orders",
                columns=["order_id", "total"],
                where="status = ? AND customer_id = ?",
                params=["ACTIVE", 42],
                limit=100,
                order_by="created_date DESC",
            )
        """
        col_str = ", ".join(columns)
        sql = f"SELECT {col_str} FROM {table}"
        if where:
            sql += f" WHERE {where}"
        if order_by:
            sql += f" ORDER BY {order_by}"
        if limit is not None:
            sql += f" FETCH FIRST {limit} ROWS ONLY"
        return self.fetch_all(sql, params)  # type: ignore[attr-defined]

    def insert(
        self,
        table: str,
        data: Dict[str, Any],
        return_id: bool = False,
        id_column: Optional[str] = None,
    ) -> Optional[Any]:
        """
        Insert a single row into ``table``.

        Args:
            table: Table name (may include schema).
            data: Dict mapping column names to values.
            return_id: If True, attempt to return the generated primary key.
            id_column: Name of the auto-generated primary key column. When set
                       alongside ``return_id=True``, dialect-specific connectors
                       (MSSQL: OUTPUT INSERTED, PostgreSQL: RETURNING) return the
                       exact PK value. Without this, the result is driver-specific.

        Returns:
            The generated primary key if return_id=True, else None.

        Example:
            order_id = conn.insert(
                "orders",
                {"customer_id": 42, "total": 99.99, "status": "PENDING"},
                return_id=True,
                id_column="order_id",
            )
        """
        columns = list(data.keys())
        placeholders = self._placeholder_list(len(columns))  # type: ignore[attr-defined]
        sql = (
            f"INSERT INTO {table} ({', '.join(columns)}) "
            f"VALUES ({placeholders})"
        )
        cursor = self.execute(sql, list(data.values()))  # type: ignore[attr-defined]
        self.commit()  # type: ignore[attr-defined]
        if return_id:
            # Fallback: try lastrowid (works reliably for MySQL)
            return getattr(cursor, "lastrowid", None)
        return None

    def insert_many(
        self,
        table: str,
        rows: List[Dict[str, Any]],
    ) -> int:
        """
        Insert multiple rows into ``table`` efficiently using executemany.

        All rows are committed as a single transaction. Rows must share the
        same set of column names (order does not matter).

        Args:
            table: Table name (may include schema, e.g. "dbo.orders").
            rows: List of row dicts to insert. Must be non-empty.

        Returns:
            Total number of rows inserted.

        Example:
            count = conn.insert_many(
                "dbo.events",
                rows=[
                    {"event_id": "e-1", "ts": "2026-03-21", "type": "login"},
                    {"event_id": "e-2", "ts": "2026-03-21", "type": "purchase"},
                ],
            )
        """
        if not rows:
            return 0
        columns = list(rows[0].keys())
        placeholders = self._placeholder_list(len(columns))  # type: ignore[attr-defined]
        sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"
        params_seq = [list(row.values()) for row in rows]
        return self.executemany(sql, params_seq)  # type: ignore[attr-defined]

    def truncate(self, table: str) -> None:
        """
        Remove all rows from ``table`` using TRUNCATE TABLE.

        Much faster than ``DELETE FROM table`` for large tables as it does not
        log individual row deletions. Use with caution — it cannot be rolled back
        in all dialects.

        Args:
            table: Table name (may include schema, e.g. "dbo.staging_orders").

        Example:
            conn.truncate("dbo.staging_orders")
            conn.insert_many("dbo.staging_orders", new_rows)
        """
        self.execute(f"TRUNCATE TABLE {table}")  # type: ignore[attr-defined]
        self.commit()  # type: ignore[attr-defined]

    def update(
        self,
        table: str,
        data: Dict[str, Any],
        where: str,
        where_params: Sequence[Any],
    ) -> int:
        """
        Update rows in ``table`` that match ``where``.

        Args:
            table: Table name (may include schema).
            data: Dict mapping column names to their new values.
            where: WHERE clause with parameterized placeholders.
            where_params: Values bound to WHERE clause placeholders.

        Returns:
            Number of rows updated.

        Example:
            affected = conn.update(
                "public.users",
                data={"tier": "gold", "updated_at": "2025-03-21"},
                where="id = %s",
                where_params=[12345],
            )
        """
        ph = self._placeholder()  # type: ignore[attr-defined]
        set_clause = ", ".join(f"{col} = {ph}" for col in data.keys())
        sql = f"UPDATE {table} SET {set_clause} WHERE {where}"
        cursor = self.execute(  # type: ignore[attr-defined]
            sql, list(data.values()) + list(where_params)
        )
        self.commit()  # type: ignore[attr-defined]
        return cursor.rowcount

    def delete(
        self,
        table: str,
        where: str,
        params: Sequence[Any],
    ) -> int:
        """
        Delete rows from ``table`` that match ``where``.

        Args:
            table: Table name (may include schema).
            where: WHERE clause with parameterized placeholders.
            params: Values bound to WHERE clause placeholders.

        Returns:
            Number of rows deleted.

        Example:
            deleted = conn.delete("sessions", where="expires_at < ?", params=["2025-01-01"])
        """
        sql = f"DELETE FROM {table} WHERE {where}"
        cursor = self.execute(sql, params)  # type: ignore[attr-defined]
        self.commit()  # type: ignore[attr-defined]
        return cursor.rowcount

    def query(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Execute a raw parameterized SQL query.

        Use this for complex queries that cannot be expressed with select():
        JOINs, CTEs, subqueries, stored procedure calls, etc.

        Args:
            sql: Parameterized SQL string.
            params: Values bound to placeholders.

        Returns:
            List of column-keyed dicts.

        Example:
            rows = conn.query(
                \"\"\"
                SELECT o.order_id, c.name, o.total
                FROM orders o
                JOIN customers c ON c.id = o.customer_id
                WHERE o.status = ? AND o.total > ?
                \"\"\",
                params=["ACTIVE", 500],
            )
        """
        return self.fetch_all(sql, params)  # type: ignore[attr-defined]

    def count(
        self,
        table: str,
        where: Optional[str] = None,
        params: Optional[Sequence[Any]] = None,
    ) -> int:
        """
        Return the number of rows in ``table`` matching the optional WHERE clause.

        Args:
            table: Table name (may include schema, e.g. "dbo.orders").
            where: Optional WHERE clause with parameterized placeholders.
            params: Values bound to WHERE clause placeholders.

        Returns:
            Integer row count.

        Example:
            total = conn.count("dbo.orders")
            active = conn.count("dbo.orders", where="status = ?", params=["ACTIVE"])
        """
        sql = f"SELECT COUNT(*) AS row_count FROM {table}"
        if where:
            sql += f" WHERE {where}"
        row = self.fetch_one(sql, params)  # type: ignore[attr-defined]
        if row is None:
            return 0
        # The count column may be named differently across dialects
        return int(next(iter(row.values())))

    def list_tables(self, schema: Optional[str] = None) -> List[str]:
        """
        List table names in the connected database.

        Uses the ANSI ``INFORMATION_SCHEMA.TABLES`` view, compatible with
        SQL Server, MySQL, and PostgreSQL.

        Args:
            schema: Schema / owner to filter by. When None, returns tables
                    across all schemas in the database.

        Returns:
            Sorted list of table name strings.

        Example:
            tables = conn.list_tables(schema="dbo")
            # ["customers", "orders", "products"]
        """
        ph = self._placeholder()  # type: ignore[attr-defined]
        if schema:
            rows = self.fetch_all(  # type: ignore[attr-defined]
                "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                f"WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = {ph} "
                "ORDER BY TABLE_NAME",
                [schema],
            )
        else:
            rows = self.fetch_all(  # type: ignore[attr-defined]
                "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                "WHERE TABLE_TYPE = 'BASE TABLE' "
                "ORDER BY TABLE_NAME",
            )
        return [row["TABLE_NAME"] for row in rows]

    def describe_table(
        self, table: str, schema: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Return column metadata for ``table`` from INFORMATION_SCHEMA.

        Args:
            table: Bare table name (no schema prefix).
            schema: Schema / owner to filter by (recommended to avoid
                    ambiguity when multiple schemas share a table name).

        Returns:
            List of dicts with keys:
                ``column_name``, ``data_type``, ``is_nullable``,
                ``character_maximum_length``, ``numeric_precision``,
                ``numeric_scale``, ``ordinal_position``

        Example:
            cols = conn.describe_table("orders", schema="dbo")
            for col in cols:
                print(col["column_name"], col["data_type"], col["is_nullable"])
        """
        ph = self._placeholder()  # type: ignore[attr-defined]
        base_sql = (
            "SELECT "
            "  ORDINAL_POSITION   AS ordinal_position, "
            "  COLUMN_NAME        AS column_name, "
            "  DATA_TYPE          AS data_type, "
            "  IS_NULLABLE        AS is_nullable, "
            "  CHARACTER_MAXIMUM_LENGTH AS character_maximum_length, "
            "  NUMERIC_PRECISION  AS numeric_precision, "
            "  NUMERIC_SCALE      AS numeric_scale "
            "FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE TABLE_NAME = {ph}"
        )
        params: List[Any] = [table]
        if schema:
            base_sql += f" AND TABLE_SCHEMA = {ph}"
            params.append(schema)
        base_sql += " ORDER BY ORDINAL_POSITION"
        return self.fetch_all(base_sql, params)  # type: ignore[attr-defined]

    def table_exists(self, table: str, schema: Optional[str] = None) -> bool:
        """
        Return True if ``table`` exists in the database.

        Args:
            table: Bare table name.
            schema: Optional schema / owner filter.

        Returns:
            True if the table exists, False otherwise.

        Example:
            if conn.table_exists("staging_orders", schema="dbo"):
                conn.delete("staging_orders", where="1 = 1", params=[])
        """
        return len(self.describe_table(table, schema=schema)) > 0

    def upsert(
        self,
        table: str,
        data: Dict[str, Any],
        key_columns: List[str],
    ) -> str:
        """
        Insert or update a single row based on ``key_columns``.

        Default implementation performs a non-atomic UPDATE-then-INSERT.
        Dialect-specific connectors override this with atomic MERGE / ON CONFLICT.

        Args:
            table: Table name (may include schema, e.g. "dbo.orders").
            data: Dict mapping column names to values (must include key columns).
            key_columns: Column names that uniquely identify the row.

        Returns:
            ``"updated"`` or ``"inserted"`` indicating what happened.

        Example:
            conn.upsert(
                "dbo.customers",
                data={"customer_id": 42, "name": "Alice", "tier": "gold"},
                key_columns=["customer_id"],
            )
        """
        ph = self._placeholder()  # type: ignore[attr-defined]
        where_clause = " AND ".join(f"{k} = {ph}" for k in key_columns)
        where_params = [data[k] for k in key_columns]
        update_data = {k: v for k, v in data.items() if k not in key_columns}

        if update_data:
            affected = self.update(  # type: ignore[attr-defined]
                table, update_data, where_clause, where_params
            )
        else:
            # Key-only row: do a presence check
            rows = self.fetch_all(  # type: ignore[attr-defined]
                f"SELECT 1 FROM {table} WHERE {where_clause}", where_params
            )
            affected = len(rows)

        if affected == 0:
            self.insert(table, data)  # type: ignore[attr-defined]
            return "inserted"
        return "updated"

    def upsert_many(
        self,
        table: str,
        rows: List[Dict[str, Any]],
        key_columns: List[str],
    ) -> Dict[str, int]:
        """
        Upsert a batch of rows. Calls ``upsert()`` for each row.

        For large batches, prefer dialect-native bulk upsert (e.g. via
        ``SparkJDBCHelper.write_table()`` with a staging table + MERGE).

        Args:
            table: Table name.
            rows: List of row dicts to upsert.
            key_columns: Columns that uniquely identify each row.

        Returns:
            Dict with keys ``"inserted"`` and ``"updated"`` and their counts.

        Example:
            counts = conn.upsert_many(
                "dbo.customers",
                rows=[{"customer_id": i, "name": f"User {i}"} for i in range(100)],
                key_columns=["customer_id"],
            )
            print(counts)  # {"inserted": 80, "updated": 20}
        """
        counts: Dict[str, int] = {"inserted": 0, "updated": 0}
        for row in rows:
            result = self.upsert(table, row, key_columns)
            # Normalize: "inserted" → inserted; "updated"/"merged"/"upserted" → updated
            if result == "inserted":
                counts["inserted"] += 1
            else:
                counts["updated"] += 1
        return counts


class DynamoDBCRUDMixin:
    """
    DynamoDB CRUD convenience methods.

    Mixed into DynamoDBConnector. These methods wrap the boto3 DynamoDB
    Table resource methods, providing consistent return types (List[Dict]).

    The ``self._resource`` attribute is set by DynamoDBConnector.connect().
    """

    def get_item(
        self,
        table_name: str,
        key: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """
        Retrieve a single item by its primary key.

        Args:
            table_name: DynamoDB table name.
            key: Primary key dict, e.g. {"user_id": "u-123"} or
                 {"pk": "orders", "sk": "2025-01-01#o-42"} for composite keys.

        Returns:
            Item as a dict, or None if not found.

        Example:
            user = ddb.get_item("users", key={"user_id": "u-123"})
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        response = table.get_item(Key=key)
        return response.get("Item")

    def query_table(
        self,
        table_name: str,
        key_condition_expression: Any,
        filter_expression: Optional[Any] = None,
        index_name: Optional[str] = None,
        limit: Optional[int] = None,
        scan_index_forward: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        Query a DynamoDB table using a key condition expression.

        More efficient than scan_table() as it uses the partition key index.

        Args:
            table_name: DynamoDB table name.
            key_condition_expression: boto3 Key condition expression.
                e.g. ``Key("user_id").eq("u-123") & Key("ts").begins_with("2025")``
            filter_expression: Optional additional filter on non-key attributes.
                Note: filtered items still consume read capacity.
            index_name: Name of a Global Secondary Index (GSI) or Local Secondary
                Index (LSI) to query instead of the base table.
            limit: Maximum number of items to evaluate (not necessarily returned).
            scan_index_forward: If True (default), results sorted ascending by sort key.

        Returns:
            List of item dicts.

        Example:
            from boto3.dynamodb.conditions import Key
            events = ddb.query_table(
                "user-events",
                key_condition_expression=Key("user_id").eq("u-123"),
                limit=50,
                scan_index_forward=False,  # newest first
            )
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        kwargs: Dict[str, Any] = {
            "KeyConditionExpression": key_condition_expression,
            "ScanIndexForward": scan_index_forward,
        }
        if filter_expression is not None:
            kwargs["FilterExpression"] = filter_expression
        if index_name:
            kwargs["IndexName"] = index_name
        if limit is not None:
            kwargs["Limit"] = limit
        response = table.query(**kwargs)
        return response.get("Items", [])

    def scan_table(
        self,
        table_name: str,
        filter_expression: Optional[Any] = None,
        max_items: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Perform a full table scan, paginating automatically.

        Warning: Scans consume read capacity proportional to the full table size.
        Prefer query_table() when a key condition is available.

        Args:
            table_name: DynamoDB table name.
            filter_expression: Optional boto3 Attr filter expression.
            max_items: Stop scanning after collecting this many items.

        Returns:
            List of all matching item dicts.

        Example:
            from boto3.dynamodb.conditions import Attr
            active = ddb.scan_table(
                "products",
                filter_expression=Attr("status").eq("ACTIVE"),
            )
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        items: List[Dict[str, Any]] = []
        kwargs: Dict[str, Any] = {}
        if filter_expression is not None:
            kwargs["FilterExpression"] = filter_expression

        while True:
            response = table.scan(**kwargs)
            items.extend(response.get("Items", []))
            if max_items and len(items) >= max_items:
                return items[:max_items]
            last_key = response.get("LastEvaluatedKey")
            if not last_key:
                break
            kwargs["ExclusiveStartKey"] = last_key

        return items

    def put_item(
        self,
        table_name: str,
        item: Dict[str, Any],
        condition_expression: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """
        Create or replace an item in the table.

        Args:
            table_name: DynamoDB table name.
            item: Complete item dict including all attributes and primary key.
            condition_expression: Optional condition that must be true for the
                put to succeed. Use to prevent overwriting existing items.

        Returns:
            boto3 response metadata dict.

        Example:
            from boto3.dynamodb.conditions import Attr
            ddb.put_item(
                "users",
                item={"user_id": "u-456", "name": "Alice", "tier": "standard"},
                condition_expression=Attr("user_id").not_exists(),  # only create new
            )
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        kwargs: Dict[str, Any] = {"Item": item}
        if condition_expression is not None:
            kwargs["ConditionExpression"] = condition_expression
        return table.put_item(**kwargs)

    def update_item(
        self,
        table_name: str,
        key: Dict[str, Any],
        update_expression: str,
        expression_attribute_values: Dict[str, Any],
        expression_attribute_names: Optional[Dict[str, str]] = None,
        condition_expression: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """
        Update specific attributes of an existing item.

        Args:
            table_name: DynamoDB table name.
            key: Primary key identifying the item to update.
            update_expression: DynamoDB update expression,
                e.g. "SET #tier = :tier, updated_at = :ts".
            expression_attribute_values: Map of placeholder names to values,
                e.g. {":tier": "gold", ":ts": "2025-03-21"}.
            expression_attribute_names: Map of name aliases for reserved words,
                e.g. {"#tier": "tier"} when "tier" is a reserved word.
            condition_expression: Optional condition that must be true for the
                update to proceed.

        Returns:
            Dict containing "Attributes" key with the updated attribute values.

        Example:
            ddb.update_item(
                "users",
                key={"user_id": "u-123"},
                update_expression="SET #tier = :tier, updated_at = :ts",
                expression_attribute_values={":tier": "gold", ":ts": "2025-03-21"},
                expression_attribute_names={"#tier": "tier"},
            )
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        kwargs: Dict[str, Any] = {
            "Key": key,
            "UpdateExpression": update_expression,
            "ExpressionAttributeValues": expression_attribute_values,
            "ReturnValues": "UPDATED_NEW",
        }
        if expression_attribute_names:
            kwargs["ExpressionAttributeNames"] = expression_attribute_names
        if condition_expression is not None:
            kwargs["ConditionExpression"] = condition_expression
        return table.update_item(**kwargs)

    def delete_item(
        self,
        table_name: str,
        key: Dict[str, Any],
        condition_expression: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """
        Delete an item from the table by its primary key.

        Args:
            table_name: DynamoDB table name.
            key: Primary key of the item to delete.
            condition_expression: Optional condition that must be true for the
                delete to proceed.

        Returns:
            boto3 response metadata dict.

        Example:
            ddb.delete_item("sessions", key={"session_id": "sess-abc"})
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        kwargs: Dict[str, Any] = {"Key": key}
        if condition_expression is not None:
            kwargs["ConditionExpression"] = condition_expression
        return table.delete_item(**kwargs)

    def batch_write(
        self,
        table_name: str,
        items: List[Dict[str, Any]],
    ) -> None:
        """
        Write multiple items to the table using the batch writer.

        The batch writer automatically handles chunking (25 items per batch),
        retries on unprocessed items, and buffering.

        Args:
            table_name: DynamoDB table name.
            items: List of item dicts to write.

        Example:
            ddb.batch_write("events", items=[
                {"event_id": "e-1", "ts": "2025-01-01", "type": "login"},
                {"event_id": "e-2", "ts": "2025-01-02", "type": "purchase"},
            ])
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        with table.batch_writer() as batch:
            for item in items:
                batch.put_item(Item=item)

    def batch_delete(
        self,
        table_name: str,
        keys: List[Dict[str, Any]],
    ) -> None:
        """
        Delete multiple items by key using the batch writer.

        Args:
            table_name: DynamoDB table name.
            keys: List of primary key dicts identifying items to delete.

        Example:
            ddb.batch_delete("sessions", keys=[
                {"session_id": "s-1"},
                {"session_id": "s-2"},
            ])
        """
        table = self._resource.Table(table_name)  # type: ignore[attr-defined]
        with table.batch_writer() as batch:
            for key in keys:
                batch.delete_item(Key=key)
