"""
Unit tests for SchemaValidator.
"""

import pytest

from pyutils.etl.schema_utils import SchemaValidationError, SchemaValidator


VALID_ROWS = [
    {"order_id": 1, "customer_id": 42, "total": 99.99, "status": "ACTIVE"},
    {"order_id": 2, "customer_id": 7,  "total": 14.50, "status": "CLOSED"},
]

EXPECTED_SCHEMA = {
    "order_id":    int,
    "customer_id": int,
    "total":       float,
    "status":      str,
}


class TestSchemaValidatorBasic:
    def test_valid_rows_pass(self):
        validator = SchemaValidator(EXPECTED_SCHEMA)
        validator.validate(VALID_ROWS)  # no exception

    def test_missing_column_raises(self):
        rows = [{"order_id": 1, "total": 10.0}]
        validator = SchemaValidator(EXPECTED_SCHEMA)
        with pytest.raises(SchemaValidationError, match="Missing"):
            validator.validate(rows)

    def test_extra_column_raises_in_strict_mode(self):
        rows = [{"order_id": 1, "customer_id": 2, "total": 1.0, "status": "A", "extra": "x"}]
        validator = SchemaValidator(EXPECTED_SCHEMA, strict=True)
        with pytest.raises(SchemaValidationError, match="extra"):
            validator.validate(rows)

    def test_extra_column_allowed_in_non_strict(self):
        rows = [{"order_id": 1, "customer_id": 2, "total": 1.0, "status": "A", "extra": "x"}]
        validator = SchemaValidator(EXPECTED_SCHEMA, strict=False)
        validator.validate(rows)  # no exception

    def test_type_mismatch_raises(self):
        rows = [{"order_id": "not-an-int", "customer_id": 2, "total": 1.0, "status": "A"}]
        validator = SchemaValidator(EXPECTED_SCHEMA)
        with pytest.raises(SchemaValidationError, match="type mismatch"):
            validator.validate(rows)

    def test_nulls_are_skipped_in_type_check(self):
        rows = [{"order_id": None, "customer_id": 2, "total": 1.0, "status": "A"}]
        validator = SchemaValidator(EXPECTED_SCHEMA, strict=True)
        validator.validate(rows)  # nulls don't trigger type errors

    def test_empty_rows_always_valid(self):
        validator = SchemaValidator(EXPECTED_SCHEMA)
        validator.validate([])  # no exception


class TestValidateReport:
    def test_valid_report(self):
        validator = SchemaValidator(EXPECTED_SCHEMA)
        report = validator.validate_report(VALID_ROWS)
        assert report["valid"] is True
        assert report["errors"] == []
        assert report["missing_columns"] == []

    def test_missing_column_in_report(self):
        rows = [{"order_id": 1, "total": 10.0}]
        report = SchemaValidator(EXPECTED_SCHEMA).validate_report(rows)
        assert report["valid"] is False
        assert "customer_id" in report["missing_columns"]

    def test_type_error_in_report(self):
        rows = [{"order_id": "bad", "customer_id": 2, "total": 1.0, "status": "A"}]
        report = SchemaValidator(EXPECTED_SCHEMA).validate_report(rows)
        assert report["valid"] is False
        assert len(report["type_errors"]) > 0


class TestFromDbDescribe:
    def test_from_describe_rows(self):
        describe_rows = [
            {"column_name": "id", "data_type": "int"},
            {"column_name": "name", "data_type": "varchar"},
            {"column_name": "score", "data_type": "float"},
        ]
        validator = SchemaValidator.from_db_describe(describe_rows)
        assert validator._schema["id"] is int
        assert validator._schema["name"] is str
        assert validator._schema["score"] is float

    def test_unknown_type_defaults_to_str(self):
        describe_rows = [{"column_name": "geom", "data_type": "geometry"}]
        validator = SchemaValidator.from_db_describe(describe_rows)
        assert validator._schema["geom"] is str


class TestMutation:
    def test_add_column(self):
        validator = SchemaValidator({"id": int})
        validator.add_column("name", str)
        assert "name" in validator._schema

    def test_drop_column(self):
        validator = SchemaValidator({"id": int, "name": str})
        validator.drop_column("name")
        assert "name" not in validator._schema

    def test_columns_property(self):
        validator = SchemaValidator({"z": str, "a": int, "m": float})
        assert validator.columns == ["a", "m", "z"]

    def test_chaining(self):
        v = SchemaValidator({}).add_column("x", int).add_column("y", str)
        assert "x" in v._schema and "y" in v._schema
