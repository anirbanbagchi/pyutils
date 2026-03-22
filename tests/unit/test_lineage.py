"""
Unit tests for DataLineageLogger and PipelineRun.
"""

import time
from unittest.mock import MagicMock, patch

import pytest

from pyutils.etl.lineage import DataLineageLogger, PipelineRun


class TestPipelineRun:
    def test_run_init_defaults(self):
        run = PipelineRun("run-1", "my_pipeline", "src_table", "tgt_table")
        assert run.run_id == "run-1"
        assert run.pipeline_name == "my_pipeline"
        assert run.status == "running"
        assert run.rows_read == 0
        assert run.rows_written == 0
        assert run.rows_skipped == 0
        assert run.finished_at is None

    def test_to_dict_keys(self):
        run = PipelineRun("r", "p", "s", "t")
        d = run.to_dict()
        for key in ("run_id", "pipeline_name", "source", "target",
                    "rows_read", "rows_written", "rows_skipped",
                    "status", "started_at", "finished_at", "duration_s",
                    "error_message", "metadata"):
            assert key in d

    def test_set_metadata_chainable(self):
        run = PipelineRun("r", "p", "s", "t")
        result = run.set_metadata(env="prod", version="1.0")
        assert result is run
        assert run._metadata["env"] == "prod"

    def test_finalize_success(self):
        run = PipelineRun("r", "p", "s", "t")
        time.sleep(0.01)
        run._finalize()
        assert run.status == "success"
        assert run.finished_at is not None
        assert run.duration_s is not None
        assert run.duration_s > 0

    def test_finalize_failure(self):
        run = PipelineRun("r", "p", "s", "t")
        run._finalize(error=ValueError("something went wrong"))
        assert run.status == "failed"
        assert "something went wrong" in run.error_message

    def test_metadata_in_to_dict(self):
        run = PipelineRun("r", "p", "s", "t")
        run.set_metadata(env="test")
        d = run.to_dict()
        import json
        meta = json.loads(d["metadata"])
        assert meta["env"] == "test"


class TestDataLineageLogger:
    def test_context_manager_success(self):
        lineage = DataLineageLogger("test_pipeline")
        with lineage.run("src", "tgt") as run:
            run.rows_read = 100
            run.rows_written = 95
            run.rows_skipped = 5

        assert len(lineage.history) == 1
        finished = lineage.history[0]
        assert finished.status == "success"
        assert finished.rows_read == 100
        assert finished.rows_written == 95
        assert finished.rows_skipped == 5

    def test_context_manager_captures_exception(self):
        lineage = DataLineageLogger("test_pipeline", log_to_console=False)
        with pytest.raises(RuntimeError):
            with lineage.run("src", "tgt") as run:
                run.rows_read = 50
                raise RuntimeError("ETL failed")

        assert lineage.history[0].status == "failed"
        assert "ETL failed" in lineage.history[0].error_message

    def test_custom_run_id(self):
        lineage = DataLineageLogger("p")
        with lineage.run("s", "t", run_id="my-custom-id") as run:
            pass
        assert lineage.history[0].run_id == "my-custom-id"

    def test_auto_generated_run_id(self):
        lineage = DataLineageLogger("p")
        with lineage.run("s", "t") as run:
            pass
        assert len(lineage.history[0].run_id) == 36  # UUID format

    def test_summary_returns_list_of_dicts(self):
        lineage = DataLineageLogger("p")
        with lineage.run("s", "t") as run:
            run.rows_read = 10
        summary = lineage.summary()
        assert isinstance(summary, list)
        assert summary[0]["rows_read"] == 10

    def test_multiple_runs_accumulated(self):
        lineage = DataLineageLogger("p")
        for i in range(3):
            with lineage.run(f"src_{i}", f"tgt_{i}") as run:
                run.rows_read = i * 10
        assert len(lineage.history) == 3
        assert lineage.history[2].rows_read == 20

    def test_sql_connector_insert_called(self):
        connector = MagicMock()
        lineage = DataLineageLogger(
            "p", sql_connector=connector, sql_table="etl_log"
        )
        with lineage.run("s", "t") as run:
            run.rows_read = 5
        connector.insert.assert_called_once()
        args = connector.insert.call_args
        assert args[0][0] == "etl_log"
        assert args[0][1]["rows_read"] == 5

    def test_sql_connector_error_does_not_raise(self):
        connector = MagicMock()
        connector.insert.side_effect = Exception("DB down")
        lineage = DataLineageLogger("p", sql_connector=connector, log_to_console=False)
        with lineage.run("s", "t"):  # Should not raise
            pass

    def test_history_property_is_copy(self):
        lineage = DataLineageLogger("p")
        with lineage.run("s", "t"):
            pass
        h1 = lineage.history
        h2 = lineage.history
        assert h1 is not h2  # new list each time
        assert h1[0] is h2[0]  # same run objects


class TestCreateSQLTable:
    def test_create_table_skipped_if_exists(self):
        connector = MagicMock()
        connector.table_exists.return_value = True
        DataLineageLogger.create_sql_table(connector, "etl_log")
        connector.execute.assert_not_called()

    def test_create_mssql_table(self):
        connector = MagicMock()
        connector.table_exists.return_value = False
        connector.__class__.__name__ = "MSSQLConnector"
        DataLineageLogger.create_sql_table(connector, "dbo.etl_log")
        connector.execute.assert_called_once()
        ddl = connector.execute.call_args[0][0]
        assert "CREATE TABLE" in ddl
        assert "run_id" in ddl

    def test_create_postgres_table(self):
        connector = MagicMock()
        connector.table_exists.return_value = False
        connector.__class__.__name__ = "PostgreSQLConnector"
        DataLineageLogger.create_sql_table(connector, "public.etl_log")
        connector.execute.assert_called_once()
        assert "VARCHAR" in connector.execute.call_args[0][0]

    def test_create_sql_table_passes_schema_to_table_exists(self):
        """Schema part of 'schema.table' must be passed to table_exists separately."""
        connector = MagicMock()
        connector.table_exists.return_value = True
        DataLineageLogger.create_sql_table(connector, "dbo.etl_audit_log")
        connector.table_exists.assert_called_once_with("etl_audit_log", schema="dbo")


class TestDataLineageLoggerToDataframe:
    def test_to_dataframe_pandas(self):
        pd = pytest.importorskip("pandas")
        lineage = DataLineageLogger("test_pipeline", log_to_console=False)
        with lineage.run("src", "tgt") as run:
            run.rows_read = 10
            run.rows_written = 9

        df = lineage.to_dataframe()
        assert hasattr(df, "columns")  # pandas DataFrame
        assert len(df) == 1
        assert df.iloc[0]["rows_read"] == 10

    def test_to_dataframe_empty_history(self):
        pd = pytest.importorskip("pandas")
        lineage = DataLineageLogger("p", log_to_console=False)
        df = lineage.to_dataframe()
        assert len(df) == 0

    def test_to_dataframe_spark(self):
        spark = MagicMock()
        expected_df = MagicMock()
        spark.createDataFrame.return_value = expected_df
        lineage = DataLineageLogger("p", log_to_console=False)
        with lineage.run("s", "t") as run:
            run.rows_read = 5
        result = lineage.to_dataframe(spark=spark)
        spark.createDataFrame.assert_called_once()
        assert result is expected_df

    def test_duration_s_is_float_not_none_after_run(self):
        lineage = DataLineageLogger("p", log_to_console=False)
        with lineage.run("s", "t"):
            pass
        assert lineage.history[0].duration_s is not None
        assert isinstance(lineage.history[0].duration_s, float)
