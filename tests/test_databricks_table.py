from concurrent.futures import ThreadPoolExecutor
import base64
import json
import os
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow.parquet as pq
import pytest

from PSRTools.DatabricksTable import DatabricksTableWriter
from PSRTools.DatabricksWorker import _columns, _stage_dataframe, run_notebook, stage_case


def sample_frame():
    index = pd.MultiIndex.from_tuples(
        [(2029, 1, 1), (2029, 1, 2)], names=["year", "scenario", "hour"]
    )
    return pd.DataFrame([[1.25, float("nan")], [3.5, 4.5]], index=index, columns=["Bus A", "bus a"])


def test_staging_preserves_values_dimensions_duplicate_case_and_nan(tmp_path):
    frame = sample_frame()
    path = tmp_path / "raw.parquet"
    types = _stage_dataframe(frame, str(path))
    dimensions, agents = _columns(frame)
    result = pq.read_table(path)

    assert len(set(name.casefold() for name in agents)) == 2
    assert list(types) == dimensions + agents
    assert result["__sddp_row"].to_pylist() == [0, 1]
    assert result[dimensions[2]].to_pylist() == [1, 2]
    assert result[agents[0]].to_pylist() == [1.25, 3.5]
    assert result[agents[1]].null_count == 0
    assert pd.isna(result[agents[1]].to_pylist()[0])


def test_empty_source_cannot_replace_existing_data(tmp_path):
    with pytest.raises(ValueError, match="empty"):
        _stage_dataframe(pd.DataFrame(), str(tmp_path / "raw.parquet"))


def test_duplicate_agent_names_have_separate_columns(tmp_path):
    frame = pd.DataFrame([[2.0, 3.0]], columns=["same", "same"])
    frame.index.name = "year"
    path = tmp_path / "raw.parquet"
    _stage_dataframe(frame, str(path))
    _, agents = _columns(frame)
    result = pq.read_table(path)
    assert agents[0] != agents[1]
    assert [result[agent][0].as_py() for agent in agents] == [2.0, 3.0]


def test_unnamed_index_is_preserved(tmp_path):
    frame = pd.DataFrame({"agent": [2.0]})
    path = tmp_path / "raw.parquet"
    _stage_dataframe(frame, str(path))
    dimensions, _ = _columns(frame)
    assert pq.read_table(path)[dimensions[0]].to_pylist() == [0]


def test_cloud_worker_downloads_and_stages_all_values_without_local_source(tmp_path):
    client = MagicMock()
    client.list_download_files.return_value = [{"name": "cmgbus.hdr"}, {"name": "cmgbus.bin"}]
    downloaded = []

    def download(case_id, path, *, files, include_mandatory):
        downloaded.append(path)
        assert case_id == 123 and files == ["cmgbus.hdr", "cmgbus.bin"]
        assert include_mandatory is False
        for name, value in (("cmgbus.hdr", b"raw header"), ("cmgbus.bin", b"raw bin")):
            with open(os.path.join(path, name), "wb") as file:
                file.write(value)

    client.download_results.side_effect = download
    factory = MagicMock()
    source = factory.load_dataframe.return_value
    source.to_pandas.return_value = sample_frame()
    source.get.return_value = "$/MWh "
    stage = tmp_path / "volume" / "unique"

    result = stage_case(client, factory, {"case_id": 123, "file": "cmgbus", "stage_dir": str(stage)})

    assert result["rows"] == 2 and result["case_id"] == 123
    assert not os.path.exists(downloaded[0])
    assert sorted(path.name for path in stage.iterdir()) == ["data.parquet", "metadata.json"]
    metadata = json.loads((stage / "metadata.json").read_text(encoding="utf-8"))
    assert base64.b64decode(metadata["header"]) == b"raw header"
    assert metadata["units"] == "$/MWh"
    assert json.loads(metadata["agent_names"]) == ["Bus A", "bus a"]
    _, agents = _columns(sample_frame())
    assert pq.read_table(stage / "data.parquet")[agents[0]].to_pylist() == [1.25, 3.5]


def test_cloud_worker_rejects_missing_case_files_without_downloading(tmp_path):
    client = MagicMock()
    client.list_download_files.return_value = [{"name": "cmgbus.hdr"}]
    with pytest.raises(FileNotFoundError, match="cmgbus.bin"):
        stage_case(client, MagicMock(), {"case_id": 123, "file": "cmgbus", "stage_dir": str(tmp_path / "stage")})
    client.download_results.assert_not_called()
    assert not (tmp_path / "stage").exists()


def test_cloud_worker_rejects_ambiguous_remote_file_variants(tmp_path):
    client = MagicMock()
    client.list_download_files.return_value = [
        {"name": "cmgbus.hdr"}, {"name": "CMGBUS.HDR"}, {"name": "cmgbus.bin"},
    ]
    with pytest.raises(ValueError, match="ambiguous filename"):
        stage_case(client, MagicMock(), {"case_id": 123, "file": "cmgbus", "stage_dir": str(tmp_path / "stage")})
    client.download_results.assert_not_called()


def test_notebook_uses_scoped_secrets_and_never_puts_them_in_output():
    dbutils = MagicMock()
    request = {"case_id": 123, "file": "cmgbus", "stage_dir": "/stage"}
    dbutils.widgets.get.side_effect = lambda name: {
        "requests": json.dumps([request]), "secret_scope": "scope",
    }[name]
    secrets = {
        "psr-cloud-email": "test@example.com",
        "psr-cloud-pat": "test-token",
        "psr-factory-passkey": "test-passkey",
    }
    dbutils.secrets.get.side_effect = lambda scope, key: secrets[key]
    result = staging_result()
    with (
        patch("psr.cloud.Client") as client,
        patch("psr.factory.set_setting") as set_setting,
        patch("PSRTools.DatabricksWorker.stage_case", return_value=result) as stage,
    ):
        run_notebook(dbutils)
    client.assert_called_once_with(email="test@example.com", pat="test-token", import_desktop=False)
    set_setting.assert_called_once_with("PASSKEY", "test-passkey")
    stage.assert_called_once()
    output = dbutils.notebook.exit.call_args.args[0]
    assert json.loads(output) == [result]
    assert "test-token" not in output and "test-passkey" not in output


def make_writer():
    pytest.importorskip("databricks.sdk")
    writer = DatabricksTableWriter.__new__(DatabricksTableWriter)
    writer.catalog = "catalog"
    writer.schema = "schema"
    writer.volume = "volume"
    writer.warehouse = "warehouse"
    writer.secret_scope = "psr-secrets"
    writer.client = MagicMock()
    writer.client.current_user.me.return_value.user_name = "test@example.com"
    return writer


def staging_result(case_id=123, table="cmgbus"):
    return {"case_id": case_id, "table": table, "rows": 2, "types": {"dim__year": "BIGINT"}}


def test_write_replaces_only_the_case_from_databricks_staging_and_cleans_up():
    writer = make_writer()
    statements = []

    def execute(statement, values=None):
        statements.append((statement, values))
        if statement.startswith("SELECT COUNT(*) FROM"):
            return [["2"]]
        if statement.startswith("SELECT COUNT"):
            return [["1", "1"]]
        if statement.startswith("SHOW TBLPROPERTIES"):
            return [["salidasddp.table.version", "1"]]
        if statement.startswith("DESCRIBE TABLE"):
            return []
        return []

    writer._execute = execute
    writer._write_staged(
        (123, "cmgbus", r"C:\study\2029"),
        {"stage_dir": "/Volumes/catalog/schema/volume/stage"},
        staging_result(),
    )

    insert, values = next(item for item in statements if item[0].startswith("INSERT"))
    assert "BY NAME REPLACE WHERE __sddp_study_key = :study_key" in insert
    assert "`catalog`.`schema`.`cmgbus`" in insert
    assert values["study_key"] == "psrcloud:123"
    assert values["study_path"] == r"C:\study\2029"
    assert values["case_id"] == "123"
    assert "unbase64(meta.header)" in insert
    assert "read_files(:metadata" in insert
    assert "header" not in values
    writer.client.files.upload.assert_not_called()
    assert writer.client.files.delete.call_count == 2
    writer.client.files.delete_directory.assert_called_once()


def test_existing_unowned_table_is_not_modified():
    writer = make_writer()
    statements = []

    def execute(statement, values=None):
        statements.append(statement)
        if statement.startswith("SELECT COUNT(*) FROM"):
            return [["2"]]
        if statement.startswith("SELECT COUNT"):
            return [["1", "1"]]
        return []

    writer._execute = execute
    with pytest.raises(ValueError, match="not a salidaSDDP table"):
        writer._write_staged((123, "cmgbus", r"C:\study\2029"), {"stage_dir": "/stage"}, staging_result())
    assert not any(statement.startswith(("ALTER", "INSERT")) for statement in statements)
    writer.client.files.delete.assert_not_called()


def test_insert_failure_leaves_staging_for_inspection():
    writer = make_writer()

    def execute(statement, values=None):
        if statement.startswith("SELECT COUNT(*) FROM"):
            return [["2"]]
        if statement.startswith("SELECT COUNT"):
            return [["1", "1"]]
        if statement.startswith("SHOW TBLPROPERTIES"):
            return [["salidasddp.table.version", "1"]]
        if statement.startswith("INSERT"):
            raise OSError("SQL failed")
        return []

    writer._execute = execute
    with pytest.raises(OSError, match="SQL failed"):
        writer._write_staged((123, "cmgbus", r"C:\study\2029"), {"stage_dir": "/stage"}, staging_result())
    writer.client.files.delete.assert_not_called()


def test_staged_row_count_mismatch_cannot_replace_existing_case():
    writer = make_writer()
    statements = []

    def execute(statement, values=None):
        statements.append(statement)
        if statement.startswith("SELECT COUNT(*) FROM"):
            return [["1"]]
        if statement.startswith("SELECT COUNT"):
            return [["1", "1"]]
        return []

    writer._execute = execute
    with pytest.raises(ValueError, match="row count"):
        writer._write_staged((123, "cmgbus", r"C:\study\2029"), {"stage_dir": "/stage"}, staging_result())
    assert not any(statement.startswith(("CREATE", "ALTER", "INSERT")) for statement in statements)
    writer.client.files.delete.assert_not_called()


def test_incompatible_existing_column_is_not_altered():
    writer = make_writer()
    statements = []

    def execute(statement, values=None):
        statements.append(statement)
        if statement.startswith("SELECT COUNT(*) FROM"):
            return [["2"]]
        if statement.startswith("SELECT COUNT"):
            return [["1", "1"]]
        if statement.startswith("SHOW TBLPROPERTIES"):
            return [["salidasddp.table.version", "1"]]
        if statement.startswith("DESCRIBE TABLE"):
            return [["__sddp_study_key", "int"]]
        return []

    writer._execute = execute
    with pytest.raises(ValueError, match="Incompatible existing column"):
        writer._write_staged((123, "cmgbus", r"C:\study\2029"), {"stage_dir": "/stage"}, staging_result())
    assert not any(statement.startswith(("ALTER", "INSERT")) for statement in statements)


def test_sql_execution_polls_and_returns_results():
    writer = make_writer()
    from databricks.sdk.service.sql import StatementState

    pending = SimpleNamespace(
        status=SimpleNamespace(state=StatementState.RUNNING), statement_id="statement-1"
    )
    finished = SimpleNamespace(
        status=SimpleNamespace(state=StatementState.SUCCEEDED),
        manifest=None,
        result=SimpleNamespace(data_array=[["name", "value"]]),
    )
    writer.client.statement_execution.execute_statement.return_value = pending
    writer.client.statement_execution.get_statement.return_value = finished
    with patch("PSRTools.DatabricksTable.time.sleep"):
        result = writer._execute("SELECT :value", {"value": "test"})

    assert result == [["name", "value"]]
    writer.client.statement_execution.get_statement.assert_called_once_with("statement-1")
    parameter = writer.client.statement_execution.execute_statement.call_args.kwargs["parameters"][0]
    assert (parameter.name, parameter.value, parameter.type) == ("value", "test", "STRING")


def test_sql_execution_reports_failed_statement():
    writer = make_writer()
    from databricks.sdk.service.sql import StatementState

    writer.client.statement_execution.execute_statement.return_value = SimpleNamespace(
        status=SimpleNamespace(state=StatementState.FAILED, error="permission denied")
    )
    with pytest.raises(OSError, match="permission denied"):
        writer._execute("SELECT 1")


def test_sql_execution_reads_all_schema_chunks():
    writer = make_writer()
    from databricks.sdk.service.sql import StatementState

    writer.client.statement_execution.execute_statement.return_value = SimpleNamespace(
        statement_id="statement-1",
        status=SimpleNamespace(state=StatementState.SUCCEEDED),
        manifest=SimpleNamespace(truncated=False, total_chunk_count=2, total_row_count=2),
        result=SimpleNamespace(data_array=[["first", "STRING"]]),
    )
    writer.client.statement_execution.get_statement_result_chunk_n.return_value = SimpleNamespace(
        chunk_index=1, row_count=1, data_array=[["second", "BIGINT"]],
    )
    assert writer._execute("DESCRIBE TABLE test") == [["first", "STRING"], ["second", "BIGINT"]]
    writer.client.statement_execution.get_statement_result_chunk_n.assert_called_once_with("statement-1", 1)


def test_serverless_job_uses_case_ids_and_no_local_data_or_credentials():
    writer = make_writer()
    from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

    writer.client.jobs.submit.return_value.response.run_id = 101
    writer.client.jobs.get_run.return_value = SimpleNamespace(
        state=SimpleNamespace(life_cycle_state=RunLifeCycleState.TERMINATED, result_state=RunResultState.SUCCESS),
        tasks=[SimpleNamespace(run_id=102)],
    )
    expected = staging_result()
    writer.client.jobs.get_run_output.return_value = SimpleNamespace(
        notebook_output=SimpleNamespace(result=json.dumps([expected]), truncated=False)
    )
    requests = [{"case_id": 123, "file": "cmgbus", "stage_dir": "/Volumes/catalog/schema/volume/stage"}]

    assert writer._run_worker("/Users/test/probe", requests) == [expected]

    submit = writer.client.jobs.submit.call_args.kwargs
    params = submit["tasks"][0].notebook_task.base_parameters
    assert json.loads(params["requests"]) == requests
    assert params["secret_scope"] == "psr-secrets"
    assert set(params) == {"requests", "secret_scope"}
    assert writer._job_uncertain is False


def test_batches_use_one_temporary_notebook_and_never_upload_data_files():
    writer = make_writer()
    requests = [(123, "cmgbus", r"C:\study\2029"), (124, "cmgbus", r"C:\study\2030")]
    writer._run_worker = MagicMock(side_effect=lambda notebook, stages: [
        staging_result(stage["case_id"], stage["table"]) for stage in stages
    ])
    writer._write_staged = MagicMock()
    with patch("PSRTools.DatabricksTable._MAX_PARAMETERS_BYTES", 200):
        writer.write(requests)
    assert writer._run_worker.call_count == 2
    assert writer._write_staged.call_count == 2
    writer.client.workspace.import_.assert_called_once()
    writer.client.workspace.delete.assert_called_once()
    writer.client.files.upload.assert_not_called()


def test_job_status_error_retains_notebook_to_avoid_disrupting_active_job():
    writer = make_writer()
    from databricks.sdk.errors.base import DatabricksError

    writer.client.jobs.submit.return_value.response.run_id = 101
    writer.client.jobs.get_run.side_effect = DatabricksError("temporary network failure")
    with pytest.raises(OSError, match="staging job failed"):
        writer.write([(123, "cmgbus", r"C:\study\2029")])
    writer.client.workspace.delete.assert_not_called()
    writer.client.statement_execution.execute_statement.assert_not_called()


def test_failed_job_does_not_replace_case_and_deletes_notebook():
    writer = make_writer()
    from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

    writer.client.jobs.submit.return_value.response.run_id = 101
    writer.client.jobs.get_run.return_value = SimpleNamespace(
        state=SimpleNamespace(
            life_cycle_state=RunLifeCycleState.TERMINATED,
            result_state=RunResultState.FAILED,
            state_message="Unable to access the PSR secret",
        )
    )
    with pytest.raises(OSError, match="Unable to access"):
        writer.write([(123, "cmgbus", r"C:\study\2029")])
    writer.client.workspace.delete.assert_called_once()
    writer.client.statement_execution.execute_statement.assert_not_called()


def test_concurrent_folder_writes_serialize_table_changes():
    first, second = make_writer(), make_writer()
    entered, release, second_entered = Event(), Event(), Event()

    def first_prepare(table, data_types):
        entered.set()
        if not release.wait(5):
            raise TimeoutError("first writer was not released")

    first._prepare_table = first_prepare
    second._prepare_table = lambda table, data_types: second_entered.set()
    def execute(sql, *args):
        if sql.startswith("SELECT COUNT(*) FROM"):
            return [["2"]]
        if sql.startswith("SELECT COUNT"):
            return [["1", "1"]]
        return []

    first._execute = MagicMock(side_effect=execute)
    second._execute = MagicMock(side_effect=execute)

    with ThreadPoolExecutor(max_workers=2) as pool:
        one = pool.submit(first._write_staged, (123, "cmgbus", r"C:\study\2029"), {"stage_dir": "/first"}, staging_result())
        try:
            assert entered.wait(5)
            two = pool.submit(second._write_staged, (124, "cmgbus", r"C:\study\2030"), {"stage_dir": "/second"}, staging_result(124))
            assert not second_entered.wait(0.2)
        finally:
            release.set()
        one.result()
        two.result()
    assert second_entered.is_set()


def test_merges_multiple_files_targeting_same_report_table(tmp_path):
    writer = make_writer()
    requests = [
        (123, "gerbat", r"C:\study\2029"),
        (123, "gerhid", r"C:\study\2029"),
        (123, "gerter", r"C:\study\2029"),
        (123, "gergnd", r"C:\study\2029"),
    ]
    captured_stages = []

    def fake_worker(notebook, stages):
        captured_stages.extend(stages)
        return [staging_result(stage["case_id"], stage["table"]) for stage in stages]

    writer._run_worker = MagicMock(side_effect=fake_worker)
    writer._write_staged = MagicMock()
    writer.write(requests)

    assert len(captured_stages) == 1
    assert captured_stages[0]["case_id"] == 123
    assert captured_stages[0]["table"] == "EnergyOutputs"
    assert captured_stages[0]["files"] == ["gerbat", "gerhid", "gerter", "gergnd"]
    writer._write_staged.assert_called_once()
    assert writer._write_staged.call_args.args[0] == (123, "EnergyOutputs", r"C:\study\2029")
