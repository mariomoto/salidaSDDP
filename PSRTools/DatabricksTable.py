"""Export PSR Cloud results using Databricks compute and managed Delta tables."""

import base64
import json
import os
import re
import sys
import threading
import time
import uuid
from pathlib import Path

from PSRTools.Parameters import DICT_PSRFILE_PSRIOOBJECT
from utils import my_print


def target_table_name(file: str) -> str:
    """Return the Databricks table name for a source file, matching CSV/Parquet report grouping."""
    info = DICT_PSRFILE_PSRIOOBJECT.get(file.lower())
    return info.object_filename if info is not None else file.lower()


_METADATA_COLUMNS = {
    "__sddp_study_key": "STRING",
    "__sddp_study_path": "STRING",
    "__sddp_case_id": "STRING",
    "__sddp_header": "BINARY",
    "__sddp_units": "STRING",
    "__sddp_index_names": "STRING",
    "__sddp_agent_names": "STRING",
    "__sddp_row": "BIGINT",
}
_OWNER_PROPERTY = "salidasddp.table.version"
_OWNER_VERSION = "1"
_TABLE_WRITE_LOCK = threading.Lock()
_MAX_PARAMETERS_BYTES = 9000
_METADATA_SCHEMA = "header STRING, units STRING, index_names STRING, agent_names STRING"


def _identifier(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


class DatabricksTableWriter:
    def __init__(self) -> None:
        warehouse = os.environ.get("DATABRICKS_WAREHOUSE_ID", "").strip()
        if not warehouse:
            raise ValueError("DATABRICKS_WAREHOUSE_ID is required for tbl output.")
        self.warehouse = warehouse
        self.catalog = os.environ.get("DATABRICKS_CATALOG", "cat05_gplanificacion")
        self.schema = os.environ.get("DATABRICKS_SCHEMA", "mac")
        self.volume = os.environ.get("DATABRICKS_VOLUME", "sddp")
        self.secret_scope = os.environ.get("DATABRICKS_PSR_SECRET_SCOPE", "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", self.secret_scope):
            raise ValueError("DATABRICKS_PSR_SECRET_SCOPE must name a Databricks secret scope.")
        for value in (self.catalog, self.schema, self.volume):
            if not re.fullmatch(r"[A-Za-z0-9_]+", value):
                raise ValueError(f"Invalid Databricks catalog, schema, or volume name: {value!r}")
        try:
            from databricks.sdk import WorkspaceClient
            from databricks.sdk.errors.base import DatabricksError
        except ImportError as exc:
            raise ValueError(
                "tbl output requires the dependencies in requirements-databricks.txt."
            ) from exc
        try:
            self.client = WorkspaceClient()
        except (DatabricksError, ValueError) as exc:
            raise ValueError(f"Databricks client configuration failed: {exc}") from exc

    def _execute(self, statement: str, values: dict[str, str] | None = None):
        from databricks.sdk.errors.base import DatabricksError
        from databricks.sdk.service.sql import StatementParameterListItem, StatementState

        parameters = [
            StatementParameterListItem(name=name, value=value, type="STRING")
            for name, value in (values or {}).items()
        ]
        try:
            response = self.client.statement_execution.execute_statement(
                statement=statement, warehouse_id=self.warehouse, parameters=parameters,
                wait_timeout="10s",
            )
            while response.status and response.status.state in {
                StatementState.PENDING, StatementState.RUNNING
            }:
                if not response.statement_id:
                    raise ValueError("Databricks returned no statement ID for a running statement.")
                time.sleep(2)
                response = self.client.statement_execution.get_statement(response.statement_id)
        except DatabricksError as exc:
            raise OSError(f"Databricks SQL request failed: {exc}") from exc
        if not response.status or response.status.state != StatementState.SUCCEEDED:
            detail = response.status.error if response.status else "missing status"
            raise OSError(f"Databricks SQL statement failed: {detail}")
        if response.manifest and response.manifest.truncated:
            raise OSError("Databricks returned a truncated SQL result.")
        rows = list(response.result.data_array or []) if response.result else []
        chunk_count = response.manifest.total_chunk_count if response.manifest else None
        if chunk_count and chunk_count > 1:
            if not response.statement_id or not response.result:
                raise OSError("Databricks returned incomplete SQL chunk information.")
            try:
                for index in range(1, chunk_count):
                    chunk = self.client.statement_execution.get_statement_result_chunk_n(
                        response.statement_id, index
                    )
                    if chunk.chunk_index not in (None, index) or (
                        chunk.row_count and chunk.data_array is None
                    ):
                        raise OSError(f"Databricks returned an incomplete SQL result chunk {index}.")
                    rows.extend(chunk.data_array or [])
            except DatabricksError as exc:
                raise OSError(f"Databricks SQL result request failed: {exc}") from exc
        if response.manifest and response.manifest.total_row_count is not None:
            if len(rows) != response.manifest.total_row_count:
                raise OSError("Databricks returned an incomplete SQL result.")
        return rows

    def _prepare_table(self, table: str, data_types: dict[str, str]) -> None:
        all_types = {**_METADATA_COLUMNS, **data_types}
        definitions = ", ".join(f"{_identifier(name)} {kind}" for name, kind in all_types.items())
        self._execute(
            f"CREATE TABLE IF NOT EXISTS {table} ({definitions}) USING DELTA "
            f"TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
            f"'{_OWNER_PROPERTY}' = '{_OWNER_VERSION}')"
        )
        properties = self._execute(f"SHOW TBLPROPERTIES {table}")
        if [_OWNER_PROPERTY, _OWNER_VERSION] not in properties:
            raise ValueError(f"Refusing to modify {table}: it is not a salidaSDDP table.")
        existing_rows = self._execute(f"DESCRIBE TABLE {table}")
        existing = {
            row[0].casefold(): (row[0], row[1].upper())
            for row in existing_rows if len(row) >= 2 and row[0] and not row[0].startswith("#")
        }
        added = []
        for name, kind in all_types.items():
            previous = existing.get(name.casefold())
            if previous is None:
                added.append(f"{_identifier(name)} {kind}")
            elif previous != (name, kind):
                raise ValueError(
                    f"Incompatible existing column in {table}: {previous!r}; expected {(name, kind)!r}"
                )
        if added:
            self._execute(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(added)})")

    def _run_worker(self, notebook: str, requests: list[dict]) -> list[dict]:
        from databricks.sdk.errors.base import DatabricksError
        from databricks.sdk.service.compute import Environment
        from databricks.sdk.service.jobs import (
            JobEnvironment, NotebookTask, RunLifeCycleState, RunResultState, SubmitTask,
        )

        payload = json.dumps(requests, ensure_ascii=False)
        task = SubmitTask(
            task_key="stage",
            environment_key="psr",
            notebook_task=NotebookTask(
                notebook_path=notebook,
                base_parameters={"requests": payload, "secret_scope": self.secret_scope},
            ),
        )
        environment = JobEnvironment(
            environment_key="psr",
            spec=Environment(
                client="4",
                dependencies=["psr-cloud==6.3.0", "psr-factory==5.0.0rc16", "pandas", "pyarrow"],
            ),
        )
        self._job_uncertain = True
        try:
            submission = self.client.jobs.submit(
                run_name="salidasddp PSR Cloud export",
                tasks=[task],
                environments=[environment],
                idempotency_token=uuid.uuid4().hex,
            )
            run_id = submission.response.run_id
            if not run_id:
                raise OSError("Databricks returned no job run ID; the job may still be running.")
            my_print(f"Databricks PSR staging job: {run_id}")
            terminal = {
                RunLifeCycleState.TERMINATED,
                RunLifeCycleState.SKIPPED,
                RunLifeCycleState.INTERNAL_ERROR,
            }
            while True:
                run = self.client.jobs.get_run(run_id)
                if not run.state or not run.state.life_cycle_state:
                    raise OSError(f"Databricks job {run_id} has no lifecycle state.")
                if run.state.life_cycle_state in terminal:
                    self._job_uncertain = False
                    break
                time.sleep(5)
            if run.state.result_state != RunResultState.SUCCESS:
                raise OSError(
                    f"Databricks job {run_id} failed: {run.state.state_message or run.state.result_state}. "
                    "Inspect the job in Databricks for details."
                )
            if not run.tasks or len(run.tasks) != 1 or not run.tasks[0].run_id:
                raise OSError(f"Databricks job {run_id} returned no staging task.")
            output = self.client.jobs.get_run_output(run.tasks[0].run_id)
            if not output.notebook_output or output.notebook_output.truncated or not output.notebook_output.result:
                raise OSError(f"Databricks job {run_id} returned missing or truncated staging metadata.")
            results = json.loads(output.notebook_output.result)
        except DatabricksError as exc:
            raise OSError(f"Databricks staging job failed: {exc}") from exc
        if not isinstance(results, list) or len(results) != len(requests):
            raise ValueError(f"Databricks job {run_id} returned invalid staging metadata.")
        return results

    def _write_staged(self, request: tuple[int, str, str], stage: dict, result: dict) -> None:
        from databricks.sdk.errors.base import DatabricksError

        case_id, table_name, study_path = request
        result_table = result.get("table") if isinstance(result, dict) else None
        if not isinstance(result, dict) or result.get("case_id") != case_id or (
            result_table != table_name and result.get("file") != table_name
        ):
            raise ValueError("Databricks staging returned a result for the wrong case or table.")
        rows = result.get("rows")
        data_types = result.get("types")
        if not isinstance(rows, int) or isinstance(rows, bool) or rows < 1 or not isinstance(data_types, dict) or not data_types:
            raise ValueError("Databricks staging returned invalid row count or column types.")
        if any(
            not isinstance(name, str)
            or not name.startswith(("dim__", "agent__"))
            or not isinstance(kind, str)
            or kind not in {"BIGINT", "DOUBLE", "BOOLEAN", "STRING"}
            for name, kind in data_types.items()
        ) or len({name.casefold() for name in data_types}) != len(data_types):
            raise ValueError("Databricks staging returned invalid column names or types.")
        table = ".".join(_identifier(value) for value in (self.catalog, self.schema, table_name))
        stage_dir = stage["stage_dir"]
        values = {
            "study_key": f"psrcloud:{case_id}",
            "study_path": study_path,
            "case_id": str(case_id),
            "stage": f"{stage_dir}/data.parquet",
            "metadata": f"{stage_dir}/metadata.json",
        }
        source_columns = ", ".join(
            f"data.{_identifier(name)}" for name in ("__sddp_row", *data_types)
        )
        with _TABLE_WRITE_LOCK:
            metadata = self._execute(
                "SELECT COUNT(*), COUNT(header) FROM read_files("
                f":metadata, format => 'json', schema => '{_METADATA_SCHEMA}')",
                {"metadata": values["metadata"]},
            )
            if metadata != [["1", "1"]]:
                raise ValueError(f"Invalid staging metadata at {values['metadata']}.")
            staged_rows = self._execute(
                "SELECT COUNT(*) FROM read_files(:stage, format => 'parquet')",
                {"stage": values["stage"]},
            )
            if staged_rows != [[str(rows)]]:
                raise ValueError(f"Staged row count does not match the source for case {case_id}, table {table_name}.")
            self._prepare_table(table, data_types)
            self._execute(
                f"INSERT INTO {table} BY NAME REPLACE WHERE __sddp_study_key = :study_key "
                "SELECT :study_key AS __sddp_study_key, :study_path AS __sddp_study_path, "
                ":case_id AS __sddp_case_id, "
                "CASE WHEN data.__sddp_row = 0 THEN unbase64(meta.header) END AS __sddp_header, "
                "meta.units AS __sddp_units, "
                "CASE WHEN data.__sddp_row = 0 THEN meta.index_names END AS __sddp_index_names, "
                "CASE WHEN data.__sddp_row = 0 THEN meta.agent_names END AS __sddp_agent_names, "
                f"{source_columns} FROM read_files(:stage, format => 'parquet') AS data "
                f"CROSS JOIN read_files(:metadata, format => 'json', schema => '{_METADATA_SCHEMA}') AS meta",
                values,
            )
        try:
            self.client.files.delete(values["stage"])
            self.client.files.delete(values["metadata"])
            self.client.files.delete_directory(stage_dir)
        except DatabricksError as exc:
            raise OSError(f"Table saved, but staging cleanup failed at {stage_dir}: {exc}") from exc
        my_print(f"Databricks table {table}: saved {rows} rows for PSR Cloud case {case_id}.")

    def write(self, requests: list[tuple[int, str, str]]) -> None:
        from databricks.sdk.errors.base import DatabricksError
        from databricks.sdk.service.workspace import ImportFormat, Language

        if not requests:
            return
        grouped: dict[tuple[int, str], tuple[str, list[str]]] = {}
        for case_id, file, study_path in requests:
            if not isinstance(case_id, int) or isinstance(case_id, bool) or case_id < 1:
                raise ValueError("PSR Cloud case_id must be a positive integer.")
            if not re.fullmatch(r"[A-Za-z0-9_]+", file):
                raise ValueError(f"Invalid source filename for tbl output: {file!r}")
            table_name = target_table_name(file)
            key = (case_id, table_name)
            if key not in grouped:
                grouped[key] = (study_path, [file])
            else:
                _, files = grouped[key]
                if file.casefold() not in {f.casefold() for f in files}:
                    files.append(file)
        try:
            user = self.client.current_user.me().user_name
            if not user or "/" in user or "\\" in user:
                raise ValueError("Databricks did not provide a usable workspace user name.")
            notebook = f"/Users/{user}/salidasddp-{uuid.uuid4().hex}"
            source = Path(__file__).with_name("DatabricksWorker.py").read_bytes()
            self.client.workspace.import_(
                notebook,
                content=base64.b64encode(source).decode("ascii"),
                format=ImportFormat.SOURCE,
                language=Language.PYTHON,
                overwrite=False,
            )
        except DatabricksError as exc:
            raise OSError(f"Could not create the Databricks staging notebook: {exc}") from exc
        self._job_uncertain = False
        try:
            batch: list[tuple[tuple[int, str, str], dict]] = []
            for (case_id, table_name), (study_path, files) in grouped.items():
                request = (case_id, table_name, study_path)
                stage = {
                    "case_id": case_id,
                    "table": table_name,
                    "files": files,
                    "stage_dir": f"/Volumes/{self.catalog}/{self.schema}/{self.volume}/salidasddp-staging/{uuid.uuid4().hex}",
                }
                candidate = [item[1] for item in batch] + [stage]
                size = len(json.dumps(candidate, ensure_ascii=False).encode("utf-8")) + len(self.secret_scope.encode("utf-8"))
                if size > _MAX_PARAMETERS_BYTES and batch:
                    self._write_batch(notebook, batch)
                    batch = []
                    size = len(json.dumps([stage], ensure_ascii=False).encode("utf-8")) + len(self.secret_scope.encode("utf-8"))
                if size > _MAX_PARAMETERS_BYTES and not batch:
                    raise ValueError("A Databricks table request exceeds the job parameter limit.")
                batch.append((request, stage))
            if batch:
                self._write_batch(notebook, batch)
        finally:
            if self._job_uncertain:
                my_print(f"Databricks job status is uncertain; notebook retained at {notebook}.")
            else:
                pending_error = sys.exc_info()[0] is not None
                try:
                    self.client.workspace.delete(notebook)
                except DatabricksError as exc:
                    my_print(f"Could not delete Databricks staging notebook {notebook}: {exc}")
                    if not pending_error:
                        raise OSError(f"Could not delete Databricks staging notebook {notebook}: {exc}") from exc

    def _write_batch(self, notebook: str, batch: list[tuple[tuple[int, str, str], dict]]) -> None:
        stages = [stage for _, stage in batch]
        for stage in stages:
            my_print(f"Databricks staging directory: {stage['stage_dir']}")
        results = self._run_worker(notebook, stages)
        for (request, stage), result in zip(batch, results):
            self._write_staged(request, stage, result)
