# Databricks notebook source
"""Stage PSR Cloud results on Databricks without transferring them to the PC."""

import base64
import hashlib
import json
import os
import re
import tempfile

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

_CHUNK_ROWS = 25000


def _sql_type(arrow_type: pa.DataType) -> str:
    if pa.types.is_integer(arrow_type):
        return "BIGINT"
    if pa.types.is_floating(arrow_type):
        return "DOUBLE"
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "STRING"
    raise ValueError(f"Unsupported raw dataframe column type: {arrow_type}")


def _columns(frame: pd.DataFrame) -> tuple[list[str], list[str]]:
    index_names = list(frame.index.names)
    if any(name is not None and not isinstance(name, str) for name in index_names):
        raise ValueError("Raw dataframe index names must be strings or None.")
    if any(not isinstance(name, str) for name in frame.columns):
        raise ValueError("Every raw dataframe agent name must be a string.")

    dimensions = [
        f"dim__{name}" if name else f"dim____unnamed_{i}"
        for i, name in enumerate(index_names)
    ]
    agents = []
    occurrences: dict[str, int] = {}
    for name in frame.columns:
        occurrences[name] = occurrences.get(name, 0) + 1
        digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:16]
        agents.append(f"agent__{name}__{digest}_{occurrences[name]}")

    names = ["__sddp_row", *dimensions, *agents]
    if len({name.casefold() for name in names}) != len(names):
        raise ValueError("Raw dataframe column names collide in Databricks.")
    if any(len(name.encode("utf-8")) > 255 for name in names):
        raise ValueError("A raw dataframe column name exceeds the Databricks limit.")
    return dimensions, agents


def _stage_dataframe(frame: pd.DataFrame, path: str) -> dict[str, str]:
    if frame.empty:
        raise ValueError("The raw dataframe is empty; refusing to replace existing data.")
    dimensions, agents = _columns(frame)
    names = ["__sddp_row", *dimensions, *agents]
    types: dict[str, str] = {}
    writer = None
    try:
        for start in range(0, len(frame), _CHUNK_ROWS):
            stop = min(start + _CHUNK_ROWS, len(frame))
            arrays = [pa.array(range(start, stop), type=pa.int64())]
            arrays.extend(
                pa.array(frame.index.get_level_values(i)[start:stop].to_numpy(), from_pandas=False)
                for i in range(frame.index.nlevels)
            )
            arrays.extend(
                pa.array(frame.iloc[start:stop, i].to_numpy(), from_pandas=False)
                for i in range(len(agents))
            )
            table = pa.Table.from_arrays(arrays, names=names)
            if writer is None:
                types = {
                    field.name: _sql_type(field.type)
                    for field in table.schema if field.name != "__sddp_row"
                }
                writer = pq.ParquetWriter(path, table.schema, compression="snappy")
            writer.write_table(table)
    finally:
        if writer is not None:
            writer.close()
    return types


def stage_case(client, factory, request: dict) -> dict:
    case_id = request["case_id"]
    files = request.get("files") or ([request["file"]] if "file" in request else [])
    table_name = request.get("table") or (files[0] if len(files) == 1 else "")
    stage_dir = request["stage_dir"]
    if not isinstance(case_id, int) or isinstance(case_id, bool) or case_id < 1:
        raise ValueError("PSR Cloud case_id must be a positive integer.")
    if not isinstance(files, list) or not files or any(
        not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_]+", name) for name in files
    ):
        raise ValueError(f"Invalid source filenames for tbl output: {files!r}")
    if not isinstance(table_name, str) or not re.fullmatch(r"[A-Za-z0-9_]+", table_name):
        raise ValueError(f"Invalid target table name for tbl output: {table_name!r}")

    expected = [f"{name}.{ext}" for name in files for ext in ("hdr", "bin")]
    requested = {filename.casefold() for filename in expected}
    available = {}
    for item in client.list_download_files(case_id):
        filename = str(item.get("name") or "")
        key = filename.casefold()
        if key in requested:
            if key in available and available[key] != filename:
                raise ValueError(f"PSR Cloud case {case_id} has ambiguous filename variants for {filename}.")
            available[key] = filename
    missing = [filename for filename in expected if filename.casefold() not in available]
    if missing:
        raise FileNotFoundError(f"PSR Cloud case {case_id} is missing: {', '.join(missing)}")
    remote_files = [available[filename.casefold()] for filename in expected]

    with tempfile.TemporaryDirectory(prefix="salidasddp-cloud-") as download_dir:
        client.download_results(
            case_id, download_dir, files=remote_files, include_mandatory=False
        )
        for filename in remote_files:
            if not os.path.isfile(os.path.join(download_dir, filename)):
                raise FileNotFoundError(f"PSR Cloud did not download {filename!r} for case {case_id}.")
        frames: list[pd.DataFrame] = []
        headers: dict[str, str] = {}
        units_by_file: dict[str, str] = {}
        raw_single_header: bytes | None = None
        for name in files:
            header_name = available[f"{name}.hdr".casefold()]
            header_path = os.path.join(download_dir, header_name)
            with open(header_path, "rb") as header_file:
                header_bytes = header_file.read()
            if len(files) == 1:
                raw_single_header = header_bytes
            headers[name] = base64.b64encode(header_bytes).decode("ascii")
            source = factory.load_dataframe(header_path)
            frames.append(source.to_pandas())
            try:
                units = source.get("Units")
            except factory.api.FactoryException as exc:
                print(f"Units unavailable for case {case_id}, {name}: {exc}")
                units = ""
            if not isinstance(units, str):
                print(f"Units unavailable for case {case_id}, {name}.")
                units = ""
            units_by_file[name] = units.strip()

        frame = frames[0] if len(frames) == 1 else pd.concat(frames, axis=1)
        unique_units = {u for u in units_by_file.values() if u}
        if len(files) == 1:
            combined_header = raw_single_header or b""
            combined_units = units_by_file[files[0]]
        else:
            combined_header = json.dumps(headers, ensure_ascii=False).encode("utf-8")
            combined_units = (
                next(iter(unique_units))
                if len(unique_units) == 1
                else json.dumps(units_by_file, ensure_ascii=False)
            )

        os.makedirs(stage_dir, exist_ok=False)
        types = _stage_dataframe(frame, os.path.join(stage_dir, "data.parquet"))
        metadata = {
            "header": base64.b64encode(combined_header).decode("ascii"),
            "units": combined_units,
            "index_names": json.dumps(list(frame.index.names), ensure_ascii=False),
            "agent_names": json.dumps(list(frame.columns), ensure_ascii=False),
        }
        with open(os.path.join(stage_dir, "metadata.json"), "w", encoding="utf-8") as file:
            json.dump(metadata, file, ensure_ascii=False)
        return {"case_id": case_id, "table": table_name, "files": files, "rows": len(frame), "types": types}


def run_notebook(dbutils) -> None:
    import psr.cloud
    import psr.factory

    dbutils.widgets.text("requests", "")
    dbutils.widgets.text("secret_scope", "")
    requests = json.loads(dbutils.widgets.get("requests"))
    scope = dbutils.widgets.get("secret_scope")
    if not scope or not isinstance(requests, list) or not requests:
        raise ValueError("A secret scope and at least one table request are required.")
    email = dbutils.secrets.get(scope=scope, key="psr-cloud-email")
    token = dbutils.secrets.get(scope=scope, key="psr-cloud-pat")
    passkey = dbutils.secrets.get(scope=scope, key="psr-factory-passkey")
    psr.factory.set_setting("PASSKEY", passkey)
    client = psr.cloud.Client(email=email, pat=token, import_desktop=False)
    results = [stage_case(client, psr.factory, request) for request in requests]
    dbutils.notebook.exit(json.dumps(results))


if "dbutils" in globals():
    run_notebook(globals()["dbutils"])
