from unittest.mock import MagicMock, patch
import re

import pandas as pd
import pytest

from PSRTools.PSRIOCase import PSRIOCase, PSRIOCasesList
from PSRTools.PSRIOCommand import PSRIOCommand


def test_writes_aggregated_integer_study_metadata(tmp_path):
    studies = []
    for initial_year, number_stages in [(2026, 12), (2025, 24)]:
        study = MagicMock()
        metadata = {
            "InitialYear": initial_year,
            "NumberStages": number_stages,
            "NumberSimulations": 10,
        }
        study.get.side_effect = lambda name, metadata=metadata: metadata.get(name, [])
        studies.append(study)

    commands = tmp_path / "psrio_commands.csv"
    commands.write_text(
        "command,psr_study_path,levels,spawn,file,agents\n"
        f"csv,{tmp_path / 'first'},X,,gerter,\n"
        f"csv,{tmp_path / 'second'},X,,gerter,\n",
        encoding="latin-1",
    )
    with (
        patch("psr.factory.load_study", side_effect=studies),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRIOCase.my_print"),
    ):
        PSRIOCasesList(str(tmp_path))

    assert (tmp_path / "study.csv").read_text(encoding="utf-8") == (
        "InitialYear, 2025\nNumberStages, 36\nNumberSimulations, 10\n"
    )


def test_tbl_only_uses_cloud_case_without_local_study_and_deduplicates(tmp_path):
    study_path = str(tmp_path / "not-present")
    (tmp_path / "psrio_commands.csv").write_text(
        "command,pathname,levels,spawn,file,agents,case_id\n"
        f"tbl,{study_path},Y,C,demxba,selected,123\n"
        f"tbl,{study_path},X,,demxba,other,123\n"
        f"tbl,{study_path},X,,demxba,,124\n",
        encoding="utf-8",
    )
    with (
        patch("psr.factory.load_study") as load,
        patch("PSRTools.PSRIOCase.convert_to_short_path") as short_path,
        patch("PSRTools.DatabricksTable.DatabricksTableWriter") as writer,
    ):
        cases = PSRIOCasesList(str(tmp_path))
        cases.run_psrio_commands()
    load.assert_not_called()
    short_path.assert_not_called()
    assert cases.get_cases() == []
    writer.return_value.write.assert_called_once_with([
        (123, "cmgbus", study_path), (123, "demxba", study_path), (124, "demxba", study_path)
    ])
    assert not (tmp_path / "study.csv").exists()


def test_mixed_tbl_and_csv_keeps_local_csv_behavior(tmp_path):
    study_path = str(tmp_path / "study")
    (tmp_path / "psrio_commands.csv").write_text(
        "command,pathname,levels,spawn,file,agents,case_id\n"
        f"tbl;csv,{study_path},Y,,cmgbus,selected,123\n",
        encoding="utf-8",
    )
    study = MagicMock()
    study.get.side_effect = lambda name: {
        "InitialYear": 2029, "NumberStages": 12, "NumberSimulations": 1,
    }.get(name, [])
    filtered = pd.DataFrame(
        {1: [2.0]}, index=pd.MultiIndex.from_tuples([(1, 1)], names=["year", "hour"])
    )
    with (
        patch("psr.factory.load_study", return_value=study),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.DatabricksTable.DatabricksTableWriter") as writer,
        patch.object(PSRIOCommand, "process_bin_to_dataframe", return_value=filtered) as process,
    ):
        PSRIOCasesList(str(tmp_path)).run_psrio_commands()
    process.assert_called_once()
    writer.return_value.write.assert_called_once_with([(123, "cmgbus", study_path)])
    assert (tmp_path / "cmgbusY.csv").exists()


@pytest.mark.parametrize("case_id", ["", "0", "-1", "1.5"])
def test_tbl_requires_valid_case_id_before_accessing_study(tmp_path, case_id):
    (tmp_path / "psrio_commands.csv").write_text(
        "command,pathname,levels,spawn,file,agents,case_id\n"
        f"tbl,{tmp_path / 'study'},X,,demxba,,{case_id}\n",
        encoding="utf-8",
    )
    with patch("psr.factory.load_study") as load, pytest.raises(ValueError, match="case_id"):
        PSRIOCasesList(str(tmp_path))
    load.assert_not_called()


def test_tbl_rejects_missing_case_id_column_and_conflicting_paths(tmp_path):
    commands = tmp_path / "psrio_commands.csv"
    commands.write_text(
        "command,pathname,levels,spawn,file,agents\n"
        f"tbl,{tmp_path / 'first'},X,,demxba,\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="case_id"):
        PSRIOCasesList(str(tmp_path))

    commands.write_text(
        "command,pathname,levels,spawn,file,agents,case_id\n"
        f"tbl,{tmp_path / 'first'},X,,demxba,,123\n"
        f"tbl,{tmp_path / 'second'},X,,demxba,,123\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="conflicting study paths"):
        PSRIOCasesList(str(tmp_path))


def test_tbl_failure_does_not_delete_existing_local_reports(tmp_path):
    study = MagicMock()
    study.get.side_effect = lambda name: {
        "InitialYear": 2029, "NumberStages": 12, "NumberSimulations": 1,
    }.get(name, [])
    (tmp_path / "psrio_commands.csv").write_text(
        "command,pathname,levels,spawn,file,agents,case_id\n"
        f"tbl;parquet,{tmp_path / 'study'},X,,gerter,,123\n",
        encoding="utf-8",
    )
    existing = tmp_path / "EnergyOutputsX.parquet"
    existing.write_bytes(b"existing report")
    with (
        patch("psr.factory.load_study", return_value=study),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.DatabricksTable.DatabricksTableWriter") as writer,
    ):
        writer.return_value.write.side_effect = OSError("Databricks unavailable")
        with pytest.raises(OSError, match="Databricks unavailable"):
            PSRIOCasesList(str(tmp_path)).run_psrio_commands()
    assert existing.read_bytes() == b"existing report"


@pytest.mark.parametrize("formats", ["csv", "csv;parquet"])
def test_csv_accumulates_results_from_all_study_folders(tmp_path, formats):
    studies = []
    frames = []
    rows = ["command,psr_study_path,levels,spawn,file,agents\n"]
    for year, agents in [(2026, [101, 102]), (2027, [102, 103]), (2028, [101, 103])]:
        study = MagicMock()
        metadata = {
            "InitialYear": year,
            "NumberStages": 12,
            "NumberSimulations": 1,
        }
        study.get.side_effect = lambda name, metadata=metadata: metadata.get(name, [])
        studies.append(study)
        index = pd.MultiIndex.from_tuples(
            [(year, 1, 1, 1)], names=["year", "month", "block", "scenario"]
        )
        frames.append(pd.DataFrame([[year, year + 1]], columns=agents, index=index))
        rows.append(f"{formats},{tmp_path / str(year)},X,,gerter,\n")

    (tmp_path / "psrio_commands.csv").write_text("".join(rows), encoding="latin-1")
    with (
        patch("psr.factory.load_study", side_effect=studies),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRIOCommand.PSRIOCommand.process_bin_to_dataframe", side_effect=frames),
    ):
        cases = PSRIOCasesList(str(tmp_path))
        cases.run_psrio_commands()

    expected = pd.concat(frames).rename(columns=str)
    result = pd.read_csv(tmp_path / "EnergyOutputsX.csv", index_col=[0, 1, 2, 3])
    pd.testing.assert_frame_equal(result, expected)
    if "parquet" in formats:
        parquet = pd.read_parquet(tmp_path / "EnergyOutputsX.parquet").rename(columns=str)
        pd.testing.assert_frame_equal(result, parquet)


@pytest.mark.parametrize("formats", ["csv", "parquet", "csv;parquet"])
@pytest.mark.parametrize("levels", ["Y", "YMDH"])
@pytest.mark.parametrize("file", ["gerter", "cmgbus"])
def test_year_aggregation_combines_folders(tmp_path, formats, levels, file):
    studies = []
    frames = []
    rows = ["command,psr_study_path,levels,spawn,file,agents\n"]
    for year, value, hours in [(2026, 10, 2), (2027, 20, 1), (2028, 90, 3)]:
        study = MagicMock()
        metadata = {
            "InitialYear": year,
            "NumberStages": 12,
            "NumberSimulations": 1,
        }
        study.get.side_effect = lambda name, metadata=metadata: metadata.get(name, [])
        studies.append(study)
        index = pd.MultiIndex.from_product(
            [[year], [1], range(1, hours + 1), [1]],
            names=["year", "month", "hour", "scenario"],
        )
        frames.append(pd.DataFrame({101: [value] * hours}, index=index))
        rows.append(f"{formats},{tmp_path / str(year)},{levels},,{file},\n")

    (tmp_path / "psrio_commands.csv").write_text("".join(rows), encoding="latin-1")
    with (
        patch("psr.factory.load_study", side_effect=studies),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch(
            "PSRTools.PSRIOCommand.PSRIOCommand.process_bin_to_dataframe",
            autospec=True,
            side_effect=lambda command: command.group_by(frames.pop(0)),
        ),
    ):
        cases = PSRIOCasesList(str(tmp_path))
        cases.run_psrio_commands()

    if levels == "Y":
        hours = [0, 1, 2]
        values = [120, 100, 90] if file == "gerter" else [40.0, 50.0, 90.0]
    else:
        hours = [1]
        values = [310] if file == "gerter" else [40.0]
    expected_index = pd.MultiIndex.from_product(
        [[1], [1], [1], hours, [1]],
        names=["year", "month", "day", "hour", "scenario"],
    )
    expected = pd.DataFrame({101: values}, index=expected_index)
    base_filename = ("EnergyOutputs" if file == "gerter" else "cmgbus") + levels
    for fmt in formats.split(";"):
        filepath = tmp_path / f"{base_filename}.{fmt}"
        if fmt == "csv":
            result = pd.read_csv(filepath, index_col=[0, 1, 2, 3, 4])
            expected_output = expected.rename(columns=str)
        else:
            result = pd.read_parquet(filepath)
            expected_output = expected
        pd.testing.assert_frame_equal(result, expected_output, check_dtype=False)


def test_readme_lists_units_and_name_of_every_reported_code(tmp_path):
    studies = []
    results = []
    rows = ["command,psr_study_path,levels,spawn,file,agents\n"]
    for year, file, units, factor, agents in [
        (2026, "gerter", "GWh", 1, {101: "CAR.A", 102: "GNL.B"}),
        (2027, "gerbat", "MWh", 1000, {201: "BAT.C"}),
    ]:
        study = MagicMock()
        metadata = {"InitialYear": year, "NumberStages": 12, "NumberSimulations": 1}
        study.get.side_effect = lambda name, metadata=metadata: metadata.get(name, [])
        studies.append(study)
        index = pd.MultiIndex.from_tuples(
            [(year, 1, 1, 1)], names=["year", "month", "block", "scenario"]
        )
        frame = pd.DataFrame([[1.0] * len(agents)], columns=list(agents), index=index)
        results.append((agents, units, factor, frame))
        rows.append(f"csv;parquet,{tmp_path / str(year)},MB,,{file},\n")

    def process(command):
        command.agent_names, command.units, command.factor, frame = results.pop(0)
        return frame

    (tmp_path / "psrio_commands.csv").write_text("".join(rows), encoding="latin-1")
    with (
        patch("psr.factory.load_study", side_effect=studies),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch(
            "PSRTools.PSRIOCommand.PSRIOCommand.process_bin_to_dataframe",
            autospec=True,
            side_effect=process,
        ),
    ):
        PSRIOCasesList(str(tmp_path)).run_psrio_commands()

    readme = (tmp_path / "README.txt").read_text(encoding="utf-8")
    assert "\nEnergyOutputsMB.csv, EnergyOutputsMB.parquet\n" in readme
    assert re.search(r"^Units:\s+GWh$", readme, re.MULTILINE)
    assert re.search(r"^Source:\s+gerter, gerbat \(ThermalPlant, Battery\)$", readme, re.MULTILINE)
    assert str(tmp_path / "2026") in readme and str(tmp_path / "2027") in readme
    assert "B  blocks summed (block = 1)" in readme
    assert re.search(r"^  genCode  genName$", readme, re.MULTILINE)
    for code, name in [(101, "CAR.A"), (102, "GNL.B"), (201, "BAT.C")]:
        assert re.search(rf"^  {code}\s+{re.escape(name)}$", readme, re.MULTILINE)


@pytest.mark.parametrize("field", ["InitialYear", "NumberStages"])
def test_rejects_non_integer_metadata(tmp_path, field):
    study = MagicMock()
    metadata: dict[str, int | str] = {"InitialYear": 2026, "NumberStages": 12}
    metadata[field] = "invalid"
    study.get.side_effect = lambda name: metadata.get(name, [])

    with patch("psr.factory.load_study", return_value=study):
        with pytest.raises(TypeError, match=f"Study {field} must be an integer"):
            PSRIOCase(str(tmp_path), str(tmp_path), str(tmp_path), [])


def test_spawn_code_m_adds_dmcmgb_command(tmp_path):
    study = MagicMock()
    metadata = {
        "InitialYear": 2026,
        "NumberStages": 12,
        "NumberSimulations": 10,
    }
    study.get.side_effect = lambda name: metadata.get(name, [])

    with patch("psr.factory.load_study", return_value=study):
        case = PSRIOCase(
            str(tmp_path),
            str(tmp_path),
            str(tmp_path),
            ["csv,X,M,gerter,"],
        )

    command = case.psrio_commands["dmcmgbX_s"][0]
    assert command.file == "dmcmgb"
    assert command.spawn == "_s"


def test_enever_and_vergnd_combine_into_spillages(tmp_path):
    study = make_study(2026)
    index = pd.MultiIndex.from_tuples(
        [(2026, 8, 1, 1)], names=["year", "month", "block", "scenario"]
    )
    frames = [
        pd.DataFrame({1: [18.5]}, index=index),
        pd.DataFrame({2001: [2.5]}, index=index),
    ]

    with (
        patch("psr.factory.load_study", return_value=study),
        patch("PSRTools.PSRIOCommand.PSRIOCommand.process_bin_to_dataframe", side_effect=frames),
    ):
        case = PSRIOCase(
            str(tmp_path),
            str(tmp_path),
            str(tmp_path),
            ["csv;parquet,X,,enever,", "csv;parquet,X,,vergnd,"],
        )
        case.run_psrio_commands()

    expected = pd.DataFrame({1: [18.5], 2001: [2.5]}, index=index)
    pd.testing.assert_frame_equal(
        pd.read_csv(tmp_path / "SpillagesX.csv", index_col=[0, 1, 2, 3]),
        expected.rename(columns=str),
    )
    pd.testing.assert_frame_equal(
        pd.read_parquet(tmp_path / "SpillagesX.parquet"),
        expected,
    )


def make_study(initial_year):
    study = MagicMock()
    metadata = {"InitialYear": initial_year, "NumberStages": 12, "NumberSimulations": 64}
    study.get.side_effect = lambda name, metadata=metadata: metadata.get(name, [])
    return study


def load_clone_cases(tmp_path, folders, *args):
    import psr.factory

    rows = ["command,pathname,levels,spawn,file,agents"]
    for year in folders:
        folder = tmp_path / "study" / str(year)
        folder.mkdir(parents=True)
        (folder / "sddp.dat").write_bytes(f"ANO INICIAL               {year}\r\n".encode())
        rows.append(f"csv,{folder},X,,gerter,")
    (tmp_path / "psrio_commands.csv").write_text("\n".join(rows) + "\n")
    seed = make_study(2029)
    loads = []

    def load_study(path):
        loads.append(path)
        if path.endswith("2029"):
            return seed
        raise psr.factory.api.FactoryException("mcirc.dat - version 1.0 is no longer supported")

    with (
        patch("psr.factory.load_study", side_effect=load_study),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRIOCase.my_print"),
    ):
        return PSRIOCasesList(str(tmp_path), *args), seed, loads


def test_clone_folder_without_deck_uses_nearest_loadable_seed_study(tmp_path):
    cases, seed, loads = load_clone_cases(tmp_path, [2029, 2030, 2031])

    assert [case.study for case in cases.get_cases()] == [seed] * 3
    assert [case.initial_year for case in cases.get_cases()] == [2029, 2030, 2031]
    assert [path[-4:] for path in loads] == ["2029", "2030", "2031"]


def test_folder_that_fails_to_load_without_seed_aborts(tmp_path):
    with pytest.raises(ValueError, match=r"no seed folder for years 2024-2029 loads"):
        load_clone_cases(tmp_path, [2030])


@pytest.mark.parametrize("clone_count,error", [
    (7, None),
    (6, r"no seed folder for years 2030-2035 loads"),
    (0, r"n_years is 1"),
])
def test_seed_study_lookback_follows_clone_count(tmp_path, clone_count, error):
    if error is None:
        cases, seed, _ = load_clone_cases(tmp_path, [2029, 2036], clone_count)
        assert [case.study for case in cases.get_cases()] == [seed] * 2
    else:
        with pytest.raises(ValueError, match=error):
            load_clone_cases(tmp_path, [2029, 2036], clone_count)