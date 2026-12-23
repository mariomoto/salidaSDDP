import os

import pytest
import pandas as pd
from unittest.mock import MagicMock, patch


class TestLevelsValidation:
    def test_valid_levels_accepted(self):
        with patch("psr.factory.Study"):
            from PSRTools.PSRIOCommand import PSRIOCommand

            study = MagicMock()
            # Should not raise
            cmd = PSRIOCommand(study, "/path", "/orig", "parquet", "YMD", "", "gerter", "")
            assert cmd.levels == "YMD"

    def test_empty_levels_defaults_to_X(self):
        with patch("psr.factory.Study"):
            from PSRTools.PSRIOCommand import PSRIOCommand

            study = MagicMock()
            cmd = PSRIOCommand(study, "/path", "/orig", "parquet", "", "", "gerter", "")
            assert cmd.levels == "X"

    def test_invalid_levels_raises(self):
        with patch("psr.factory.Study"):
            from PSRTools.PSRIOCommand import PSRIOCommand

            study = MagicMock()
            with pytest.raises(ValueError, match="Invalid level characters"):
                PSRIOCommand(study, "/path", "/orig", "parquet", "YZQ", "", "gerter", "")


class TestMissingResultFiles:
    @pytest.mark.parametrize(
        "existing, missing",
        [((), "gtcmgb.hdr, gtcmgb.bin"), (("hdr",), "gtcmgb.bin")],
    )
    def test_reports_missing_files_without_loading(self, tmp_path, existing, missing):
        from PSRTools.PSRIOCommand import PSRIOCommand

        for ext in existing:
            (tmp_path / f"gtcmgb.{ext}").touch()
        cmd = PSRIOCommand(
            MagicMock(), str(tmp_path), r"C:\study\2032", "csv", "MDB", "", "gtcmgb", "CAR.CTA"
        )

        with (
            patch("psr.factory.load_dataframe") as load_dataframe,
            pytest.raises(FileNotFoundError) as excinfo,
        ):
            cmd.process_bin_to_dataframe()

        assert str(excinfo.value) == f"{missing} not found in '{os.path.join('...', '2032')}'."
        load_dataframe.assert_not_called()


def test_tbl_rejects_source_paths_in_the_file_column():
    from PSRTools.PSRIOCommand import PSRIOCommand

    with pytest.raises(ValueError, match="Invalid source filename"):
        PSRIOCommand(MagicMock(), "study", "study", "tbl", "", "", r"..\other", "")


class TestHourlyBlocks:
    @pytest.mark.parametrize(
        "file, values",
        [
            ("gerter", [135, 36, 129]),
            ("cmgbus", [13.5, 4.5, 21.5]),
        ],
    )
    @pytest.mark.parametrize("levels", ["B", "HB", "BH"])
    def test_aggregates_all_hours_into_daily_blocks(self, file, values, levels):
        from PSRTools.PSRIOCommand import PSRIOCommand

        cmd = PSRIOCommand(MagicMock(), "/path", "/orig", "csv", levels, "", file, "")
        index = pd.MultiIndex.from_product(
            [[2026], [1], range(1, 49), [1]],
            names=["year", "month", "hour", "scenario"],
        )
        df = pd.DataFrame({"plant": list(range(1, 25)) * 2}, index=index)

        result = cmd.group_by(df)

        expected_index = pd.MultiIndex.from_product(
            [[2026], [1], [1, 2], ["D", "M", "N"], [1]],
            names=["year", "month", "day", "block", "scenario"],
        )
        expected = pd.DataFrame({"plant": values * 2}, index=expected_index)
        pd.testing.assert_frame_equal(result, expected)

    @pytest.mark.parametrize(
        "hour, block", [(0, "M"), (7, "M"), (8, "D"), (17, "D"), (18, "N"), (23, "N")]
    )
    def test_block_boundaries(self, hour, block):
        from PSRTools.PSRIOCommand import PSRIOCommand

        cmd = PSRIOCommand(MagicMock(), "/path", "/orig", "csv", "B", "", "gerter", "")
        index = pd.MultiIndex.from_tuples(
            [(2026, 1, hour + 1, 1)], names=["year", "month", "hour", "scenario"]
        )

        result = cmd.group_by(pd.DataFrame({"plant": [5]}, index=index))

        assert "hour" not in result.reset_index().columns
        assert result.reset_index()["block"].tolist() == [block]
        assert result["plant"].tolist() == [5]

    def test_combines_day_aggregation_and_scenario_mean(self):
        from PSRTools.PSRIOCommand import PSRIOCommand

        cmd = PSRIOCommand(MagicMock(), "/path", "/orig", "csv", "DSB", "", "gerter", "")
        index = pd.MultiIndex.from_product(
            [[2026], [1], range(1, 49), [1, 2]],
            names=["year", "month", "hour", "scenario"],
        )
        df = pd.DataFrame({"plant": [1, 3] * 48}, index=index)

        result = cmd.group_by(df)

        expected_index = pd.MultiIndex.from_product(
            [[2026], [1], [1], ["D", "M", "N"]],
            names=["year", "month", "day", "block"],
        )
        expected = pd.DataFrame({"plant": [40.0, 32.0, 24.0]}, index=expected_index)
        pd.testing.assert_frame_equal(result, expected)

    def test_preserves_hourly_resolution_without_B(self):
        from PSRTools.PSRIOCommand import PSRIOCommand

        cmd = PSRIOCommand(MagicMock(), "/path", "/orig", "csv", "X", "", "gerter", "")
        index = pd.MultiIndex.from_tuples(
            [(2026, 1, 24, 1), (2026, 1, 25, 1)],
            names=["year", "month", "hour", "scenario"],
        )

        result = cmd.group_by(pd.DataFrame({"plant": [5, 7]}, index=index))

        assert result.index.names == ["year", "month", "day", "hour", "scenario"]
        assert result.index.get_level_values("day").tolist() == [1, 2]
        assert result.index.get_level_values("hour").tolist() == [23, 0]
        assert result["plant"].tolist() == [5, 7]

    def test_preserves_native_block_aggregation(self):
        from PSRTools.PSRIOCommand import PSRIOCommand

        cmd = PSRIOCommand(MagicMock(), "/path", "/orig", "csv", "B", "", "gerter", "")
        index = pd.MultiIndex.from_product(
            [[2026], [1], [1, 2, 3], [1]],
            names=["year", "month", "block", "scenario"],
        )

        result = cmd.group_by(pd.DataFrame({"plant": [5, 7, 9]}, index=index))

        expected_index = pd.MultiIndex.from_tuples(
            [(2026, 1, 1, 1)], names=["year", "month", "block", "scenario"]
        )
        expected = pd.DataFrame({"plant": [21]}, index=expected_index)
        pd.testing.assert_frame_equal(result, expected)


class TestBusDemandScaling:
    @pytest.mark.parametrize(
        "file, index, expected",
        [
            (
                "tarimn",
                pd.MultiIndex.from_tuples(
                    [(2026, 1, 1)], names=["year", "month", "scenario"]
                ),
                [0.002],
            ),
            (
                "tarimn",
                pd.MultiIndex.from_tuples(
                    [(2026, 1, 1, 1)], names=["year", "month", "hour", "scenario"]
                ),
                [2000],
            ),
            (
                "dmcmgb",
                pd.MultiIndex.from_tuples(
                    [(2026, 1, 1)], names=["year", "month", "scenario"]
                ),
                [0.002],
            ),
            (
                "dmcmgb",
                pd.MultiIndex.from_tuples(
                    [(2026, 1, 1, 1)], names=["year", "month", "hour", "scenario"]
                ),
                [2000],
            ),
        ],
    )
    @pytest.mark.parametrize(
        "fmt, operation",
        [("csv", "bin_to_csv"), ("parquet", "bin_to_parquet")],
    )
    def test_scales_based_on_hourly_resolution(self, tmp_path, file, index, expected, fmt, operation):
        from PSRTools.PSRIOCommand import PSRIOCommand

        for ext in ("hdr", "bin"):
            (tmp_path / f"{file}.{ext}").touch()
        bus = MagicMock()
        bus.name = "Bus A"
        bus.code = 1
        study = MagicMock()
        study.get.return_value = [bus]
        cmd = PSRIOCommand(study, str(tmp_path), "/orig", fmt, "X", "", file, "")
        loaded_dataframe = MagicMock()
        loaded_dataframe.get.return_value = "k$"
        loaded_dataframe.to_pandas.return_value = pd.DataFrame(
            {"Bus A": [2]}, index=index
        )

        with (
            patch(
                "psr.factory.load_dataframe", return_value=loaded_dataframe
            ) as mock_load_dataframe,
            patch("PSRTools.PSRIOCommand.my_print") as log,
        ):
            result = cmd.process_bin_to_dataframe()

        assert mock_load_dataframe.call_args.kwargs["options"] == {
            "FilterAgents": ["Bus A"]
        }
        assert result.iloc[:, 0].tolist() == expected
        assert any(f"{operation}:" in call.args[0] for call in log.call_args_list)
        assert cmd.agent_names == {1: "Bus A"}
        assert cmd.units == "k$"


class TestSpilledEnergy:
    @pytest.mark.parametrize(
        "file, object_type, agent_name",
        [
            ("enever", "System", "SEN"),
            ("vergnd", "RenewablePlant", "SOL.GUANCHOI"),
        ],
    )
    @pytest.mark.parametrize(
        "levels, index, values, expected_index, expected_values",
        [
            (
                "B",
                pd.MultiIndex.from_product(
                    [[2026], [8], [1], [1, 2, 3]],
                    names=["year", "month", "scenario", "block"],
                ),
                [10.0, 20.0, 5.0],
                pd.MultiIndex.from_tuples(
                    [(2026, 8, 1, 1)],
                    names=["year", "month", "block", "scenario"],
                ),
                [35.0],
            ),
            (
                "B",
                pd.MultiIndex.from_product(
                    [[2026], [8], [1], range(1, 25)],
                    names=["year", "month", "scenario", "hour"],
                ),
                [1.0] * 24,
                pd.MultiIndex.from_product(
                    [[2026], [8], [1], ["D", "M", "N"], [1]],
                    names=["year", "month", "day", "block", "scenario"],
                ),
                [10.0, 8.0, 6.0],
            ),
            (
                "X",
                pd.MultiIndex.from_tuples(
                    [(2026, 8, 1, 24), (2026, 8, 1, 25)],
                    names=["year", "month", "scenario", "hour"],
                ),
                [3.0, 4.0],
                pd.MultiIndex.from_tuples(
                    [(2026, 8, 1, 23, 1), (2026, 8, 2, 0, 1)],
                    names=["year", "month", "day", "hour", "scenario"],
                ),
                [3.0, 4.0],
            ),
        ],
    )
    def test_processes_block_and_hourly_resolutions(
        self, tmp_path, file, object_type, agent_name, levels, index, values, expected_index, expected_values
    ):
        from PSRTools.PSRIOCommand import PSRIOCommand

        for ext in ("hdr", "bin"):
            (tmp_path / f"{file}.{ext}").touch()
        agent = MagicMock()
        agent.name = agent_name
        agent.code = 1
        study = MagicMock()
        study.get.return_value = [agent]
        cmd = PSRIOCommand(study, str(tmp_path), "/orig", "csv", levels, "", file, "")
        loaded_dataframe = MagicMock()
        loaded_dataframe.get.return_value = "GWh"
        loaded_dataframe.to_pandas.return_value = pd.DataFrame(
            {agent_name: values}, index=index
        )

        with patch("psr.factory.load_dataframe", return_value=loaded_dataframe) as mock_load:
            result = cmd.process_bin_to_dataframe()

        study.get.assert_called_once_with(object_type)
        assert mock_load.call_args.kwargs["options"] == {"FilterAgents": [agent_name]}
        expected = pd.DataFrame({1: expected_values}, index=expected_index)
        pd.testing.assert_frame_equal(result, expected, check_column_type=False)
        assert cmd.agent_names == {1: agent_name}
        assert cmd.units == "GWh"
        assert cmd.factor == 1
