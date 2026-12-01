from unittest.mock import MagicMock, call, mock_open, patch

import pytest

import main


@pytest.mark.parametrize("include_subfolders", [False, True])
def test_main_runs_selected_jobs_with_one_log(tmp_path, include_subfolders):
    children = [tmp_path / "first", tmp_path / "second"]
    for folder in children:
        folder.mkdir()
        for filename in ("psrcloud_commands.csv", "psrio_commands.csv"):
            (folder / filename).touch()

    with (
        patch("main.choose_directory_with_history", return_value=(str(tmp_path), include_subfolders)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file") as start_log,
        patch("main.open", mock_open(read_data="test-key"), create=True),
        patch("main.psr.factory.set_setting") as set_setting,
        patch("main.run_folder") as run_folder,
    ):
        assert main.main() == 0

    expected = children if include_subfolders else [tmp_path]
    assert run_folder.call_args_list == [call(str(folder)) for folder in expected]
    start_log.assert_called_once_with(str(tmp_path))
    set_setting.assert_called_once_with("PASSKEY", "test-key")


def test_main_cancellation_does_not_start_a_run():
    with (
        patch("main.choose_directory_with_history", return_value=(None, False)),
        patch("main.start_log_file") as start_log,
        patch("main.run_folder") as run_folder,
    ):
        assert main.main() == 0

    start_log.assert_not_called()
    run_folder.assert_not_called()


@pytest.mark.parametrize("error", [ValueError("Invalid levels"), OSError("Access denied")])
def test_batch_stops_and_reports_a_job_error(error):
    with (
        patch("main.choose_directory_with_history", return_value=(r"C:\jobs", True)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file"),
        patch("main.get_output_folders", return_value=[r"C:\jobs\first", r"C:\jobs\second"]),
        patch("main.open", mock_open(read_data="test-key"), create=True),
        patch("main.psr.factory.set_setting"),
        patch("main.run_folder", side_effect=error) as run_folder,
        patch("main.ctypes.windll.user32.MessageBoxW") as message_box,
    ):
        assert main.main() == 1

    run_folder.assert_called_once_with(r"C:\jobs\first")
    message_box.assert_called_once_with(0, str(error), "Error", 0x10)


def test_run_folder_processes_each_jobs_own_commands():
    folders = [r"C:\jobs\first", r"C:\jobs\second"]
    cases = [MagicMock(), MagicMock()]
    for case in cases:
        case.get_cases.return_value = []

    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.sc.PSRCloudCommandsList", return_value=[]) as cloud_commands,
        patch("main.sio.PSRIOCasesList", side_effect=cases) as psrio_cases,
        patch("main.psr.cloud.Client") as cloud_client,
    ):
        for folder in folders:
            main.run_folder(folder)

    assert cloud_commands.call_args_list == [call(folder) for folder in folders]
    assert psrio_cases.call_args_list == [call(folder) for folder in folders]
    for case in cases:
        case.run_psrio_commands.assert_called_once_with()
    cloud_client.assert_not_called()
