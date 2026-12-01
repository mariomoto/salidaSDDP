from unittest.mock import MagicMock, call, mock_open, patch
from threading import Barrier

import pytest

import main


@pytest.mark.parametrize("include_subfolders", [False, True])
def test_main_runs_selected_jobs_with_one_log(tmp_path, include_subfolders):
    children = [tmp_path / "first", tmp_path / "second"]
    for folder in children:
        folder.mkdir()
        for filename in ("psrcloud_commands.csv", "psrio_commands.csv"):
            (folder / filename).touch()
    (tmp_path / "folders.txt").write_text("first\nsecond\n", encoding="utf-8")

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
    assert run_folder.call_count == len(expected)
    run_folder.assert_has_calls([call(str(folder)) for folder in expected], any_order=True)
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
def test_batch_reports_job_errors_after_other_folders_finish(error):
    completed = []

    def process(folder):
        if folder == r"C:\jobs\first":
            raise error
        completed.append(folder)

    with (
        patch("main.choose_directory_with_history", return_value=(r"C:\jobs", True)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file"),
        patch("main.get_output_folders", return_value=[r"C:\jobs\first", r"C:\jobs\second"]),
        patch("main.open", mock_open(read_data="test-key"), create=True),
        patch("main.psr.factory.set_setting"),
        patch("main.run_folder", side_effect=process) as run_folder,
        patch("main.ctypes.windll.user32.MessageBoxW") as message_box,
    ):
        assert main.main() == 1

    assert run_folder.call_count == 2
    assert completed == [r"C:\jobs\second"]
    message_box.assert_called_once_with(0, rf"C:\jobs\first: {error}", "Error", 0x10)


def test_batch_runs_all_folders_concurrently():
    folders = [r"C:\jobs\Alpha", r"C:\jobs\Beta", r"C:\jobs\Gamma"]
    barrier = Barrier(len(folders))

    with (
        patch("main.choose_directory_with_history", return_value=(r"C:\jobs", True)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file"),
        patch("main.get_output_folders", return_value=folders),
        patch("main.open", mock_open(read_data="test-key"), create=True),
        patch("main.psr.factory.set_setting"),
        patch("main.run_folder", side_effect=lambda folder: barrier.wait(timeout=10)) as run_folder,
    ):
        assert main.main() == 0

    run_folder.assert_has_calls([call(folder) for folder in folders], any_order=True)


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
