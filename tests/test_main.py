from unittest.mock import MagicMock, call, mock_open, patch
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from types import SimpleNamespace

import pytest

import main
from utils import FolderJob


@pytest.fixture(autouse=True)
def no_seed_expansion():
    with (
        patch("main.expand_single_case", return_value=None),
        patch("main.expand_psrio_rows", return_value=False),
    ):
        yield


@pytest.mark.parametrize("include_subfolders", [False, True])
def test_main_runs_selected_jobs_with_one_log(tmp_path, include_subfolders):
    children = [tmp_path / "first", tmp_path / "second"]
    (tmp_path / "psrcloud_commands.csv").write_text(
        "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\n"
        r"Download,18,TRUE,,,C:\models\first\2029,,123,cmgbus," "\n", encoding="utf-8"
    )
    (tmp_path / "psrio_commands.csv").write_text(
        "command,pathname,levels,spawn,file,agents\n"
        r"csv,C:\models\seed\2029,X,,cmgbus," "\n", encoding="utf-8"
    )
    (tmp_path / "folders.csv").write_text(
        "Folder,Cloud,IO,n_years\nfirst,1,0,3\nsecond,0,1,\n", encoding="utf-8"
    )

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
    expected_calls = [
        call(str(children[0]), run_cloud=True, run_io=False, n_years=3),
        call(str(children[1]), run_cloud=False, run_io=True, n_years=7),
    ] if include_subfolders else [call(str(tmp_path), n_years=1)]
    run_folder.assert_has_calls(expected_calls, any_order=True)
    if include_subfolders:
        assert (children[0] / "psrcloud_commands.csv").read_bytes() == (tmp_path / "psrcloud_commands.csv").read_bytes()
        assert r"C:\models\second\2029" in (children[1] / "psrio_commands.csv").read_text()
        assert not (children[0] / "psrio_commands.csv").exists()
        assert not (children[1] / "psrcloud_commands.csv").exists()
    else:
        assert not any(folder.exists() for folder in children)
    start_log.assert_called_once_with(str(tmp_path))
    set_setting.assert_called_once_with("PASSKEY", "test-key")


def test_single_folder_mode_disables_cloning(tmp_path):
    with (
        patch("main.choose_directory_with_history", return_value=(str(tmp_path), False)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file"),
        patch("main.open", mock_open(read_data="test-key"), create=True),
        patch("main.psr.factory.set_setting"),
        patch("main.run_folder") as run_folder,
    ):
        assert main.main() == 0

    run_folder.assert_called_once_with(str(tmp_path), n_years=1)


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

    def process(folder, **kwargs):
        if folder == r"C:\jobs\first":
            raise error
        completed.append(folder)

    with (
        patch("main.choose_directory_with_history", return_value=(r"C:\jobs", True)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file"),
        patch("main.prepare_batch_folders", return_value=[
            FolderJob(r"C:\jobs\first"), FolderJob(r"C:\jobs\second")
        ]),
        patch("main.open", mock_open(read_data="test-key"), create=True),
        patch("main.psr.factory.set_setting"),
        patch("main.run_folder", side_effect=process) as run_folder,
        patch("main.ctypes.windll.user32.MessageBoxW") as message_box,
    ):
        assert main.main() == 1

    assert run_folder.call_count == 2
    assert completed == [r"C:\jobs\second"]
    message_box.assert_called_once_with(0, rf"C:\jobs\first: {error}", "Error", main.ERROR_MESSAGE_BOX_STYLE)


def test_batch_runs_all_folders_concurrently():
    folders = [r"C:\jobs\Alpha", r"C:\jobs\Beta", r"C:\jobs\Gamma"]
    barrier = Barrier(len(folders))

    with (
        patch("main.choose_directory_with_history", return_value=(r"C:\jobs", True)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file"),
        patch("main.prepare_batch_folders", return_value=[FolderJob(folder) for folder in folders]),
        patch("main.open", mock_open(read_data="test-key"), create=True),
        patch("main.psr.factory.set_setting"),
        patch("main.run_folder", side_effect=lambda folder, **kwargs: barrier.wait(timeout=10)) as run_folder,
    ):
        assert main.main() == 0

    run_folder.assert_has_calls([
        call(folder, run_cloud=True, run_io=True, n_years=7) for folder in folders
    ], any_order=True)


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
    assert psrio_cases.call_args_list == [call(folder, 6) for folder in folders]
    for case in cases:
        case.run_psrio_commands.assert_called_once_with()
    cloud_client.assert_not_called()


def test_run_folder_uses_n_years_for_every_clone_expansion():
    case = MagicMock()
    case.get_cases.return_value = []
    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.sc.PSRCloudCommandsList", return_value=[]),
        patch("main.sio.PSRIOCasesList", return_value=case) as psrio_cases,
        patch("main.expand_single_case", return_value=None) as expand_cloud,
        patch("main.expand_psrio_rows", return_value=False) as expand_io,
    ):
        main.run_folder(r"C:\job", n_years=3)

    expand_cloud.assert_called_once_with(r"C:\job", 2)
    expand_io.assert_called_once_with(r"C:\job", 2)
    psrio_cases.assert_called_once_with(r"C:\job", 2)


def test_parallel_folders_wait_for_their_own_cloud_commands_before_io():
    folders = [r"C:\jobs\first", r"C:\jobs\second"]
    commands = {
        folder: [
            SimpleNamespace(
                command="Download", started=Event(), release=Event(), id=i + 1,
                original_path=folder, output_files="cmgbus", extensions="", casename=folder,
            )
            for i in range(2)
        ]
        for folder in folders
    }

    def download(client, command):
        command.started.set()
        command.release.wait()

    case = MagicMock()
    case.get_cases.return_value = []
    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.sc.PSRCloudCommandsList", side_effect=lambda folder: commands[folder]),
        patch("main.download", side_effect=download),
        patch("main.psr.cloud.Client"),
        patch("main.sio.PSRIOCasesList", return_value=case) as psrio_cases,
        ThreadPoolExecutor(max_workers=2) as executor,
    ):
        jobs = [executor.submit(main.run_folder, folder) for folder in folders]
        try:
            for folder_commands in commands.values():
                for command in folder_commands:
                    assert command.started.wait(timeout=10)
            psrio_cases.assert_not_called()

            commands[folders[0]][0].release.set()
            commands[folders[1]][0].release.set()
            assert not jobs[0].done()
            assert not jobs[1].done()
            psrio_cases.assert_not_called()

            commands[folders[0]][1].release.set()
            jobs[0].result(timeout=10)
            psrio_cases.assert_called_once_with(folders[0], 6)
            assert not jobs[1].done()

            commands[folders[1]][1].release.set()
            jobs[1].result(timeout=10)
            assert psrio_cases.call_args_list == [call(folder, 6) for folder in folders]
        finally:
            for folder_commands in commands.values():
                for command in folder_commands:
                    command.release.set()


@pytest.mark.parametrize("run_cloud,run_io", [(True, False), (False, True), (False, False)])
def test_run_folder_skips_disabled_phases(run_cloud, run_io):
    case = MagicMock()
    case.get_cases.return_value = []
    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.sc.PSRCloudCommandsList", return_value=[]) as cloud_commands,
        patch("main.sio.PSRIOCasesList", return_value=case) as psrio_cases,
        patch("main.psr.cloud.Client") as client,
        patch("main.os.remove") as remove,
    ):
        main.run_folder(r"C:\job", run_cloud=run_cloud, run_io=run_io)

    assert cloud_commands.call_count == int(run_cloud)
    assert psrio_cases.call_count == int(run_io)
    assert case.run_psrio_commands.call_count == int(run_io)
    client.assert_not_called()
    remove.assert_not_called()


def test_cloud_only_batch_does_not_initialize_factory():
    with (
        patch("main.choose_directory_with_history", return_value=(r"C:\jobs", True)),
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.start_log_file"),
        patch("main.prepare_batch_folders", return_value=[FolderJob(r"C:\jobs\cloud", True, False)]),
        patch("main.open") as open_file,
        patch("main.psr.factory.set_setting") as set_setting,
        patch("main.run_folder") as run_folder,
    ):
        assert main.main() == 0

    open_file.assert_not_called()
    set_setting.assert_not_called()
    run_folder.assert_called_once_with(r"C:\jobs\cloud", run_cloud=True, run_io=False, n_years=7)


def test_tbl_only_cloud_commands_write_to_databricks_without_cloud_client(tmp_path):
    study_path = str(tmp_path / "missing" / "2029")
    (tmp_path / "psrcloud_commands.csv").write_text(
        "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\n"
        f"Tbl,18.0.11,TRUE,,,{study_path},,123,demxba;cmgbus,\n"
        f"Tbl,18.0.11,TRUE,,,{study_path},,123,demxba,\n"
        f"NDownload,18.0.11,TRUE,,,{study_path},,999,gerter,\n",
        encoding="utf-8",
    )
    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.psr.cloud.Client") as cloud_client,
        patch("PSRTools.DatabricksTable.DatabricksTableWriter") as writer,
    ):
        main.run_folder(str(tmp_path), run_cloud=True, run_io=False)

    cloud_client.assert_not_called()
    writer.return_value.write.assert_called_once_with([
        (123, "demxba", study_path),
        (123, "cmgbus", study_path),
    ])


def test_run_and_tbl_combination_runs_first_then_exports_new_case_id(tmp_path):
    study_path = str(tmp_path / "2029")
    (tmp_path / "psrcloud_commands.csv").write_text(
        "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\n"
        f"Run;Download;Tbl,18.0.11,TRUE,,,{study_path},,,demxba,\n",
        encoding="utf-8",
    )

    def fake_run_then_download(client, cmd):
        cmd.id = 456

    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("main.psr.cloud.Client") as cloud_client,
        patch("main.run_then_download", side_effect=fake_run_then_download) as run_dl,
        patch("PSRTools.DatabricksTable.DatabricksTableWriter") as writer,
    ):
        main.run_folder(str(tmp_path), run_cloud=True, run_io=False)

    cloud_client.assert_called_once_with()
    run_dl.assert_called_once()
    writer.return_value.write.assert_called_once_with([
        (456, "demxba", study_path),
    ])


def test_run_tbl_waits_for_cloud_completion_before_exporting(tmp_path):
    study_path = str(tmp_path / "2029")
    commands_file = tmp_path / "psrcloud_commands.csv"
    commands_file.write_text(
        "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\n"
        f"Run;Tbl,18.0.11,TRUE,,,{study_path},,123,gerter;gerhid,\n",
        encoding="utf-8",
    )
    polling, finish = Event(), Event()

    def wait_for_completion(seconds):
        assert seconds == 60
        polling.set()
        if not finish.wait(timeout=10):
            raise TimeoutError("Cloud completion was not released")

    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRCloudCase.convert_to_short_path", side_effect=lambda path: path),
        patch("main.psr.cloud.Client") as cloud_client,
        patch("PSRTools.PSRCloudCase.psr.cloud.Case"),
        patch("PSRTools.PSRCloudCase.psr.cloud.status.FINISHED_STATUS", ["ExecutionStatus.SUCCESS"]),
        patch("PSRTools.PSRCloudCase.time.sleep", side_effect=wait_for_completion),
        patch("PSRTools.DatabricksTable.DatabricksTableWriter") as writer,
        ThreadPoolExecutor(max_workers=1) as executor,
    ):
        client = cloud_client.return_value
        client.run_case.return_value = 456
        client.get_status.side_effect = [
            ("ExecutionStatus.RUNNING", "Running"),
            ("ExecutionStatus.SUCCESS", "Done"),
        ]
        job = executor.submit(main.run_folder, str(tmp_path), run_io=False)
        try:
            assert polling.wait(timeout=10)
            assert not job.done()
            writer.assert_not_called()
            assert ",456,gerter;gerhid," in commands_file.read_text(encoding="utf-8")
        finally:
            finish.set()
        job.result(timeout=10)

    client.run_case.assert_called_once()
    assert client.get_status.call_args_list == [call(456), call(456, quiet=True)]
    client.download_results.assert_not_called()
    writer.return_value.write.assert_called_once_with([
        (456, "gerter", study_path),
        (456, "gerhid", study_path),
    ])


def test_duplicate_download_rows_run_once(tmp_path):
    row = f"nRun;Download,18.0.12,TRUE,,,{tmp_path / 'BLOCK'},,233257,gerter;cmgbus,\n"
    (tmp_path / "psrcloud_commands.csv").write_text(
        "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\n"
        + row + row.replace("gerter;cmgbus", "cmgbus;gerter"),
        encoding="utf-8",
    )
    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRCloudCase.convert_to_short_path", side_effect=lambda path: path),
        patch("main.psr.cloud.Client"),
        patch("main.download") as download,
    ):
        main.run_folder(str(tmp_path), run_io=False)
    download.assert_called_once()


def test_cloud_thread_failure_is_reported_and_stops_before_io(tmp_path):
    (tmp_path / "psrcloud_commands.csv").write_text(
        "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\n"
        f"Download,18.0.12,TRUE,,,{tmp_path / 'BLOCK'},,233257,gerter,\n",
        encoding="utf-8",
    )
    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRCloudCase.convert_to_short_path", side_effect=lambda path: path),
        patch("main.psr.cloud.Client"),
        patch("main.download", side_effect=OSError("file in use")),
        patch("main.sio.PSRIOCasesList") as io_cases,
        pytest.raises(OSError, match=r"233257\): OSError: file in use"),
    ):
        main.run_folder(str(tmp_path))
    io_cases.assert_not_called()


def test_tbl_without_valid_id_raises(tmp_path):
    study_path = str(tmp_path / "2029")
    (tmp_path / "psrcloud_commands.csv").write_text(
        "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\n"
        f"Tbl,18.0.11,TRUE,,,{study_path},,,demxba,\n",
        encoding="utf-8",
    )
    with (
        patch("main.convert_to_short_path", side_effect=lambda path: path),
        pytest.raises(ValueError, match="positive integer id"),
    ):
        main.run_folder(str(tmp_path), run_cloud=True, run_io=False)
