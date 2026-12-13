import os

import pytest
from unittest.mock import MagicMock, patch

from PSRTools.PSRCloudCase import PSRCloudCase, PSRCloudCommand


def make_case(client, status="ExecutionStatus.SUCCESS"):
    client.get_status.return_value = (status, "Status message")
    command = PSRCloudCommand(
        "Download", "18.0.11", "TRUE", "2:1", "64",
        r"C:\SHORT~1\2032", r"C:\SDDP\Policy\study\2032", None, 232276, "cmgbus;gtcmgb", "",
    )
    return PSRCloudCase(client, command)


def test_download_skips_case_without_remote_results():
    client = MagicMock()
    client.list_download_files.return_value = []

    with patch("PSRTools.PSRCloudCase.my_print") as log:
        make_case(client).download_files()

    client.download_results.assert_not_called()
    assert log.call_args.args[0].startswith("Policy_study_2032(232276): PSR Cloud has no result files")


def test_download_reports_requested_files_missing_on_cloud():
    client = MagicMock()
    client.list_download_files.return_value = [
        {"name": name} for name in ("CMGBUS.HDR", "cmgbus.bin", "gerter.hdr")
    ]

    with patch("PSRTools.PSRCloudCase.my_print") as log:
        make_case(client).download_files()

    client.download_results.assert_called_once_with(
        232276,
        r"C:\SHORT~1\2032",
        ["cmgbus.hdr", "cmgbus.bin", "gtcmgb.hdr", "gtcmgb.bin"],
        [],
    )
    log.assert_called_once_with(
        "Policy_study_2032(232276): requested files not available on PSR Cloud: gtcmgb.hdr, gtcmgb.bin"
    )


def test_download_proceeds_when_remote_listing_fails():
    client = MagicMock()
    client.list_download_files.side_effect = ConnectionError("timeout")

    with patch("PSRTools.PSRCloudCase.my_print"):
        make_case(client).download_files()

    client.download_results.assert_called_once()


def test_download_reports_unfinished_case():
    client = MagicMock()

    with patch("PSRTools.PSRCloudCase.my_print") as log:
        make_case(client, status="ExecutionStatus.RUNNING").download_files()

    client.list_download_files.assert_not_called()
    client.download_results.assert_not_called()
    log.assert_called_once_with("Policy_study_2032(232276): download skipped, status: Status message")


def test_casename_uses_last_three_folder_names():
    command = PSRCloudCommand(
        "Download", "18.0.11", "TRUE", "2:1", "64",
        r"C:\SHORT~1\2032", r"C:\SDDP\Policy\study\2032" + "\\", None, 1, "", "",
    )

    assert command.casename == "Policy_study_2032"


def run_command_from_file(tmp_path, content: bytes):
    from PSRTools.PSRCloudCase import PSRCloudCommandsList

    (tmp_path / "psrcloud_commands.csv").write_bytes(content)
    with patch("PSRTools.PSRCloudCase.convert_to_short_path", side_effect=lambda path: path):
        command = PSRCloudCommandsList(str(tmp_path))[1]
    os.makedirs(command.pathname)
    client = MagicMock()
    client.run_case.return_value = 987654
    client.get_status.return_value = ("ExecutionStatus.SUCCESS", "Done")

    with (
        patch("PSRTools.PSRCloudCase.psr.cloud.status.FINISHED_STATUS", ["ExecutionStatus.SUCCESS"]),
        patch("PSRTools.PSRCloudCase.my_print"),
    ):
        PSRCloudCase(client, command).run_study()
    return command


@pytest.mark.parametrize(
    "encoding, bom, newline",
    [("utf-8", b"\xef\xbb\xbf", "\r\n"), ("latin-1", b"", "\n")],
)
def test_run_saves_case_id_only_in_its_row(tmp_path, encoding, bom, newline):
    first = str(tmp_path / "Planificaci\u00f3n" / "2029")
    second = str(tmp_path / "Planificaci\u00f3n" / "2030")
    rows = [
        "command,version,optimized,memory,processes,path,parent,id,files,extensions",
        f"Download,18.0.11,TRUE,,,{first},,111,cmgbus,",
        f"Run, 18.0.11 ,FALSE,4,256,{second},42, ,gerter;cmgbus,dat",
    ]
    content = bom + (newline.join(rows) + newline).encode(encoding)

    command = run_command_from_file(tmp_path, content)

    rows[2] = f"Run, 18.0.11 ,FALSE,4,256,{second},42,987654,gerter;cmgbus,dat"
    expected = bom + (newline.join(rows) + newline).encode(encoding)
    assert command.id == 987654
    assert (tmp_path / "psrcloud_commands.csv").read_bytes() == expected
    assert not (tmp_path / "psrcloud_commands.csv.tmp").exists()


def test_run_continues_when_case_id_cannot_be_saved(tmp_path):
    study = str(tmp_path / "2030")
    content = f"header\nDownload,18.0.11,TRUE,,,{tmp_path / '2029'},,,cmgbus,\nRun,18.0.11,TRUE,,,{study},,,cmgbus,\n"

    with patch("PSRTools.PSRCloudCase.os.replace", side_effect=PermissionError("file in use")):
        command = run_command_from_file(tmp_path, content.encode())

    assert command.id == 987654
    assert (tmp_path / "psrcloud_commands.csv").read_text() == content
    assert not (tmp_path / "psrcloud_commands.csv.tmp").exists()
