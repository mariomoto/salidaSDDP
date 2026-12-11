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
