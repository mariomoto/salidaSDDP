import csv
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from psr.cloud.status import ExecutionStatus

from psrcloud_list_cases import (
    list_successful_sddp_cases, parse_args, selected_statuses, write_cases_csv,
)

NOW = datetime(2026, 12, 13, 12, 30, 45)


def make_case(case_id, date, program="SDDP", status=ExecutionStatus.SUCCESS):
    return SimpleNamespace(
        id=case_id, name=f"case{case_id}", program=program,
        last_status=status, execution_date=date,
    )


def test_lists_only_successful_sddp_cases_in_window_newest_first():
    client = MagicMock()
    client.get_all_cases_since.return_value = [
        make_case(1, datetime(2026, 12, 12, 13, 0)),
        make_case(2, datetime(2026, 12, 13, 10, 0)),
        make_case(3, datetime(2026, 12, 13, 11, 0), program="OPTGEN"),
        make_case(4, datetime(2026, 12, 13, 11, 0), status=ExecutionStatus.ERROR),
        make_case(5, datetime(2026, 12, 13, 11, 0), status=ExecutionStatus.RUNNING),
        make_case(6, datetime(2026, 12, 12, 12, 0)),
        make_case(7, datetime(2026, 12, 12, 12, 30)),
    ]

    cases = list_successful_sddp_cases(client, 1, now=NOW)

    client.get_all_cases_since.assert_called_once_with(datetime(2026, 12, 12, 12, 30, 45))
    assert [case.id for case in cases] == [2, 1, 7]


def test_days_option_widens_window():
    client = MagicMock()
    client.get_all_cases_since.return_value = [make_case(1, datetime(2026, 12, 11, 13, 0))]

    assert list_successful_sddp_cases(client, 1, now=NOW) == []
    assert [case.id for case in list_successful_sddp_cases(client, 2, now=NOW)] == [1]
    assert parse_args(["-d", "2"]).days == 2
    assert parse_args([]).days == 1


@pytest.mark.parametrize("argv, expected", [
    ([], [1]),
    (["-w"], [2, 1]),
    (["-wo"], [2]),
])
def test_warning_options_select_statuses(argv, expected):
    client = MagicMock()
    client.get_all_cases_since.return_value = [
        make_case(1, datetime(2026, 12, 13, 9, 0)),
        make_case(2, datetime(2026, 12, 13, 10, 0), status=ExecutionStatus.WARNING),
        make_case(3, datetime(2026, 12, 13, 11, 0), status=ExecutionStatus.ERROR),
    ]
    args = parse_args(argv)

    cases = list_successful_sddp_cases(
        client, 1, now=NOW, statuses=selected_statuses(args.warnings, args.warnings_only)
    )

    assert [case.id for case in cases] == expected


def test_warning_options_are_mutually_exclusive():
    with pytest.raises(SystemExit):
        parse_args(["-w", "-wo"])


@pytest.mark.parametrize("value", ["0", "-1", "x"])
def test_rejects_invalid_days(value):
    with pytest.raises(SystemExit):
        parse_args(["-d", value])


def test_writes_csv_with_header(tmp_path):
    path = tmp_path / "cases.csv"

    write_cases_csv([make_case(42, datetime(2026, 12, 13, 9, 5))], str(path))

    with open(path, newline="", encoding="utf-8") as f:
        assert list(csv.reader(f)) == [
            ["case_id", "case_name", "execution_date"],
            ["42", "case42", "2026-12-13 09:05"],
        ]
