"""List SDDP cases that finished successfully on PSR Cloud in the last N days.

Usage:
    python psrcloud_list_cases.py [-d DAYS] [-o OUTPUT] [-w | -wo]

By default only cases that finished successfully are listed; ``-w`` also
includes cases that finished with warnings, and ``-wo`` lists only those.
Writes a CSV with the header ``case_id,case_name,execution_date``.
"""

import argparse
import csv
import sys
from datetime import datetime, timedelta

import psr.cloud
from psr.cloud.status import ExecutionStatus

DEFAULT_OUTPUT = "psrcloud_cases.csv"
DATE_FORMAT = "%Y-%m-%d %H:%M"


def positive_int(value: str) -> int:
    days = int(value)
    if days < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return days


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="List SDDP cases that finished successfully on PSR Cloud."
    )
    parser.add_argument(
        "-d", "--days", type=positive_int, default=1,
        help="look back this many days (1 = last 24 hours, 2 = last 48 hours, ...)",
    )
    parser.add_argument(
        "-o", "--output", default=DEFAULT_OUTPUT,
        help=f"output CSV file (default: {DEFAULT_OUTPUT})",
    )
    warnings = parser.add_mutually_exclusive_group()
    warnings.add_argument(
        "-w", "--warnings", action="store_true",
        help="also include cases that finished with warnings",
    )
    warnings.add_argument(
        "-wo", "--warnings-only", action="store_true",
        help="list only cases that finished with warnings",
    )
    return parser.parse_args(argv)


def selected_statuses(warnings: bool = False, warnings_only: bool = False) -> set:
    if warnings_only:
        return {ExecutionStatus.WARNING}
    if warnings:
        return {ExecutionStatus.SUCCESS, ExecutionStatus.WARNING}
    return {ExecutionStatus.SUCCESS}


def list_successful_sddp_cases(
    client, days: int, now: datetime | None = None,
    statuses: set = frozenset({ExecutionStatus.SUCCESS}),
) -> list:
    since = (now or datetime.now()) - timedelta(days=days)
    cases = [
        case
        for case in client.get_all_cases_since(since)
        if (case.program or "").upper() == "SDDP"
        and case.last_status in statuses
        # Execution dates have minute precision.
        and case.execution_date is not None
        and case.execution_date >= since.replace(second=0, microsecond=0)
    ]
    return sorted(cases, key=lambda case: case.execution_date, reverse=True)


def write_cases_csv(cases: list, path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["case_id", "case_name", "execution_date"])
        for case in cases:
            writer.writerow([case.id, case.name, case.execution_date.strftime(DATE_FORMAT)])


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        cases = list_successful_sddp_cases(
            psr.cloud.Client(), args.days,
            statuses=selected_statuses(args.warnings, args.warnings_only),
        )
        write_cases_csv(cases, args.output)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    print(f"{len(cases)} case(s) written to {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
