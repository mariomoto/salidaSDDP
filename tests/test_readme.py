import pytest
from types import SimpleNamespace

from PSRTools.Readme import REPORT_DESCRIPTIONS, Report, describe_levels, describe_report, scaled_unit


@pytest.mark.parametrize(
    "unit, factor, expected",
    [
        ("GWh", 1, "GWh"),
        ("MWh", 1000, "GWh"),
        ("GWh", 0.001, "MWh"),
        ("k$", 1000, "M$"),
        ("m3/s", 1000, "m3/s (values divided by 1000)"),
        ("", 0.001, "unknown (values multiplied by 1000)"),
    ],
)
def test_scaled_unit_reflects_applied_factor(unit, factor, expected):
    assert scaled_unit(unit, factor) == expected


def test_hourly_levels_describe_daily_blocks():
    assert describe_levels("MDHB", "sum", hourly=True) == [
        "M  months summed (month = 1)",
        "D  days summed (day = 1)",
        "B  hours summed into daily blocks M (00-07 h), D (08-17 h), N (18-23 h)",
    ]


@pytest.mark.parametrize(
    "file, report_type",
    [
        ("gtcmgb", "Sales"),
        ("dmcmgb", "dmcmgb"),
        ("enever", "Spillages"),
        ("vergnd", "Spillages"),
        ("demxba", None),
    ],
)
def test_contents_line_describes_known_report_types(file, report_type):
    command = SimpleNamespace(
        file=file, units="k$", factor=1, agent_names={1: "A"}, original_path=r"C:\study", levels="X"
    )

    lines = describe_report(Report([command], ["year"], ["1"]))

    contents = [line for line in lines if line.startswith("Contents:")]
    assert contents == ([f"Contents: {REPORT_DESCRIPTIONS[report_type]}"] if report_type else [])


def test_dmcmgb_description_states_kusd():
    assert REPORT_DESCRIPTIONS["dmcmgb"] == (
        "Monetary value of energy consumed at each bus, in kUSD, calculated as "
        "the product of the spot price and energy consumption."
    )


@pytest.mark.parametrize("factor", [1, 0.001, 1000])
def test_dmcmgb_units_are_thousands_of_dollars_regardless_of_header(factor):
    command = SimpleNamespace(
        file="dmcmgb", units="$", factor=factor, agent_names={1: "A"}, original_path=r"C:\study", levels="MDB"
    )

    lines = describe_report(Report([command], ["year", "month", "day", "block", "scenario"], ["1"]))

    assert "Units:    k$" in lines


def test_combined_spillages_uses_agent_code_label():
    enever = SimpleNamespace(
        file="enever", units="GWh", factor=1, agent_names={1: "SEN"}, original_path=r"C:\study", levels="MB"
    )
    vergnd = SimpleNamespace(
        file="vergnd", units="GWh", factor=1, agent_names={2001: "SOL.GUANCHOI"}, original_path=r"C:\study", levels="MB"
    )

    lines = describe_report(Report([enever, vergnd], ["year", "month", "block", "scenario"], ["1", "2001"]))

    assert f"Contents: {REPORT_DESCRIPTIONS['Spillages']}" in lines
    assert "Source:   enever, vergnd (System, RenewablePlant)" in lines
    assert "  agentCode  agentName" in lines
