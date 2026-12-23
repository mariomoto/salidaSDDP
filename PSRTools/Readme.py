import datetime
import math
import os
from dataclasses import dataclass, field

from PSRTools.Parameters import DICT_PSRFILE_PSRIOOBJECT, HOUR_BLOCKS, LIST_PSRIOOBJECT

README_FILENAME = "README.txt"

CODE_LABELS = {
    **dict.fromkeys(LIST_PSRIOOBJECT, "gen"),
    "Bus": "bus",
    "Circuit": "circuit",
    "System": "system",
}

UNIT_LADDERS = [("$", "k$", "M$"), ("kWh", "MWh", "GWh", "TWh"), ("kW", "MW", "GW")]

METADATA_FILES = {
    "gen_bus.csv": "generator-to-bus mapping (genName, genCode, busName, busCode, tech)",
    "busbar.csv": "bus list (busName, busCode, latitude, longitude)",
    "study.csv": "study metadata (InitialYear, NumberStages, NumberSimulations)",
}

# Plain-language summary of each report type, keyed by its file name prefix.
REPORT_DESCRIPTIONS = {
    "EnergyOutputs": "Energy produced by each power plant.",
    "Sales": "Revenues from each power plant's energy production sold on the spot market.",
    "coster": "Generation costs of each thermal power plant.",
    "cmgbus": "Average spot energy price (marginal cost) at each bus.",
    "dmcmgb": "Monetary value of energy consumed at each bus, in kUSD, calculated as the product of the spot price and energy consumption.",
    "Spillages": "Spilled hydro energy by system and curtailed energy by renewable power plant.",
}

# Output units that override the source file header, keyed by PSR file name.
REPORT_UNITS = {"dmcmgb": "k$"}


@dataclass
class Report:
    """A saved report file: the PSRIO commands whose data it holds and its final layout."""

    commands: list = field(default_factory=list)
    index: list[str] = field(default_factory=list)
    columns: list[str] = field(default_factory=list)


def scaled_unit(unit: str, factor: float) -> str:
    """Unit of source values divided by factor, e.g. ("MWh", 1000) -> "GWh"."""
    unit = unit or "unknown"
    if factor == 1:
        return unit
    steps = round(math.log10(factor) / 3)
    for ladder in UNIT_LADDERS:
        if unit in ladder and math.isclose(factor, 1000.0**steps):
            position = ladder.index(unit) + steps
            if 0 <= position < len(ladder):
                return ladder[position]
    if factor > 1:
        return f"{unit} (values divided by {factor:g})"
    return f"{unit} (values multiplied by {1 / factor:g})"


def describe_levels(levels: str, operation: str, hourly: bool) -> list[str]:
    verb = "averaged" if operation == "mean" else "summed"
    blocks = ", ".join(
        f"{name} ({min(hours):02d}-{max(hours):02d} h)" for name, hours in HOUR_BLOCKS.items()
    )
    descriptions = {
        "Y": f"years and study folders {verb} (year = 1)",
        "M": f"months {verb} (month = 1)",
        "D": f"days {verb} (day = 1)" if hourly else "",
        "H": f"hours {verb} (hour = 1)" if hourly and "B" not in levels else "",
        "B": f"hours {verb} into daily blocks {blocks}" if hourly else f"blocks {verb} (block = 1)",
        "S": "scenarios averaged (no scenario column)",
        "X": "no aggregation",
    }
    return [f"{token}  {descriptions[token]}" for token in dict.fromkeys(levels) if descriptions[token]]


def _field(label: str, values: list[str]) -> list[str]:
    return [f"{label if i == 0 else '':<10}{value}" for i, value in enumerate(values)]


def describe_report(report: Report) -> list[str]:
    first = report.commands[0]
    files = list(dict.fromkeys(command.file for command in report.commands))
    object_types = list(dict.fromkeys(DICT_PSRFILE_PSRIOOBJECT[file].object_type for file in files))

    units: dict[str, list[str]] = {}
    names: dict[str, list[str]] = {}
    for command in report.commands:
        unit = REPORT_UNITS.get(command.file) or scaled_unit(command.units, command.factor)
        unit_files = units.setdefault(unit, [])
        if command.file not in unit_files:
            unit_files.append(command.file)
        for code, name in command.agent_names.items():
            code_names = names.setdefault(str(code), [])
            if name not in code_names:
                code_names.append(name)
    if len(units) == 1:
        units_text = list(units)
    else:
        units_text = [f"{unit} ({', '.join(unit_files)})" for unit, unit_files in units.items()]

    hourly = "day" in report.index
    operation = DICT_PSRFILE_PSRIOOBJECT[first.file].operation
    contents = REPORT_DESCRIPTIONS.get(DICT_PSRFILE_PSRIOOBJECT[first.file].object_filename)
    lines = [
        *(_field("Contents:", [contents]) if contents else []),
        *_field("Units:", units_text),
        *_field("Source:", [f"{', '.join(files)} ({', '.join(object_types)})"]),
        *_field("Studies:", list(dict.fromkeys(command.original_path for command in report.commands))),
        *_field("Index:", [", ".join(report.index)]),
        *_field("Levels:", [first.levels, *describe_levels(first.levels, operation, hourly)]),
        "",
    ]

    labels = {CODE_LABELS.get(object_type, "agent") for object_type in object_types}
    label = next(iter(labels)) if len(labels) == 1 else "agent"
    code_header = f"{label}Code"
    width = max([len(code_header), *map(len, report.columns)])
    lines.append(f"  {code_header:<{width}}  {label}Name")
    for code in report.columns:
        lines.append(f"  {code:<{width}}  {' / '.join(names.get(code, ['?']))}")
    return lines


def write_readme(output_path: str, reports: dict[str, Report]) -> str:
    """Write README.txt describing every report file, its units and the name of each code."""
    lines = [
        "salidaSDDP results",
        "==================",
        f"Generated {datetime.datetime.now():%Y-%m-%d %H:%M}.",
        "",
        "Each report file has one row per combination of its index columns and one",
        "column per agent, named by the agent's code. The table under each file gives",
        "the name of every code it contains.",
        "",
        "Index columns (1 when aggregated, see Levels):",
        "  year      calendar year",
        "  month     month of the year",
        "  day       day of the month (hourly results only)",
        "  hour      hour of the day, 0-23 (hourly results only)",
        "  block     load block, or M/D/N when hours are grouped into daily blocks",
        "  scenario  simulation scenario",
    ]
    other_files = [
        f"  {filename:<13}{description}"
        for filename, description in METADATA_FILES.items()
        if os.path.isfile(os.path.join(output_path, filename))
    ]
    if other_files:
        lines += ["", "Other files:", *other_files]

    # Formats of the same report usually hold identical data: describe them once.
    sections: dict[tuple[str, ...], list[str]] = {}
    for filename, report in sorted(reports.items()):
        sections.setdefault(tuple(describe_report(report)), []).append(filename)
    for body, filenames in sections.items():
        title = ", ".join(filenames)
        lines += ["", "", title, "-" * len(title), *body]

    readme_path = os.path.join(output_path, README_FILENAME)
    with open(readme_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return readme_path
