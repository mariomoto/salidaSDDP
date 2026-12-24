from typing import NamedTuple

    
class PsrioObjectInfo(NamedTuple):
    object_type: str
    object_filename: str
    operation: str
    factor: float
    
DICT_PSRFILE_PSRIOOBJECT = {
    "cmgbus": PsrioObjectInfo("Bus", "cmgbus", "mean", 1),
    "gerbat": PsrioObjectInfo("Battery", "EnergyOutputs", "sum", 1000),
    "gergnd": PsrioObjectInfo("RenewablePlant", "EnergyOutputs", "sum", 1),
    "gerhid": PsrioObjectInfo("HydroPlant", "EnergyOutputs", "sum", 1),
    "gerter": PsrioObjectInfo("ThermalPlant", "EnergyOutputs", "sum", 1),
    "gbcmgb": PsrioObjectInfo("Battery", "Sales", "sum", 1),
    "ggcmgb": PsrioObjectInfo("RenewablePlant", "Sales", "sum", 1),
    "ghcmgb": PsrioObjectInfo("HydroPlant", "Sales", "sum", 1),
    "gtcmgb": PsrioObjectInfo("ThermalPlant", "Sales", "sum", 1),
    "ingtci": PsrioObjectInfo("Circuit", "ingtci", "sum", 1),
    "demxba": PsrioObjectInfo("Bus", "demxba", "sum", 0.001),
    "tarimn": PsrioObjectInfo("Bus", "tarimn", "sum", 0.001),
    "dmcmgb": PsrioObjectInfo("Bus", "dmcmgb", "sum", 0.001),
    "demand": PsrioObjectInfo("System", "demand", "sum", 1),
    "enever": PsrioObjectInfo("System", "Spillages", "sum", 1),
    "vergnd": PsrioObjectInfo("RenewablePlant", "Spillages", "sum", 1),
    "coster": PsrioObjectInfo("ThermalPlant", "coster", "sum", 1),
    "cosarr": PsrioObjectInfo("ThermalPlant", "cosarr", "sum", 1),
    "trstup": PsrioObjectInfo("ThermalPlant", "trstup", "mean", 1),
    "cotfin": PsrioObjectInfo("HydroPlant", "cotfin", "mean", 1),
    "volfin": PsrioObjectInfo("HydroPlant", "volfin", "mean", 1),
    "qturbi": PsrioObjectInfo("HydroPlant", "qturbi", "mean", 1),
    "qverti": PsrioObjectInfo("HydroPlant", "qverti", "mean", 1)
}

VALID_LEVELS = set("YMDHBSX")

LIST_PSRIOOBJECT = [
    "Battery",
    "HydroPlant",
    "RenewablePlant",
    "ThermalPlant",
]

PSRIO_COMMANDS = ["parquet", "csv"]

PSRCLOUD_COMMANDS = ["Run", "Download", "Tbl"]

HOUR_BLOCKS = {
    "M": set(range(0, 8)),
    "D": set(range(8, 18)),
    "N": set(range(18, 24)),
}

HOUR_TO_BLOCK = {
    hour: block
    for block, block_hours in HOUR_BLOCKS.items()
    for hour in block_hours
}


def parse_formats(command: str) -> list[str]:
    """Valid, de-duplicated output formats from a ';'-separated command (e.g. 'csv;parquet')."""
    return list(dict.fromkeys(
        fmt for fmt in (c.strip().lower() for c in command.split(";")) if fmt in PSRIO_COMMANDS
    ))


def parse_cloud_commands(command: str) -> list[str]:
    """Valid, de-duplicated PSR Cloud actions from a ';'-separated command (e.g. 'Run;Download;Tbl')."""
    return list(dict.fromkeys(
        cmd for cmd in (c.strip() for c in command.split(";")) if cmd in PSRCLOUD_COMMANDS
    ))


ALLOWED_EXTENSIONS = {"dat", "hdr", "bin"}

PSRCLOUD_COMMANDS_REQUIRING_CLIENT = {"Run", "Download"}

ALLOWED_MEMORY_PER_PROCESS_RATIOS = {"2", "4", "8"}
ALLOWED_NUMBER_OF_PROCESSES = {"64", "128", "192", "256"}
