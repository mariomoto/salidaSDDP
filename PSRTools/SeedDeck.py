"""Expand a single-case study into the seed case plus yearly clones.

psrcloud_commands.csv: every clone is uploaded from the seed folder with only
ANO INICIAL changed in sddp.dat. Clone folders receive just their sddp.dat
(after all uploads) and the downloaded results.

psrio_commands.csv: local-output rows are copied once per clone year; the clone
folders and their result files must already exist. Cloud tbl rows are not cloned.
"""
import os
import re
import threading
from contextlib import contextmanager
from typing import Iterator, List

from utils import DEFAULT_N_YEARS, my_print, convert_to_short_path
from PSRTools.Parameters import parse_formats, parse_table_case_id
from PSRTools.PSRCloudCase import (
    COMMANDS_FILE_LOCK,
    COMMANDS_FILENAME,
    ID_COLUMN,
    PATH_COLUMN,
    PSRCloudCommand,
    read_commands_text,
    write_commands_text,
)

CLONE_COUNT = DEFAULT_N_YEARS - 1
SDDP_DAT = "sddp.dat"
EXPANDABLE_COMMANDS = ("Run", "RunDownload")
INITIAL_YEAR = re.compile(rb"^(ANO INICIAL[ \t]+)(\d+)", re.MULTILINE)
PSRIO_COMMANDS_FILENAME = "psrio_commands.csv"
PSRIO_PATH_COLUMN = 1
PSRIO_SPAWN_COLUMN = 3
PSRIO_FILE_COLUMN = 4
# Same spawn codes as PSRIOCase; unknown codes are ignored there too.
SPAWN_FILES = {"C": "cmgbus", "D": "demxba", "M": "dmcmgb", "T": "tarimn"}


def get_initial_year(data: bytes) -> int:
    matches = INITIAL_YEAR.findall(data)
    if len(matches) != 1:
        raise ValueError(f"{SDDP_DAT} must contain exactly one 'ANO INICIAL' line, found {len(matches)}")
    return int(matches[0][1])


def set_initial_year(data: bytes, year: int) -> bytes:
    return INITIAL_YEAR.sub(
        lambda m: m.group(1) + str(year).encode().rjust(len(m.group(2))), data, count=1
    )


class SeedDeck:
    """Serializes uploads from the seed folder and populates clone folders afterwards."""

    def __init__(self, seed_path: str, seed_year: int, seed_data: bytes, clone_paths: dict[int, str]):
        self.seed_path = seed_path
        self.seed_folder = convert_to_short_path(seed_path)
        self.seed_year = seed_year
        self.seed_data = seed_data
        self.clone_paths = clone_paths
        self._upload_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._pending: set[int] = set()
        self._finalized = False
        self.ready = threading.Event()

    def attach(self, commands: List[PSRCloudCommand]) -> None:
        paths = {os.path.normcase(self.seed_path): self.seed_year}
        paths.update({os.path.normcase(p): y for y, p in self.clone_paths.items()})
        for command in commands:
            year = paths.get(os.path.normcase(command.original_path.rstrip("\\/")))
            if year is not None:
                command.seed_deck = self
                command.initial_year = year
                self._pending.add(year)
        if not self._pending:
            self.finalize()

    @contextmanager
    def uploading(self, year: int) -> Iterator[str]:
        """Hold the seed folder with ANO INICIAL = year; yields the folder to upload from."""
        seed_file = os.path.join(self.seed_folder, SDDP_DAT)
        with self._upload_lock:
            if year == self.seed_year:
                yield self.seed_folder
                return
            with open(seed_file, "wb") as f:
                f.write(set_initial_year(self.seed_data, year))
            try:
                yield self.seed_folder
            finally:
                with open(seed_file, "wb") as f:
                    f.write(self.seed_data)

    def release(self, year: int) -> None:
        """Mark a case as done with the seed folder; the last release populates the clones."""
        with self._state_lock:
            self._pending.discard(year)
            done = not self._pending
        if done:
            self.finalize()

    def finalize(self) -> None:
        with self._state_lock:
            if self._finalized:
                return
            self._finalized = True
        try:
            for year, path in self.clone_paths.items():
                try:
                    os.makedirs(path, exist_ok=True)
                    with open(os.path.join(path, SDDP_DAT), "wb") as f:
                        f.write(set_initial_year(self.seed_data, year))
                except OSError as e:
                    my_print(f"Could not create {SDDP_DAT} in {path}: {e}")
        finally:
            self.ready.set()


def read_seed(seed_path: str) -> tuple[int, bytes]:
    """Return the seed's ANO INICIAL and sddp.dat bytes; raise if it does not match the pathname year."""
    if not os.path.isabs(seed_path):
        raise ValueError(f"pathname must be an absolute path, got: {seed_path!r}")
    path_year = seed_path[-4:]
    if not path_year.isdigit():
        raise ValueError(f"pathname must end in a 4-digit year to create clones, got: {seed_path!r}")
    with open(os.path.join(seed_path, SDDP_DAT), "rb") as f:
        seed_data = f.read()
    seed_year = get_initial_year(seed_data)
    if seed_year != int(path_year):
        raise ValueError(
            f"ANO INICIAL {seed_year} in {SDDP_DAT} does not match the pathname year {path_year}: {seed_path}"
        )
    return seed_year, seed_data


def clone_years(seed_year: int, clone_count: int = CLONE_COUNT) -> range:
    return range(seed_year + 1, seed_year + clone_count + 1)


def expand_single_case(output_folder: str, clone_count: int = CLONE_COUNT) -> SeedDeck | None:
    """Append clone_count yearly clone rows when the command file has exactly one Run/RunDownload row."""
    if clone_count < 1:
        return None
    commands_file = os.path.join(output_folder, COMMANDS_FILENAME)
    with COMMANDS_FILE_LOCK:
        text, encoding = read_commands_text(commands_file)
        lines = text.split("\n")
        rows = [line for line in lines[1:] if line.strip()]
        if len(rows) != 1:
            return None
        fields = rows[0].rstrip("\r").split(",")
        if len(fields) <= ID_COLUMN or fields[0].strip() not in EXPANDABLE_COMMANDS:
            return None
        seed_path = fields[PATH_COLUMN].strip().rstrip("\\/")
        seed_year, seed_data = read_seed(seed_path)

        clone_paths = {}
        newline = "\r\n" if "\r\n" in text else "\n"
        new_text = text if text.endswith("\n") else text + newline
        for year in clone_years(seed_year, clone_count):
            clone_path = seed_path[:-4] + str(year)
            clone_paths[year] = clone_path
            clone_fields = list(fields)
            clone_fields[PATH_COLUMN] = clone_path
            clone_fields[ID_COLUMN] = ""
            new_text += ",".join(clone_fields) + newline
        deck = SeedDeck(seed_path, seed_year, seed_data, clone_paths)
        write_commands_text(commands_file, new_text, encoding)
    my_print(f"{COMMANDS_FILENAME}: added {clone_count} clones of {seed_path} for years {', '.join(map(str, clone_paths))}")
    return deck


def requested_files(fields: List[str]) -> List[str]:
    """Result file names a psrio_commands.csv row reads, including spawned files."""
    spawn, file = fields[PSRIO_SPAWN_COLUMN].strip(), fields[PSRIO_FILE_COLUMN].strip()
    spawned = [SPAWN_FILES[code.strip()] for code in spawn.split(";") if code.strip() in SPAWN_FILES]
    return list(dict.fromkeys(spawned + [file]))


def expand_psrio_rows(output_folder: str, clone_count: int = CLONE_COUNT) -> bool:
    """Append clone_count yearly copies of every row when psrio_commands.csv has a single pathname."""
    if clone_count < 1:
        return False
    commands_file = os.path.join(output_folder, PSRIO_COMMANDS_FILENAME)
    with COMMANDS_FILE_LOCK:
        text, encoding = read_commands_text(commands_file)
        lines = text.split("\n")
        # PSRIOCasesList stops reading at the first blank line, so clones go right after the data rows.
        end = 1
        while end < len(lines) and lines[end].strip():
            end += 1
        rows = [line.rstrip("\r").split(",") for line in lines[1:end]]
        if not rows or any(len(fields) <= PSRIO_FILE_COLUMN for fields in rows):
            return False
        header = [field.strip().lower() for field in lines[0].rstrip("\r").split(",")]
        if header.count("case_id") > 1:
            raise ValueError("psrio_commands.csv has more than one case_id column.")
        case_id_column = header.index("case_id") if "case_id" in header else None
        clone_rows = []
        for fields in rows:
            clone_fields = list(fields)
            if "tbl" in parse_formats(fields[0]):
                case_text = fields[case_id_column] if case_id_column is not None and case_id_column < len(fields) else ""
                parse_table_case_id(case_text)
                local_command = ";".join(
                    token for token in fields[0].split(";") if token.strip().lower() != "tbl"
                )
                if not parse_formats(local_command):
                    continue
                clone_fields[0] = local_command
                if case_id_column is not None and case_id_column < len(clone_fields):
                    clone_fields[case_id_column] = ""
            clone_rows.append(clone_fields)
        if not clone_rows:
            return False
        paths = {os.path.normcase(fields[PSRIO_PATH_COLUMN].strip().rstrip("\\/")) for fields in rows}
        if len(paths) != 1:
            return False
        seed_path = rows[0][PSRIO_PATH_COLUMN].strip().rstrip("\\/")
        seed_year, _ = read_seed(seed_path)

        clone_paths = {year: seed_path[:-4] + str(year) for year in clone_years(seed_year, clone_count)}
        problems = []
        for clone_path in clone_paths.values():
            if not os.path.isdir(clone_path):
                problems.append(f"{clone_path}: folder not found")
                continue
            missing = [
                f"{name}.{ext}"
                for fields in clone_rows
                for name in requested_files(fields)
                for ext in ("hdr", "bin")
                if not os.path.isfile(os.path.join(clone_path, f"{name}.{ext}"))
            ]
            if missing:
                problems.append(f"{clone_path}: missing {', '.join(dict.fromkeys(missing))}")
        if problems:
            raise ValueError(f"{PSRIO_COMMANDS_FILENAME}: cannot add yearly clones:\n" + "\n".join(problems))

        eol = "\r" if "\r\n" in text else ""
        if end == len(lines):
            lines[-1] += eol
            lines.append("")
        clone_lines = []
        for clone_path in clone_paths.values():
            for fields in clone_rows:
                clone_fields = list(fields)
                clone_fields[PSRIO_PATH_COLUMN] = clone_path
                clone_lines.append(",".join(clone_fields) + eol)
        write_commands_text(commands_file, "\n".join(lines[:end] + clone_lines + lines[end:]), encoding)
    my_print(
        f"{PSRIO_COMMANDS_FILENAME}: added {len(clone_lines)} rows for {seed_path} clones, years {', '.join(map(str, clone_paths))}"
    )
    return True
