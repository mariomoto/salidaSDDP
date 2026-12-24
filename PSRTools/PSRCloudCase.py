from pathlib import Path
from contextlib import nullcontext
from typing import List
import threading
import time
import os
import filelock
import psr.cloud
import psr.cloud.status
from utils import my_print, convert_to_short_path, read_command_file
from PSRTools.Parameters import (
    ALLOWED_EXTENSIONS,
    ALLOWED_MEMORY_PER_PROCESS_RATIOS,
    ALLOWED_NUMBER_OF_PROCESSES,
    PSRCLOUD_COMMANDS_REQUIRING_CLIENT,
    parse_cloud_commands,
)

COMMANDS_FILENAME = "psrcloud_commands.csv"
ID_COLUMN = 7
PATH_COLUMN = 5
# Serializes rewrites of command files by concurrently running cases.
COMMANDS_FILE_LOCK = threading.Lock()
# psr.cloud serializes submissions with a machine-wide file lock that gives up
# after 300 s; queueing here without a timeout keeps our own decks from hitting it.
SUBMISSION_LOCK = threading.Lock()
# psr.cloud decompresses into fixed temporary names, so two downloads into the
# same folder collide; downloads are serialized per destination folder.
_DOWNLOAD_LOCKS: dict[str, threading.Lock] = {}
_DOWNLOAD_LOCKS_GUARD = threading.Lock()


def _download_lock(folder: str) -> threading.Lock:
    key = os.path.normcase(os.path.normpath(folder))
    with _DOWNLOAD_LOCKS_GUARD:
        return _DOWNLOAD_LOCKS.setdefault(key, threading.Lock())


def read_commands_text(commands_file: str) -> tuple[str, str]:
    """Return the text of a command file and the encoding needed to write it back unchanged."""
    with open(commands_file, "rb") as f:
        data = f.read()
    try:
        text = data.decode("utf-8-sig")
        encoding = "utf-8-sig" if data.startswith(b"\xef\xbb\xbf") else "utf-8"
    except UnicodeDecodeError:
        text = data.decode("latin-1")
        encoding = "latin-1"
    return text, encoding


def write_commands_text(commands_file: str, text: str, encoding: str) -> None:
    """Atomically replace a command file; caller must hold COMMANDS_FILE_LOCK."""
    temp_file = f"{commands_file}.tmp"
    try:
        with open(temp_file, "w", encoding=encoding, newline="") as f:
            f.write(text)
        os.replace(temp_file, commands_file)
    except OSError:
        if os.path.exists(temp_file):
            os.remove(temp_file)
        raise


def write_case_id(commands_file: str, line_number: int, original_path: str, case_id: int) -> None:
    """Store case_id in the id column of a psrcloud_commands.csv row, keeping all other bytes."""
    with COMMANDS_FILE_LOCK:
        text, encoding = read_commands_text(commands_file)
        lines = text.split("\n")
        if line_number >= len(lines):
            raise ValueError(f"row {line_number + 1} no longer exists")
        line = lines[line_number]
        body = line.removesuffix("\r")
        fields = body.split(",")
        if len(fields) <= ID_COLUMN or fields[PATH_COLUMN].strip() != original_path:
            raise ValueError(f"row {line_number + 1} no longer matches '{original_path}'")
        fields[ID_COLUMN] = str(case_id)
        lines[line_number] = ",".join(fields) + line[len(body):]
        write_commands_text(commands_file, "\n".join(lines), encoding)


class PSRCloudCommand:

    def __init__(
        self,
        command: str,
        version: str,
        optimized: str,
        memory_per_process_ratio: str,
        number_of_processes: str,
        psr_study_path: str,
        original_path: str,
        parent_id: str | None,
        id: int,
        output_files: str,
        extensions: str,
        commands_file: str | None = None,
        line_number: int | None = None,
    ):
        self.command = command
        self.commands = parse_cloud_commands(command)
        path = Path(original_path)
        folders = path.parts[1:] if path.anchor else path.parts
        self.casename = "_".join(folders[-3:])
        self.pathname = psr_study_path
        self.original_path = original_path
        self.parent_id = parent_id
        self.id = id
        self.optimized = True if optimized.upper() == "TRUE" else False
        self.memory_per_process_ratio = memory_per_process_ratio
        self.number_of_processes = int(number_of_processes)
        self.output_files = output_files
        self.extensions = extensions
        self.version = version
        self.commands_file = commands_file
        self.line_number = line_number
        # Set by SeedDeck.attach for the seed case and its yearly clones.
        self.seed_deck = None
        self.initial_year: int | None = None


class PSRCloudCommandsList(List[PSRCloudCommand]):
    def __init__(self, output_folder: str):
        super().__init__()
        commands_file = os.path.join(output_folder, COMMANDS_FILENAME)
        with read_command_file(commands_file) as f:
            _ = next(f)
            line_number = 0
            while line := f.readline():
                line_number += 1
                line = [item.strip() for item in line.split(",")]
                (
                    command,
                    version,
                    optimized,
                    memory_per_process_ratio,
                    number_of_processes,
                    psr_study_path,
                    parent_id,
                    id,
                    output_files,
                    extensions,
                ) = line
                parent_id = parent_id or None
                id = int(id or "0")
                if memory_per_process_ratio not in ALLOWED_MEMORY_PER_PROCESS_RATIOS:
                    if memory_per_process_ratio:
                        my_print("Invalid memory ratio; using 2")
                    memory_per_process_ratio = "2"
                if memory_per_process_ratio == "8" and optimized.upper() == "TRUE":
                    my_print("Invalid memory ratio = 8 cannot be price optimized; price optimization disabled")
                    optimized = "FALSE"
                memory_per_process_ratio = str(memory_per_process_ratio) + ":1"
                if number_of_processes not in ALLOWED_NUMBER_OF_PROCESSES:
                    if number_of_processes:
                        my_print("Invalid process count; using 128")
                    number_of_processes = "128"
                if not os.path.isabs(psr_study_path):
                    raise ValueError(
                        f"pathname must be an absolute path, got: {psr_study_path!r}"
                    )
                original_path = psr_study_path
                parsed_commands = parse_cloud_commands(command)
                if any(cmd in PSRCLOUD_COMMANDS_REQUIRING_CLIENT for cmd in parsed_commands):
                    psr_study_path = convert_to_short_path(psr_study_path)
                self.append(
                    PSRCloudCommand(
                        command,
                        version,
                        optimized,
                        memory_per_process_ratio,
                        number_of_processes,
                        psr_study_path,
                        original_path,
                        parent_id,
                        id,
                        output_files,
                        extensions,
                        commands_file,
                        line_number,
                    )
                )


class PSRCloudCase:
    def __init__(self, client: psr.cloud.Client, psrcloud_command: PSRCloudCommand):
        self.client = client
        self.psrcloud_command = psrcloud_command
        self.case: psr.cloud.Case | None = None

    def run_study(self):
        try:
            return self.run_study_with_retry()
        finally:
            self.release_seed_deck()

    def release_seed_deck(self):
        command = self.psrcloud_command
        if command.seed_deck is not None:
            command.seed_deck.release(command.initial_year)

    def run_study_with_retry(self):
        try:
            status = self.try_run_study()
        except psr.cloud.CloudInputError as e:
            my_print(f"{self.psrcloud_command.casename}: {e}")
            return None
        except psr.cloud.CloudError as e:
            my_print(f"{self.psrcloud_command.casename}: {e}")
            self.psrcloud_command.optimized = False
            my_print(
                f"{self.psrcloud_command.casename}: Se ejecuta sin optimización de precio."
            )
            try:
                status = self.try_run_study()
            except (psr.cloud.CloudError, psr.cloud.CloudInputError) as e2:
                my_print(
                    f"{self.psrcloud_command.casename}: {e2}"
                )
                return None

        return status

    def download_files(self):
        if self.psrcloud_command.seed_deck is not None:
            self.psrcloud_command.seed_deck.ready.wait()
        if self.psrcloud_command.id:
            status, status_msg = self.client.get_status(self.psrcloud_command.id)
            if str(status) == "ExecutionStatus.SUCCESS":
                output_files = self.psrcloud_command.output_files
                if output_files:
                    output_files = [
                        f"{name}.{ext}"
                        for name in output_files.split(";")
                        for ext in ["hdr", "bin"]
                    ]
                else:
                    output_files = []
                extensions = []
                for ext in filter(None, (e.strip().lower() for e in self.psrcloud_command.extensions.split(";"))):
                    if ext in ALLOWED_EXTENSIONS:
                        extensions.append(ext)
                    else:
                        my_print(f"Extensión no válida: {ext!r}")
                if not self.has_remote_results(output_files):
                    return
                folder = self.psrcloud_command.pathname
                with _download_lock(folder):
                    self.client.download_results(
                        self.psrcloud_command.id,
                        folder,
                        output_files,
                        extensions,
                    )
            else:
                my_print(
                    f"{self.psrcloud_command.casename}({self.psrcloud_command.id}): download skipped, status: {status_msg}"
                )

    def has_remote_results(self, output_files: List[str]) -> bool:
        """Log requested files absent on PSR Cloud; False if the case has no results at all."""
        label = f"{self.psrcloud_command.casename}({self.psrcloud_command.id})"
        try:
            remote_files = self.client.list_download_files(self.psrcloud_command.id)
        except Exception as e:
            # Best-effort check: never block a download that might still succeed.
            my_print(f"{label}: could not list result files on PSR Cloud: {e}")
            return True
        available = {str(f["name"]).lower() for f in remote_files if f.get("name")}
        if not available:
            my_print(
                f"{label}: PSR Cloud has no result files for this case; nothing downloaded. Check the case id."
            )
            return False
        missing = [name for name in output_files if name.lower() not in available]
        if missing:
            my_print(f"{label}: requested files not available on PSR Cloud: {', '.join(missing)}")
        return True

    def save_case_id(self):
        command = self.psrcloud_command
        if command.commands_file is None or command.line_number is None:
            return
        try:
            write_case_id(command.commands_file, command.line_number, command.original_path, command.id)
        except (OSError, ValueError) as e:
            my_print(f"{command.casename}({command.id}): could not save case id to {COMMANDS_FILENAME}: {e}")

    def submit_case(self) -> int:
        """Submit one case at a time; keep waiting while another process holds psr.cloud's lock."""
        while True:
            try:
                with SUBMISSION_LOCK:
                    return self.client.run_case(self.case)
            except psr.cloud.CloudError as e:
                if not isinstance(e.__cause__, filelock.Timeout):
                    raise
                my_print(
                    f"{self.psrcloud_command.casename}: PSR Cloud submission lock still busy; waiting again."
                )

    def try_run_study(self):
        deck = self.psrcloud_command.seed_deck
        upload = (
            deck.uploading(self.psrcloud_command.initial_year)
            if deck is not None
            else nullcontext(self.psrcloud_command.pathname)
        )
        my_print(f"Study '{self.psrcloud_command.casename}' created.")
        status = None
        try:
            with upload as data_path:
                self.case = psr.cloud.Case(
                    name=self.psrcloud_command.casename,
                    data_path=data_path,
                    program="SDDP",
                    program_version=self.psrcloud_command.version,
                    execution_type="Operation Planning (Default)",
                    memory_per_process_ratio=self.psrcloud_command.memory_per_process_ratio,
                    price_optimized=self.psrcloud_command.optimized,
                    number_of_processes=self.psrcloud_command.number_of_processes,
                    repository_duration=2,
                    budget="",
                    parent_case_id=self.psrcloud_command.parent_id,
                )
                case_id = self.submit_case()
            self.release_seed_deck()
            self.psrcloud_command.id = case_id
            self.save_case_id()
            status, status_msg = self.client.get_status(self.psrcloud_command.id)

            poll_interval = 1800
            start = (
                time.monotonic() - poll_interval
            )  # fire immediately on first iteration
            previous_status = status
            while status not in psr.cloud.status.FINISHED_STATUS:  # type: ignore
                time.sleep(60)
                status, status_msg = self.client.get_status(
                    self.psrcloud_command.id, quiet=True
                )
                if time.monotonic() - start >= poll_interval:
                    my_print(
                        f"{self.psrcloud_command.casename}({self.psrcloud_command.id}): {status_msg}"
                    )
                    start = (
                        time.monotonic()
                    )  # reset AFTER the poll, not inside the branch that detects elapsed time

                if status != previous_status:
                    my_print(
                        f"{self.psrcloud_command.casename}({self.psrcloud_command.id}) status changed from {previous_status} to {status}."
                    )
                    previous_status = status
        except psr.cloud.CloudInputError as e:
            my_print(
                f"{self.psrcloud_command.casename}({self.psrcloud_command.id}): {e}"
            )
