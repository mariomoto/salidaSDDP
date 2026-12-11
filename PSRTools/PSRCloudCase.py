from pathlib import Path
from typing import List
import time
import os
import psr.cloud
import psr.cloud.status
from utils import my_print, convert_to_short_path, read_command_file
from PSRTools.Parameters import (
    ALLOWED_EXTENSIONS,
    ALLOWED_MEMORY_PER_PROCESS_RATIOS,
    ALLOWED_NUMBER_OF_PROCESSES,
)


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
    ):
        self.command = command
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


class PSRCloudCommandsList(List[PSRCloudCommand]):
    def __init__(self, output_folder: str):
        super().__init__()
        with read_command_file(os.path.join(output_folder, "psrcloud_commands.csv")) as f:
            _ = next(f)
            while line := f.readline():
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
                    )
                )


class PSRCloudCase:
    def __init__(self, client: psr.cloud.Client, psrcloud_command: PSRCloudCommand):
        self.client = client
        self.psrcloud_command = psrcloud_command
        self.case: psr.cloud.Case | None = None

    def run_study(self):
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
                self.client.download_results(
                    self.psrcloud_command.id,
                    self.psrcloud_command.pathname,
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

    def try_run_study(self):
        self.case = psr.cloud.Case(
            name=self.psrcloud_command.casename,
            data_path=self.psrcloud_command.pathname,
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
        my_print(f"Study '{self.psrcloud_command.casename}' created.")
        status = None
        try:
            assert isinstance(self.case, psr.cloud.Case)
            case_id = self.client.run_case(self.case)
            self.psrcloud_command.id = case_id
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
