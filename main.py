import os
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import PSRTools.PSRCloudCase as sc
import PSRTools.PSRIOCase as sio
import psr.cloud
import psr.factory
import sys
from PSRTools.BatchPrep import prepare_batch_folders
from PSRTools.Parameters import PSRCLOUD_COMMANDS_REQUIRING_CLIENT
from PSRTools.SeedDeck import expand_psrio_rows, expand_single_case
from utils import (
    DEFAULT_N_YEARS,
    FolderJob,
    choose_directory_with_history,
    convert_to_short_path,
    my_print,
    start_log_file,
)
import ctypes

# Suppress the massive '--- Logging error ---' tracebacks from psr.cloud's
# console output containing Latin-1 characters that cp1252 can't encode.
_original_handle_error = logging.Handler.handleError

def _quiet_handle_error(self, record):  # type: ignore[no-untyped-def]
    _, exc, _ = sys.exc_info()
    if not isinstance(exc, UnicodeEncodeError):
        _original_handle_error(self, record)

logging.Handler.handleError = _quiet_handle_error  # type: ignore[assignment]

# MB_ICONERROR | MB_SETFOREGROUND | MB_TOPMOST: without an owner window the
# dialog otherwise opens behind other windows and the run appears frozen.
ERROR_MESSAGE_BOX_STYLE = 0x10 | 0x10000 | 0x40000


def run(client: psr.cloud.Client, psrcloud_command: sc.PSRCloudCommand):
    study_case = sc.PSRCloudCase(client, psrcloud_command)
    study_case.run_study()


def download(client: psr.cloud.Client, psrcloud_command: sc.PSRCloudCommand):
    study_case = sc.PSRCloudCase(client, psrcloud_command)
    study_case.download_files()


def run_then_download(client: psr.cloud.Client, psrcloud_command: sc.PSRCloudCommand):
    run(client, psrcloud_command)
    download(client, psrcloud_command)


def run_folder(
    output_folder: str, run_cloud: bool = True, run_io: bool = True, n_years: int = DEFAULT_N_YEARS,
) -> None:
    output_folder = convert_to_short_path(output_folder)
    my_print(f"Processing folder: {output_folder}")
    clone_count = n_years - 1
    seed_deck = expand_single_case(output_folder, clone_count) if run_cloud else None
    psrcloud_commands_list = sc.PSRCloudCommandsList(output_folder) if run_cloud else []
    if seed_deck is not None:
        seed_deck.attach(psrcloud_commands_list)
    client = (
        psr.cloud.Client()
        if any(
            cmd.command in PSRCLOUD_COMMANDS_REQUIRING_CLIENT
            for cmd in psrcloud_commands_list
        )
        else None
    )
    threads = []
    for psrcloud_command in psrcloud_commands_list:
        match psrcloud_command.command:
            case "Run":
                thread = threading.Thread(
                    target=run,
                    args=(
                        client,
                        psrcloud_command,
                    ),
                )
                thread.start()
                threads.append(thread)
            case "RunDownload":
                thread = threading.Thread(
                    target=run_then_download,
                    args=(
                        client,
                        psrcloud_command,
                    ),
                )
                thread.start()
                threads.append(thread)
            case "Download":
                thread = threading.Thread(
                    target=download,
                    args=(
                        client,
                        psrcloud_command,
                    ),
                )
                thread.start()
                threads.append(thread)

    for thread in threads:
        thread.join()
    if seed_deck is not None:
        seed_deck.finalize()
    if not run_io:
        return
    expand_psrio_rows(output_folder, clone_count)
    psrio_cases_list = sio.PSRIOCasesList(output_folder, clone_count)

    for psrio_case in psrio_cases_list.get_cases():
        for base_filename, psrio_command_list in psrio_case.psrio_commands.items():
            formats = {fmt for cmd in psrio_command_list for fmt in cmd.formats}
            for fmt in formats:
                filepath = os.path.join(output_folder, f"{base_filename}.{fmt}")
                if os.path.exists(filepath):
                    os.remove(filepath)

    psrio_cases_list.run_psrio_commands()


def run_batch(output_folder: str, include_subfolders: bool) -> None:
    folders = prepare_batch_folders(output_folder) if include_subfolders else [FolderJob(output_folder)]
    if any(folder.run_io for folder in folders):
        with open(os.path.join("c:\\", "PSR", "passkey.txt"), "r") as f:
            passkey = f.read().strip()
        psr.factory.set_setting("PASSKEY", passkey)
    if include_subfolders:
        errors = []
        with ThreadPoolExecutor(max_workers=len(folders)) as executor:
            jobs = {
                executor.submit(
                    run_folder, folder.path,
                    run_cloud=folder.run_cloud, run_io=folder.run_io, n_years=folder.n_years,
                ): folder.path
                for folder in folders
            }
            for job in as_completed(jobs):
                try:
                    job.result()
                except (ValueError, OSError) as e:
                    error = f"{jobs[job]}: {e}"
                    my_print(f"Folder failed: {error}")
                    errors.append(error)
        if errors:
            raise ValueError("\n".join(errors))
    else:
        run_folder(folders[0].path)


def main() -> int:
    output_folder, include_subfolders = choose_directory_with_history()
    if not output_folder:
        return 0

    try:
        # Bind the cloud console handler to one log for the entire batch.
        start_log_file(convert_to_short_path(output_folder))
        run_batch(output_folder, include_subfolders)
    except (ValueError, OSError) as e:
        my_print(f"Error: {e}")
        ctypes.windll.user32.MessageBoxW(0, str(e), "Error", ERROR_MESSAGE_BOX_STYLE)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
