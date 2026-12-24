import os
import re
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import PSRTools.PSRCloudCase as sc
import PSRTools.PSRIOCase as sio
import psr.cloud
import psr.factory
import sys
from PSRTools.BatchPrep import prepare_batch_folders
from PSRTools.Parameters import PSRCLOUD_COMMANDS_REQUIRING_CLIENT, parse_cloud_commands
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


def collect_table_requests(
    psrcloud_commands_list: list[sc.PSRCloudCommand],
) -> list[tuple[int, str, str]]:
    table_requests: dict[tuple[int, str], tuple[int, str, str]] = {}
    for cmd in psrcloud_commands_list:
        commands = getattr(cmd, "commands", None)
        if commands is None:
            commands = parse_cloud_commands(cmd.command)
        if "Tbl" not in commands:
            continue
        case_id = getattr(cmd, "id", 0)
        if not isinstance(case_id, int) or isinstance(case_id, bool) or case_id < 1:
            if "Run" in commands:
                my_print(f"{cmd.casename}: Tbl skipped because Run did not produce a case id.")
                continue
            raise ValueError("Every Tbl row requires a positive integer id in psrcloud_commands.csv.")
        files = [f.strip() for f in (cmd.output_files or "").split(";") if f.strip()]
        if not files:
            raise ValueError(f"Tbl row for case {case_id} requires at least one entry in output_files.")
        for name in files:
            if not re.fullmatch(r"[A-Za-z0-9_]+", name):
                raise ValueError(f"Invalid source filename for Tbl output: {name!r}")
            key = (case_id, name.casefold())
            previous = table_requests.get(key)
            if previous and os.path.normcase(os.path.normpath(previous[2])) != os.path.normcase(os.path.normpath(cmd.original_path)):
                raise ValueError(f"PSR Cloud case {case_id}, file {name} has conflicting study paths.")
            table_requests.setdefault(key, (case_id, name, cmd.original_path))
    return list(table_requests.values())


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

    def _cmd_actions(cmd: sc.PSRCloudCommand) -> list[str]:
        actions = getattr(cmd, "commands", None)
        return parse_cloud_commands(cmd.command) if actions is None else actions

    client = (
        psr.cloud.Client()
        if any(
            action in PSRCLOUD_COMMANDS_REQUIRING_CLIENT
            for cmd in psrcloud_commands_list
            for action in _cmd_actions(cmd)
        )
        else None
    )
    threads = []
    cloud_errors: list[str] = []
    errors_lock = threading.Lock()

    def guarded(target, command: sc.PSRCloudCommand) -> None:
        try:
            target(client, command)
        except Exception as e:
            message = f"{command.casename}({command.id}): {type(e).__name__}: {e}"
            my_print(f"Cloud command failed: {message}")
            with errors_lock:
                cloud_errors.append(message)

    seen_downloads: set[tuple] = set()
    for psrcloud_command in psrcloud_commands_list:
        actions = _cmd_actions(psrcloud_command)
        has_run = "Run" in actions
        has_download = "Download" in actions
        if has_download and not has_run:
            key = (
                psrcloud_command.id,
                os.path.normcase(os.path.normpath(psrcloud_command.original_path)),
                frozenset(f.strip().lower() for f in psrcloud_command.output_files.split(";") if f.strip()),
                frozenset(e.strip().lower() for e in psrcloud_command.extensions.split(";") if e.strip()),
            )
            if key in seen_downloads:
                my_print(f"{psrcloud_command.casename}({psrcloud_command.id}): duplicate download row skipped.")
                has_download = False
            seen_downloads.add(key)
        if has_run and has_download:
            target = run_then_download
        elif has_run:
            target = run
        elif has_download:
            target = download
        else:
            continue
        thread = threading.Thread(target=guarded, args=(target, psrcloud_command))
        thread.start()
        threads.append(thread)

    for thread in threads:
        thread.join()
    if seed_deck is not None:
        seed_deck.finalize()
    if cloud_errors:
        raise OSError("PSR Cloud commands failed:\n" + "\n".join(cloud_errors))
    table_requests = collect_table_requests(psrcloud_commands_list)
    if table_requests:
        from PSRTools.DatabricksTable import DatabricksTableWriter
        DatabricksTableWriter().write(table_requests)
    if not run_io:
        return
    expand_psrio_rows(output_folder, clone_count)
    psrio_cases_list = sio.PSRIOCasesList(output_folder, clone_count)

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
        # Yearly cloning is only available when running the folders listed in folders.csv.
        run_folder(folders[0].path, n_years=1)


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
