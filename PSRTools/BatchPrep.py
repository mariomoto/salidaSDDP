"""Generate each listed folder's enabled command files from the batch parent's templates."""
import os

from PSRTools.PSRCloudCase import (
    COMMANDS_FILE_LOCK, COMMANDS_FILENAME, PATH_COLUMN, read_commands_text, write_commands_text,
)
from PSRTools.SeedDeck import PSRIO_COMMANDS_FILENAME, PSRIO_PATH_COLUMN
from utils import FolderJob, listed_folder_jobs, my_print


def _read_template(source: str, path_column: int) -> tuple[str, list[tuple[str, str]]]:
    text, _ = read_commands_text(source)
    lines = text.splitlines(keepends=True)
    header = lines[0] if lines else ""
    names = [name.strip().lower() for name in header.split(",")]
    if len(names) <= path_column or names[path_column] not in {"pathname", "psr_study_path"}:
        raise ValueError(f"Expected pathname in column {path_column + 1} of '{source}'.")

    rows = []
    seen = set()
    for number, line in enumerate(lines[1:], 2):
        if not line.strip():
            continue
        fields = line.split(",")
        pathname = fields[path_column] if len(fields) > path_column else ""
        parts = pathname.rsplit("\\", 2)
        if len(parts) != 3 or not parts[2].strip() or not os.path.isabs(pathname.strip()):
            raise ValueError(
                f"Expected an absolute pathname ending in '\\folder\\study' or '\\\\study' "
                f"at '{source}', row {number}."
            )
        prefix, _, study = parts
        # Keep the original row, including its line ending, on either side of the folder name.
        before = ",".join([*fields[:path_column], prefix])
        after = ",".join([study, *fields[path_column + 1:]])
        key = (before, after.rstrip("\r\n"))
        if key not in seen:
            seen.add(key)
            rows.append((before, after))
    return header, rows


def prepare_batch_folders(directory: str) -> list[FolderJob]:
    jobs = listed_folder_jobs(directory)
    for job in jobs:
        if not os.path.basename(job.path) or (
            os.path.isdir(job.path) and os.path.samefile(directory, job.path)
        ):
            raise ValueError(
                f"Expected a named output folder distinct from the batch parent, got '{job.path}'."
            )

    templates = []
    for filename, column, enabled in (
        (COMMANDS_FILENAME, PATH_COLUMN, [job for job in jobs if job.run_cloud]),
        (PSRIO_COMMANDS_FILENAME, PSRIO_PATH_COLUMN, [job for job in jobs if job.run_io]),
    ):
        if enabled:
            header, rows = _read_template(os.path.join(directory, filename), column)
            templates.append((filename, header, rows, enabled))

    for filename, header, rows, enabled in templates:
        for job in enabled:
            folder = os.path.basename(job.path)
            lines = [f"{before}\\{folder}\\{after}" for before, after in rows]
            os.makedirs(job.path, exist_ok=True)
            target = os.path.join(job.path, filename)
            with COMMANDS_FILE_LOCK:
                write_commands_text(target, header + "".join(lines), "utf-8")
            my_print(f"Prepared '{target}': {len(lines)} command row(s).")
    return jobs
