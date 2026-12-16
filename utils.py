import ctypes
import csv
import datetime
import io
import json
import os
import sys
import tkinter as tk
from tkinter.filedialog import askdirectory
from tkinter import ttk
from typing import NamedTuple

HISTORY_FILE = os.path.expanduser("~/.folder_chooser_history.json")
MAX_HISTORY = 10
# Yearly cases per folder, seed included; folders.csv's n_years overrides the default.
DEFAULT_N_YEARS = 7
MAX_N_YEARS = 20
FOLDERS_HEADERS = (["Folder", "Cloud", "IO"], ["Folder", "Cloud", "IO", "n_years"])


class FolderJob(NamedTuple):
    path: str
    run_cloud: bool = True
    run_io: bool = True
    n_years: int = DEFAULT_N_YEARS


def parse_n_years(value: str) -> int | None:
    """n_years from folders.csv: blank means DEFAULT_N_YEARS; None if invalid."""
    value = value.strip()
    if not value:
        return DEFAULT_N_YEARS
    if not (value.isascii() and value.isdigit()) or not 1 <= int(value) <= MAX_N_YEARS:
        return None
    return int(value)


def load_history():
    if os.path.exists(HISTORY_FILE):
        with open(HISTORY_FILE, "r", encoding="utf-8") as f:
            history = json.load(f)
        # Remove entries that no longer exist on disk
        history = [p for p in history if os.path.isdir(p)]
        return history
    return []


def save_history(history):
    with open(HISTORY_FILE, "w", encoding="utf-8") as f:
        json.dump(history, f, indent=2, ensure_ascii=False)


def add_to_history(history, path):
    if path in history:
        history.remove(path)      # Move to top if already exists
    history.insert(0, path)
    return history[:MAX_HISTORY]  # Keep only the most recent entries


def choose_directory_with_history() -> tuple[str | None, bool]:
    history = load_history()
    selected_path: str | None = None
    include_subfolders = False

    root = tk.Tk()
    root.title("Choose Folder")
    root.resizable(False, False)
    root.attributes("-topmost", True)
    root.after_idle(root.focus_force)
    run_subfolders = tk.BooleanVar(master=root, value=False)

    tk.Label(root, text="Recent folders:", font=("Helvetica", 11, "bold")).pack(
        anchor="w", padx=12, pady=(12, 4)
    )

    frame = tk.Frame(root)
    frame.pack(fill="both", expand=True, padx=12)

    listbox = tk.Listbox(frame, width=100, height=max(1, min(len(history), 8)), selectmode="single")
    listbox.pack(side="left", fill="both", expand=True)

    scrollbar = ttk.Scrollbar(frame, orient="vertical", command=listbox.yview)
    scrollbar.pack(side="right", fill="y")
    listbox.configure(yscrollcommand=scrollbar.set)

    for path in history:
        listbox.insert(tk.END, path)

    def select_directory(path: str):
        nonlocal selected_path, include_subfolders
        selected_path = path
        include_subfolders = run_subfolders.get()
        root.destroy()

    def use_selected():
        idx = listbox.curselection()
        if idx:
            select_directory(history[idx[0]])

    def browse_new():
        root.withdraw()
        path = askdirectory(parent=root)
        if path:
            select_directory(path)
        else:
            root.deiconify()

    tk.Checkbutton(
        root,
        text="Run folders listed in folders.csv",
        variable=run_subfolders,
    ).pack(anchor="w", padx=12, pady=(10, 0))

    btn_frame = tk.Frame(root)
    btn_frame.pack(fill="x", padx=12, pady=10)

    tk.Button(
        btn_frame,
        text="Use Selected",
        command=use_selected,
        width=14,
        state="normal" if history else "disabled",
    ).pack(
        side="left", padx=(0, 6)
    )
    tk.Button(btn_frame, text="Browse New…", command=browse_new, width=14).pack(side="left")
    tk.Button(btn_frame, text="Cancel", command=root.destroy, width=10).pack(side="right")

    # Double-click selects immediately
    listbox.bind("<Double-Button-1>", lambda e: use_selected())

    root.mainloop()

    if selected_path:
        save_history(add_to_history(history, selected_path))
    return selected_path, include_subfolders


# Usage
if __name__ == "__main__":
    directory, include_subfolders = choose_directory_with_history()
    print("Chosen directory:", directory, "Run subfolders:", include_subfolders)


def my_print(msg: str):
    now = datetime.datetime.now()
    nowstr = now.strftime("%Y-%m-%d %H:%M:%S,") + f"{now.microsecond // 1000:03d}"
    print(f"{nowstr} - {msg}")


def listed_folder_jobs(directory: str) -> list[FolderJob]:
    folders = []
    seen = set()
    list_path = os.path.join(directory, "folders.csv")
    with read_command_file(list_path) as entries:
        reader = csv.reader(entries)
        header = [field.strip() for field in next(reader, [])]
        if header not in FOLDERS_HEADERS:
            raise ValueError(
                f"Expected header 'Folder,Cloud,IO' or 'Folder,Cloud,IO,n_years' in '{list_path}'."
            )
        for row in reader:
            if not row or not any(field.strip() for field in row):
                continue
            path = row[0].strip()
            if path.startswith("#"):
                continue
            n_years = parse_n_years(row[3]) if len(row) == 4 else DEFAULT_N_YEARS
            if (
                len(row) != len(header) or not path
                or row[1].strip() not in {"0", "1"}
                or row[2].strip() not in {"0", "1"}
                or n_years is None
            ):
                raise ValueError(
                    f"Invalid row {reader.line_num} in '{list_path}': "
                    "expected a folder, Cloud/IO flags of 0 or 1"
                    + (
                        f", and n_years blank or a whole number from 1 to {MAX_N_YEARS}."
                        if len(header) == 4 else "."
                    )
                )
            run_cloud, run_io = row[1].strip() == "1", row[2].strip() == "1"
            if not run_cloud and not run_io:
                my_print(f"Skipping '{path}': Cloud and IO are both disabled.")
                continue
            path = os.path.abspath(os.path.join(directory, path))
            key = os.path.normcase(path)
            if key in seen:
                my_print(f"Skipping duplicate folder: '{path}'.")
                continue
            seen.add(key)
            folders.append(FolderJob(path, run_cloud, run_io, n_years))
    if not folders:
        raise ValueError(f"No runnable folders listed in '{list_path}'.")
    return folders


def get_output_folders(directory: str, include_subfolders: bool) -> list[FolderJob]:
    if not include_subfolders:
        return [FolderJob(directory)]

    folders = []
    for job in listed_folder_jobs(directory):
        if not os.path.isdir(job.path):
            my_print(f"Warning: folder does not exist: '{job.path}'. Skipping.")
            continue
        missing = [
            filename
            for filename, enabled in (
                ("psrcloud_commands.csv", job.run_cloud),
                ("psrio_commands.csv", job.run_io),
            )
            if enabled and not os.path.isfile(os.path.join(job.path, filename))
        ]
        if missing:
            my_print(f"Skipping '{job.path}': missing {', '.join(missing)}.")
            continue
        folders.append(job)
    if not folders:
        list_path = os.path.join(directory, "folders.csv")
        raise ValueError(
            f"No runnable folders listed in '{list_path}' have the command files "
            "required by their enabled phases."
        )
    return folders


class _Tee:
    def __init__(self, stream, log_file):
        self.stream = stream
        self.log_file = log_file

    def write(self, data):
        self.log_file.write(data)
        return self.stream.write(data)

    def flush(self):
        self.log_file.flush()
        self.stream.flush()

    def __getattr__(self, name):
        return getattr(self.stream, name)


def open_log_file(folder: str) -> tuple[str, io.TextIOWrapper]:
    now = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = os.path.join(folder, f"salidasSDDP{now}.log")
    return log_path, open(log_path, "a", encoding="utf-8", buffering=1)


def start_log_file(folder: str) -> str:
    log_path, log_file = open_log_file(folder)
    sys.stdout = _Tee(sys.stdout, log_file)
    sys.stderr = _Tee(sys.stderr, log_file)
    return log_path

def read_command_file(filepath: str) -> io.StringIO:
    with open(filepath, "rb") as f:
        data = f.read()
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("latin-1")
    return io.StringIO(text)


def convert_to_short_path(directory: str) -> str:
    if not os.path.isabs(directory):
        raise ValueError(f"pathname must be an absolute path, got: {directory!r}")
    parent, last = os.path.split(os.path.normpath(directory))
    get_short_path = ctypes.WinDLL("kernel32", use_last_error=True).GetShortPathNameW
    get_short_path.argtypes = [ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_uint32]
    get_short_path.restype = ctypes.c_uint32
    buf = ctypes.create_unicode_buffer(512)
    while True:
        result = get_short_path(parent, buf, len(buf))
        if not result:
            error = ctypes.WinError(ctypes.get_last_error())
            raise OSError(
                f"Cannot convert parent directory of '{directory}' to a short path: {error}"
            ) from error
        if result < len(buf):
            break
        buf = ctypes.create_unicode_buffer(result + 1)
    return os.path.join(buf.value, last)