# CLAUDE.md — salidaSDDP

## Overview

Windows desktop tool that orchestrates PSR SDDP energy model studies: submits cases to PSR Cloud for execution, downloads results, and post-processes binary output files into Parquet/CSV using the `psr.factory` SDK.

## Architecture

```text
main.py                  — Entry point: folder picker → cloud runs → PSRIO post-processing
utils.py                 — UI helpers (tkinter folder chooser with MRU history), logging, Win32 short-path conversion
build.py                 — PyInstaller one-file build script

PSRTools/
  FactoryLock.py         — Shared lock for concurrent PSR Factory access
  Parameters.py          — Static lookup tables: PSR file ↔ object type mapping, aggregation operations, output formats
  PSRCloudCase.py        — PSRCloudCommand (data class), PSRCloudCommandsList (CSV parser), PSRCloudCase (submit/poll/download via psr.cloud)
  PSRIOCase.py           — PSRIOCase (loads study, writes metadata CSVs, dispatches PSRIO commands), PSRIOCasesList (CSV parser)
  PSRIOCommand.py        — PSRIOCommand: reads .hdr/.bin binary data via psr.factory, applies agent filtering, resolution-aware temporal groupby, factor scaling, saves to parquet/csv

UML/
  salidasSDDP.drawio     — Architecture diagram (draw.io)
```

### Data Flow

1. User selects an output folder containing `psrcloud_commands.csv` and `psrio_commands.csv`.
2. **Cloud phase** — For each row in `psrcloud_commands.csv`, the tool runs/downloads cases on PSR Cloud (threaded). Commands: `Run`, `Download`, `RunDownload`. On `CloudError`, retries without price optimization before giving up.
3. **Post-processing phase** — For each row in `psrio_commands.csv`, loads the SDDP study with `psr.factory`, reads binary output files, applies resolution-aware temporal aggregation (supports both hourly and block granularity), and writes results as Parquet or CSV.

### Key Input Files (expected in output folder)

| File | Format |
| --- | --- |
| `psrcloud_commands.csv` | `command, version, optimized, memory_per_process_ratio, number_of_processes, psr_study_path, parent_id, id, output_files, extensions` (`memory_per_process_ratio`: `2:1` or `4:1`; `number_of_processes`: `64`, `128`, `192`, or `256`; `extensions`: `;`-separated subset of `dat`, `hdr`, `bin`, or empty) |
| `psrio_commands.csv` | `command, psr_study_path, levels, spawn, file, agents` (`command`: `parquet`, `csv`, or `;`-separated combination such as `csv;parquet`; other values skip the row) |

### Levels Grammar (temporal aggregation tokens)

| Token | Removes from groupby | Notes |
| --- | --- | --- |
| `Y` | year | Combines matching rows across study folders using the output's sum/mean operation; leaves `year = 1`. Means weight each folder equally. |
| `M` | month | |
| `D` | day | Only present for hourly resolution |
| `H` | hour | Only present for hourly resolution |
| `B` | hour (hourly); block (block resolution) | Hourly: replaces `hour` with `block` and aggregates within daily blocks `M` (0-7), `D` (8-18), `N` (19-23), defined in `PSRTools.Parameters.HOUR_BLOCKS`; takes precedence over `H`. Block resolution: aggregates all blocks as before. |
| `S` | scenario | Applied after primary aggregation (mean across scenarios) |
| `X` | (none) | Preserves all index levels |

### Spawn Codes

| Code | Spawned file |
| --- | --- |
| `C` | `cmgbus` |
| `D` | `demxba` |
| `M` | `dmcmgb` |
| `T` | `tarimn` |

### Key Output Files (written to output folder)

- `gen_bus.csv` — Generator-to-bus mapping (`genName,genCode,busName,busCode,tech`)
- `busbar.csv` — Bus listing (`busName,busCode,latitude,longitude`)
- `study.csv` — Study metadata (InitialYear, NumberStages, NumberSimulations)
- `*.parquet` / `*.csv` — Aggregated time-series results per object type

Both formats append rows from all study folders targeting the same output
filename within a run, aligning columns by agent code even when folders contain
different agents. When levels include `Y` (alone or combined, such as `YMDH`),
matching rows are instead summed or averaged across folders according to the
output's operation, leaving only `year = 1`. Averages weight each folder's result
equally, regardless of its number of original observations. Other index levels
remain separate unless removed by the requested aggregation tokens.
Outputs are rebuilt at the start of each run.

## How to Run

### Prerequisites

- **Python 3.12+** (Windows, uses `ctypes.windll`)
- **Dependencies**: `psr.cloud`, `psr.factory`, `pandas`, `tkinter` (stdlib)
- **Passkey file**: `C:\PSR\passkey.txt` must contain the PSR Cloud authentication key

### Run from source

```powershell
python main.py
```

A GUI folder picker appears. Select the folder containing the two CSV command files.

Enable **Run folders listed in folders.csv** to use the selected folder as a batch
parent instead. A `folders.csv` file is required with the header `Folder,Cloud,IO`.
For example:

```csv
Folder,Cloud,IO
#DisabledFolder,1,1
CloudOnly,1,0
IOOnly,0,1
BothPhases,1,1
```

`Cloud=1` runs `psrcloud_commands.csv`; `IO=1` runs `psrio_commands.csv`.
When both are enabled, a folder's IO phase starts only after all of that folder's
Cloud commands (including downloads) finish. It does not wait for other folders.
A `0` skips that phase entirely, including reading its command file.
Both flags must be `0` or `1`; rows with both disabled are reported and skipped.
Relative folder paths resolve against the selected parent; absolute paths
are also accepted. Blank lines and lines starting with `#` after trimming whitespace
are silently ignored. Missing folders produce a warning and are skipped.
Folders containing the command CSVs required for their enabled phases are submitted in list order and run
concurrently, with their own inputs and output files. Duplicate paths are skipped.
All qualifying folders can run at once; completion order is not guaranteed.
Only listed folders are run; there is no automatic child-folder scan.
Folders missing an enabled phase's command CSV are skipped and reported. If the list file is missing
or no entries qualify, an error is shown.
The toggle defaults to off and is available even without recent-folder history.
One execution log is written in the selected parent folder for the entire batch.
Log messages from concurrent folders may interleave. Invalid commands or file
access errors are reported with the affected folder; other jobs finish before
the batch displays the errors and exits unsuccessfully.

### Build standalone executable

```powershell
python build.py
```

Produces `dist/main.exe` (one-file PyInstaller bundle with `psr.factory` binaries embedded).

## Key Constraints

- **Windows-only**: Uses `ctypes.windll` for short-path conversion and MessageBox dialogs.
- **Paths must be absolute** in both CSV command files; validated at parse time.
- **PSR Cloud polling**: 60s sleep loop with 30-min status log interval; no configurable timeout.
- **Threading**: All cloud commands (`Run`, `Download`, `RunDownload`) execute in threads sharing a single `psr.cloud.Client`.
- **PSR Factory access**: Folder workers share a lock around SDK calls and native object reads; cloud work and non-SDK post-processing can still run concurrently.
- **Hardcoded passkey path**: `C:\PSR\passkey.txt`.
- **Command CSV encoding**: UTF-8 (with or without BOM), falling back to Latin-1 with a log message.
- **No CLI arguments**: All configuration is via the CSV files in the selected folder.
- **Short-path conversion**: Converts only the parent directory to 8.3 format; final folder name is preserved verbatim. Relative paths and failed conversions raise an error instead of redirecting downloads to the working directory.

## Pending / Inferred TODOs

1. **`test.ipynb` / `test0.ipynb`** — Exploratory notebooks present but not integrated into any test suite.
2. ~~**No automated tests**~~ — Basic `pytest` test suite added under `tests/`.
3. ~~**`Download` command runs on main thread**~~ — Now threaded like `Run`/`RunDownload`.
4. ~~**MRU history file**~~ — `load_history()` now prunes entries pointing to non-existent directories.
5. ~~**`get_bus_agents` silent empty mapping**~~ — `get_bus_agents` now skips plants without a bus mapping.
6. ~~**`levels` field parsing**~~ — Validation added; invalid characters now raise `ValueError`.
