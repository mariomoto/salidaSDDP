# Copilot instructions — salidaSDDP

## Overview

Windows desktop tool that orchestrates PSR SDDP energy model studies: submits cases to PSR Cloud for execution, downloads results, and post-processes binary output files into Parquet/CSV or Databricks tables using the `psr.factory` SDK.

For the optional unfiltered Databricks `tbl` output, see [DATABRICKS.md](../DATABRICKS.md).

An Android companion app (`android/`) drives the same runs remotely through `server.py`, an HTTP API served from the Windows PC; `tbl` processing runs on Databricks compute.

## Architecture

```text
main.py                  — Entry point: folder picker → cloud runs → PSRIO post-processing
utils.py                 — UI helpers (tkinter folder chooser with MRU history), logging, Win32 short-path conversion
server.py                — HTTP API for the Android app: MRU history, PC folder browser, one background run with a live log
psrcloud_list_cases.py   — Standalone CLI: lists SDDP cases finished successfully on PSR Cloud in the last N days to CSV
build.py                 — PyInstaller one-file build script

PSRTools/
  DatabricksTable.py     — Starts a Databricks staging job and replaces one Cloud case's rows in a managed Delta table
  DatabricksWorker.py    — Runs on Databricks: downloads PSR Cloud results and stages unfiltered data in a volume
  FactoryLock.py         — Shared lock for concurrent PSR Factory access
  Parameters.py          — Static lookup tables: PSR file ↔ object type mapping, aggregation operations, output formats
  PSRCloudCase.py        — PSRCloudCommand (data class), PSRCloudCommandsList (CSV parser), PSRCloudCase (submit/poll/download via psr.cloud)
  PSRIOCase.py           — PSRIOCase (loads study, writes metadata CSVs, dispatches PSRIO commands), PSRIOCasesList (CSV parser)
  PSRIOCommand.py        — PSRIOCommand: reads .hdr/.bin binary data via psr.factory, applies agent filtering, resolution-aware temporal groupby, factor scaling, saves to parquet/csv
  Readme.py              — Writes README.txt describing each saved report: contents, units, sources, levels, and the name of every agent code
  SeedDeck.py            — Expands a single-case study into yearly clones (ANO INICIAL +1…+n_years−1, default +6) in psrcloud_commands.csv and psrio_commands.csv

UML/
  salidasSDDP.drawio     — Architecture diagram (draw.io)

android/                 — Android companion app (Kotlin, Jetpack Compose); remote UI for server.py
  app/src/main/java/io/github/mariomoto/salidasddp/
    data/ApiClient.kt    — Blocking HTTP/JSON client for the server.py API
    ui/AppViewModel.kt   — Screen state, run polling, error handling
    ui/*Screen.kt        — Connection, Choose Folder (MRU + folders.csv toggle), Browse, Run log, report README
```

### Data Flow

1. User selects an output folder containing `psrcloud_commands.csv` and `psrio_commands.csv`.
2. **Cloud phase** — For each row in `psrcloud_commands.csv`, the tool runs/downloads cases on PSR Cloud (threaded). Commands: `Run`, `Download`, `RunDownload`. When PSR Cloud assigns a case id to a `Run` or `RunDownload` row, it is written to that row's `id` column; if the file cannot be updated (for example, it is open in Excel), the error is logged and the run continues. On `CloudError`, retries without price optimization before giving up. Submissions (upload and enqueue) run one at a time across all folders. When the `psr.cloud` machine-wide submission lock times out (300 s, for example while another process is submitting), the deck keeps waiting and retrying with its price-optimization setting unchanged. Downloads of unfinished cases are skipped and the status is logged. Before downloading, the case's PSR Cloud file list is checked: cases with no result files (for example, a stale case id) are skipped, and requested files missing on PSR Cloud are logged. If the list cannot be retrieved, the download proceeds.
   **Yearly clones** — If `psrcloud_commands.csv` has exactly one data row and its command is `Run` or `RunDownload`, `n_years` − 1 clone rows are appended to the file before submitting (6 by default; `n_years` comes from `folders.csv` and is 7 when blank or missing; `n_years = 1` adds no clones). Cloning requires the **Run folders listed in folders.csv** option: in single-folder mode `n_years` is always 1 (no clones, no yearly IO rows, no seed-study lookback). Each clone duplicates the row with an empty `id`, and the last four digits of `pathname` are replaced by the seed's `ANO INICIAL` + 1…`n_years` − 1. The run aborts if `pathname` does not end in the `ANO INICIAL` value from the seed's `sddp.dat`. All `n_years` cases run concurrently, but uploads are serialized from the seed folder: for each clone, the seed's `sddp.dat` is temporarily rewritten with that clone's `ANO INICIAL` and restored after the upload. Once every case has finished uploading, sibling clone folders are created (or reused) with only their own `sddp.dat`, which is overwritten. Results are then downloaded into those folders. This also applies to each listed folder in batch mode.
   **Yearly IO rows** — Right before the post-processing phase, if every data row in `psrio_commands.csv` has the same `pathname`, `n_years` − 1 copies of local CSV/Parquet and invalid rows are appended, grouped by year. `tbl`-only rows are not copied; mixed rows are copied without `tbl` or `case_id`. The same `ANO INICIAL` check applies. Each clone folder must already exist and contain the `.hdr`/`.bin` of every copied row's `file` and spawned files, including rows with invalid commands; otherwise the folder's run aborts before any rows are written. This is independent of the cloud expansion and applies to each listed folder in batch mode.
3. **Post-processing phase** — CSV/Parquet rows load the local SDDP study and binary files and apply resolution-aware temporal aggregation. A `tbl` row requires `case_id`: a Databricks serverless job downloads that case's HDR/BIN files to Databricks, reads them unfiltered and stages data for insertion by the SQL warehouse, without downloading them to the PC. `tbl`-only rows do not load a local study. Missing Cloud results abort `tbl`; missing local files are skipped for CSV/Parquet. If a local `pathname` folder fails to load as a study (for example, a yearly clone folder that has only `sddp.dat` and downloaded results), the study of the nearest sibling folder that loads, with the year replaced by the folder's `ANO INICIAL` − 1…`n_years` − 1, is used for agent names, codes and the generator-bus mapping. `InitialYear` comes from the folder's own `sddp.dat`. If no such sibling loads (or `n_years` is 1), that folder's run aborts with an error.

### Key Input Files (expected in output folder)

| File | Format |
| --- | --- |
| `psrcloud_commands.csv` | `command, version, optimized, memory_per_process_ratio, number_of_processes, psr_study_path, parent_id, id, output_files, extensions` (`memory_per_process_ratio`: `2:1` or `4:1`; `number_of_processes`: `64`, `128`, `192`, or `256`, default `128` when empty or invalid; `extensions`: `;`-separated subset of `dat`, `hdr`, `bin`, or empty) |
| `psrio_commands.csv` | `command, psr_study_path, levels, spawn, file, agents[, case_id]` (`command`: `parquet`, `csv`, `tbl`, or a `;`-separated combination such as `csv;tbl`; `tbl` requires a positive PSR Cloud `case_id`; other values skip the row) |

### Levels Grammar (temporal aggregation tokens)

| Token | Removes from groupby | Notes |
| --- | --- | --- |
| `Y` | year | Combines matching rows across study folders using the output's sum/mean operation; leaves `year = 1`. Means weight each folder equally. |
| `M` | month | |
| `D` | day | Only present for hourly resolution |
| `H` | hour | Only present for hourly resolution |
| `B` | hour (hourly); block (block resolution) | Hourly: replaces `hour` with `block` and aggregates within daily blocks `M` (0-7), `D` (8-17), `N` (18-23), defined in `PSRTools.Parameters.HOUR_BLOCKS`; takes precedence over `H`. Block resolution: aggregates all blocks as before. |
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
- `README.txt` — Plain-text description of every report file saved in the run.
  For each file, it gives a plain-language summary of its contents (for
  `EnergyOutputs`, `Sales`, `coster`, and `cmgbus` reports; texts in
  `REPORT_DESCRIPTIONS` in `PSRTools/Readme.py`), then lists the units, source
  SDDP files, study folders, index columns, and applied levels, plus the
  `genName`/`busName` (or other agent name) for every column code. Units come
  from each result file's header and are adjusted for any scaling (for example,
  `MWh` ÷ 1000 becomes `GWh`). Rewritten after each IO phase that saves at least
  one report.

Both formats append rows from all study folders targeting the same output
filename within a run, aligning columns by agent code even when folders contain
different agents. When levels include `Y` (alone or combined, such as `YMDH`),
matching rows are instead summed or averaged across folders according to the
output's operation, leaving only `year = 1`. Averages weight each folder's result
equally, regardless of its number of original observations. Other index levels
remain separate unless removed by the requested aggregation tokens.
CSV and Parquet outputs are rebuilt at the start of each run. Databricks
tables instead replace only the rows for the source PSR Cloud case ID in each
requested table.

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
parent instead. A `folders.csv` file is required with the header `Folder,Cloud,IO`
or `Folder,Cloud,IO,n_years`. For example:

```csv
Folder,Cloud,IO,n_years
#DisabledFolder,1,1,
CloudOnly,1,0,3
IOOnly,0,1,
BothPhases,1,1,2
```

`Cloud=1` runs `psrcloud_commands.csv`; `IO=1` runs `psrio_commands.csv`.
When both are enabled, a folder's IO phase starts only after all of that folder's
Cloud commands (including downloads) finish. It does not wait for other folders.
A `0` skips that phase entirely and leaves its child command CSV untouched.
Both flags must be `0` or `1`; rows with both disabled are reported and skipped.
`n_years` is the folder's total number of yearly cases, including the seed. It is
used for the yearly clones, the yearly IO rows, and the seed-study lookback, which
searches `n_years` − 1 earlier years. The value must be blank (default `7`) or a
whole number from `1` to `20`. `1` runs the seed only. Any other value is an
invalid row. Without the column, `7` is used. Single-folder mode never
clones (`1`). Each row
must have as many fields as the header.
Relative folder paths resolve against the selected parent; absolute paths
are also accepted. Blank lines and lines starting with `#` after trimming whitespace
are silently ignored.

Before any batch job starts, the program reads the parent command CSV for each
phase enabled anywhere in the list. A missing required parent CSV stops the batch,
even if old child CSVs exist. Missing output folders are created. On **every batch
run**, enabled child command CSVs are overwritten, including any previous case IDs,
yearly clone rows, or manual edits. Parent CSVs are never rewritten by preparation.

For both Cloud and IO, `folders.csv` is the only source of destination folder names.
Each enabled folder receives every distinct row from that phase's parent template.
The component between the last two backslashes in `pathname` is ignored and can
be empty: `C:\models\baseline\2029` and `C:\models\\2029` both become
`C:\models\high\2029` for folder `high`. The year and all other fields stay
unchanged. Rows identical after substitution are written once, in first-seen
order. A single `RunDownload` template row therefore suffices for all folders.

Prepared folders are submitted in list order and run
concurrently, with their own inputs and output files. Duplicate paths are skipped.
All qualifying folders can run at once; completion order is not guaranteed.
Only listed folders are run; there is no automatic child-folder scan.
If the list file is missing or no entries qualify, an error is shown.
The toggle defaults to off and is available even without recent-folder history.
One execution log is written in the selected parent folder for the entire batch.
Log messages from concurrent folders may interleave. Invalid commands or file
access errors are reported with the affected folder; other jobs finish before
the batch displays the errors and exits unsuccessfully.

### Run from Android (remote companion)

The Android app mirrors the desktop flow. Local operations run on the Windows
PC; `tbl` processing runs on Databricks compute. The PC must satisfy the same
prerequisites as above, and PSR Cloud credentials must work there without an
interactive prompt when the Cloud phase is enabled.

1. On the PC, start the API server (options: `--host`, default `0.0.0.0`; `--port`, default `8765`):

   ```powershell
   python server.py
   ```

   It prints the server URL and a token. The token is created once in
   `~/.salidasddp_server_token`; delete that file to issue a new one. Allow
   `python.exe` through Windows Firewall when prompted.
2. Install the APK on the phone, open it, and enter the server URL and token.
   The phone must reach the PC on the same network or a VPN.
3. **Choose Folder** lists the PC's recent folders (the desktop picker's MRU
   history) and the **Run folders listed in folders.csv** toggle. Select a folder
   and tap **Use Selected**, double-tap it, or tap **Browse New…** to navigate the
   PC's drives (**Go to…** accepts any path, including UNC shares).
4. The **Run** screen streams the run's log until it finishes; a failure shows
   the same error text as the desktop dialog. From **Choose Folder**, tap
   **View README** on the latest run to read its `README.txt`; batch runs show
   the reports from each listed folder. Closing the app does not stop the run,
   and the latest run is shown when the app reopens.

The server accepts one run at a time; starting another returns HTTP 409 and the
app opens the active run. Runs write the usual `salidasSDDP<timestamp>.log` in
the selected folder and update the MRU history. The latest run's last 10,000
log lines are kept in memory. Runs cannot be cancelled from the app.

### List recent PSR Cloud cases

```powershell
python psrcloud_list_cases.py [-d DAYS] [-o OUTPUT] [-w | -wo]
```

Writes `case_id,case_name,execution_date` (header included, newest first) for SDDP
cases with status `SUCCESS` whose execution date falls within the last `DAYS` × 24
hours (default `1`; `-d 2` = last 48 hours). `-w` also includes cases with status
`WARNING` (finished with warnings); `-wo` lists only those. The two options are
mutually exclusive. `execution_date` is the PSR Cloud start
time (`YYYY-MM-DD HH:MM`). Default output: `psrcloud_cases.csv` in the current
directory. Uses `psr.cloud` (`psr.factory` has no PSR Cloud API).

### Build standalone executable

```powershell
python build.py
```

Produces `dist/main.exe` (one-file PyInstaller bundle with `psr.factory` binaries embedded).

### Build the Android APK

Requires JDK 17 and an Android SDK with `platforms;android-37.2` and
`build-tools;36.0.0`, referenced by `sdk.dir` in `android/local.properties` or by
`ANDROID_HOME`.

```powershell
cd android
$env:JAVA_HOME = "<path to JDK 17>"
.\gradlew.bat assembleDebug testDebugUnitTest lintDebug
```

Produces `android/app/build/outputs/apk/debug/salidaSDDP-debug.apk` (debug-signed;
install with `adb install` or by opening it on the phone). Toolchain: AGP 9.5.3,
Gradle 9.8.1 (the newest Gradle fully supported by Kotlin 2.5.0), Compose BOM
2026.12.00, minSdk 26, compileSdk 37.2, targetSdk 37.

Only build or replace the APK when explicitly requested. Code changes and commits
alone do not trigger an APK update.

## Key Constraints

- **Windows-only**: Uses `ctypes.windll` for short-path conversion and MessageBox dialogs.
- **Paths must be absolute** in both CSV command files; validated at parse time.
- **PSR Cloud polling**: 60s sleep loop with 30-min status log interval; no configurable timeout.
- **Threading**: All cloud commands (`Run`, `Download`, `RunDownload`) execute in threads sharing a single `psr.cloud.Client`. `SUBMISSION_LOCK` in `PSRTools/PSRCloudCase.py` serializes `run_case` calls; status polling and downloads stay concurrent.
- **PSR Factory access**: Folder workers share a lock around SDK calls and native object reads; cloud work and non-SDK post-processing can still run concurrently.
- **Hardcoded passkey path**: `C:\PSR\passkey.txt`.
- **Command CSV encoding**: UTF-8 (with or without BOM), falling back silently to Latin-1.
- **No CLI arguments**: Commands are configured via CSV files in the selected folder; optional Databricks connection settings use environment variables and SDK authentication (`server.py` only takes `--host`/`--port`; `psrcloud_list_cases.py` takes `-d`/`-o`/`-w`/`-wo`).
- **Remote API security**: `server.py` serves plain HTTP authenticated with a bearer token; expose it only on trusted networks or a VPN.
- **Remote run output**: `server.py` permanently routes `sys.stdout`/`sys.stderr` so output from any thread (including `psr.cloud` log handlers) reaches the active run's log; HTTP request logs go to the console only.
- **Short-path conversion**: Converts only the parent directory to 8.3 format; final folder name is preserved verbatim. Relative paths and failed conversions raise an error instead of redirecting downloads to the working directory.

## Pending / Inferred TODOs

1. **`test.ipynb` / `test0.ipynb`** — Exploratory notebooks present but not integrated into any test suite.
2. ~~**No automated tests**~~ — Basic `pytest` test suite added under `tests/`.
3. ~~**`Download` command runs on main thread**~~ — Now threaded like `Run`/`RunDownload`.
4. ~~**MRU history file**~~ — `load_history()` now prunes entries pointing to non-existent directories.
5. ~~**`get_bus_agents` silent empty mapping**~~ — `get_bus_agents` now skips plants without a bus mapping.
6. ~~**`levels` field parsing**~~ — Validation added; invalid characters now raise `ValueError`.
7. **Android companion** — No run cancellation or background completion notifications (the app polls only while the Run screen is visible), and only a debug-signed APK is built (no release signing config).
8. **Yearly clones not fully tested** (`PSRTools/SeedDeck.py`, commit `9604a65`) — Likely places to debug:
   - **Clone uploads**: never run against PSR Cloud with the seed's temporarily rewritten `sddp.dat`. Check that each clone case starts with the right `ANO INICIAL`.
   - **Seed `sddp.dat` restore**: if the process is force-closed during a clone upload, the seed keeps that clone's year. Errors inside the program still restore it.
   - **Invalid `psrio_commands.csv` commands**: rows such as `ncsv;nparquet` are copied to the clone years but skipped during processing, so no reports are produced for them.
   - **IO expansion timing**: if the IO phase starts before the downloads have put the `.hdr`/`.bin` files in every clone folder, the expansion aborts and lists the missing files.
