# Databricks table output

`tbl` reads the requested HDR/BIN pair from a PSR Cloud case on Databricks
compute and writes its full contents to a wide Delta table. The HDR/BIN files
are downloaded temporarily on Databricks, never to the PC by `tbl`. It reads
all agents and original index dimensions without applying the `agents` filter,
`levels` aggregation, unit scaling, or hourly conversion. It preserves the
original header and the values exposed by PSR Factory; it is not a byte-for-byte
archive of the original BIN file.

Add a `case_id` column to `psrio_commands.csv`; every `tbl` row requires a
positive PSR Cloud case ID. Spawned files are read from that same case.
A `tbl`-only row can name an SDDP output not listed in the CSV/Parquet
mappings. Source filenames must contain only ASCII letters, digits, or
underscores. For example:

```csv
command,psr_study_path,levels,spawn,file,agents,case_id
tbl,C:\models\case\2029,Y,,cmgbus,Selected Agent,123456
csv;tbl,C:\models\case\2029,X,,gerter,,123456
```

In the first row, `Y` and `Selected Agent` do not affect the table. In the
second row, CSV keeps its normal local processing while `tbl` remains
unfiltered and uses the specified Cloud case. The pathname is retained as a
label for the table; a `tbl`-only row does not require that study or its
results locally and does not create local study metadata. The desktop currently
still reads `C:\PSR\passkey.txt` for every IO run, including `tbl`-only runs.

`tbl`-only rows are not expanded into yearly clones. For mixed rows, only the
CSV/Parquet portions are expanded, without copying the case ID. Add separate
`tbl` rows with the correct case IDs for other years. Existing enabled Cloud
`Download`/`RunDownload` commands are independent of `tbl` and still download
their results to the PC; leave those disabled if that is not desired.

## Setup

Install the optional dependencies into the Python environment running the app:

```powershell
python -m pip install -r requirements-databricks.txt
$env:DATABRICKS_HOST = "https://adb-511822412718373.13.azuredatabricks.net"
$env:DATABRICKS_WAREHOUSE_ID = "e93c9b49498c293b"
$env:DATABRICKS_PSR_SECRET_SCOPE = "salidasddp-psr"
```

Configure Databricks SDK authentication on the PC separately. For interactive
use, OAuth user sign-in through the Databricks CLI is supported; the CLI must
be on the application's `PATH`. See the [Databricks authentication
documentation](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/).

Before using this feature, confirm with PSR that your Factory license permits
the Databricks Linux compute environment and that its passkey works there.
Create a restricted Databricks secret scope (or use an existing one) containing
these keys:

| Secret key | Value |
| --- | --- |
| `psr-cloud-email` | PSR Cloud account email |
| `psr-cloud-pat` | PSR Cloud personal access token |
| `psr-factory-passkey` | Factory passkey valid for the compute environment |

For example, the following commands prompt for each value rather than placing
it in command history. Run them yourself; do not share the values in chat.
Skip scope creation if using an existing scope and set
`DATABRICKS_PSR_SECRET_SCOPE` accordingly.

```powershell
databricks secrets create-scope salidasddp-psr
databricks secrets put-secret salidasddp-psr psr-cloud-email
databricks secrets put-secret salidasddp-psr psr-cloud-pat
databricks secrets put-secret salidasddp-psr psr-factory-passkey
```

`put-secret` overwrites an existing key. Restrict scope access to authorized
users and grant the job's identity permission to read the secrets. Do not put
tokens or passkeys in command CSVs, source code, or notebook parameters.

The defaults are catalog `cat05_gplanificacion`, schema `mac`, and volume
`sddp`. Set `DATABRICKS_CATALOG`, `DATABRICKS_SCHEMA`, or `DATABRICKS_VOLUME`
to change them. The account needs `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`,
`SELECT` and `MODIFY` on the created tables, `READ VOLUME` and `WRITE VOLUME`
on the staging volume, permission to use the SQL warehouse, workspace notebook
permissions, and serverless jobs access. The compute needs outbound access to
PSR Cloud and the package source. Jobs install `psr-cloud==6.3.0` and
`psr-factory==5.0.0rc16` in their temporary environments; Factory is a
pre-release. Serverless jobs, storage and SQL warehouse use can incur charges.

## Tables and reruns

The source `cmgbus` becomes `cat05_gplanificacion.mac.sddp_cmgbus`. Tables
are created directly in the schema; folders are available only inside the
volume. Existing tables without the salidaSDDP ownership property are never
modified. Each successful write atomically replaces only the rows for the
PSR Cloud case ID in that table, leaving other cases intact. Previously written
local-test rows keyed by study path are not removed automatically.
Only tables requested in the current run are updated; rows in other tables
are not removed. Table schema changes and inserts from folder workers in the
same process are serialized; concurrent writers in other processes can still
encounter Databricks transaction conflicts, which are reported as errors.

Dimensions are named `dim__<original name>`. Agent columns start with
`agent__<original name>__`, followed by a stable suffix that distinguishes
case variants and repeated names. The table also includes the PSR Cloud case ID and study path,
units, and original row position in columns beginning `__sddp_`. The original
binary header and JSON lists of dimension and agent names are stored on the
row whose `__sddp_row` is zero. When different studies have different agents,
the table gains columns; agents absent from a study have null columns.

The app starts a temporary serverless notebook. It downloads the requested
pair to Databricks temporary storage, reads it there and stages Parquet and
header metadata in a unique directory in the volume. The SQL warehouse then
inserts the staged data. The notebook removes temporary HDR/BIN files on normal
completion and handled failures; abrupt termination can leave them until the
compute's temporary storage is reclaimed. Staging files are deleted after a
successful table write and otherwise left for inspection at the logged path.
The notebook is removed after a completed job; if job status is uncertain, it
is retained and its path is logged.
Full-resolution output can require substantial Databricks memory, temporary
storage, compute and table storage.

An end-to-end test of Cloud case 233061's `demxba` verified 8,760 rows,
141 agents, and the header and metadata against a fresh Cloud read on
Databricks. An earlier local-file test verified rerun behavior. Other cases
and Factory licensing on other compute environments remain unverified.
