# Agent_module: AWR + CarbonData

## Core implementation: official AWR

The core engine is [AWR](https://github.com/originoneai/awr), installed as the
**required**, pinned dependency `originoneai-awr==0.8.1`. That upstream package
contains the native Rust `awr` and `awr-mcp` binaries. Agent_module uses those
unmodified binaries for source management, goals, tasks, dependencies, sessions,
claims, context compilation, checkpoints, evidence and events. It does not
implement a second metadata engine or fall back to an arbitrary `awr` on PATH.

```bash
# From the repository root; also installs the official AWR runtime.
python3 -m pip install -e Agent_module
python3 -m Agent_module --version
python3 -m Agent_module --help
```

The Python launcher requires Python 3.10+. Native platform availability follows
the [AWR installation guide](https://github.com/originoneai/awr#quickstart).
Unsupported platforms need a compatible upstream build; there is no Python-only
replacement. The source is consumed through the official binary distribution,
not copied into this repository. Upgrades require explicitly updating the pin,
reviewing the schema adapter, and rerunning native integration tests.

`runtime.py` locates the native payload inside the pinned distribution and
checks its version. On POSIX it replaces the launcher process, preserving native
signals, exit status and MCP framing; on Windows it waits for the native child.

### Native command line and MCP

The default module entry point accepts the full AWR command set and arguments:

```bash
python3 -m Agent_module --project /path/to/project init --goal "Deliver the project"
# Review the native init preview before accepting it.
python3 -m Agent_module --project /path/to/project init --goal "Deliver the project" --accept
python3 -m Agent_module --project /path/to/project status
python3 -m Agent_module --project /path/to/project session --help
python3 -m Agent_module --project /path/to/project context --help
```

The installed `carbon-agent` command is the same entry point. The native `awr`
and `awr-mcp` commands are also installed by the required dependency.
`Agent_module.ai_carbon` remains a Python compatibility namespace; its module
entry point now forwards native commands too.

Use `carbon-agent-mcp --project /absolute/project` to start the official MCP
server. Example host configuration (the executable must be on the host's PATH):

```json
{
  "mcpServers": {
    "carbon-agent": {
      "command": "carbon-agent-mcp",
      "args": ["--project", "/absolute/project"]
    }
  }
}
```

Python callers can use the same core with structured JSON results:

```python
from Agent_module import AWRMetadata, AWRRuntime

metadata = AWRMetadata("/absolute/project")
status = metadata.run("status")
native_binary = AWRRuntime().executable()
```

The adapter invokes the pinned native binary with `--project <project> --json`.
AWR owns all domain writes and validates revisions, claims and transactions.
Commands are not automatically retried; a timeout may follow a committed write.
An explicit `AWRMetadata(..., executable=...)` override is available for tests
or separately reviewed custom builds. It bypasses the packaged runtime lookup.

### CarbonData extension boundary

The only added command namespace is `carbondata`. Its arguments follow that
prefix, leaving AWR's own argument parser and commands intact:

```bash
python3 -m Agent_module carbondata --project /path/to/project inspect
```

CarbonData stores immutable historical snapshots. AWR retains its SQLite
transaction database; a runtime write and a later export are separate operations.
The previous ZIP implementation and Web viewer have been removed. Existing
historical development archives are not runtime dependencies.

### Store all recorded AWR metadata in CarbonData

Requirements: a compatible Java runtime, `pyjnius`, and the assembled CarbonData
SDK JAR. The SDK build is documented in
[CarbonData SDK guide](../docs/sdk-guide.md). From the repository root, the
assembled SDK is normally `sdk/sdk/target/carbondata-sdk.jar`.

```bash
python3 -m pip install -e "Agent_module[carbondata]"
python3 -m Agent_module carbondata --project /path/to/project export \
  /path/to/carbon-history --sdk-jar /path/to/carbondata-sdk.jar
```

Or use the API:

```python
from Agent_module import AWRMetadata
from Agent_module import CarbonDataStore

metadata = AWRMetadata("/path/to/project")
directory = metadata.export_carbondata(
    "/path/to/carbon-history", sdk_jar="/path/to/carbondata-sdk.jar"
)
store = CarbonDataStore(
    "/path/to/carbon-history", sdk_jar="/path/to/carbondata-sdk.jar"
)
sessions = store.read_table(directory.name, "sessions")
```

Each export gets a new snapshot ID and contains:

```text
<snapshot-id>/
  manifest.json      # source schema, table columns/counts, file checksums
  data/
    *.carbondata    # actual CarbonData SDK output
    *.carbonindex
```

The SQLite backup API captures committed WAL data consistently. Export runs
against a private backup rather than holding the live database open throughout
CarbonData encoding. All user tables are included, including empty tables in
the manifest and derived search tables. The inspected AWR schema 14 contains
56 tables. Schema versions 1–14 and AWR's application identifier are checked;
future versions require reviewing the adapter's compatibility first.

The CarbonData schema uses `table_name STRING`, `row_number LONG`, and
`payload_json VARCHAR`. The payload stores the original row values in manifest
column order. BLOBs use tagged base64, non-finite REALs use tagged strings, and
NULLs remain JSON null. VARCHAR supports long checkpoints and context payloads.
Payload fields are not individually typed CarbonData columns; domain-specific
analytical projections can be added separately. `read_table()` currently scans
the snapshot and materializes one table in memory.

Files are published only after SDK close succeeds, all source rows are consumed,
and output checksums are recorded. Failed exports remove staging directories.
Readers verify checksums. No JSON/ZIP fallback masquerades as CarbonData when
the SDK is absent. Configure the JAR before starting another JVM in the same
Python process.

Scope is all data **already recorded in the selected project's `.awr/state.db`**.
Host-private conversations, referenced artifact bodies, Markdown/YAML source
files, other projects, per-user Hub state, and remote Team/PostgreSQL state are
not captured. AWR does not reconstruct conversations it never received. This
integration does not yet migrate historical archive contexts/conversations into AWR,
replace SQLite, or restore CarbonData snapshots into a running AWR project.
Treat snapshots with the same access controls as the original project state.

### Validate the integration

From the repository root:

```bash
python3 -m pytest Agent_module/tests -q
CARBONDATA_SDK_JAR=/path/to/carbondata-sdk.jar \
  python3 -m pytest Agent_module/tests/test_awr.py -q
```

The normal suite checks synthetic SQLite/WAL fidelity, delegation, failure
cleanup and integrity checks with an explicitly fake test codec. The opt-in
SDK test verifies real CarbonData write/read, including a long Unicode payload
and binary data; it is skipped without `CARBONDATA_SDK_JAR`. Native tests execute the required official runtime: reviewed initialization,
ready queue, session claim, context compilation, checkpoint, session end, and
MCP initialize/tools discovery. They use temporary project and Hub directories
and disable local web startup. Tests require installing the module with its
dependencies first. The pinned binary identifies itself as AWR 0.8.1
(build `57991149`); schema compatibility was also reviewed against upstream
source commit `6fb6055a76e57e7ad89c367c82887740aa2da16e`.
