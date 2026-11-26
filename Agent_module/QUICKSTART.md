# AWR + CarbonData Quickstart

Run installation and commands from the repository root:

```bash
python3 -m pip install -e Agent_module
```

Installation includes the pinned official AWR native runtime. Initialize your
project using its reviewed `init` workflow:

```bash
python3 -m Agent_module --version
python3 -m Agent_module --project /absolute/project init --goal "Deliver the project"
# Review the preview, then repeat with --accept.
```

Agent_module uses AWR for metadata writes and CarbonData for immutable historical snapshots.

Inspect the project's recorded metadata:

```bash
python3 -m Agent_module carbondata --project /absolute/project inspect
python3 -m Agent_module --project /absolute/project status
```

Use the public Python API:

```python
from Agent_module import AWRMetadata, CarbonDataStore

metadata = AWRMetadata("/absolute/project")
status = metadata.run("status")
```

Export a full metadata snapshot after installing `pyjnius` and building the
CarbonData SDK JAR (see [SDK guide](../docs/sdk-guide.md)):

```bash
python3 -m pip install -e "Agent_module[carbondata]"
python3 -m Agent_module carbondata --project /absolute/project export /path/to/history \
  --sdk-jar /path/to/carbondata-sdk.jar
```

Read it by the snapshot ID returned from export:

```python
store = CarbonDataStore("/path/to/history", sdk_jar="/path/to/carbondata-sdk.jar")
sessions = store.read_table("<snapshot-id>", "sessions")
```

AWR keeps its transactional SQLite database. Exports include all recorded user
tables in `.awr/state.db`, but not referenced file bodies, unrecorded host
conversations, or remote Team state. See [README](README.md) for storage details
and validation limits.

```bash
python3 -m pytest Agent_module/tests -q
```

The default command line is AWR itself. The installed `carbon-agent` command
is equivalent; `carbon-agent-mcp --project /absolute/project` runs the official
AWR MCP server. CarbonData-only arguments belong after the `carbondata` prefix.
