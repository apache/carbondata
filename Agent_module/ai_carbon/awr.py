"""Use the required AWR core and capture its SQLite state consistently.

This module deliberately never writes SQL to an AWR database. Domain writes must
go through the installed AWR CLI (or its MCP service).
"""
from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time
from typing import Iterator

from ..runtime import AWRError, AWRRuntime

APPLICATION_ID = 0x41575231
MAX_SCHEMA_VERSION = 14


def encode_value(value):
    """Preserve SQLite BLOBs and non-finite REALs in otherwise plain JSON rows."""
    if isinstance(value, bytes):
        return {"$blob": base64.b64encode(value).decode("ascii")}
    if isinstance(value, float) and not math.isfinite(value):
        return {"$float": repr(value)}
    return value


def decode_value(value):
    if isinstance(value, dict) and "$blob" in value:
        return base64.b64decode(value["$blob"], validate=True)
    if isinstance(value, dict) and "$float" in value:
        return float(value["$float"])
    return value


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class AWRSnapshot:
    """A private SQLite backup; valid only inside AWRMetadata.snapshot()."""

    def __init__(self, connection: sqlite3.Connection, project: Path):
        self.connection = connection
        app_id = connection.execute("PRAGMA application_id").fetchone()[0]
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        if app_id != APPLICATION_ID:
            raise AWRError("state.db is not owned by AWR")
        if not 1 <= version <= MAX_SCHEMA_VERSION:
            raise AWRError(f"unsupported AWR schema {version}; supported: 1..{MAX_SCHEMA_VERSION}")
        result = connection.execute("PRAGMA quick_check").fetchone()[0]
        if result != "ok":
            raise AWRError(f"AWR database integrity check failed: {result}")
        objects = [dict(zip(("type", "name", "table", "sql"), row)) for row in connection.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_schema "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        )]
        self.tables = {}
        for obj in objects:
            if obj["type"] == "table":
                name = obj["name"]
                cursor = connection.execute(f"SELECT * FROM {quote_identifier(name)} LIMIT 0")
                self.tables[name] = {
                    "columns": [column[0] for column in cursor.description],
                    "count": connection.execute(f"SELECT count(*) FROM {quote_identifier(name)}").fetchone()[0],
                }
        self.manifest = {
            "format": "awr-carbondata-snapshot", "format_version": 1,
            "source_project": str(project), "awr_application_id": app_id,
            "awr_schema_version": version,
            "captured_at": datetime.now(timezone.utc).isoformat(),
            "tables": self.tables, "sqlite_objects": objects,
            "scope": "All user tables in this project's .awr/state.db; external source files and host-private conversations are not included",
        }

    def rows(self) -> Iterator[tuple[str, int, str]]:
        for table in self.tables:
            cursor = self.connection.execute(f"SELECT * FROM {quote_identifier(table)}")
            for number, row in enumerate(cursor):
                yield table, number, json.dumps(
                    [encode_value(value) for value in row], ensure_ascii=False,
                    allow_nan=False, separators=(",", ":"),
                )


class AWRMetadata:
    """AWR is the authority; CarbonData snapshots are historical read models."""

    def __init__(self, project: str | Path, executable: str | None = None, timeout: float = 120):
        self.project = Path(project).resolve()
        self.executable = executable
        self.timeout = timeout

    def run(self, *arguments: str):
        """Run a native AWR command with its own validation and JSON response.

        No automatic retries: replaying a state-changing command may duplicate work.
        Arguments must be trusted just as when invoking the AWR CLI directly.
        """
        try:
            executable = self.executable or str(AWRRuntime().executable())
            result = subprocess.run(
                [executable, "--project", str(self.project), "--json", *arguments],
                capture_output=True, text=True, timeout=self.timeout, check=False,
                cwd=self.project,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise AWRError(f"could not run AWR: {exc}") from exc
        if result.returncode:
            raise AWRError(f"AWR exited {result.returncode}: {result.stderr.strip() or result.stdout.strip()}")
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as exc:
            raise AWRError("AWR returned a non-JSON response") from exc

    @contextmanager
    def snapshot(self) -> Iterator[AWRSnapshot]:
        """SQLite backup API includes committed WAL data without modifying AWR.

        Slow CarbonData writes run against a private copy, so they do not keep
        the live database's read transaction open or hold back WAL checkpoints.
        """
        database = self.project / ".awr" / "state.db"
        if not database.is_file():
            raise AWRError(f"AWR state not found: {database}; initialize the project with awr first")
        with tempfile.TemporaryDirectory(prefix="awr-snapshot-") as temporary:
            source = sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=self.timeout)
            destination = sqlite3.connect(str(Path(temporary) / "snapshot.db"))
            try:
                deadline = time.monotonic() + self.timeout

                def progress(status, remaining, total):
                    if time.monotonic() > deadline:
                        raise AWRError("timed out capturing AWR state; no snapshot was published")

                source.backup(destination, pages=256, progress=progress)
                source.close()
                destination.execute("PRAGMA query_only=ON")
                yield AWRSnapshot(destination, self.project)
            except sqlite3.Error as exc:
                raise AWRError(f"could not snapshot AWR state: {exc}") from exc
            finally:
                source.close()
                destination.close()

    def export_carbondata(self, output: str | Path, *, sdk_jar: str | Path):
        from .carbondata import CarbonDataStore
        with self.snapshot() as snapshot:
            return CarbonDataStore(output, sdk_jar=sdk_jar).write(snapshot)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="AWR metadata integration and CarbonData snapshots")
    parser.add_argument("--project", default=".")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("inspect", help="inspect all AWR state tables without writing them")
    export = commands.add_parser("export", help="write a complete CarbonData metadata snapshot")
    export.add_argument("output")
    export.add_argument("--sdk-jar", required=True)
    native = commands.add_parser("run", help="delegate remaining arguments to the native awr CLI")
    native.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    metadata = AWRMetadata(args.project)
    try:
        if args.command == "run":
            arguments = args.arguments[1:] if args.arguments[:1] == ["--"] else args.arguments
            result = metadata.run(*arguments)
        elif args.command == "export":
            result = {"snapshot": str(metadata.export_carbondata(args.output, sdk_jar=args.sdk_jar))}
        else:
            with metadata.snapshot() as snapshot:
                result = snapshot.manifest
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except (AWRError, OSError, RuntimeError, ValueError) as exc:
        parser.exit(2, f"AWR integration error: {exc}\n")


if __name__ == "__main__":
    main()
