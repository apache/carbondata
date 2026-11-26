"""Immutable AWR metadata snapshots written by the real CarbonData Java SDK."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
from uuid import uuid4

from .awr import AWRError, AWRSnapshot, decode_value


COLUMNS = ["table_name", "row_number", "payload_json"]


class CarbonSDK:
    """Lazy JVM bridge; legacy ZIP archive users need no Java dependencies."""

    def __init__(self, jar: str | Path):
        jar = Path(jar).resolve()
        if not jar.is_file():
            raise AWRError(f"CarbonData SDK JAR not found: {jar}")
        try:
            import jnius_config
            if not jnius_config.vm_running:
                jnius_config.add_classpath(str(jar))
            from jnius import autoclass
            self.writer_class = autoclass("org.apache.carbondata.sdk.file.CarbonWriter")
            self.reader_class = autoclass("org.apache.carbondata.sdk.file.CarbonReader")
            self.list_class = autoclass("java.util.ArrayList")
        except Exception as exc:
            raise AWRError(
                "CarbonData SDK unavailable. Install pyjnius and a compatible Java runtime, "
                "supply the built carbondata-sdk.jar, and configure it before starting the JVM. "
                f"Details: {exc}"
            ) from exc

    def array(self, values):
        result = self.list_class()
        for value in values:
            result.add(str(value))
        return result.toArray()

    def write(self, path: Path, rows) -> None:
        try:
            writer = (self.writer_class.builder().outputPath(str(path))
                      .withCsvInput('[{"table_name":"string"},{"row_number":"long"},{"payload_json":"string"}]')
                      .withTableProperty("long_string_columns", "payload_json")
                      .writtenBy("Agent_module.awr").build())
            try:
                for row in rows:
                    writer.write(self.array(row))
            finally:
                writer.close()
        except Exception as exc:
            raise AWRError(f"CarbonData SDK write failed: {exc}") from exc

    def read(self, path: Path):
        try:
            reader = (self.reader_class.builder().withFolder(str(path))
                      .projection(COLUMNS).build())
            try:
                while reader.hasNext():
                    row = reader.readNextRow()
                    yield str(row[0]), int(row[1]), str(row[2])
            finally:
                reader.close()
        except Exception as exc:
            raise AWRError(f"CarbonData SDK read failed: {exc}") from exc


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class CarbonDataStore:
    """Each export publishes a new complete directory; existing snapshots survive.

    Payloads are lossless JSON arrays inside a CarbonData VARCHAR column. Table
    and row number remain independent columns for filtering and ordering. This
    generic schema preserves all AWR tables without coupling to domain changes.
    """

    def __init__(self, root: str | Path, *, sdk_jar: str | Path):
        self.root = Path(root).resolve()
        self.sdk_jar = sdk_jar

    def write(self, snapshot: AWRSnapshot) -> Path:
        sdk = CarbonSDK(self.sdk_jar)
        self.root.mkdir(parents=True, exist_ok=True)
        snapshot_id = uuid4().hex
        temporary = Path(tempfile.mkdtemp(prefix=".pending-", dir=self.root))
        target = self.root / snapshot_id
        counts = {table: 0 for table in snapshot.tables}

        def rows():
            for table, number, payload in snapshot.rows():
                counts[table] += 1
                yield table, number, payload

        try:
            sdk.write(temporary / "data", rows())
            if counts != {name: info["count"] for name, info in snapshot.tables.items()}:
                raise AWRError("snapshot row counts changed during export")
            files = {str(path.relative_to(temporary)): _hash(path)
                     for path in (temporary / "data").rglob("*") if path.is_file()}
            if not any(name.endswith(".carbondata") for name in files):
                raise AWRError("CarbonData SDK produced no .carbondata files")
            manifest = {**snapshot.manifest, "snapshot_id": snapshot_id,
                        "storage": "apache-carbondata", "carbon_columns": COLUMNS,
                        "files_sha256": files}
            (temporary / "manifest.json").write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8",
            )
            os.rename(temporary, target)
            return target
        finally:
            if temporary.exists():
                shutil.rmtree(temporary)

    def manifest(self, snapshot_id: str) -> dict:
        if len(snapshot_id) != 32 or any(c not in "0123456789abcdef" for c in snapshot_id):
            raise ValueError("snapshot ID must be a lowercase UUID hex string")
        directory = self.root / snapshot_id
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        if (manifest.get("format") != "awr-carbondata-snapshot" or manifest.get("format_version") != 1
                or manifest.get("storage") != "apache-carbondata" or manifest.get("snapshot_id") != snapshot_id):
            raise AWRError("unsupported CarbonData snapshot manifest")
        actual = {str(path.relative_to(directory)) for path in (directory / "data").rglob("*") if path.is_file()}
        if actual != set(manifest["files_sha256"]):
            raise AWRError("snapshot data file set differs from its manifest")
        for name, expected in manifest["files_sha256"].items():
            path = (directory / name).resolve()
            if not path.is_relative_to(directory.resolve()) or not path.is_file() or _hash(path) != expected:
                raise AWRError(f"snapshot file missing or checksum mismatch: {name}")
        return manifest

    def read_table(self, snapshot_id: str, table: str) -> list[dict]:
        """Read one table, preserving original column order and SQLite values."""
        manifest = self.manifest(snapshot_id)
        if table not in manifest["tables"]:
            raise KeyError(table)
        columns = manifest["tables"][table]["columns"]
        sdk = CarbonSDK(self.sdk_jar)
        rows = []
        for table_name, number, payload in sdk.read(self.root / snapshot_id / "data"):
            if table_name == table:
                values = [decode_value(value) for value in json.loads(payload)]
                if len(values) != len(columns):
                    raise AWRError(f"invalid column count in {table}")
                rows.append((number, dict(zip(columns, values))))
        rows.sort(key=lambda row: row[0])
        expected = manifest["tables"][table]["count"]
        if len(rows) != expected or any(number != index for index, (number, _) in enumerate(rows)):
            raise AWRError(f"invalid row sequence or count in {table}")
        return [row for _, row in rows]
