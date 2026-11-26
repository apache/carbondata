"""Bridge tests use synthetic SQLite state; the SDK round trip is opt-in."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess

import pytest

from Agent_module.ai_carbon.awr import APPLICATION_ID, AWRError, AWRMetadata, decode_value
from Agent_module.ai_carbon.carbondata import CarbonDataStore


@pytest.fixture
def project(tmp_path):
    (tmp_path / ".awr").mkdir()
    connection = sqlite3.connect(tmp_path / ".awr/state.db")
    connection.execute(f"PRAGMA application_id={APPLICATION_ID}")
    connection.execute("PRAGMA user_version=14")
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute('CREATE TABLE "agent records" (id TEXT, payload TEXT, data BLOB, cost REAL, missing TEXT)')
    connection.execute('INSERT INTO "agent records" VALUES (?,?,?,?,?)',
                       ("agent-1", "中文\n" + "x" * 40000, b"\x00\xff", float("inf"), None))
    connection.execute("CREATE TABLE empty_table (id INTEGER)")
    connection.commit()
    yield tmp_path, connection
    connection.close()


def test_snapshot_includes_committed_wal_and_preserves_values(project):
    path, live = project
    with AWRMetadata(path).snapshot() as snapshot:
        # Live writes after capture must not leak into this snapshot.
        live.execute('INSERT INTO "agent records" (id) VALUES (?)', ("agent-2",))
        live.commit()
        table, number, payload = next(snapshot.rows())
        assert table == "agent records" and number == 0
        values = [decode_value(value) for value in json.loads(payload)]
        assert values == ["agent-1", "中文\n" + "x" * 40000, b"\x00\xff", float("inf"), None]
        assert snapshot.manifest["tables"][table]["count"] == 1
        assert snapshot.manifest["tables"]["empty_table"]["count"] == 0
    assert live.execute('SELECT count(*) FROM "agent records"').fetchone()[0] == 2


def test_missing_database_is_not_created(tmp_path):
    with pytest.raises(AWRError, match="state not found"):
        with AWRMetadata(tmp_path).snapshot():
            pass
    assert not (tmp_path / ".awr").exists()


@pytest.mark.parametrize("pragma,value,message", [
    ("application_id", 42, "not owned"),
    ("user_version", 15, "unsupported AWR schema"),
])
def test_reject_incompatible_database(project, pragma, value, message):
    path, live = project
    live.execute(f"PRAGMA {pragma}={value}")
    with pytest.raises(AWRError, match=message):
        with AWRMetadata(path).snapshot():
            pass


def test_native_cli_delegation_uses_arguments_not_shell(project, monkeypatch):
    path, _ = project
    observed = []

    def run(arguments, **kwargs):
        observed.append((arguments, kwargs))
        return subprocess.CompletedProcess(arguments, 0, '{"ok":true}', "")

    monkeypatch.setattr(subprocess, "run", run)
    assert AWRMetadata(path, executable="awr").run("session", "checkpoint", "--summary", "$(false)") == {"ok": True}
    arguments, kwargs = observed[0]
    assert arguments == ["awr", "--project", str(path), "--json", "session", "checkpoint", "--summary", "$(false)"]
    assert not kwargs.get("shell")


@pytest.mark.parametrize("returncode,stdout,stderr", [(2, "", "revision conflict"), (0, "not JSON", "")])
def test_native_errors_are_not_retried(project, monkeypatch, returncode, stdout, stderr):
    calls = []

    def run(arguments, **kwargs):
        calls.append(arguments)
        return subprocess.CompletedProcess(arguments, returncode, stdout, stderr)

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(AWRError):
        AWRMetadata(project[0], executable="awr").run("status")
    assert len(calls) == 1


class FakeSDK:
    """Test-only codec; never used by production as a CarbonData substitute."""
    fail = False

    def __init__(self, jar):
        pass

    def write(self, path, rows):
        path.mkdir()
        (path / "test.carbondata").write_text(json.dumps(list(rows)), encoding="utf-8")
        if self.fail:
            raise RuntimeError("simulated SDK failure")

    def read(self, path):
        yield from json.loads((path / "test.carbondata").read_text(encoding="utf-8"))


def test_snapshot_publication_roundtrip_and_corruption(project, tmp_path, monkeypatch):
    monkeypatch.setattr("Agent_module.ai_carbon.carbondata.CarbonSDK", FakeSDK)
    store = CarbonDataStore(tmp_path / "carbon", sdk_jar="unused-test.jar")
    with AWRMetadata(project[0]).snapshot() as snapshot:
        first = store.write(snapshot)
        second = store.write(snapshot)
    assert first != second and first.exists()
    rows = store.read_table(first.name, "agent records")
    assert rows[0]["data"] == b"\x00\xff"
    assert rows[0]["payload"].startswith("中文\n")
    assert store.read_table(first.name, "empty_table") == []
    (first / "data/test.carbondata").write_text("corrupt")
    with pytest.raises(AWRError, match="checksum"):
        store.read_table(first.name, "agent records")


def test_failed_sdk_write_is_not_published(project, tmp_path, monkeypatch):
    monkeypatch.setattr("Agent_module.ai_carbon.carbondata.CarbonSDK", FakeSDK)
    monkeypatch.setattr(FakeSDK, "fail", True)
    store = CarbonDataStore(tmp_path / "carbon", sdk_jar="unused-test.jar")
    with AWRMetadata(project[0]).snapshot() as snapshot:
        with pytest.raises(RuntimeError, match="simulated"):
            store.write(snapshot)
    assert list(store.root.iterdir()) == []


def test_missing_sdk_never_publishes_fake_carbondata(project, tmp_path):
    store = CarbonDataStore(tmp_path / "carbon", sdk_jar=tmp_path / "missing.jar")
    with AWRMetadata(project[0]).snapshot() as snapshot:
        with pytest.raises(AWRError, match="JAR not found"):
            store.write(snapshot)
    assert not store.root.exists()


def test_reject_snapshot_path_traversal(tmp_path):
    store = CarbonDataStore(tmp_path, sdk_jar="unused")
    with pytest.raises(ValueError):
        store.manifest("../outside")


@pytest.mark.skipif(not os.environ.get("CARBONDATA_SDK_JAR"), reason="requires real CarbonData SDK JAR, Java and pyjnius")
def test_real_carbondata_sdk_roundtrip(project, tmp_path):
    store = CarbonDataStore(tmp_path / "real-carbon", sdk_jar=os.environ["CARBONDATA_SDK_JAR"])
    with AWRMetadata(project[0]).snapshot() as snapshot:
        directory = store.write(snapshot)
    rows = store.read_table(directory.name, "agent records")
    assert len(rows) == 1
    assert rows[0]["payload"] == "中文\n" + "x" * 40000
    assert rows[0]["data"] == b"\x00\xff"
    assert rows[0]["missing"] is None
