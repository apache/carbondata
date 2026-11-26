"""Verify the official AWR core, not a Python reimplementation of its state."""
from importlib import metadata
import json
import subprocess
import sys

import pytest

from Agent_module import AWRError, AWRMetadata, AWRRuntime
from Agent_module.runtime import AWR_VERSION


@pytest.fixture
def isolated_runtime(tmp_path, monkeypatch):
    monkeypatch.setenv("AWR_LOCAL_WEB", "0")
    monkeypatch.setenv("AWR_LOCAL_HOME", str(tmp_path / "hub"))
    project = tmp_path / "project"
    project.mkdir()
    return AWRMetadata(project)


def test_required_core_is_official_native_payload():
    assert metadata.version("originoneai-awr") == AWR_VERSION
    for command in ["awr", "awr-mcp"]:
        payload = AWRRuntime().executable(command)
        assert payload.is_file()
        assert payload.parent.name == "bin" and payload.parent.parent.name == "awr_binary"


def test_missing_core_has_install_guidance(monkeypatch):
    def missing(name):
        raise metadata.PackageNotFoundError(name)

    monkeypatch.setattr(metadata, "distribution", missing)
    with pytest.raises(AWRError, match="originoneai-awr==0.8.1"):
        AWRRuntime().executable()


def test_incompatible_core_is_rejected(monkeypatch):
    class Incompatible:
        version = "999.0.0"

    monkeypatch.setattr(metadata, "distribution", lambda name: Incompatible())
    with pytest.raises(AWRError, match="found 999.0.0"):
        AWRRuntime().executable()


def test_module_entry_preserves_native_commands_and_error_exit(isolated_runtime):
    prefix = [sys.executable, "-m", "Agent_module"]
    result = subprocess.run([*prefix, "--version"], capture_output=True, text=True, timeout=15)
    assert result.returncode == 0 and "awr 0.8.1" in result.stdout
    result = subprocess.run([*prefix, "session", "--help"], capture_output=True, text=True, timeout=15)
    assert result.returncode == 0 and "checkpoint" in result.stdout
    arguments = ["--no-such-native-flag"]
    direct = subprocess.run([str(AWRRuntime().executable()), *arguments], capture_output=True, timeout=15)
    gateway = subprocess.run([*prefix, *arguments], capture_output=True, timeout=15)
    assert gateway.returncode == direct.returncode != 0


def test_native_lifecycle_and_carbondata_snapshot(isolated_runtime):
    api = isolated_runtime
    preview = api.run("init", "--goal", "Verify native core")
    assert not (api.project / ".awr/state.db").exists()
    initialized = api.run("init", "--goal", "Verify native core", "--accept",
                          "--expected-preview", preview["preview"]["fingerprint"])
    assert initialized["initialized"]
    # Authoritative synthetic source; all runtime state writes stay in AWR.
    (api.project / ".awr/intake/work-ledger.yaml").write_text("""goals:
- id: G-1
  title: Verify native core
  status: active
  success_criteria: [Native lifecycle works]
work_items:
- id: W-1
  title: Verify native session lifecycle
  status: ready
  goal: G-1
  acceptance: [Session can checkpoint and end]
  next_action: Start the native session
""")
    ready = api.run("ready")
    assert ready["ready_total"] == 1
    start = api.run("session", "start", "--work", "W-1", "--agent", "fixture-agent",
                    "--provider", "fixture", "--model", "fixture", "--claim",
                    "--expected-revision", str(ready["project_revision"]))
    session = start["session"]["id"]
    context = api.run("context", "compile", "--work", "W-1", "--session", session)
    current = api.run("session", "show", session)
    checkpoint = api.run("session", "checkpoint", "--session", session,
                         "--context-hash", context["work_context"]["context_hash"],
                         "--digest", "Native lifecycle verified", "--next-action", "End session",
                         "--expected-project-revision", str(current["project_revision"]))
    assert checkpoint["ok"]
    # Native AWR distinguishes recorded caller context from independently
    # verified evidence. A successful checkpoint must not erase that boundary.
    assert checkpoint["checkpoint"]["context_hash"] == context["work_context"]["context_hash"]
    current = api.run("session", "show", session)
    ended = api.run("session", "end", "--session", session,
                    "--expected-revision", str(current["project_revision"]))
    assert ended["closed_claim_ids"] == [start["claim"]["id"]]
    with api.snapshot() as snapshot:
        assert len(snapshot.tables) == 56
        assert snapshot.tables["sessions"]["count"] == 1
        assert snapshot.tables["checkpoints"]["count"] == 1
        assert snapshot.tables["events"]["count"] >= 1


def test_native_mcp_gateway_preserves_jsonrpc(isolated_runtime):
    messages = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-11-25", "capabilities": {},
            "clientInfo": {"name": "agent-module-fixture", "version": "1"}}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
    ]
    script = "from Agent_module.runtime import mcp_main; raise SystemExit(mcp_main())"
    result = subprocess.run(
        [sys.executable, "-c", script, "--project", str(isolated_runtime.project)],
        input="".join(json.dumps(message) + "\n" for message in messages),
        capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr
    replies = {message["id"]: message for line in result.stdout.splitlines()
               if "id" in (message := json.loads(line))}
    assert replies[1]["result"]["serverInfo"]["name"] == "awr-mcp"
    assert replies[2]["result"]["tools"]
