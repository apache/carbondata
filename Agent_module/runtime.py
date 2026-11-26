"""The official AWR Rust runtime is the Agent module's required execution core.

Use the payload installed by the pinned upstream distribution, rather than an
unrelated executable found on PATH. Python adds no alternative domain engine.
"""
from __future__ import annotations

from importlib import metadata
from pathlib import Path
import os
import subprocess
import sys


AWR_DISTRIBUTION = "originoneai-awr"
AWR_VERSION = "0.8.1"


class AWRError(RuntimeError):
    """The required AWR core is unavailable or rejected an operation."""


class AWRRuntime:
    """Locate and launch the unmodified official CLI or MCP native executable."""

    def executable(self, command: str = "awr") -> Path:
        if command not in {"awr", "awr-mcp"}:
            raise ValueError(f"unsupported AWR executable: {command}")
        try:
            distribution = metadata.distribution(AWR_DISTRIBUTION)
        except metadata.PackageNotFoundError as exc:
            raise AWRError(
                f"Required AWR core is missing. Install Agent_module with its dependencies "
                f"or run: {sys.executable} -m pip install {AWR_DISTRIBUTION}=={AWR_VERSION}"
            ) from exc
        if distribution.version != AWR_VERSION:
            raise AWRError(f"AWR {AWR_VERSION} is required; found {distribution.version}")
        suffix = ".exe" if os.name == "nt" else ""
        payload = distribution.locate_file(f"awr_binary/bin/{command}{suffix}")
        payload = Path(payload).resolve()
        if not payload.is_file():
            raise AWRError(f"AWR native payload is missing: {payload}; reinstall {AWR_DISTRIBUTION}")
        return payload

    def launch(self, arguments: list[str], *, command: str = "awr") -> int:
        """Preserve native streams, exit status and process lifecycle.

        On POSIX, replace the launcher so MCP hosts send signals to AWR itself.
        Like the upstream launcher, Windows waits for the native child instead.
        """
        executable = self.executable(command)
        try:
            if os.name != "nt":
                os.execv(str(executable), [str(executable), *arguments])
            return subprocess.call([str(executable), *arguments])
        except OSError as exc:
            raise AWRError(f"could not launch AWR native core: {exc}") from exc
        except KeyboardInterrupt:
            return 130


def main(argv: list[str] | None = None) -> int:
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments[:1] == ["carbondata"]:
        from .ai_carbon.awr import main as carbondata_main
        carbondata_main(arguments[1:])
        return 0
    try:
        return AWRRuntime().launch(arguments)
    except AWRError as exc:
        print(f"Agent_module: {exc}", file=sys.stderr)
        return 2


def mcp_main() -> int:
    try:
        return AWRRuntime().launch(sys.argv[1:], command="awr-mcp")
    except AWRError as exc:
        print(f"Agent_module MCP: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
