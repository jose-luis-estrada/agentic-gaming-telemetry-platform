#!/usr/bin/env python3
"""Claude Code PostToolUse hook: format, lint and type-check edited Python files.

Exit 2 feeds the combined output back to the agent; exit 1 is a non-blocking
error. Runs under the host python3 (3.11), so keep it stdlib-only and 3.11-valid.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

TIMEOUT_SECONDS = 60
R_NO_UV = "post-edit hook: uv not found; run `make install`"


def commands_for(path: Path, repo_root: Path) -> list[list[str]]:
    if path.suffix != ".py" or not path.is_file():
        return []
    try:
        path.resolve().relative_to(repo_root.resolve())
    except ValueError:
        return []
    p = str(path)
    return [
        ["uv", "run", "ruff", "format", p],
        ["uv", "run", "ruff", "check", p],
        ["uv", "run", "mypy", p],
    ]


def main() -> int:
    try:
        payload = json.load(sys.stdin)
        file_path = payload["tool_input"]["file_path"]
    except (ValueError, KeyError, TypeError):
        return 0
    root = os.environ.get("CLAUDE_PROJECT_DIR") or payload.get("cwd") or os.getcwd()
    repo_root = Path(root)
    commands = commands_for(Path(file_path), repo_root)
    if not commands:
        return 0
    if shutil.which("uv") is None:
        print(R_NO_UV, file=sys.stderr)
        return 1
    failures: list[str] = []
    for cmd in commands:
        try:
            result = subprocess.run(
                cmd,
                cwd=repo_root,
                capture_output=True,
                text=True,
                timeout=TIMEOUT_SECONDS,
                check=False,
            )
        except (subprocess.TimeoutExpired, FileNotFoundError):
            print(R_NO_UV, file=sys.stderr)
            return 1
        if result.returncode != 0:
            failures.append(f"$ {' '.join(cmd)}\n{result.stdout}{result.stderr}")
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
