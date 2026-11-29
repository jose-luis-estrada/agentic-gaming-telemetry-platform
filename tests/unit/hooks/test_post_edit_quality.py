import io
import json
import subprocess
from pathlib import Path
from types import ModuleType

import pytest


def test_commands_for_python_file(post_edit_quality: ModuleType, tmp_path: Path) -> None:
    f = tmp_path / "a.py"
    f.write_text("x = 1\n")
    p = str(f)
    assert post_edit_quality.commands_for(f, tmp_path) == [
        ["uv", "run", "ruff", "format", p],
        ["uv", "run", "ruff", "check", p],
        ["uv", "run", "mypy", p],
    ]


def test_commands_for_non_python_is_empty(post_edit_quality: ModuleType, tmp_path: Path) -> None:
    f = tmp_path / "a.md"
    f.write_text("hi\n")
    assert post_edit_quality.commands_for(f, tmp_path) == []


def test_commands_for_missing_file_is_empty(post_edit_quality: ModuleType, tmp_path: Path) -> None:
    assert post_edit_quality.commands_for(tmp_path / "nope.py", tmp_path) == []


def test_commands_for_outside_repo_is_empty(post_edit_quality: ModuleType, tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    f = tmp_path / "outside.py"
    f.write_text("x = 1\n")
    assert post_edit_quality.commands_for(f, repo) == []


def _stdin(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, f: Path) -> None:
    payload = {"tool_input": {"file_path": str(f)}, "cwd": str(tmp_path)}
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    monkeypatch.delenv("CLAUDE_PROJECT_DIR", raising=False)


def test_main_missing_uv_returns_1(
    post_edit_quality: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    f = tmp_path / "a.py"
    f.write_text("x = 1\n")
    _stdin(monkeypatch, tmp_path, f)
    monkeypatch.setattr("shutil.which", lambda _name: None)
    assert post_edit_quality.main() == 1
    assert "uv not found; run `make install`" in capsys.readouterr().err


def test_main_failing_command_returns_2(
    post_edit_quality: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    f = tmp_path / "a.py"
    f.write_text("x = 1\n")
    _stdin(monkeypatch, tmp_path, f)
    monkeypatch.setattr("shutil.which", lambda _name: "/usr/bin/uv")

    def fake_run(cmd: list[str], **_kw: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(cmd, 1, stdout="boom", stderr="")

    monkeypatch.setattr("subprocess.run", fake_run)
    assert post_edit_quality.main() == 2
    assert "boom" in capsys.readouterr().err
