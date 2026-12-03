import io
import json
from pathlib import Path
from types import ModuleType

import pytest


@pytest.mark.parametrize(
    ("command", "branch", "blocked"),
    [
        ("git commit -m x", "main", True),
        ("git commit --no-verify -m x", "feat/a", True),
        ("git push origin main", "feat/a", True),
        ("git push origin HEAD:main", "feat/a", True),
        ("git push", "main", True),
        ("git push -f origin feat/a:main", "feat/a", True),
        ("gh pr merge 1", "feat/a", True),
        ("cd sub && git commit -m x", "main", True),
        ("ls; git push origin main", "feat/a", True),
        ('bash -c "git commit -m x"', "main", True),
        ("git push origin HEAD", "main", True),
        ("git push -u origin HEAD", "main", True),
        ("git push origin @", "main", True),
        ("git push 2>&1", "main", True),
        ("git push origin 2>&1 | tail -5", "main", True),
        ("git push > /dev/null", "main", True),
        ("git push &> out.log", "main", True),
        ("git commit -m x", "feat/a", False),
        ("git push -u origin HEAD", "feat/a", False),
        ("git push origin feat/a 2>&1", "feat/a", False),
        ("git push -u origin feat/main-menu", "feat/main-menu", False),
        ("git log main..HEAD", "main", False),
        ("git diff main", "feat/a", False),
        ("git commit -m x", None, False),
        ("echo hello", "main", False),
        ("cat .env", "feat/a", True),
        ("grep KEY .env.local", "feat/a", True),
        ("source .env", "feat/a", True),
        ("cat infra/.env", "feat/a", True),
        ("cp .env /tmp/x", "feat/a", True),
        ("cp .env.example .env", "feat/a", False),
        ("cat .env.example", "feat/a", False),
        ("gh -R o/r pr merge 1", "feat/a", True),
        ("gh --repo o/r pr merge 1", "feat/a", True),
        ("gh --repo=o/r pr merge 1", "feat/a", True),
        ("gh api repos/o/r/pulls/1/merge -X PUT", "feat/a", True),
        ("gh api --method=PUT repos/o/r/pulls/1/merge", "feat/a", True),
        ("gh api repos/o/r/pulls/1", "feat/a", False),
        (
            "cat >> notes.md <<'EOF'\ngh pr merge 1\ngit push origin main\ncat .env\nEOF",
            "main",
            False,
        ),
        ("git commit -F - <<'EOF'\nmsg\nEOF", "main", True),
        (
            "git commit -m \"$(cat <<'EOF'\nmsg mentioning git push origin main\nEOF\n)\"",
            "feat/a",
            False,
        ),
        ("cat <<EOF\nx\nEOF\ngh pr merge 1", "feat/a", True),
        ("cat < .env", "feat/a", True),
        ("< .env cat", "feat/a", True),
        ("cat < .env.example", "feat/a", False),
        ("cat <<<EOF\ngit push origin main", "feat/a", True),
        ('cat <<< "word"\ngh pr merge 1', "feat/a", True),
        ("docker compose --env-file .env config", "feat/a", False),
        ("docker compose --env-file=.env up -d", "feat/a", False),
        ("echo $'a\\'b' ; cat .env", "feat/a", True),
        ("echo $'a\\'b' ; gh -R x/y pr merge 1", "feat/a", True),
        # Quoted prose that mentions a dotenv path is text, not a file read (M0 false positive).
        ('echo "path foo/.env.local is ignored"', "feat/a", False),
        ("printf '%s\\n' \"see docs/.env.local for details\" >> notes.md", "feat/a", False),
        ('echo "a" && printf "copy to infra/.env.prod later"', "feat/a", False),
        # Dotenv protections that must survive the text exemption.
        ('cat ".env"', "feat/a", True),
        ("cat 'foo/.env.local'", "feat/a", True),
        ('echo ".env"', "feat/a", True),
        ('echo "$(cat .env)"', "feat/a", True),
        ('echo "x `cat infra/.env.local` y"', "feat/a", True),
        ('ls "$(cat .env)"', "feat/a", True),
        ('bash -c "cat .env"', "feat/a", True),
        ("bash -c \"echo 'x' ; cat infra/.env\"", "feat/a", True),
        ('eval "cat infra/.env"', "feat/a", True),
        ('echo "cat infra/.env" | sh', "feat/a", True),
        ("cat .env.example .env", "feat/a", True),
        ('echo "path foo/.env.local is ignored"; cat .env', "feat/a", True),
        # Text that a substitution, subshell or variable can turn back into a command (PR #7 r1).
        ('$(echo "cat infra/.env")', "feat/a", True),
        ('x=$(printf "cat infra/.env"); $x', "feat/a", True),
        ('eval $(echo "cat infra/.env.local")', "feat/a", True),
        ('(echo "cat infra/.env") | sh', "feat/a", True),
        ('echo "cat infra/.env" > >(sh)', "feat/a", True),
        ('sh < <(echo "cat infra/.env")', "feat/a", True),
        ('printf -v c "cat infra/.env"; $c', "feat/a", True),
        ('printf -vc "cat infra/.env"; $c', "feat/a", True),
        # Groups, loops, $_ and spaced backticks (PR #7 r2): any non-text segment disables prose.
        ('{ :; echo "cat infra/.env"; } | sh', "feat/a", True),
        ('{\necho "cat infra/.env"\n} | sh', "feat/a", True),
        ('if :; then echo "cat infra/.env"; fi | sh', "feat/a", True),
        ('for _ in 1; do echo "cat infra/.env"; done | sh', "feat/a", True),
        ('echo "cat infra/.env"; $_', "feat/a", True),
        ('echo "cat infra/.env"; eval "$_"', "feat/a", True),
        ('x=` echo "cat infra/.env" `; $x', "feat/a", True),
        ('mkfifo f; sh < f & echo "cat infra/.env" > f', "feat/a", True),
        # A nested shell never gets the prose exemption (PR #7 r3).
        ("sh -c 'echo \"cat infra/.env\"' | sh", "feat/a", True),
        ("bash -c \"echo 'cat infra/.env'\" | bash", "feat/a", True),
        ("$(sh -c 'echo \"cat infra/.env\"')", "feat/a", True),
        ("bash -lc 'echo \"cat infra/.env\"' | bash", "feat/a", True),  # combined flags (PR #7 r4)
    ],
)
def test_evaluate(guard_bash: ModuleType, command: str, branch: str | None, blocked: bool) -> None:
    assert (guard_bash.evaluate(command, branch) is not None) is blocked


def test_reason_mentions_rule(guard_bash: ModuleType) -> None:
    assert "--no-verify" in guard_bash.evaluate("git commit --no-verify -m x", "feat/a")
    assert "branch protection" in guard_bash.evaluate("git push origin main", "feat/a")


def test_current_branch_outside_repo_is_none(guard_bash: ModuleType, tmp_path: Path) -> None:
    assert guard_bash.current_branch(tmp_path) is None


def test_main_blocks_with_exit_2(
    guard_bash: ModuleType, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    payload = {"tool_input": {"command": "gh pr merge 1"}, "cwd": "."}
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    assert guard_bash.main() == 2
    assert "gh pr merge" in capsys.readouterr().err
