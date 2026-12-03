#!/usr/bin/env python3
"""Claude Code PreToolUse hook: block forbidden git/gh actions.

Convenience guardrail only; server-side branch protection is the real guard.
Runs under the host python3 (3.11), so keep it stdlib-only and 3.11-valid.
"""

from __future__ import annotations

import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

PROTECTED = "main"
SHELLS = {"bash", "sh", "zsh"}
OPERATORS = {";", "&", "&&", "|", "||", "|&", ";;", "(", ")"}
GIT_OPTS_WITH_VALUE = {"-C", "-c", "--git-dir", "--work-tree", "--namespace"}

R_COMMIT_MAIN = "git commit is not allowed on main; create a feature branch first."
R_NO_VERIFY = "--no-verify is not allowed; fix the failing hook instead of skipping it."
R_PUSH_MAIN = "pushing to main is not allowed; branch protection requires a pull request."
R_PR_MERGE = "gh pr merge is not allowed; merging is done by a human."
R_DOTENV = "reading .env files is not allowed; secrets stay out of the agent context."
GH_OPTS_WITH_VALUE = {"-R", "--repo", "--hostname"}
PUNCT = set("();<>|&")  # shlex punctuation_chars: tokens made only of these are operators
TEXT_COMMANDS = {"echo", "printf"}  # print their arguments; never open them as files
SUBSTITUTION = re.compile(r"\$\(|`")
WORD_SPLIT = re.compile(r"[\s;&|()<>'\"`$]+")


def _tokenize(command: str) -> list[str]:
    lexer = shlex.shlex(command.replace("\n", " ; "), posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    return list(lexer)


def _is_redirect(token: str) -> bool:
    return set(token) <= set("<>&") and ("<" in token or ">" in token)


def _segments(tokens: list[str]) -> list[list[str]]:
    segments: list[list[str]] = [[]]
    skip_target = False
    read_redirect = False
    for token in tokens:
        if skip_target:
            skip_target = False
            if read_redirect and _is_dotenv(token):
                segments[-1].append(token)  # keep dotenv input redirects visible
        elif token in OPERATORS:
            segments.append([])
        elif _is_redirect(token):
            if segments[-1] and segments[-1][-1].isdigit():
                segments[-1].pop()  # fd number, e.g. the 2 in 2>&1
            skip_target = True
            read_redirect = "<" in token
        else:
            segments[-1].append(token)
    return [s for s in segments if s]


def _push_destination(refspec: str) -> str:
    dest = refspec.lstrip("+").rsplit(":", 1)[-1]
    return dest.removeprefix("refs/heads/")


def _check_git(args: list[str], branch: str | None) -> str | None:
    i = 0
    while i < len(args) and args[i].startswith("-"):
        i += 2 if args[i] in GIT_OPTS_WITH_VALUE else 1
    if i >= len(args):
        return None
    sub, rest = args[i], args[i + 1 :]
    if sub not in {"commit", "push"}:
        return None
    if "--no-verify" in rest:
        return R_NO_VERIFY
    if sub == "commit":
        return R_COMMIT_MAIN if branch == PROTECTED else None
    positional = [a for a in rest if not a.startswith("-")]
    refspecs = positional[1:]
    if not refspecs:
        return R_PUSH_MAIN if branch == PROTECTED else None
    protected = {PROTECTED, "HEAD", "@"} if branch == PROTECTED else {PROTECTED}
    if any(_push_destination(r) in protected for r in refspecs):
        return R_PUSH_MAIN
    return None


def _is_dotenv(token: str) -> bool:
    base = token.rsplit("/", 1)[-1]
    return (base == ".env" or base.startswith(".env.")) and base != ".env.example"


def _reads_dotenv(token: str, as_text: bool) -> bool:
    """Whether a token may expose a dotenv file.

    A quoted command substitution inside the token is scanned word by word. A multi-word token in
    a command that only prints text (as_text, see _prose_allowed) is prose, not a path; any
    other token keeps the fail-closed path check.
    """
    if SUBSTITUTION.search(token) and any(_is_dotenv(w) for w in WORD_SPLIT.split(token)):
        return True
    if as_text and any(c.isspace() for c in token):
        return False
    return _is_dotenv(token)


def _non_envfile_values(seg: list[str]) -> list[str]:
    """Tokens minus values handed to a tool via --env-file (contents not exposed)."""
    out: list[str] = []
    skip = False
    for t in seg:
        if skip:
            skip = False
        elif t == "--env-file":
            skip = True
        elif not t.startswith("--env-file="):
            out.append(t)
    return out


def _is_env_setup_copy(seg: list[str]) -> bool:
    args = [a for a in seg[1:] if not a.startswith("-")]
    return (
        seg[0] == "cp"
        and len(args) == 2
        and args[0].endswith(".env.example")
        and (args[1].rsplit("/", 1)[-1] == ".env")
    )


def _check_gh(args: list[str]) -> str | None:
    i = 0
    while i < len(args) and args[i].startswith("-"):
        i += 2 if args[i] in GH_OPTS_WITH_VALUE else 1
    if args[i : i + 2] == ["pr", "merge"]:
        return R_PR_MERGE
    if args[i : i + 1] == ["api"] and any(a.rstrip("/").endswith("/merge") for a in args[i + 1 :]):
        return R_PR_MERGE
    return None


def _strip_assignments(seg: list[str]) -> list[str]:
    i = 0
    while i < len(seg) and "=" in seg[i] and not seg[i].startswith("-"):
        i += 1  # leading VAR=value assignments
    return seg[i:]


def _is_plain_text(seg: list[str]) -> bool:
    seg = _strip_assignments(seg)
    if not seg or seg[0] not in TEXT_COMMANDS:
        return False
    return not (seg[0] == "printf" and any(a.startswith("-v") for a in seg[1:]))


def _prose_allowed(tokens: list[str], segments: list[list[str]]) -> bool:
    """Whether quoted prose can be exempt: the whole command only prints text.

    Every segment must be echo/printf (printf -v stores text in a variable), and there must be
    no substitution, subshell or process substitution. Any other segment (a shell, eval, $_, a
    group or loop keyword) could turn the printed text back into a command.
    """
    if any(set(t) <= PUNCT and ("(" in t or ")" in t) for t in tokens):
        return False
    if any(SUBSTITUTION.search(t) for t in tokens):
        return False
    return all(_is_plain_text(seg) for seg in segments)


def _check_segment(seg: list[str], branch: str | None, prose_ok: bool = False) -> str | None:
    seg = _strip_assignments(seg)
    if not seg:
        return None
    if any(_reads_dotenv(t, prose_ok) for t in _non_envfile_values(seg)) and not _is_env_setup_copy(
        seg
    ):
        return R_DOTENV
    if seg[0] in SHELLS:
        for j, arg in enumerate(seg[1:-1], start=1):
            if arg.startswith("-") and not arg.startswith("--") and "c" in arg:
                return evaluate(seg[j + 1], branch, allow_prose=False)  # output may be run
        return None
    if seg[0] == "git":
        return _check_git(seg[1:], branch)
    if seg[0] == "gh":
        return _check_gh(seg[1:])
    return None


def _check_raw(command: str, branch: str | None) -> str | None:
    if re.search(r"\bgh\b.*\bpr\s+merge\b", command):
        return R_PR_MERGE
    if any(_is_dotenv(t) for t in re.split(r"[\s;&|()<>'\"`]+", command)):
        return R_DOTENV
    if re.search(r"\bgit\b.*\b(commit|push)\b.*--no-verify", command):
        return R_NO_VERIFY
    if branch == PROTECTED and re.search(r"\bgit\s+commit\b", command):
        return R_COMMIT_MAIN
    if re.search(r"\bgit\b.*\bpush\b.*(?<![\w/.-])(\+?[^\s:]*:)?(refs/heads/)?main\b", command):
        return R_PUSH_MAIN
    return None


HEREDOC = re.compile(r"(?<!<)<<(?!<)-?\s*(['\"]?)([A-Za-z_][\w]*)\1")


def _strip_heredoc_bodies(command: str) -> str:
    """Drop heredoc body lines (up to the terminator); keep the command lines."""
    kept: list[str] = []
    terminators: list[str] = []
    for line in command.split("\n"):
        if terminators:
            if line.strip() == terminators[0]:
                terminators.pop(0)
            continue
        kept.append(line)
        terminators = [m.group(2) for m in HEREDOC.finditer(line)]
    return "\n".join(kept)


def evaluate(command: str, current_branch: str | None, allow_prose: bool = True) -> str | None:
    """Return a block reason, or None to allow the command."""
    command = _strip_heredoc_bodies(command)
    try:
        tokens = _tokenize(command)
    except ValueError:
        return _check_raw(command, current_branch)
    segments = _segments(tokens)
    prose_ok = allow_prose and _prose_allowed(tokens, segments)
    for seg in segments:
        reason = _check_segment(seg, current_branch, prose_ok)
        if reason:
            return reason
    return None


def current_branch(cwd: Path) -> str | None:
    """Current branch name; None outside a repo or on a detached HEAD."""
    try:
        result = subprocess.run(
            ["git", "symbolic-ref", "--short", "-q", "HEAD"],
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    name = result.stdout.strip()
    return name if result.returncode == 0 and name else None


def main() -> int:
    try:
        payload = json.load(sys.stdin)
        command = payload["tool_input"]["command"]
        cwd = Path(payload.get("cwd") or ".")
    except (ValueError, KeyError, TypeError):
        return 0  # not a Bash call we understand; do not block
    reason = evaluate(command, current_branch(cwd))
    if reason:
        print(f"Blocked by guard_bash: {reason}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
