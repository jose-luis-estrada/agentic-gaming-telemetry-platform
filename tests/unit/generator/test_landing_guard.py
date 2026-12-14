"""generate_landing: never mistake, overwrite or delete another landing (plan Task 8, Lead D1)."""

import pytest

from telemetry.generator import MANIFEST, MARKER, LandingConflict, generate, generate_landing
from telemetry.generator.profiles import Profile, load_profile
from telemetry.generator.writer import MemoryWriter


def _profile(seed: int = 42) -> Profile:
    raw = load_profile("tiny").model_dump()
    return Profile.load_dict(
        {**raw, "seed": seed, "rows": 2_000, "players": 100, "purchases_per_day": 20},
        source="test",
    )


class _Recording(MemoryWriter):
    """Records writes and deletes; can be killed after `limit` writes."""

    def __init__(self, files: dict[str, bytes] | None = None, limit: int = -1) -> None:
        super().__init__()
        self.files = dict(files or {})
        self.limit = limit
        self.writes: list[str] = []
        self.deletes: list[str] = []

    def write(self, path: str, data: bytes) -> None:
        if self.limit == 0:
            raise OSError("killed")
        self.limit -= 1
        self.writes.append(path)
        super().write(path, data)

    def delete(self, path: str) -> None:
        self.deletes.append(path)
        super().delete(path)


@pytest.fixture(scope="module")
def complete() -> dict[str, bytes]:
    out = MemoryWriter()
    generate_landing(_profile(), out)
    return out.files


def test_an_empty_landing_is_generated_with_its_marker_first(complete: dict[str, bytes]) -> None:
    out = _Recording()
    truth, generated = generate_landing(_profile(), out)
    assert generated
    assert out.writes[0] == MARKER and out.writes[-1] == MANIFEST
    assert out.files == complete
    plain = MemoryWriter()
    assert generate(_profile(), plain) == truth  # same data files as a plain generate()
    assert {p: d for p, d in out.files.items() if p != MARKER} == plain.files


def test_a_complete_landing_of_the_same_profile_is_skipped(complete: dict[str, bytes]) -> None:
    out = _Recording(complete)
    truth, generated = generate_landing(_profile(), out)
    assert not generated
    assert (out.writes, out.deletes) == ([], [])
    assert truth.model_dump_json(indent=2).encode() == complete[MANIFEST]


def test_a_complete_landing_without_a_marker_is_skipped(complete: dict[str, bytes]) -> None:
    """Landings written before the marker existed (the canonical dev landing) stay valid."""
    out = _Recording({p: d for p, d in complete.items() if p != MARKER})
    _, generated = generate_landing(_profile(), out)
    assert not generated and (out.writes, out.deletes) == ([], [])


def test_a_complete_landing_of_another_profile_is_refused(complete: dict[str, bytes]) -> None:
    out = _Recording(complete)
    with pytest.raises(LandingConflict, match=r"seed 42.*seed 7"):
        generate_landing(_profile(seed=7), out)
    assert (out.writes, out.deletes) == ([], [])
    assert out.files == complete


def test_an_interrupted_landing_is_never_taken_as_complete_and_resumes(
    complete: dict[str, bytes],
) -> None:
    killed = _Recording(limit=5)
    with pytest.raises(OSError, match="killed"):
        generate_landing(_profile(), killed)
    assert MARKER in killed.files and MANIFEST not in killed.files  # incomplete, and says so
    rerun = _Recording(killed.files)
    _, generated = generate_landing(_profile(), rerun)
    assert generated
    assert rerun.files == complete  # deterministic: rewritten paths get identical bytes


def test_an_interrupted_landing_of_another_profile_is_refused() -> None:
    killed = _Recording(limit=5)
    with pytest.raises(OSError, match="killed"):
        generate_landing(_profile(), killed)
    out = _Recording(killed.files)
    with pytest.raises(LandingConflict, match="interrupted"):
        generate_landing(_profile(seed=7), out)
    assert (out.writes, out.deletes) == ([], [])


def test_files_without_marker_or_manifest_are_refused() -> None:
    out = _Recording({"player_events/event_date=2026-01-01/x.parquet": b"?"})
    with pytest.raises(LandingConflict, match="no manifest"):
        generate_landing(_profile(), out)
    assert (out.writes, out.deletes) == ([], [])


def test_an_unreadable_manifest_is_refused_not_overwritten() -> None:
    out = _Recording({MANIFEST: b"{not json"})
    with pytest.raises(LandingConflict, match="unreadable"):
        generate_landing(_profile(), out)
    assert (out.writes, out.deletes) == ([], [])


def test_landing_writer_targets_the_environment_landing() -> None:
    from telemetry.environment import load_environment
    from telemetry.generator.writer import landing_writer

    creds = {"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s"}
    envt = load_environment("local", creds).model_copy(update={"lake_uri": "s3a://lake/_it/x"})
    writer = landing_writer(envt)
    assert writer.root == "lake/_it/x/landing"
    assert type(writer.filesystem).__name__ == "S3FileSystem"  # built from the environment


def test_an_outdated_manifest_names_the_missing_field(complete: dict[str, bytes]) -> None:
    """A manifest from before GroundTruth gained late_after_close (the canonical dev landing)."""
    import json

    old = json.loads(complete[MANIFEST])
    del old["late_after_close"]
    out = _Recording({**complete, MANIFEST: json.dumps(old).encode()})
    with pytest.raises(LandingConflict, match="late_after_close"):
        generate_landing(_profile(), out)
    assert (out.writes, out.deletes) == ([], [])
