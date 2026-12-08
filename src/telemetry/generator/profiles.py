"""Generator profiles: config/manifests/<name>.json (spec section 3, decision D4)."""

import json
import math
from datetime import date
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

PROFILE_DIR = Path(__file__).resolve().parents[3] / "config" / "manifests"


class ProfileError(ValueError):
    """A profile is missing or invalid."""


def half_up(x: float) -> int:
    """Round half up (Python's round() rounds half to even)."""
    return math.floor(x + 0.5)


class Profile(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: Literal["tiny", "dev"]
    seed: int
    rows: int = Field(gt=0)  # distinct player_events; copies come on top (spec section 9)
    start_date: date
    days: int = Field(gt=0)
    producers: int = Field(gt=0)
    flush_minutes: int = Field(gt=0)
    games: int = Field(gt=1)
    hot_game_share: float = Field(gt=0, lt=1)  # share of game 1; the others split the rest
    players: int = Field(gt=0)
    late_fraction: float = Field(ge=0, lt=1)  # of distinct events, ingested 1h..late_max_hours late
    late_max_hours: int = Field(gt=1)
    duplicate_fraction: float = Field(ge=0, lt=1)  # extra copies, as a fraction of rows
    identical_fraction: float = Field(ge=0, le=1)  # of the copies, byte-identical rows
    out_of_window_copies: int = Field(ge=0)  # non-identical copies beyond the dedup window
    drift_day: int = Field(gt=0)  # 1-based day whose midnight (UTC) starts the drift
    platforms: list[str] = Field(min_length=1)
    version_before_drift: str
    version_after_drift: str
    null_timestamp_rows: int = Field(ge=0)  # invalid rows: event_timestamp is null
    purchases_per_day: int = Field(gt=0)
    # A guard, not a splitter: validation fails if one (day, producer) chunk would exceed it.
    max_chunk_rows: int = Field(gt=0)

    @property
    def duplicate_copies(self) -> int:
        return half_up(self.rows * self.duplicate_fraction)

    @property
    def landed_rows(self) -> int:
        """Bronze = rows x (1 + dup) (spec section 9)."""
        return self.rows + self.duplicate_copies

    @property
    def identical_copies(self) -> int:
        return half_up(self.duplicate_copies * self.identical_fraction)

    @property
    def distinct_events(self) -> int:
        return self.rows

    @property
    def late_rows(self) -> int:
        return half_up(self.distinct_events * self.late_fraction)

    @model_validator(mode="after")
    def _consistent(self) -> "Profile":
        chunk = math.ceil(self.landed_rows / (self.days * self.producers))
        if self.max_chunk_rows < chunk:
            raise ValueError(f"max_chunk_rows {self.max_chunk_rows} < {chunk} rows per chunk")
        non_identical = self.duplicate_copies - self.identical_copies
        if self.out_of_window_copies > non_identical:
            raise ValueError(
                f"out_of_window_copies {self.out_of_window_copies} > {non_identical} "
                "non-identical copies"
            )
        if 1440 % self.flush_minutes:
            raise ValueError(f"flush_minutes {self.flush_minutes} does not divide a day")
        if self.drift_day > self.days:
            raise ValueError(f"drift_day {self.drift_day} is after the last day {self.days}")
        return self

    @classmethod
    def load_dict(cls, raw: object, source: str) -> "Profile":
        try:
            return cls.model_validate(raw)
        except ValidationError as exc:
            details = "; ".join(
                f"{'.'.join(str(p) for p in e['loc'])}: {e['msg'].removeprefix('Value error, ')}"
                if e["loc"]
                else e["msg"].removeprefix("Value error, ")
                for e in exc.errors(include_input=False)
            )
        raise ProfileError(f"{source}: {details}")


def load_profile(name: Literal["tiny", "dev"], profile_dir: Path = PROFILE_DIR) -> Profile:
    path = profile_dir / f"{name}.json"
    try:
        raw = json.loads(path.read_text())
    except FileNotFoundError:
        raise ProfileError(f"no profile {path}") from None
    except json.JSONDecodeError as exc:
        raise ProfileError(f"{path}: invalid JSON: {exc}") from exc
    return Profile.load_dict(raw, source=str(path))
