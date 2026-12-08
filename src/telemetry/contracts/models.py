"""Source contract models and loader (spec section 5a)."""

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

RULE_TYPES = ("not_null",)


class ContractError(ValueError):
    """A source contract is missing, malformed or inconsistent."""


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Column(_Frozen):
    name: str
    type: Literal["string", "int", "long", "double", "timestamp"]
    nullable: bool


class RowRule(_Frozen):
    type: str
    column: str

    @field_validator("type")
    @classmethod
    def _known_type(cls, value: str) -> str:
        if value not in RULE_TYPES:
            raise ValueError(f"unknown rule type {value!r} (known: {', '.join(RULE_TYPES)})")
        return value

    @property
    def name(self) -> str:
        """Stable rule name, written to quarantine as `_reject_rule`."""
        return f"{self.type}_{self.column}"


class SourceContract(_Frozen):
    name: str
    columns: list[Column] = Field(min_length=1)
    identity_key: list[str] = Field(min_length=1)
    ordering: list[str] = Field(min_length=1)
    partition_column: Literal["event_date"]
    dedup_window_hours: int | None = Field(gt=0)
    row_rules: list[RowRule]

    @model_validator(mode="after")
    def _consistent(self) -> "SourceContract":
        declared = [c.name for c in self.columns]
        if len(set(declared)) != len(declared):
            raise ValueError("columns has duplicate names")
        for field, names in (
            ("identity_key", self.identity_key),
            ("ordering", self.ordering),
            ("row_rules", [r.column for r in self.row_rules]),
        ):
            for name in names:
                if name not in declared:
                    raise ValueError(f"{field} names undeclared column {name!r}")
        ruled = {r.column for r in self.row_rules if r.type == "not_null"}
        for c in self.columns:
            if not c.nullable and c.name not in ruled:
                raise ValueError(f"{c.name} is nullable: false but has no not_null rule")
            if c.nullable and c.name in ruled:
                raise ValueError(f"{c.name} has a not_null rule but is nullable: true")
        return self


def load_contract(path: Path) -> SourceContract:
    """Load and validate one contract; every failure is a ContractError naming the file."""
    try:
        raw = yaml.safe_load(path.read_text())
    except FileNotFoundError:
        raise ContractError(f"{path}: no such contract") from None
    except OSError as exc:
        raise ContractError(f"{path}: cannot read contract: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ContractError(f"{path}: invalid YAML: {exc}") from exc
    try:
        contract = SourceContract.model_validate(raw)
    except ValidationError as exc:
        raise ContractError(f"{path}: {_describe(exc)}") from exc
    if contract.name != path.stem:
        raise ContractError(
            f"{path}: name {contract.name!r} does not match file name {path.stem!r}"
        )
    return contract


def _describe(exc: ValidationError) -> str:
    parts = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err["loc"])
        msg = err["msg"].removeprefix("Value error, ")
        parts.append(f"{loc}: {msg}" if loc else msg)
    return "; ".join(parts)
