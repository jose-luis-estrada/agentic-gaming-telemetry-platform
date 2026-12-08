"""Row rules from a source contract, as a pure-Python check and as a Spark expression.

Both forms come from one table of predicates, so they cannot disagree on a rule type.
"""

from collections.abc import Callable, Mapping

from pyspark.sql import Column
from pyspark.sql import functions as F

from telemetry.contracts import SourceContract

_PYTHON: dict[str, Callable[[object], bool]] = {"not_null": lambda value: value is None}
_SPARK: dict[str, Callable[[str], Column]] = {"not_null": lambda column: F.col(column).isNull()}


def evaluate_rules(contract: SourceContract, row: Mapping[str, object]) -> list[str]:
    """Names of the rules this row fails, in contract order (empty: the row is clean)."""
    return [r.name for r in contract.row_rules if _PYTHON[r.type](row.get(r.column))]


def failed_rules(contract: SourceContract) -> Column:
    """Comma-separated names of the failed rules, in contract order; "" for a clean row."""
    return F.concat_ws(
        ",", *(F.when(_SPARK[r.type](r.column), F.lit(r.name)) for r in contract.row_rules)
    )
