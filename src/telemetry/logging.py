"""Structured logging: stdlib logging with one JSON object per line (spec section 6).

Pass `extra={"stage": ..., "run_id": ...}` on log calls; both are null when absent.
`extra={"fields": {...}}` adds machine-readable keys to the line (never overriding the above).
"""

import json
import logging
from datetime import UTC, datetime

_HANDLER_NAME = "telemetry-json"


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "stage": getattr(record, "stage", None),
            "run_id": getattr(record, "run_id", None),
            "message": record.getMessage(),
        }
        fields = getattr(record, "fields", None)  # extra={"fields": {...}}: machine-readable
        if isinstance(fields, dict):
            out.update({k: v for k, v in fields.items() if k not in out})
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def configure_logging(level: str) -> None:
    """Route the root logger to stderr as JSON lines; safe to call more than once."""
    numeric = logging.getLevelNamesMapping().get(level.upper())
    if numeric is None:
        raise ValueError(f"unknown log level {level!r}")
    root = logging.getLogger()
    for handler in [h for h in root.handlers if h.get_name() == _HANDLER_NAME]:
        root.removeHandler(handler)
    handler = logging.StreamHandler()
    handler.set_name(_HANDLER_NAME)
    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)
    root.setLevel(numeric)
