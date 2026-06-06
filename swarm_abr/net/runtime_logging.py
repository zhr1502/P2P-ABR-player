from __future__ import annotations

import logging
import sys
import time
from typing import Any

LOG_LEVELS = ("debug", "info", "warning", "error")
LEVEL_LABELS = {
    "debug": "DEBUG",
    "info": "INFO",
    "warning": "WARN",
    "error": "ERROR",
}
LEVEL_STYLES = {
    "debug": "\033[2;36m",
    "info": "\033[1;32m",
    "warning": "\033[1;33m",
    "error": "\033[1;31m",
}
RESET = "\033[0m"


def configure_event_logger(
    name: str,
    level: str | int = "info",
    color: bool | None = None,
) -> logging.Logger:
    logger = logging.getLogger(name)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    logger.propagate = False
    logger.setLevel(_resolve_level(level))

    formatter = logging.Formatter("%(message)s")
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    stream_handler.addFilter(_ColorFilter(sys.stdout.isatty() if color is None else color))
    logger.addHandler(stream_handler)
    return logger


def null_event_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(f"{name}.null")
    if not logger.handlers:
        logger.addHandler(logging.NullHandler())
    logger.propagate = False
    logger.setLevel(logging.CRITICAL + 1)
    return logger


def log_event(logger: logging.Logger, event: str, level: str = "info", **fields: Any) -> None:
    numeric_level = _resolve_level(level)
    if not logger.isEnabledFor(numeric_level):
        return
    timestamp = time.strftime("%H:%M:%S", time.localtime())
    normalized_level = logging.getLevelName(numeric_level).lower()
    label = LEVEL_LABELS[normalized_level]
    fields_text = " ".join(f"{key}={_format_value(value)}" for key, value in sorted(fields.items()))
    message = f"{timestamp} [{label}] {event}"
    if fields_text:
        message = f"{message} | {fields_text}"
    logger.log(numeric_level, message)


def _format_value(value: Any) -> str:
    if isinstance(value, float):
        return f"{value:.6g}"
    return str(value).replace("\n", "\\n")


def _resolve_level(level: str | int) -> int:
    if isinstance(level, int):
        return level
    normalized = level.strip().lower()
    if normalized == "warn":
        normalized = "warning"
    if normalized not in LOG_LEVELS:
        raise ValueError(f"log level must be one of: {', '.join(LOG_LEVELS)}")
    return getattr(logging, normalized.upper())


class _ColorFilter(logging.Filter):
    def __init__(self, enabled: bool) -> None:
        super().__init__()
        self.enabled = enabled

    def filter(self, record: logging.LogRecord) -> bool:
        if not self.enabled:
            return True
        level_name = record.levelname.lower()
        style = LEVEL_STYLES.get(level_name)
        if style is not None:
            message = record.getMessage()
            marker = f"[{LEVEL_LABELS[level_name]}]"
            if marker in message:
                message = message.replace(marker, f"{style}{marker}{RESET}", 1)
            else:
                message = f"{style}[{level_name:<7}]{RESET} {message}"
            record.msg = message
            record.args = ()
        return True
