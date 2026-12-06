"""Structured logging and stage timing utilities for the lakehouse pipeline."""

from __future__ import annotations

import json
import logging
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any


class StructuredFormatter(logging.Formatter):
    """Render log records as single-line structured JSON for observability."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra_fields = getattr(record, "structured_fields", None)
        if isinstance(extra_fields, dict):
            payload.update(extra_fields)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Create or retrieve a logger configured with structured JSON output."""
    logger = logging.getLogger(name)
    logger.setLevel(level)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(StructuredFormatter())
        logger.addHandler(handler)
        logger.propagate = False
    return logger


def log_event(
    logger: logging.Logger,
    message: str,
    level: int = logging.INFO,
    **fields: Any,
) -> None:
    """Emit a structured log message with arbitrary key-value context."""
    logger.log(level, message, extra={"structured_fields": fields})


@contextmanager
def timed_stage(
    logger: logging.Logger,
    stage: str,
    batch_date: str | None = None,
    **fields: Any,
) -> Iterator[dict[str, Any]]:
    """Measure execution time of a pipeline stage and emit start/finish events."""
    context: dict[str, Any] = {"stage": stage, **fields}
    if batch_date is not None:
        context["batch_date"] = batch_date
    metrics: dict[str, Any] = {}
    log_event(logger, f"Starting stage: {stage}", **context)
    start = time.perf_counter()
    try:
        yield metrics
    except Exception:
        elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
        logger.error(
            f"Stage failed: {stage}",
            exc_info=True,
            extra={"structured_fields": {**context, "duration_ms": elapsed_ms, **metrics}},
        )
        raise
    else:
        elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
        log_event(
            logger,
            f"Completed stage: {stage}",
            **context,
            duration_ms=elapsed_ms,
            **metrics,
        )
