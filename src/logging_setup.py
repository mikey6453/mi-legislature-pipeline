"""
Structured logging configuration.

We use `structlog` layered on top of stdlib `logging` so that:
- Production logs are JSON (one line per event, machine-parseable).
- Local development logs are pretty-printed key=value (human-readable).
- Both formats route through the same handler chain, so the *event*
  schema is identical regardless of formatter — log searches built
  against prod JSON also work against dev console output.

Every log line carries: timestamp, level, event name, and any
key/value context bound earlier in the call stack
(`log.bind(video_id=42)` is inherited by every later `log.info(...)`).

This is the only module that touches the global `logging` config.
Every other module does `log = structlog.get_logger(__name__)`.
"""

from __future__ import annotations

import logging
import logging.handlers
import sys
from pathlib import Path

import structlog


def setup_logging(log_dir: Path, log_format: str = "console", log_level: str = "INFO") -> None:
    """Configure stdlib logging + structlog. Call once at process start.

    Idempotent: a second call replaces the previous configuration cleanly,
    which keeps tests from leaking handlers between runs.
    """
    log_dir.mkdir(parents=True, exist_ok=True)

    # --- stdlib handlers: stderr + a rotating file ---
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(getattr(logging, log_level.upper(), logging.INFO))

    stream_handler = logging.StreamHandler(sys.stderr)
    file_handler = logging.handlers.RotatingFileHandler(
        filename=log_dir / "pipeline.log",
        maxBytes=10 * 1024 * 1024,  # 10 MB per file
        backupCount=5,              # keep 5 old files = 50 MB ceiling
        encoding="utf-8",
    )

    # The formatter is supplied by structlog so JSON and console output
    # share the exact same event dictionary.
    if log_format == "json":
        renderer: structlog.types.Processor = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=False)

    formatter = structlog.stdlib.ProcessorFormatter(
        processor=renderer,
        foreign_pre_chain=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.stdlib.add_log_level,
        ],
    )
    stream_handler.setFormatter(formatter)
    file_handler.setFormatter(formatter)
    root.addHandler(stream_handler)
    root.addHandler(file_handler)

    # --- structlog configuration ---
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Convenience wrapper so modules don't import structlog directly."""
    return structlog.get_logger(name)
