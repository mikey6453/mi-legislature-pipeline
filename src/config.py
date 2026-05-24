"""
Centralized, environment-driven configuration.

One job: read every knob the application has from environment variables
exactly once at startup, validate them, and hand back a single immutable
`Config` object. Every other module takes the `Config` it needs as an
argument — no module reads `os.environ` directly. That rule is what makes
the system testable: pass a synthetic `Config` to any function and you
control its world.

We use `os.environ` + dataclasses instead of pydantic-settings because:
- Six fields don't need a schema library.
- A reader sees in one screen what every knob means and what its default is.
- No surprise side effects at import time (e.g. .env-loading magic).

If the system grows to dozens of knobs we'd revisit, probably with
pydantic-settings — but introducing it for this footprint is a tax for
no return.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


def _env_path(name: str, default: str) -> Path:
    return Path(os.environ.get(name, default)).resolve()


@dataclass(frozen=True)
class Config:
    # --- Paths ---
    db_path: Path
    download_dir: Path
    transcript_dir: Path
    audio_chunk_dir: Path
    log_dir: Path

    # --- Operational knobs ---
    max_retries: int
    poll_minutes: int
    max_age_days: int                # Discovery cutoff: ignore videos older than this
    chunk_seconds: int               # Audio chunk length for transcription (default 600 = 10 min)

    # --- Logging ---
    log_format: str  # 'console' or 'json'
    log_level: str   # 'DEBUG' | 'INFO' | 'WARNING' | 'ERROR'

    # --- Transcription ---
    transcriber: str            # 'whisper_api' | 'local_whisper' | 'noop'
    openai_api_key: Optional[str]
    whisper_model: str          # only used by local_whisper, e.g. 'base'

    # --- HTTP ---
    user_agent: str
    http_timeout_seconds: int

    # --- Scraper toggles (useful in tests and during incident triage) ---
    enable_house: bool = True
    enable_senate: bool = True

    def ensure_dirs(self) -> None:
        """Create the on-disk directories this config references.

        Called once at startup. Idempotent — safe to call from tests too.
        """
        for d in (self.download_dir, self.transcript_dir, self.audio_chunk_dir, self.log_dir):
            d.mkdir(parents=True, exist_ok=True)
        # Parent of the SQLite file
        self.db_path.parent.mkdir(parents=True, exist_ok=True)


def load_config() -> Config:
    """Build a Config from the current process environment.

    Called exactly once, in `main.py`. Tests construct `Config` directly
    instead of monkey-patching env vars.
    """
    return Config(
        db_path=_env_path("MI_DB_PATH", "data/videos.db"),
        download_dir=_env_path("MI_DOWNLOAD_DIR", "data/downloads"),
        transcript_dir=_env_path("MI_TRANSCRIPT_DIR", "data/transcripts"),
        audio_chunk_dir=_env_path("MI_AUDIO_CHUNK_DIR", "data/audio_chunks"),
        log_dir=_env_path("MI_LOG_DIR", "data/logs"),
        max_retries=_env_int("MI_MAX_RETRIES", 5),
        poll_minutes=_env_int("MI_POLL_MINUTES", 60),
        max_age_days=_env_int("MI_MAX_AGE_DAYS", 30),
        chunk_seconds=_env_int("MI_CHUNK_SECONDS", 600),
        log_format=os.environ.get("MI_LOG_FORMAT", "console"),
        log_level=os.environ.get("MI_LOG_LEVEL", "INFO"),
        transcriber=os.environ.get("MI_TRANSCRIBER", "whisper_api"),
        openai_api_key=os.environ.get("OPENAI_API_KEY"),
        whisper_model=os.environ.get("MI_WHISPER_MODEL", "base"),
        user_agent=os.environ.get(
            "MI_USER_AGENT",
            "MI-Legislature-Pipeline/0.1 (+research; contact: j.michael.park@gmail.com)",
        ),
        http_timeout_seconds=_env_int("MI_HTTP_TIMEOUT", 30),
        enable_house=os.environ.get("MI_ENABLE_HOUSE", "1") not in ("0", "false", "False"),
        enable_senate=os.environ.get("MI_ENABLE_SENATE", "1") not in ("0", "false", "False"),
    )
