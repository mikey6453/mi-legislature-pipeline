"""
Domain models shared across the pipeline.

Two things live here, and nothing else:

1. `Status` — the enum that names every legal value of `videos.status`.
   It is the single source of truth for the state machine.

2. `VideoRecord` — the immutable record that scrapers emit and the DB
   ingests. It carries discovery facts only: nothing about retries,
   downloads, or transcripts. Those are state owned by the DB, not by
   the scraper.

Deliberately no Pydantic: scrapers are trusted internal producers, so
validation is a couple of asserts, not a schema library.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Optional


class Status(str, Enum):
    DISCOVERED = "discovered"
    DOWNLOADING = "downloading"
    DOWNLOADED = "downloaded"
    TRANSCRIBING = "transcribing"
    COMPLETED = "completed"
    FAILED_RETRYABLE = "failed_retryable"
    FAILED_PERMANENT = "failed_permanent"


class Source(str, Enum):
    HOUSE = "house"
    SENATE = "senate"


@dataclass(frozen=True)
class VideoRecord:
    source: str
    external_id: str
    title: str
    source_page_url: str
    committee: Optional[str] = None
    published_at: Optional[datetime] = None
    video_url: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.source:
            raise ValueError("source is required")
        if not self.external_id:
            raise ValueError("external_id is required")
        if not self.title:
            raise ValueError("title is required")
        if not self.source_page_url:
            raise ValueError("source_page_url is required")
