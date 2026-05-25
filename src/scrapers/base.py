"""
The Scraper contract.

A scraper is anything that, given a date cutoff, yields VideoRecord
objects. It owns its own HTTP, its own parsing, and its own retries.
It does NOT touch the DB, the filesystem, or anything pipeline-shaped —
the pipeline calls `discover()` and ingests the result.

This single-method protocol is the seam that lets us add California,
Florida, or any other state by writing one new file in `src/scrapers/`
and registering it in main. The pipeline never grows a `state` switch.
"""

from __future__ import annotations

from datetime import datetime
from typing import Iterable, Protocol, runtime_checkable

from ..models import VideoRecord


@runtime_checkable
class Scraper(Protocol):
    """Implementations live in sibling modules (`house.py`, `senate.py`)."""

    source: str  # 'house' | 'senate' | future states

    def discover(self, *, since: datetime) -> Iterable[VideoRecord]:
        """Yield VideoRecord for every video published >= `since`.

        Implementations must:
        - Be safe to call repeatedly. The pipeline's `upsert_discovered`
          handles dedup, but a scraper should still avoid pointless work.
        - Raise on hard failures (HTTP error after retries, parse failure).
          The pipeline catches and logs; the scraper does not swallow.
        - Not write to disk or the DB. Pure read-and-yield.
        """
        ...
