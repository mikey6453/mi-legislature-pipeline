"""
Michigan House video-archive scraper.

The House page is server-rendered HTML. One HTTP fetch returns the
entire catalog grouped by committee. We parse it with BeautifulSoup,
yield one VideoRecord per <a> link, and let the pipeline dedup.

Design notes:
- All parsing lives in `_parse_archive_html`. When the markup changes,
  that one function is the blast radius — `discover` and tests stay put.
- `published_at` comes from the filename (`HAGRI-022626.mp4` -> 2026-02-26),
  not the display text. The filename is the canonical encoding; the
  display text varies in human-formatting ways we don't want to chase.
- Direct MP4 URL is constructed deterministically from the filename;
  no per-video HTTP needed.
- tenacity retries the one HTTP call with exponential backoff. Anything
  past the retries propagates so the pipeline logs and marks the run.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Iterable, Iterator, List, Optional

import requests
from bs4 import BeautifulSoup
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from ..models import Source, VideoRecord

log = logging.getLogger(__name__)

ARCHIVE_URL = "https://house.mi.gov/VideoArchive"
MP4_BASE = "https://www.house.mi.gov/ArchiveVideoFiles/"

# Filename schema: <prefix>-<MMDDYY>[-<N>].mp4
#   prefix:  starts with a letter, then letters/digits/underscore (max 15)
#   MMDDYY:  exactly 6 digits — the canonical date encoding
#   -N:      optional suffix for multi-session days
# Examples seen in the wild:
#   HAGRI-022626.mp4       — committee hearings (uppercase committee code)
#   HAPPR-042026-2.mp4     — multi-session day
#   Session-051326.mp4     — full-floor session videos (mixed-case prefix)
_FILENAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{1,15}-(\d{6})(?:-\d+)?\.mp4$")


class HouseScraper:
    """Implements the Scraper protocol for house.mi.gov."""

    source = Source.HOUSE.value

    def __init__(self, *, session: requests.Session, timeout_seconds: int):
        self._session = session
        self._timeout = timeout_seconds

    def discover(self, *, since: datetime) -> Iterable[VideoRecord]:
        html = self._fetch_archive()
        for record in _parse_archive_html(html):
            if record.published_at is None or record.published_at >= since:
                yield record

    # --- internals --------------------------------------------------------

    @retry(
        retry=retry_if_exception_type((requests.RequestException,)),
        stop=stop_after_attempt(5),
        wait=wait_exponential_jitter(initial=1, max=30),
        reraise=True,
    )
    def _fetch_archive(self) -> str:
        log.debug("house: GET %s", ARCHIVE_URL)
        resp = self._session.get(ARCHIVE_URL, timeout=self._timeout)
        resp.raise_for_status()
        return resp.text


def _parse_archive_html(html: str) -> List[VideoRecord]:
    """Pure function: HTML in, list of VideoRecord out.

    Public so tests can drive it with a fixture without monkey-patching
    HTTP. Returns a list (not a generator) so the caller can len() it
    for logging and so any parse-time exception surfaces immediately,
    not lazily mid-iteration.
    """
    soup = BeautifulSoup(html, "lxml")
    records: List[VideoRecord] = []

    # Each committee block is a <li class="page-search-container ...">.
    for li in soup.select("li.page-search-container"):
        committee = _extract_committee(li)
        for anchor in li.select("div.page-search-object a[href*='VideoArchivePlayer']"):
            href = anchor.get("href", "")
            filename = _filename_from_href(href)
            if not filename:
                # Either the anchor had no ?video= param, or the filename
                # didn't match our schema. Either is vendor-drift worth
                # noting (so we update _FILENAME_RE), but not a hard error
                # — keep parsing the rest of the page.
                log.warning("house: skipped anchor with unrecognized filename: href=%s", href)
                continue
            published_at = _date_from_filename(filename)
            title = _normalize_text(anchor.get_text()) or filename
            records.append(VideoRecord(
                source=Source.HOUSE.value,
                external_id=filename,
                title=title,
                committee=committee,
                published_at=published_at,
                source_page_url=ARCHIVE_URL,
                video_url=MP4_BASE + filename,
            ))
    return records


def _extract_committee(li) -> Optional[str]:
    strong = li.find("strong")
    if not strong:
        return None
    # The <strong> text looks like "Agriculture | 6 Videos" — split on `|`,
    # take the left part. Falls back to the whole strong text if no pipe.
    text = _normalize_text(strong.get_text())
    return text.split("|", 1)[0].strip() or None


def _filename_from_href(href: str) -> Optional[str]:
    # Example: /VideoArchivePlayer?video=HAGRI-022626.mp4
    m = re.search(r"[?&]video=([^&]+)", href)
    if not m:
        return None
    filename = m.group(1)
    return filename if _FILENAME_RE.match(filename) else None


def _date_from_filename(filename: str) -> Optional[datetime]:
    m = _FILENAME_RE.match(filename)
    if not m:
        return None
    # MMDDYY -> datetime (UTC midnight — we don't know the actual recording time
    # of day from this metadata, only the date).
    try:
        return datetime.strptime(m.group(1), "%m%d%y").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _normalize_text(text: str) -> str:
    """Collapse whitespace; preserve readability for titles like
    'Monday, April 20, 2026 - Part 2'.
    """
    return re.sub(r"\s+", " ", text).strip()
