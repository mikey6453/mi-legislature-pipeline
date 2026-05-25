"""
House scraper tests.

We test the pure parser against a real-HTML fixture carved from the
live archive. No HTTP at test time; the network call is verified by
the investigation scripts and by the e2e test.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from src.scrapers.house import (
    ARCHIVE_URL,
    MP4_BASE,
    _date_from_filename,
    _filename_from_href,
    _parse_archive_html,
)
from src.models import Source


FIXTURE = Path(__file__).parent / "fixtures" / "house_archive_snippet.html"


@pytest.fixture(scope="module")
def html() -> str:
    return FIXTURE.read_text(encoding="utf-8")


def test_parses_expected_record_count(html: str) -> None:
    records = _parse_archive_html(html)
    # Fixture carries Agriculture (6 videos) + part of Appropriations (15
    # videos, truncated to ~8 in the snippet). Assert >= 12 to allow for
    # the snippet boundary while still proving the parser worked.
    assert len(records) >= 12


def test_extracts_committee_and_filename(html: str) -> None:
    records = _parse_archive_html(html)
    agri = [r for r in records if r.committee == "Agriculture"]
    assert len(agri) == 6
    ids = {r.external_id for r in agri}
    # Spot-check a known filename from the fixture
    assert "HAGRI-022626.mp4" in ids
    assert all(r.source == Source.HOUSE.value for r in agri)
    assert all(r.source_page_url == ARCHIVE_URL for r in agri)


def test_constructs_deterministic_mp4_url(html: str) -> None:
    records = _parse_archive_html(html)
    r = next(r for r in records if r.external_id == "HAGRI-022626.mp4")
    assert r.video_url == MP4_BASE + "HAGRI-022626.mp4"


def test_parses_published_at_from_filename(html: str) -> None:
    records = _parse_archive_html(html)
    r = next(r for r in records if r.external_id == "HAGRI-022626.mp4")
    assert r.published_at == datetime(2026, 2, 26, tzinfo=timezone.utc)


def test_handles_multi_session_day_suffix(html: str) -> None:
    """HAPPR-042026-2.mp4 is the second hearing on 2026-04-20."""
    records = _parse_archive_html(html)
    by_id = {r.external_id: r for r in records}
    assert "HAPPR-042026.mp4" in by_id
    assert "HAPPR-042026-2.mp4" in by_id
    # Same date, different external_id — no collision
    assert by_id["HAPPR-042026.mp4"].published_at == datetime(2026, 4, 20, tzinfo=timezone.utc)
    assert by_id["HAPPR-042026-2.mp4"].published_at == datetime(2026, 4, 20, tzinfo=timezone.utc)


def test_title_preserves_human_readable_text(html: str) -> None:
    records = _parse_archive_html(html)
    r = next(r for r in records if r.external_id == "HAPPR-042026-2.mp4")
    assert "Part 2" in r.title


# --- unit tests on the small helpers ----------------------------------------

@pytest.mark.parametrize("href, expected", [
    ("/VideoArchivePlayer?video=HAGRI-022626.mp4", "HAGRI-022626.mp4"),
    ("/VideoArchivePlayer?video=HAPPR-042026-2.mp4", "HAPPR-042026-2.mp4"),
    ("/VideoArchivePlayer?video=Session-051326.mp4", "Session-051326.mp4"),   # mixed-case prefix (full-floor)
    ("/VideoArchivePlayer", None),
    ("/SomethingElse?video=garbage", None),
    ("/VideoArchivePlayer?video=BAD_NAME.txt", None),
])
def test_filename_from_href(href: str, expected: str | None) -> None:
    assert _filename_from_href(href) == expected


@pytest.mark.parametrize("filename, expected", [
    ("HAGRI-022626.mp4", datetime(2026, 2, 26, tzinfo=timezone.utc)),
    ("HAPPR-011626.mp4", datetime(2026, 1, 16, tzinfo=timezone.utc)),
    ("HAPPR-042026-2.mp4", datetime(2026, 4, 20, tzinfo=timezone.utc)),
    ("Session-051326.mp4", datetime(2026, 5, 13, tzinfo=timezone.utc)),       # mixed-case prefix
    ("WEIRD-999999.mp4", None),     # invalid date
])
def test_date_from_filename(filename: str, expected: datetime | None) -> None:
    assert _date_from_filename(filename) == expected
