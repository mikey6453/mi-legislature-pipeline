"""
Senate (Castus) scraper tests.

We exercise:
- _parse_catalog_page (pure function over fixture JSON)
- _extract_mp4_url (pure function for the upload/get response)
- SenateScraper.discover end-to-end with a fake session that serves
  fixtures based on URL. No real HTTP at test time.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
import requests

from src.scrapers.senate import (
    CATALOG_URL,
    CHANNEL_CONFIG_BASE,
    UPLOAD_GET_URL,
    CastusError,
    SenateScraper,
    _extract_mp4_url,
    _parse_catalog_page,
)
from src.models import Source


FIXTURES = Path(__file__).parent / "fixtures"


def _load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


# ----------------------------------------------------------------------
# Pure parsers
# ----------------------------------------------------------------------

def test_parse_catalog_page_yields_one_record_per_file() -> None:
    page = _load("senate_catalog_page1.json")
    records = list(_parse_catalog_page(page["allFiles"], channel_slug="misenate"))
    assert len(records) == len(page["allFiles"])
    for r in records:
        assert r.source == Source.SENATE.value
        assert r.external_id  # Mongo ObjectId — non-empty string
        assert r.title
        assert "cloud.castus.tv/vod/misenate/video/" in r.source_page_url
        assert r.video_url is None  # lazy — resolved at download time


def test_parse_catalog_page_skips_records_without_id() -> None:
    files = [
        {"metadata": {"filename": "no id"}, "date": "2026-05-21T19:35:29.192Z"},
        {"_id": "abc", "metadata": {"filename": "good"}, "date": "2026-05-21T19:35:29.192Z"},
    ]
    records = list(_parse_catalog_page(files, channel_slug="misenate"))
    assert len(records) == 1
    assert records[0].external_id == "abc"


def test_parse_catalog_page_skips_download_disabled() -> None:
    files = [
        {"_id": "a", "metadata": {"filename": "ok"}, "date": "2026-05-21T19:35:29.192Z"},
        {"_id": "b", "metadata": {"filename": "blocked"}, "date": "2026-05-21T19:35:29.192Z",
         "switches": {"downloadeble": {"selected": "disabled"}}},
    ]
    records = list(_parse_catalog_page(files, channel_slug="misenate"))
    assert [r.external_id for r in records] == ["a"]


def test_parse_published_at_is_timezone_aware() -> None:
    page = _load("senate_catalog_page1.json")
    [r0, *_] = list(_parse_catalog_page(page["allFiles"], channel_slug="misenate"))
    assert r0.published_at is not None
    assert r0.published_at.tzinfo is not None


# ----------------------------------------------------------------------
# upload/get response parsing
# ----------------------------------------------------------------------

def test_extract_mp4_url_happy_path() -> None:
    payload = {"response": {"success": True, "code": 200,
                            "payload": {"data": "https://cdn/example.mp4"}}}
    assert _extract_mp4_url(payload) == "https://cdn/example.mp4"


@pytest.mark.parametrize("payload", [
    {"response": {"success": False, "code": 500, "payload": {}}},
    {"response": {"success": True, "payload": {}}},                       # missing data
    {"response": {"success": True, "payload": {"data": "not a url"}}},    # non-http
    {},
])
def test_extract_mp4_url_raises_on_bad_shape(payload: dict) -> None:
    with pytest.raises(CastusError):
        _extract_mp4_url(payload)


# ----------------------------------------------------------------------
# SenateScraper.discover end-to-end with a fake session
# ----------------------------------------------------------------------

class _FakeResponse:
    def __init__(self, *, status_code: int = 200, json_body: dict | None = None):
        self.status_code = status_code
        self._json = json_body or {}
        self.text = json.dumps(self._json)

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")

    def json(self) -> dict:
        return self._json


class _FakeSession:
    """Routes GET/POST by URL to the right fixture. Records call counts so
    tests can assert pagination behavior without depending on HTTP.
    """
    def __init__(self, routes: dict):
        self.routes = routes
        self.gets: list[str] = []
        self.posts: list[tuple[str, dict]] = []

    def get(self, url: str, timeout: int | None = None) -> _FakeResponse:
        self.gets.append(url)
        return self.routes[("GET", url)]()

    def post(self, url: str, json: dict | None = None, timeout: int | None = None) -> _FakeResponse:
        self.posts.append((url, json or {}))
        return self.routes[("POST", url)](json or {})


def _channel_route():
    return _FakeResponse(json_body=_load("senate_channel_config.json"))


def test_discover_returns_records_from_page1() -> None:
    """Tiny since-cutoff lets every page1 record through."""
    session = _FakeSession({
        ("GET", f"{CHANNEL_CONFIG_BASE}/misenate"): _channel_route,
        ("POST", CATALOG_URL): lambda body: _FakeResponse(
            json_body=_load("senate_catalog_page1.json") if body.get("page") == 1 else {"record": 0, "allFiles": []}
        ),
    })
    s = SenateScraper(session=session, timeout_seconds=10, page_size=50)
    records = list(s.discover(since=datetime(2020, 1, 1, tzinfo=timezone.utc)))
    page1 = _load("senate_catalog_page1.json")
    assert len(records) == len(page1["allFiles"])
    # Page-size 50 + only 3 returned in fixture means short page -> stop after page 1
    assert len(session.posts) == 1


def test_discover_paginates_until_short_page() -> None:
    """Page 1 full (page_size=3), page 2 short -> stops after page 2."""
    full = _load("senate_catalog_page1.json")
    full["record"] = 4  # only one extra item
    session = _FakeSession({
        ("GET", f"{CHANNEL_CONFIG_BASE}/misenate"): _channel_route,
        ("POST", CATALOG_URL): lambda body: _FakeResponse(
            json_body=full if body.get("page") == 1 else _load("senate_catalog_page2.json")
        ),
    })
    s = SenateScraper(session=session, timeout_seconds=10, page_size=3)
    list(s.discover(since=datetime(2020, 1, 1, tzinfo=timezone.utc)))
    # Two pages requested, then stop
    assert len(session.posts) == 2


def test_discover_stops_when_record_older_than_since() -> None:
    """The OLD synthetic record on page2 is before `since`; we should
    early-exit and NOT request a page 3."""
    full = _load("senate_catalog_page1.json")
    full["record"] = 4
    session = _FakeSession({
        ("GET", f"{CHANNEL_CONFIG_BASE}/misenate"): _channel_route,
        ("POST", CATALOG_URL): lambda body: _FakeResponse(
            json_body=full if body.get("page") == 1 else _load("senate_catalog_page2.json")
        ),
    })
    s = SenateScraper(session=session, timeout_seconds=10, page_size=3)
    records = list(s.discover(since=datetime(2026, 1, 1, tzinfo=timezone.utc)))
    # Only page1 records pass the cutoff; page2's single record (Jan 2025) does not
    assert all(r.published_at >= datetime(2026, 1, 1, tzinfo=timezone.utc) for r in records)
    # Exactly two POSTs — page1 + page2 (where we detect the old record)
    assert len(session.posts) == 2


def test_resolve_video_url_calls_upload_get_and_returns_data() -> None:
    fake_payload = {"response": {"success": True, "code": 200,
                                 "payload": {"data": "https://cdn/x.mp4"}}}
    session = _FakeSession({
        ("POST", UPLOAD_GET_URL): lambda body: _FakeResponse(json_body=fake_payload),
    })
    s = SenateScraper(session=session, timeout_seconds=10)
    url = s.resolve_video_url("abc123")
    assert url == "https://cdn/x.mp4"
    # Verify the exact request shape we send (this is the API contract Castus checks)
    [(_, body)] = session.posts
    assert body == {"file": "abc123", "type": "MP4", "user": ""}
