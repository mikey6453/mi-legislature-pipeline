"""
Michigan Senate (Castus) video-archive scraper.

The Senate is a JS SPA over private AWS API Gateway endpoints; we
reproduce the exact JSON calls the SPA itself makes (see
`docs/vendor_apis.md`). Three calls are involved:

  1) GET  837sc3bew0.../<channel-slug>        -> channel `_id`
  2) POST tf4pr3wftk.../default/api/all       -> paginated catalog
  3) POST imd0mxanj2.../upload/get            -> direct MP4 URL

Calls 1 and 2 happen at discovery time. Call 3 is **lazy** — exposed
as a public method the downloader invokes once per video at download
time. This keeps discovery to two HTTP calls regardless of catalog
size and means a vendor URL change breaks at download, not silently
during discovery.

Design notes:
- All parsing isolated in `_parse_catalog_page`. Vendor JSON drift
  has a single-function blast radius, same pattern as house.py.
- tenacity wraps every HTTP call. Castus's Mongo layer occasionally
  returns HTTP 409 with "Operation buffering timed out"; we retry
  on those plus the usual RequestException family.
- Pagination stops early when either (a) we exhaust the catalog
  (`record` total) or (b) we cross the `since` cutoff. The catalog
  is sorted newest-first, so the older-than-cutoff record signals
  "everything beyond here is older too" — early exit is sound.
- The `committee` field is intentionally None in the MVP: vendor
  `parent` IDs are Mongo ObjectIds requiring a separate playlists
  lookup. Wiring that up is a small follow-up not blocking MVP value.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict, Iterable, Iterator, List, Optional

import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    retry_if_result,
    stop_after_attempt,
    wait_exponential_jitter,
)

from ..models import Source, VideoRecord

log = logging.getLogger(__name__)

# Endpoints — documented in docs/vendor_apis.md
CHANNEL_CONFIG_BASE = "https://837sc3bew0.execute-api.us-west-2.amazonaws.com"
CATALOG_URL = "https://tf4pr3wftk.execute-api.us-west-2.amazonaws.com/default/api/all"
UPLOAD_GET_URL = "https://imd0mxanj2.execute-api.us-west-2.amazonaws.com/upload/get"

# A view-facing page URL we record as `source_page_url`. Used for audit
# trail ("where did we find this video?") and for the future frontend.
def _video_page_url(channel_slug: str, file_id: str) -> str:
    return f"https://cloud.castus.tv/vod/{channel_slug}/video/{file_id}?page=HOME"


class CastusError(RuntimeError):
    """Raised when Castus returns a recognized but non-success response.

    Distinct from RequestException so the pipeline can tell a vendor-side
    issue from a network blip in logs. Both are retryable; only the
    classification differs.
    """


class SenateScraper:
    """Implements the Scraper protocol for the misenate Castus channel."""

    source = Source.SENATE.value

    def __init__(
        self,
        *,
        session: requests.Session,
        timeout_seconds: int,
        channel_slug: str = "misenate",
        page_size: int = 50,
    ):
        self._session = session
        self._timeout = timeout_seconds
        self._channel_slug = channel_slug
        self._page_size = page_size

        # Cached per-instance. We re-resolve it once per discover() call so
        # the same SenateScraper used over multiple pipeline runs always
        # refreshes the ID — a vendor-side ID rotation cannot wedge us.
        self._channel_id: Optional[str] = None

    # ------------------------------------------------------------------
    # Scraper protocol
    # ------------------------------------------------------------------

    def discover(self, *, since: datetime) -> Iterable[VideoRecord]:
        self._channel_id = self._fetch_channel_id()
        yield from self._paginate(channel_id=self._channel_id, since=since)

    # ------------------------------------------------------------------
    # Public — called by the downloader to resolve a video's MP4 URL
    # ------------------------------------------------------------------

    def resolve_video_url(self, external_id: str) -> str:
        """Ask Castus for the direct MP4 URL for this video.

        Called lazily by the downloader stage. Returns a CloudFront URL
        (public, supports Range, no auth). Raises CastusError if Castus
        returns an unsuccessful payload.
        """
        payload = self._post_json(
            UPLOAD_GET_URL,
            {"file": external_id, "type": "MP4", "user": ""},
        )
        return _extract_mp4_url(payload)

    # ------------------------------------------------------------------
    # Private HTTP helpers (each wrapped with tenacity)
    # ------------------------------------------------------------------

    @retry(
        retry=retry_if_exception_type((requests.RequestException, CastusError)),
        stop=stop_after_attempt(6),
        wait=wait_exponential_jitter(initial=1, max=30),
        reraise=True,
    )
    def _fetch_channel_id(self) -> str:
        url = f"{CHANNEL_CONFIG_BASE}/{self._channel_slug}"
        log.debug("senate: GET %s", url)
        resp = self._session.get(url, timeout=self._timeout)
        # Castus returns 409 with a Mongo-timeout body during their
        # backend hiccups. Treat as a retryable failure.
        if resp.status_code == 409:
            raise CastusError(f"channel config 409: {resp.text[:120]}")
        resp.raise_for_status()
        data = resp.json()
        channel_id = data.get("user")
        if not channel_id:
            raise CastusError(f"channel config missing 'user' field: keys={list(data)[:6]}")
        return channel_id

    @retry(
        retry=retry_if_exception_type((requests.RequestException, CastusError)),
        stop=stop_after_attempt(6),
        wait=wait_exponential_jitter(initial=1, max=30),
        reraise=True,
    )
    def _post_json(self, url: str, body: dict) -> dict:
        log.debug("senate: POST %s body=%s", url, body)
        resp = self._session.post(url, json=body, timeout=self._timeout)
        if resp.status_code in (409, 500, 502, 503, 504):
            raise CastusError(f"POST {url} -> {resp.status_code}: {resp.text[:120]}")
        resp.raise_for_status()
        return resp.json()

    # ------------------------------------------------------------------
    # Pagination + parsing
    # ------------------------------------------------------------------

    def _paginate(self, *, channel_id: str, since: datetime) -> Iterator[VideoRecord]:
        page = 1
        emitted = 0
        while True:
            body = {"_id": channel_id, "page": page, "results": self._page_size}
            payload = self._post_json(CATALOG_URL, body)
            files = payload.get("allFiles") or []
            if not files:
                return

            stop_after_this_page = False
            for record in _parse_catalog_page(files, channel_slug=self._channel_slug):
                if record.published_at is not None and record.published_at < since:
                    # Catalog is sorted newest-first; everything past
                    # this point is older than the cutoff too.
                    stop_after_this_page = True
                    break
                yield record
                emitted += 1

            total = int(payload.get("record") or 0)
            if stop_after_this_page or len(files) < self._page_size or page * self._page_size >= total:
                log.info("senate: paginated stop (emitted=%d, last_page=%d, total=%d)", emitted, page, total)
                return
            page += 1


# ----------------------------------------------------------------------
# Pure parsers (public-ish for tests; not part of the Scraper protocol)
# ----------------------------------------------------------------------

def _parse_catalog_page(files: List[dict], *, channel_slug: str) -> Iterator[VideoRecord]:
    """One Castus `allFiles[i]` dict -> VideoRecord (or skipped + logged).

    Yields nothing for records that:
      - are missing _id (cannot dedupe)
      - explicitly have `switches.downloadeble.selected == 'disabled'`
        (vendor flag for non-downloadable items — the SPA hides the
        button for these; we should not try)
    """
    for f in files:
        file_id = f.get("_id")
        if not file_id:
            log.warning("senate: skipped record with no _id (keys=%s)", list(f)[:6])
            continue

        if _is_download_disabled(f):
            log.debug("senate: skipped %s — vendor marked download disabled", file_id)
            continue

        title = _extract_title(f) or file_id
        published_at = _extract_published_at(f)

        yield VideoRecord(
            source=Source.SENATE.value,
            external_id=file_id,
            title=title,
            committee=None,  # MVP: see module docstring
            published_at=published_at,
            source_page_url=_video_page_url(channel_slug, file_id),
            video_url=None,  # lazy — resolved by SenateScraper.resolve_video_url
        )


def _extract_title(f: dict) -> Optional[str]:
    metadata = f.get("metadata") or {}
    title = metadata.get("filename")
    if isinstance(title, str) and title.strip():
        return title.strip()
    return None


def _extract_published_at(f: dict) -> Optional[datetime]:
    # original_date is what the SPA shows on the card; fall back to date.
    for key in ("original_date", "date"):
        raw = f.get(key)
        if isinstance(raw, str) and raw:
            try:
                # Castus uses ISO 8601 with trailing Z. fromisoformat handles
                # Z natively on 3.11+ and our project's 3.14 install.
                return datetime.fromisoformat(raw.replace("Z", "+00:00"))
            except ValueError:
                continue
    return None


def _is_download_disabled(f: dict) -> bool:
    switches = f.get("switches") or {}
    dl = switches.get("downloadeble") or switches.get("downloadable") or {}
    return dl.get("selected") == "disabled"


def _extract_mp4_url(payload: dict) -> str:
    """Parse the nested upload/get response shape.

    Shape: {"response":{"success":true,"code":200,
                        "payload":{"data":"https://...mp4"}}}
    """
    try:
        response = payload["response"]
        if not response.get("success"):
            raise CastusError(f"upload/get unsuccessful: code={response.get('code')}")
        url = response["payload"]["data"]
    except (KeyError, TypeError) as exc:
        raise CastusError(f"upload/get response missing fields: {exc}") from exc
    if not isinstance(url, str) or not url.startswith("http"):
        raise CastusError(f"upload/get returned non-URL: {url!r}")
    return url
