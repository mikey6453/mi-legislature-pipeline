"""
Pipeline orchestrator.

The Pipeline class is the only place that knows about more than one
module at a time. Five stages, each a method on the class:

    discover_all              -- scrapers -> DB
    download_batch            -- DB -> filesystem
    split_batch               -- ffmpeg extract+chunk; chunk-row insert
    transcribe_chunks_batch   -- chunk audio -> transcript text
    merge_batch               -- chunks -> final transcript JSON

`run_once()` calls each stage in order and returns a counters dict.

Design notes:
- Errors INSIDE a stage are caught at the per-row boundary, logged
  with full traceback, and translated into a DB failure record
  (mark_failure / mark_chunk_failure). One bad row never aborts the
  rest of the batch; one bad source never blocks the other source.
- recover_stuck runs FIRST in run_once so a previously killed run is
  rolled forward before we claim new work.
- Every stage uses the claim-and-transition pattern from db.py — the
  optimistic lock is what makes multiple concurrent runs safe.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Sequence

import requests

from .audio import extract_and_chunk
from .config import Config
from .db import Database
from .downloader import download
from .logging_setup import get_logger
from .models import Status
from .scrapers.base import Scraper
from .scrapers.senate import SenateScraper
from .transcriber import Transcriber, merge_chunks

log = get_logger(__name__)


class Pipeline:
    """Holds the long-lived collaborators (config, db, scrapers,
    transcriber, requests session).

    Constructed once at startup; methods called per CLI invocation.
    Holding state on `self` means each method's signature is just
    its inputs, not "the world."
    """

    def __init__(
        self,
        *,
        config: Config,
        db: Database,
        scrapers: Sequence[Scraper],
        session: requests.Session,
        transcriber: Transcriber,
    ):
        self._config = config
        self._db = db
        self._scrapers = list(scrapers)
        self._session = session
        self._transcriber = transcriber
        # Index scrapers by source so we can ask a specific one to resolve
        # a video URL on demand (Senate needs this; House URLs are derived).
        self._scrapers_by_source = {s.source: s for s in self._scrapers}

    # ------------------------------------------------------------------
    # Top-level: one full pipeline tick
    # ------------------------------------------------------------------

    def run_once(self) -> Dict[str, dict]:
        """All five stages, in order. Returns a counters summary.

        Starts with recover_stuck so a previously killed run is rolled
        forward before we begin claiming new work.
        """
        recovered = self._db.recover_stuck(older_than_minutes=60)
        return {
            "recovered_stuck": {"rows": recovered},
            "discover":   self.discover_all(),
            "download":   self.download_batch(limit=5),
            "split":      self.split_batch(limit=2),
            "transcribe": self.transcribe_chunks_batch(limit=10),
            "merge":      self.merge_batch(limit=5),
        }

    # ------------------------------------------------------------------
    # Stage 1: discovery
    # ------------------------------------------------------------------

    def discover_all(self) -> Dict[str, dict]:
        """Run every enabled scraper and upsert discovered records.

        Returns a per-source counters dict:
            {
              "house":  {"found": 12, "new": 3, "error": None},
              "senate": {"found": 47, "new": 5, "error": None},
            }
        """
        since = datetime.now(timezone.utc) - timedelta(days=self._config.max_age_days)
        results: Dict[str, dict] = {}

        for scraper in self._scrapers:
            source = scraper.source
            bound = log.bind(source=source, since=since.isoformat())
            bound.info("discover.start")
            try:
                records = list(scraper.discover(since=since))
                new_count = self._db.upsert_discovered(records)
                results[source] = {"found": len(records), "new": new_count, "error": None}
                bound.info("discover.done", found=len(records), new=new_count)
            except Exception as exc:  # noqa: BLE001 — partial-failure boundary
                bound.exception("discover.failed")
                results[source] = {"found": 0, "new": 0, "error": str(exc)[:300]}

        return results

    # ------------------------------------------------------------------
    # Stage 2: download
    # ------------------------------------------------------------------

    def download_batch(self, *, limit: int = 5) -> Dict[str, int]:
        """DISCOVERED/FAILED_RETRYABLE -> DOWNLOADING -> DOWNLOADED."""
        claimed = self._db.claim_for_download(limit=limit)
        downloaded = 0
        failed = 0
        for row in claimed:
            bound = log.bind(video_id=row["id"], source=row["source"], external_id=row["external_id"])
            try:
                video_url = self._resolve_video_url(row)
                dest = self._download_path_for(row)
                bound.info("download.start", url=video_url, dest=str(dest))
                download(video_url=video_url, dest_path=dest, session=self._session)
                self._db.mark_downloaded(row["id"], dest)
                downloaded += 1
                bound.info("download.done", dest=str(dest))
            except Exception as exc:  # noqa: BLE001
                bound.exception("download.failed")
                self._db.mark_failure(
                    video_id=row["id"],
                    expected_status=Status.DOWNLOADING,
                    error=f"{type(exc).__name__}: {exc}",
                    max_retries=self._config.max_retries,
                    backoff_seconds=_backoff_seconds(row["retry_count"]),
                )
                failed += 1
        return {"claimed": len(claimed), "downloaded": downloaded, "failed": failed}

    # ------------------------------------------------------------------
    # Stage 3: ffmpeg split (audio extract + chunk)
    # ------------------------------------------------------------------

    def split_batch(self, *, limit: int = 2) -> Dict[str, int]:
        """DOWNLOADED -> SPLITTING -> SPLIT.

        Limit defaults low (2) because splitting a multi-hour hearing
        takes a couple of minutes; we'd rather complete a few cleanly
        than start many in parallel within one tick.
        """
        claimed = self._db.claim_for_split(limit=limit)
        succeeded = 0
        failed = 0
        for row in claimed:
            bound = log.bind(video_id=row["id"], external_id=row["external_id"])
            try:
                out_dir = self._split_path_for(row)
                bound.info("split.start", out_dir=str(out_dir))
                chunks = extract_and_chunk(
                    video_path=Path(row["download_path"]),
                    out_dir=out_dir,
                    chunk_seconds=self._config.chunk_seconds,
                )
                self._db.insert_chunks_and_mark_split(row["id"], chunks)
                bound.info("split.done", chunk_count=len(chunks))
                succeeded += 1
            except Exception as exc:  # noqa: BLE001
                bound.exception("split.failed")
                self._db.mark_failure(
                    video_id=row["id"],
                    expected_status=Status.SPLITTING,
                    error=f"{type(exc).__name__}: {exc}",
                    max_retries=self._config.max_retries,
                    backoff_seconds=_backoff_seconds(row["retry_count"]),
                )
                failed += 1
        return {"claimed": len(claimed), "split": succeeded, "failed": failed}

    # ------------------------------------------------------------------
    # Stage 4: chunk-level transcription
    # ------------------------------------------------------------------

    def transcribe_chunks_batch(self, *, limit: int = 10) -> Dict[str, int]:
        """chunk PENDING/FAILED_RETRYABLE -> TRANSCRIBING -> COMPLETED.

        Interleaves chunks across videos via claim_chunks_for_transcription.
        Each chunk is independent; one failure doesn't block siblings.
        """
        claimed = self._db.claim_chunks_for_transcription(limit=limit)
        succeeded = 0
        failed = 0
        for chunk in claimed:
            bound = log.bind(chunk_id=chunk["id"], video_id=chunk["video_id"], chunk_index=chunk["chunk_index"])
            try:
                text = self._transcriber.transcribe_chunk(Path(chunk["audio_path"]))
                self._db.mark_chunk_transcribed(chunk["id"], text)
                succeeded += 1
                bound.info("transcribe.done", chars=len(text))
            except Exception as exc:  # noqa: BLE001
                bound.exception("transcribe.failed")
                self._db.mark_chunk_failure(
                    chunk_id=chunk["id"],
                    error=f"{type(exc).__name__}: {exc}",
                    max_retries=self._config.max_retries,
                    backoff_seconds=_backoff_seconds(chunk["retry_count"]),
                )
                failed += 1
        return {"claimed": len(claimed), "transcribed": succeeded, "failed": failed}

    # ------------------------------------------------------------------
    # Stage 5: merge to final transcript JSON
    # ------------------------------------------------------------------

    def merge_batch(self, *, limit: int = 5) -> Dict[str, int]:
        """SPLIT (all chunks COMPLETED) -> MERGING -> COMPLETED.

        claim_for_merge only returns videos whose every chunk is COMPLETED,
        so this stage is safe to run unconditionally each tick.
        """
        claimed = self._db.claim_for_merge(limit=limit)
        succeeded = 0
        failed = 0
        for row in claimed:
            bound = log.bind(video_id=row["id"], external_id=row["external_id"])
            try:
                chunks = self._db.list_chunks_for_video(row["id"])
                dest = self._transcript_path_for(row)
                merge_chunks(video_row=row, chunks=chunks, dest=dest)
                self._db.mark_video_completed(row["id"], dest)
                bound.info("merge.done", transcript=str(dest), chunk_count=len(chunks))
                succeeded += 1
            except Exception as exc:  # noqa: BLE001
                bound.exception("merge.failed")
                self._db.mark_failure(
                    video_id=row["id"],
                    expected_status=Status.MERGING,
                    error=f"{type(exc).__name__}: {exc}",
                    max_retries=self._config.max_retries,
                    backoff_seconds=_backoff_seconds(row["retry_count"]),
                )
                failed += 1
        return {"claimed": len(claimed), "merged": succeeded, "failed": failed}

    # ------------------------------------------------------------------
    # Path helpers — deterministic per (source, external_id)
    # ------------------------------------------------------------------

    def _resolve_video_url(self, row) -> str:
        """Return the direct MP4 URL for a row, asking the scraper if needed.

        House rows always have video_url populated at discovery (it's
        deterministic). Senate rows have video_url = None and need a
        Castus upload/get call. Centralizing the choice here keeps the
        downloader source-agnostic.
        """
        if row["video_url"]:
            return row["video_url"]
        scraper = self._scrapers_by_source.get(row["source"])
        if not isinstance(scraper, SenateScraper):
            raise RuntimeError(
                f"video {row['id']} has no video_url and no resolver for source {row['source']!r}"
            )
        return scraper.resolve_video_url(row["external_id"])

    def _download_path_for(self, row) -> Path:
        safe = row["external_id"].replace("/", "_").replace("\\", "_")
        if not safe.lower().endswith(".mp4"):
            safe = safe + ".mp4"
        return self._config.download_dir / row["source"] / safe

    def _split_path_for(self, row) -> Path:
        """One directory per video — `data/audio_chunks/<source>/<external_id>/`."""
        return self._config.audio_chunk_dir / row["source"] / row["external_id"]

    def _transcript_path_for(self, row) -> Path:
        """`data/transcripts/<source>/<external_id_without_mp4>.json`."""
        safe = row["external_id"]
        if safe.lower().endswith(".mp4"):
            safe = safe[:-4]
        return self._config.transcript_dir / row["source"] / f"{safe}.json"


# ----------------------------------------------------------------------
# Module-level helper
# ----------------------------------------------------------------------

def _backoff_seconds(retry_count: int) -> int:
    """Capped exponential backoff: 60, 120, 240, 480, ..., max 3600.

    Lives at the DB scheduling layer (next_attempt_at), not in tenacity.
    Tenacity covers blips inside one call; this covers the gap until
    the next pipeline tick.
    """
    return min(60 * (2 ** retry_count), 3600)
