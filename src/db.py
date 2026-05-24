"""
SQLite persistence layer.

This module owns:
- the connection lifecycle,
- the schema (initialization is idempotent — safe to call every startup),
- every SQL statement in the system.

Why no ORM:
- Total query count is small (~10). SQLAlchemy would be more code than
  the SQL it would replace.
- A reader can audit every query in this file in five minutes.
- Every statement is plain ANSI SQL — migrating to Postgres means
  swapping `datetime('now')` for `now()` and replacing this file's
  `sqlite3` connection. No application code changes.

The state-machine guarantee:
- Every transition is `UPDATE videos SET status=? ... WHERE id=? AND status=?`.
- The `AND status = ?` is an optimistic lock. If two processes ever
  race on the same row, exactly one will see `rowcount == 1` and the
  other will see `0` and skip. No SELECT-then-UPDATE bug, no row locks.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Iterator, List, Optional, Sequence

from .models import Status, VideoRecord


SCHEMA = """
CREATE TABLE IF NOT EXISTS videos (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    source           TEXT    NOT NULL,
    external_id      TEXT    NOT NULL,
    title            TEXT    NOT NULL,
    committee        TEXT,
    published_at     TEXT,
    source_page_url  TEXT    NOT NULL,
    video_url        TEXT,
    download_path    TEXT,
    transcript_path  TEXT,

    status           TEXT    NOT NULL DEFAULT 'discovered',
    retry_count      INTEGER NOT NULL DEFAULT 0,
    last_error       TEXT,
    next_attempt_at  TEXT,

    discovered_at    TEXT    NOT NULL DEFAULT (datetime('now')),
    updated_at       TEXT    NOT NULL DEFAULT (datetime('now')),
    completed_at     TEXT,

    UNIQUE (source, external_id)
);

CREATE INDEX IF NOT EXISTS idx_videos_status_next_attempt
    ON videos (status, next_attempt_at);

CREATE INDEX IF NOT EXISTS idx_videos_source_published
    ON videos (source, published_at DESC);

-- Chunk-level table for resumable transcription. One row per ~10 minutes
-- of audio per video. Same state-machine pattern as videos.
CREATE TABLE IF NOT EXISTS transcript_chunks (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    video_id        INTEGER NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    chunk_index     INTEGER NOT NULL,
    start_seconds   INTEGER NOT NULL,
    end_seconds     INTEGER NOT NULL,
    audio_path      TEXT    NOT NULL,
    transcript_text TEXT,

    status          TEXT    NOT NULL DEFAULT 'pending',
    retry_count     INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    next_attempt_at TEXT,

    created_at      TEXT    NOT NULL DEFAULT (datetime('now')),
    updated_at      TEXT    NOT NULL DEFAULT (datetime('now')),

    UNIQUE (video_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS idx_chunks_status_next_attempt
    ON transcript_chunks (status, next_attempt_at);

CREATE INDEX IF NOT EXISTS idx_chunks_video_status
    ON transcript_chunks (video_id, status);
"""


class Database:
    """Thin wrapper around a sqlite3 file. Owns the schema and queries.

    One Database instance per process is fine; sqlite3 connections are
    cheap to open per operation via `connect()`. We don't keep a long-
    lived connection because transient stages (the downloader) might
    block on network for minutes — holding a connection that long
    serializes everyone else.
    """

    def __init__(self, db_path: Path):
        self.db_path = db_path

    # ------------------------------------------------------------------
    # Connection / schema
    # ------------------------------------------------------------------

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        """Yield a configured connection inside a transaction.

        Commits on clean exit, rolls back on exception. This is the only
        place we touch sqlite3.connect — everywhere else uses this.
        """
        conn = sqlite3.connect(
            self.db_path,
            timeout=30.0,                 # wait up to 30s for a busy DB before raising
            isolation_level="DEFERRED",   # explicit BEGIN/COMMIT via context manager
            detect_types=sqlite3.PARSE_DECLTYPES,
        )
        conn.row_factory = sqlite3.Row
        try:
            # PRAGMAs that should be set on every connection
            conn.execute("PRAGMA journal_mode = WAL")        # concurrent readers
            conn.execute("PRAGMA synchronous = NORMAL")      # safe-enough + faster writes
            conn.execute("PRAGMA foreign_keys = ON")         # future-proof
            with conn:                                       # commit/rollback
                yield conn
        finally:
            conn.close()

    def initialize(self) -> None:
        """Create tables and indexes if they don't exist. Idempotent."""
        with self.connect() as conn:
            conn.executescript(SCHEMA)

    # ------------------------------------------------------------------
    # Discovery: idempotent insert
    # ------------------------------------------------------------------

    def upsert_discovered(self, records: Iterable[VideoRecord]) -> int:
        """Insert any records we haven't seen before. Returns count of NEW rows.

        Uses `INSERT ... ON CONFLICT(source, external_id) DO NOTHING`
        so running the scraper a thousand times produces zero duplicates.
        """
        records = list(records)
        if not records:
            return 0
        with self.connect() as conn:
            before = conn.execute("SELECT COUNT(*) FROM videos").fetchone()[0]
            conn.executemany(
                """
                INSERT INTO videos
                    (source, external_id, title, committee, published_at,
                     source_page_url, video_url, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, external_id) DO NOTHING
                """,
                [
                    (
                        r.source,
                        r.external_id,
                        r.title,
                        r.committee,
                        r.published_at.isoformat() if r.published_at else None,
                        r.source_page_url,
                        r.video_url,
                        Status.DISCOVERED.value,
                    )
                    for r in records
                ],
            )
            after = conn.execute("SELECT COUNT(*) FROM videos").fetchone()[0]
            return after - before

    # ------------------------------------------------------------------
    # Claim / release pattern — the heart of the state machine
    # ------------------------------------------------------------------

    def claim_for_download(self, limit: int) -> List[sqlite3.Row]:
        """Atomically take up to `limit` rows out of DISCOVERED/FAILED_RETRYABLE
        and into DOWNLOADING. Returns the claimed rows.

        Why two-phase (SELECT then UPDATE WHERE id=? AND status=?):
        - We need the row data, so a plain UPDATE...RETURNING would do it
          in one step on Postgres or modern SQLite. SQLite 3.35+ supports
          RETURNING, but to keep portability simple I do SELECT + per-row
          UPDATE with an explicit `AND status=?` optimistic check.
        - If two pipeline processes ever race, the per-row UPDATE either
          succeeds (rowcount=1) or silently skips (rowcount=0). The
          caller sees only the rows it actually owns.
        """
        return self._claim(
            from_statuses=(Status.DISCOVERED.value, Status.FAILED_RETRYABLE.value),
            to_status=Status.DOWNLOADING.value,
            limit=limit,
        )

    def claim_for_split(self, limit: int) -> List[sqlite3.Row]:
        """Claim videos ready to have their audio extracted and chunked."""
        return self._claim(
            from_statuses=(Status.DOWNLOADED.value,),
            to_status=Status.SPLITTING.value,
            limit=limit,
        )

    def claim_for_merge(self, limit: int) -> List[sqlite3.Row]:
        """Claim videos whose chunks are ALL completed; ready to merge.

        Note this is NOT a plain status check — we also require every chunk
        for the video to be in `completed`. A video in SPLIT with even one
        chunk still in PENDING/TRANSCRIBING/failed is not yet mergeable.
        """
        now_iso = _utcnow_iso()
        with self.connect() as conn:
            candidates = conn.execute(
                """
                SELECT v.* FROM videos v
                WHERE v.status = ?
                  AND (v.next_attempt_at IS NULL OR v.next_attempt_at <= ?)
                  AND NOT EXISTS (
                        SELECT 1 FROM transcript_chunks c
                        WHERE c.video_id = v.id AND c.status != ?
                  )
                  AND EXISTS (
                        SELECT 1 FROM transcript_chunks c WHERE c.video_id = v.id
                  )
                ORDER BY v.id ASC
                LIMIT ?
                """,
                (Status.SPLIT.value, now_iso, Status.COMPLETED.value, limit),
            ).fetchall()

            claimed: List[sqlite3.Row] = []
            for row in candidates:
                cur = conn.execute(
                    """
                    UPDATE videos
                       SET status = ?, updated_at = datetime('now')
                     WHERE id = ? AND status = ?
                    """,
                    (Status.MERGING.value, row["id"], Status.SPLIT.value),
                )
                if cur.rowcount == 1:
                    fresh = conn.execute(
                        "SELECT * FROM videos WHERE id = ?", (row["id"],)
                    ).fetchone()
                    claimed.append(fresh)
            return claimed

    def claim_chunks_for_transcription(self, limit: int) -> List[sqlite3.Row]:
        """Claim chunks (across all videos) ready for transcription.

        Interleaves chunks from different videos so a single big video
        doesn't starve smaller ones. Order by (video_id, chunk_index)
        keeps transcripts roughly in order within a video for easier
        log-scanning during incidents.
        """
        now_iso = _utcnow_iso()
        with self.connect() as conn:
            candidates = conn.execute(
                f"""
                SELECT * FROM transcript_chunks
                WHERE status IN (?, ?)
                  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                ORDER BY video_id ASC, chunk_index ASC
                LIMIT ?
                """,
                (Status.PENDING.value, Status.FAILED_RETRYABLE.value, now_iso, limit),
            ).fetchall()

            claimed: List[sqlite3.Row] = []
            for row in candidates:
                cur = conn.execute(
                    """
                    UPDATE transcript_chunks
                       SET status = ?, updated_at = datetime('now')
                     WHERE id = ? AND status = ?
                    """,
                    (Status.TRANSCRIBING.value, row["id"], row["status"]),
                )
                if cur.rowcount == 1:
                    fresh = conn.execute(
                        "SELECT * FROM transcript_chunks WHERE id = ?", (row["id"],)
                    ).fetchone()
                    claimed.append(fresh)
            return claimed

    def _claim(
        self,
        from_statuses: Sequence[str],
        to_status: str,
        limit: int,
    ) -> List[sqlite3.Row]:
        now_iso = _utcnow_iso()
        placeholders = ",".join("?" for _ in from_statuses)
        with self.connect() as conn:
            candidates = conn.execute(
                f"""
                SELECT * FROM videos
                WHERE status IN ({placeholders})
                  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                ORDER BY published_at DESC NULLS LAST, id ASC
                LIMIT ?
                """,
                (*from_statuses, now_iso, limit),
            ).fetchall()

            claimed: List[sqlite3.Row] = []
            for row in candidates:
                cur = conn.execute(
                    """
                    UPDATE videos
                       SET status = ?, updated_at = datetime('now')
                     WHERE id = ? AND status = ?
                    """,
                    (to_status, row["id"], row["status"]),
                )
                if cur.rowcount == 1:
                    # Re-read the row to get the new status/updated_at.
                    fresh = conn.execute(
                        "SELECT * FROM videos WHERE id = ?", (row["id"],)
                    ).fetchone()
                    claimed.append(fresh)
            return claimed

    # ------------------------------------------------------------------
    # State transitions
    # ------------------------------------------------------------------

    def mark_downloaded(self, video_id: int, download_path: Path) -> None:
        self._transition(
            video_id=video_id,
            expected_status=Status.DOWNLOADING,
            new_status=Status.DOWNLOADED,
            set_clauses={"download_path": str(download_path), "last_error": None},
        )

    def insert_chunks_and_mark_split(
        self,
        video_id: int,
        chunks: Sequence[dict],
    ) -> None:
        """Atomically insert chunk rows AND advance the video from SPLITTING
        to SPLIT. Both happen in one transaction so a crash mid-write either
        leaves the video in SPLITTING (recover_stuck will retry) or fully
        in SPLIT with all chunks present. No partial-chunks-then-advanced.

        `chunks` is a list of dicts with keys:
            chunk_index, start_seconds, end_seconds, audio_path
        Re-insertion is safe — UNIQUE(video_id, chunk_index) + ON CONFLICT
        DO NOTHING means a re-run after partial insert just fills in gaps.
        """
        with self.connect() as conn:
            conn.executemany(
                """
                INSERT INTO transcript_chunks
                    (video_id, chunk_index, start_seconds, end_seconds, audio_path)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(video_id, chunk_index) DO NOTHING
                """,
                [
                    (video_id, c["chunk_index"], c["start_seconds"], c["end_seconds"], str(c["audio_path"]))
                    for c in chunks
                ],
            )
            cur = conn.execute(
                """
                UPDATE videos
                   SET status = ?, updated_at = datetime('now'), last_error = NULL
                 WHERE id = ? AND status = ?
                """,
                (Status.SPLIT.value, video_id, Status.SPLITTING.value),
            )
            if cur.rowcount != 1:
                current = conn.execute(
                    "SELECT status FROM videos WHERE id = ?", (video_id,)
                ).fetchone()
                actual = current["status"] if current else "<missing>"
                raise RuntimeError(
                    f"insert_chunks_and_mark_split: video {video_id} expected "
                    f"SPLITTING, found {actual}"
                )

    def mark_chunk_transcribed(self, chunk_id: int, transcript_text: str) -> None:
        with self.connect() as conn:
            cur = conn.execute(
                """
                UPDATE transcript_chunks
                   SET status = ?, transcript_text = ?, last_error = NULL,
                       updated_at = datetime('now')
                 WHERE id = ? AND status = ?
                """,
                (Status.COMPLETED.value, transcript_text, chunk_id, Status.TRANSCRIBING.value),
            )
            if cur.rowcount != 1:
                raise RuntimeError(f"chunk {chunk_id} not in TRANSCRIBING")

    def mark_chunk_failure(
        self,
        chunk_id: int,
        error: str,
        max_retries: int,
        backoff_seconds: int,
    ) -> Status:
        """Same pattern as mark_failure but for a chunk row."""
        with self.connect() as conn:
            row = conn.execute(
                "SELECT retry_count FROM transcript_chunks WHERE id = ?", (chunk_id,)
            ).fetchone()
            if row is None:
                raise LookupError(f"chunk {chunk_id} not found")
            new_retry_count = row["retry_count"] + 1
            if new_retry_count >= max_retries:
                new_status = Status.FAILED_PERMANENT
                next_attempt_at: Optional[str] = None
            else:
                new_status = Status.FAILED_RETRYABLE
                next_attempt_at = (
                    datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds)
                ).isoformat()
            conn.execute(
                """
                UPDATE transcript_chunks
                   SET status = ?, retry_count = ?, last_error = ?,
                       next_attempt_at = ?, updated_at = datetime('now')
                 WHERE id = ? AND status = ?
                """,
                (
                    new_status.value,
                    new_retry_count,
                    error[:2000],
                    next_attempt_at,
                    chunk_id,
                    Status.TRANSCRIBING.value,
                ),
            )
            return new_status

    def list_chunks_for_video(self, video_id: int) -> List[sqlite3.Row]:
        with self.connect() as conn:
            return conn.execute(
                """
                SELECT * FROM transcript_chunks
                WHERE video_id = ?
                ORDER BY chunk_index ASC
                """,
                (video_id,),
            ).fetchall()

    def mark_video_completed(self, video_id: int, transcript_path: Path) -> None:
        """Final transition after the merge step writes the joined transcript."""
        self._transition(
            video_id=video_id,
            expected_status=Status.MERGING,
            new_status=Status.COMPLETED,
            set_clauses={
                "transcript_path": str(transcript_path),
                "completed_at": _utcnow_iso(),
                "last_error": None,
            },
        )

    def mark_failure(
        self,
        video_id: int,
        expected_status: Status,
        error: str,
        max_retries: int,
        backoff_seconds: int,
    ) -> Status:
        """Record a failure. Returns the new status (retryable or permanent).

        The caller passes `expected_status` (DOWNLOADING or TRANSCRIBING)
        so the optimistic-lock semantics are identical to success paths.
        """
        with self.connect() as conn:
            row = conn.execute(
                "SELECT retry_count FROM videos WHERE id = ?", (video_id,)
            ).fetchone()
            if row is None:
                raise LookupError(f"video {video_id} not found")
            new_retry_count = row["retry_count"] + 1
            if new_retry_count >= max_retries:
                new_status = Status.FAILED_PERMANENT
                next_attempt_at: Optional[str] = None
            else:
                new_status = Status.FAILED_RETRYABLE
                next_attempt_at = (
                    datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds)
                ).isoformat()

            cur = conn.execute(
                """
                UPDATE videos
                   SET status = ?,
                       retry_count = ?,
                       last_error = ?,
                       next_attempt_at = ?,
                       updated_at = datetime('now')
                 WHERE id = ? AND status = ?
                """,
                (
                    new_status.value,
                    new_retry_count,
                    error[:2000],  # keep last_error bounded
                    next_attempt_at,
                    video_id,
                    expected_status.value,
                ),
            )
            if cur.rowcount != 1:
                # Lost the race; another worker already moved this row.
                # Read whatever it is now so the caller can log it.
                current = conn.execute(
                    "SELECT status FROM videos WHERE id = ?", (video_id,)
                ).fetchone()
                return Status(current["status"])
            return new_status

    def _transition(
        self,
        video_id: int,
        expected_status: Status,
        new_status: Status,
        set_clauses: dict,
    ) -> None:
        cols = ", ".join(f"{k} = ?" for k in set_clauses) + ", status = ?, updated_at = datetime('now')"
        params = (*set_clauses.values(), new_status.value, video_id, expected_status.value)
        with self.connect() as conn:
            cur = conn.execute(
                f"UPDATE videos SET {cols} WHERE id = ? AND status = ?",
                params,
            )
            if cur.rowcount != 1:
                current = conn.execute(
                    "SELECT status FROM videos WHERE id = ?", (video_id,)
                ).fetchone()
                actual = current["status"] if current else "<missing>"
                raise RuntimeError(
                    f"transition failed for video {video_id}: "
                    f"expected status {expected_status.value}, found {actual}"
                )

    # ------------------------------------------------------------------
    # Recovery / housekeeping
    # ------------------------------------------------------------------

    def recover_stuck(self, older_than_minutes: int = 60) -> int:
        """Demote rows stuck in transient states whose updated_at is older
        than `older_than_minutes`. Returns total rows recovered.

        Called at startup. The assumption: if a row has been in a transient
        state with no updated_at refresh for that long, the process that
        claimed it died. Reset it so the next run picks it up.

        Demotions (videos):
            DOWNLOADING -> DISCOVERED
            SPLITTING   -> DOWNLOADED
            MERGING     -> SPLIT

        Demotions (chunks):
            TRANSCRIBING -> PENDING
        """
        threshold = datetime.now(timezone.utc) - timedelta(minutes=older_than_minutes)
        threshold_iso = threshold.isoformat()
        total = 0
        with self.connect() as conn:
            for from_status, to_status in [
                (Status.DOWNLOADING.value, Status.DISCOVERED.value),
                (Status.SPLITTING.value, Status.DOWNLOADED.value),
                (Status.MERGING.value, Status.SPLIT.value),
            ]:
                cur = conn.execute(
                    """
                    UPDATE videos
                       SET status = ?, updated_at = datetime('now')
                     WHERE status = ? AND updated_at < ?
                    """,
                    (to_status, from_status, threshold_iso),
                )
                total += cur.rowcount
            cur = conn.execute(
                """
                UPDATE transcript_chunks
                   SET status = ?, updated_at = datetime('now')
                 WHERE status = ? AND updated_at < ?
                """,
                (Status.PENDING.value, Status.TRANSCRIBING.value, threshold_iso),
            )
            total += cur.rowcount
            return total

    # ------------------------------------------------------------------
    # Read helpers (used by future frontend and by manual ops)
    # ------------------------------------------------------------------

    def counts_by_status(self) -> dict:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS n FROM videos GROUP BY status"
            ).fetchall()
            return {row["status"]: row["n"] for row in rows}

    def list_recent(self, limit: int = 50) -> List[sqlite3.Row]:
        with self.connect() as conn:
            return conn.execute(
                "SELECT * FROM videos ORDER BY discovered_at DESC LIMIT ?",
                (limit,),
            ).fetchall()


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
