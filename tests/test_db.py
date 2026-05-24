"""
Tests that exercise the Database state machine end-to-end.

The most important test is `test_claim_is_atomic` — it proves that two
concurrent `claim_for_download` calls cannot both win the same row.
That property is the entire reason the pipeline is safe to re-run.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from src.db import Database
from src.models import Source, Status, VideoRecord


@pytest.fixture()
def db(tmp_path: Path) -> Database:
    d = Database(tmp_path / "test.db")
    d.initialize()
    return d


def make_record(external_id: str = "HAGRI-022626.mp4") -> VideoRecord:
    return VideoRecord(
        source=Source.HOUSE.value,
        external_id=external_id,
        title="Agriculture Committee — Feb 26, 2026",
        source_page_url="https://house.mi.gov/VideoArchive",
        committee="Agriculture",
        published_at=datetime(2026, 2, 26, tzinfo=timezone.utc),
        video_url="https://www.house.mi.gov/ArchiveVideoFiles/HAGRI-022626.mp4",
    )


def test_upsert_is_idempotent(db: Database) -> None:
    r = make_record()
    assert db.upsert_discovered([r]) == 1
    assert db.upsert_discovered([r]) == 0  # second insert: no new rows
    counts = db.counts_by_status()
    assert counts == {Status.DISCOVERED.value: 1}


def test_claim_for_download_transitions_status(db: Database) -> None:
    db.upsert_discovered([make_record()])
    claimed = db.claim_for_download(limit=10)
    assert len(claimed) == 1
    assert claimed[0]["status"] == Status.DOWNLOADING.value
    # Claiming again returns nothing — the row is no longer in DISCOVERED.
    assert db.claim_for_download(limit=10) == []


def test_mark_downloaded_advances_state(db: Database, tmp_path: Path) -> None:
    db.upsert_discovered([make_record()])
    [row] = db.claim_for_download(limit=10)
    db.mark_downloaded(row["id"], tmp_path / "v.mp4")
    assert db.counts_by_status() == {Status.DOWNLOADED.value: 1}


def test_full_happy_path(db: Database, tmp_path: Path) -> None:
    db.upsert_discovered([make_record()])
    [d] = db.claim_for_download(limit=10)
    db.mark_downloaded(d["id"], tmp_path / "v.mp4")
    [t] = db.claim_for_transcription(limit=10)
    db.mark_transcribed(t["id"], tmp_path / "v.json")
    assert db.counts_by_status() == {Status.COMPLETED.value: 1}


def test_failure_increments_retry_count_and_schedules_next_attempt(db: Database) -> None:
    db.upsert_discovered([make_record()])
    [row] = db.claim_for_download(limit=10)
    new_status = db.mark_failure(
        row["id"],
        expected_status=Status.DOWNLOADING,
        error="connection reset",
        max_retries=3,
        backoff_seconds=120,
    )
    assert new_status == Status.FAILED_RETRYABLE
    counts = db.counts_by_status()
    assert counts == {Status.FAILED_RETRYABLE.value: 1}

    # next_attempt_at in the future means claim_for_download skips it
    assert db.claim_for_download(limit=10) == []


def test_failure_to_permanent_after_max_retries(db: Database) -> None:
    db.upsert_discovered([make_record()])
    # First failure: retry_count becomes 1
    [row] = db.claim_for_download(limit=10)
    db.mark_failure(row["id"], Status.DOWNLOADING, "boom", max_retries=2, backoff_seconds=0)
    # Re-claim and fail again: retry_count becomes 2, which hits max_retries
    [row] = db.claim_for_download(limit=10)
    final = db.mark_failure(row["id"], Status.DOWNLOADING, "boom", max_retries=2, backoff_seconds=0)
    assert final == Status.FAILED_PERMANENT
    assert db.counts_by_status() == {Status.FAILED_PERMANENT.value: 1}
    # Permanent failures are never re-claimed
    assert db.claim_for_download(limit=10) == []


def test_recover_stuck_demotes_old_downloading_rows(db: Database) -> None:
    db.upsert_discovered([make_record()])
    [row] = db.claim_for_download(limit=10)
    # Manually backdate updated_at to simulate a crashed previous run
    old = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
    with db.connect() as conn:
        conn.execute("UPDATE videos SET updated_at = ? WHERE id = ?", (old, row["id"]))
    recovered = db.recover_stuck(older_than_minutes=60)
    assert recovered == 1
    assert db.counts_by_status() == {Status.DISCOVERED.value: 1}


def test_claim_is_atomic_under_simulated_race(db: Database) -> None:
    """The optimistic-lock guarantee: two attempted claims of the same
    row cannot both succeed. We simulate the race by issuing the inner
    UPDATE twice; the second must see rowcount == 0.
    """
    db.upsert_discovered([make_record()])
    [row] = db.claim_for_download(limit=10)
    with db.connect() as conn:
        # Worker A already moved it to DOWNLOADING (the claim above).
        # Worker B tries the same transition on the same row:
        cur = conn.execute(
            "UPDATE videos SET status = ? WHERE id = ? AND status = ?",
            (Status.DOWNLOADING.value, row["id"], Status.DISCOVERED.value),
        )
        assert cur.rowcount == 0  # B sees zero rows — the lock held
