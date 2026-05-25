"""
End-to-end pipeline integration test.

This is the test that proves all the modules wire together. Real DB,
real downloader, real ffmpeg (when present), real merge — only the
scraper and the transcriber are stubbed out, and even those use the
production interfaces (the scraper is a tiny Protocol implementation,
the transcriber is NoopTranscriber from the production module).

Specifically it exercises:

  upsert_discovered ->
    claim_for_download -> downloader.download ->
    claim_for_split -> audio.extract_and_chunk ->
    claim_chunks_for_transcription -> NoopTranscriber ->
    claim_for_merge -> merge_chunks ->
  one row with status='completed' on disk

Catches a class of bugs unit tests can't:
  - Field renamed in VideoRecord but not in DB schema
  - Relative-vs-absolute path confusion between stages
  - Status enum value changed but a stage still hard-codes the string
  - A new transient status missed by recover_stuck

Auto-skips when ffmpeg isn't on PATH so CI without ffmpeg stays green.
"""
from __future__ import annotations

import shutil
import socket
import subprocess
import threading
from datetime import datetime, timezone
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Iterator

import pytest
import requests

from src.config import Config
from src.db import Database
from src.models import Source, Status, VideoRecord
from src.pipeline import Pipeline
from src.scrapers.base import Scraper
from src.transcriber import NoopTranscriber


HAS_FFMPEG = shutil.which("ffmpeg") is not None and shutil.which("ffprobe") is not None
requires_ffmpeg = pytest.mark.skipif(
    not HAS_FFMPEG,
    reason="ffmpeg/ffprobe not on PATH; install ffmpeg to run this integration test",
)


# ----------------------------------------------------------------------
# Fixtures
# ----------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _make_test_video(dest: Path, duration: int = 8) -> None:
    """Generate an `duration`-second silent video with ffmpeg. Mono
    16 kHz AAC + a black H.264 frame so the file plays as a real MP4.
    """
    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-f", "lavfi", "-i", f"color=size=64x64:duration={duration}:rate=24:color=black",
        "-f", "lavfi", "-i", "anullsrc=channel_layout=mono:sample_rate=16000",
        "-shortest",
        "-c:v", "libx264", "-c:a", "aac", "-pix_fmt", "yuv420p",
        str(dest),
    ]
    subprocess.run(cmd, check=True, capture_output=True)


@pytest.fixture()
def serve_video(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    """Start a localhost HTTP server that serves a generated test
    video. Yields (video_url, server_root)."""
    server_root = tmp_path / "server_root"
    server_root.mkdir()
    video_path = server_root / "test.mp4"
    _make_test_video(video_path, duration=8)

    port = _free_port()

    def handler(*args, **kw):
        return SimpleHTTPRequestHandler(*args, directory=str(server_root), **kw)

    server = ThreadingHTTPServer(("127.0.0.1", port), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}/test.mp4", server_root
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture()
def config(tmp_path: Path) -> Config:
    """Construct a synthetic Config — no env vars. Every path under
    tmp_path so the test is fully isolated."""
    return Config(
        db_path=tmp_path / "test.db",
        download_dir=tmp_path / "downloads",
        transcript_dir=tmp_path / "transcripts",
        audio_chunk_dir=tmp_path / "chunks",
        log_dir=tmp_path / "logs",
        max_retries=3,
        poll_minutes=60,
        max_age_days=30,
        chunk_seconds=5,            # 8-sec video / 5-sec chunks = 2 chunks
        log_format="console",
        log_level="WARNING",        # quiet during tests
        transcriber="noop",
        openai_api_key=None,
        whisper_model="base",
        user_agent="pipeline-integration-test/0.1",
        http_timeout_seconds=10,
        enable_house=True,
        enable_senate=False,
    )


# ----------------------------------------------------------------------
# A trivial scraper that yields no records — we'll upsert directly.
# Using the real Protocol shape proves the interface is honored.
# ----------------------------------------------------------------------

class _NoopScraper:
    source = "house"
    def discover(self, *, since):
        return []


# ----------------------------------------------------------------------
# The integration test
# ----------------------------------------------------------------------

@requires_ffmpeg
def test_full_pipeline_end_to_end(serve_video, config: Config) -> None:
    video_url, _ = serve_video

    # --- Set up the world: dirs + DB ---
    config.ensure_dirs()
    db = Database(config.db_path)
    db.initialize()

    # Inject a discovered record pointing at the local fixture server.
    record = VideoRecord(
        source=Source.HOUSE.value,
        external_id="INT-010125.mp4",
        title="Integration test hearing",
        committee="Testing",
        published_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        source_page_url="http://127.0.0.1/source-page",
        video_url=video_url,
    )
    new = db.upsert_discovered([record])
    assert new == 1
    assert db.counts_by_status() == {Status.DISCOVERED.value: 1}

    # --- Construct the pipeline with real deps + Noop transcriber ---
    session = requests.Session()
    pipeline = Pipeline(
        config=config,
        db=db,
        scrapers=[_NoopScraper()],
        session=session,
        transcriber=NoopTranscriber(),
    )

    # --- Stage 2: download ---
    summary = pipeline.download_batch(limit=1)
    assert summary == {"claimed": 1, "downloaded": 1, "failed": 0}
    assert db.counts_by_status() == {Status.DOWNLOADED.value: 1}

    # The DB stores a RELATIVE path; the file exists on disk via the join
    [row] = list(db.list_recent(limit=10))
    assert not Path(row["download_path"]).is_absolute()
    assert (config.download_dir / row["download_path"]).exists()

    # --- Stage 3: split (ffmpeg) ---
    summary = pipeline.split_batch(limit=1)
    assert summary == {"claimed": 1, "split": 1, "failed": 0}
    assert db.counts_by_status() == {Status.SPLIT.value: 1}

    # Two chunks (8-sec video at 5-sec chunk_seconds = 2 chunks)
    chunks = db.list_chunks_for_video(row["id"])
    assert len(chunks) == 2
    assert all(not Path(c["audio_path"]).is_absolute() for c in chunks)
    assert all((config.audio_chunk_dir / c["audio_path"]).exists() for c in chunks)
    assert all(c["status"] == Status.PENDING.value for c in chunks)

    # --- Stage 4: transcribe (NoopTranscriber writes placeholder text) ---
    summary = pipeline.transcribe_chunks_batch(limit=10)
    assert summary == {"claimed": 2, "transcribed": 2, "failed": 0}
    chunks = db.list_chunks_for_video(row["id"])
    assert all(c["status"] == Status.COMPLETED.value for c in chunks)
    assert all(c["transcript_text"] for c in chunks)

    # Video is still SPLIT until merge runs (chunks done, video not yet)
    counts = db.counts_by_status()
    assert counts == {Status.SPLIT.value: 1}

    # --- Stage 5: merge ---
    summary = pipeline.merge_batch(limit=1)
    assert summary == {"claimed": 1, "merged": 1, "failed": 0}
    assert db.counts_by_status() == {Status.COMPLETED.value: 1}

    # Final transcript exists on disk at the expected relative location
    [final_row] = list(db.list_recent(limit=10))
    assert not Path(final_row["transcript_path"]).is_absolute()
    transcript_abs = config.transcript_dir / final_row["transcript_path"]
    assert transcript_abs.exists()

    # JSON shape sanity check
    import json
    data = json.loads(transcript_abs.read_text(encoding="utf-8"))
    assert data["video_id"] == row["id"]
    assert data["source"] == Source.HOUSE.value
    assert data["external_id"] == "INT-010125.mp4"
    assert data["committee"] == "Testing"
    assert len(data["chunks"]) == 2
    # Noop transcriber prefixes; both chunks should carry it
    assert all("[noop transcript for" in c["text"] for c in data["chunks"])
    assert data["full_text"]


@requires_ffmpeg
def test_run_once_drives_everything(serve_video, config: Config) -> None:
    """`pipeline.run_once()` should do the same thing in one call.

    Separate from the per-stage test because it verifies the
    orchestration order is correct, not just that each stage works.
    """
    video_url, _ = serve_video
    config.ensure_dirs()
    db = Database(config.db_path)
    db.initialize()
    db.upsert_discovered([VideoRecord(
        source=Source.HOUSE.value,
        external_id="INT-020226.mp4",
        title="Run-once test hearing",
        source_page_url="http://127.0.0.1/source-page",
        video_url=video_url,
    )])

    pipeline = Pipeline(
        config=config, db=db, scrapers=[_NoopScraper()],
        session=requests.Session(), transcriber=NoopTranscriber(),
    )

    summary = pipeline.run_once()

    # Every per-stage counter agrees: 1 video flowed all the way through.
    assert summary["recovered_stuck"] == {"rows": 0}
    # discover_all yields nothing (the NoopScraper is intentional)
    assert summary["discover"]["house"] == {"found": 0, "new": 0, "error": None}
    assert summary["download"]["downloaded"] == 1
    assert summary["split"]["split"] == 1
    assert summary["transcribe"]["transcribed"] == 2  # 2 chunks for an 8-sec / 5-sec-chunk video
    assert summary["merge"]["merged"] == 1
    assert db.counts_by_status() == {Status.COMPLETED.value: 1}


@requires_ffmpeg
def test_pipeline_is_idempotent_on_re_run(serve_video, config: Config) -> None:
    """Running run_once a second time on the same DB does nothing — the
    completed row is invisible to every claim. This is the strongest
    property the pipeline exposes; the unit tests cover idempotency
    per-stage, this test covers it end-to-end."""
    video_url, _ = serve_video
    config.ensure_dirs()
    db = Database(config.db_path)
    db.initialize()
    db.upsert_discovered([VideoRecord(
        source=Source.HOUSE.value,
        external_id="INT-030326.mp4",
        title="Idempotency test",
        source_page_url="http://127.0.0.1/source-page",
        video_url=video_url,
    )])
    pipeline = Pipeline(
        config=config, db=db, scrapers=[_NoopScraper()],
        session=requests.Session(), transcriber=NoopTranscriber(),
    )

    pipeline.run_once()
    assert db.counts_by_status() == {Status.COMPLETED.value: 1}

    # Second run: every stage claims zero rows.
    summary = pipeline.run_once()
    assert summary["download"]["claimed"] == 0
    assert summary["split"]["claimed"] == 0
    assert summary["transcribe"]["claimed"] == 0
    assert summary["merge"]["claimed"] == 0
    assert db.counts_by_status() == {Status.COMPLETED.value: 1}
