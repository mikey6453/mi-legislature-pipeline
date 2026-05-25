"""
Audio extraction + chunking tests.

Two flavors of tests:
- **Pure logic** (always runs): the ensure_ffmpeg() check, and
  metadata-from-file behavior is exercised indirectly via the
  ffmpeg integration test below.
- **Integration** (auto-skips when ffmpeg isn't on PATH): generates
  a 25-second silent test video with ffmpeg itself, then runs
  extract_and_chunk and asserts file count + per-chunk metadata.

The integration test is the right test here: ffmpeg's argument
shape is the contract we're checking, and there's no honest way
to verify that without invoking ffmpeg. Mocking subprocess would
verify only that we constructed the args we wrote, not that the
args actually work.
"""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from src.audio import (
    FFmpegMissing,
    ensure_ffmpeg,
    extract_and_chunk,
    probe_duration_seconds,
)


HAS_FFMPEG = shutil.which("ffmpeg") is not None and shutil.which("ffprobe") is not None

requires_ffmpeg = pytest.mark.skipif(
    not HAS_FFMPEG, reason="ffmpeg/ffprobe not on PATH; install ffmpeg to run this test"
)


def test_ensure_ffmpeg_raises_when_missing(monkeypatch) -> None:
    monkeypatch.setattr("shutil.which", lambda *_: None)
    with pytest.raises(FFmpegMissing):
        ensure_ffmpeg()


@requires_ffmpeg
def test_extract_and_chunk_produces_expected_chunks(tmp_path: Path) -> None:
    """Generate a 25-second silent test video with ffmpeg, then chunk
    it at 10-second boundaries. Expect 3 chunks (0-10, 10-20, 20-25)
    with correct start/end metadata.
    """
    video = tmp_path / "silent.mp4"
    # Create a 25-second silent video (color bars + silent audio)
    create = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-f", "lavfi", "-i", "color=size=64x64:duration=25:rate=24:color=black",
        "-f", "lavfi", "-i", "anullsrc=channel_layout=mono:sample_rate=16000",
        "-shortest", "-c:v", "libx264", "-c:a", "aac", "-pix_fmt", "yuv420p",
        str(video),
    ]
    proc = subprocess.run(create, capture_output=True, text=True)
    assert proc.returncode == 0, f"fixture video creation failed: {proc.stderr}"

    out_dir = tmp_path / "chunks"
    chunks = extract_and_chunk(video_path=video, out_dir=out_dir, chunk_seconds=10)

    # Three chunks: 0-10, 10-20, 20-25 (last one short)
    assert len(chunks) == 3

    for i, c in enumerate(chunks):
        assert c["chunk_index"] == i
        assert c["start_seconds"] == i * 10
        assert Path(c["audio_path"]).exists()
        assert Path(c["audio_path"]).name == f"{i:03d}.m4a"

    # First two chunks are full-width; last is short
    assert chunks[0]["end_seconds"] == 10
    assert chunks[1]["end_seconds"] == 20
    assert 20 <= chunks[2]["end_seconds"] <= 26   # ffprobe duration is ~25s


@requires_ffmpeg
def test_extract_and_chunk_is_idempotent(tmp_path: Path) -> None:
    """Running extract_and_chunk twice produces the same set of chunks
    (overwritten in place — no growth).
    """
    video = tmp_path / "silent.mp4"
    subprocess.run(
        ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
         "-f", "lavfi", "-i", "color=size=64x64:duration=12:rate=24:color=black",
         "-f", "lavfi", "-i", "anullsrc=channel_layout=mono:sample_rate=16000",
         "-shortest", "-c:v", "libx264", "-c:a", "aac", "-pix_fmt", "yuv420p",
         str(video)],
        check=True, capture_output=True,
    )
    out_dir = tmp_path / "chunks"
    chunks_a = extract_and_chunk(video_path=video, out_dir=out_dir, chunk_seconds=5)
    sizes_a = [Path(c["audio_path"]).stat().st_size for c in chunks_a]

    chunks_b = extract_and_chunk(video_path=video, out_dir=out_dir, chunk_seconds=5)
    sizes_b = [Path(c["audio_path"]).stat().st_size for c in chunks_b]

    assert len(chunks_a) == len(chunks_b)
    assert sizes_a == sizes_b


@requires_ffmpeg
def test_probe_duration_returns_float_seconds(tmp_path: Path) -> None:
    video = tmp_path / "silent.mp4"
    subprocess.run(
        ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
         "-f", "lavfi", "-i", "color=size=64x64:duration=7:rate=24:color=black",
         "-f", "lavfi", "-i", "anullsrc=channel_layout=mono:sample_rate=16000",
         "-shortest", "-c:v", "libx264", "-c:a", "aac", "-pix_fmt", "yuv420p",
         str(video)],
        check=True, capture_output=True,
    )
    duration = probe_duration_seconds(video)
    assert 6.5 <= duration <= 7.5
