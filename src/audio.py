"""
Audio extraction and time-based chunking via ffmpeg.

One public function — `extract_and_chunk` — which takes a downloaded
video and produces N audio chunks ready for transcription. The chunk
boundaries are uniform (chunk_seconds wide; last chunk is whatever's
left). Output filenames are deterministic (`000.m4a`, `001.m4a`, ...)
so a re-run overwrites byte-identical files instead of duplicating.

Why a system ffmpeg binary, not a Python wrapper:
- ffmpeg is the operational tool we'd reach for during incidents anyway.
- Wrappers (ffmpeg-python, moviepy) add a thin translation layer with
  no real value. We invoke ffmpeg in ~6 lines.
- Build reproducibility is better with a known external binary than a
  pip wrapper that depends on platform-specific ffmpeg shared libs.

Why a single ffmpeg invocation (segment muxer) instead of per-chunk
subprocess calls:
- One decode pass through the source video; per-chunk would decode
  N times. For a 3-hour hearing that's a noticeable cost.
- ffmpeg's `segment` muxer is the documented way to do this. It's
  not a hack; it's the supported flow.

Audio profile choices:
- mono (-ac 1): Whisper API needs mono; saves bandwidth.
- 16 kHz (-ar 16000): Whisper's native sample rate. No quality loss
  for speech vs. higher rates; smaller files.
- AAC 64 kbps (-c:a aac -b:a 64k): comfortable margin under Whisper's
  25 MB request limit at 10-min chunks (~4.8 MB each).
"""

from __future__ import annotations

import json
import logging
import shutil
import subprocess
from pathlib import Path
from typing import List, Optional

log = logging.getLogger(__name__)


class FFmpegMissing(RuntimeError):
    """`ffmpeg` not on PATH. Distinct so the pipeline can surface a
    clear ops error instead of looking like a generic subprocess
    crash."""


class FFmpegError(RuntimeError):
    """ffmpeg returned non-zero. Includes a slice of stderr for triage."""


def ensure_ffmpeg() -> None:
    """Raise FFmpegMissing if ffmpeg isn't on PATH. Call this at startup
    so the pipeline fails fast instead of mid-run.
    """
    if shutil.which("ffmpeg") is None:
        raise FFmpegMissing("ffmpeg not found on PATH; install ffmpeg and retry")
    if shutil.which("ffprobe") is None:
        raise FFmpegMissing("ffprobe not found on PATH; install ffmpeg and retry")


def probe_duration_seconds(video_path: Path) -> float:
    """Return the video's total duration in seconds (float).

    Uses ffprobe's JSON output — robust against ffmpeg version drift
    that occasionally changes the human-readable output.
    """
    ensure_ffmpeg()
    cmd = [
        "ffprobe",
        "-v", "error",
        "-show_entries", "format=duration",
        "-of", "json",
        str(video_path),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise FFmpegError(f"ffprobe failed (rc={proc.returncode}): {proc.stderr[:300]}")
    data = json.loads(proc.stdout)
    try:
        return float(data["format"]["duration"])
    except (KeyError, ValueError, TypeError) as exc:
        raise FFmpegError(f"ffprobe duration parse failed: {data}") from exc


def extract_and_chunk(
    *,
    video_path: Path,
    out_dir: Path,
    chunk_seconds: int = 600,
) -> List[dict]:
    """Extract audio from `video_path` and segment it into N chunks of
    `chunk_seconds`, written to `out_dir`. Returns chunk metadata:

        [{"chunk_index": 0, "start_seconds": 0, "end_seconds": 600,
          "audio_path": "<out_dir>/000.m4a"}, ...]

    Idempotent:
      - `out_dir` is created if missing.
      - ffmpeg is invoked with `-y` so re-running overwrites byte-
        identical outputs.
      - Chunk filenames are deterministic.

    Raises:
        FFmpegMissing: ffmpeg or ffprobe not on PATH.
        FFmpegError:   ffmpeg/ffprobe exited non-zero.
    """
    ensure_ffmpeg()
    out_dir.mkdir(parents=True, exist_ok=True)
    duration = probe_duration_seconds(video_path)

    # Single ffmpeg invocation. -vn drops video; -ac/-ar/-c:a/-b:a
    # encode mono 16 kHz AAC 64 kbps; -f segment + -segment_time slices
    # the encoded stream into chunks at chunk_seconds boundaries.
    pattern = str(out_dir / "%03d.m4a")
    cmd = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel", "error",
        "-y",
        "-i", str(video_path),
        "-vn",
        "-ac", "1",
        "-ar", "16000",
        "-c:a", "aac",
        "-b:a", "64k",
        "-f", "segment",
        "-segment_time", str(chunk_seconds),
        "-reset_timestamps", "1",
        pattern,
    ]
    log.info("audio.ffmpeg_start", extra={"video": str(video_path), "out": str(out_dir)})
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise FFmpegError(
            f"ffmpeg segment failed (rc={proc.returncode}): {proc.stderr[:400]}"
        )

    # Build metadata from the files ffmpeg actually produced. Trusting
    # the disk (rather than computing from duration alone) means we
    # match reality if ffmpeg's segment muxer ever drifts.
    chunks: List[dict] = []
    written = sorted(out_dir.glob("*.m4a"))
    if not written:
        raise FFmpegError("ffmpeg produced no chunk files")

    for i, path in enumerate(written):
        start = i * chunk_seconds
        # Last chunk's end is the source duration; all others are start + chunk_seconds.
        end = int(duration) if i == len(written) - 1 else (i + 1) * chunk_seconds
        chunks.append({
            "chunk_index": i,
            "start_seconds": start,
            "end_seconds": end,
            "audio_path": path,
        })

    log.info("audio.ffmpeg_done", extra={"chunks": len(chunks), "duration": duration})
    return chunks
