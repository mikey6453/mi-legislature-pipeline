"""
Transcriber tests.

We do NOT hit the real Whisper API in unit tests. The contract we care
about — multipart shape, retry on 5xx/429, no retry on 4xx — is
verified with a fake requests.Session.

merge_chunks is a pure function over sqlite3.Row-shaped dicts; tested
with a stand-in mapping.
"""
from __future__ import annotations

import io
import json
from pathlib import Path

import pytest
import requests

from src.transcriber import (
    NoopTranscriber,
    WhisperApiTranscriber,
    make_transcriber,
    merge_chunks,
)


# ----------------------------------------------------------------------
# NoopTranscriber + factory
# ----------------------------------------------------------------------

def test_noop_transcriber_returns_placeholder(tmp_path: Path) -> None:
    audio = tmp_path / "001.m4a"
    audio.write_bytes(b"x")
    assert NoopTranscriber().transcribe_chunk(audio) == "[noop transcript for 001.m4a]"


def test_make_transcriber_factory() -> None:
    assert isinstance(make_transcriber("noop"), NoopTranscriber)
    assert isinstance(make_transcriber("whisper_api", api_key="sk-test"), WhisperApiTranscriber)
    with pytest.raises(NotImplementedError):
        make_transcriber("local_whisper")
    with pytest.raises(ValueError):
        make_transcriber("nonsense")


def test_whisper_requires_api_key() -> None:
    with pytest.raises(ValueError, match="api_key"):
        WhisperApiTranscriber(api_key="")


# ----------------------------------------------------------------------
# WhisperApiTranscriber against a fake session
# ----------------------------------------------------------------------

class _FakeResp:
    def __init__(self, status_code: int, text: str = ""):
        self.status_code = status_code
        self.text = text

    def raise_for_status(self) -> None:
        if 400 <= self.status_code < 600:
            raise requests.HTTPError(f"{self.status_code}")


class _FakeSession:
    def __init__(self, responses: list):
        self.responses = list(responses)
        self.calls: list[dict] = []

    def post(self, url: str, *, headers, files, data, timeout):
        # Record what we sent (verifying the API contract)
        self.calls.append({
            "url": url,
            "auth": headers.get("Authorization", ""),
            "model": data.get("model"),
            "format": data.get("response_format"),
            "filename": files["file"][0],
        })
        return self.responses.pop(0)


def test_whisper_happy_path_returns_text(tmp_path: Path) -> None:
    audio = tmp_path / "001.m4a"
    audio.write_bytes(b"binary audio")
    session = _FakeSession([_FakeResp(200, " hello world  ")])
    w = WhisperApiTranscriber(api_key="sk-test", session=session)
    out = w.transcribe_chunk(audio)
    assert out == "hello world"
    # API contract check
    [call] = session.calls
    assert call["url"].endswith("/v1/audio/transcriptions")
    assert call["auth"] == "Bearer sk-test"
    assert call["model"] == "whisper-1"
    assert call["format"] == "text"
    assert call["filename"] == "001.m4a"


def test_whisper_retries_on_5xx_then_succeeds(tmp_path: Path) -> None:
    audio = tmp_path / "001.m4a"
    audio.write_bytes(b"x")
    session = _FakeSession([
        _FakeResp(503, "down"),
        _FakeResp(500, "down"),
        _FakeResp(200, "finally ok"),
    ])
    w = WhisperApiTranscriber(api_key="sk-test", session=session)
    # Patch tenacity wait to zero so the test isn't slow
    w._with_retries.retry.wait = lambda *a, **kw: 0
    out = w.transcribe_chunk(audio)
    assert out == "finally ok"
    assert len(session.calls) == 3


def test_whisper_does_not_retry_4xx(tmp_path: Path) -> None:
    audio = tmp_path / "001.m4a"
    audio.write_bytes(b"x")
    session = _FakeSession([_FakeResp(400, "bad request")])
    w = WhisperApiTranscriber(api_key="sk-test", session=session)
    with pytest.raises(requests.HTTPError):
        w.transcribe_chunk(audio)
    # Only one call — no retry on 4xx (other than 429)
    assert len(session.calls) == 1


def test_whisper_retries_on_429(tmp_path: Path) -> None:
    audio = tmp_path / "001.m4a"
    audio.write_bytes(b"x")
    session = _FakeSession([_FakeResp(429, "slow down"), _FakeResp(200, "ok")])
    w = WhisperApiTranscriber(api_key="sk-test", session=session)
    w._with_retries.retry.wait = lambda *a, **kw: 0
    assert w.transcribe_chunk(audio) == "ok"
    assert len(session.calls) == 2


# ----------------------------------------------------------------------
# merge_chunks
# ----------------------------------------------------------------------

def _row(**fields) -> dict:
    """Dict that looks-and-quacks like sqlite3.Row for the indexing
    that merge_chunks does. Real Rows also support [int] indexing but
    merge_chunks uses only string keys.
    """
    return fields


def test_merge_chunks_produces_expected_json_shape(tmp_path: Path) -> None:
    video = _row(
        id=42,
        source="house",
        external_id="HAGRI-022626.mp4",
        title="Agriculture — Feb 26, 2026",
        committee="Agriculture",
        published_at="2026-02-26T00:00:00+00:00",
    )
    chunks = [
        _row(chunk_index=0, start_seconds=0,   end_seconds=600,  transcript_text="hello"),
        _row(chunk_index=1, start_seconds=600, end_seconds=1200, transcript_text="world"),
        _row(chunk_index=2, start_seconds=1200, end_seconds=1234, transcript_text=""),
    ]
    dest = tmp_path / "transcript.json"
    out = merge_chunks(video_row=video, chunks=chunks, dest=dest)
    assert out == dest
    assert dest.exists()
    # No leftover .part file
    assert not (dest.with_suffix(".json.part")).exists()
    data = json.loads(dest.read_text(encoding="utf-8"))
    assert data["video_id"] == 42
    assert data["external_id"] == "HAGRI-022626.mp4"
    assert len(data["chunks"]) == 3
    assert data["chunks"][1]["text"] == "world"
    # full_text joins with blank-line separator and skips trailing empty chunks
    assert data["full_text"] == "hello\n\nworld"


def test_merge_chunks_is_atomic(tmp_path: Path) -> None:
    """Verify the os.replace happens — no stale .part hanging around."""
    video = _row(id=1, source="house", external_id="X", title="t",
                 committee=None, published_at=None)
    chunks = [_row(chunk_index=0, start_seconds=0, end_seconds=10, transcript_text="x")]
    dest = tmp_path / "final.json"
    merge_chunks(video_row=video, chunks=chunks, dest=dest)
    assert dest.exists()
    assert not dest.with_suffix(".json.part").exists()
