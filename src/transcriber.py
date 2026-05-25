"""
Chunk-level transcription + final merge.

Two contracts:

  Transcriber.transcribe_chunk(audio_path) -> str
      Takes one audio chunk file, returns its transcript text.
      Implementations: WhisperApi, Noop. (Local Whisper is a future
      backend; the protocol makes adding it a single-file change.)

  merge_chunks(video_row, chunks, dest) -> Path
      Concatenates per-chunk transcripts (in chunk_index order) into
      the final JSON artifact. Pure function over DB rows.

The pipeline calls transcribe_chunk for each claimed chunk row, then
merge_chunks once all chunks for a video are completed. These two
methods sit on opposite sides of the chunked-state-machine seam.

Why a Protocol (structural typing) and not an ABC:
- One method, three implementations, no shared state. ABC would add
  inheritance for inheritance's sake.
- Tests can pass any callable-like object that walks like a duck.
- Adding a new backend is a single file in src/ that doesn't import
  this module.

Why JSON as the final transcript format:
- The future frontend will want timestamped segments AND a flat text
  view. Emitting both up front means the consumer never has to
  reassemble.
- JSON is greppable and machine-parseable; a plain .txt loses the
  chunk boundaries we worked to preserve.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from pathlib import Path
from typing import Optional, Protocol, Sequence, runtime_checkable

import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

log = logging.getLogger(__name__)

WHISPER_API_URL = "https://api.openai.com/v1/audio/transcriptions"
WHISPER_MODEL = "whisper-1"


# ----------------------------------------------------------------------
# Transcriber protocol
# ----------------------------------------------------------------------

@runtime_checkable
class Transcriber(Protocol):
    """Plug-in point for transcription backends. One method.

    Implementations must raise on permanent failure (e.g. malformed
    audio, auth error) and on retry-exhausted transient failures.
    The pipeline catches and records the failure on the chunk row.
    """
    def transcribe_chunk(self, audio_path: Path) -> str: ...


class NoopTranscriber:
    """Returns a placeholder string. Useful for:
    - end-to-end pipeline tests that shouldn't hit the network,
    - local demos without an OPENAI_API_KEY,
    - CI runs that exercise orchestration but not real transcription.
    """
    def transcribe_chunk(self, audio_path: Path) -> str:
        return f"[noop transcript for {Path(audio_path).name}]"


class WhisperRetryable(RuntimeError):
    """Raised for whisper responses we want tenacity to retry (5xx + 429).

    Distinct from requests.HTTPError because raise_for_status() also
    raises HTTPError for 4xx errors, which we MUST NOT retry (bad
    auth, malformed input — they won't fix themselves and we'd waste
    quota retrying).
    """


class WhisperApiTranscriber:
    """OpenAI Whisper API. One multipart POST per chunk.

    Retry policy:
    - Retry on: connection errors, timeouts, and our own WhisperRetryable
      (which we raise for 5xx + 429).
    - DO NOT retry on: any other requests.HTTPError. 4xx means bad
      request / bad auth — re-sending won't help and burns API budget.
    - Retry-exhausted failures propagate; the pipeline records them
      and schedules the next DB-level attempt via next_attempt_at.
    """
    def __init__(self, *, api_key: str, session: Optional[requests.Session] = None, timeout: int = 120):
        if not api_key:
            raise ValueError("WhisperApiTranscriber requires an api_key")
        self._api_key = api_key
        self._session = session or requests.Session()
        self._timeout = timeout
        # Tenacity decorator constructed in __init__ so we can wrap an
        # instance method and keep `self`. Carefully NOT including
        # requests.HTTPError in the retry filter — see class docstring.
        self._with_retries = retry(
            retry=retry_if_exception_type((
                requests.ConnectionError,
                requests.Timeout,
                WhisperRetryable,
            )),
            stop=stop_after_attempt(4),
            wait=wait_exponential_jitter(initial=2, max=30),
            reraise=True,
        )(self._post_once)

    def transcribe_chunk(self, audio_path: Path) -> str:
        return self._with_retries(audio_path)

    def _post_once(self, audio_path: Path) -> str:
        with open(audio_path, "rb") as audio_file:
            files = {"file": (audio_path.name, audio_file, "audio/mp4")}
            data = {"model": WHISPER_MODEL, "response_format": "text"}
            headers = {"Authorization": f"Bearer {self._api_key}"}
            resp = self._session.post(
                WHISPER_API_URL,
                headers=headers,
                files=files,
                data=data,
                timeout=self._timeout,
            )
        # Retryable transient failures (vendor-side or rate limiting).
        if 500 <= resp.status_code < 600 or resp.status_code == 429:
            raise WhisperRetryable(f"whisper {resp.status_code}: {resp.text[:200]}")
        # 4xx (other than 429) means we sent something the API didn't
        # like; raise_for_status surfaces it and tenacity does NOT retry.
        resp.raise_for_status()
        # response_format=text returns the raw transcript as the body.
        return resp.text.strip()


def make_transcriber(name: str, *, api_key: Optional[str] = None) -> Transcriber:
    """Factory keyed by config.transcriber. Lets the rest of the system
    stay agnostic about which backend is in use.
    """
    name = (name or "noop").lower()
    if name == "noop":
        return NoopTranscriber()
    if name == "whisper_api":
        return WhisperApiTranscriber(api_key=api_key or "")
    if name == "local_whisper":
        raise NotImplementedError("local_whisper backend not implemented in MVP")
    raise ValueError(f"unknown transcriber: {name!r}")


# ----------------------------------------------------------------------
# Merge — pure function
# ----------------------------------------------------------------------

def merge_chunks(
    *,
    video_row: sqlite3.Row,
    chunks: Sequence[sqlite3.Row],
    dest: Path,
) -> Path:
    """Concatenate per-chunk transcripts into one JSON artifact.

    Atomic write: dump to `dest.with_suffix(".json.part")`, os.replace
    to `dest`. Mirrors the downloader's atomicity pattern so consumers
    of the transcript file see either nothing or a complete file.

    `chunks` MUST already be sorted by chunk_index. The caller (Pipeline)
    fetches via list_chunks_for_video which orders explicitly.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)

    payload = {
        "video_id": video_row["id"],
        "source": video_row["source"],
        "external_id": video_row["external_id"],
        "title": video_row["title"],
        "committee": video_row["committee"],
        "published_at": video_row["published_at"],
        "chunks": [
            {
                "chunk_index": c["chunk_index"],
                "start_seconds": c["start_seconds"],
                "end_seconds": c["end_seconds"],
                "text": c["transcript_text"] or "",
            }
            for c in chunks
        ],
        "full_text": "\n\n".join((c["transcript_text"] or "").strip() for c in chunks).strip(),
    }
    tmp = dest.with_suffix(dest.suffix + ".part")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, dest)
    return dest
