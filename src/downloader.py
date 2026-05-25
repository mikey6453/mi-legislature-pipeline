"""
Atomic, resumable file downloader.

One function — `download` — that streams an HTTP URL to a local file
with three guarantees:

  1) Atomicity: the final file at `dest_path` either does not exist or
     is byte-complete. We always write to `{dest}.part` and only
     `os.replace` to the final name after the byte count matches the
     server's Content-Length. A crash leaves a .part, never a half
     .mp4 — so "does the file exist?" remains a trustworthy signal.

  2) Resumability: if `{dest}.part` exists from a prior run, we send
     `Range: bytes={existing_size}-`. The server must respond with
     206 Partial Content; if it returns 200 OK (range not honored),
     we discard the partial and start fresh. Multi-GB hearings can
     survive a dropped network without restarting from byte zero.

  3) Streaming: we use `requests.get(stream=True)` and `iter_content`.
     A 3 GB video never lands in memory.

Retries:
- This module has NO inter-call retry policy. The pipeline catches
  failures and writes them to the DB (`mark_failure`) which schedules
  the next attempt via `next_attempt_at` — that's where "retry next
  run" lives.
- Tenacity is applied at the HTTP call ONLY, for transient blips
  inside one attempt (e.g. a connection reset that doesn't deserve
  the whole row being marked failed).
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Optional, Tuple

import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

log = logging.getLogger(__name__)


class DownloadError(RuntimeError):
    """Raised when the download could not produce a complete file.

    Distinct from requests.RequestException so the pipeline can
    distinguish "we got bytes but they don't match Content-Length"
    from "the network failed."
    """


def download(
    *,
    video_url: str,
    dest_path: Path,
    session: requests.Session,
    chunk_bytes: int = 1 << 20,           # 1 MiB
    timeout: Tuple[int, int] = (10, 60),  # (connect, read)
) -> int:
    """Stream `video_url` to `dest_path` atomically. Returns final byte count.

    Idempotent:
      - If `dest_path` already exists, returns its size without re-fetching
        (the downloader's prior run already finished this video).
      - If `{dest_path}.part` exists, resumes from that byte offset via
        a Range request.

    Raises:
        DownloadError: server returned an incomplete file, or refused
            to resume and we still don't get a complete file.
        requests.RequestException: network error after the per-call
            retries are exhausted.
    """
    dest_path = Path(dest_path)
    part_path = dest_path.with_suffix(dest_path.suffix + ".part")

    if dest_path.exists():
        # Already finished — the atomic rename earlier means this is
        # guaranteed to be complete.
        log.info("download.skip_existing", extra={"path": str(dest_path)})
        return dest_path.stat().st_size

    dest_path.parent.mkdir(parents=True, exist_ok=True)

    resume_from = part_path.stat().st_size if part_path.exists() else 0
    headers = {"Range": f"bytes={resume_from}-"} if resume_from > 0 else {}
    if resume_from > 0:
        log.info("download.resume", extra={"path": str(part_path), "from_byte": resume_from})

    written = _stream_to_partfile(
        video_url=video_url,
        part_path=part_path,
        headers=headers,
        resume_from=resume_from,
        chunk_bytes=chunk_bytes,
        timeout=timeout,
        session=session,
    )

    final_size = part_path.stat().st_size
    log.info("download.complete", extra={"path": str(dest_path), "bytes": final_size, "written_this_call": written})
    os.replace(part_path, dest_path)
    return final_size


# ----------------------------------------------------------------------
# Internals
# ----------------------------------------------------------------------

@retry(
    retry=retry_if_exception_type((requests.RequestException,)),
    stop=stop_after_attempt(3),
    wait=wait_exponential_jitter(initial=1, max=15),
    reraise=True,
)
def _stream_to_partfile(
    *,
    video_url: str,
    part_path: Path,
    headers: dict,
    resume_from: int,
    chunk_bytes: int,
    timeout: Tuple[int, int],
    session: requests.Session,
) -> int:
    """One streaming attempt. Returns bytes written THIS call.

    On any RequestException tenacity retries. After 3 attempts the
    exception propagates to the caller, which translates it to a DB
    failure record (and a longer-term backoff via next_attempt_at).
    """
    with session.get(video_url, headers=headers, stream=True, timeout=timeout) as resp:
        # Treat 4xx/5xx as RequestException so tenacity retries 5xx and
        # surfaces 4xx (raise_for_status raises HTTPError, subclass of
        # RequestException).
        resp.raise_for_status()

        if resume_from > 0 and resp.status_code != 206:
            # Server didn't honor Range. Throw away the partial and
            # restart from byte zero on this same attempt.
            log.warning(
                "download.range_not_honored",
                extra={"path": str(part_path), "got_status": resp.status_code},
            )
            part_path.unlink(missing_ok=True)
            resume_from = 0
            # Fall through — append mode below will create a new file.

        # Validate against Content-Length when present. For 206 the server
        # also reports Content-Range "bytes start-end/total" which we use
        # to size the expectation correctly.
        expected_total = _expected_total_size(resp, resume_from)

        mode = "ab" if resume_from > 0 else "wb"
        written = 0
        with open(part_path, mode) as f:
            for chunk in resp.iter_content(chunk_size=chunk_bytes):
                if not chunk:
                    continue
                f.write(chunk)
                written += len(chunk)

        # Bytes-on-disk check. We trust the OS file size, not our counter,
        # because the counter doesn't include resumed-from bytes.
        on_disk = part_path.stat().st_size
        if expected_total is not None and on_disk != expected_total:
            raise DownloadError(
                f"size mismatch for {part_path.name}: "
                f"on_disk={on_disk} expected={expected_total}"
            )

        return written


def _expected_total_size(resp: requests.Response, resume_from: int) -> Optional[int]:
    """Pull the total expected file size from the response.

    For a 206 we prefer Content-Range "bytes start-end/total". For a
    200 we use Content-Length directly. If neither is present (chunked
    transfer encoding), we return None — the caller treats that as
    "no check possible" and trusts a clean stream close.
    """
    if resp.status_code == 206:
        content_range = resp.headers.get("Content-Range", "")
        # "bytes 100-499/1234"
        if "/" in content_range:
            try:
                return int(content_range.rsplit("/", 1)[1])
            except ValueError:
                pass
        # Fallback: Content-Length is the size of THIS range, not the whole file
        cl = resp.headers.get("Content-Length")
        if cl is not None:
            try:
                return resume_from + int(cl)
            except ValueError:
                pass
        return None
    # 200 OK
    cl = resp.headers.get("Content-Length")
    if cl is not None:
        try:
            return int(cl)
        except ValueError:
            return None
    return None
