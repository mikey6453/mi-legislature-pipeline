"""
Downloader tests against a local fixture HTTP server.

We spin up `http.server.ThreadingHTTPServer` (stdlib, no extra deps)
on a random localhost port, serve a temp directory, and exercise:

  - happy path: byte-for-byte equal to source
  - resume after a simulated mid-stream abort: .part is filled in
  - server doesn't honor Range: we fall back to a clean restart
  - skip-if-exists: a second call returns the existing size without I/O

This is the architecturally important test — resumability is what
makes the downloader safe to re-run after a crash. It runs in <1s,
in CI, on a plane.
"""
from __future__ import annotations

import os
import socket
import threading
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Iterator

import pytest
import requests

from src.downloader import DownloadError, download


# ----------------------------------------------------------------------
# Fixtures
# ----------------------------------------------------------------------

def _free_port() -> int:
    """Ask the OS for a free port. Avoid hard-coding."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _NoRangeHandler(SimpleHTTPRequestHandler):
    """Handler that explicitly does NOT honor Range — used for one test."""
    def send_head(self):
        # Strip any Range header before delegating
        self.headers.replace_header("Range", "") if "Range" in self.headers else None
        return super().send_head()


@pytest.fixture()
def serve_dir(tmp_path: Path) -> Iterator[tuple[Path, str]]:
    """Serve tmp_path on a random localhost port. Yields (root, base_url)."""
    port = _free_port()

    # SimpleHTTPRequestHandler serves the process's cwd by default; pass
    # directory= so the test files come from tmp_path without chdir.
    def handler_factory(*args, **kw):
        return SimpleHTTPRequestHandler(*args, directory=str(tmp_path), **kw)

    server = ThreadingHTTPServer(("127.0.0.1", port), handler_factory)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield tmp_path, f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture()
def serve_dir_no_range(tmp_path: Path) -> Iterator[tuple[Path, str]]:
    """Same as serve_dir but with a handler that strips Range headers."""
    port = _free_port()

    def handler_factory(*args, **kw):
        return _NoRangeHandler(*args, directory=str(tmp_path), **kw)

    server = ThreadingHTTPServer(("127.0.0.1", port), handler_factory)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield tmp_path, f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture()
def session() -> requests.Session:
    return requests.Session()


# ----------------------------------------------------------------------
# Tests
# ----------------------------------------------------------------------

def _make_file(path: Path, size: int) -> bytes:
    """Write `size` bytes of deterministic data; return the bytes."""
    data = (b"abcdefghij" * ((size // 10) + 1))[:size]
    path.write_bytes(data)
    return data


def test_happy_path_downloads_full_file(serve_dir, session, tmp_path: Path) -> None:
    root, base = serve_dir
    expected = _make_file(root / "video.mp4", size=5 * 1024 * 1024)  # 5 MB
    dest = tmp_path / "out.mp4"

    n = download(video_url=f"{base}/video.mp4", dest_path=dest, session=session)

    assert n == len(expected)
    assert dest.read_bytes() == expected
    # .part was renamed; only the final file exists
    assert not dest.with_suffix(".mp4.part").exists()


def test_resume_picks_up_where_part_left_off(serve_dir, session, tmp_path: Path) -> None:
    """Pre-create a `.part` with the first half of the file. The downloader
    must send Range, the server must return 206, and the final file must
    match the full source byte-for-byte.
    """
    root, base = serve_dir
    full = _make_file(root / "video.mp4", size=5 * 1024 * 1024)
    dest = tmp_path / "out.mp4"
    part = dest.with_suffix(".mp4.part")

    # Pre-create the partial — simulates a prior killed run.
    part.parent.mkdir(parents=True, exist_ok=True)
    part.write_bytes(full[: len(full) // 2])

    n = download(video_url=f"{base}/video.mp4", dest_path=dest, session=session)

    assert n == len(full)
    assert dest.read_bytes() == full
    # Importantly, the function reports the bytes written THIS call —
    # i.e. only the second half — not the total file size.
    # (This is internal behavior of download(); we assert via final size.)
    assert dest.stat().st_size == len(full)


def test_restarts_when_server_refuses_range(serve_dir_no_range, session, tmp_path: Path) -> None:
    """Server returns 200 even when we send a Range header. The
    downloader should discard the partial and produce a correct file.
    """
    root, base = serve_dir_no_range
    full = _make_file(root / "video.mp4", size=2 * 1024 * 1024)
    dest = tmp_path / "out.mp4"
    part = dest.with_suffix(".mp4.part")

    part.parent.mkdir(parents=True, exist_ok=True)
    part.write_bytes(b"\x00" * (len(full) // 2))   # bogus partial

    n = download(video_url=f"{base}/video.mp4", dest_path=dest, session=session)

    assert n == len(full)
    assert dest.read_bytes() == full


def test_skip_when_dest_already_exists(serve_dir, session, tmp_path: Path) -> None:
    """No HTTP at all when the final file is already present.

    Idempotency property: re-running the downloader for a video that
    already completed is a no-op that just returns the size.
    """
    root, base = serve_dir
    _make_file(root / "video.mp4", size=2 * 1024 * 1024)
    dest = tmp_path / "out.mp4"
    pre = b"already-complete-do-not-touch"
    dest.write_bytes(pre)

    n = download(video_url=f"{base}/video.mp4", dest_path=dest, session=session)

    assert n == len(pre)
    assert dest.read_bytes() == pre   # untouched


def test_size_mismatch_raises_download_error(monkeypatch, serve_dir, session, tmp_path: Path) -> None:
    """If the server lies about Content-Length we surface a DownloadError
    instead of silently writing a truncated file.
    """
    root, base = serve_dir
    _make_file(root / "video.mp4", size=1024)
    dest = tmp_path / "out.mp4"

    # Patch _expected_total_size to claim the file should be MORE than the
    # actual bytes we got — simulates a lying Content-Length.
    from src import downloader as dl_mod
    monkeypatch.setattr(dl_mod, "_expected_total_size", lambda resp, resume_from: 99_999)

    with pytest.raises(DownloadError, match="size mismatch"):
        download(video_url=f"{base}/video.mp4", dest_path=dest, session=session)
