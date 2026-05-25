"""
CLI entry point.

Subcommands:

    init-db    Create the schema and the on-disk directories. Idempotent.
    discover   Run all enabled scrapers and upsert new records into the DB.
    status     Print counts_by_status() — fast operations check.

Invocation:

    py -3 -m src.main init-db
    py -3 -m src.main discover
    py -3 -m src.main status

The argparse layout deliberately mirrors the pipeline's stage names so
adding `download`, `transcribe`, etc. is one new function each.

Why argparse and not Click or Typer:
- Argparse is stdlib. Zero dependency cost.
- Five subcommands with no fancy options doesn't justify a framework.
- A reader can audit this file in one screen with no extra imports.

Scheduling lives outside this process (Windows Task Scheduler, cron,
or `serve` mode once we add APScheduler). This file is the COMMAND
that gets scheduled.
"""

from __future__ import annotations

import argparse
import sys
from typing import List

import requests

# Load .env into os.environ BEFORE config.load_config() reads it.
# Best-effort: if python-dotenv isn't installed or no .env exists, we
# silently fall back to whatever's in the real process environment.
# Production deployments (Docker, systemd, AWS, etc.) inject env vars
# the normal way and don't need a .env file at all.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# Delegate TLS root-of-trust to the OS store ONLY on Windows.
# Why: certifi's bundle can drift from the Windows system store and
# block legitimate hosts (e.g. house.mi.gov on some Python installs).
# Linux + macOS ship a working CA bundle that requests/certifi uses
# correctly out of the box, and on Linux truststore's global SSL patch
# fights urllib3's internal patches and triggers infinite recursion
# inside the requests stack — confirmed live during demo. Restrict to
# Windows where the trade is unambiguously worth it.
import sys
if sys.platform == "win32":
    try:
        import truststore
        truststore.inject_into_ssl()
    except ImportError:
        pass

from .config import Config, load_config
from .db import Database
from .logging_setup import get_logger, setup_logging
from .pipeline import Pipeline
from .scrapers.base import Scraper
from .scrapers.house import HouseScraper
from .scrapers.senate import SenateScraper
from .transcriber import make_transcriber


def _build_session(config: Config) -> requests.Session:
    """One requests.Session for all HTTP. Shares connection pool, sets
    our User-Agent, and is mockable for tests.
    """
    session = requests.Session()
    session.headers.update({"User-Agent": config.user_agent})
    return session


def _build_scrapers(config: Config, session: requests.Session) -> List[Scraper]:
    """Return the scrapers enabled by config. The pipeline doesn't care
    how many or which; it just iterates whatever it gets.
    """
    scrapers: List[Scraper] = []
    if config.enable_house:
        scrapers.append(HouseScraper(session=session, timeout_seconds=config.http_timeout_seconds))
    if config.enable_senate:
        scrapers.append(SenateScraper(session=session, timeout_seconds=config.http_timeout_seconds))
    return scrapers


def _bootstrap() -> tuple[Config, Database]:
    """Load config, ensure dirs, configure logging, initialize the DB.
    Every subcommand calls this first.
    """
    config = load_config()
    config.ensure_dirs()
    setup_logging(config.log_dir, config.log_format, config.log_level)
    db = Database(config.db_path)
    db.initialize()
    return config, db


# ----------------------------------------------------------------------
# Subcommand handlers — each returns a Unix exit code (0 = ok).
# ----------------------------------------------------------------------

def cmd_init_db(_args: argparse.Namespace) -> int:
    config, db = _bootstrap()
    log = get_logger(__name__)
    log.info("init_db.done", db_path=str(config.db_path))
    return 0


def _build_pipeline(config: Config, db: Database) -> Pipeline:
    session = _build_session(config)
    scrapers = _build_scrapers(config, session)
    transcriber = make_transcriber(config.transcriber, api_key=config.openai_api_key)
    return Pipeline(
        config=config, db=db, scrapers=scrapers, session=session, transcriber=transcriber,
    )


def cmd_discover(_args: argparse.Namespace) -> int:
    config, db = _bootstrap()
    log = get_logger(__name__)
    pipeline = _build_pipeline(config, db)
    if not pipeline._scrapers:  # type: ignore[attr-defined]
        log.warning("discover.no_scrapers_enabled")
        return 0
    results = pipeline.discover_all()
    log.info("discover.summary", results=results)
    # Exit non-zero only if EVERY source failed — partial progress is success.
    if results and all(r["error"] is not None for r in results.values()):
        return 2
    return 0


def cmd_download(args: argparse.Namespace) -> int:
    config, db = _bootstrap()
    log = get_logger(__name__)
    pipeline = _build_pipeline(config, db)
    summary = pipeline.download_batch(limit=args.limit)
    log.info("download.summary", **summary)
    return 0


def cmd_split(args: argparse.Namespace) -> int:
    config, db = _bootstrap()
    log = get_logger(__name__)
    pipeline = _build_pipeline(config, db)
    summary = pipeline.split_batch(limit=args.limit)
    log.info("split.summary", **summary)
    return 0


def cmd_transcribe(args: argparse.Namespace) -> int:
    config, db = _bootstrap()
    log = get_logger(__name__)
    pipeline = _build_pipeline(config, db)
    summary = pipeline.transcribe_chunks_batch(limit=args.limit)
    log.info("transcribe.summary", **summary)
    return 0


def cmd_merge(args: argparse.Namespace) -> int:
    config, db = _bootstrap()
    log = get_logger(__name__)
    pipeline = _build_pipeline(config, db)
    summary = pipeline.merge_batch(limit=args.limit)
    log.info("merge.summary", **summary)
    return 0


def cmd_run_once(_args: argparse.Namespace) -> int:
    """All five stages in order — the entry point cron should call."""
    config, db = _bootstrap()
    log = get_logger(__name__)
    pipeline = _build_pipeline(config, db)
    summary = pipeline.run_once()
    log.info("run_once.summary", **summary)
    return 0


def cmd_serve(_args: argparse.Namespace) -> int:
    """Long-running scheduler loop. Use cron for production deployments;
    this is for demos and dev. Lazy-imports APScheduler so the rest of
    the CLI doesn't pay the import cost if you never run `serve`.
    """
    config, db = _bootstrap()
    log = get_logger(__name__)
    pipeline = _build_pipeline(config, db)
    from .scheduler import serve as run_serve  # local import (lazy dep)
    log.info("serve.starting", poll_minutes=config.poll_minutes)
    run_serve(pipeline.run_once, poll_minutes=config.poll_minutes)
    return 0


def cmd_recover(args: argparse.Namespace) -> int:
    """Demote any rows stuck in transient states (DOWNLOADING/SPLITTING/
    MERGING/chunk-TRANSCRIBING) whose updated_at is older than --minutes.

    Run at startup of `serve` mode, or manually when you know a previous
    run was killed.
    """
    config, db = _bootstrap()
    log = get_logger(__name__)
    n = db.recover_stuck(older_than_minutes=args.minutes)
    log.info("recover.done", rows_recovered=n, threshold_minutes=args.minutes)
    print(f"recovered {n} stuck rows (older than {args.minutes} min)")
    return 0


def cmd_status(_args: argparse.Namespace) -> int:
    config, db = _bootstrap()
    counts = db.counts_by_status()
    # Plain stdout so this is grep-friendly in shell pipelines.
    if not counts:
        print("(database is empty)")
    else:
        width = max(len(k) for k in counts)
        for status, n in sorted(counts.items()):
            print(f"{status.ljust(width)}  {n}")
    return 0


# ----------------------------------------------------------------------
# argparse wiring
# ----------------------------------------------------------------------

def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mi-legislature",
        description="Michigan Legislature video pipeline.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("init-db", help="Create schema and data directories.").set_defaults(func=cmd_init_db)
    subparsers.add_parser("discover", help="Run all enabled scrapers and upsert new videos.").set_defaults(func=cmd_discover)

    download = subparsers.add_parser("download", help="Download up to --limit pending videos.")
    download.add_argument("--limit", type=int, default=5, help="Max videos to download this run (default 5).")
    download.set_defaults(func=cmd_download)

    split = subparsers.add_parser("split", help="Extract+chunk audio for downloaded videos (requires ffmpeg).")
    split.add_argument("--limit", type=int, default=2)
    split.set_defaults(func=cmd_split)

    transcribe = subparsers.add_parser("transcribe", help="Transcribe pending chunks.")
    transcribe.add_argument("--limit", type=int, default=10)
    transcribe.set_defaults(func=cmd_transcribe)

    merge = subparsers.add_parser("merge", help="Merge completed chunks into final transcripts.")
    merge.add_argument("--limit", type=int, default=5)
    merge.set_defaults(func=cmd_merge)

    subparsers.add_parser(
        "run-once",
        help="Run all five stages once (the command cron should call).",
    ).set_defaults(func=cmd_run_once)

    subparsers.add_parser(
        "serve",
        help="Long-running scheduler loop (in-process, APScheduler).",
    ).set_defaults(func=cmd_serve)

    recover = subparsers.add_parser("recover", help="Demote rows stuck in transient states.")
    recover.add_argument("--minutes", type=int, default=60, help="Rows untouched for this many minutes are demoted.")
    recover.set_defaults(func=cmd_recover)

    subparsers.add_parser("status", help="Print counts of rows per status.").set_defaults(func=cmd_status)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
