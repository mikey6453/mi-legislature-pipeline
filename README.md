# Michigan Legislature Video Pipeline

Monitors the Michigan House and Senate public-hearing video archives, downloads
videos that have not been processed yet, transcribes them, and survives failures
through logging, retries, and resumable state.

## Architecture (one paragraph)

A **single-process modular monolith** in Python. A scheduler triggers a
pipeline that walks five stages — discover, persist, download, transcribe,
finalize — each guarded by an explicit state transition in SQLite. SQLite is
the only source of truth for what we've seen and what we've done. Every stage
is independently re-runnable; running the pipeline ten times in a row produces
the same result as running it once.

## Source strategy

| Source | Page type | Scraper |
|---|---|---|
| Michigan House | Server-rendered HTML | `requests + BeautifulSoup` |
| Michigan Senate (Castus) | JS SPA over public JSON endpoints | `requests` |

Both scrapers use plain HTTP. The Senate page is a SPA, but the
"Share → Download" button calls a public JSON endpoint we reproduce
directly (no browser needed). See [docs/vendor_apis.md](docs/vendor_apis.md)
for the reverse-engineered call sequences. Playwright lives only in
`scripts/` as an investigation tool, not as a runtime dependency.

## Status state machine

```
discovered -> downloading -> downloaded -> transcribing -> completed
     \           \              \              \
      \-> failed_retryable <-----+--------------+ (any stage)
                |
                +-> failed_permanent (after MAX_RETRIES)
```

Every transition is `UPDATE ... WHERE id = ? AND status = ?` — the `AND
status = ?` is an optimistic lock that makes the pipeline safe under any
re-entry pattern.

## Idempotency

1. **Stable external IDs.** House = filename. Senate = Castus `_id`. Stored
   with `UNIQUE(source, external_id)`. Scraper writes are `INSERT ... ON
   CONFLICT DO NOTHING`.
2. **Deterministic file paths.** `data/downloads/{source}/{external_id}.mp4`.
3. **State-gated reads.** Each stage only sees rows in its source state.
4. **Atomic file writes.** Download to `.part`, `os.replace` to final.

## Layout

```
src/
  main.py               CLI entry point
  config.py             Env-driven config; one source of truth
  db.py                 Connection + schema + query helpers
  models.py             VideoRecord dataclass + Status enum
  scheduler.py          APScheduler wrapper (optional)
  pipeline.py           Orchestrates discover -> download -> transcribe
  downloader.py         Atomic streaming download
  transcriber.py        Whisper API / local Whisper
  logging_setup.py      structlog config
  scrapers/
    base.py             Scraper protocol
    house.py            Michigan House (requests + BeautifulSoup)
    senate.py           Michigan Senate (Playwright)

data/
  videos.db             SQLite (created on first run)
  downloads/            *.mp4 files
  transcripts/          *.json transcripts
  logs/                 Rotating log files

tests/
```

## Quickstart

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# One-off run
py -3 -m src.main run-once

# Long-running scheduled mode
py -3 -m src.main serve
```

## Configuration

All config is environment-driven. See `src/config.py` for the full list.
Defaults are sane for local development.

| Env var | Default | Purpose |
|---|---|---|
| `MI_DB_PATH` | `data/videos.db` | SQLite file location |
| `MI_DOWNLOAD_DIR` | `data/downloads` | Where MP4s land |
| `MI_TRANSCRIPT_DIR` | `data/transcripts` | Where transcripts land |
| `MI_LOG_DIR` | `data/logs` | Where logs land |
| `MI_LOG_FORMAT` | `console` | `console` or `json` |
| `MI_MAX_RETRIES` | `5` | Permanent failure threshold |
| `MI_POLL_MINUTES` | `60` | Scheduler interval |
| `MI_TRANSCRIBER` | `whisper_api` | `whisper_api` \| `local_whisper` \| `noop` |
| `OPENAI_API_KEY` | — | Required when `MI_TRANSCRIBER=whisper_api` |

## Why these decisions

See [docs/architecture.md](docs/architecture.md) for the interview-grade
walkthrough of every module, every dependency, and every tradeoff.
