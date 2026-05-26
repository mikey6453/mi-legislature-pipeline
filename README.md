# Michigan Legislature Video Pipeline

Monitors the Michigan House and Senate public-hearing video archives, downloads
videos that have not been processed yet, transcribes them, and survives failures
through logging, retries, and resumable state.

## Architecture (one paragraph)

A **single-process modular monolith** in Python. OS-level cron (or
Windows Task Scheduler) triggers a pipeline that walks five stages —
discover, download, split, transcribe, merge — each guarded by an
explicit state transition in SQLite. SQLite is the only source of
truth for what we've seen and what we've done. Every stage is
independently re-runnable; running the pipeline ten times in a row
produces the same result as running it once.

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
discovered -> downloading -> downloaded -> splitting -> split -> merging -> completed
     \           \              \             \           \         \
      \-> failed_retryable <----+--------------+-----------+---------+ (any stage)
                |
                +-> failed_permanent (after MAX_RETRIES)
```

Chunks (children of `split` videos) run a parallel sub-state machine:
`pending -> transcribing -> completed` (with the same failure transitions).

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
  main.py               argparse CLI entry point
  config.py             Env-driven config; one immutable Config dataclass
  db.py                 SQLite connection + schema + every SQL statement
  models.py             VideoRecord dataclass + Status enum
  pipeline.py           Orchestrates the 5 stages
  downloader.py         Atomic, range-resumable streaming download
  audio.py              ffmpeg audio extraction + chunking
  transcriber.py        Whisper API + Noop + merge_chunks
  logging_setup.py      structlog config
  scrapers/
    base.py             Scraper protocol
    house.py            Michigan House (requests + BeautifulSoup)
    senate.py           Michigan Senate (Castus JSON API)

data/
  videos.db             SQLite (created on first run)
  downloads/            *.mp4 files
  audio_chunks/         per-video *.m4a chunks
  transcripts/          *.json transcripts
  logs/                 Rotating log files

tests/
```

## Quickstart

Two ways to run: **Docker** (recommended for anyone who just wants to use it)
or **venv** (recommended if you're developing on it).

### Docker

The Dockerfile bundles `ffmpeg` + Python + all deps. The only host
requirement is Docker.

```powershell
# 1) Provide secrets — copy the template and paste your OpenAI key
copy .env.example .env
# (edit .env, set OPENAI_API_KEY)

# 2) Build the image (one-time, ~2 min the first time)
docker build -t mi-legislature .

# 3) Run any subcommand. `./data` is mounted so state persists across runs.
docker run --rm -v "${PWD}/data:/app/data" --env-file .env mi-legislature init-db
docker run --rm -v "${PWD}/data:/app/data" --env-file .env mi-legislature discover
docker run --rm -v "${PWD}/data:/app/data" --env-file .env mi-legislature status

# Or, with docker compose (less typing):
docker compose run --rm pipeline status
docker compose run --rm pipeline run-once
```

> **Git Bash on Windows note:** the `/app/data` path inside the `-v` flag
> gets mangled by MSYS path conversion. Either prefix with
> `MSYS_NO_PATHCONV=1` and use `$(pwd -W)`, or — much easier — run the
> docker commands from PowerShell where `${PWD}` works natively.
> `docker compose` sidesteps the issue entirely.

### venv (local development)

Lighter for iteration; you'll need `ffmpeg` on PATH separately
(`winget install ffmpeg` or `brew install ffmpeg`).

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# First time: create the schema + data directories
py -3 -m src.main init-db

# Run the discovery stage once (scrapes both sources, upserts new rows)
py -3 -m src.main discover

# Inspect the row counts by status
py -3 -m src.main status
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
| `MI_TRANSCRIBER` | `whisper_api` | `whisper_api` \| `noop` |
| `OPENAI_API_KEY` | — | Required when `MI_TRANSCRIBER=whisper_api` |
| `MI_MAX_AGE_DAYS` | `30` | Discovery cutoff: skip videos older than this |
| `MI_CHUNK_SECONDS` | `600` | Audio chunk length for transcription (10 min) |
| `MI_ENABLE_HOUSE` | `1` | Set `0` to disable the House scraper |
| `MI_ENABLE_SENATE` | `1` | Set `0` to disable the Senate scraper |

## Scheduling

The `discover` subcommand is designed to be run on a recurring schedule
by the OS. The system uses `cron`-style scheduling (or its OS equivalent)
because neither vendor publishes events — polling is the only option.

### Windows Task Scheduler

```powershell
# One-off task that runs daily at 9 AM
$Action  = New-ScheduledTaskAction -Execute "py.exe" `
            -Argument "-3 -m src.main discover" `
            -WorkingDirectory "C:\Users\jmich\Documents\mi_legislature_pipeline"
$Trigger = New-ScheduledTaskTrigger -Daily -At 9am
Register-ScheduledTask -TaskName "mi-legislature-discover" `
            -Action $Action -Trigger $Trigger -RunLevel Highest
```

### Linux / macOS cron

```cron
# Run daily at 9:00 AM
0 9 * * * cd /path/to/mi_legislature_pipeline && /usr/bin/python3 -m src.main discover >> data/logs/cron.log 2>&1
```

### Why this command + this cadence

- `discover` is **idempotent** — it can be run a thousand times per day
  without producing duplicates (`UNIQUE(source, external_id)` +
  `INSERT ... ON CONFLICT DO NOTHING`). Re-running is safe.
- The Michigan House publishes new videos within hours of a hearing;
  Senate (Castus) is similar. Daily polling is the right cadence
  for "ship videos shortly after they appear." Hourly is fine too;
  the discovery call costs ~3 seconds and ~80 KB total.
- Detection latency under this schedule: up to 24 hours. Acceptable
  for hearing-video processing, which already lags the live event.

## Operational commands

```powershell
py -3 -m src.main init-db    # Create schema + data dirs (idempotent)
py -3 -m src.main discover   # Run all enabled scrapers; upsert new rows
py -3 -m src.main status     # Print counts of rows per status
```

## Why these decisions

See [docs/architecture.md](docs/architecture.md) for the interview-grade
walkthrough of every module, every dependency, and every tradeoff.
