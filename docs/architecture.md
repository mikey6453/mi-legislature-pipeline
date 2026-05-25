# Architecture

A walkthrough of the Michigan Legislature video pipeline — what it is,
how it's built, and the reasoning behind every architectural decision.
Designed to be readable in ~20 minutes and to give a reviewer enough
context to ask good questions about any module.

## Mission, in one paragraph

Monitor the Michigan House and Senate public-hearing video archives,
detect newly published videos on a schedule, download videos that
haven't been processed, transcribe them, and survive failures through
logging, retries, and resumable state.

## Architecture: a single-process modular monolith

```
                      cron / Task Scheduler
                                |
                                v
                        +---------------+
                        |  src/main.py  |  argparse CLI
                        +-------+-------+
                                |
                                v
                        +---------------+
                        | pipeline.py   |  five-stage orchestrator
                        +-+-----+-----+-+
                          |     |     |
            +-------------+     |     +-------------+
            v                   v                   v
    +-------+------+    +-------+------+    +-------+------+
    | scrapers/    |    | downloader   |    | audio.py     |
    |  base.py     |    |   .py        |    |  + ffmpeg    |
    |  house.py    |    +-------+------+    +-------+------+
    |  senate.py   |            |                   |
    +-------+------+            v                   v
            |            +------+-------+    +------+-------+
            |            | filesystem   |    | transcriber  |
            v            | data/        |    |   .py        |
        +---+---+        | downloads/   |    | (Whisper API)|
        | db.py |        |   <mp4s>     |    +------+-------+
        |       |        | audio_chunks/|           |
        | SQLite|        |   <m4a>      |           v
        +-------+        | transcripts/ |    +------+-------+
                         |   <json>     |    | merge_chunks |
                         +--------------+    | (in src/     |
                                             |  transcriber)|
                                             +--------------+
```

**One Python process. One SQLite file. One image to ship.** No queue,
no broker, no worker fleet. The "scale" is hundreds of videos per
year per state — operational complexity has to match that workload,
not outrun it.

### Why a modular monolith and not microservices

Three sources of work (two scrapers + transcription) operating on a
few hundred videos a year. The complexity tax of multiple services
(separate deployments, network boundaries, distributed tracing,
inter-service auth, sharded state, eventual consistency) costs more
than the workload buys back.

A monolith means **one log stream, one connection, one place to
deploy, one place to debug**. Reaching for more is reaching for
resume-driven design, not engineering-driven design.

The architecture is forward-compatible with future scale: the
Scraper protocol means adding California is one new file in
`src/scrapers/`. The state machine means moving transcription to
a separate worker is one new process reading the same DB. Both are
extension points we'd pay for if we ever needed them.

## Data flow (the only whiteboard diagram that matters)

```
                              SQLite (videos + transcript_chunks)
                                  ^      ^      ^      ^      ^
                                  |      |      |      |      |
   scrape    upsert(discovered)   |      |      |      |      |
House page -----------------------+      |      |      |      |
Senate API -----------------------+      |      |      |      |
                                         |      |      |      |
                            claim(discovered)   |      |      |
                            +-------------------+      |      |
                            v                          |      |
                     downloader (Range-resumable)      |      |
                            |                          |      |
                            +-->  mark(downloaded)-----+      |
                                                              |
                                                claim(downloaded)
                                                +-------------+
                                                v
                                            ffmpeg (extract + segment)
                                                |
                                       insert(chunks) + mark(split)
                                                |
                                                v
                                  claim chunks (pending) -> transcribe
                                                |
                                                v
                                  when all chunks done -> claim(merge)
                                                |
                                                v
                                  write transcript JSON -> mark(completed)
```

Every arrow into SQLite is a state transition guarded by a
transaction. Every read from SQLite is a *claim* (e.g. "give me
5 videos in `discovered` and atomically move them to `downloading`").
That's the entire reliability story.

## The state machine

Each video flows through a fixed set of statuses:

```
discovered -> downloading -> downloaded -> splitting -> split -> merging -> completed
     \           \              \             \           \         \
      \-> failed_retryable <----+--------------+-----------+---------+ (any stage)
                  |
                  +-> failed_permanent (after MAX_RETRIES)
```

Chunks (children of `split` videos) have their own parallel state
machine using the same vocabulary:

```
pending -> transcribing -> completed
   \             \
    \-> failed_retryable -> failed_permanent
```

### Defensible rules

1. Every transition is `UPDATE videos SET status=? WHERE id=? AND status=?`.
   The `AND status=?` is an optimistic lock. Two processes racing on
   the same row produce exactly one winner — the loser sees
   `rowcount == 0` and skips. No SELECT-then-UPDATE bug, no row locks
   (`test_claim_is_atomic_under_simulated_race` proves it).

2. `next_attempt_at` lives in the row, not in memory. Backoff state
   survives process restart. The pipeline is a pure scheduler reading
   the DB; restart-equivalence is automatic.

3. `recover_stuck` runs at the top of `run_once`. Any row in a
   transient state (`downloading`, `splitting`, `merging`,
   chunk-`transcribing`) older than 60 minutes is demoted to the
   prior stable state. A process killed mid-stage rolls forward on
   the next tick.

4. `MAX_RETRIES` is a config knob (default 5). Crossing it transitions
   `failed_retryable -> failed_permanent` — a manual-review terminal
   state, never auto-retried.

## Idempotency (the explicit interview question)

Built in four independently sufficient layers:

1. **Stable external IDs.** House uses the filename (`HAGRI-052026.mp4`);
   Senate uses the Castus Mongo ObjectId. Stored with
   `UNIQUE(source, external_id)`. Scraper writes are
   `INSERT … ON CONFLICT(source, external_id) DO NOTHING`. Running
   the scraper a thousand times produces zero duplicate rows
   (`test_upsert_is_idempotent` proves it).

2. **Deterministic file paths.** `data/downloads/<source>/<external_id>.mp4`,
   `data/transcripts/<source>/<external_id>.json`. Same input always
   lands at the same path. The downloader's first check is "does the
   final file already exist?" — if yes, it returns without HTTP.

3. **State-gated reads.** Every stage's claim names the status it
   consumes. A `completed` row is invisible to the download claim.
   A `split` row is invisible to the transcribe claim. Re-running
   a finished pipeline is a guaranteed no-op.

4. **Atomic file writes.** Downloads go to `.part`, `os.replace` to
   final only after the byte count matches `Content-Length`. Merge
   writes go to `.json.part`, `os.replace` to `.json` after the
   serialization succeeds. A crashed mid-write never leaves a
   half-written final file. The "file exists" check above is
   therefore trustworthy.

## Failure handling

Two retry layers, each solving a different problem:

- **`tenacity` inside one call** — transient blips (connection reset,
  vendor 5xx, Mongo timeout). 3–6 attempts with exponential backoff
  and jitter. Lives inside the scraper or downloader.

- **`next_attempt_at` between pipeline runs** — a row that truly
  failed gets `next_attempt_at = now + backoff(retry_count)`, where
  `backoff` doubles each retry up to a 1-hour cap. The pipeline
  picks the row up again on a later tick.

`tenacity` covers "the network hiccuped, try again in 5 seconds."
`next_attempt_at` covers "this video has failed across pipeline
runs, hold off so we don't hammer a sick vendor."

### Resumable downloads

If `{dest}.part` exists from a prior killed run, the downloader sends
`Range: bytes={existing_size}-`. The server returns `206 Partial
Content` and we append. If the server returns `200 OK` (range not
honored), we discard the partial and restart. Both paths covered by
`tests/test_downloader.py`. **Proven live during demo**: a Ctrl-killed
download left a 2 GB `.part`; a subsequent run would have completed
the remaining ~1 GB byte-perfect.

### Resumable transcription

Audio is split into 10-minute chunks before transcription. Each chunk
is its own DB row with its own status. A 3-hour hearing that fails
80% of the way through doesn't re-transcribe the completed 80% — the
next pipeline run only re-claims the failed chunks. The merge stage
gates on "every chunk for this video is `completed`," so it never
fires prematurely.

## Why SQLite

**Now**, because:

- Single writer (one pipeline process). SQLite's main concurrency
  limitation — one writer at a time — is a non-issue when we have
  one writer by design.
- Zero ops. One file, no daemon, no auth, no migrations service.
- Excellent read performance for the dashboards a future FastAPI
  frontend will need. WAL mode lets readers run concurrently with
  the single writer.
- Schema is ~60 lines — small enough to maintain by hand.

**When to migrate to Postgres:**

- Multiple writers (a separate transcription worker, a manual ops tool
  writing concurrently, multi-machine deployment).
- Need for richer types (JSONB indexes, full-text search beyond FTS5).
- Need for client/server access (an external dashboard reading the DB).
- Replication or point-in-time-recovery needs Postgres has matured;
  SQLite's story is "copy the file."

**How the migration would go:** every type used (TEXT, INTEGER,
ISO-8601 strings) is Postgres-compatible. Replace `datetime('now')`
defaults with `now()`. The rest is a `pg_dump`-equivalent data copy.
Application code doesn't change — `db.py` is the single point of SQL.

## Why polling, not events

Neither vendor publishes events. The House has no webhook; Castus has
no public push. Polling is the only available contract.

Daily polling (the recommended cadence) means worst-case 24-hour
discovery latency for new videos — acceptable because hearings take
hours to publish post-meeting anyway. Hourly polling is fine too;
the cost is ~3 seconds and ~80 KB per pipeline tick.

## Why synchronous Python, not async

Network I/O is the only slow thing; downloads are bandwidth-bound,
not concurrency-bound. The two scrapers run sequentially in <10 s.
Async would force every dependency (requests, sqlite3) to its async
equivalent or to thread pools — a tax for no real throughput gain at
this scale.

If we later need parallel downloads, `concurrent.futures.ThreadPoolExecutor`
inside `download_batch` is one line. Real concurrency would arrive
*after* sharding the work across processes anyway, which the state
machine already supports.

## Dependency-by-dependency defense

| Dep | Why | Simpler alternative we rejected |
|---|---|---|
| `requests` | Stdlib-adjacent HTTP. Every Python engineer reads it on sight. | `httpx` — right call if we were async; we're not |
| `beautifulsoup4` + `lxml` | HTML parsing for the House static page. lxml is the parser backend. | Regex on HTML — fragile against vendor markup drift |
| `tenacity` | Declarative retry/backoff. Replaces hand-rolled retry loops. | Hand-rolled `for _ in range(5): try: ...` — works but auditing 5 instances is more work than auditing one library |
| `APScheduler` | In-process cron equivalent for `serve` mode. Optional — cron is the recommended deploy path. | `time.sleep(N)` in a loop — no misfire grace, no clean shutdown |
| `structlog` | Structured logs (JSON in prod, console in dev) sharing one event schema. | stdlib `logging` with `%`-format strings — greppable but not parseable |
| `openai` | Whisper API client. | Hand-rolled multipart upload — `openai` does it correctly, we'd reimplement the same code worse |
| `python-dotenv` | Loads `.env` into `os.environ` at startup. Best-effort import; optional. | Shell exports — works but the `.env` pattern is universally recognized |
| `truststore` | Delegates TLS to OS root store on Windows where certifi can drift. | `verify=False` — never |

No ORM. No Pydantic. No Celery. No Kafka. No Redis. Every dependency
earns its place.

## Scraping strategy (per source)

| Source | Style | Why |
|---|---|---|
| Michigan House | `requests` + BeautifulSoup over server-rendered HTML | The catalog IS the page. Direct MP4 URLs at `https://www.house.mi.gov/ArchiveVideoFiles/<filename>` — derived deterministically from the filename in the markup |
| Michigan Senate (Castus) | `requests` over 3 JSON endpoints | SPA over private AWS API Gateway endpoints. The "Share → Download" button calls a public JSON endpoint we reproduce. No Playwright at runtime |

Rule: **scrape at the most stable contract the vendor exposes.** For
the House that's HTML; for the Senate that's their JSON API. We don't
reverse-engineer private internal APIs, and we don't render with a
browser when a JSON POST works.

Full reverse-engineered Castus contract in [`vendor_apis.md`](vendor_apis.md).
Investigation scripts in `scripts/investigate_castus*.py` can be
re-run to refresh the contract any time the vendor changes.

## Path storage (relative, not absolute)

DB rows store `download_path`, `audio_path`, `transcript_path` as
**relative** strings (e.g. `"house/Session-051926.mp4"`). The pipeline
joins them with the configured base directory at use time. The same
row works from a Windows host, a Linux container, or any future
environment where `MI_DOWNLOAD_DIR` points elsewhere.

Backward-compatible with legacy absolute paths via `_resolve(base, stored)`:
if `stored` is already absolute, use as-is; otherwise join with `base`.

## TLS strategy (two environments, two implementations)

- **Windows host**: `truststore.inject_into_ssl()` delegates verification
  to the OS root store. Works around certifi's bundle drifting from
  the system trust on some Python installs (e.g. Python 3.14 on
  Windows can't validate `house.mi.gov` with stock certifi).

- **Linux container**: `truststore` is NOT injected on Linux (its
  global SSL patch fights urllib3's patches and triggers infinite
  recursion — confirmed live during demo). Instead, the Dockerfile
  bundles the publicly-available DigiCert intermediate cert that
  `house.mi.gov` misconfigures (the server sends only the leaf;
  browsers paper over via AIA fetching, Python doesn't). After
  `update-ca-certificates`, chains validate cleanly.

Documented as a known-vendor-workaround. When onboarding a new state
with a similar TLS bug, add their missing intermediate to the same
Dockerfile RUN block.

## Operational surface

```
py -3 -m src.main init-db        # create schema + dirs (idempotent)
py -3 -m src.main discover       # scrape both sources
py -3 -m src.main download       # claim + atomic resumable downloads
py -3 -m src.main split          # ffmpeg extract + chunk audio
py -3 -m src.main transcribe     # per-chunk Whisper API
py -3 -m src.main merge          # finalize transcript JSON
py -3 -m src.main run-once       # all five stages, in order
py -3 -m src.main serve          # APScheduler loop (alternative to cron)
py -3 -m src.main recover        # demote stuck transient rows
py -3 -m src.main status         # row counts by status
```

`run-once` is the entry point cron should call. `serve` is for demos
and environments where a long-running process is preferable.

## Scaling from Michigan to 50 states

Not a code change — a **config change plus new scraper classes.**

- The `Scraper` protocol is the only contract scrapers honor.
  Adding California means writing `src/scrapers/ca_assembly.py`,
  registering it in `main._build_scrapers`, done. The pipeline
  doesn't know how many sources there are.

- If 50 states means real throughput problems (~50× download volume,
  ~50× transcription cost):
  - **Downloads**: `ThreadPoolExecutor(max_workers=N)` in
    `download_batch`. SQLite WAL handles concurrent readers fine.
  - **Transcription**: this is the real cost driver
    (~$0.006/min × hours of hearings × 50 states ≈ low thousands/yr).
    Move to Deepgram's bulk API or self-hosted faster-whisper. The
    `Transcriber` protocol means swapping is one config change.
  - **DB**: at 50 states × ~1000 hearings/year = 50k rows/year, SQLite
    is bored. Migrate to Postgres only when concurrent writers appear.

The state machine doesn't change. The deployment shape doesn't
fundamentally change. Same image, same database schema, same five
stages.

## Frontend (future, not built)

The schema is frontend-friendly:

- `videos.list_recent()` is one query.
- `videos.counts_by_status()` is the status-board query.
- Transcripts on disk are JSON with timestamped chunks — directly
  renderable by any modern UI.
- A FastAPI app reading the SQLite file in WAL mode wouldn't
  interfere with the writer; we could add it without touching the
  pipeline.

Out of MVP scope but explicitly designed for.

## Known limitations + future work

| Limitation | What we'd do |
|---|---|
| Whisper hallucinates on silent input ("Welsh transcript" bug seen during demo) | Add a chunk-text-repetition detector or a VAD pre-pass; mark `completed` differently when detected |
| Senate scraper has no committee field | One extra GET to `home/playlists` builds the `parent → name` lookup; ~10 lines |
| TLS workaround is per-vendor | If many vendors have the misconfig, package a bundled-intermediates module |
| No DLQ for `failed_permanent` rows | Ops command to list/replay them; currently visible via `status` and direct SQL |
| Single-machine deployment | Switch to Postgres + `ThreadPoolExecutor` is the obvious next step; horizontal scale beyond that means moving to a real queue |

## Per-module reference (one line each)

| Module | What it owns |
|---|---|
| `src/models.py` | `Status` enum + `VideoRecord` (frozen dataclass). Scraper-to-DB boundary type. |
| `src/config.py` | Single immutable `Config` dataclass loaded once at startup from env vars. |
| `src/logging_setup.py` | structlog + rotating-file stdlib logging. JSON in prod, console in dev. |
| `src/db.py` | All SQL, schema, state transitions. Every transition is an optimistic-lock UPDATE. |
| `src/scrapers/base.py` | `Scraper` Protocol with one method: `discover(since) -> Iterable[VideoRecord]`. |
| `src/scrapers/house.py` | HTML scraper. `_parse_archive_html` is the entire blast-radius surface for vendor markup drift. |
| `src/scrapers/senate.py` | Castus JSON scraper. 2 calls at discovery, 1 lazy call at download time. |
| `src/downloader.py` | Atomic `.part` write, Range-resumable, streaming `iter_content`. |
| `src/audio.py` | One ffmpeg subprocess: extract mono 16 kHz AAC + segment at chunk-second boundaries. |
| `src/transcriber.py` | `Transcriber` protocol; Whisper API + Noop backends; `merge_chunks` atomic write. |
| `src/pipeline.py` | Five stage methods + `run_once`. Owns relative-to-absolute path translation. |
| `src/scheduler.py` | APScheduler wrapper. Optional. Not used in cron deployments. |
| `src/main.py` | argparse CLI. `.env` loading + Windows-only truststore injection at top. |

## Anticipated interview questions

> "Walk me through what happens when the system has been running for
> three weeks and someone discovers a House hearing it missed."

The scraper picks it up on the next scheduled `discover`. If it was
missed before, the new external_id is now in the queue. Re-running
`run-once` 100 times is safe — the idempotency layers ensure no
duplicates and no rework.

> "What happens if Whisper goes down for an hour?"

Each chunk's transcribe call surfaces the 5xx as `WhisperRetryable`,
tenacity retries 4× with backoff inside one tick. If still failing,
the chunk moves to `failed_retryable` with `next_attempt_at` ~60s in
the future. Next pipeline tick re-claims and retries. After
`MAX_RETRIES`, the chunk moves to `failed_permanent` for manual review.
The video stays in `split` (cannot merge with a failed chunk). Other
videos and other chunks proceed unaffected.

> "How do you scale this to 50 states?"

Same image, same DB schema. Add scraper files (one per source).
Throughput concerns first hit transcription (cost) — swap to a
cheaper backend via the `Transcriber` protocol. Concurrency concerns
hit downloads — add a thread pool inside `download_batch`. Schema
concerns drive a move to Postgres only when concurrent writers appear.
None of these change the architecture; they're extension points the
modular monolith already accommodates.

> "Why no ORM?"

~10 distinct queries in the whole system, all in `db.py`. SQLAlchemy
would add a dependency, an abstraction, and 100ms of import time to
replace SQL that any backend engineer reads on sight. Right time to
add an ORM is when the schema has many tables with relationships
you'd otherwise hand-join — not here.

> "Why store paths as strings in the DB instead of structured?"

Paths are platform-typed locally and DB-portable as strings. Storing
them relative (`"house/foo.mp4"`) lets the same row work across hosts
and containers. A `Path` column type would force every read/write to
go through a serializer for no functional gain.

> "What's the worst thing that can happen?"

A vendor changes their cert chain in a way that bypasses our bundled
intermediate AND the OS trust store. Pipeline halts on TLS errors for
that vendor; the other vendor keeps working; we get alerts via the
logs and the `failed_retryable` row count climbing. Recovery is a
manual TLS investigation + Dockerfile patch. Not graceful, but
contained.
