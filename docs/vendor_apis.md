# Vendor API notes

These are the HTTP endpoints the two scrapers depend on. They are
reverse-engineered from publicly observable traffic — neither vendor
publishes a contract. We reproduce only the calls the vendor's own
public UI makes (the "Download" button on the Senate site; the
auto-generated player on the House site). If a call has a fragile
contract, that fact is documented inline.

## Michigan House — `house.mi.gov/VideoArchive`

Server-rendered HTML. No JSON API needed.

### 1) List the catalog
```
GET https://house.mi.gov/VideoArchive
```
Response: HTML. Each video appears as:
```html
<li class="page-search-container page-search-target">
  <strong>Agriculture | ...</strong>
  ...
  <a href="/VideoArchivePlayer?video=HAGRI-022626.mp4">
    Thursday, February 26, 2026
  </a>
</li>
```

We parse:
- **committee** from the `<strong>` text (before `|`)
- **external_id** = `video=...` filename (stable per recording, e.g. `HAGRI-022626.mp4`)
- **title** = displayed link text (`Thursday, February 26, 2026`)
- **published_at** = parsed from the title text + filename `MMDDYY`

### 2) Direct MP4 URL
Deterministic from the filename — no extra call needed:
```
https://www.house.mi.gov/ArchiveVideoFiles/<FILENAME>
```
Confirmed by inspecting the player page (`VideoArchivePlayer?video=...`),
which loads the video via:
```js
file: "https://www.house.mi.gov/ArchiveVideoFiles/" + video
```

Supports `Accept-Ranges: bytes` — resumable downloads.

### Failure modes we plan for
- HTML structure changes (committee list nesting, class names). The
  scraper has a single `_parse_archive_html()` function to localize
  any future breakage; the rest of the pipeline is HTML-agnostic.
- Archive page slow / 5xx — handled by tenacity retries in
  `scrapers/house.py`.

---

## Michigan Senate — `cloud.castus.tv/vod/misenate/?page=ALL`

JS SPA over private AWS API Gateway endpoints. We reproduce three
calls the SPA itself makes; all are reachable with plain HTTP.

### 1) Resolve channel slug → channel `_id`
```
GET https://837sc3bew0.execute-api.us-west-2.amazonaws.com/misenate
```
Response (excerpt):
```json
{
  "user":   "61b3adc8124d7d000891ca5c",
  "title":  "Michigan Senate",
  "company":[{"_id":"5ef4a35dd9a8d87ee28f9d5a","name":"misenate"}],
  "playlistOrder":[ ... committee names ... ],
  ...
}
```
We use `user` as the channel `_id` for the next call. The vendor
caches this aggressively but we still re-fetch once per pipeline run
so a vendor-side ID rotation is tolerated.

**Observed flakiness:** Castus's MongoDB layer occasionally returns
`409 Operation buffering timed out after 2000ms`. The SPA retries up
to 6× with no backoff; we retry with tenacity exponential backoff.

### 2) List the catalog (paginated)
```
POST https://tf4pr3wftk.execute-api.us-west-2.amazonaws.com/default/api/all
Content-Type: application/json

{"_id":"<channel-id>","page":N,"results":50}
```
- `page` is **1-indexed** (using `page:0` returns 502).
- `results` we cap at 50 to keep response sizes sane.
- Total catalog size returned as `record` — we use it to compute the
  last page.

Response:
```json
{
  "record": 2638,
  "allFiles": [
    {
      "_id": "6a0f5f082c06ce0002064e8f",
      "date": "2026-05-21T19:35:29.192Z",
      "original_date": "2026-05-21T19:35:29.192Z",
      "size": 3075204387,
      "transcoded": true,
      "metadata": {"filename": "MI Board of State Canvassers Part 2 26-05-21", "duration": 8195},
      "parent": "root",
      "switches": {"downloadeble": {"selected": "enabled"}},
      "downloadPrice": 0,
      ...
    },
    ...
  ]
}
```
We extract:
- **external_id** = `_id` (Mongo ObjectId — stable for life of the video)
- **title** = `metadata.filename`
- **published_at** = `original_date` (parsed ISO 8601)
- **committee** = looked up from `parent` against the channel's playlist
  list (or null if `parent == "root"`)

### 3) Resolve direct MP4 URL (mirrors the Share→Download button)
```
POST https://imd0mxanj2.execute-api.us-west-2.amazonaws.com/upload/get
Content-Type: application/json

{"file":"<video-id>","type":"MP4","user":""}
```
Response:
```json
{"response":{"success":true,"code":200,
  "payload":{"data":"https://dlttx48mxf9m3.cloudfront.net/outputs/<id>/Default/MP4/out_1080.mp4"}}}
```

The returned URL is:
- A direct CloudFront origin (no signing, no auth).
- Stable for the life of the video — same path scheme for every record.
- Supports `Accept-Ranges: bytes` — resumable downloads.

We deliberately call `upload/get` instead of constructing the URL
ourselves, even though the pattern is deterministic. Calling the
official endpoint means a future change to the URL scheme (e.g. a
new origin, signed URLs, a quality picker) breaks the scraper at
the discovery boundary, not silently mid-download.

### Failure modes we plan for
- `409 Mongo timeout` on the channel-config endpoint — tenacity
  retry with exponential backoff.
- The vendor changing the request body shape — captured in this doc
  and in `scripts/investigate_castus_download.py`, which can be
  re-run any time to verify the SPA's current network behavior.
- Per-video URL no longer pointing to a 1080p MP4 — we fall back to
  asking `upload/get` for `type:"HLS"` and downloading the segments.
  Not implemented in the MVP; flagged in `senate.py` TODO.

---

## Re-running the investigation

```powershell
# One-time deps
pip install playwright
playwright install chromium

# Re-capture the SPA's actual network behavior
py -3 scripts/investigate_castus.py
py -3 scripts/investigate_castus_download.py
```

Output lands in `scripts/_probe/`. Compare against the call shapes
documented above; update this file if anything has drifted.
