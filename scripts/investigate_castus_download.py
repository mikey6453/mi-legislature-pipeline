"""
Investigation: navigate to a real Senate video, click Share -> Download,
and capture every XHR + every <a download> href. The goal: discover the
exact HTTP call (or direct URL) the download button triggers, so the
production scraper can reproduce it without a browser.
"""
import json
from playwright.sync_api import sync_playwright

VIDEO_ID = "6a0f5f082c06ce0002064e8f"   # "MI Board of State Canvassers Part 2 26-05-21" (from the catalog probe)
URL = f"https://cloud.castus.tv/vod/misenate/video/{VIDEO_ID}?page=HOME"

calls = []
downloads = []

with sync_playwright() as p:
    browser = p.chromium.launch(headless=True)
    ctx = browser.new_context(
        viewport={"width": 1400, "height": 1200},
        user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
        accept_downloads=True,
    )
    page = ctx.new_page()

    def on_response(resp):
        if resp.request.resource_type in ("xhr", "fetch"):
            try:
                body = resp.text()[:500]
            except Exception:
                body = "<binary or error>"
            calls.append({
                "method": resp.request.method,
                "url": resp.url,
                "status": resp.status,
                "request_body": resp.request.post_data or "",
                "response_preview": body,
            })

    def on_download(d):
        downloads.append({"url": d.url, "suggested_filename": d.suggested_filename})

    page.on("response", on_response)
    page.on("download", on_download)

    print(f"Loading {URL}")
    page.goto(URL, wait_until="domcontentloaded", timeout=60_000)
    page.wait_for_timeout(15_000)  # let SPA settle

    # Dump all visible buttons / links to help find the share/download path
    print("\n=== Buttons + clickable elements on page ===")
    handles = page.query_selector_all("button, a, [role=button], i.fa-share, i.fa-download, [class*=share], [class*=download]")
    for h in handles[:80]:
        try:
            text = (h.inner_text() or "").strip().replace("\n", " ")[:80]
            cls = h.get_attribute("class") or ""
            tag = h.evaluate("e => e.tagName")
            print(f"  <{tag.lower()}> class={cls[:80]!r} text={text!r}")
        except Exception:
            pass

    # Try clicking anything that looks like Share
    share_handles = page.query_selector_all("[class*=share], i.fa-share, button:has-text('Share')")
    print(f"\nFound {len(share_handles)} share-like elements; clicking first if any...")
    if share_handles:
        try:
            share_handles[0].click(timeout=5000)
            page.wait_for_timeout(2000)
        except Exception as e:
            print(f"  click failed: {e}")

    # Then anything that looks like Download
    dl_handles = page.query_selector_all("[class*=download], a[download], button:has-text('Download')")
    print(f"Found {len(dl_handles)} download-like elements; clicking first if any...")
    if dl_handles:
        try:
            dl_handles[0].click(timeout=5000)
            page.wait_for_timeout(6000)
        except Exception as e:
            print(f"  click failed: {e}")

    # Capture any <a download> hrefs that might be present
    print("\n=== <a download> hrefs in final DOM ===")
    a_dl = page.evaluate("Array.from(document.querySelectorAll('a[download]')).map(a => ({href: a.href, download: a.download}))")
    for a in a_dl[:10]:
        print(f"  {a}")

    # Capture any <video src=...>
    print("\n=== <video> src in final DOM ===")
    vids = page.evaluate("Array.from(document.querySelectorAll('video')).map(v => v.currentSrc || v.src)")
    for v in vids[:10]:
        print(f"  {v}")

    browser.close()

print(f"\n=== {len(calls)} XHR/fetch calls captured ===")
for i, c in enumerate(calls):
    print(f"[{i:02d}] {c['method']} {c['status']} {c['url']}")
    if c["request_body"]:
        print(f"     body: {c['request_body'][:200]}")
    if c["response_preview"]:
        print(f"     resp: {c['response_preview'][:200]}")

print(f"\n=== Downloads triggered ===")
for d in downloads:
    print(f"  {d}")

with open("scripts/_probe/cast_download_xhr.json", "w", encoding="utf-8") as f:
    json.dump({"calls": calls, "downloads": downloads}, f, indent=2)
print("\nWrote scripts/_probe/cast_download_xhr.json")
