"""
INVESTIGATION TOOL — not part of the production pipeline.

Loads cloud.castus.tv/vod/misenate/?page=ALL in headless Chromium,
waits long enough for the SPA to fetch the catalog (it config-401s a
lot before settling), and records every XHR/fetch.

Output decides whether production can use plain `requests`.
"""
import json
from playwright.sync_api import sync_playwright

URL = "https://cloud.castus.tv/vod/misenate/?page=ALL"

calls = []

with sync_playwright() as p:
    browser = p.chromium.launch(headless=True)
    ctx = browser.new_context(
        viewport={"width": 1400, "height": 1200},
        user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
    )
    page = ctx.new_page()

    def on_response(resp):
        if resp.request.resource_type in ("xhr", "fetch"):
            try:
                body_preview = resp.text()[:600]
            except Exception:
                body_preview = "<binary or error>"
            calls.append({
                "method": resp.request.method,
                "url": resp.url,
                "status": resp.status,
                "request_body": resp.request.post_data or "",
                "request_headers": {k: v for k, v in resp.request.headers.items()
                                    if k.lower() in ("content-type", "origin", "referer", "x-api-key", "authorization")},
                "response_preview": body_preview,
            })

    page.on("response", on_response)

    print(f"Loading {URL} ...")
    page.goto(URL, wait_until="domcontentloaded", timeout=60_000)
    # Give the SPA plenty of time to retry config and then fetch the catalog
    page.wait_for_timeout(20_000)
    # Scroll to trigger lazy loads
    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
    page.wait_for_timeout(8_000)

    html = page.content()
    with open("scripts/_probe/castus_rendered.html", "w", encoding="utf-8") as f:
        f.write(html)
    browser.close()

print(f"\nCaptured {len(calls)} XHR/fetch calls:\n")
for i, c in enumerate(calls):
    print(f"[{i:02d}] {c['method']} {c['status']} {c['url']}")
    if c["request_body"]:
        print(f"     body: {c['request_body'][:300]}")
    if c["response_preview"]:
        print(f"     resp: {c['response_preview'][:300]}")
    print()

with open("scripts/_probe/castus_xhr.json", "w", encoding="utf-8") as f:
    json.dump(calls, f, indent=2)
print("Wrote scripts/_probe/castus_xhr.json and scripts/_probe/castus_rendered.html")
