"""End-to-end test of BUZZ Rank Tracker in a real (headless) browser.

It starts the app's static server and the mock of the outside services
(tests/mock_server.py), then walks through the main flows: first-run demo,
connecting a key, adding a business, scanning, competitors, sharing, backup,
English, a phone-sized screen and the error paths.

Run:  python3 tests/e2e.py            (needs: pip install playwright flask)
Screenshots are written to tests/out/.
"""
import json
import os
import re
import socket
import subprocess
import sys
import time
import urllib.request

from playwright.sync_api import sync_playwright

import mock_server  # the stand-in for the outside services: its test businesses and their ids

TARGET_CID = 13868619799487371660  # the tracked business's numeric id in the mock (tests/mock_server.py)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "tests", "out")
os.makedirs(OUT, exist_ok=True)

RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append((name, bool(ok), detail))
    print(("PASS  " if ok else "FAIL  ") + name + ((" — " + str(detail)) if detail and not ok else ""), flush=True)
    return bool(ok)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_port(port, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return True
        except OSError:
            time.sleep(0.15)
    return False


def get_json(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read().decode("utf-8"))


def post(url):
    req = urllib.request.Request(url, data=b"{}", method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read()


def main():
    app_port, mock_port = free_port(), free_port()
    env = dict(os.environ, PORT=str(app_port))
    procs = [
        subprocess.Popen([sys.executable, os.path.join(ROOT, "app.py")], env=env, cwd=ROOT,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL),
        subprocess.Popen([sys.executable, os.path.join(ROOT, "tests", "mock_server.py"), str(mock_port)], cwd=ROOT,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL),
    ]
    try:
        assert wait_port(app_port) and wait_port(mock_port), "servers did not start"
        run(app_port, mock_port)
    finally:
        for p in procs:
            p.terminate()
    failed = [r for r in RESULTS if not r[1]]
    print("\n%d checks, %d failed" % (len(RESULTS), len(failed)))
    for name, _, detail in failed:
        print("  FAILED:", name, detail)
    sys.exit(1 if failed else 0)


def run(app_port, mock_port):
    base = "http://127.0.0.1:%d/" % app_port
    mock = "http://127.0.0.1:%d" % mock_port
    init = """
      window.__BRT_API_BASE__ = '%s/v1';
      window.__BRT_TILE_URL__ = '%s/tiles/{z}/{x}/{y}.png';
      window.__BRT_GEO_URL__ = '%s/geo/search';
      window.__BRT_FAST_RETRY__ = true;
    """ % (mock, mock, mock)

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        ctx = browser.new_context(viewport={"width": 1440, "height": 860}, locale="he-IL", accept_downloads=True)
        ctx.grant_permissions(["clipboard-read", "clipboard-write"], origin=base.rstrip("/"))
        ctx.add_init_script(init)
        page = ctx.new_page()
        problems = []
        page.on("console", lambda m: problems.append(m.text) if m.type == "error" else None)
        page.on("pageerror", lambda e: problems.append("pageerror: " + str(e)))
        outside = []
        page.on("request", lambda r: outside.append(r.url) if not r.url.startswith(("http://127.0.0.1", "data:", "blob:")) else None)

        def state(expr):
            return page.evaluate("() => { const S = BRT.app.state; return " + expr + "; }")

        def shot(name, full=False):
            page.screenshot(path=os.path.join(OUT, name + ".png"), full_page=full)

        def wait_idle(timeout=60000):
            page.wait_for_function("() => !BRT.scanner.isBusy() && !BRT.app.state.scans.some(s => s.status === 'queued' || s.status === 'running')", timeout=timeout)
            page.wait_for_timeout(350)

        def scan_count():
            return page.evaluate("BRT.app.state.scans.length")

        def start_scan(selector, timeout=60000):
            """Click something that creates a scan, then wait until that scan has run."""
            n = scan_count()
            page.click(selector)
            page.wait_for_function("(n) => BRT.app.state.scans.length > n", arg=n, timeout=10000)
            wait_idle(timeout)

        def current_scan():
            return state("S.scans.find(s => s.id === S.scanId)")

        # ── 1. first run: a labelled demo, nothing sent to Google ───────────────
        page.goto(base)
        page.wait_for_selector('html[data-ready="1"]')
        page.wait_for_timeout(500)
        check("first run seeds one demo business", state("S.businesses.length") == 1 and state("S.businesses[0].demo") is True)
        stamp = re.search(r"BRT\.VERSION = '([^']+)'", open(os.path.join(ROOT, "assets", "js", "version.js"), encoding="utf-8").read()).group(1)
        check("the page and its scripts carry the same version stamp, and nothing newer is published",
              page.evaluate("BRT.update.enabled") and page.evaluate("BRT.update.running") == stamp
              and page.get_attribute('meta[name="brt-version"]', "content") == stamp
              and page.evaluate("BRT.update.check(true)") is False and page.is_hidden("#update-bar"))
        check("demo banner is shown", page.is_visible("#banner") and "הדגמה" in page.inner_text("#banner"))
        check("page is right-to-left Hebrew", page.evaluate("document.documentElement.dir") == "rtl")
        check("map shows 49 rank discs", page.locator(".disc-holder").count() == 49)
        check("average rank is displayed", page.inner_text("#avg-rank").replace(".", "").isdigit())
        check("trend chart is drawn for the repeated term", page.locator(".chart svg .dot").count() == 4)
        check("scan is marked as demo data", "מדומים" in page.inner_text("#panel"))
        stats = get_json(mock + "/__stats")
        check("demo mode makes no Places requests", stats["ids"] == 0 and stats["pro"] == 0 and stats["ent"] == 0, stats)
        shot("01-first-run")

        page.click("#tab-competitors")
        check("competitor table lists demo rivals", page.locator("#comp-table tbody tr").count() >= 10)
        check("own business is highlighted in the table", page.locator("#comp-table tr.you").count() == 1)
        shot("02-competitors")
        page.click("#tab-points")
        check("points table has a row per grid point", page.locator("#points-table tbody tr").count() == 49)
        page.click("#tab-summary")

        page.locator(".disc-holder").nth(24).click()
        page.wait_for_selector("#point-list")
        check("point view lists 20 results", page.locator("#point-list li").count() == 20)
        check("point view highlights the business", page.locator("#point-list li.you").count() == 1)
        check("demo point has no Google links", page.locator("#point-list a").count() == 0)
        shot("03-point")
        page.click("#point-back")

        # ── 2. connecting a key ────────────────────────────────────────────────
        page.click("#connect-key")
        page.wait_for_selector("#key-input")
        check("key dialog links to Google's key page",
              page.get_attribute(".steps a", "href") == "https://mapsplatform.google.com/maps-demo-key/")
        shot("04-key-dialog")
        page.fill("#key-input", "WRONG-KEY")
        page.click("#key-test")
        page.wait_for_selector(".msg-err")
        check("an invalid key is rejected with a clear message", "דחתה" in page.inner_text(".msg-err"))
        page.fill("#key-input", "TEST-KEY-DISABLED")
        page.click("#key-test")
        page.wait_for_function("() => document.querySelector('.msg-err') && document.querySelector('.msg-err').textContent.includes('Places API')")
        check("a key without the API enabled explains what to do", "לא מופעל" in page.inner_text(".msg-err"))
        check("a rejected key is not saved", page.evaluate("BRT.store.getSettings().apiKey") == "")
        page.fill("#key-input", "TEST-KEY-OK")
        page.click("#key-test")
        page.wait_for_selector(".msg-ok")
        page.wait_for_selector("#biz-search", timeout=5000)   # the add-business dialog opens next
        check("a working key is saved", page.evaluate("BRT.store.getSettings().apiKey") == "TEST-KEY-OK")
        check("demo banner disappears once a key is connected", not page.is_visible("#banner"))

        # ── 3. adding a business ───────────────────────────────────────────────
        page.fill("#biz-search", "https://maps.app.goo.gl/abc123")
        page.click("#biz-search-btn")
        check("short links are explained instead of failing", "מקוצר" in page.inner_text(".modal .msg-err"))
        page.fill("#biz-search", "no such business zzz")
        page.click("#biz-search-btn")
        page.wait_for_selector(".modal .msg-info")
        check("an empty search says so", "לא נמצאו" in page.inner_text(".modal"))
        page.fill("#biz-search", "BUZZ Test")
        page.click("#biz-search-btn")
        page.wait_for_selector("#biz-cands .cand")
        check("service-area business is found by name", "BUZZ Test Locksmith" in page.inner_text("#biz-cands"))
        shot("05-add-business")
        page.click("#biz-cands .cand")
        page.wait_for_selector("#biz-picked")
        check("service-area note is shown", "אזור" in page.inner_text(".modal"))
        check("a business Google gives no map point for can be given its place", page.is_visible("#biz-point-q"))
        page.fill("#biz-kw", "מנעולן")
        page.keyboard.press("Enter")
        page.click("#biz-save")
        page.wait_for_selector("#draft-form")
        check("business is saved with its Google id", state("S.businesses.some(b => b.placeId === 'ChIJtarget0000000000000000A' && !b.demo)"))
        check("a business with no map point is saved without coordinates", state("S.businesses.find(b => !b.demo).lat") is None)
        check("new-scan form opens after adding", page.is_visible("#start-scan"))
        # Google returns no point for a service-area business, so there is no grid until a centre is chosen.
        check("no grid is invented for a business without a map point",
              state("S.draft.center") is None and page.locator(".draft-dot").count() == 0 and page.locator(".pin").count() == 0
              and page.is_visible("#center-needed"))
        shot("06-new-scan-needs-centre")

        # ── 4. a real scan against the mock API ────────────────────────────────
        post(mock + "/__reset")
        page.click("#start-scan")
        check("a scan needs a search term", "מילת חיפוש" in page.inner_text("#draft-error"))
        page.click("#draft-form .chip-btn >> text=מנעולן")
        n_blocked = scan_count()
        page.click("#start-scan")
        check("a scan needs a centre when the business has no map point",
              "מרכז" in page.inner_text("#draft-error") and scan_count() == n_blocked and get_json(mock + "/__stats")["ids"] == 0)
        box = page.locator("#map").bounding_box()
        page.mouse.click(box["x"] + box["width"] * 0.5, box["y"] + box["height"] * 0.5)
        page.wait_for_selector(".pin")
        check("clicking the map chooses the centre",
              state("S.draft.center !== null && !S.draft.center.isBiz") and page.locator(".draft-dot").count() == 49
              and not page.is_visible("#center-needed") and not page.is_visible("#draft-error"))
        geo_before = get_json(mock + "/__stats")["geo"]
        page.fill("#scan-center-q", "32°05'07.1\"N 34°46'54.5\"E")
        page.click("#scan-center-go")
        check("coordinates pasted the way Google Maps shows them are used as they are, with no place search",
              abs(state("S.draft.center.lat") - 32.0853056) < 1e-6 and abs(state("S.draft.center.lng") - 34.7818056) < 1e-6
              and get_json(mock + "/__stats")["geo"] == geo_before, state("S.draft.center"))
        page.fill("#scan-center-q", "32.0853, 34.7818")
        page.click("#scan-center-go")
        check("typed coordinates move the centre", abs(state("S.draft.center.lat") - 32.0853) < 1e-6 and abs(state("S.draft.center.lng") - 34.7818) < 1e-6)
        check("grid preview is drawn", page.locator(".draft-dot").count() == 49 and page.locator(".pin").count() == 1)
        shot("06-new-scan")
        page.select_option("#scan-grid", "5")
        check("plan updates with the grid size", "25" in page.inner_text("#scan-plan"))
        n_before = scan_count()
        page.click("#start-scan")
        page.wait_for_selector("#progress:not([hidden])", timeout=5000)
        shot("07-scanning")
        page.wait_for_function("(n) => BRT.app.state.scans.length > n", arg=n_before)
        wait_idle()
        sc = current_scan()
        check("scan finishes", sc["status"] == "done", sc.get("note"))
        expected = [get_json("%s/__expected?lat=%s&lng=%s&depth=20" % (mock, p["lat"], p["lng"]))["rank"] for p in sc["points"]]
        got = [p["rank"] for p in sc["points"]]
        check("ranks match the API results at every point", got == expected, {"got": got, "expected": expected})
        check("ranks vary across the grid (not a constant)", len(set(got)) > 2, got)
        stats = get_json(mock + "/__stats")
        check("one free ids-only request per point", stats["ids"] == 25, stats)
        check("names come from a handful of billed requests", 1 <= stats["ent"] <= 12 and stats["pro"] == 0, stats)
        usage = page.evaluate("BRT.store.getUsage()")
        check("usage counters match what was sent", usage["ids"] == 25 + 1 and usage["ent"] == stats["ent"] and usage["pro"] == 2, usage)  # 1 key test; 2 name lookups
        avg = sum((r if r > 0 else 21) for r in expected) / 25.0
        check("average rank is computed correctly", page.inner_text("#avg-rank") == ("%.1f" % avg), page.inner_text("#avg-rank"))
        shot("08-scan-done")
        check("the scan states the centre that was chosen", "32.08530, 34.78180" in page.inner_text("#panel"))
        # A scan saved without a centre name, for a business with no map point, must not claim "business location".
        page.evaluate("() => { const S = BRT.app.state; S.scans.find(s => s.id === S.scanId).center.label = ''; }")
        page.click("#tab-points")
        page.click("#tab-summary")
        head = page.inner_text("#panel")
        check("an unnamed centre falls back to coordinates when the business has no map point",
              "32.0853, 34.7818" in head and "מיקום העסק" not in head, head[:160])
        page.evaluate("() => { const S = BRT.app.state; S.scans.find(s => s.id === S.scanId).center.label = '32.08530, 34.78180'; }")
        page.click("#tab-points")
        page.click("#tab-summary")

        page.click("#tab-competitors")
        names = page.inner_text("#comp-table")
        check("competitor names are resolved", "ללא שם" not in names and "מנעולן בדיקה" in names)
        check("names with markup are shown as text, not HTML", page.locator("#comp-table b").count() == 0 and "<b>" in names)
        check("ratings are shown", page.locator("#comp-table tbody tr td.n").nth(3).inner_text().strip() not in ("", "–"))
        shot("09-competitors-real")
        page.click("#comp-table tbody tr:not(.you) .link-btn")
        check("clicking a competitor shows its own map", page.is_visible("#ghost"))
        rival = state("S.ghostIdx")
        ghost_ranks = page.evaluate("() => { const S = BRT.app.state; const s = S.scans.find(x => x.id === S.scanId); return BRT.core.ranksFor(s, S.ghostIdx); }")
        labels = page.evaluate("() => Array.from(document.querySelectorAll('.disc-holder .disc')).map(d => d.textContent)")
        check("map discs show the competitor's ranks", labels == [str(r) if r > 0 else "20+" for r in ghost_ranks], rival)
        shot("10-competitor-map")
        page.click("#ghost-back")
        check("back to own map", not page.is_visible("#ghost"))
        page.click("#tab-summary")

        page.locator(".disc-holder").nth(12).click()
        page.wait_for_selector("#point-list")
        hrefs = page.evaluate("() => Array.from(document.querySelectorAll('#point-list a')).map(a => a.href)")
        check("real results link to Google Maps over https", len(hrefs) >= 10 and all(h.startswith("https://") for h in hrefs))
        check("point view offers the same search in Google Maps", page.locator('a[href^="https://www.google.com/maps/search/"]').count() == 1)
        page.click("#point-back")

        # ── 5. second scan: trend, deep search, moved centre ───────────────────
        start_scan("#rescan")
        check("a repeat scan adds a trend chart", page.locator(".chart svg .dot").count() == 2)
        check("change against the previous scan is stated", "הקודמת" in page.inner_text(".hero"))

        page.click("#new-scan")
        page.fill("#scan-kw", "מנעולן חיפה")
        page.keyboard.press("Enter")
        page.fill("#scan-center-q", "חיפה")
        page.click("#scan-center-go")
        page.wait_for_selector("#geo-results button")
        check("ambiguous place names offer a choice", page.locator("#geo-results button").count() == 2)
        page.click("#geo-results button")
        check("grid centre moved to the chosen city", abs(state("S.draft.center.lat") - 32.8191218) < 1e-4)
        page.select_option("#scan-grid", "3")
        page.click("details.adv summary")
        page.select_option("#scan-depth", "60")
        check("deep scans state their request count", "27" in page.inner_text("#scan-plan"))
        post(mock + "/__reset")
        start_scan("#start-scan")
        sc = current_scan()
        expected60 = [get_json("%s/__expected?lat=%s&lng=%s&depth=60" % (mock, p["lat"], p["lng"]))["rank"] for p in sc["points"]]
        check("deep scan ranks match the API beyond position 20", [p["rank"] for p in sc["points"]] == expected60 and max(expected60) > 20, expected60)
        stats = get_json(mock + "/__stats")
        check("deep scan pages only as far as needed", 9 < stats["ids"] <= 27, stats)
        check("named centres are remembered for the business, newest first",
              state("S.businesses.find(b => !b.demo).centers.length") == 2 and "חיפה" in state("S.businesses.find(b => !b.demo).centers[0].label"))
        shot("11-deep-scan-haifa")

        # ── 5b. the business's own point, read from its Google Maps link ───────
        # Google's API gives a service-area business no point, but the full link from
        # the Maps address bar carries one, next to the business's numeric id in hex.
        maps_link = ("https://www.google.com/maps/place/BUZZ+Test+Locksmith/@32.0853,34.7818,11z/data=!3m1!4b1!4m6!3m5"
                     "!1s0x151d4ca6193b7c1f:0x%x!8m2!3d32.0853!4d34.7818!16s%%2Fg%%2F11abcdefgh?hl=en&entry=ttu" % TARGET_CID)
        page.click("#edit-biz")
        page.wait_for_selector("#biz-point-q")
        page.fill("#biz-point-q", "https://maps.app.goo.gl/abc123")
        page.click("#biz-point-go")
        check("a short link is explained in the location field", "מקוצר" in page.inner_text("#biz-point-error"))
        page.fill("#biz-point-q", "https://www.google.com/maps/place/BUZZ+Test+Locksmith/@32.0853,34.7818,11z")
        page.click("#biz-point-go")
        check("the map view alone is not taken for the business's point",
              page.is_visible("#biz-point-error") and page.locator("#biz-point-set").count() == 0)
        page.fill("#biz-point-q", maps_link.replace("0x%x" % TARGET_CID, "0x1234abcd"))
        page.click("#biz-point-go")
        check("a link to a different business is refused", "עסק אחר" in page.inner_text("#biz-point-error"))
        page.fill("#biz-point-q", maps_link)
        page.click("#biz-point-go")
        page.wait_for_selector("#biz-point-set")
        check("the business's point is read from its Maps link", "32.08530, 34.78180" in page.inner_text("#biz-point-set"))
        shot("11b-point-from-link")
        page.click("#biz-save")
        page.wait_for_function("() => !document.querySelector('#biz-save')")
        page.wait_for_function("() => typeof BRT.app.state.businesses.find(b => !b.demo).lat === 'number'")
        saved = state("S.businesses.find(b => !b.demo)")
        check("the point from the link is saved with the business",
              abs(saved["lat"] - 32.0853) < 1e-6 and abs(saved["lng"] - 34.7818) < 1e-6 and saved["pointSource"] == "link", saved.get("pointSource"))
        check("the size of the area the link showed is kept", 30 < saved["spanKm"] < 45, saved.get("spanKm"))
        page.click("#new-scan")
        # The business shows no address, so its point is named for what it is.
        check("the point from the link is now offered as a grid centre",
              page.inner_text("#center-biz") == "אמצע אזור השירות")
        # the last scan was around Haifa; a point given since then is where the next one opens
        check("a new scan opens around a point given after the last scan",
              state("S.draft.center.isBiz") is True and abs(state("S.draft.center.lat") - 32.0853) < 1e-6
              and page.get_attribute("#center-biz", "aria-pressed") == "true", state("S.draft.center"))
        page.click("#draft-form .form-title button")
        # a scan made elsewhere and saved without a centre name is not relabelled "business location"
        haifa_label = state("S.scans.find(s => s.id === S.scanId).center.label")
        page.evaluate("() => { const S = BRT.app.state; S.scans.find(s => s.id === S.scanId).center.label = ''; }")
        page.click("#tab-points")
        page.click("#tab-summary")
        head = page.inner_text("#panel")
        check("an unnamed centre away from the business's point shows coordinates",
              "32.8191" in head and "מיקום העסק" not in head, head[:160])
        page.evaluate("(l) => { const S = BRT.app.state; S.scans.find(s => s.id === S.scanId).center.label = l; }", haifa_label)
        page.click("#tab-points")
        page.click("#tab-summary")

        # ── 6. things going wrong ──────────────────────────────────────────────
        page.click("#new-scan")
        page.fill("#scan-kw", "FLAKY search")
        page.keyboard.press("Enter")
        page.select_option("#scan-grid", "3")
        start_scan("#start-scan")
        check("temporary server errors are retried", current_scan()["status"] == "done", current_scan().get("note"))

        page.click("#new-scan")
        page.fill("#scan-kw", "QUOTA search")
        page.keyboard.press("Enter")
        page.select_option("#scan-grid", "3")
        start_scan("#start-scan")
        sc = current_scan()
        check("a used-up allowance pauses the scan", sc["status"] == "incomplete" and sc["note"] == "quota", sc.get("note"))
        check("the pause is explained and can be resumed", page.is_visible("#resume-scan") and "מכסה" in page.inner_text("#scan-notice"))
        shot("12-quota-paused")

        # ── 6a. two search terms started together run one after the other ──────
        page.click("#new-scan")
        for kw in ("מנעולן תור א", "מנעולן תור ב"):
            page.fill("#scan-kw", kw)
            page.keyboard.press("Enter")
        page.select_option("#scan-grid", "5")
        n_queue = scan_count()
        page.click("#start-scan")
        page.wait_for_function("(n) => BRT.app.state.scans.length >= n + 2 && BRT.scanner.current() && BRT.scanner.doneCount(BRT.scanner.current()) >= 3", arg=n_queue, timeout=15000)
        mid = page.evaluate("""() => { const mine = BRT.app.state.scans.filter(s => /מנעולן תור/.test(s.keyword));
            const cur = BRT.scanner.current();
            return { started: mine.filter(s => s.points.some(p => p.rank !== null && p.rank !== undefined)).map(s => s.keyword),
                     current: cur && cur.keyword, queued: BRT.scanner.queued().length }; }""")
        check("the second scan waits while the first runs",
              mid["started"] == ["מנעולן תור א"] and mid["current"] == "מנעולן תור א" and mid["queued"] == 1, mid)
        check("the progress bar says one more is waiting", "בתור" in page.inner_text("#progress"), page.inner_text("#progress"))
        page.wait_for_function("() => !BRT.scanner.isBusy() && !BRT.app.state.scans.some(s => s.status === 'queued' || s.status === 'running')", timeout=60000)
        page.wait_for_timeout(350)
        both = page.evaluate("BRT.app.state.scans.filter(s => /מנעולן תור/.test(s.keyword)).map(s => s.status)")
        check("both scans finish", both == ["done", "done"], both)

        # ── 6b. the key's daily quota runs out partway through two queued scans ─
        post(mock + "/__daily?n=5")
        page.click("#new-scan")
        check("nothing is said about a daily quota before one has been met", page.locator("#quota-note").count() == 0)
        for kw in ("DAILYCAP one", "DAILYCAP two"):
            page.fill("#scan-kw", kw)
            page.keyboard.press("Enter")
        page.select_option("#scan-grid", "3")
        n_daily = scan_count()
        page.click("#start-scan")
        page.wait_for_function("(n) => BRT.app.state.scans.length >= n + 2", arg=n_daily, timeout=10000)
        idle = "() => !BRT.scanner.isBusy() && !BRT.app.state.scans.some(s => s.status === 'queued' || s.status === 'running')"
        page.wait_for_function(idle, timeout=60000)
        page.wait_for_timeout(350)
        daily = page.evaluate("""() => BRT.app.state.scans.filter(s => /DAILYCAP/.test(s.keyword)).map(s => ({
            id: s.id, kw: s.keyword, status: s.status, note: s.note, scope: s.error && s.error.scope,
            done: s.points.filter(p => p.rank !== null && p.rank !== undefined).length, stopped: !!s.stoppedAt }))""")
        one = [x for x in daily if x["kw"] == "DAILYCAP one"][0]
        two = [x for x in daily if x["kw"] == "DAILYCAP two"][0]
        check("the scan stops where the day's quota ran out and keeps what it has",
              one["status"] == "incomplete" and one["note"] == "quota" and one["scope"] == "day" and one["done"] == 5 and one["stopped"], one)
        check("the scan waiting behind it is parked without sending anything",
              two["status"] == "incomplete" and two["note"] == "quota" and two["scope"] == "day" and two["done"] == 0
              and get_json(mock + "/__stats")["daily_queries"] == ["DAILYCAP one"], two)
        page.select_option("#scan-select", one["id"])
        page.wait_for_selector("#scan-notice")
        notice = page.inner_text("#scan-notice")
        check("the notice says it is the daily quota and when it starts over",
              "המכסה היומית" in notice and re.search(r"(היום|מחר) ב־\d\d:\d\d", notice) is not None, notice[:200])
        day = page.evaluate("BRT.store.getDay()")
        check("what the key allowed today is measured and shown",
              day["usedUp"] and day["limit"] == day["n"] and day["n"] >= 5 and page.is_visible("#quota-limit")
              and str(day["limit"]) in page.inner_text("#quota-limit").replace(",", "")
              and "בעמוד המכסות" in page.inner_text("#quota-limit"), day)
        shot("12b-daily-quota")
        page.click("#new-scan")
        check("a new scan is warned that the day's quota is gone", "נגמרה" in page.inner_text("#quota-note"))
        shot("12c-daily-quota-new-scan")
        page.click("#draft-form .form-title button")
        # a stop from an earlier day: the quota has started over since
        page.evaluate("() => { const S = BRT.app.state; S.scans.find(x => x.keyword === 'DAILYCAP one').stoppedAt = new Date(Date.now() - 2 * 86400000).toISOString(); }")
        page.click("#tab-points")
        page.click("#tab-summary")
        check("an old daily stop says the scan can be resumed now", "עכשיו אפשר להמשיך" in page.inner_text("#scan-notice"))
        # the next day: the allowance is back, and the scan picks up where it stopped
        post(mock + "/__daily?n=1000")
        page.click("#resume-scan")
        page.wait_for_function(idle, timeout=60000)
        page.wait_for_timeout(350)
        resumed = page.evaluate("""() => { const s = BRT.app.state.scans.find(x => x.keyword === 'DAILYCAP one');
            return { status: s.status, done: s.points.filter(p => p.rank !== null && p.rank !== undefined).length, stopped: 'stoppedAt' in s }; }""")
        check("resuming after the quota starts over completes the scan", resumed["status"] == "done" and resumed["done"] == 9 and not resumed["stopped"], resumed)
        day2 = page.evaluate("BRT.store.getDay()")
        check("searches that go through clear the used-up state and the stale figure", day2["usedUp"] is False and day2["limit"] is None, day2)
        page.click("#new-scan")
        check("and the warning is gone from a new scan", page.locator("#quota-note").count() == 0)
        page.click("#draft-form .form-title button")
        # the scan that was parked the same day: the key has worked since, so it can go on
        def notice_of(scan_id):
            page.select_option("#scan-select", scan_id)
            page.click("#tab-points")
            page.click("#tab-summary")
            page.wait_for_selector("#scan-notice")
            return page.inner_text("#scan-notice")
        check("a scan parked today can be resumed once the key works again", "עכשיו אפשר להמשיך" in notice_of(two["id"]))
        page.evaluate("BRT.store.markDayUsedUp()")
        check("and waits for the new day while the quota is still gone",
              re.search(r"מתחדשת (היום|מחר) ב־\d\d:\d\d", notice_of(two["id"])) is not None)
        page.evaluate("BRT.store.saveSettings({ apiKey: 'TEST-KEY-NOENT' })")
        check("replacing the key makes it resumable at once", "עכשיו אפשר להמשיך" in notice_of(two["id"]))
        page.evaluate("BRT.store.saveSettings({ apiKey: 'TEST-KEY-OK' })")
        page.click("#resume-scan")
        page.wait_for_function(idle, timeout=60000)
        page.wait_for_timeout(350)
        check("the parked scan completes when resumed",
              page.evaluate("BRT.app.state.scans.find(x => x.keyword === 'DAILYCAP two').status") == "done")

        page.click("#new-scan")
        page.fill("#scan-kw", "מנעולן עצירה")
        page.keyboard.press("Enter")
        page.select_option("#scan-grid", "9")
        page.click("#start-scan")
        page.wait_for_selector("#stop-scan")
        page.wait_for_function("() => BRT.scanner.current() && BRT.scanner.doneCount(BRT.scanner.current()) >= 4")
        page.click("#stop-scan")
        wait_idle()
        sc = current_scan()
        done_before = len([p for p in sc["points"] if p["rank"] is not None])
        check("stopping keeps what was scanned", sc["status"] == "incomplete" and sc["note"] == "canceled" and 0 < done_before < 81, done_before)
        page.click("#resume-scan")
        page.wait_for_function("() => BRT.scanner.isBusy()", timeout=10000)
        wait_idle()
        sc = current_scan()
        check("resuming completes the remaining points only", sc["status"] == "done" and all(p["rank"] is not None for p in sc["points"]))

        # a key that cannot fetch ratings (like Google's demo keys) still gets names
        page.evaluate("BRT.store.saveSettings({ apiKey: 'TEST-KEY-NOENT' })")
        post(mock + "/__reset")
        page.click("#new-scan")
        page.fill("#scan-kw", "מנעולן ללא ציונים")
        page.keyboard.press("Enter")
        page.fill("#scan-center-q", "32.06, 34.79")
        page.click("#scan-center-go")
        page.select_option("#scan-grid", "3")
        page.select_option("#scan-spacing", "2")
        start_scan("#start-scan")
        stats = get_json(mock + "/__stats")
        page.click("#tab-competitors")
        check("without the ratings tier, names still resolve", stats["ent"] == 0 and stats["pro"] >= 1 and "ללא שם" not in page.inner_text("#comp-table"), stats)
        page.click("#tab-summary")
        page.evaluate("BRT.store.saveSettings({ apiKey: 'TEST-KEY-OK' })")

        # monthly cap: at the cap no billed request is sent
        page.evaluate("BRT.store.saveSettings({ caps: { pro: 0, ent: 0 } })")
        post(mock + "/__reset")
        page.click("#new-scan")
        page.fill("#scan-kw", "מנעולן תקרה")
        page.keyboard.press("Enter")
        page.fill("#scan-center-q", "32.11, 34.80")
        page.click("#scan-center-go")
        page.select_option("#scan-grid", "3")
        start_scan("#start-scan")
        stats = get_json(mock + "/__stats")
        check("at the monthly cap no billed request is sent", stats["pro"] == 0 and stats["ent"] == 0 and stats["ids"] == 9, stats)
        check("the scan itself still completes", current_scan()["status"] == "done")
        page.evaluate("BRT.store.saveSettings({ caps: { pro: 2000, ent: 450 } })")
        check("caps cannot be set above the free allowance",
              page.evaluate("BRT.store.saveSettings({ caps: { pro: 999999, ent: 999999 } }).caps") == {"pro": 5000, "ent": 1000})
        page.evaluate("BRT.store.saveSettings({ caps: { pro: 2000, ent: 450 } })")

        # ── 7. sharing ─────────────────────────────────────────────────────────
        first_real = state("S.scans.filter(s => !s.demo && s.keyword === 'מנעולן' && s.status === 'done')[0].id")
        page.select_option("#scan-select", first_real)
        page.wait_for_timeout(400)
        page.click("#share-btn")
        with page.expect_download() as dl:
            page.click("#share-image")
        path = os.path.join(OUT, "13-exported-image.png")
        dl.value.save_as(path)
        with open(path, "rb") as f:
            head = f.read(24)
        width = int.from_bytes(head[16:20], "big")
        check("image export produces a PNG", head[:8] == b"\x89PNG\r\n\x1a\n" and width >= 1000 and os.path.getsize(path) > 20000, (width, os.path.getsize(path)))

        # stand in for the browser's print dialog and record what would have been printed
        page.evaluate("() => { window.print = function () { window.__printed = { sheet: document.body.classList.contains('print-image'), width: document.getElementById('print-img').naturalWidth }; }; }")
        page.click("#share-btn")
        page.click("#share-print")
        page.wait_for_function("() => window.__printed")
        printed = page.evaluate("window.__printed")
        check("print sends the report image to the printer", printed["sheet"] and printed["width"] >= 1000, printed)
        page.evaluate("window.dispatchEvent(new Event('afterprint'))")

        avg_shown = page.inner_text("#avg-rank")
        page.click("#share-btn")
        page.click("#share-link")
        page.wait_for_function("() => !document.getElementById('toast').hidden")
        url = page.evaluate("navigator.clipboard.readText()")
        check("share link is copied", url.startswith(base + "#r=") and len(url) < 2500, len(url))
        rep = ctx.new_page()
        rep_problems = []
        rep.on("pageerror", lambda e: rep_problems.append(str(e)))
        rep.goto(url)
        rep.wait_for_selector("#report")
        rep.wait_for_timeout(500)
        check("shared report shows the same average", rep.inner_text("#avg-rank") == avg_shown)
        check("shared report draws every point", rep.locator(".disc-holder").count() == 25)
        check("shared report lists leading businesses", rep.locator("#report-table tbody tr").count() >= 5 and rep.locator("#report-table tr.you").count() == 1)
        check("shared report has no app chrome", rep.locator("#side").count() == 0 and not rep_problems, rep_problems)
        rep.screenshot(path=os.path.join(OUT, "14-shared-report.png"))
        rep.goto(base + "#r=zBROKEN")
        rep.wait_for_selector("#report-error")
        check("a damaged report link is explained", "פגום" in rep.inner_text("#report-error"))
        rep.close()

        # ── 8. all scans, settings, backup ─────────────────────────────────────
        page.click("#nav-scans")
        total = state("S.scans.length")
        check("all-scans table lists every scan", page.locator("#scans-table tbody tr").count() == total, total)
        shot("15-all-scans")
        page.click("#nav-settings")
        page.wait_for_selector("#set-export")
        check("settings show the connected key by its last characters only",
              "Y-OK" in page.inner_text("#set-key-state") and "TEST-KEY-OK" not in page.inner_text(".modal"))
        shot("16-settings")
        with page.expect_download() as dl:
            page.click("#set-export")
        backup_path = os.path.join(OUT, "backup.json")
        dl.value.save_as(backup_path)
        backup = json.load(open(backup_path, encoding="utf-8"))
        check("backup contains the data but never the key",
              len(backup["businesses"]) == 2 and len(backup["scans"]) == total and "TEST-KEY" not in json.dumps(backup))
        page.click("#set-clear-demo")
        page.wait_for_function("() => BRT.app.state.businesses.every(b => !b.demo)")
        check("demo data can be deleted", state("S.businesses.length") == 1 and state("S.scans.every(s => !s.demo)"))
        page.keyboard.press("Escape")

        # a tampered backup: a script link on a place, and a scan whose data does not add up
        tampered = json.loads(json.dumps(backup))
        tampered["places"].append({"id": "evil-place", "name": "<img src=x onerror=alert(1)>", "uri": "javascript:alert(1)"})
        broken = json.loads(json.dumps(tampered["scans"][0]))
        broken["id"] = "broken-scan"
        broken["points"] = broken["points"][:3]
        tampered["scans"].append(broken)
        orphan = json.loads(json.dumps(tampered["scans"][0]))
        orphan["id"] = "orphan-scan"
        orphan["businessId"] = "no-such-business"
        tampered["scans"].append(orphan)
        tampered_path = os.path.join(OUT, "backup-tampered.json")
        json.dump(tampered, open(tampered_path, "w", encoding="utf-8"), ensure_ascii=False)

        ctx2 = browser.new_context(viewport={"width": 1440, "height": 860}, locale="he-IL")
        ctx2.add_init_script(init)
        p2 = ctx2.new_page()
        p2.goto(base)
        p2.wait_for_selector('html[data-ready="1"]')
        p2.click("#nav-settings")
        p2.set_input_files("#set-import-file", os.path.join(ROOT, "README.md"))
        p2.wait_for_selector(".modal .msg-err")
        check("a file that is not a backup is refused", "אינו גיבוי" in p2.inner_text(".modal .msg-err"))
        p2.set_input_files("#set-import-file", tampered_path)
        p2.wait_for_selector(".modal .msg-ok")
        evil = p2.evaluate("BRT.store.getPlaces(['evil-place']).then(m => m['evil-place'])")
        check("imported links are forced to https, text stays text", evil["uri"] == "" and evil["name"].startswith("<img"))
        check("broken and orphaned scans in a backup are dropped",
              p2.evaluate("BRT.app.state.scans.every(s => s.id !== 'broken-scan' && s.id !== 'orphan-scan')"))
        check("a backup loads into another browser",
              p2.evaluate("BRT.app.state.businesses.some(b => b.placeId === 'ChIJtarget0000000000000000A')")
              and p2.evaluate("BRT.app.state.scans.length") >= total)
        check("the other browser has no key until one is connected", p2.evaluate("BRT.store.getSettings().apiKey") == "")
        ctx2.close()

        # ── 8b. adding a business straight from its Maps link ──────────────────
        ctx3 = browser.new_context(viewport={"width": 1440, "height": 860}, locale="he-IL")
        ctx3.add_init_script(init)
        p3 = ctx3.new_page()
        p3_problems = []
        p3.on("console", lambda m: p3_problems.append(m.text) if m.type == "error" and "Failed to load resource" not in m.text else None)
        p3.on("pageerror", lambda e: p3_problems.append("pageerror: " + str(e)))
        p3.goto(base)
        p3.wait_for_selector('html[data-ready="1"]')
        p3.evaluate("BRT.store.saveSettings({ apiKey: 'TEST-KEY-OK' })")
        p3.reload()
        p3.wait_for_selector('html[data-ready="1"]')
        p3.click("#add-biz")
        p3.wait_for_selector("#biz-search")
        p3.select_option("#biz-market", "us")          # the wrong market, on purpose
        p3.fill("#biz-search", maps_link)
        p3.click("#biz-search-btn")
        p3.wait_for_selector("#biz-picked")
        check("a pasted Maps link picks the exact business",
              "BUZZ Test Locksmith" in p3.inner_text("#biz-picked") and "לפי הקישור" in p3.inner_text(".modal .msg-ok"))
        check("the market follows where the business is", p3.input_value("#biz-market") == "il" and "השוק הוחלף" in p3.inner_text(".modal .msg-ok"))
        check("the location comes from the link without asking", "32.08530, 34.78180" in p3.inner_text("#biz-point-set"))
        p3.screenshot(path=os.path.join(OUT, "11c-add-from-link.png"))
        p3.fill("#biz-kw", "מנעולן")
        p3.keyboard.press("Enter")
        p3.click("#biz-save")
        p3.wait_for_selector("#draft-form")
        d3 = p3.evaluate("() => BRT.app.state.draft")
        check("the first scan opens on the business's point",
              d3["center"] is not None and d3["center"]["isBiz"] and abs(d3["center"]["lat"] - 32.0853) < 1e-6
              and p3.locator(".draft-dot").count() == 49 and p3.locator("#center-needed").count() == 0)
        check("a wide area starts with a spacing that covers it, and says why",
              d3["spacingKm"] == 5 and p3.is_visible("#span-hint") and "30" in p3.inner_text("#scan-plan"), d3["spacingKm"])
        p3.screenshot(path=os.path.join(OUT, "11d-first-scan-from-link.png"))
        p3.select_option("#scan-spacing", "1")
        check("the note goes once the spacing is chosen by hand", p3.locator("#span-hint").count() == 0)
        p3.click("#draft-form .chip-btn >> text=מנעולן")
        p3.select_option("#scan-grid", "3")
        n3 = p3.evaluate("BRT.app.state.scans.length")
        p3.click("#start-scan")
        p3.wait_for_function("(n) => BRT.app.state.scans.length > n", arg=n3, timeout=10000)
        p3.wait_for_function("() => !BRT.scanner.isBusy() && !BRT.app.state.scans.some(s => s.status === 'queued' || s.status === 'running')", timeout=60000)
        p3.wait_for_timeout(350)
        check("a scan centred on the point from the link says so",
              "מרכז הרשת: \u2068אמצע אזור השירות" in p3.inner_text("#panel") and p3.evaluate("BRT.app.state.scans.find(s => !s.demo).status") == "done")
        check("link flow: no script errors", p3_problems == [], p3_problems[:5])
        ctx3.close()

        # ── 8c. a business with no displayed address: its service area, from Google ─
        # Google's API gives such a business no location, but it does give the bounds
        # of its service area. The middle of that is the point Google Maps shows.
        ctx4 = browser.new_context(viewport={"width": 1440, "height": 860}, locale="he-IL")
        ctx4.add_init_script(init)
        p4 = ctx4.new_page()
        p4_problems = []
        p4.on("console", lambda m: p4_problems.append(m.text) if m.type == "error" and "Failed to load resource" not in m.text else None)
        p4.on("pageerror", lambda e: p4_problems.append("pageerror: " + str(e)))
        p4.goto(base)
        p4.wait_for_selector('html[data-ready="1"]')
        p4.evaluate("BRT.store.saveSettings({ apiKey: 'TEST-KEY-OK' })")
        p4.reload()
        p4.wait_for_selector('html[data-ready="1"]')

        def biz4(name):
            return p4.evaluate("(n) => BRT.app.state.businesses.find(b => b.name === n)", name)

        def add4(search):
            p4.click("#add-biz")
            p4.wait_for_selector("#biz-search")
            p4.fill("#biz-search", search)
            p4.click("#biz-search-btn")
            p4.wait_for_selector("#biz-cands .cand")
            p4.click("#biz-cands .cand")
            p4.wait_for_selector("#biz-picked")

        add4("Area Test")
        check("a business with no address gets the middle of its service area without asking",
              "אמצע אזור השירות" in p4.inner_text("#biz-point-set") and "32.02724, 35.00159" in p4.inner_text("#biz-point-set")
              and p4.locator("#biz-point-q").count() == 0, p4.inner_text("#biz-point"))
        p4.screenshot(path=os.path.join(OUT, "11e-area-point.png"))
        p4.click("#biz-point-change")
        check("the point can be replaced by hand, and put back", p4.is_visible("#biz-point-q") and p4.is_visible("#biz-point-area"))
        p4.click("#biz-point-area")
        p4.wait_for_selector("#biz-point-set")
        p4.fill("#biz-kw", "אינסטלטור")
        p4.keyboard.press("Enter")
        p4.click("#biz-save")
        p4.wait_for_selector("#draft-form")
        ab = biz4("Area Test Plumber")
        check("the point is saved as the middle of the service area",
              abs(ab["lat"] - 32.02724) < 1e-6 and abs(ab["lng"] - 35.00159) < 1e-6 and ab["pointSource"] == "area"
              and ab["areaChecked"] is True and 175 < ab["spanKm"] < 185 and 175 < ab["area"]["spanKm"] < 185, ab)
        check("the line under the business's name says where the app takes it to be", "אמצע אזור השירות" in p4.inner_text("#topbar-sub"))
        d4 = p4.evaluate("() => BRT.app.state.draft")
        check("the first scan opens around it, with a spacing sized to the area",
              d4["center"] is not None and d4["center"]["isBiz"] and abs(d4["center"]["lat"] - 32.02724) < 1e-6 and d4["spacingKm"] == 20
              and p4.is_visible("#span-hint") and "180" in p4.inner_text("#span-hint") and p4.locator("#center-needed").count() == 0
              and p4.inner_text("#center-biz") == "אמצע אזור השירות", d4)
        p4.screenshot(path=os.path.join(OUT, "11f-first-scan-from-area.png"))
        p4.click("#draft-form .chip-btn >> text=אינסטלטור")
        p4.select_option("#scan-grid", "3")
        n4 = p4.evaluate("BRT.app.state.scans.length")
        p4.click("#start-scan")
        p4.wait_for_function("(n) => BRT.app.state.scans.length > n", arg=n4, timeout=10000)
        idle4 = "() => !BRT.scanner.isBusy() && !BRT.app.state.scans.some(s => s.status === 'queued' || s.status === 'running')"
        p4.wait_for_function(idle4, timeout=60000)
        p4.wait_for_timeout(350)
        check("a scan around it says where it was centred",
              "מרכז הרשת: \u2068אמצע אזור השירות" in p4.inner_text("#panel") and p4.evaluate("BRT.app.state.scans.find(s => !s.demo).status") == "done")

        add4("Nationwide Test")
        check("a service area the size of a country gets no point, and the dialog says why and asks for the real place",
              "רחב מאוד" in p4.inner_text("#biz-point-wide") and "8,5" in p4.inner_text("#biz-point-wide")
              and p4.is_visible("#biz-point-q") and p4.locator("#biz-point-set").count() == 0, p4.inner_text("#biz-point"))
        p4.screenshot(path=os.path.join(OUT, "11g-area-too-wide.png"))
        p4.click("#biz-save")
        p4.wait_for_selector("#center-needed")
        wb = biz4("Nationwide Test Movers")
        check("it is saved without a point, with the area Google gave",
              wb["lat"] is None and wb["pointSource"] == "" and wb["areaChecked"] is True and wb["area"]["spanKm"] > 5000, wb)
        check("its new-scan form asks for a city, explains, and offers to give the business a lasting point",
              "רחב מאוד" in p4.inner_text("#center-needed") and p4.is_visible("#set-biz-point")
              and p4.evaluate("BRT.app.state.draft.center") is None)
        check("the line under its name says it has no point, and offers to set one",
              "אין מיקום קבוע" in p4.inner_text("#topbar-sub") and p4.is_visible("#top-set-point"))
        # a centre chosen there can be kept as the business's own point, in one click
        p4.fill("#scan-center-q", "באר שבע")
        p4.click("#scan-center-go")
        p4.wait_for_selector("#keep-biz-point")
        check("a centre chosen for a business with no point can be kept as its point",
              p4.locator("#center-needed").count() == 0 and "אין מיקום קבוע" in p4.inner_text("#keep-point"))
        p4.click("#keep-biz-point")
        p4.wait_for_function("() => typeof BRT.app.state.businesses.find(b => b.name === 'Nationwide Test Movers').lat === 'number'")
        p4.wait_for_selector("#center-biz")
        wb1 = biz4("Nationwide Test Movers")
        check("keeping it saves the point with the business, named for the place",
              abs(wb1["lat"] - 31.2457442) < 1e-6 and wb1["pointSource"] == "manual" and "באר שבע" in wb1["pointLabel"]
              and p4.evaluate("BRT.app.state.draft.center.isBiz") is True and p4.inner_text("#center-biz") == "מיקום העסק"
              and p4.get_attribute("#center-biz", "aria-pressed") == "true"
              and p4.locator("#keep-biz-point").count() == 0 and p4.locator("#sab-hint").count() == 0
              and "המיקום שנקבע לעסק: באר שבע" in p4.inner_text("#topbar-sub") and p4.locator("#top-set-point").count() == 0, wb1)
        p4.click("#draft-form .form-title button")

        # A whole small country is too wide as well: Israel's service area is 426 km long and
        # its middle is in the hills south of Hebron. Google publishes no point for such a
        # business, so the person gives its address or town once.
        add4("Countrywide Test")
        check("a country-wide area in a small country has no middle worth using either",
              "426" in p4.inner_text("#biz-point-wide") and p4.locator("#biz-point-set").count() == 0 and p4.is_visible("#biz-point-q"),
              p4.inner_text("#biz-point"))
        box_cid = mock_server.cid_of(mock_server.BY_ID[mock_server.BOX_ID])
        middle_link = ("https://www.google.com/maps/place/Countrywide+Test+Boxes/@31.4062525,35.0817938,7z/data=!3m1!4b1!4m6!3m5"
                       "!1s0x1502b53b28a271ab:0x%x!8m2!3d31.4062525!4d35.0817938!16s%%2Fg%%2F11abcdefgh?hl=en&entry=ttu" % box_cid)
        p4.fill("#biz-point-q", middle_link)
        p4.click("#biz-point-go")
        check("the point in its Maps link is the middle of that area, and is not taken for the business",
              "אמצע אזור השירות" in p4.inner_text("#biz-point-error") and p4.locator("#biz-point-set").count() == 0)
        p4.fill("#biz-point-q", "מקום שלא קיים")
        p4.click("#biz-point-go")
        p4.wait_for_function("() => { const e = document.querySelector('#biz-point-error'); return e && !e.hidden && e.textContent.includes('לא מצאתי את המקום'); }")
        check("a place that is not found says so", p4.locator("#biz-point-set").count() == 0 and p4.is_enabled("#biz-point-go"))
        p4.fill("#biz-point-q", "חיפה")
        p4.click("#biz-point-go")
        p4.wait_for_selector("#biz-point-results button")
        check("an ambiguous place name offers a choice", p4.locator("#biz-point-results button").count() == 2 and p4.is_hidden("#biz-point-error"))
        p4.fill("#biz-point-q", "בית עוזיאל")
        p4.keyboard.press("Enter")
        p4.wait_for_selector("#biz-point-set")
        set_text = p4.inner_text("#biz-point-set")
        check("the business's town, typed by name, becomes its point",
              "המיקום שנקבע לעסק" in set_text and "בית עוזיאל" in set_text and "31.86940, 34.90517" in set_text, set_text)
        p4.screenshot(path=os.path.join(OUT, "11h-point-from-town.png"))
        p4.fill("#biz-kw", "ארגזים")
        p4.keyboard.press("Enter")
        p4.click("#biz-save")
        p4.wait_for_selector("#draft-form")
        cb = biz4("Countrywide Test Boxes")
        check("it is saved as a place given by hand, with its name and the area Google gave",
              abs(cb["lat"] - 31.869397) < 1e-6 and abs(cb["lng"] - 34.90517) < 1e-6 and cb["pointSource"] == "manual"
              and "בית עוזיאל" in cb["pointLabel"] and cb["spanKm"] is None and 420 < cb["area"]["spanKm"] < 435 and cb["areaChecked"] is True, cb)
        check("the place cache does not take that point for Google's own",
              p4.evaluate("(id) => BRT.store.getPlaces([id]).then(m => m[id] && m[id].lat)", mock_server.BOX_ID) is None)
        d6 = p4.evaluate("() => BRT.app.state.draft")
        check("the first scan opens around it, named as the business's location",
              d6["center"] is not None and d6["center"]["isBiz"] and abs(d6["center"]["lat"] - 31.869397) < 1e-6 and d6["spacingKm"] == 1
              and p4.inner_text("#center-biz") == "מיקום העסק" and p4.locator("#sab-hint").count() == 0
              and p4.locator("#keep-biz-point").count() == 0 and p4.locator("#center-needed").count() == 0
              and p4.locator(".draft-dot").count() == 49, d6)
        p4.click("#draft-form .form-title button")
        p4.click("#edit-biz")
        p4.wait_for_selector("#biz-point-set")
        check("opening the business again shows the place it was given", "בית עוזיאל" in p4.inner_text("#biz-point-set"))
        p4.click("#biz-point-change")
        p4.fill("#biz-point-q", "31.9, 34.9")
        p4.click("#biz-point-go")
        p4.wait_for_selector("#biz-point-set")
        check("coordinates typed by hand are taken as they are",
              "31.90000, 34.90000" in p4.inner_text("#biz-point-set") and "בית עוזיאל" not in p4.inner_text("#biz-point-set")
              and "המיקום שנקבע לעסק" in p4.inner_text("#biz-point-set"))
        p4.keyboard.press("Escape")
        p4.wait_for_function("() => !document.querySelector('#biz-save')")
        check("closing without saving keeps the saved point", abs(biz4("Countrywide Test Boxes")["lat"] - 31.869397) < 1e-6)
        # a place typed and saved straight away, without pressing the field's own button
        p4.click("#edit-biz")
        p4.wait_for_selector("#biz-point-set")
        p4.click("#biz-point-change")
        p4.fill("#biz-point-q", "חיפה")
        p4.click("#biz-save")
        p4.wait_for_selector("#biz-point-results button")
        check("saving with an ambiguous place typed asks which one, and does not save yet",
              p4.is_visible("#biz-save") and p4.locator("#biz-point-results button").count() == 2
              and abs(biz4("Countrywide Test Boxes")["lat"] - 31.869397) < 1e-6)
        p4.fill("#biz-point-q", "באר שבע")
        p4.click("#biz-save")
        p4.wait_for_function("() => !document.querySelector('#biz-save')")
        p4.wait_for_function("() => Math.abs(BRT.app.state.businesses.find(b => b.name === 'Countrywide Test Boxes').lat - 31.2457442) < 1e-6")
        cb2 = biz4("Countrywide Test Boxes")
        check("saving with a place typed looks it up and saves it as the business's point",
              cb2["pointSource"] == "manual" and "באר שבע" in cb2["pointLabel"] and cb2["pointAt"] > cb["pointAt"], cb2)
        # the dialog is closed while the place search is still out: nothing is saved behind its back
        post(mock + "/__slow?geo=900")
        p4.click("#edit-biz")
        p4.wait_for_selector("#biz-point-set")
        p4.click("#biz-point-change")
        p4.fill("#biz-point-q", "בית עוזיאל")
        p4.click("#biz-save")
        p4.keyboard.press("Escape")
        p4.wait_for_function("() => !document.querySelector('#biz-save')")
        p4.wait_for_timeout(1500)
        post(mock + "/__slow?geo=0")
        check("a dialog closed while the place search is out saves nothing",
              abs(biz4("Countrywide Test Boxes")["lat"] - 31.2457442) < 1e-6 and p4.locator(".modal").count() == 0)

        # businesses saved before the app asked Google for service areas: looked up once, when opened
        p4.evaluate("""() => BRT.store.getAll('businesses').then(all => Promise.all(all.filter(b => !b.demo).map(b => {
            b.lat = null; b.lng = null; b.pointSource = ''; b.spanKm = null; delete b.area; delete b.areaChecked;
            return BRT.store.put('businesses', b); })))""")
        post(mock + "/__reset")
        p4.reload()
        p4.wait_for_selector('html[data-ready="1"]')
        check("opening the app alone looks nothing up", get_json(mock + "/__stats")["details"] == 0 and biz4("Area Test Plumber")["lat"] is None)
        p4.click("#biz-list .biz-item >> text=Area Test Plumber")
        p4.wait_for_function("() => typeof BRT.app.state.businesses.find(b => b.name === 'Area Test Plumber').lat === 'number'", timeout=10000)
        ab2 = biz4("Area Test Plumber")
        check("an older business with no point gets the middle of its service area when it is opened",
              abs(ab2["lat"] - 32.02724) < 1e-6 and ab2["pointSource"] == "area" and ab2["areaChecked"] is True
              and get_json(mock + "/__stats")["details"] == 1, ab2)
        check("and its earlier scan is named for that point again", "מרכז הרשת: \u2068אמצע אזור השירות" in p4.inner_text("#panel"))
        p4.click("#biz-list .biz-item >> text=Nationwide Test Movers")
        p4.wait_for_function("() => BRT.app.state.businesses.find(b => b.name === 'Nationwide Test Movers').areaChecked === true", timeout=10000)
        wb2 = biz4("Nationwide Test Movers")
        check("a country-wide one is looked up once too, and stays without a point",
              wb2["lat"] is None and wb2["area"]["spanKm"] > 5000 and get_json(mock + "/__stats")["details"] == 2, wb2)
        p4.click("#biz-list .biz-item >> text=Area Test Plumber")
        p4.click("#biz-list .biz-item >> text=Nationwide Test Movers")
        p4.wait_for_timeout(500)
        check("neither lookup is repeated", get_json(mock + "/__stats")["details"] == 2)
        # on a slow connection the new-scan form may open first: it waits for a centre,
        # then opens on the point as soon as Google answers, keeping what was typed
        p4.evaluate("""() => BRT.store.getAll('businesses').then(all => { const b = all.find(x => x.name === 'Area Test Plumber');
            b.lat = null; b.lng = null; b.pointSource = ''; b.spanKm = null; delete b.area; delete b.areaChecked;
            return BRT.store.put('businesses', b).then(() => BRT.store.getAll('scans')).then(sc => Promise.all(sc.filter(s => s.businessId === b.id).map(s => BRT.store.remove('scans', s.id)))); })""")
        post(mock + "/__slow?ms=1500")
        p4.reload()
        p4.wait_for_selector('html[data-ready="1"]')
        p4.click("#biz-list .biz-item >> text=Area Test Plumber")
        p4.click("#first-scan")
        p4.wait_for_selector("#draft-form")
        check("until Google answers, the form asks for a centre", p4.is_visible("#center-needed") and p4.evaluate("BRT.app.state.draft.center") is None)
        p4.fill("#scan-kw", "אינסטלטור דחוף")
        p4.keyboard.press("Enter")
        p4.wait_for_function("() => BRT.app.state.draft && BRT.app.state.draft.center !== null", timeout=10000)
        d5 = p4.evaluate("() => BRT.app.state.draft")
        check("then it opens around the point, with what was typed still there",
              d5["center"]["isBiz"] and abs(d5["center"]["lat"] - 32.02724) < 1e-6 and d5["spacingKm"] == 20
              and d5["keywords"] == ["אינסטלטור דחוף"] and p4.locator("#center-needed").count() == 0
              and p4.locator(".draft-dot").count() == 49, d5)
        post(mock + "/__slow?ms=0")
        check("service-area flow: no script errors", p4_problems == [], p4_problems[:5])
        ctx4.close()

        # ── 8d. an open tab catches up with a newer published version ──────────
        # A tab left open keeps running the files it loaded. The "server" below hands out
        # whichever version the test says, for the page, for its scripts, and for the
        # small request with which the app asks what is published.
        ctx5 = browser.new_context(viewport={"width": 1440, "height": 860}, locale="he-IL")
        ctx5.add_init_script(init + "\n window.__BRT_UPDATE_MS__ = 400;")
        # the page is handed out by the test itself, which the browser takes for a page from
        # outside: let it reach the stand-in services on this machine all the same
        ctx5.grant_permissions(["local-network-access"], origin=base.rstrip("/"))
        p5 = ctx5.new_page()
        p5_problems = []
        p5.on("console", lambda m: p5_problems.append(m.text) if m.type == "error" and "Failed to load resource" not in m.text else None)
        p5.on("pageerror", lambda e: p5_problems.append("pageerror: " + str(e)))
        loads = {"n": 0}   # how many times the page was opened or reloaded
        p5.on("framenavigated", lambda frame: loads.__setitem__("n", loads["n"] + 1) if frame == p5.main_frame else None)
        served = {"page": stamp, "script": stamp, "asked": stamp, "page_once": None}

        def hand_out(route, kind):
            if kind == "script" and "t=" in route.request.url.split("?", 1)[-1]:
                kind = "asked"                      # the app asking what is published
            version = served[kind]
            if kind == "page" and served["page_once"]:
                version, served["page_once"] = served["page_once"], None
            try:
                resp = route.fetch()
                route.fulfill(response=resp, body=resp.text().replace(stamp, version))
            except Exception:
                # the page moved on (a reload) while this request was in flight: nobody is waiting for it
                try:
                    route.abort()
                except Exception:
                    pass
        p5.route(re.compile(r"/assets/js/version\.js"), lambda route: hand_out(route, "script"))
        p5.route(base, lambda route: hand_out(route, "page"))

        def publish(version):
            served.update(page=version, script=version, asked=version)

        def running5():
            return p5.evaluate("BRT.update.running")

        def come_back():
            p5.evaluate("document.dispatchEvent(new Event('visibilitychange'))")

        def ready5():
            p5.wait_for_selector('html[data-ready="1"]')
            p5.wait_for_timeout(300)

        p5.goto(base)
        ready5()
        check("update: an up-to-date tab is left alone", running5() == stamp and p5.is_hidden("#update-bar") and loads["n"] == 1)

        # a newer version is published while the tab is being used
        publish("newversion1")
        p5.click("#tab-competitors")
        p5.wait_for_selector("#update-bar:not([hidden])", timeout=8000)
        p5.wait_for_timeout(900)
        check("update: found while the tab is in use, a newer version is offered and not forced",
              loads["n"] == 1 and running5() == stamp and "גרסה חדשה" in p5.inner_text("#update-bar") and p5.is_visible("#update-now"))
        p5.screenshot(path=os.path.join(OUT, "11i-update-bar.png"))
        with p5.expect_navigation():
            come_back()
        ready5()
        check("update: coming back to the tab reloads it onto the new version, on the same screen",
              running5() == "newversion1" and loads["n"] == 2 and p5.is_hidden("#update-bar")
              and p5.evaluate("BRT.app.state.tab") == "competitors" and p5.locator("#comp-table tbody tr").count() >= 10)

        # nothing half-done is reloaded away
        publish("newversion2")
        p5.click("#new-scan")
        p5.wait_for_selector("#draft-form")
        p5.fill("#scan-kw", "מילה שהוקלדה")
        p5.wait_for_selector("#update-bar:not([hidden])", timeout=8000)   # the newer version is known by now
        come_back()                                                       # and coming back would reload, were the form not open
        p5.wait_for_timeout(900)
        check("update: a half-filled form is never reloaded away",
              loads["n"] == 2 and running5() == "newversion1" and p5.input_value("#scan-kw") == "מילה שהוקלדה")
        p5.click("#draft-form .form-title button")
        p5.click("#add-biz")
        p5.wait_for_selector(".modal")
        come_back()
        p5.wait_for_timeout(900)
        check("update: an open dialog is not reloaded away either", loads["n"] == 2 and p5.is_visible(".modal"))
        p5.keyboard.press("Escape")
        p5.wait_for_function("() => !document.querySelector('.modal')")
        p5.click("#tab-summary")
        p5.click("#rescan")
        p5.wait_for_function("() => BRT.scanner.isBusy()")
        come_back()
        p5.click("#update-now")
        busy_said = "סריקה רצה" in p5.inner_text("#toast")
        p5.wait_for_function("() => !BRT.scanner.isBusy() && !BRT.app.state.scans.some(s => s.status === 'queued' || s.status === 'running')", timeout=30000)
        p5.wait_for_timeout(900)
        check("update: a running scan is not interrupted, even by the reload button",
              busy_said and loads["n"] == 2 and running5() == "newversion1" and p5.evaluate("BRT.app.state.scans.every(s => s.status === 'done')"))
        with p5.expect_navigation():
            p5.evaluate("() => { Object.defineProperty(document, 'hidden', { configurable: true, get: () => true }); document.dispatchEvent(new Event('visibilitychange')); }")
        ready5()
        check("update: once nothing is running, leaving the tab is enough for it to reload",
              running5() == "newversion2" and loads["n"] == 3 and p5.is_hidden("#update-bar") and p5.evaluate("BRT.app.state.scans.length") == 6)

        # the host says a newer version is out but still hands out the old files
        served["asked"] = "newversion3"
        p5.wait_for_selector("#update-bar:not([hidden])", timeout=8000)
        with p5.expect_navigation():
            come_back()
        ready5()
        p5.wait_for_selector("#update-bar:not([hidden])", timeout=8000)
        come_back()
        p5.wait_for_timeout(1500)
        check("update: a reload that does not bring the new version is not repeated in a loop",
              loads["n"] == 4 and running5() == "newversion2" and p5.is_visible("#update-bar"))
        publish("newversion3")
        with p5.expect_navigation():
            p5.click("#update-now")
        ready5()
        check("update: the bar's button reloads at once", running5() == "newversion3" and loads["n"] == 5 and p5.is_hidden("#update-bar"))

        # the browser kept an old copy of the page itself, with newer scripts
        served["page_once"] = "stalepage00"
        p5.goto(base)
        p5.wait_for_function("() => document.querySelector('meta[name=\"brt-version\"]').content === 'newversion3' && document.documentElement.getAttribute('data-ready') === '1'", timeout=10000)
        p5.wait_for_timeout(900)
        check("update: a page and scripts from different versions sort themselves out with one reload",
              loads["n"] == 7 and running5() == "newversion3" and p5.is_hidden("#update-bar"))
        check("update: no script errors", p5_problems == [], p5_problems[:5])
        ctx5.close()

        # ── 8e. a scan is compared only with earlier scans of the same grid ─────
        # An average rank around one town says nothing about the average around another.
        ctx6 = browser.new_context(viewport={"width": 1440, "height": 860}, locale="he-IL")
        ctx6.add_init_script(init)
        p6 = ctx6.new_page()
        p6_problems = []
        p6.on("pageerror", lambda e: p6_problems.append("pageerror: " + str(e)))
        p6.goto(base)
        p6.wait_for_selector('html[data-ready="1"]')
        p6.wait_for_timeout(400)
        idle6 = "() => !BRT.scanner.isBusy() && !BRT.app.state.scans.some(s => s.status === 'queued' || s.status === 'running')"

        def scan6(selector):
            n = p6.evaluate("BRT.app.state.scans.length")
            p6.click(selector)
            p6.wait_for_function("(n) => BRT.app.state.scans.length > n", arg=n, timeout=10000)
            p6.wait_for_function(idle6, timeout=60000)
            p6.wait_for_timeout(350)

        check("a term scanned four times over one grid has a four-point trend, and a change against the scan before",
              p6.locator(".chart svg .dot").count() == 4 and p6.locator(".hero-change").count() == 1)
        p6.click("#new-scan")
        p6.wait_for_selector("#draft-form")
        p6.click("#draft-form .chip-btn >> text=מנעולן")
        p6.fill("#scan-center-q", "באר שבע")
        p6.click("#scan-center-go")
        p6.wait_for_function("() => BRT.app.state.draft && BRT.app.state.draft.center && Math.abs(BRT.app.state.draft.center.lat - 31.2457442) < 1e-6")
        scan6("#start-scan")
        moved = p6.evaluate("() => { const S = BRT.app.state; const s = S.scans.find(x => x.id === S.scanId); return [s.keyword, s.center.lat, s.status]; }")
        check("the same term around another town is not set against the earlier scans",
              moved[0] == "מנעולן" and abs(moved[1] - 31.2457442) < 1e-6 and moved[2] == "done"
              and p6.locator(".chart svg .dot").count() == 0 and p6.locator(".hero-change").count() == 0
              and "אותו מרכז" in p6.inner_text("#panel"), moved)
        scan6("#rescan")
        check("scanned again over the same grid, it gets a trend and a change of its own",
              p6.locator(".chart svg .dot").count() == 2 and p6.locator(".hero-change").count() == 1)
        # a different grid size around the first centre is a different grid too
        first_id = p6.evaluate("() => BRT.app.state.scans.filter(s => s.keyword === 'מנעולן' && Math.abs(s.center.lat - 32.0853) < 1e-6).sort((a, b) => a.createdAt < b.createdAt ? 1 : -1)[0].id")
        p6.select_option("#scan-select", first_id)
        p6.wait_for_timeout(500)
        check("the earlier scans keep their own trend", p6.locator(".chart svg .dot").count() == 4)
        check("same-grid comparison: no script errors", p6_problems == [], p6_problems[:5])
        ctx6.close()

        # ── 9. English ─────────────────────────────────────────────────────────
        page.click("#nav-map")
        page.click("#lang-toggle")
        page.wait_for_function("() => document.documentElement.dir === 'ltr'")
        text = page.inner_text("#app")
        check("interface switches to English", "Average rank" in text and "New scan" in text and "Businesses" in text)
        leftovers = re.findall(r"\b[a-z]+\.[a-z]+(?:\.[a-z0-9]+)*\b", text)
        leftovers = [x for x in leftovers if not x.replace(".", "").isdigit()]
        check("no untranslated keys leak into the page", leftovers == [], leftovers[:5])
        check("no Hebrew interface text is left in English mode",
              not re.search(r"[֐-׿]", re.sub(r"מנעולן[^\n]*|תל אביב[^\n]*|חיפה[^\n]*|עברית", "", text)), re.findall(r"[^\n]*[֐-׿][^\n]*", text)[:4])
        shot("17-english")
        page.click("#lang-toggle")
        page.wait_for_function("() => document.documentElement.dir === 'rtl'")

        # ── 10. deleting ───────────────────────────────────────────────────────
        before = state("S.scans.length")
        page.click("#delete-scan")
        page.click(".modal .btn-danger")
        page.wait_for_function("(n) => BRT.app.state.scans.length === n - 1", arg=before)
        check("a scan can be deleted after confirming", True)
        # delete the business while one of its scans is still running
        page.click("#new-scan")
        page.fill("#scan-kw", "מנעולן מחיקה")
        page.keyboard.press("Enter")
        page.select_option("#scan-grid", "9")
        page.click("#start-scan")
        page.wait_for_function("() => BRT.scanner.current() && BRT.scanner.doneCount(BRT.scanner.current()) >= 3")
        page.click("#edit-biz")
        page.click("#biz-delete")
        page.locator(".modal .btn-danger").last.click()
        page.wait_for_function("() => BRT.app.state.businesses.length === 0")
        page.wait_for_timeout(1500)
        check("deleting a business removes its scans", state("S.scans.length") == 0)
        check("a scan that was running is stopped and leaves nothing behind",
              page.evaluate("BRT.store.getAll('scans').then(a => a.length)") == 0 and not page.evaluate("BRT.scanner.isBusy()"))
        check("empty state invites adding a business", page.is_visible("#panel .empty"))
        shot("18-empty")

        # failed network requests from the deliberate error cases are logged by the browser itself
        real_problems = [x for x in problems if "Failed to load resource" not in x]
        check("no script errors during the run", real_problems == [], real_problems[:5])
        check("no request left the test machine", outside == [], outside[:5])

        # ── 11. phone-sized screen (fresh profile, demo data) ──────────────────
        phone = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, locale="he-IL", has_touch=True, is_mobile=True)
        phone.add_init_script(init)
        m = phone.new_page()
        m_problems = []
        m.on("pageerror", lambda e: m_problems.append(str(e)))
        m.goto(base)
        m.wait_for_selector('html[data-ready="1"]')
        m.wait_for_timeout(600)
        check("phone: no sideways scrolling", m.evaluate("document.documentElement.scrollWidth <= window.innerWidth"),
              m.evaluate("[document.documentElement.scrollWidth, window.innerWidth]"))
        check("phone: map and summary are both on the page", m.locator(".disc-holder").count() == 49 and m.is_visible("#avg-rank"))
        m.screenshot(path=os.path.join(OUT, "19-phone.png"), full_page=True)
        m.click(".topbar-menu")
        m.wait_for_timeout(300)
        check("phone: the menu opens as a drawer", m.is_visible("#add-biz"))
        m.screenshot(path=os.path.join(OUT, "20-phone-menu.png"))
        check("phone: no script errors", m_problems == [], m_problems)
        phone.close()
        browser.close()


if __name__ == "__main__":
    main()
