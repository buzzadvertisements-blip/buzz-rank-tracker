"""Open the single-file build straight from disk (file://) and check that it runs.

Run:  python3 tools/build_single.py && python3 tests/bundle_smoke.py
"""
import os
import sys

from playwright.sync_api import sync_playwright

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUNDLE = os.path.join(ROOT, "dist", "buzz-rank-tracker.html")
OUT = os.path.join(ROOT, "tests", "out")
os.makedirs(OUT, exist_ok=True)

failures = []


def check(name, ok, detail=""):
    print(("PASS  " if ok else "FAIL  ") + name + ((" — " + str(detail)) if detail and not ok else ""))
    if not ok:
        failures.append(name)


with sync_playwright() as pw:
    browser = pw.chromium.launch()
    page = browser.new_page(viewport={"width": 1280, "height": 800}, locale="he-IL")
    errors, blocked = [], []
    page.on("pageerror", lambda e: errors.append(str(e)))
    page.on("console", lambda m: blocked.append(m.text) if "Content Security Policy" in m.text else None)
    page.goto("file://" + BUNDLE)
    page.wait_for_selector('html[data-ready="1"]', timeout=10000)
    page.wait_for_timeout(600)
    check("bundle starts from a file:// address", page.evaluate("location.protocol") == "file:")
    check("demo data is seeded and drawn", page.locator(".disc-holder").count() == 49 and page.is_visible("#avg-rank"))
    check("the brand font is embedded", page.evaluate("document.fonts.check('700 16px Rubik')"))
    check("data persists in the browser", page.evaluate("BRT.store.isPersistent()"))
    check("a single file has no server to ask for a newer version, and does not try", page.evaluate("BRT.update.enabled") is False)
    check("test overrides are ignored outside localhost",
          page.evaluate("(() => { window.__BRT_API_BASE__ = 'https://example.invalid'; return BRT.places.apiBase(); })()") == "https://places.googleapis.com/v1")
    # own scripts, styles and fonts must pass the page's security policy (blocked map tiles are the sandbox's network)
    own = [b for b in blocked if "script" in b.lower() or "style" in b.lower() or "font" in b.lower()]
    check("security policy allows the app's own code", own == [], own[:3])
    page.click("#tab-competitors")
    check("tabs work", page.locator("#comp-table tbody tr").count() >= 10)
    page.click("#connect-key")
    page.wait_for_selector("#key-input")
    check("key dialog opens", page.is_visible("#key-test"))
    page.keyboard.press("Escape")
    page.reload()
    page.wait_for_selector('html[data-ready="1"]', timeout=10000)
    check("data is still there after a reload (not re-seeded)", page.evaluate("BRT.app.state.businesses.length") == 1 and page.evaluate("BRT.app.state.scans.length") == 5)
    check("no script errors", errors == [], errors[:3])
    page.screenshot(path=os.path.join(OUT, "21-bundle-from-file.png"))
    browser.close()

print("\n%d failed" % len(failures))
sys.exit(1 if failures else 0)
