#!/usr/bin/env python3
"""Build dist/buzz-rank-tracker.html: the whole app in one file.

The single file can be opened straight from disk (double-click) or dropped on
any static host. Styles, scripts, the map library and the fonts are inlined;
the only things fetched at run time are map tiles and Google's Places API.

Run:  python3 tools/build_single.py
"""
import base64
import hashlib
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "dist", "buzz-rank-tracker.html")

MIME = {".woff2": "font/woff2", ".png": "image/png", ".svg": "image/svg+xml"}


def read(path, binary=False):
    with open(os.path.join(ROOT, path), "rb" if binary else "r", **({} if binary else {"encoding": "utf-8"})) as f:
        return f.read()


def data_uri(path):
    ext = os.path.splitext(path)[1].lower()
    return "data:%s;base64,%s" % (MIME[ext], base64.b64encode(read(path, binary=True)).decode("ascii"))


def inline_css(path):
    css = read(path)
    base = os.path.dirname(path)

    def repl(m):
        ref = m.group(2)
        if ref.startswith(("data:", "http:", "https:", "#")):
            return m.group(0)
        target = os.path.normpath(os.path.join(base, ref))
        return "url(%s)" % data_uri(target)

    return re.sub(r"url\((['\"]?)([^)'\"]+)\1\)", repl, css)


def main():
    html = read("index.html")

    # The hosted page says which version it is, so an open tab can tell when the
    # server has a newer one. A single file has no server to ask: leave the tag out
    # and the app does not look (assets/js/update.js).
    html, n_version = re.subn(r'<meta name="brt-version" content="[^"]*">\n?', "", html)

    # stylesheets (the "?v=…" on each address only defeats the browser's cache)
    def css_repl(m):
        return "<style>\n%s\n</style>" % inline_css(m.group(1))
    html, n_css = re.subn(r'<link rel="stylesheet" href="([^"?]+)(?:\?[^"]*)?">', css_repl, html)

    # scripts: one inline block, so the page's security policy can pin it by hash
    sources = re.findall(r'<script src="([^"?]+)(?:\?[^"]*)?"></script>', html)
    js = "\n;\n".join(read(src) for src in sources)
    js = js.replace("</script", "<\\/script")
    first = True

    def js_repl(m):
        nonlocal first
        if first:
            first = False
            return "<script>\n%s\n</script>" % js
        return ""
    html = re.sub(r'<script src="[^"]+"></script>\n?', js_repl, html)

    digest = base64.b64encode(hashlib.sha256(("\n%s\n" % js).encode("utf-8")).digest()).decode("ascii")
    policy = ("default-src 'none'; script-src 'sha256-%s'; style-src 'unsafe-inline'; font-src data:; "
              "img-src data: blob: https://tile.openstreetmap.org https://*.basemaps.cartocdn.com; "
              "connect-src https://places.googleapis.com https://nominatim.openstreetmap.org; "
              "base-uri 'none'; form-action 'none'") % digest
    html, n_csp = re.subn(r'<meta http-equiv="Content-Security-Policy" content="[^"]*">',
                          lambda m: '<meta http-equiv="Content-Security-Policy" content="%s">' % policy, html)

    if n_css != 2 or len(sources) < 10 or n_csp != 1 or n_version != 1 or 'src="assets/' in html or 'href="assets/' in html:
        sys.exit("build failed: unexpected page structure (css=%d scripts=%d csp=%d version=%d)" % (n_css, len(sources), n_csp, n_version))

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(html)
    print("wrote %s (%d KB, %d scripts inlined)" % (os.path.relpath(OUT, ROOT), os.path.getsize(OUT) // 1024, len(sources)))


if __name__ == "__main__":
    main()
