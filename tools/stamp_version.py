#!/usr/bin/env python3
"""Stamp the published files with a version taken from their own content.

An open tab asks the server which version is published and reloads itself when
it is behind (assets/js/update.js). That only works if every change to a
shipped file changes the version, so the version is not a number someone has
to remember to raise: it is a hash of the shipped files. This script writes it
into assets/js/version.js and into index.html (a meta tag, and "?v=" on every
script and stylesheet, so a new page never runs an old cached script).

Run:  python3 tools/stamp_version.py          write the stamp
      python3 tools/stamp_version.py --check  exit 1 when the stamp is out of date

tests/version.test.js runs the check, so a change that forgets the stamp fails the tests.
"""
import hashlib
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGE = "index.html"
VERSION_FILE = "assets/js/version.js"

META = re.compile(r'(<meta name="brt-version" content=")[^"]*(">)')
QUERY = re.compile(r'((?:src|href)="assets/[^"?]+)\?v=[^"]*(")')
VERSION = re.compile(r"(BRT\.VERSION = ')[^']*(';)")


def read(path):
    with open(os.path.join(ROOT, path), "rb") as f:
        return f.read()


def shipped():
    """Every file the browser is sent, apart from the stamp itself."""
    out = [PAGE]
    for base, dirs, files in os.walk(os.path.join(ROOT, "assets")):
        dirs.sort()
        for name in sorted(files):
            rel = os.path.relpath(os.path.join(base, name), ROOT).replace(os.sep, "/")
            if rel != VERSION_FILE and not name.startswith("."):
                out.append(rel)
    return sorted(out)


def stamped(text, version):
    text, n_meta = META.subn(lambda m: m.group(1) + version + m.group(2), text)
    text, n_query = QUERY.subn(lambda m: m.group(1) + "?v=" + version + m.group(2), text)
    return text, n_meta, n_query


def compute():
    digest = hashlib.sha256()
    for rel in shipped():
        data = read(rel)
        if rel == PAGE:
            # the page carries the stamp: hash it with the stamp taken out
            data = stamped(data.decode("utf-8"), "")[0].encode("utf-8")
        digest.update(rel.encode("utf-8") + b"\0" + data + b"\0")
    return digest.hexdigest()[:10]


def main():
    version = compute()
    page = read(PAGE).decode("utf-8")
    new_page, n_meta, n_query = stamped(page, version)
    local = len(re.findall(r'(?:src|href)="assets/', page))
    if n_meta != 1 or n_query != local or n_query < 10:
        sys.exit("stamp failed: index.html does not look as expected (meta=%d, stamped=%d of %d local files)" % (n_meta, n_query, local))
    vfile = read(VERSION_FILE).decode("utf-8")
    new_vfile, n_version = VERSION.subn(lambda m: m.group(1) + version + m.group(2), vfile)
    if n_version != 1:
        sys.exit("stamp failed: %s does not look as expected" % VERSION_FILE)

    current = new_page == page and new_vfile == vfile
    if "--check" in sys.argv[1:]:
        if not current:
            sys.exit("the version stamp is out of date: run  python3 tools/stamp_version.py")
        print("version %s is up to date" % version)
        return
    if not current:
        with open(os.path.join(ROOT, PAGE), "w", encoding="utf-8", newline="") as f:
            f.write(new_page)
        with open(os.path.join(ROOT, VERSION_FILE), "w", encoding="utf-8", newline="") as f:
            f.write(new_vfile)
    print("version %s%s" % (version, "" if current else " (stamped)"))


if __name__ == "__main__":
    main()
