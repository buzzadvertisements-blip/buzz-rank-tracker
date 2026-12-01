"""BUZZ Rank Tracker — static file server.

The tracker itself runs entirely in the browser (see index.html and assets/):
it talks to Google's Places API directly and keeps its data in the browser.
This file only serves those static files, so the app can be hosted on Render
(or anywhere else that runs a Python web process). GitHub Pages or any other
static host works just as well and needs none of this.
"""
import os

from flask import Flask, jsonify, send_from_directory

ROOT = os.path.dirname(os.path.abspath(__file__))
ASSETS = os.path.join(ROOT, "assets")

app = Flask(__name__, static_folder=None)


@app.after_request
def security_headers(resp):
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("X-Frame-Options", "DENY")
    resp.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    return resp


@app.get("/")
def index():
    # Always revalidate the page itself so a new deploy shows up immediately.
    return send_from_directory(ROOT, "index.html", max_age=0)


@app.get("/assets/<path:name>")
def assets(name):
    # Short cache: files are revalidated cheaply (ETag), and a new deploy is picked up within minutes.
    return send_from_directory(ASSETS, name, max_age=300)


@app.get("/healthz")
def healthz():
    return jsonify(status="ok")


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.environ.get("PORT", "8080")), debug=False)
