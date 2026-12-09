"""Local stand-in for the three outside services the tracker talks to, for tests:

  * Google Places API (New)  — POST /v1/places:searchText, GET /v1/places/{id}
  * map tiles                — GET /tiles/{z}/{x}/{y}.png
  * Nominatim place search   — GET /geo/search?q=…

It checks requests the way Google documents them (required headers, field-mask
names, body fields and ranges), so a typo in the client fails the tests instead
of failing later against the real API.

Run:  python3 tests/mock_server.py [port]
Keys: TEST-KEY-OK works; TEST-KEY-NOENT refuses the ratings tier (like a demo
key); TEST-KEY-DISABLED answers "API not enabled"; anything else is invalid.
"""
import base64
import json
import math
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

# Field-mask names per billing tier, as listed in Google's Text Search (New) docs.
IDS_FIELDS = {"places.attributions", "places.id", "places.consumerAlert", "places.name", "nextPageToken",
              "places.movedPlace", "places.movedPlaceId"}
PRO_FIELDS = {"places.accessibilityOptions", "places.addressComponents", "places.addressDescriptor",
              "places.adrFormatAddress", "places.businessStatus", "places.containingPlaces", "places.displayName",
              "places.formattedAddress", "places.googleMapsLinks", "places.googleMapsTypeLabel", "places.googleMapsUri",
              "places.iconBackgroundColor", "places.iconMaskBaseUri", "places.location", "places.openingDate",
              "places.photos", "places.plusCode", "places.postalAddress", "places.primaryType",
              "places.primaryTypeDisplayName", "places.pureServiceAreaBusiness", "places.shortFormattedAddress",
              "places.searchUri", "places.subDestinations", "places.timeZone", "places.types",
              "places.utcOffsetMinutes", "places.viewport"}
ENT_FIELDS = {"places.currentOpeningHours", "places.currentSecondaryOpeningHours", "places.internationalPhoneNumber",
              "places.nationalPhoneNumber", "places.priceLevel", "places.priceRange", "places.rating",
              "places.regularOpeningHours", "places.regularSecondaryOpeningHours", "places.transitStation",
              "places.userRatingCount", "places.websiteUri"}
BODY_FIELDS = {"textQuery", "includedType", "includePureServiceAreaBusinesses", "languageCode", "locationBias",
               "locationRestriction", "pageSize", "pageToken", "rankPreference", "regionCode", "strictTypeFiltering",
               "minRating", "openNow", "priceLevels", "evOptions", "includeFutureOpeningBusinesses"}

CENTRE = (32.0853, 34.7818)  # Tel Aviv
TARGET_ID = "ChIJtarget0000000000000000A"
AREA_ID = "ChIJarea00000000000000000C"
WIDE_ID = "ChIJwide00000000000000000D"
BOX_ID = "ChIJbox000000000000000000E"
STATS = {"ids": 0, "pro": 0, "ent": 0, "details": 0, "tiles": 0, "geo": 0, "flaky": 0}
LOCK = threading.Lock()
FLAKY_SEEN = set()
# A key's daily quota: searches whose text contains DAILYCAP share an allowance of
# DAILY_ALLOWANCE, then get Google's own refusal until the "day" is reset.
DAILY_ALLOWANCE = 5
DAILY = {"used": 0, "queries": set()}
# How long a Place Details answer, or a place-search answer, is held back, to stand for a slow connection.
SLOW = {"details_ms": 0, "geo_ms": 0}
DAILY_REFUSAL = ("Quota exceeded for quota metric 'SearchTextRequest' and limit 'SearchTextRequest per day' "
                 "of service 'places.googleapis.com' for consumer 'project_number:123'.")


def lcg(seed):
    state = seed & 0xFFFFFFFF
    while True:
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        yield state / 0x7FFFFFFF


def build_world():
    rnd = lcg(20261130)
    places = []
    # The tracked business: a service-area business (no displayed address).
    places.append({"id": TARGET_ID, "name": "BUZZ Test Locksmith", "lat": CENTRE[0], "lng": CENTRE[1],
                   "strength": 0.80, "sab": True, "rating": 4.8, "reviews": 132})
    for i in range(1, 71):
        ang = next(rnd) * math.tau
        dist = math.sqrt(next(rnd)) * 6.0  # km
        places.append({
            "id": "ChIJrival%04d000000000000000B" % i,
            "name": ("מנעולן בדיקה %d" % i) if i % 2 else ("Test Rival %d <b>&amp;</b>" % i),
            "lat": CENTRE[0] + math.cos(ang) * dist / 110.574,
            "lng": CENTRE[1] + math.sin(ang) * dist / (111.320 * math.cos(math.radians(CENTRE[0]))),
            "strength": 0.25 + next(rnd) * 0.7, "sab": False,
            "rating": round(3.5 + next(rnd) * 1.5, 1), "reviews": int(5 + next(rnd) * 400),
        })
    # Three more service-area businesses, as the real API describes them: no location,
    # but a "viewport" that is the bounds of the service area. One serves a region,
    # one a whole large country, one a whole small country (the figures of the first
    # and the last are real answers). They sit far away and weak, so they never enter
    # the result lists the other checks count on.
    places.append({"id": AREA_ID, "name": "Area Test Plumber", "lat": -40.0, "lng": 100.0,
                   "strength": 0.01, "sab": True, "rating": 4.6, "reviews": 41,
                   "area": (31.2118, 34.73789, 32.84268, 35.26529)})
    places.append({"id": WIDE_ID, "name": "Nationwide Test Movers", "lat": -41.0, "lng": 101.0,
                   "strength": 0.01, "sab": True, "rating": 4.1, "reviews": 12,
                   "area": (15.776013899999999, -173.2992296, 72.7087158, -66.3193754)})
    places.append({"id": BOX_ID, "name": "Countrywide Test Boxes", "lat": -42.0, "lng": 102.0,
                   "strength": 0.01, "sab": True, "rating": 4.6, "reviews": 60,
                   "area": (29.479700019648316, 34.267343649185555, 33.33280498995154, 35.89624396980589)})
    return places


WORLD = build_world()
BY_ID = {p["id"]: p for p in WORLD}

# Google's numeric id for a business. It appears in decimal in the link the API
# returns and in hex in a Maps link, and is too large for a JavaScript number.
TARGET_CID = 13868619799487371660


def cid_of(p):
    return TARGET_CID if p["id"] == TARGET_ID else 10 ** 18 + WORLD.index(p)


def km(lat1, lng1, lat2, lng2):
    dlat = (lat2 - lat1) * 110.574
    dlng = (lng2 - lng1) * 111.320 * math.cos(math.radians(lat1))
    return math.hypot(dlat, dlng)


def ranked(lat, lng, include_sab):
    pool = [p for p in WORLD if include_sab or not p["sab"]]
    return sorted(pool, key=lambda p: -(p["strength"] * 10 - km(lat, lng, p["lat"], p["lng"]) * 1.5))


def expected_rank(lat, lng, depth=20):
    """What a correct client must report for the tracked business at a point."""
    ids = [p["id"] for p in ranked(lat, lng, True)][:depth]
    return ids.index(TARGET_ID) + 1 if TARGET_ID in ids else 0


def place_json(p, fields, prefix="places."):
    out = {}
    def want(name):
        return (prefix + name) in fields
    if want("id"):
        out["id"] = p["id"]
    if want("displayName"):
        out["displayName"] = {"text": p["name"], "languageCode": "he"}
    if want("formattedAddress"):
        out["formattedAddress"] = "" if p["sab"] else "רחוב הבדיקה %d, תל אביב-יפו, ישראל" % (abs(hash(p["id"])) % 90 + 1)
    if want("shortFormattedAddress"):
        out["shortFormattedAddress"] = "" if p["sab"] else "רחוב הבדיקה, תל אביב-יפו"
    # Like the real API: a pure service-area business comes back with no address and no map point.
    if want("location") and not p["sab"]:
        out["location"] = {"latitude": p["lat"], "longitude": p["lng"]}
    # The viewport frames a place with an address closely; for a service-area business it
    # is the service area. The tracked business stands for one Google gives neither.
    if want("viewport"):
        if p.get("area"):
            s, w, n, e = p["area"]
            out["viewport"] = {"low": {"latitude": s, "longitude": w}, "high": {"latitude": n, "longitude": e}}
        elif not p["sab"]:
            out["viewport"] = {"low": {"latitude": p["lat"] - 0.00135, "longitude": p["lng"] - 0.00135},
                               "high": {"latitude": p["lat"] + 0.00135, "longitude": p["lng"] + 0.00135}}
    if want("googleMapsUri"):
        out["googleMapsUri"] = "https://maps.google.com/?cid=%d&g_mp=Cidnb29nbGUubWFwcy5wbGFjZXM" % cid_of(p)
    if want("primaryTypeDisplayName"):
        out["primaryTypeDisplayName"] = {"text": "מנעולן", "languageCode": "he"}
    if want("pureServiceAreaBusiness"):
        out["pureServiceAreaBusiness"] = bool(p["sab"])
    if want("rating"):
        out["rating"] = p["rating"]
    if want("userRatingCount"):
        out["userRatingCount"] = p["reviews"]
    return out


def error(code, status, message, reason=None):
    body = {"error": {"code": code, "message": message, "status": status}}
    if reason:
        body["error"]["details"] = [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": reason,
                                     "domain": "googleapis.com", "metadata": {"service": "places.googleapis.com"}}]
    return code, body


PNG_1X1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4+vXrfwAJXgPNq7qiCAAAAABJRU5ErkJggg==")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # keep test output quiet
        pass

    def cors(self):
        self.send_header("Access-Control-Allow-Origin", self.headers.get("Origin") or "*")
        self.send_header("Vary", "Origin")

    def send_json(self, code, body):
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.cors()
        self.send_header("Content-Type", "application/json; charset=UTF-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_OPTIONS(self):
        self.send_response(204)
        self.cors()
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", self.headers.get("Access-Control-Request-Headers") or "*")
        self.send_header("Access-Control-Max-Age", "600")
        self.send_header("Content-Length", "0")
        self.end_headers()

    # ── auth and field mask ────────────────────────────────────────────────
    def check_key(self):
        key = self.headers.get("X-Goog-Api-Key")
        if key in ("TEST-KEY-OK", "TEST-KEY-NOENT"):
            return None
        if key == "TEST-KEY-DISABLED":
            return error(403, "PERMISSION_DENIED",
                         "Places API (New) has not been used in project 123 before or it is disabled.", "SERVICE_DISABLED")
        return error(400, "INVALID_ARGUMENT", "API key not valid. Please pass a valid API key.", "API_KEY_INVALID")

    def tier_of(self, fields, prefix_all=True):
        if not fields:
            return None, error(400, "INVALID_ARGUMENT", "FieldMask is a required parameter.")
        allowed = IDS_FIELDS | PRO_FIELDS | ENT_FIELDS
        names = fields if prefix_all else {"places." + f for f in fields}
        unknown = sorted(n for n in names if n not in allowed)
        if unknown:
            return None, error(400, "INVALID_ARGUMENT", "Request contains an invalid argument: unknown field " + unknown[0])
        if names & ENT_FIELDS:
            return "ent", None
        if names & PRO_FIELDS:
            return "pro", None
        return "ids", None

    # ── POST /v1/places:searchText ─────────────────────────────────────────
    def do_POST(self):
        path = urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        if path == "/__daily":
            # set the daily allowance for DAILYCAP searches, e.g. POST /__daily?n=1000
            global DAILY_ALLOWANCE
            with LOCK:
                DAILY_ALLOWANCE = int(parse_qs(urlparse(self.path).query).get("n", ["5"])[0])
                DAILY["used"] = 0
            return self.send_json(200, {"ok": True, "allowance": DAILY_ALLOWANCE})
        if path == "/__slow":
            # hold answers back: Place Details with POST /__slow?ms=800, the place search with POST /__slow?geo=800
            q = parse_qs(urlparse(self.path).query)
            with LOCK:
                if "ms" in q:
                    SLOW["details_ms"] = int(q["ms"][0])
                if "geo" in q:
                    SLOW["geo_ms"] = int(q["geo"][0])
            return self.send_json(200, dict(SLOW, ok=True))
        if path == "/__reset":
            with LOCK:
                SLOW["details_ms"] = 0
                SLOW["geo_ms"] = 0
                for k in STATS:
                    STATS[k] = 0
                DAILY["used"] = 0
                DAILY["queries"] = set()
            return self.send_json(200, {"ok": True})
        if path != "/v1/places:searchText":
            return self.send_json(404, {"error": {"code": 404, "message": "not found", "status": "NOT_FOUND"}})
        bad = self.check_key()
        if bad:
            return self.send_json(*bad)
        mask = self.headers.get("X-Goog-FieldMask") or ""
        if " " in mask:
            return self.send_json(*error(400, "INVALID_ARGUMENT", "FieldMask must not contain spaces."))
        fields = set(f for f in mask.split(",") if f)
        tier, bad = self.tier_of(fields)
        if bad:
            return self.send_json(*bad)
        if self.headers.get("Content-Type", "").split(";")[0].strip() != "application/json":
            return self.send_json(*error(400, "INVALID_ARGUMENT", "Content-Type must be application/json."))
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            return self.send_json(*error(400, "INVALID_ARGUMENT", "Invalid JSON payload received."))
        unknown = sorted(k for k in body if k not in BODY_FIELDS)
        if unknown:
            return self.send_json(*error(400, "INVALID_ARGUMENT", 'Invalid JSON payload received. Unknown name "%s"' % unknown[0]))
        query = body.get("textQuery")
        if not isinstance(query, str) or not query.strip():
            return self.send_json(*error(400, "INVALID_ARGUMENT", "textQuery is required."))
        page_size = body.get("pageSize", 20)
        if not isinstance(page_size, int) or page_size < 0:
            return self.send_json(*error(400, "INVALID_ARGUMENT", "Invalid pageSize."))
        page_size = 20 if page_size == 0 else min(page_size, 20)
        if "includePureServiceAreaBusinesses" in body and not isinstance(body["includePureServiceAreaBusinesses"], bool):
            return self.send_json(*error(400, "INVALID_ARGUMENT", "includePureServiceAreaBusinesses must be a boolean."))
        include_sab = bool(body.get("includePureServiceAreaBusinesses"))
        lat = lng = None
        bias = body.get("locationBias")
        if bias is not None:
            try:
                circle = bias["circle"]
                lat = float(circle["center"]["latitude"]); lng = float(circle["center"]["longitude"])
                radius = float(circle.get("radius", 0))
            except Exception:
                return self.send_json(*error(400, "INVALID_ARGUMENT", "Invalid locationBias."))
            if not (0 <= radius <= 50000) or not (-90 <= lat <= 90) or not (-180 <= lng <= 180):
                return self.send_json(*error(400, "INVALID_ARGUMENT", "locationBias.circle is out of range."))

        if self.headers.get("X-Goog-Api-Key") == "TEST-KEY-NOENT" and tier == "ent":
            return self.send_json(*error(403, "PERMISSION_DENIED", "This API key is not authorized for the requested fields.",
                                         "API_KEY_SERVICE_BLOCKED"))
        if "QUOTA" in query:
            return self.send_json(*error(429, "RESOURCE_EXHAUSTED", "Quota exceeded for quota metric 'SearchTextRequest'.",
                                         "RATE_LIMIT_EXCEEDED"))
        if "DAILYCAP" in query:
            with LOCK:
                DAILY["queries"].add(query)
                allowed = DAILY["used"] < DAILY_ALLOWANCE
                if allowed:
                    DAILY["used"] += 1
            if not allowed:
                return self.send_json(*error(429, "RESOURCE_EXHAUSTED", DAILY_REFUSAL, "RATE_LIMIT_EXCEEDED"))
        if "FLAKY" in query:
            # the first attempt for each distinct point fails, the retry succeeds
            key = (query, lat, lng, body.get("pageToken"))
            with LOCK:
                STATS["flaky"] += 1
                first = key not in FLAKY_SEEN
                FLAKY_SEEN.add(key)
            if first:
                return self.send_json(*error(503, "UNAVAILABLE", "The service is currently unavailable."))

        with LOCK:
            STATS[tier] += 1

        if lat is None:
            # no location: a lookup by name
            q = query.strip().lower()
            pool = [p for p in WORLD if q in p["name"].lower() and (include_sab or not p["sab"])]
        else:
            pool = ranked(lat, lng, include_sab)
        pool = pool[:60]
        start = 0
        token = body.get("pageToken")
        if token:
            try:
                start = int(str(token).split(":")[1])
            except Exception:
                return self.send_json(*error(400, "INVALID_ARGUMENT", "Invalid pageToken."))
        page = pool[start:start + page_size]
        out = {}
        if page:
            out["places"] = [place_json(p, fields) for p in page]
        if "nextPageToken" in fields and start + page_size < len(pool):
            out["nextPageToken"] = "tok:%d" % (start + page_size)
        return self.send_json(200, out)

    # ── GET ────────────────────────────────────────────────────────────────
    def do_GET(self):
        url = urlparse(self.path)
        path = url.path
        if path == "/__stats":
            with LOCK:
                return self.send_json(200, dict(STATS, daily_queries=sorted(DAILY["queries"])))
        if path == "/__expected":
            q = parse_qs(url.query)
            lat = float(q["lat"][0]); lng = float(q["lng"][0]); depth = int(q.get("depth", ["20"])[0])
            return self.send_json(200, {"rank": expected_rank(lat, lng, depth)})
        if path.startswith("/tiles/"):
            with LOCK:
                STATS["tiles"] += 1
            self.send_response(200)
            self.cors()
            self.send_header("Content-Type", "image/png")
            self.send_header("Content-Length", str(len(PNG_1X1)))
            self.send_header("Cache-Control", "max-age=3600")
            self.end_headers()
            self.wfile.write(PNG_1X1)
            return
        if path == "/geo/search":
            with LOCK:
                STATS["geo"] += 1
                wait = SLOW["geo_ms"]
            if wait:
                time.sleep(wait / 1000.0)
            q = (parse_qs(url.query).get("q") or [""])[0]
            known = {
                "באר שבע": [("באר שבע, נפת באר שבע, מחוז הדרום, ישראל", 31.2457442, 34.7925181)],
                "haifa": [("Haifa, Haifa District, Israel", 32.8191218, 34.9983856)],
                "חיפה": [("חיפה, נפת חיפה, מחוז חיפה, ישראל", 32.8191218, 34.9983856),
                         ("מפרץ חיפה, ישראל", 32.85, 35.03)],
                "תל אביב": [("תל אביב-יפו, מחוז תל אביב, ישראל", 32.0852997, 34.7818064)],
                "בית עוזיאל": [("בית עוזיאל, מועצה אזורית גזר, נפת רמלה, מחוז המרכז, ישראל", 31.869397, 34.90517)],
            }
            rows = known.get(q.strip().lower(), [])
            return self.send_json(200, [{"display_name": n, "lat": str(a), "lon": str(b)} for (n, a, b) in rows])
        if path.startswith("/v1/places/"):
            bad = self.check_key()
            if bad:
                return self.send_json(*bad)
            fields = set(f for f in (self.headers.get("X-Goog-FieldMask") or "").split(",") if f)
            tier, bad = self.tier_of(fields, prefix_all=False)
            if bad:
                return self.send_json(*bad)
            pid = unquote(path[len("/v1/places/"):])
            p = BY_ID.get(pid)
            if not p:
                return self.send_json(*error(404, "NOT_FOUND", "Place not found."))
            with LOCK:
                STATS["details"] += 1
                STATS[tier] += 1
                wait = SLOW["details_ms"]
            if wait:
                time.sleep(wait / 1000.0)
            return self.send_json(200, place_json(p, fields, prefix=""))
        return self.send_json(404, {"error": {"code": 404, "message": "not found", "status": "NOT_FOUND"}})


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8766
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print("mock services on http://127.0.0.1:%d" % port, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
