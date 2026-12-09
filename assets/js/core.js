/*
 * BUZZ Rank Tracker — core logic.
 * Pure functions only (no DOM, no network), so the same file runs in the browser
 * and under Node for the unit tests in /tests.
 */
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else (root.BRT = root.BRT || {}).core = factory();
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  var KM_PER_DEG_LAT = 110.574;
  var LIST_DEPTH = 20; // competitor lists always use the first 20 results

  function kmPerDegLng(lat) { return 111.320 * Math.cos(lat * Math.PI / 180); }
  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function round6(n) { return Math.round(n * 1e6) / 1e6; }
  function clamp(n, lo, hi) { return Math.max(lo, Math.min(hi, n)); }

  // ── Grid ────────────────────────────────────────────────────────────────────
  // Row 0 is the northern edge, column 0 the western edge.
  function generateGrid(centerLat, centerLng, size, spacingKm) {
    var pts = [];
    var half = (size - 1) / 2;
    var dLat = spacingKm / KM_PER_DEG_LAT;
    var dLng = spacingKm / kmPerDegLng(centerLat);
    for (var r = 0; r < size; r++) {
      for (var c = 0; c < size; c++) {
        pts.push({
          r: r, c: c,
          lat: round6(centerLat + (half - r) * dLat),
          lng: round6(centerLng + (c - half) * dLng),
          rank: null, ids: null
        });
      }
    }
    return pts;
  }

  function gridBounds(points) {
    var s = 90, n = -90, w = 180, e = -180;
    points.forEach(function (p) {
      if (p.lat < s) s = p.lat; if (p.lat > n) n = p.lat;
      if (p.lng < w) w = p.lng; if (p.lng > e) e = p.lng;
    });
    return { south: s, north: n, west: w, east: e };
  }

  function haversineKm(lat1, lng1, lat2, lng2) {
    var R = 6371.0088, toRad = Math.PI / 180;
    var dLat = (lat2 - lat1) * toRad, dLng = (lng2 - lng1) * toRad;
    var a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
      Math.cos(lat1 * toRad) * Math.cos(lat2 * toRad) * Math.sin(dLng / 2) * Math.sin(dLng / 2);
    return 2 * R * Math.asin(Math.min(1, Math.sqrt(a)));
  }

  // 8-wind compass sector of point B as seen from A: 0=N, 1=NE, … 7=NW; -1 when identical.
  function compassSector(lat1, lng1, lat2, lng2) {
    var dy = (lat2 - lat1) * KM_PER_DEG_LAT;
    var dx = (lng2 - lng1) * kmPerDegLng(lat1);
    if (Math.abs(dx) < 1e-6 && Math.abs(dy) < 1e-6) return -1;
    var deg = (Math.atan2(dx, dy) * 180 / Math.PI + 360) % 360;
    return Math.round(deg / 45) % 8;
  }

  // Search radius around each grid point when the user leaves it on "automatic":
  // each point covers roughly its own cell, so neighbouring points stay distinct.
  function autoRadiusM(spacingKm) {
    return clamp(Math.round(spacingKm * 1000), 500, 10000);
  }

  // ── Ranks ───────────────────────────────────────────────────────────────────
  // A point's rank is: null (not scanned yet), 0 (scanned, business not in the
  // results) or the 1-based position. "Effective" rank counts a miss as depth+1.
  function effectiveRank(rank, depth) { return rank > 0 ? rank : depth + 1; }

  // 1 = top three, 2 = 4–10, 3 = 11–20, 4 = 21–60, 5 = beyond 60.
  function rankClass(rank, depth) {
    var eff = effectiveRank(rank, depth);
    if (eff <= 3) return 1;
    if (eff <= 10) return 2;
    if (eff <= 20) return 3;
    if (eff <= 60) return 4;
    return 5;
  }

  function rankLabel(rank, depth) { return rank > 0 ? String(rank) : depth + '+'; }

  // Rank of dictionary entry `idx` at every point (null where the point has no data).
  function ranksFor(scan, idx) {
    return scan.points.map(function (p) {
      if (!p.ids) return null;
      var pos = p.ids.indexOf(idx);
      return pos >= 0 ? pos + 1 : 0;
    });
  }

  function targetRanks(scan) {
    return scan.points.map(function (p) { return p.rank === undefined ? null : p.rank; });
  }

  function statsFromRanks(ranks, depth) {
    var n = 0, found = 0, sumAll = 0, sumFound = 0, top3 = 0, top10 = 0, top20 = 0;
    var classes = [0, 0, 0, 0, 0], best = null, worst = null;
    ranks.forEach(function (rk) {
      if (rk === null || rk === undefined) return;
      n++;
      var eff = effectiveRank(rk, depth);
      sumAll += eff;
      if (rk > 0) {
        found++; sumFound += rk;
        if (rk <= 3) top3++;
        if (rk <= 10) top10++;
        if (rk <= 20) top20++;
      }
      classes[rankClass(rk, depth) - 1]++;
      if (best === null || eff < best) best = eff;
      if (worst === null || eff > worst) worst = eff;
    });
    return {
      n: n, total: ranks.length, found: found,
      avg: n ? sumAll / n : null,
      avgFound: found ? sumFound / found : null,
      top3: top3, top10: top10, top20: top20,
      classes: classes, best: best, worst: worst
    };
  }

  function scanStats(scan) { return statsFromRanks(targetRanks(scan), scan.depth || 20); }

  // ── Competitors ─────────────────────────────────────────────────────────────
  // Everyone that appears in the first 20 results of any point, strongest first.
  function competitors(scan) {
    var by = new Map();
    var pointsWithData = 0;
    scan.points.forEach(function (p) {
      if (!p.ids) return;
      pointsWithData++;
      var lim = Math.min(p.ids.length, LIST_DEPTH);
      for (var i = 0; i < lim; i++) {
        var idx = p.ids[i];
        var row = by.get(idx);
        if (!row) { row = { idx: idx, appearances: 0, sum: 0, top3: 0, best: 99 }; by.set(idx, row); }
        row.appearances++; row.sum += i + 1;
        if (i < 3) row.top3++;
        if (i + 1 < row.best) row.best = i + 1;
      }
    });
    var rows = Array.from(by.values()).map(function (r) {
      return {
        idx: r.idx,
        placeId: scan.dict[r.idx],
        appearances: r.appearances,
        appearancePct: pointsWithData ? r.appearances / pointsWithData : 0,
        avgRank: r.sum / r.appearances,
        top3: r.top3,
        top3Pct: pointsWithData ? r.top3 / pointsWithData : 0,
        best: r.best,
        isTarget: r.idx === scan.targetIdx
      };
    });
    rows.sort(function (a, b) {
      return b.top3 - a.top3 || b.appearances - a.appearances || a.avgRank - b.avgRank || a.idx - b.idx;
    });
    return { rows: rows, points: pointsWithData };
  }

  // Which point to query next so one "rich" request names as many still-unnamed
  // places as possible. Returns { index, count } or null when nothing is left.
  function nextNamingPoint(scan, unresolved, tried) {
    var best = -1, bestN = 0;
    scan.points.forEach(function (p, i) {
      if (!p.ids || tried.has(i)) return;
      var n = 0, lim = Math.min(p.ids.length, LIST_DEPTH);
      for (var k = 0; k < lim; k++) if (unresolved.has(scan.dict[p.ids[k]])) n++;
      if (n > bestN) { bestN = n; best = i; }
    });
    return best < 0 ? null : { index: best, count: bestN };
  }

  function listedPlaceIds(scan) {
    var out = new Set();
    scan.points.forEach(function (p) {
      if (!p.ids) return;
      var lim = Math.min(p.ids.length, LIST_DEPTH);
      for (var k = 0; k < lim; k++) out.add(scan.dict[p.ids[k]]);
    });
    return out;
  }

  // ── Deterministic pseudo-random (demo data) ─────────────────────────────────
  function hashString(str) {
    var h = 2166136261 >>> 0;
    for (var i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619); }
    return h >>> 0;
  }
  function mulberry32(seed) {
    var a = seed >>> 0;
    return function () {
      a = (a + 0x6D2B79F5) >>> 0;
      var t = a;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }

  // Simulated scan for demo mode. Nothing here touches Google: competitors are
  // invented, and the result is fully determined by `seed`.
  //   strength 0..1 — how strong the demo business is (higher = better ranks).
  function demoResults(opts) {
    var rnd = mulberry32(hashString(String(opts.seed)));
    var size = opts.size, spacingKm = opts.spacingKm, depth = opts.depth || 20;
    var extentKm = Math.max(1, spacingKm * (size - 1));
    var K = 34;
    var prefix = opts.prefix || 'demo:'; // ids are namespaced per demo business
    var TARGET = prefix + 'target';
    var dict = [TARGET];
    var places = [{ id: TARGET, lat: opts.lat, lng: opts.lng, s: clamp(opts.strength === undefined ? 0.6 : opts.strength, 0, 1) }];
    // The competitor field is seeded from the area only, so repeat scans of the
    // same place keep the same rivals and differ only by the business strength.
    var fieldRnd = mulberry32(hashString('field:' + round6(opts.lat) + ',' + round6(opts.lng)));
    for (var i = 1; i <= K; i++) {
      var ang = fieldRnd() * Math.PI * 2;
      var dist = Math.sqrt(fieldRnd()) * extentKm * 0.85;
      places.push({
        id: prefix + 'c' + i,
        lat: opts.lat + (Math.cos(ang) * dist) / KM_PER_DEG_LAT,
        lng: opts.lng + (Math.sin(ang) * dist) / kmPerDegLng(opts.lat),
        s: 0.25 + fieldRnd() * 0.7
      });
      dict.push(prefix + 'c' + i);
    }
    var decay = 9 / extentKm;
    var points = generateGrid(opts.lat, opts.lng, size, spacingKm);
    points.forEach(function (p) {
      var scored = places.map(function (pl, idx) {
        var d = haversineKm(p.lat, p.lng, pl.lat, pl.lng);
        return { idx: idx, score: pl.s * 10 - d * decay + (rnd() - 0.5) * 1.1 };
      });
      scored.sort(function (a, b) { return b.score - a.score; });
      var ids = scored.slice(0, depth).map(function (s) { return s.idx; });
      p.ids = ids;
      var pos = ids.indexOf(0);
      p.rank = pos >= 0 ? pos + 1 : 0;
    });
    var meta = places.map(function (pl, idx) {
      var r2 = mulberry32(hashString('meta:' + idx + ':' + round6(opts.lat) + ',' + round6(opts.lng)));
      return {
        id: pl.id, n: idx, lat: round6(pl.lat), lng: round6(pl.lng),
        rating: Math.round((3.6 + r2() * 1.4) * 10) / 10,
        reviews: Math.round(6 + Math.pow(r2(), 2) * 420)
      };
    });
    return { dict: dict, points: points, places: meta, targetIdx: 0 };
  }

  // ── Share links ─────────────────────────────────────────────────────────────
  function b64urlEncode(bytes) {
    var bin = '';
    for (var i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
    var b64 = typeof btoa === 'function' ? btoa(bin) : Buffer.from(bin, 'binary').toString('base64');
    return b64.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  }
  function b64urlDecode(str) {
    var b64 = str.replace(/-/g, '+').replace(/_/g, '/');
    while (b64.length % 4) b64 += '=';
    var bin = typeof atob === 'function' ? atob(b64) : Buffer.from(b64, 'base64').toString('binary');
    var out = new Uint8Array(bin.length);
    for (var i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  }
  function pipeThrough(bytes, stream) {
    var writer = stream.writable.getWriter();
    var ignore = function () {}; // a broken stream is reported through the readable side below
    writer.write(bytes).catch(ignore);
    writer.close().catch(ignore);
    return new Response(stream.readable).arrayBuffer().then(function (buf) { return new Uint8Array(buf); });
  }

  // Compact, self-contained report (ranks + headline competitors) for a share link.
  function buildReport(scan, business, placeNames, lang) {
    var comp = competitors(scan).rows.slice(0, 10).map(function (r) {
      var info = placeNames[r.placeId] || {};
      return [info.name || '', Math.round(r.avgRank * 10) / 10, Math.round(r.appearancePct * 100),
        Math.round(r.top3Pct * 100), r.isTarget ? 1 : 0];
    });
    return {
      v: 1,
      b: business.name,
      k: scan.keyword,
      t: scan.completedAt || scan.createdAt,
      g: scan.gridSize,
      s: scan.spacingKm,
      c: [round6(scan.center.lat), round6(scan.center.lng)],
      cl: scan.center.label || '',
      d: scan.depth || 20,
      r: scan.points.map(function (p) { return p.rank === null || p.rank === undefined ? -1 : p.rank; }),
      m: comp,
      l: lang || 'he',
      x: scan.demo ? 1 : 0
    };
  }

  function encodeReport(report) {
    var json = JSON.stringify(report);
    var bytes = new TextEncoder().encode(json);
    if (typeof CompressionStream === 'function') {
      return pipeThrough(bytes, new CompressionStream('deflate-raw')).then(function (z) {
        return 'z' + b64urlEncode(z);
      }).catch(function () { return 'j' + b64urlEncode(bytes); });
    }
    return Promise.resolve('j' + b64urlEncode(bytes));
  }

  function decodeReport(str) {
    var kind = str.charAt(0), body = str.slice(1);
    var bytes;
    try { bytes = b64urlDecode(body); } catch (e) { return Promise.reject(new Error('bad_link')); }
    var p = kind === 'z'
      ? pipeThrough(bytes, new DecompressionStream('deflate-raw'))
      : Promise.resolve(bytes);
    return p.then(function (raw) {
      return sanitizeReport(JSON.parse(new TextDecoder().decode(raw)));
    }).catch(function () { throw new Error('bad_link'); });
  }

  // A report arrives through a link anyone can craft, so every field is checked
  // and coerced before the page uses it.
  function sanitizeReport(obj) {
    function str(v, max) { return typeof v === 'string' ? v.slice(0, max) : ''; }
    function num(v, lo, hi) { var n = Number(v); if (!isFinite(n) || n < lo || n > hi) throw new Error('bad_link'); return n; }
    if (!obj || obj.v !== 1 || !Array.isArray(obj.r) || !Array.isArray(obj.c) || obj.c.length !== 2) throw new Error('bad_link');
    var g = num(obj.g, 1, 25);
    if (g !== Math.floor(g) || obj.r.length !== g * g) throw new Error('bad_link');
    var depth = Number(obj.d) === 60 ? 60 : 20;
    var time = str(obj.t, 40);
    return {
      v: 1,
      b: str(obj.b, 200),
      k: str(obj.k, 200),
      t: isNaN(new Date(time).getTime()) ? '' : time,
      g: g,
      s: num(obj.s, 0.05, 100),
      c: [num(obj.c[0], -90, 90), num(obj.c[1], -180, 180)],
      cl: str(obj.cl, 200),
      d: depth,
      r: obj.r.map(function (v) { var n = Math.round(Number(v)); return isFinite(n) && n >= -1 && n <= depth ? n : -1; }),
      m: (Array.isArray(obj.m) ? obj.m : []).slice(0, 10).filter(Array.isArray).map(function (row) {
        return [str(row[0], 200), clamp(Number(row[1]) || 0, 0, 99), clamp(Math.round(Number(row[2]) || 0), 0, 100),
          clamp(Math.round(Number(row[3]) || 0), 0, 100), row[4] ? 1 : 0];
      }),
      l: obj.l === 'en' ? 'en' : 'he',
      x: obj.x ? 1 : 0
    };
  }

  // Rebuild a read-only scan object from a decoded report.
  function scanFromReport(rep) {
    var pts = generateGrid(rep.c[0], rep.c[1], rep.g, rep.s);
    pts.forEach(function (p, i) { var v = rep.r[i]; p.rank = v < 0 ? null : v; });
    return {
      id: 'report', keyword: String(rep.k || ''), gridSize: rep.g, spacingKm: rep.s,
      center: { lat: rep.c[0], lng: rep.c[1], label: String(rep.cl || '') },
      depth: rep.d || 20, points: pts, dict: [], targetIdx: -1,
      status: 'done', completedAt: rep.t, createdAt: rep.t, demo: !!rep.x
    };
  }

  // ── Misc ────────────────────────────────────────────────────────────────────
  function uid() {
    if (typeof crypto !== 'undefined' && crypto.randomUUID) return crypto.randomUUID();
    return 'id-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 10);
  }

  // Google's monthly free allowances roll over on Pacific time.
  function usageMonth(date) {
    var d = date || new Date();
    try {
      var parts = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Los_Angeles', year: 'numeric', month: '2-digit' }).formatToParts(d);
      var y = parts.filter(function (p) { return p.type === 'year'; })[0].value;
      var m = parts.filter(function (p) { return p.type === 'month'; })[0].value;
      return y + '-' + m;
    } catch (e) {
      return d.getUTCFullYear() + '-' + String(d.getUTCMonth() + 1).padStart(2, '0');
    }
  }

  // Google counts daily quotas per Pacific-time day. This is that day, as 'YYYY-MM-DD'.
  function usageDay(date) {
    var d = date || new Date();
    try {
      var parts = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Los_Angeles', year: 'numeric', month: '2-digit', day: '2-digit' }).formatToParts(d);
      var get = function (type) { return parts.filter(function (p) { return p.type === type; })[0].value; };
      return get('year') + '-' + get('month') + '-' + get('day');
    } catch (e) {
      return new Date(d.getTime() - 8 * 3600000).toISOString().slice(0, 10);
    }
  }

  // When Google's daily quotas next start over: midnight Pacific time. (On the two
  // days a year the clocks change there, this is an hour off.)
  function nextQuotaReset(date) {
    var d = date || new Date();
    var since;
    try {
      var parts = new Intl.DateTimeFormat('en-GB', { timeZone: 'America/Los_Angeles', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' }).formatToParts(d);
      var num = function (type) { return parseInt(parts.filter(function (p) { return p.type === type; })[0].value, 10) || 0; };
      since = ((num('hour') % 24) * 3600 + num('minute') * 60 + num('second')) * 1000 + d.getMilliseconds();
    } catch (e) {
      var pst = new Date(d.getTime() - 8 * 3600000);
      since = pst.getUTCHours() * 3600000 + pst.getUTCMinutes() * 60000 + pst.getUTCSeconds() * 1000 + pst.getUTCMilliseconds();
    }
    return new Date(d.getTime() + 86400000 - since);
  }

  // Which of its quotas Google says ran out, from the wording of its refusal:
  // 'day', 'minute', or '' when it does not say.
  function quotaScope(message) {
    var s = String(message || '');
    if (/per day/i.test(s)) return 'day';
    if (/per minute/i.test(s)) return 'minute';
    return '';
  }

  function normKeyword(k) { return String(k || '').trim().replace(/\s+/g, ' ').toLowerCase(); }

  // "ChIJ…" style place ids, or a Maps link that carries one. Returns '' if none.
  function extractPlaceId(text) {
    var s = String(text || '').trim();
    var m = s.match(/place_id[:=]([A-Za-z0-9_-]{20,})/);
    if (m) return m[1];
    if (/^[A-Za-z0-9_-]{20,}$/.test(s) && /^(ChI|GhI|Ei|Ek|E[a-z])/.test(s)) return s;
    return '';
  }

  function latLng(a, b) {
    var lat = parseFloat(a), lng = parseFloat(b);
    if (!(lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180)) return null;
    return { lat: lat, lng: lng };
  }

  // A point written in degrees, minutes and seconds, the way Google Maps shows one:
  //   31°42'04.2"N 34°58'16.5"E   (also 31°42.07'N…, 31.7011°N…, or with N and E in front)
  // The text has to be the two coordinates and nothing else.
  var DMS_NUM = '(\\d{1,3}(?:\\.\\d+)?)\\s*°\\s*(?:(\\d{1,2}(?:\\.\\d+)?)\\s*[\'′’]\\s*)?(?:(\\d{1,2}(?:\\.\\d+)?)\\s*(?:"|″|”|\'\')\\s*)?';
  var DMS_AFTER = new RegExp(DMS_NUM + '([NSEW])', 'gi');           // 31°42'04.2"N
  var DMS_BEFORE = new RegExp('([NSEW])\\s*' + DMS_NUM, 'gi');     // N 31°42'04.2"
  function parseDms(text) {
    var s = String(text || '').trim();
    if (s.indexOf('°') < 0 || s.length > 80) return null;
    var lat = null, lng = null, bad = false;
    function take(letter, deg, min, sec) {
      var m = min ? parseFloat(min) : 0, sc = sec ? parseFloat(sec) : 0;
      if (m >= 60 || sc >= 60) { bad = true; return ''; }
      var v = Math.round((parseFloat(deg) + m / 60 + sc / 3600) * 1e7) / 1e7;
      letter = letter.toUpperCase();
      if (letter === 'S' || letter === 'W') v = -v;
      if (letter === 'N' || letter === 'S') { if (lat !== null) bad = true; lat = v; }
      else { if (lng !== null) bad = true; lng = v; }
      return '';
    }
    var rest = /^[NSEW]/i.test(s)
      ? s.replace(DMS_BEFORE, function (all, letter, deg, min, sec) { return take(letter, deg, min, sec); })
      : s.replace(DMS_AFTER, function (all, deg, min, sec, letter) { return take(letter, deg, min, sec); });
    if (bad || lat === null || lng === null || /[^\s,;]/.test(rest)) return null;
    return latLng(lat, lng);
  }

  // Coordinates in a text: a Maps link's own point for the business (!3d…!4d…),
  // else the middle of the link's map view (@lat,lng), else coordinates typed or
  // pasted by hand: "lat,lng", or degrees-minutes-seconds as Google Maps shows them.
  function extractLatLng(text) {
    var s = String(text || '').trim();
    var m = s.match(/!3d(-?\d{1,2}(?:\.\d+)?)!4d(-?\d{1,3}(?:\.\d+)?)/) ||
      s.match(/@(-?\d{1,2}\.\d+),(-?\d{1,3}\.\d+)/) ||
      s.match(/^(-?\d{1,2}(?:\.\d+)?)\s*[,;\s]\s*(-?\d{1,3}(?:\.\d+)?)$/);
    return m ? latLng(m[1], m[2]) : parseDms(s);
  }

  // Business name inside a full Maps link (…/maps/place/<name>/…).
  function extractPlaceName(text) {
    var m = String(text || '').match(/\/maps\/place\/([^/@?]+)/);
    if (!m) return '';
    try { return decodeURIComponent(m[1].replace(/\+/g, ' ')).trim(); } catch (e) { return ''; }
  }

  // Google's numeric id for a business ("cid"), as a decimal string. A Maps link
  // carries it in hex (…!1s0x…:0x<cid>…); the Places API puts the same number in
  // the place's own link (…?cid=<cid>). It is larger than a JavaScript number holds.
  function hexToDecimal(hex) {
    var digits = [0]; // little-endian decimal digits
    for (var i = 0; i < hex.length; i++) {
      var carry = parseInt(hex.charAt(i), 16);
      for (var j = 0; j < digits.length; j++) {
        var v = digits[j] * 16 + carry;
        digits[j] = v % 10; carry = Math.floor(v / 10);
      }
      while (carry) { digits.push(carry % 10); carry = Math.floor(carry / 10); }
    }
    return digits.reverse().join('');
  }
  function extractCid(text) {
    var s = String(text || '');
    var m = s.match(/!1s0x[0-9a-f]{1,16}:0x([0-9a-f]{1,16})(?![0-9a-f])/i);
    if (m) return hexToDecimal(m[1]);
    m = s.match(/[?&](?:cid|ludocid)=(\d{1,20})(?!\d)/);
    return m ? m[1].replace(/^0+(?=\d)/, '') : '';
  }

  // Rough width, in km, of what a Maps view at this zoom shows of a business.
  function spanKmAt(zoom, lat) {
    var metresPerPixel = 156543.03392 * Math.cos(lat * Math.PI / 180) / Math.pow(2, zoom);
    return Math.round(560 * metresPerPixel / 100) / 10;
  }

  // Everything the app can use from a full Google Maps link to one business:
  //   …/maps/place/<name>/@<lat>,<lng>,<zoom>z/data=…!1s0x…:0x<cid>…!3d<lat>!4d<lng>…
  // point  the business's own point, present even when its profile shows no address
  //        (for a service-area business it is the middle of the service area)
  // view   where the map was looking, used only to search near the right place
  // cid    Google's numeric id for the business
  // spanKm a rough size of the area Google framed for the business, taken from the
  //        zoom and only while the view is still centred on the business
  function parseMapsLink(text) {
    var s = String(text || '').trim();
    // With or without "https://" in front, as long as it is one unbroken address.
    var isLink = /^\S+$/.test(s) && (/^https?:\/\//i.test(s) || /^(www\.|maps\.)?google\.[a-z.]{2,6}\//i.test(s));
    var out = { isLink: isLink, name: '', point: null, view: null, cid: '', spanKm: null };
    if (!isLink) return out;
    out.name = extractPlaceName(s);
    out.cid = extractCid(s);
    var p = s.match(/!3d(-?\d{1,2}(?:\.\d+)?)!4d(-?\d{1,3}(?:\.\d+)?)/);
    if (p) out.point = latLng(p[1], p[2]);
    var v = s.match(/@(-?\d{1,2}\.\d+),(-?\d{1,3}\.\d+)(?:,(\d{1,2}(?:\.\d+)?)z)?/);
    if (v) {
      out.view = latLng(v[1], v[2]);
      var zoom = v[3] ? parseFloat(v[3]) : NaN;
      if (out.view && out.point && zoom >= 3 && zoom <= 21 &&
          Math.abs(out.view.lat - out.point.lat) < 5e-4 && Math.abs(out.view.lng - out.point.lng) < 5e-4) {
        out.spanKm = spanKmAt(zoom, out.point.lat);
      }
    }
    return out;
  }

  // The cid inside the link the Places API returns for a place.
  function cidOfUri(uri) {
    var m = String(uri || '').match(/[?&]cid=(\d{1,20})(?!\d)/);
    return m ? m[1].replace(/^0+(?=\d)/, '') : '';
  }

  // Which of the two built-in markets a point falls in: 'IL', 'US' or '' (neither).
  function marketForPoint(lat, lng) {
    if (lat >= 29.3 && lat <= 33.5 && lng >= 34.2 && lng <= 35.95) return 'IL';
    if (lat >= 24.3 && lat <= 49.5 && lng >= -125 && lng <= -66.5) return 'US';   // contiguous states
    if (lat >= 51 && lat <= 71.6 && lng >= -170 && lng <= -129.9) return 'US';    // Alaska
    if (lat >= 18.8 && lat <= 22.4 && lng >= -160.5 && lng <= -154.7) return 'US'; // Hawaii
    return '';
  }

  // Google's API gives a business that shows no address no point on the map, but it
  // does give a rectangle ("viewport": low = south-west corner, high = north-east):
  // the bounds of the business's service area. Its middle is the point Google Maps
  // itself shows for such a business. Returns the middle and the longer side in km.
  function areaOfViewport(vp) {
    var lo = vp && vp.low, hi = vp && vp.high;
    if (!lo || !hi) return null;
    var s = lo.latitude, w = lo.longitude, n = hi.latitude, e = hi.longitude;
    if (!isNum(s) || !isNum(w) || !isNum(n) || !isNum(e)) return null;
    if (n < s || s < -90 || n > 90 || Math.abs(w) > 180 || Math.abs(e) > 180) return null;
    if (e < w) e += 360;                        // the rectangle crosses the 180° meridian
    var lat = (s + n) / 2, lng = (w + e) / 2;
    if (lng > 180) lng -= 360;
    var spanKm = Math.max((n - s) * KM_PER_DEG_LAT, (e - w) * kmPerDegLng(lat));
    if (!(spanKm > 0)) return null;
    return { lat: round6(lat), lng: round6(lng), spanKm: Math.round(spanKm * 10) / 10 };
  }
  // A service area wider than this (a whole country, a large state) has no middle worth
  // scanning around. The middle of Israel's, 426 km long, is in the hills south of
  // Hebron; the middle of the United States' is in the Pacific Ocean. A metropolitan
  // area or a region (Denver's is 128 km, central Israel's 180 km) stays below it.
  var WIDE_AREA_KM = 250;
  function usableArea(area) { return !!area && isNum(area.lat) && isNum(area.lng) && area.spanKm > 0 && area.spanKm <= WIDE_AREA_KM; }
  // An area as kept with a business or a place, or null when it is not one.
  function cleanArea(a) {
    return a && typeof a === 'object' && isNum(a.lat) && isNum(a.lng) && isNum(a.spanKm) && Math.abs(a.lat) <= 90 && Math.abs(a.lng) <= 180 && a.spanKm > 0
      ? { lat: a.lat, lng: a.lng, spanKm: a.spanKm } : null;
  }

  // First-scan spacing for a business whose area is wide (a service area, usually):
  // the widest spacing on offer whose grid still fits inside the area. Returns null
  // when the ordinary default (1 km) already suits.
  function suggestSpacingKm(spanKm, gridSize, options) {
    if (!(spanKm > 0) || !(gridSize > 1)) return null;
    var fit = spanKm / (gridSize - 1);
    var best = null;
    (options || []).forEach(function (o) { if (o > 1 && o <= fit && (best === null || o > best)) best = o; });
    return best;
  }

  // Do two scans cover the same ground, the same way? Same centre (to within about ten
  // metres), grid size, spacing, search radius and depth. Only then can the average rank
  // of one be set against the other's: 4 around one town and 12 around another is not
  // an improvement of 8.
  function sameGrid(a, b) {
    if (!a || !b || !a.center || !b.center) return false;
    return a.gridSize === b.gridSize && a.spacingKm === b.spacingKm &&
      (a.depth || 20) === (b.depth || 20) && (a.radiusM || 0) === (b.radiusM || 0) &&
      Math.abs(a.center.lat - b.center.lat) < 1e-4 && Math.abs(a.center.lng - b.center.lng) < 1e-4;
  }

  // The version written in assets/js/version.js (by tools/stamp_version.py), read out
  // of that file's text: the copy on the server is fetched as text, never run.
  function parseVersion(text) {
    var m = String(text || '').match(/\bVERSION\s*=\s*'([0-9a-z][0-9a-z._-]{0,39})'/i);
    return m ? m[1] : '';
  }

  // ── Checking records that come from a backup file ───────────────────────────
  function isId(v) { return typeof v === 'string' && v.length > 0 && v.length <= 300; }
  function optNum(v) { return v === undefined || v === null || isNum(v); }

  function validBusiness(b) {
    if (!b || typeof b !== 'object' || !isId(b.id) || typeof b.name !== 'string') return false;
    if (!optNum(b.lat) || !optNum(b.lng)) return false;
    if (b.area !== undefined && b.area !== null && !cleanArea(b.area)) return false;
    if (b.keywords !== undefined && !(Array.isArray(b.keywords) && b.keywords.every(function (k) { return typeof k === 'string'; }))) return false;
    if (b.centers !== undefined && !(Array.isArray(b.centers) && b.centers.every(function (c) {
      return c && isNum(c.lat) && isNum(c.lng) && typeof c.label === 'string';
    }))) return false;
    return true;
  }

  function validScan(s) {
    if (!s || typeof s !== 'object' || !isId(s.id) || !isId(s.businessId) || typeof s.keyword !== 'string') return false;
    if (!Number.isInteger(s.gridSize) || s.gridSize < 1 || s.gridSize > 25) return false;
    if (!isNum(s.spacingKm) || s.spacingKm <= 0 || s.spacingKm > 100) return false;
    if (!s.center || !isNum(s.center.lat) || !isNum(s.center.lng)) return false;
    if (!Array.isArray(s.dict) || !s.dict.every(function (x) { return typeof x === 'string'; })) return false;
    if (!Array.isArray(s.points) || s.points.length !== s.gridSize * s.gridSize) return false;
    var n = s.dict.length;
    return s.points.every(function (p) {
      if (!p || !isNum(p.lat) || !isNum(p.lng) || !Number.isInteger(p.r) || !Number.isInteger(p.c)) return false;
      if (!(p.rank === null || p.rank === undefined || (Number.isInteger(p.rank) && p.rank >= 0 && p.rank <= 60))) return false;
      if (!(p.ids === null || p.ids === undefined || (Array.isArray(p.ids) && p.ids.every(function (i) { return Number.isInteger(i) && i >= 0 && i < n; })))) return false;
      return true;
    });
  }

  // Keep only the fields the app uses, with the types it expects. Links must be https.
  function cleanPlace(p) {
    if (!p || typeof p !== 'object' || !isId(p.id)) return null;
    function str(v, max) { return typeof v === 'string' ? v.slice(0, max) : ''; }
    var uri = str(p.uri, 500);
    return {
      id: p.id, name: str(p.name, 300), address: str(p.address, 400), fullAddress: str(p.fullAddress, 400),
      lat: isNum(p.lat) ? p.lat : null, lng: isNum(p.lng) ? p.lng : null,
      uri: /^https:\/\//.test(uri) ? uri : '', type: str(p.type, 120), sab: !!p.sab, area: cleanArea(p.area),
      rating: isNum(p.rating) ? p.rating : null, reviews: isNum(p.reviews) ? p.reviews : null,
      lang: str(p.lang, 12), demo: !!p.demo, fetchedAt: isNum(p.fetchedAt) ? p.fetchedAt : 0
    };
  }

  return {
    LIST_DEPTH: LIST_DEPTH,
    validBusiness: validBusiness, validScan: validScan, cleanPlace: cleanPlace,
    generateGrid: generateGrid, gridBounds: gridBounds, haversineKm: haversineKm,
    compassSector: compassSector, autoRadiusM: autoRadiusM,
    effectiveRank: effectiveRank, rankClass: rankClass, rankLabel: rankLabel,
    ranksFor: ranksFor, targetRanks: targetRanks, statsFromRanks: statsFromRanks, scanStats: scanStats,
    competitors: competitors, nextNamingPoint: nextNamingPoint, listedPlaceIds: listedPlaceIds,
    hashString: hashString, mulberry32: mulberry32, demoResults: demoResults,
    buildReport: buildReport, encodeReport: encodeReport, decodeReport: decodeReport, scanFromReport: scanFromReport, sanitizeReport: sanitizeReport,
    uid: uid, usageMonth: usageMonth, normKeyword: normKeyword,
    extractPlaceId: extractPlaceId, extractLatLng: extractLatLng, extractPlaceName: extractPlaceName,
    extractCid: extractCid, cidOfUri: cidOfUri, parseMapsLink: parseMapsLink,
    marketForPoint: marketForPoint, suggestSpacingKm: suggestSpacingKm,
    areaOfViewport: areaOfViewport, usableArea: usableArea, cleanArea: cleanArea, WIDE_AREA_KM: WIDE_AREA_KM,
    parseVersion: parseVersion, sameGrid: sameGrid,
    usageDay: usageDay, nextQuotaReset: nextQuotaReset, quotaScope: quotaScope,
    clamp: clamp, round6: round6
  };
});
