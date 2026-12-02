/*
 * BUZZ Rank Tracker — scan runner.
 * Runs one scan at a time (others wait in a queue), a few grid points in
 * parallel, and saves progress as it goes so an interrupted scan can resume.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var core = BRT.core, store = BRT.store, places = BRT.places, i18n = BRT.i18n;

  var CONCURRENCY = 4;
  var MAX_NAME_CALLS = 12;     // billed "names" requests per scan, at most
  var SAVE_EVERY_MS = 1200;
  var DEMO_STEP_MS = 28;

  var listeners = [];
  var queue = [];
  var current = null;          // { scan, abort }
  // The runner is taken although no scan is "current": the next scan is being
  // loaded, or the end of the last one is still being handled. Without this, two
  // scans queued in the same moment both found the runner free and ran together.
  var hold = false;
  var loadingId = null;        // the scan being loaded while "hold" is set
  var ratingsUnavailable = false; // set when the key refuses the ratings tier (e.g. a demo key)

  function on(fn) { listeners.push(fn); return function () { listeners = listeners.filter(function (f) { return f !== fn; }); }; }
  function emit(type, scan, extra) {
    var evt = { type: type, scan: scan };
    if (extra) Object.keys(extra).forEach(function (k) { evt[k] = extra[k]; });
    listeners.slice().forEach(function (fn) { try { fn(evt); } catch (e) { console.error(e); } });
  }

  function pendingCount(scan) { return scan.points.filter(function (p) { return p.rank === null || p.rank === undefined; }).length; }
  function doneCount(scan) { return scan.points.length - pendingCount(scan); }

  function summarise(scan) {
    var s = core.scanStats(scan);
    scan.summary = { avg: s.avg, top3: s.top3, found: s.found, n: s.n, total: s.total };
  }

  // Points nearest the centre first: the map fills outward, and if the key's
  // allowance runs out the most important area is already covered.
  function centreOutOrder(scan) {
    var idx = [];
    scan.points.forEach(function (p, i) { if (p.rank === null || p.rank === undefined) idx.push(i); });
    var c = scan.center;
    idx.sort(function (a, b) {
      var pa = scan.points[a], pb = scan.points[b];
      return core.haversineKm(c.lat, c.lng, pa.lat, pa.lng) - core.haversineKm(c.lat, c.lng, pb.lat, pb.lng) || a - b;
    });
    return idx;
  }

  function query(scan, p) {
    return { query: scan.keyword, lat: p.lat, lng: p.lng, radius: scan.radiusM, lang: scan.lang, region: scan.region };
  }

  // Ranked ids at one point, following result pages only as far as needed.
  function fetchIds(scan, p, signal) {
    var pages = Math.max(1, Math.ceil(scan.depth / 20));
    var all = [];
    function page(n, token) {
      var q = query(scan, p);
      if (token) q.pageToken = token;
      return places.searchIds(q, { signal: signal }).then(function (res) {
        res.ids.forEach(function (id) { if (all.indexOf(id) < 0) all.push(id); });
        var found = all.indexOf(scan.targetPlaceId) >= 0;
        if (!res.next || found || n + 1 >= pages) return all.slice(0, scan.depth);
        return page(n + 1, res.next);
      });
    }
    return page(0, null);
  }

  function runPoints(scan, signal) {
    var dictIndex = new Map();
    scan.dict.forEach(function (id, i) { dictIndex.set(id, i); });
    function intern(id) {
      var i = dictIndex.get(id);
      if (i === undefined) { i = scan.dict.length; scan.dict.push(id); dictIndex.set(id, i); }
      return i;
    }
    scan.targetIdx = intern(scan.targetPlaceId);

    var order = centreOutOrder(scan);
    var fatal = null, failsInARow = 0, lastSave = Date.now();

    function maybeSave() {
      if (Date.now() - lastSave < SAVE_EVERY_MS) return;
      lastSave = Date.now();
      store.put('scans', scan).catch(function () {});
    }

    function worker() {
      if (!order.length || signal.aborted || fatal) return Promise.resolve();
      var i = order.shift(), p = scan.points[i];
      return fetchIds(scan, p, signal).then(function (ids) {
        p.ids = ids.map(intern);
        var pos = ids.indexOf(scan.targetPlaceId);
        p.rank = pos >= 0 ? pos + 1 : 0;
        delete p.err;
        failsInARow = 0;
        emit('point', scan, { index: i });
        maybeSave();
      }, function (e) {
        if (e && e.name === 'AbortError') return;
        if (e && e.fatal) { fatal = e; return; }
        p.err = (e && e.kind) || 'error';
        failsInARow++;
        // Several failures in a row means the connection is gone; stop instead of grinding on.
        if (failsInARow >= 4) fatal = e;
        emit('point', scan, { index: i });
      }).then(worker);
    }

    var workers = [];
    for (var w = 0; w < CONCURRENCY; w++) workers.push(worker());
    return Promise.all(workers).then(function () { if (fatal) throw fatal; });
  }

  // Fill in competitor names with as few billed requests as possible: repeat the
  // search with a richer field mask at the points that reveal the most unknown places.
  function resolveNames(scan, signal) {
    var listed = core.listedPlaceIds(scan);
    return store.getPlaces(listed).then(function (cached) {
      var unresolved = new Set();
      listed.forEach(function (id) { if (!store.isFresh(cached[id])) unresolved.add(id); });
      unresolved.delete(scan.targetPlaceId);
      var tried = new Set(), calls = 0;

      function step() {
        if (!unresolved.size || calls >= MAX_NAME_CALLS || signal.aborted) return Promise.resolve();
        var pick = core.nextNamingPoint(scan, unresolved, tried);
        if (!pick || (calls >= 3 && pick.count < 3)) return Promise.resolve();
        var tier = places.allowedTier(!ratingsUnavailable);
        if (!tier) { scan.namesCapped = true; return Promise.resolve(); }
        tried.add(pick.index);
        return places.searchRich(query(scan, scan.points[pick.index]), tier, { signal: signal }).then(function (list) {
          calls++;
          list.forEach(function (pl) { unresolved.delete(pl.id); });
          return store.putMany('places', list).then(step);
        }, function (e) {
          if (e && e.name === 'AbortError') return;
          // Some keys (Google's demo keys) do not serve ratings: fall back to names only.
          if (tier === 'ent' && e && (e.kind === 'bad' || e.kind === 'blocked' || e.kind === 'billing')) {
            ratingsUnavailable = true; tried.delete(pick.index);
            return step();
          }
          if (e && e.kind === 'cap') scan.namesCapped = true;
          // Names are a nice-to-have: the scan itself is complete, so stop quietly.
        });
      }
      return step().then(function () { scan.unnamed = unresolved.size; });
    });
  }

  function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }

  // Compute a whole demo scan at once: returns the full result grid plus the
  // invented place records that go with it. Nothing here contacts Google.
  function demoCompute(scan, biz) {
    var prefix = 'demo:' + scan.businessId + ':';
    var res = core.demoResults({
      seed: scan.seed || scan.id, prefix: prefix,
      lat: scan.center.lat, lng: scan.center.lng,
      size: scan.gridSize, spacingKm: scan.spacingKm, depth: scan.depth,
      strength: scan.demoStrength
    });
    var now = Date.now();
    var lang = i18n.getLang();
    var names = res.places.map(function (pl) {
      return {
        id: pl.id, demo: true, fetchedAt: now, lang: lang,
        name: pl.n === 0 ? ((biz && biz.name) || i18n.t('demo.bizName')) : i18n.t('demo.competitor', { n: pl.n }),
        address: '', fullAddress: '', uri: '', type: '', sab: false,
        lat: pl.lat, lng: pl.lng, rating: pl.rating, reviews: pl.reviews
      };
    });
    return { res: res, names: names };
  }

  // Fill a demo scan completely, with no animation (used to seed the first-run examples).
  function demoFill(scan, biz) {
    var out = demoCompute(scan, biz);
    scan.dict = out.res.dict; scan.targetIdx = 0; scan.targetPlaceId = out.res.dict[0];
    scan.points.forEach(function (p, i) { p.ids = out.res.points[i].ids; p.rank = out.res.points[i].rank; });
    scan.status = 'done';
    if (!scan.completedAt) scan.completedAt = new Date().toISOString();
    summarise(scan);
    return out.names;
  }

  function runDemo(scan, signal) {
    return store.get('businesses', scan.businessId).then(function (biz) {
      var out = demoCompute(scan, biz);
      var res = out.res;
      scan.dict = res.dict; scan.targetIdx = 0; scan.targetPlaceId = res.dict[0];
      return store.putMany('places', out.names).then(function () {
        var order = centreOutOrder(scan);
        function next() {
          if (!order.length || signal.aborted) return Promise.resolve();
          var i = order.shift();
          scan.points[i].ids = res.points[i].ids;
          scan.points[i].rank = res.points[i].rank;
          emit('point', scan, { index: i });
          return sleep(DEMO_STEP_MS).then(next);
        }
        return next();
      });
    });
  }

  function run(scan, abort) {
    var signal = abort.signal;
    scan.status = 'running'; scan.note = null; scan.error = null;
    emit('start', scan);
    var work = store.put('scans', scan).then(function () {
      if (scan.demo) return runDemo(scan, signal);
      return runPoints(scan, signal).then(function () {
        if (signal.aborted || pendingCount(scan) > 0) return;
        emit('phase', scan, { phase: 'naming' });
        return resolveNames(scan, signal);
      });
    });
    return work.then(function () { return null; }, function (e) { return e; }).then(function (err) {
      var pending = pendingCount(scan);
      if (pending === 0) {
        scan.status = 'done';
        scan.completedAt = new Date().toISOString();
        delete scan.stoppedAt;
      } else {
        scan.status = 'incomplete';
        scan.stoppedAt = new Date().toISOString();
        if (signal.aborted) scan.note = 'canceled';
        else if (err && err.kind) { scan.note = err.kind; scan.error = { kind: err.kind, message: String(err.message || ''), scope: err.scope || '' }; }
        else if (err) { scan.note = 'unknown'; scan.error = { kind: 'unknown', message: String(err.message || err) }; }
        else scan.note = 'failed';
      }
      summarise(scan);
      return store.put('scans', scan).catch(function () {}).then(function () {
        // Clear "current" before announcing the end, so listeners see no scan running,
        // but keep the runner held until the queue has been dealt with (see pump).
        if (current && current.scan === scan) { current = null; hold = true; }
        emit('end', scan);
      });
    });
  }

  function pump() {
    if (current || hold || !queue.length) return;
    var id = queue.shift();
    hold = true; loadingId = id;
    store.get('scans', id).then(function (scan) {
      var taken = loadingId !== id;   // stop() cancelled it while it was loading
      loadingId = null;
      if (!scan || taken) { hold = false; pump(); return; }
      var abort = new AbortController();
      var slot = { scan: scan, abort: abort, done: null };
      current = slot; hold = false;
      slot.done = run(scan, abort).then(function () {
        // Once Google says the day's quota is gone, the scans still waiting would
        // only be refused too: park them with the same explanation, ready to resume.
        return dayQuotaGone(scan) ? parkQueue(scan.error) : null;
      }).then(function () {
        hold = false;
        pump();
        if (!current && !hold && !queue.length) emit('idle', scan);
      });
      return slot.done;
    }).catch(function (e) { console.error(e); loadingId = null; hold = false; current = null; pump(); });
  }

  function dayQuotaGone(scan) {
    var e = scan.error;
    return scan.status === 'incomplete' && scan.note === 'quota' && !!e && (e.scope || core.quotaScope(e.message)) === 'day';
  }
  function parkQueue(error) {
    var waiting = queue.slice(); queue = [];
    return Promise.all(waiting.map(function (id) {
      return store.get('scans', id).then(function (s) {
        if (!s) return;
        s.status = 'incomplete'; s.note = 'quota'; s.stoppedAt = new Date().toISOString();
        s.error = { kind: error.kind, message: error.message, scope: error.scope || '' };
        summarise(s);
        return store.put('scans', s).then(function () { emit('end', s); });
      });
    })).catch(function (e) { console.error(e); });
  }

  function enqueue(scanId) {
    if (queue.indexOf(scanId) < 0 && !(current && current.scan.id === scanId)) queue.push(scanId);
    pump();
  }

  // Stop the running scan and drop whatever is waiting behind it. Resolves once
  // the running scan has saved its final state, so callers can safely delete it.
  function stop() {
    var dropped = queue.slice(); queue = [];
    if (loadingId) { dropped.push(loadingId); loadingId = null; } // caught between the queue and the runner
    var running = current && current.done ? current.done : Promise.resolve();
    if (current) current.abort.abort();
    return Promise.all([running].concat(dropped.map(function (id) {
      return store.get('scans', id).then(function (s) {
        if (!s) return;
        s.status = 'incomplete'; s.note = 'canceled'; summarise(s);
        return store.put('scans', s).then(function () { emit('end', s); });
      });
    })));
  }

  // Scans left "running" by a closed tab become resumable.
  function recover() {
    return store.getAll('scans').then(function (scans) {
      var fix = scans.filter(function (s) { return s.status === 'running' || s.status === 'queued'; });
      fix.forEach(function (s) { s.note = s.status === 'running' ? 'interrupted' : 'canceled'; s.status = 'incomplete'; summarise(s); });
      return store.putMany('scans', fix);
    });
  }

  BRT.scanner = {
    on: on, enqueue: enqueue, stop: stop, recover: recover, demoFill: demoFill,
    current: function () { return current ? current.scan : null; },
    queued: function () { return queue.slice(); },
    isBusy: function () { return !!current || hold || queue.length > 0; },
    doneCount: doneCount, pendingCount: pendingCount, summarise: summarise
  };
})();
