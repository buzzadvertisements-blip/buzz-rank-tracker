/*
 * BUZZ Rank Tracker — storage.
 * Everything lives in the visitor's browser: businesses, scans and the cache of
 * place names in IndexedDB; settings, the Google key and the monthly usage
 * counters in localStorage. Nothing is sent to any server of ours.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var core = BRT.core;

  var DB_NAME = 'buzz-rank-tracker';
  var DB_VERSION = 1;
  var STORES = ['businesses', 'scans', 'places'];
  var PLACE_TTL_MS = 30 * 24 * 3600 * 1000; // names are refreshed after 30 days

  var db = null;
  var memory = null; // fallback when IndexedDB is unavailable (private windows, blocked storage)

  function open() {
    return new Promise(function (resolve) {
      var done = false;
      function useMemory() {
        if (done) return; done = true;
        memory = { businesses: new Map(), scans: new Map(), places: new Map() };
        resolve({ persistent: false });
      }
      try {
        if (!window.indexedDB) return useMemory();
        var req = indexedDB.open(DB_NAME, DB_VERSION);
        req.onupgradeneeded = function () {
          var d = req.result;
          STORES.forEach(function (name) {
            if (!d.objectStoreNames.contains(name)) d.createObjectStore(name, { keyPath: 'id' });
          });
        };
        req.onsuccess = function () {
          if (done) return; done = true;
          db = req.result;
          db.onversionchange = function () { db.close(); };
          resolve({ persistent: true });
        };
        req.onerror = useMemory;
        req.onblocked = useMemory;
        setTimeout(useMemory, 4000);
      } catch (e) { useMemory(); }
    });
  }

  function tx(store, mode, fn) {
    if (memory) return Promise.resolve(fn(null, memory[store]));
    return new Promise(function (resolve, reject) {
      var t = db.transaction(store, mode);
      var os = t.objectStore(store);
      var out;
      try { out = fn(os, null); } catch (e) { reject(e); return; }
      t.oncomplete = function () { resolve(out && out.__req ? out.__req.result : out); };
      t.onerror = function () { reject(t.error); };
      t.onabort = function () { reject(t.error || new Error('storage aborted')); };
    });
  }
  function wrap(req) { return { __req: req }; }

  function getAll(store) {
    return tx(store, 'readonly', function (os, mem) {
      return mem ? Array.from(mem.values()).map(clone) : wrap(os.getAll());
    });
  }
  function get(store, id) {
    return tx(store, 'readonly', function (os, mem) {
      return mem ? clone(mem.get(id)) : wrap(os.get(id));
    }).then(function (v) { return v === undefined ? null : v; });
  }
  function put(store, value) {
    return tx(store, 'readwrite', function (os, mem) {
      if (mem) { mem.set(value.id, clone(value)); return value; }
      os.put(value); return value;
    });
  }
  function putMany(store, values) {
    if (!values.length) return Promise.resolve();
    return tx(store, 'readwrite', function (os, mem) {
      values.forEach(function (v) { if (mem) mem.set(v.id, clone(v)); else os.put(v); });
    });
  }
  function remove(store, id) {
    return tx(store, 'readwrite', function (os, mem) { if (mem) mem.delete(id); else os.delete(id); });
  }
  function clear(store) {
    return tx(store, 'readwrite', function (os, mem) { if (mem) mem.clear(); else os.clear(); });
  }
  function clone(v) { return v === undefined || v === null ? v : JSON.parse(JSON.stringify(v)); }

  // ── Place names ─────────────────────────────────────────────────────────────
  function getPlaces(ids) {
    var list = Array.from(ids);
    if (!list.length) return Promise.resolve({});
    return tx('places', 'readonly', function (os, mem) {
      var out = {};
      if (mem) { list.forEach(function (id) { var v = mem.get(id); if (v) out[id] = clone(v); }); return out; }
      list.forEach(function (id) {
        var r = os.get(id);
        r.onsuccess = function () { if (r.result) out[id] = r.result; };
      });
      return out;
    });
  }
  function isFresh(place) {
    return !!(place && place.name && place.fetchedAt && Date.now() - place.fetchedAt < PLACE_TTL_MS);
  }

  // ── Settings (localStorage) ─────────────────────────────────────────────────
  var LS_SETTINGS = 'brt.settings';
  var LS_USAGE = 'brt.usage';
  var LS_SEEDED = 'brt.seeded';
  var LS_DAY = 'brt.day';

  var DEFAULTS = {
    apiKey: '',
    uiLang: 'he',
    caps: { pro: 2000, ent: 450 },
    fetchRatings: true,
    market: { lang: 'he', region: 'IL' }
  };
  // What Google gives free each month per request type (used for the usage display).
  var FREE = { pro: 5000, ent: 1000 };

  function lsGet(key, fallback) {
    try { var raw = localStorage.getItem(key); return raw ? JSON.parse(raw) : fallback; } catch (e) { return fallback; }
  }
  function lsSet(key, value) {
    try { localStorage.setItem(key, JSON.stringify(value)); return true; } catch (e) { return false; }
  }

  var settingsCache = null;
  function getSettings() {
    if (!settingsCache) {
      var s = lsGet(LS_SETTINGS, {}) || {};
      settingsCache = {
        apiKey: typeof s.apiKey === 'string' ? s.apiKey : DEFAULTS.apiKey,
        uiLang: s.uiLang === 'en' ? 'en' : 'he',
        caps: {
          pro: capValue(s.caps && s.caps.pro, DEFAULTS.caps.pro, FREE.pro),
          ent: capValue(s.caps && s.caps.ent, DEFAULTS.caps.ent, FREE.ent)
        },
        fetchRatings: s.fetchRatings === undefined ? DEFAULTS.fetchRatings : !!s.fetchRatings,
        market: {
          lang: (s.market && s.market.lang) || DEFAULTS.market.lang,
          region: (s.market && s.market.region) || DEFAULTS.market.region
        }
      };
    }
    return settingsCache;
  }
  // A cap can be lowered freely but never raised above Google's free allowance.
  function capValue(v, dflt, max) {
    var n = Number(v);
    if (!isFinite(n) || v === undefined || v === null || v === '') return dflt;
    return core.clamp(Math.round(n), 0, max);
  }
  function saveSettings(patch) {
    var s = getSettings();
    // What was measured about one key's daily quota says nothing about another key,
    // and a scan the old key could not finish may well go through with this one.
    if (patch.apiKey !== undefined && patch.apiKey !== s.apiKey) lsSet(LS_DAY, { okAt: Date.now() });
    Object.keys(patch).forEach(function (k) {
      if (k === 'caps') {
        s.caps = { pro: capValue(patch.caps.pro, s.caps.pro, FREE.pro), ent: capValue(patch.caps.ent, s.caps.ent, FREE.ent) };
      } else if (k === 'market') {
        s.market = { lang: String(patch.market.lang || 'he'), region: String(patch.market.region || 'IL') };
      } else { s[k] = patch[k]; }
    });
    lsSet(LS_SETTINGS, s);
    return s;
  }

  // ── Monthly usage counters ──────────────────────────────────────────────────
  function getUsage() {
    var month = core.usageMonth();
    var all = lsGet(LS_USAGE, {}) || {};
    var u = all[month] || {};
    return { month: month, ids: u.ids || 0, pro: u.pro || 0, ent: u.ent || 0 };
  }
  function addUsage(kind, n) {
    var month = core.usageMonth();
    var all = lsGet(LS_USAGE, {}) || {};
    var u = all[month] || { ids: 0, pro: 0, ent: 0 };
    u[kind] = (u[kind] || 0) + (n || 1);
    var next = {}; next[month] = u; // older months are dropped
    lsSet(LS_USAGE, next);
  }
  // ── Today's searches, and what the key allowed on a day it ran out ──────────
  // Google counts a key's daily quota per Pacific-time day and does not publish
  // the figure for its demo keys. "limit" is therefore measured: how many searches
  // had gone through, in this browser, when Google last said the day's quota was
  // used up. It is an estimate, and other browsers using the same key are not counted.
  // "okAt" is when the key last showed it works: a search went through, or the key
  // was replaced.
  function getDay() {
    var today = core.usageDay();
    var d = lsGet(LS_DAY, null) || {};
    var same = d.day === today;
    return {
      day: today, n: same ? (d.n || 0) : 0, usedUp: same && !!d.usedUp,
      limit: typeof d.limit === 'number' && d.limit > 0 ? d.limit : null, limitDay: d.limitDay || '',
      okAt: typeof d.okAt === 'number' ? d.okAt : 0
    };
  }
  function addSearch(n) {
    var d = getDay();
    d.n += (n || 1);
    // A search that goes through says the quota is not used up (a new day, or the
    // key was upgraded), and going past the measured figure says it was too low.
    d.usedUp = false; d.okAt = Date.now();
    if (d.limit && d.n > d.limit) { d.limit = null; d.limitDay = ''; }
    lsSet(LS_DAY, d);
  }
  // Google refused a search because the key's daily quota is used up.
  function markDayUsedUp() {
    var d = getDay();
    d.usedUp = true;
    // Refusals on the same day keep the highest count; a later day measures afresh.
    var n = d.limitDay === d.day && d.limit ? Math.max(d.limit, d.n) : d.n;
    if (n > 0) { d.limit = n; d.limitDay = d.day; }
    lsSet(LS_DAY, d);
  }

  // Is there room under the user's cap for one more request of this kind?
  function underCap(kind) {
    var cap = getSettings().caps[kind];
    return getUsage()[kind] < cap;
  }

  // ── Backup ──────────────────────────────────────────────────────────────────
  function exportAll() {
    return Promise.all([getAll('businesses'), getAll('scans'), getAll('places')]).then(function (r) {
      return { app: 'buzz-rank-tracker', version: 1, exportedAt: new Date().toISOString(), businesses: r[0], scans: r[1], places: r[2] };
    });
  }
  // A backup file is outside data: every record is checked before it is stored.
  function importAll(data) {
    if (!data || data.app !== 'buzz-rank-tracker' || !Array.isArray(data.businesses) || !Array.isArray(data.scans)) {
      return Promise.reject(new Error('bad_backup'));
    }
    var STATUSES = ['done', 'incomplete'];
    var biz = data.businesses.filter(core.validBusiness);
    var known = {};
    biz.forEach(function (b) { known[b.id] = true; });
    var scans = data.scans.filter(function (s) { return core.validScan(s) && known[s.businessId]; }).map(function (s) {
      if (STATUSES.indexOf(s.status) < 0) s.status = 'incomplete';
      s.depth = s.depth === 60 ? 60 : 20;
      return s;
    });
    var places = (Array.isArray(data.places) ? data.places : []).map(core.cleanPlace).filter(Boolean);
    return putMany('businesses', biz)
      .then(function () { return putMany('scans', scans); })
      .then(function () { return putMany('places', places); })
      .then(function () { return { businesses: biz.length, scans: scans.length }; });
  }

  BRT.store = {
    open: open, getAll: getAll, get: get, put: put, putMany: putMany, remove: remove, clear: clear,
    getPlaces: getPlaces, isFresh: isFresh,
    getSettings: getSettings, saveSettings: saveSettings, FREE: FREE,
    getUsage: getUsage, addUsage: addUsage, underCap: underCap,
    getDay: getDay, addSearch: addSearch, markDayUsedUp: markDayUsedUp,
    exportAll: exportAll, importAll: importAll,
    isSeeded: function () { return !!lsGet(LS_SEEDED, false); },
    markSeeded: function () { lsSet(LS_SEEDED, true); },
    isPersistent: function () { return !memory; }
  };
})();
