/*
 * BUZZ Rank Tracker — Google Places API (New) client.
 *
 * Rank scans use Text Search with an ids-only field mask, which Google does not
 * bill ("Text Search Essentials (IDs Only)"). Names, addresses and ratings need
 * the billed "Pro" / "Enterprise" masks; those requests are counted and stop at
 * the monthly caps in Settings, which cannot be set above Google's free allowance.
 *
 * Docs: https://developers.google.com/maps/documentation/places/web-service/text-search
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var store = BRT.store, core = BRT.core;

  var GOOGLE_BASE = 'https://places.googleapis.com/v1';

  var MASK_IDS = 'places.id,nextPageToken';
  // "viewport" is in the same billing tier as the rest. For a business that shows no
  // address Google returns no location, and the viewport is its service area.
  var PRO_FIELDS = ['id', 'displayName', 'formattedAddress', 'shortFormattedAddress', 'location', 'viewport',
    'googleMapsUri', 'primaryTypeDisplayName', 'pureServiceAreaBusiness'];
  var ENT_FIELDS = PRO_FIELDS.concat(['rating', 'userRatingCount']);
  function mask(fields, prefix) { return fields.map(function (f) { return prefix + f; }).join(','); }

  // Tests point the client at a local mock. The override is honoured only when
  // the page itself runs on localhost, so a crafted link can never redirect a
  // real key to another server.
  function apiBase() {
    var o = window.__BRT_API_BASE__;
    if (o && /^(localhost|127\.0\.0\.1)$/.test(location.hostname)) return String(o);
    return GOOGLE_BASE;
  }

  function PlacesError(kind, message, extra) {
    this.name = 'PlacesError';
    this.kind = kind;            // key | disabled | blocked | referrer | billing | quota | network | server | bad | cap
    this.message = message || kind;
    this.status = extra && extra.status;
    this.reason = extra && extra.reason;
    // "fatal" errors will not go away by retrying the same request now.
    this.fatal = ['key', 'disabled', 'blocked', 'referrer', 'billing', 'quota', 'bad'].indexOf(kind) >= 0;
  }
  PlacesError.prototype = Object.create(Error.prototype);

  function classify(status, body) {
    var err = (body && body.error) || {};
    var reason = '';
    (err.details || []).forEach(function (d) { if (d && d.reason && !reason) reason = d.reason; });
    var msg = String(err.message || ('HTTP ' + status));
    var kind;
    if (reason === 'API_KEY_INVALID' || /api key not valid|api key expired/i.test(msg)) kind = 'key';
    else if (reason === 'SERVICE_DISABLED' || /has not been used in project|is disabled/i.test(msg)) kind = 'disabled';
    else if (reason === 'API_KEY_SERVICE_BLOCKED') kind = 'blocked';
    else if (/REFERRER_BLOCKED|IP_ADDRESS_BLOCKED|ANDROID_APP_BLOCKED|IOS_APP_BLOCKED/.test(reason)) kind = 'referrer';
    else if (reason === 'BILLING_DISABLED' || /billing/i.test(msg) && status === 403) kind = 'billing';
    else if (status === 429 || err.status === 'RESOURCE_EXHAUSTED') kind = 'quota';
    else if (status === 401 || status === 403) kind = 'key';
    else if (status >= 500) kind = 'server';
    else kind = 'bad';
    var e = new PlacesError(kind, msg, { status: status, reason: reason });
    // Google names the quota that ran out: the day's, or the per-minute rate.
    e.scope = kind === 'quota' ? core.quotaScope(msg) : '';
    return e;
  }

  // Global pacing: at most ~5 request starts per second across all workers.
  var MIN_GAP_MS = 200;
  var nextSlot = 0;
  function pace() {
    var now = Date.now();
    var at = Math.max(now, nextSlot);
    nextSlot = at + MIN_GAP_MS;
    return at > now ? new Promise(function (r) { setTimeout(r, at - now); }) : Promise.resolve();
  }
  function sleep(ms, signal) {
    return new Promise(function (resolve, reject) {
      var id = setTimeout(resolve, ms);
      if (signal) signal.addEventListener('abort', function () { clearTimeout(id); reject(abortError()); }, { once: true });
    });
  }
  function abortError() { var e = new Error('aborted'); e.name = 'AbortError'; return e; }

  // One HTTP call with retries for rate limits, server errors and network drops.
  function call(method, path, fieldMask, body, opts) {
    var key = (opts && opts.key) || store.getSettings().apiKey;
    var signal = opts && opts.signal;
    if (!key) return Promise.reject(new PlacesError('key', 'no key'));
    var attempt = 0;
    function once() {
      if (signal && signal.aborted) return Promise.reject(abortError());
      return pace().then(function () {
        if (signal && signal.aborted) throw abortError();
        var init = {
          method: method,
          headers: { 'X-Goog-Api-Key': key, 'X-Goog-FieldMask': fieldMask },
          signal: signal
        };
        if (body) { init.headers['Content-Type'] = 'application/json'; init.body = JSON.stringify(body); }
        return fetch(apiBase() + path, init);
      }).then(function (res) {
        if (res.ok) {
          // Every text search counts toward the key's daily quota, whatever it asks for.
          if (path === '/places:searchText') store.addSearch(1);
          return res.json();
        }
        return res.json().catch(function () { return null; }).then(function (j) { throw classify(res.status, j); });
      }, function (e) {
        if (e && e.name === 'AbortError') throw e;
        throw new PlacesError('network', String(e && e.message || e));
      }).catch(function (e) {
        if (e.name === 'AbortError') throw e;
        attempt++;
        // Per-minute rate limits clear quickly; give them a few spaced retries
        // before treating the allowance as used up.
        var retryable = e.kind === 'quota' || e.kind === 'server' || e.kind === 'network';
        var maxAttempts = (opts && opts.retries !== undefined) ? opts.retries : 3;
        if (!retryable || attempt > maxAttempts) {
          if (e.kind === 'quota' && e.scope === 'day' && path === '/places:searchText') store.markDayUsedUp();
          throw e;
        }
        var wait = e.kind === 'quota' ? 4000 * attempt : 800 * attempt;
        if (window.__BRT_FAST_RETRY__ && /^(localhost|127\.0\.0\.1)$/.test(location.hostname)) wait = 30; // tests only
        return sleep(wait, signal).then(once);
      });
    }
    return once();
  }

  function searchBody(q) {
    var body = {
      textQuery: q.query,
      pageSize: q.pageSize || 20,
      includePureServiceAreaBusinesses: true
    };
    if (q.lang) body.languageCode = q.lang;
    if (q.region) body.regionCode = q.region;
    if (typeof q.lat === 'number' && typeof q.lng === 'number') {
      body.locationBias = { circle: { center: { latitude: q.lat, longitude: q.lng }, radius: q.radius || 1000 } };
    }
    if (q.pageToken) body.pageToken = q.pageToken;
    return body;
  }

  // Ranked place ids around a point. Not billed by Google.
  function searchIds(q, opts) {
    return call('POST', '/places:searchText', MASK_IDS, searchBody(q), opts).then(function (j) {
      store.addUsage('ids', 1);
      return {
        ids: (j.places || []).map(function (p) { return p.id; }).filter(Boolean),
        next: j.nextPageToken || null
      };
    });
  }

  function normalise(p, lang) {
    return {
      id: p.id,
      name: (p.displayName && p.displayName.text) || '',
      address: p.shortFormattedAddress || p.formattedAddress || '',
      fullAddress: p.formattedAddress || '',
      lat: p.location ? p.location.latitude : null,
      lng: p.location ? p.location.longitude : null,
      uri: /^https:\/\//.test(p.googleMapsUri || '') ? p.googleMapsUri : '',
      type: (p.primaryTypeDisplayName && p.primaryTypeDisplayName.text) || '',
      sab: !!p.pureServiceAreaBusiness,
      area: p.location ? null : core.areaOfViewport(p.viewport),
      rating: typeof p.rating === 'number' ? p.rating : null,
      reviews: typeof p.userRatingCount === 'number' ? p.userRatingCount : null,
      lang: lang || '',
      fetchedAt: Date.now()
    };
  }

  // Which billed tier may be used right now: 'ent' (with ratings), 'pro' (names only) or null.
  function allowedTier(wantRatings) {
    if (wantRatings && store.getSettings().fetchRatings && store.underCap('ent')) return 'ent';
    if (store.underCap('pro')) return 'pro';
    return null;
  }

  // Same search with names (and ratings on the 'ent' tier). Billed tiers, capped.
  function searchRich(q, tier, opts) {
    if (tier !== 'ent' && tier !== 'pro') return Promise.reject(new PlacesError('cap', 'cap'));
    if (!store.underCap(tier)) return Promise.reject(new PlacesError('cap', 'cap'));
    var m = mask(tier === 'ent' ? ENT_FIELDS : PRO_FIELDS, 'places.');
    // Count before sending: a request Google answers is billable whatever we do with it.
    store.addUsage(tier, 1);
    return call('POST', '/places:searchText', m, searchBody(q), opts).then(function (j) {
      return (j.places || []).map(function (p) { return normalise(p, q.lang); }).filter(function (p) { return p.id; });
    });
  }

  // Look a business up by name (Pro tier).
  function findBusiness(text, market, opts) {
    return searchRich({ query: text, lang: market.lang, region: market.region, pageSize: 8,
      lat: opts && opts.lat, lng: opts && opts.lng, radius: opts && opts.radius }, 'pro', opts);
  }

  // One place by id (Place Details Pro).
  function getPlace(placeId, lang, opts) {
    if (!store.underCap('pro')) return Promise.reject(new PlacesError('cap', 'cap'));
    store.addUsage('pro', 1);
    var path = '/places/' + encodeURIComponent(placeId) + (lang ? '?languageCode=' + encodeURIComponent(lang) : '');
    return call('GET', path, mask(PRO_FIELDS, ''), null, opts).then(function (p) { return normalise(p, lang); });
  }

  // Cheapest possible live check of a key: one ids-only search (not billed).
  function testKey(key) {
    return call('POST', '/places:searchText', MASK_IDS,
      { textQuery: 'coffee', pageSize: 1 }, { key: key, retries: 0 }).then(function () {
      store.addUsage('ids', 1);
      return true;
    });
  }

  BRT.places = {
    searchIds: searchIds, searchRich: searchRich, findBusiness: findBusiness, getPlace: getPlace,
    testKey: testKey, allowedTier: allowedTier, PlacesError: PlacesError,
    MASK_IDS: MASK_IDS, apiBase: apiBase
  };
})();
