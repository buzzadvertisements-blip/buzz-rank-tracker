/*
 * BUZZ Rank Tracker — turning "a city or address" into coordinates.
 * Uses OpenStreetMap's Nominatim search (free, no key). It is only called when
 * someone presses the search button, never while typing.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var core = BRT.core;

  var ENDPOINT = 'https://nominatim.openstreetmap.org/search';

  function endpoint() {
    var o = window.__BRT_GEO_URL__;
    if (o && /^(localhost|127\.0\.0\.1)$/.test(location.hostname)) return String(o);
    return ENDPOINT;
  }

  // Resolves to [{ label, lat, lng }] (possibly empty).
  function search(text, lang) {
    var q = String(text || '').trim();
    if (!q) return Promise.resolve([]);
    var direct = core.extractLatLng(q);
    if (direct) return Promise.resolve([{ label: direct.lat.toFixed(5) + ', ' + direct.lng.toFixed(5), lat: direct.lat, lng: direct.lng }]);
    var url = endpoint() + '?format=jsonv2&limit=5&accept-language=' + encodeURIComponent(lang || 'he') + '&q=' + encodeURIComponent(q);
    return fetch(url, { headers: { Accept: 'application/json' } }).then(function (res) {
      if (!res.ok) throw new Error('geocode ' + res.status);
      return res.json();
    }).then(function (rows) {
      return (Array.isArray(rows) ? rows : []).map(function (r) {
        var lat = parseFloat(r.lat), lng = parseFloat(r.lon);
        if (!isFinite(lat) || !isFinite(lng)) return null;
        var name = String(r.display_name || q);
        // Keep labels short: the first two or three parts of the full address.
        var parts = name.split(',').map(function (s) { return s.trim(); }).filter(Boolean);
        return { label: parts.slice(0, 3).join(', '), lat: core.round6(lat), lng: core.round6(lng) };
      }).filter(Boolean);
    });
  }

  BRT.geo = { search: search };
})();
