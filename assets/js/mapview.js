/*
 * BUZZ Rank Tracker — the map: rank discs, the new-scan preview and image export.
 * The base map is OpenStreetMap (no key needed); only the grid points and their
 * rank numbers are drawn on top of it.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var core = BRT.core, i18n = BRT.i18n;

  var OSM_TILES = 'https://tile.openstreetmap.org/{z}/{x}/{y}.png';
  var FALLBACK_TILES = 'https://{s}.basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}.png';
  var OSM_ATTR = '&copy; <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener">OpenStreetMap</a>';

  var map = null, tiles = null;
  var gridLayer = null, draftLayer = null, bizLayer = null;
  var shown = null;      // { scan, ranks, depth, selected, onPick, markers }
  var draftState = null; // { center, size, spacingKm, onMove }
  var rankAttr = false;
  var tileErrors = 0, tileLoads = 0, usingFallback = false;
  var zoomCtl = null;

  // The rank key sits at the start side of the map, so zoom goes to the other side.
  function zoomSide() { return i18n.dir() === 'rtl' ? 'bottomleft' : 'bottomright'; }
  function applyDirection() { if (zoomCtl) zoomCtl.setPosition(zoomSide()); }

  function tileUrl() {
    var o = window.__BRT_TILE_URL__;
    if (o && /^(localhost|127\.0\.0\.1)$/.test(location.hostname)) return String(o);
    return OSM_TILES;
  }

  function init(containerId) {
    map = L.map(containerId, { zoomControl: false, minZoom: 3, maxZoom: 18, worldCopyJump: true });
    zoomCtl = L.control.zoom({ position: zoomSide() }).addTo(map);
    map.attributionControl.setPrefix(false);
    tiles = L.tileLayer(tileUrl(), { maxZoom: 19, attribution: OSM_ATTR, crossOrigin: true }).addTo(map);
    tiles.on('tileload', function () { tileLoads++; });
    tiles.on('tileerror', function () {
      tileErrors++;
      // If the default tile server refuses us, switch once to a second provider.
      if (!usingFallback && tileErrors >= 6 && tileLoads === 0 && tileUrl() === OSM_TILES) {
        usingFallback = true;
        tiles.setUrl(FALLBACK_TILES);
        tiles.options.attribution = OSM_ATTR + ' &copy; <a href="https://carto.com/attributions" target="_blank" rel="noopener">CARTO</a>';
      }
    });
    gridLayer = L.layerGroup().addTo(map);
    draftLayer = L.layerGroup().addTo(map);
    bizLayer = L.layerGroup().addTo(map);
    map.setView([31.6, 34.9], 8);
    map.on('zoomend', function () { if (shown) refreshIcons(); });
    return map;
  }

  function invalidate() { if (map) map.invalidateSize(); }

  // ── Rank discs ──────────────────────────────────────────────────────────────
  function discSizeFor(points, gridSize) {
    if (!points.length || gridSize < 2) return 40;
    var a = map.latLngToLayerPoint([points[0].lat, points[0].lng]);
    var b = map.latLngToLayerPoint([points[1].lat, points[1].lng]);
    return core.clamp(Math.round(a.distanceTo(b) * 0.78), 12, 44);
  }

  function discClass(rank, depth, failed) {
    if (rank === null || rank === undefined) return failed ? 'disc failed' : 'disc pending';
    return 'disc k' + core.rankClass(rank, depth) + (rank > 0 ? '' : ' plus');
  }

  function discIcon(rank, depth, size, selected, failed) {
    var cls = discClass(rank, depth, failed) + (selected ? ' sel' : '') + (size < 20 ? ' tiny' : '');
    var label = rank === null || rank === undefined ? (failed ? '!' : '') : core.rankLabel(rank, depth);
    // `label` is a number or "20+"; nothing external is ever placed in this markup.
    return L.divIcon({
      className: 'disc-holder',
      html: '<div class="' + cls + '" dir="ltr" style="--d:' + size + 'px">' + label + '</div>',
      iconSize: [size, size], iconAnchor: [size / 2, size / 2]
    });
  }

  function pointTitle(p, rank, depth) {
    var label = rank === null || rank === undefined ? i18n.t('pts.pending') : (rank > 0 ? String(rank) : i18n.t('common.notFound') + ' (' + depth + '+)');
    return i18n.t('map.point', { r: p.r + 1, c: p.c + 1, rank: label });
  }

  // opts: { ranks (defaults to the business's own), selected, onPick(index), fit }
  function showScan(scan, opts) {
    opts = opts || {};
    gridLayer.clearLayers();
    var depth = scan.depth || 20;
    var ranks = opts.ranks || core.targetRanks(scan);
    shown = { scan: scan, ranks: ranks, depth: depth, selected: opts.selected === undefined ? null : opts.selected, onPick: opts.onPick, markers: [] };
    if (opts.fit) fitPoints(scan.points);
    var size = discSizeFor(scan.points, scan.gridSize);
    scan.points.forEach(function (p, i) {
      var mk = L.marker([p.lat, p.lng], {
        icon: discIcon(ranks[i], depth, size, shown.selected === i, !!p.err),
        keyboard: true, title: pointTitle(p, ranks[i], depth), alt: pointTitle(p, ranks[i], depth),
        riseOnHover: true, zIndexOffset: shown.selected === i ? 1000 : 0
      });
      mk.on('click', function () { if (shown && shown.onPick) shown.onPick(i); });
      mk.on('keypress', function (e) {
        var k = e.originalEvent && e.originalEvent.key;
        if ((k === 'Enter' || k === ' ') && shown && shown.onPick) shown.onPick(i);
      });
      mk.addTo(gridLayer);
      shown.markers.push(mk);
    });
  }

  function refreshIcons() {
    if (!shown) return;
    var size = discSizeFor(shown.scan.points, shown.scan.gridSize);
    shown.markers.forEach(function (mk, i) {
      var p = shown.scan.points[i];
      mk.setIcon(discIcon(shown.ranks[i], shown.depth, size, shown.selected === i, !!p.err));
      mk.setZIndexOffset(shown.selected === i ? 1000 : 0);
    });
  }

  // One point changed while a scan is running.
  function updatePoint(scan, index) {
    if (!shown || shown.scan.id !== scan.id) return false;
    shown.scan = scan;
    shown.ranks[index] = scan.points[index].rank === undefined ? null : scan.points[index].rank;
    var size = discSizeFor(scan.points, scan.gridSize);
    var p = scan.points[index];
    var mk = shown.markers[index];
    if (!mk) return false;
    mk.setIcon(discIcon(shown.ranks[index], shown.depth, size, shown.selected === index, !!p.err));
    var title = pointTitle(p, shown.ranks[index], shown.depth);
    mk.options.title = title;
    if (mk._icon) { mk._icon.title = title; mk._icon.setAttribute('aria-label', title); }
    return true;
  }

  function select(index) {
    if (!shown) return;
    shown.selected = index;
    refreshIcons();
  }

  function clearScan() { gridLayer.clearLayers(); shown = null; }

  function fitPoints(points) {
    if (!points.length) return;
    var b = core.gridBounds(points);
    if (b.south === b.north && b.west === b.east) { map.setView([b.south, b.west], 14); return; }
    var size = map.getSize();
    var pad = Math.max(28, Math.min(70, Math.round(Math.min(size.x, size.y) * 0.1)));
    map.fitBounds([[b.south, b.west], [b.north, b.east]], {
      paddingTopLeft: [pad, pad + 18], paddingBottomRight: [pad, pad + 40], maxZoom: 16, animate: false
    });
  }

  // ── Business marker ─────────────────────────────────────────────────────────
  function showBusiness(biz) {
    bizLayer.clearLayers();
    if (!biz || typeof biz.lat !== 'number' || typeof biz.lng !== 'number') return;
    var mk = L.marker([biz.lat, biz.lng], {
      icon: L.divIcon({ className: 'pin-holder', html: '<div class="biz-mark"></div>', iconSize: [18, 18], iconAnchor: [9, 9] }),
      interactive: true, keyboard: false, zIndexOffset: -500
    });
    mk.bindTooltip(i18n.t('map.business'), { className: 'maptip', direction: 'top', offset: [0, -8] });
    mk.addTo(bizLayer);
  }

  // ── New-scan preview: the planned grid and a draggable centre pin ───────────
  function onDraftClick(e) {
    if (draftState && draftState.onMove) draftState.onMove({ lat: core.round6(e.latlng.lat), lng: core.round6(e.latlng.lng) });
  }
  function showDraft(draft, onMove) {
    draftLayer.clearLayers();
    map.off('click', onDraftClick);
    map.getContainer().classList.remove('picking');
    draftState = draft ? { draft: draft, onMove: onMove } : null;
    if (!draft) return;
    if (!draft.center) {
      // No centre yet (the business has no point on the map): the next click on the map chooses it.
      map.on('click', onDraftClick);
      map.getContainer().classList.add('picking');
      return [];
    }
    var pts = core.generateGrid(draft.center.lat, draft.center.lng, draft.gridSize, draft.spacingKm);
    pts.forEach(function (p) {
      L.marker([p.lat, p.lng], {
        icon: L.divIcon({ className: 'pin-holder', html: '<div class="draft-dot"></div>', iconSize: [14, 14], iconAnchor: [7, 7] }),
        interactive: false, keyboard: false
      }).addTo(draftLayer);
    });
    var pin = L.marker([draft.center.lat, draft.center.lng], {
      icon: L.divIcon({ className: 'pin-holder', html: '<div class="pin"></div>', iconSize: [26, 26], iconAnchor: [13, 30] }),
      draggable: true, keyboard: true, title: i18n.t('map.center'), alt: i18n.t('map.center'), zIndexOffset: 2000
    });
    pin.on('dragend', function () {
      var ll = pin.getLatLng();
      if (draftState && draftState.onMove) draftState.onMove({ lat: core.round6(ll.lat), lng: core.round6(ll.lng) });
    });
    pin.addTo(draftLayer);
    return pts;
  }
  function fitDraft(draft) {
    if (!draft || !draft.center) return;
    fitPoints(core.generateGrid(draft.center.lat, draft.center.lng, draft.gridSize, draft.spacingKm));
  }

  function setRankAttribution(on) {
    if (!map) return;
    var text = i18n.t('map.attr.rank');
    if (rankAttr) { map.attributionControl.removeAttribution(rankAttr); rankAttr = false; }
    if (on) { map.attributionControl.addAttribution(text); rankAttr = text; }
  }

  // ── Image export ────────────────────────────────────────────────────────────
  function cssVar(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }

  // info: { title, lines: [string], stats: [{ label, value }], legend: [{ k, label }], footer, rtl }
  function exportImage(info) {
    if (!shown) return Promise.reject(new Error('nothing to export'));
    var size = map.getSize();
    var scale = 2, pad = 24;
    var headH = 148, footH = 34;
    var W = Math.max(520, size.x), mapH = size.y;
    var canvas = document.createElement('canvas');
    canvas.width = W * scale; canvas.height = (headH + mapH + footH) * scale;
    var ctx = canvas.getContext('2d');
    ctx.scale(scale, scale);
    var font = getComputedStyle(document.body).fontFamily;
    var rtl = !!info.rtl;
    var startX = rtl ? W - pad : pad;
    ctx.fillStyle = '#ffffff'; ctx.fillRect(0, 0, W, headH + mapH + footH);
    ctx.direction = rtl ? 'rtl' : 'ltr';
    ctx.textAlign = 'start'; ctx.textBaseline = 'alphabetic';

    ctx.fillStyle = cssVar('--ink'); ctx.font = '700 22px ' + font;
    ctx.fillText(info.title, startX, 36, W - pad * 2);
    ctx.fillStyle = cssVar('--ink-2'); ctx.font = '400 13px ' + font;
    (info.lines || []).slice(0, 2).forEach(function (line, i) { ctx.fillText(line, startX, 58 + i * 18, W - pad * 2); });

    // headline numbers
    var x = startX, dirSign = rtl ? -1 : 1;
    (info.stats || []).forEach(function (s) {
      ctx.fillStyle = cssVar('--ink'); ctx.font = '700 24px ' + font;
      var wv = ctx.measureText(s.value).width;
      ctx.fillText(s.value, x, 114);
      ctx.fillStyle = cssVar('--ink-2'); ctx.font = '400 12px ' + font;
      var wl = ctx.measureText(s.label).width;
      ctx.fillText(s.label, x, 132);
      x += dirSign * (Math.max(wv, wl) + 28);
    });

    // legend, on the far side of the header
    var lx = rtl ? pad : W - pad;
    ctx.textAlign = rtl ? 'left' : 'right';
    ctx.direction = rtl ? 'rtl' : 'ltr';
    ctx.font = '400 12px ' + font;
    var ly = 34;
    (info.legend || []).forEach(function (row) {
      ctx.fillStyle = cssVar('--rank-' + row.k);
      var cx = rtl ? lx + 6 : lx - 6;
      ctx.beginPath(); ctx.arc(cx, ly - 4, 6, 0, Math.PI * 2); ctx.fill();
      ctx.fillStyle = cssVar('--ink-2');
      ctx.fillText(row.label, rtl ? lx + 18 : lx - 18, ly);
      ly += 19;
    });

    // map area
    ctx.save();
    ctx.translate(0, headH);
    ctx.beginPath(); ctx.rect(0, 0, W, mapH); ctx.clip();
    ctx.fillStyle = '#e9ecee'; ctx.fillRect(0, 0, W, mapH);
    var box = map.getContainer().getBoundingClientRect();
    var offsetX = (W - size.x) / 2;
    try { ctx.filter = 'grayscale(0.65) brightness(1.05) contrast(0.92)'; } catch (e) { /* filter unsupported */ }
    var imgs = map.getContainer().querySelectorAll('.leaflet-tile-pane img.leaflet-tile');
    Array.prototype.forEach.call(imgs, function (img) {
      if (!img.complete || !img.naturalWidth) return;
      var r = img.getBoundingClientRect();
      try { ctx.drawImage(img, r.left - box.left + offsetX, r.top - box.top, r.width, r.height); } catch (e) { /* skip a broken tile */ }
    });
    ctx.filter = 'none';

    var d = discSizeFor(shown.scan.points, shown.scan.gridSize);
    ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.direction = 'ltr';
    shown.scan.points.forEach(function (p, i) {
      var pt = map.latLngToContainerPoint([p.lat, p.lng]);
      var cx = pt.x + offsetX, cy = pt.y, r = d / 2;
      var rank = shown.ranks[i];
      ctx.beginPath(); ctx.arc(cx, cy, r + 2, 0, Math.PI * 2); ctx.fillStyle = '#ffffff'; ctx.fill();
      if (rank === null || rank === undefined) {
        ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fillStyle = cssVar('--rank-pending'); ctx.fill();
        return;
      }
      var k = core.rankClass(rank, shown.depth);
      ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fillStyle = cssVar('--rank-' + k); ctx.fill();
      if (d >= 20) {
        ctx.fillStyle = k === 2 ? '#111111' : '#ffffff';
        ctx.font = '700 ' + Math.round(d * (rank > 0 ? 0.38 : 0.31)) + 'px ' + font;
        ctx.fillText(core.rankLabel(rank, shown.depth), cx, cy + 1);
      }
    });
    ctx.restore();

    // footer
    ctx.textBaseline = 'alphabetic'; ctx.font = '400 11px ' + font; ctx.fillStyle = cssVar('--ink-3');
    ctx.direction = rtl ? 'rtl' : 'ltr'; ctx.textAlign = 'start';
    ctx.fillText(info.footer || '', startX, headH + mapH + 21, W - pad * 2 - 180);
    ctx.direction = 'ltr'; ctx.textAlign = rtl ? 'left' : 'right';
    ctx.fillText('Map © OpenStreetMap contributors', rtl ? pad : W - pad, headH + mapH + 21);

    return new Promise(function (resolve, reject) {
      try {
        canvas.toBlob(function (blob) { if (blob) resolve(blob); else reject(new Error('empty image')); }, 'image/png');
      } catch (e) { reject(e); }
    });
  }

  BRT.mapview = {
    init: init, invalidate: invalidate, showScan: showScan, updatePoint: updatePoint, select: select,
    clearScan: clearScan, showBusiness: showBusiness, showDraft: showDraft, fitDraft: fitDraft,
    fitPoints: fitPoints, setRankAttribution: setRankAttribution, exportImage: exportImage, applyDirection: applyDirection,
    getMap: function () { return map; },
    setView: function (lat, lng, zoom) { if (map) map.setView([lat, lng], zoom || 13, { animate: false }); }
  };
})();
