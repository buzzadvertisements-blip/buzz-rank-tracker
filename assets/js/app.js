/*
 * BUZZ Rank Tracker — application shell: state, the sidebar, the results panel,
 * the new-scan form, the list of all scans and the shared-report view.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var core = BRT.core, i18n = BRT.i18n, store = BRT.store, scanner = BRT.scanner,
    ui = BRT.ui, mapview = BRT.mapview, charts = BRT.charts, dialogs = BRT.dialogs, geo = BRT.geo, update = BRT.update;
  var h = ui.h, t = i18n.t;

  var GRID_SIZES = [3, 5, 7, 9, 11, 13, 15];
  var SPACINGS = [0.25, 0.5, 1, 1.5, 2, 3, 5, 10, 15, 20];
  var RADII = [500, 1000, 2000, 5000, 10000, 20000];

  var S = {
    view: 'map',          // 'map' | 'scans'
    businesses: [], scans: [], places: {},
    bizId: null, scanId: null,
    tab: 'summary',       // 'summary' | 'competitors' | 'points' | 'point'
    pointIdx: null, ghostIdx: null,
    draft: null,          // the new-scan form, when open
    phase: null,
    shareOpen: false,
    updateBar: false      // a newer version is published and the page could not reload by itself
  };

  function $(id) { return document.getElementById(id); }
  function hasKey() { return !!store.getSettings().apiKey; }
  function bizById(id) { return S.businesses.filter(function (b) { return b.id === id; })[0] || null; }
  function biz() { return bizById(S.bizId); }
  function scanById(id) { return S.scans.filter(function (s) { return s.id === id; })[0] || null; }
  function scan() { return scanById(S.scanId); }
  function when(s) { return new Date(s.completedAt || s.createdAt).getTime() || 0; }
  function scansOf(bizId) {
    return S.scans.filter(function (s) { return s.businessId === bizId; }).sort(function (a, b) { return when(b) - when(a); });
  }
  function classOfAvg(avg) {
    if (avg <= 3) return 1; if (avg <= 10) return 2; if (avg <= 20) return 3; if (avg <= 60) return 4; return 5;
  }
  function placeName(sc, placeId) {
    if (placeId === sc.targetPlaceId) { var b = bizById(sc.businessId); if (b) return b.name; }
    var p = S.places[placeId];
    return (p && p.name) || '';
  }
  // Google returns no map point for a business that shows no address (most
  // service-area businesses), so "the business location" is not always a place.
  function hasPoint(b) { return !!b && typeof b.lat === 'number' && typeof b.lng === 'number'; }
  // A business that shows no address has no location of its own on Google. Unless a
  // person gave its real place by hand, its point is the middle of its service area:
  // from Google's API, or from its Maps link, which shows the same point.
  function isAreaPoint(b) { return !!b && !!b.sab && (b.pointSource === 'area' || b.pointSource === 'link'); }
  // What the business's point is called.
  function pointName(b) { return isAreaPoint(b) ? t('scan.center.area') : t('scan.center.biz'); }
  // The business's service area, when it is too wide to have a middle worth scanning around.
  function wideArea(b) { return b && b.area && !core.usableArea(b.area) ? b.area : null; }
  // Where a scan's grid was centred, wrapped so it reads correctly inside right-to-left text.
  function centerLabel(sc) {
    var label = sc.center && sc.center.label;
    if (!label) {
      // No name means "the business's own point", but only if that is where the grid
      // really sat: the business may have had no point then, or a different one.
      var b = bizById(sc.businessId);
      var onBiz = hasPoint(b) && Math.abs(b.lat - sc.center.lat) < 1e-6 && Math.abs(b.lng - sc.center.lng) < 1e-6;
      label = onBiz ? pointName(b) : sc.center.lat.toFixed(4) + ', ' + sc.center.lng.toFixed(4);
    }
    return '\u2068' + label + '\u2069';
  }
  function metaLine(sc) {
    return t('res.meta', { g: sc.gridSize, s: i18n.fmtDistance(sc.spacingKm), n: sc.points.length });
  }

  // ── Data loading ────────────────────────────────────────────────────────────
  function loadAll() {
    return Promise.all([store.getAll('businesses'), store.getAll('scans')]).then(function (r) {
      S.businesses = r[0].sort(function (a, b) { return String(a.createdAt).localeCompare(String(b.createdAt)); });
      var known = {};
      S.businesses.forEach(function (b) { known[b.id] = true; });
      // A scan whose business no longer exists has nowhere to be shown: tidy it away.
      var orphans = r[1].filter(function (s) { return !known[s.businessId]; });
      S.scans = r[1].filter(function (s) { return known[s.businessId]; });
      return Promise.all(orphans.map(function (s) { return store.remove('scans', s.id); }));
    });
  }
  function loadPlaces(sc) {
    if (!sc) { S.places = {}; return Promise.resolve(); }
    return store.getPlaces(core.listedPlaceIds(sc)).then(function (map) { S.places = map; }, function () { S.places = {}; });
  }

  function makeScan(b, keyword, o) {
    return {
      id: core.uid(), businessId: b.id, keyword: keyword,
      center: { lat: o.center.lat, lng: o.center.lng, label: o.center.label || '' },
      gridSize: o.gridSize, spacingKm: o.spacingKm,
      radiusM: o.radiusM || core.autoRadiusM(o.spacingKm),
      depth: o.depth || 20,
      lang: b.lang || 'he', region: b.region || 'IL',
      targetPlaceId: b.placeId || '', demo: !b.placeId,
      demoStrength: o.demoStrength !== undefined ? o.demoStrength : b.demoStrength,
      status: 'queued', note: null, error: null,
      createdAt: o.createdAt || new Date().toISOString(), completedAt: o.completedAt || null,
      points: core.generateGrid(o.center.lat, o.center.lng, o.gridSize, o.spacingKm),
      dict: [], targetIdx: -1, summary: null
    };
  }

  // First run: one clearly-labelled demo business with a few months of demo scans,
  // so the app opens on a working example instead of an empty screen.
  function seedDemo() {
    var day = 24 * 3600 * 1000, now = Date.now();
    var b = {
      id: core.uid(), name: t('demo.bizName'), address: t('demo.bizAddress'),
      lat: 32.0853, lng: 34.7818, placeId: '', demo: true, seeded: true,
      lang: 'he', region: 'IL', keywords: [t('demo.kw1'), t('demo.kw2')], centers: [],
      demoStrength: 0.78, createdAt: new Date(now - 93 * day).toISOString()
    };
    // [search term, days ago, business strength]: the first term improves over three months.
    var plan = [
      [t('demo.kw1'), 92, 0.46], [t('demo.kw1'), 61, 0.57], [t('demo.kw1'), 30, 0.67],
      [t('demo.kw2'), 1.2, 0.6], [t('demo.kw1'), 1, 0.78]
    ];
    var names = [];
    var scans = plan.map(function (row, i) {
      var iso = new Date(now - row[1] * day).toISOString();
      var sc = makeScan(b, row[0], {
        center: { lat: b.lat, lng: b.lng, label: t('demo.center') }, gridSize: 7, spacingKm: 1,
        demoStrength: row[2], createdAt: iso, completedAt: iso
      });
      sc.seed = 'seed-' + i;
      names = scanner.demoFill(sc, b);
      return sc;
    });
    return store.put('businesses', b)
      .then(function () { return store.putMany('scans', scans); })
      .then(function () { return store.putMany('places', names); })
      .then(function () { store.markSeeded(); });
  }

  // ── Selection ───────────────────────────────────────────────────────────────
  function latestScanId(bizId) {
    var list = scansOf(bizId);
    var running = list.filter(function (s) { return s.status === 'running'; })[0];
    return running ? running.id : (list[0] ? list[0].id : null);
  }

  function selectBusiness(id, scanId) {
    S.bizId = id; S.draft = null; S.ghostIdx = null; S.pointIdx = null; S.tab = 'summary'; S.shareOpen = false;
    S.scanId = scanId || (id ? latestScanId(id) : null);
    S.view = 'map';
    closeSide();
    ensureArea(bizById(id));
    return loadPlaces(scan()).then(function () { renderAll(true); });
  }

  // A business saved before the app asked Google for service areas may have no point
  // although Google does give its area. Ask once (one Place Details request, in the
  // free monthly amount), keep the answer with the business, and redraw.
  var areaAsked = {};
  function ensureArea(b) {
    if (!b || b.demo || !b.placeId || hasPoint(b) || b.areaChecked || areaAsked[b.id] || !hasKey()) return Promise.resolve(false);
    areaAsked[b.id] = true;   // once per visit, also when it fails
    return BRT.places.getPlace(b.placeId, b.lang).then(function (p) {
      return store.get('businesses', b.id).then(function (cur) {
        if (!cur || cur.placeId !== b.placeId) return false;
        cur.areaChecked = true;
        if (!hasPoint(cur)) {
          cur.area = core.cleanArea(p.area);
          if (typeof p.lat === 'number' && typeof p.lng === 'number') { cur.lat = p.lat; cur.lng = p.lng; cur.pointSource = 'google'; cur.spanKm = null; }
          else if (core.usableArea(cur.area)) { cur.lat = cur.area.lat; cur.lng = cur.area.lng; cur.pointSource = 'area'; cur.spanKm = cur.area.spanKm; }
        }
        return store.put('businesses', cur).then(function () {
          S.businesses = S.businesses.map(function (x) { return x.id === cur.id ? cur : x; });
          if (S.bizId !== cur.id || S.view !== 'map') return true;
          // A new-scan form that was still waiting for a centre opens on the point just found.
          if (S.draft && S.draft.bizId === cur.id && !S.draft.center && hasPoint(cur)) {
            var typed = S.draft.keywords;
            openDraft(cur);
            S.draft.keywords = typed;
            renderPanel();
          } else { renderPanel(); drawMap(false); }
          renderTop();
          return true;
        });
      });
    }).catch(function () { return false; });
  }

  function openScan(id) {
    S.scanId = id; S.pointIdx = null; S.ghostIdx = null; S.shareOpen = false;
    if (S.tab === 'point') S.tab = 'summary';
    return loadPlaces(scan()).then(function () { renderPanel(); drawMap(true); renderLegend(); });
  }

  function pickPoint(i) {
    S.pointIdx = i; S.tab = 'point'; S.shareOpen = false;
    renderPanel();
    mapview.select(i);
    var panel = $('panel'); if (panel) panel.scrollTop = 0;
  }

  // ── Map drawing ─────────────────────────────────────────────────────────────
  function drawMap(fit) {
    if (S.view !== 'map') return;
    var b = biz();
    if (S.draft) {
      mapview.clearScan();
      mapview.showBusiness(bizById(S.draft.bizId));
      mapview.showDraft(S.draft, onDraftPinMoved);
      if (fit && S.draft.center) mapview.fitDraft(S.draft);
      mapview.setRankAttribution(false);
      renderGhost();
      return;
    }
    mapview.showDraft(null);
    mapview.showBusiness(b);
    var sc = scan();
    if (!sc) {
      mapview.clearScan();
      mapview.setRankAttribution(false);
      if (fit && hasPoint(b)) mapview.setView(b.lat, b.lng, 13);
      renderGhost();
      return;
    }
    mapview.showScan(sc, {
      ranks: S.ghostIdx !== null ? core.ranksFor(sc, S.ghostIdx) : undefined,
      selected: S.tab === 'point' ? S.pointIdx : null,
      onPick: pickPoint, fit: !!fit
    });
    mapview.setRankAttribution(!sc.demo);
    renderGhost();
  }

  function renderGhost() {
    var el = $('ghost'); if (!el) return;
    var sc = scan();
    if (S.draft || !sc || S.ghostIdx === null) { el.hidden = true; return; }
    var name = placeName(sc, sc.dict[S.ghostIdx]) || t('pt.unnamed');
    ui.mount(el,
      h('span', null, t('comp.viewing', { name: '' }), h('bdi', { text: name })),
      h('button', { class: 'btn btn-sm', type: 'button', id: 'ghost-back', onclick: function () {
        S.ghostIdx = null; drawMap(false); renderPanel();
      } }, t('comp.back')));
    el.hidden = false;
  }

  function renderLegend() {
    var el = $('legend'); if (!el) return;
    var sc = S.draft ? null : scan();
    if (!sc) { el.hidden = true; return; }
    var depth = sc.depth || 20;
    var pending = sc.points.some(function (p) { return p.rank === null || p.rank === undefined; });
    ui.mount(el,
      h('div', { class: 'legend-title', text: t('legend.title') }),
      legendRows(depth),
      pending ? h('div', { class: 'legend-row' }, h('span', { class: 'swatch pending' }), h('span', { text: t('legend.pending') })) : null);
    el.hidden = false;
  }

  // Rank key rows. Number ranges stay left-to-right in both languages.
  function legendRows(depth) {
    var rows = [[1, '1–3', ''], [2, '4–10', ''], [3, '11–20', '']];
    if (depth > 20) rows.push([4, '21–60', '']);
    rows.push([depth > 20 ? 5 : 4, depth + '+', t('common.notFound')]);
    return rows.map(function (r) {
      return h('div', { class: 'legend-row' }, h('span', { class: 'swatch k' + r[0] }),
        h('bdi', { class: 'num', dir: 'ltr', text: r[1] }), r[2] ? h('span', { text: r[2] }) : null);
    });
  }

  // ── Sidebar, top bar, banner ────────────────────────────────────────────────
  function closeSide() { var app = $('app'); if (app) app.classList.remove('side-open'); }

  function renderSide() {
    var el = $('side'); if (!el) return;
    var s = store.getSettings();
    function nav(view, label, iconName, id) {
      return h('button', { class: 'nav-btn', type: 'button', id: id, 'aria-current': S.view === view ? 'true' : 'false',
        onclick: function () { S.view = view; closeSide(); renderAll(false); } }, ui.icon(iconName), label);
    }
    ui.mount(el,
      h('div', { class: 'brand' }, ui.brandMark(),
        h('div', null, h('div', { class: 'brand-name ltr', dir: 'ltr', text: 'BUZZ Rank Tracker' }), h('div', { class: 'brand-tag', text: t('app.tag') }))),
      h('nav', { class: 'nav' },
        nav('map', t('nav.map'), 'map', 'nav-map'),
        nav('scans', t('nav.scans'), 'list', 'nav-scans'),
        h('button', { class: 'nav-btn', type: 'button', id: 'nav-settings', onclick: function () { closeSide(); openSettings(); } }, ui.icon('settings'), t('nav.settings'))),
      h('div', { class: 'side-head' }, h('span', { text: t('side.businesses') }),
        h('button', { class: 'btn btn-sm', type: 'button', id: 'add-biz', onclick: function () { closeSide(); addBusiness(); } }, ui.icon('plus'), t('side.add'))),
      h('div', { class: 'biz-list', id: 'biz-list' },
        S.businesses.length ? S.businesses.map(function (b) {
          return h('button', { class: 'biz-item', type: 'button', 'aria-current': b.id === S.bizId ? 'true' : 'false',
            onclick: function () { selectBusiness(b.id); } },
            h('span', { class: 'biz-item-dot' }),
            h('span', { class: 'biz-item-text' },
              h('span', { class: 'biz-item-name', style: { display: 'block' } }, h('bdi', { text: b.name })),
              h('span', { class: 'biz-item-sub', style: { display: 'block' } }, h('bdi', { text: b.address || '' }))),
            b.demo ? h('span', { class: 'tag', text: t('badge.demo') }) : null);
        }) : h('div', { class: 'side-empty', text: t('side.empty') })),
      h('div', { class: 'side-foot' },
        h('button', { class: 'btn btn-sm btn-quiet', type: 'button', id: 'lang-toggle', onclick: function () {
          setLanguage(s.uiLang === 'he' ? 'en' : 'he');
        } }, s.uiLang === 'he' ? 'English' : 'עברית')));
  }

  // Under the business's name: its address. A business that shows none has no address
  // to print, so the line says where the app takes it to be, or that it has no point yet.
  function pointLine(b) {
    if (b.address || b.demo || !b.placeId) return h('bdi', { text: b.address || '' });
    if (!hasPoint(b)) {
      return [t('top.point.none'), ' ',
        h('button', { class: 'link-btn', type: 'button', id: 'top-set-point', onclick: function () { editBusiness(b); } }, t('top.point.set'))];
    }
    if (isAreaPoint(b)) return t('top.point.area');
    if (b.pointSource === 'manual') return h('bdi', { text: t('top.point.manual', { label: b.pointLabel || (b.lat.toFixed(5) + ', ' + b.lng.toFixed(5)) }) });
    return '';
  }

  function renderTop() {
    var el = $('topbar'); if (!el) return;
    var b = biz();
    var menuBtn = h('button', { class: 'btn btn-icon btn-quiet topbar-menu', type: 'button', 'aria-label': t('nav.menu'),
      onclick: function () { $('app').classList.toggle('side-open'); } }, ui.icon('menu'));
    if (S.view === 'scans' || !b) {
      ui.mount(el, menuBtn, h('div', { class: 'topbar-title' },
        h('div', { class: 'topbar-name' }, h('span', { class: 'name', text: S.view === 'scans' ? t('scans.title') : t('top.pick') }))));
      return;
    }
    ui.mount(el, menuBtn,
      h('div', { class: 'topbar-title' },
        h('div', { class: 'topbar-name' },
          h('span', { class: 'name' }, h('bdi', { text: b.name })),
          b.demo ? h('span', { class: 'tag', text: t('badge.demo') }) : null,
          b.sab ? h('span', { class: 'tag tag-plain', text: t('biz.sab') }) : null),
        h('div', { class: 'topbar-sub', id: 'topbar-sub' }, pointLine(b))),
      h('button', { class: 'btn btn-icon btn-quiet', type: 'button', id: 'edit-biz', 'aria-label': t('top.edit'), title: t('top.edit'),
        onclick: function () { editBusiness(b); } }, ui.icon('edit')),
      h('button', { class: 'btn btn-primary', type: 'button', id: 'new-scan', onclick: function () { openDraft(b); } }, ui.icon('plus'), t('top.newScan')));
  }

  function renderBanner() {
    var el = $('banner'); if (!el) return;
    if (hasKey()) { el.hidden = true; return; }
    ui.mount(el,
      h('span', { class: 'banner-text', text: t('demo.banner') }),
      h('button', { class: 'btn btn-sm btn-primary', type: 'button', id: 'connect-key', onclick: connectKey }, ui.icon('key'), t('demo.connect')));
    el.hidden = false;
  }

  // ── Progress bar ────────────────────────────────────────────────────────────
  function renderProgress() {
    var el = $('progress'); if (!el) return;
    var cur = scanner.current();
    if (!cur) { el.hidden = true; return; }
    var done = scanner.doneCount(cur), total = cur.points.length;
    var queued = scanner.queued().length;
    var text = S.phase === 'naming' ? t('run.naming') : t('run.scanning', { kw: cur.keyword, done: done, total: total });
    if (queued) text += ' · ' + t('run.queued', { n: queued });
    var fill = el.querySelector('.progress-fill'), label = el.querySelector('.progress-text');
    if (!fill) {
      ui.mount(el,
        h('div', { class: 'progress-body' },
          h('div', { class: 'progress-text', role: 'status' }),
          h('div', { class: 'progress-track' }, h('div', { class: 'progress-fill' }))),
        h('button', { class: 'btn btn-sm', type: 'button', id: 'stop-scan', onclick: function () { scanner.stop(); } }, ui.icon('stop'), t('run.stop')));
      fill = el.querySelector('.progress-fill'); label = el.querySelector('.progress-text');
    }
    label.textContent = text;
    fill.style.width = (total ? Math.round(done / total * 100) : 0) + '%';
    el.hidden = false;
  }

  // ── Results panel ───────────────────────────────────────────────────────────
  function renderPanel() {
    var el = $('panel'); if (!el) return;
    ui.tip(null);
    if (S.draft) { ui.mount(el, draftForm()); return; }
    var b = biz();
    if (!b) {
      ui.mount(el, h('div', { class: 'empty' }, h('p', { text: t('side.empty') }),
        h('button', { class: 'btn btn-primary', type: 'button', onclick: addBusiness }, ui.icon('plus'), t('side.add'))));
      return;
    }
    var sc = scan();
    if (!sc) {
      ui.mount(el, h('div', { class: 'empty' },
        b.demo && hasKey() ? h('p', { class: 'small', text: t('biz.link.note') }) : null,
        h('p', { text: t('res.noScans') }),
        h('button', { class: 'btn btn-primary', type: 'button', id: 'first-scan', onclick: function () { openDraft(b); } }, ui.icon('plus'), t('res.firstScan'))));
      return;
    }
    if (S.tab === 'point' && S.pointIdx !== null) { ui.mount(el, pointView(b, sc)); return; }

    var tabs = [['summary', t('res.tab.summary')], ['competitors', t('res.tab.competitors')], ['points', t('res.tab.points')]];
    var body = S.tab === 'competitors' ? competitorsTab(b, sc) : S.tab === 'points' ? pointsTab(b, sc) : summaryTab(b, sc);
    ui.mount(el,
      scanHead(b, sc),
      scanNotice(sc),
      h('div', { class: 'tabs', role: 'tablist' }, tabs.map(function (tb) {
        return h('button', { class: 'tab', type: 'button', role: 'tab', id: 'tab-' + tb[0], 'aria-selected': S.tab === tb[0] ? 'true' : 'false',
          onclick: function () { S.tab = tb[0]; S.shareOpen = false; renderPanel(); } }, tb[1]);
      })),
      h('div', { class: 'panel-pad', role: 'tabpanel' }, body),
      panelActions(b, sc));
  }

  function scanHead(b, sc) {
    var list = scansOf(b.id);
    return h('div', { class: 'panel-head' },
      h('label', { class: 'sr-only', for: 'scan-select', text: t('res.scanSelect') }),
      h('select', { class: 'select', id: 'scan-select', onchange: function (e) { openScan(e.target.value); } },
        list.map(function (s) {
          var label = s.keyword + ' · ' + i18n.fmtDate(s.completedAt || s.createdAt) + ' · ' + s.gridSize + '×' + s.gridSize +
            (s.status !== 'done' ? ' · ' + t('scans.status.' + s.status) : '');
          return h('option', { value: s.id, selected: s.id === sc.id }, label);
        })),
      h('div', { class: 'panel-meta', style: { 'margin-top': '8px' } }, metaLine(sc)),
      h('div', { class: 'panel-meta' }, t('res.center', { label: '' }), h('bdi', { text: centerLabel(sc) })));
  }

  // Which quota stopped a scan: 'day', 'minute', or '' (another reason, or Google did not say).
  function quotaStop(sc) {
    var e = sc.error;
    return e && e.kind === 'quota' ? (e.scope || core.quotaScope(e.message)) : '';
  }
  // Why a scan stopped on an error, in words. A used-up daily quota says when it starts over.
  function stopText(sc) {
    var scope = quotaStop(sc);
    if (scope === 'day') {
      var stopped = new Date(sc.stoppedAt || sc.createdAt);
      var reset = core.nextQuotaReset(stopped);
      // Resumable again: the quota has started over, or the key has worked since
      // (it was upgraded to a billing account, or replaced).
      var day = store.getDay();
      var open = Date.now() >= reset.getTime() || (!day.usedUp && day.okAt > stopped.getTime());
      return open ? t('run.quota.dayOver') : t('run.quota.day', { when: i18n.fmtWhen(reset) });
    }
    if (scope === 'minute') return t('run.quota.minute');
    return dialogs.errText(sc.error || { kind: sc.note });
  }

  function scanNotice(sc) {
    if (sc.status === 'done' || sc.status === 'running') return null;
    if (sc.status === 'queued') return h('div', { class: 'notice' }, t('run.queuedNote'));
    var done = scanner.doneCount(sc), total = sc.points.length;
    var text;
    if (sc.note === 'canceled') text = t('run.incomplete.canceled', { done: done, total: total });
    else if (sc.note === 'interrupted') text = t('run.incomplete.interrupted', { done: done, total: total });
    else if (sc.note === 'failed') text = t('run.incomplete.failed', { done: done, total: total });
    else text = stopText(sc);
    // What this key has allowed in a day, once that has been measured.
    var limit = quotaStop(sc) === 'day' ? store.getDay().limit : null;
    return h('div', { class: 'notice notice-warn', id: 'scan-notice' },
      h('span', { text: text }),
      limit ? h('span', { class: 'notice-sub', id: 'quota-limit',
        text: t('run.quota.limit', { n: i18n.fmtNum(limit) }) + ' ' + t('run.quota.raise') }) : null,
      h('button', { class: 'btn btn-sm', type: 'button', id: 'resume-scan', onclick: function () { resumeScan(sc); } }, ui.icon('play'), t('run.resume')));
  }

  // The scan to compare with: the last earlier one of the same search term over the same
  // grid. A scan around another centre, or with another size or spacing, is not comparable.
  function previousScan(sc) {
    var key = core.normKeyword(sc.keyword), me = when(sc);
    return S.scans.filter(function (s) {
      return s.businessId === sc.businessId && s.id !== sc.id && s.status === 'done' &&
        core.normKeyword(s.keyword) === key && core.sameGrid(s, sc) && when(s) < me && s.summary && s.summary.avg !== null;
    }).sort(function (a, b) { return when(b) - when(a); })[0] || null;
  }

  function summaryTab(b, sc) {
    var st = core.scanStats(sc), depth = sc.depth || 20;
    if (!st.n) return h('p', { class: 'small', text: sc.status === 'queued' ? t('run.queuedNote') : t('res.noData') });

    var prev = sc.status === 'done' ? previousScan(sc) : null;
    var change = null;
    if (prev) {
      var d = Math.round((prev.summary.avg - st.avg) * 10) / 10;
      change = d > 0 ? t('res.change.better', { d: i18n.fmtNum(d, 1) }) : d < 0 ? t('res.change.worse', { d: i18n.fmtNum(-d, 1) }) : t('res.change.same');
    }

    // rank spread
    var missClass = depth > 20 ? 5 : 4;
    var parts = [];
    st.classes.forEach(function (count, i) {
      if (!count) return;
      var k = i + 1;
      var label = k === missClass ? t('res.class.miss', { d: depth }) : t('res.class.' + k);
      parts.push({ k: k, count: count, label: label });
    });
    var seg = h('div', { class: 'seg', role: 'img', 'aria-label': parts.map(function (p) { return p.label + ': ' + p.count; }).join(', ') },
      parts.map(function (p) {
        var share = p.count / st.n;
        return h('div', { class: 'seg-part k' + p.k, style: { flex: p.count + ' 1 0' }, title: p.label + ': ' + p.count },
          share >= 0.1 ? String(p.count) : '');
      }));
    var legend = h('div', { class: 'seg-legend' }, parts.map(function (p) {
      return h('span', null, h('span', { class: 'swatch k' + p.k }), p.label + ' · ', h('span', { class: 'num', text: String(p.count) }));
    }));

    return [
      h('div', { class: 'hero' },
        h('div', { class: 'hero-num', id: 'avg-rank', text: i18n.fmtNum(st.avg, 1) }),
        h('div', { class: 'hero-side' },
          h('div', { class: 'hero-label' }, h('span', { class: 'swatch k' + classOfAvg(st.avg) }), t('res.avg')),
          change ? h('div', { class: 'hero-change', text: change }) : null)),
      h('p', { class: 'hero-note', text: t('res.avg.note', { n: st.n, miss: depth + 1 }) }),
      h('div', { class: 'tiles' },
        tile(i18n.fmtPct(st.top3 / st.n), t('res.top3'), t('res.of', { a: st.top3, b: st.n })),
        tile(i18n.fmtPct(st.found / st.n), t('res.found'), t('res.of', { a: st.found, b: st.n })),
        tile(st.avgFound === null ? '–' : i18n.fmtNum(st.avgFound, 1), t('res.avgFound'), '')),
      h('div', { class: 'block' }, h('div', { class: 'block-title', text: t('res.dist') }), seg, legend),
      trendBlock(b, sc),
      h('p', { class: 'source' }, sc.demo ? h('span', { class: 'tag', text: t('demo.scanNote') }) : t('res.source.google'))
    ];
  }

  function tile(value, label, sub) {
    return h('div', { class: 'tile' },
      h('div', { class: 'tile-value', text: value }),
      h('div', { class: 'tile-label', text: label }),
      sub ? h('div', { class: 'tile-sub num', text: sub }) : null);
  }

  function trendBlock(b, sc) {
    var key = core.normKeyword(sc.keyword);
    var hist = S.scans.filter(function (s) {
      return s.businessId === b.id && core.normKeyword(s.keyword) === key && core.sameGrid(s, sc) && s.summary && s.summary.avg !== null &&
        (s.status === 'done' || s.id === sc.id);
    }).sort(function (a, c) { return when(a) - when(c); });
    var block = h('div', { class: 'block' }, h('div', { class: 'block-title', text: t('res.trend') }));
    if (hist.length < 2) { block.appendChild(h('div', { class: 'block-sub', text: t('res.trend.need') })); return block; }
    block.appendChild(h('div', { class: 'block-sub', text: t('res.trend.sub', { kw: sc.keyword }) }));
    var holder = h('div', { class: 'chart' });
    var items = hist.map(function (s) {
      var avg = Math.round(s.summary.avg * 10) / 10;
      return {
        id: s.id, t: when(s), avg: avg, now: s.id === sc.id,
        short: i18n.fmtShortDate(s.completedAt || s.createdAt),
        tip: t('res.trend.tip', { date: i18n.fmtDate(s.completedAt || s.createdAt), avg: i18n.fmtNum(avg, 1) })
      };
    });
    charts.trend(holder, items, {
      label: t('res.trend.sub', { kw: sc.keyword }) + ' ' + t('res.trend.axis'),
      fmt: function (v) { return i18n.fmtNum(v, 1); },
      tip: ui.tip,
      onPick: function (id) { if (id !== S.scanId) openScan(id); }
    });
    block.appendChild(holder);
    return block;
  }

  function competitorsTab(b, sc) {
    var comp = core.competitors(sc);
    if (!comp.rows.length) return h('p', { class: 'small', text: t('comp.none') });
    function nameOf(r) { return r.isTarget ? b.name : (placeName(sc, r.placeId) || t('pt.unnamed')); }
    var top = comp.rows.filter(function (r) { return r.top3 > 0; }).slice(0, 8);
    var bars = top.length ? h('div', { class: 'bars' }, top.map(function (r) {
      return h('div', { class: 'bar-row' },
        h('div', { class: 'bar-name' + (r.isTarget ? ' you' : '') }, h('bdi', { text: nameOf(r) }),
          r.isTarget ? [' ', h('span', { class: 'tag', text: t('pt.you') })] : null),
        h('div', { class: 'bar-track' }, h('div', { class: 'bar-fill' + (r.isTarget ? ' you' : ''), style: { width: Math.max(1, Math.round(r.top3Pct * 100)) + '%' } })),
        h('div', { class: 'bar-value num', text: i18n.fmtPct(r.top3Pct) }));
    })) : null;

    var LIMIT = 25;
    var rows = comp.rows.slice(0, LIMIT);
    // Real business names run long, so the name gets a line of its own above the
    // numbers ("stack"). The roles keep it a table for screen readers.
    var table = h('div', { class: 'table-wrap' }, h('table', { class: 'data stack', id: 'comp-table', role: 'table' },
      h('thead', { role: 'rowgroup' }, h('tr', { role: 'row' },
        h('th', { role: 'columnheader', text: t('comp.col.name') }), h('th', { class: 'n', role: 'columnheader', text: t('comp.col.avg') }),
        h('th', { class: 'n', role: 'columnheader', text: t('comp.col.app') }), h('th', { class: 'n', role: 'columnheader', text: t('comp.col.top3') }),
        h('th', { class: 'n', role: 'columnheader', text: t('comp.col.rating') }))),
      h('tbody', { role: 'rowgroup' }, rows.map(function (r) {
        var info = S.places[r.placeId] || {};
        var name = nameOf(r);
        return h('tr', { role: 'row', class: (r.isTarget ? 'you' : '') + (S.ghostIdx === r.idx ? ' sel' : '') },
          h('td', { role: 'cell' }, r.isTarget ? h('strong', null, h('bdi', { text: name })) :
            h('button', { class: 'link-btn', type: 'button', title: t('comp.show', { name: name }),
              onclick: function () { S.ghostIdx = r.idx; drawMap(false); renderPanel(); } }, h('bdi', { text: name }))),
          h('td', { class: 'n', role: 'cell', text: i18n.fmtNum(r.avgRank, 1) }),
          h('td', { class: 'n', role: 'cell', text: r.appearances + '/' + comp.points }),
          h('td', { class: 'n', role: 'cell', text: i18n.fmtPct(r.top3Pct) }),
          h('td', { class: 'n', role: 'cell' }, typeof info.rating === 'number'
            ? h('bdi', { dir: 'ltr', text: i18n.fmtNum(info.rating, 1) + (typeof info.reviews === 'number' ? ' · ' + i18n.fmtNum(info.reviews) : '') })
            : '–'));
      }))));

    return [
      h('div', { class: 'block-title', text: t('comp.title') }),
      h('div', { class: 'block-sub', text: t('comp.sub') }),
      bars,
      h('div', { class: 'block' }, h('div', { class: 'block-title', text: t('comp.table') }), table,
        comp.rows.length > LIMIT ? h('p', { class: 'attrib', text: t('comp.more', { n: comp.rows.length - LIMIT }) }) : null),
      sc.namesCapped ? h('p', { class: 'attrib', text: t('err.cap') }) : null,
      !sc.demo ? h('p', { class: 'attrib', text: t('comp.attrib') }) : h('p', { class: 'attrib' }, h('span', { class: 'tag', text: t('demo.scanNote') }))
    ];
  }

  function whereText(sc, p) {
    var d = core.haversineKm(sc.center.lat, sc.center.lng, p.lat, p.lng);
    var sector = core.compassSector(sc.center.lat, sc.center.lng, p.lat, p.lng);
    if (sector < 0 || d < 0.01) return t('pt.where.center');
    return t('pt.where', { d: i18n.fmtDistance(d), dir: t('dir.' + sector) });
  }

  function pointsTab(b, sc) {
    var depth = sc.depth || 20;
    var ranks = S.ghostIdx !== null ? core.ranksFor(sc, S.ghostIdx) : core.targetRanks(sc);
    return h('div', { class: 'table-wrap', style: { 'margin-top': '0' } }, h('table', { class: 'data', id: 'points-table' },
      h('thead', null, h('tr', null,
        h('th', { text: t('pts.col.point') }), h('th', { text: t('pts.col.where') }), h('th', { class: 'n', text: t('pts.col.rank') }))),
      h('tbody', null, sc.points.map(function (p, i) {
        var rk = ranks[i];
        return h('tr', { class: 'clickable', tabindex: '0', onclick: function () { pickPoint(i); },
          onkeydown: function (e) { if (e.key === 'Enter') pickPoint(i); } },
          h('td', { class: 'num', text: (p.r + 1) + ', ' + (p.c + 1) }),
          h('td', { text: whereText(sc, p) }),
          h('td', { class: 'n' }, rk === null || rk === undefined ? t('pts.pending') :
            h('span', { style: { display: 'inline-flex', 'align-items': 'center', gap: '8px' } },
              h('span', { class: 'swatch k' + core.rankClass(rk, depth) }), core.rankLabel(rk, depth))));
      }))));
  }

  function pointView(b, sc) {
    var p = sc.points[S.pointIdx], depth = sc.depth || 20;
    var rank = p.rank;
    var mapsUrl = 'https://www.google.com/maps/search/' + encodeURIComponent(sc.keyword) + '/@' + p.lat + ',' + p.lng + ',14z?hl=' + encodeURIComponent(sc.lang || 'he');
    var kids = [
      h('button', { class: 'back', type: 'button', id: 'point-back', onclick: function () {
        S.tab = 'summary'; S.pointIdx = null; renderPanel(); mapview.select(null);
      } }, ui.icon('back', 'flip'), t('pt.back')),
      h('h2', { class: 'panel-title', style: { 'margin-top': '10px' }, text: t('pt.title') }),
      h('div', { class: 'panel-meta' }, whereText(sc, p), ' · ', h('span', { class: 'num ltr', dir: 'ltr', text: p.lat.toFixed(4) + ', ' + p.lng.toFixed(4) }))
    ];
    if (rank === null || rank === undefined) {
      kids.push(h('p', { class: 'small', style: { 'margin-top': '14px' }, text: t('pt.pending') }));
      return h('div', { class: 'panel-pad' }, kids);
    }
    kids.push(h('div', { class: 'pt-rank' },
      h('div', { class: 'disc flat k' + core.rankClass(rank, depth) + (rank > 0 ? '' : ' plus'), text: core.rankLabel(rank, depth) }),
      h('span', { text: rank > 0 ? t('pt.rank', { r: rank }) : t('pt.rank.miss', { d: depth }) })));
    if (!sc.demo) {
      kids.push(h('p', { style: { 'margin-top': '10px' } },
        h('a', { class: 'btn btn-sm', href: mapsUrl, target: '_blank', rel: 'noopener' }, t('pt.openMaps'), ui.icon('external'))));
    }
    if (p.ids && sc.dict.length) {
      kids.push(h('ol', { class: 'pt-list', id: 'point-list' }, p.ids.slice(0, core.LIST_DEPTH).map(function (idx, pos) {
        var id = sc.dict[idx];
        var info = S.places[id] || {};
        var you = idx === sc.targetIdx;
        var name = you ? b.name : (info.name || t('pt.unnamed'));
        var link = '';
        if (!sc.demo && id) {
          link = /^https:\/\//.test(info.uri || '') ? info.uri : 'https://www.google.com/maps/place/?q=place_id:' + encodeURIComponent(id);
        }
        var sub = [];
        if (typeof info.rating === 'number') sub.push('★ ' + i18n.fmtNum(info.rating, 1));
        if (typeof info.reviews === 'number') sub.push(t('pt.reviews', { n: i18n.fmtNum(info.reviews) }));
        if (info.address) sub.push(info.address);
        return h('li', { class: 'pt-item' + (you ? ' you' : '') },
          h('div', { class: 'pt-pos', text: String(pos + 1) }),
          h('div', null,
            h('div', { class: 'pt-name' },
              link ? h('a', { href: link, target: '_blank', rel: 'noopener' }, h('bdi', { text: name })) : h('bdi', { text: name }),
              you ? [' ', h('span', { class: 'tag', text: t('pt.you') })] : null),
            sub.length ? h('div', { class: 'pt-sub' }, h('bdi', { text: sub.join(' · ') })) : null));
      })));
      kids.push(sc.demo ? h('p', { class: 'attrib' }, h('span', { class: 'tag', text: t('demo.scanNote') })) : h('p', { class: 'attrib', text: t('comp.attrib') }));
    }
    return h('div', { class: 'panel-pad' }, kids);
  }

  function panelActions(b, sc) {
    var busy = sc.status === 'running' || sc.status === 'queued';
    var menu = h('div', { class: 'menu' },
      h('button', { class: 'btn btn-sm', type: 'button', id: 'share-btn', 'aria-haspopup': 'true', 'aria-expanded': S.shareOpen ? 'true' : 'false',
        onclick: function () { S.shareOpen = !S.shareOpen; renderPanel(); } }, ui.icon('share'), t('res.share')),
      S.shareOpen ? h('div', { class: 'menu-list', role: 'menu' },
        h('button', { class: 'menu-item', type: 'button', role: 'menuitem', id: 'share-image', onclick: function () { S.shareOpen = false; renderPanel(); shareImage(b, sc); } }, t('res.share.image')),
        h('button', { class: 'menu-item', type: 'button', role: 'menuitem', id: 'share-link', onclick: function () { S.shareOpen = false; renderPanel(); shareLink(b, sc); } }, t('res.share.link')),
        h('button', { class: 'menu-item', type: 'button', role: 'menuitem', id: 'share-print', onclick: function () { S.shareOpen = false; renderPanel(); sharePrint(b, sc); } }, t('res.share.print'))) : null);
    return h('div', { class: 'panel-actions' },
      h('button', { class: 'btn btn-sm', type: 'button', id: 'rescan', disabled: busy, onclick: function () { rescan(b, sc); } }, ui.icon('refresh'), t('res.rescan')),
      menu,
      h('button', { class: 'btn btn-sm btn-quiet btn-danger', type: 'button', id: 'delete-scan', disabled: sc.status === 'running', onclick: function () { deleteScan(sc); } }, ui.icon('trash'), t('res.delete')));
  }

  // ── New-scan form ───────────────────────────────────────────────────────────
  // Where the map opens while a business has no point and no centre has been chosen yet.
  var REGION_VIEWS = { IL: [31.6, 34.9, 8], US: [39.5, -98.35, 4] };

  function openDraft(b) {
    var last = scansOf(b.id)[0];
    var point = hasPoint(b);
    var recent = (b.centers || [])[0];
    var center;
    // A point given to the business after its last scan: the next scan opens around it,
    // not around wherever the last one happened to be.
    var moved = point && last && b.pointAt && String(b.pointAt) > String(last.createdAt);
    if (last && !moved) center = { lat: last.center.lat, lng: last.center.lng, label: last.center.label, isBiz: false };
    else if (point) center = { lat: b.lat, lng: b.lng, label: '', isBiz: true };
    else if (recent) center = { lat: recent.lat, lng: recent.lng, label: recent.label, isBiz: false };
    else center = null; // no point on the map and nothing chosen before: the person picks one
    if (last && point && Math.abs(last.center.lat - b.lat) < 1e-6 && Math.abs(last.center.lng - b.lng) < 1e-6) { center.isBiz = true; center.label = ''; }
    // A business whose Maps link showed a wide area (a service area) starts with a
    // spacing that covers it; 1 km around the middle of a 100 km area says little.
    var wide = !last && point ? core.suggestSpacingKm(b.spanKm, 7, SPACINGS) : null;
    S.draft = {
      bizId: b.id,
      keywords: [],
      center: center,
      gridSize: last ? last.gridSize : 7,
      spacingKm: last ? last.spacingKm : (wide || 1),
      spacingFromSpan: !!wide,
      radius: 'auto',
      depth: 20,
      geo: null, geoMsg: '', error: ''
    };
    S.shareOpen = false;
    renderPanel(); drawMap(true); renderLegend();
    if (!center) {
      var view = REGION_VIEWS[b.region];
      if (view) mapview.setView(view[0], view[1], view[2]);
    }
  }

  function closeDraft() {
    S.draft = null;
    renderPanel(); drawMap(true); renderLegend();
  }

  // The centre pin was dragged, or the map was clicked while no centre was set.
  function onDraftPinMoved(ll) {
    if (!S.draft) return;
    var first = !S.draft.center;
    S.draft.center = { lat: ll.lat, lng: ll.lng, label: t('scan.center.custom'), isBiz: false };
    S.draft.geo = null; S.draft.geoMsg = ''; S.draft.error = '';
    renderPanel(); drawMap(first);
  }

  function draftForm() {
    var d = S.draft, b = bizById(d.bizId);
    var demo = !b.placeId;
    var points = d.gridSize * d.gridSize;
    var extent = Math.round(d.spacingKm * (d.gridSize - 1) * 10) / 10;
    var requests = points * (d.depth > 20 ? 3 : 1);
    // A key with a small daily quota (Google's demo keys): say so before the scan
    // starts, not after it stops halfway. Each keyword is a scan of its own.
    var quotaNote = '';
    if (!demo) {
      var day = store.getDay();
      var need = requests * Math.max(1, d.keywords.length);
      var when = i18n.fmtWhen(core.nextQuotaReset());
      if (day.usedUp) quotaNote = t('scan.quota.usedUp', { when: when });
      else if (day.limit && need > day.limit - day.n) {
        quotaNote = t('scan.quota.short', { need: i18n.fmtNum(need), limit: i18n.fmtNum(day.limit), left: i18n.fmtNum(Math.max(0, day.limit - day.n)), when: when });
      }
    }

    var chips = ui.chipInput({ id: 'scan-kw', values: d.keywords, placeholder: t('scan.keywords.ph'),
      onChange: function () { d.error = ''; drawSuggest(); } });
    var suggest = h('div', { class: 'chips', style: { 'margin-top': '6px' } });
    function drawSuggest() {
      var options = (b.keywords || []).filter(function (k) {
        return !d.keywords.some(function (x) { return core.normKeyword(x) === core.normKeyword(k); });
      });
      ui.mount(suggest, options.map(function (k) {
        return h('button', { class: 'chip chip-btn', type: 'button', onclick: function () { d.keywords.push(k); chips.redraw(); drawSuggest(); } }, '+ ', h('bdi', { text: k }));
      }));
      suggest.hidden = !options.length;
    }
    drawSuggest();

    function setCenter(c) { d.center = c; d.geo = null; d.geoMsg = ''; d.error = ''; renderPanel(); drawMap(true); }
    var point = hasPoint(b);
    var c0 = d.center; // null until a centre is chosen for a business with no point on the map
    function sameSpot(c) { return !!c0 && Math.abs(c.lat - c0.lat) < 1e-6 && Math.abs(c.lng - c0.lng) < 1e-6; }
    var geoInput = h('input', { class: 'input', id: 'scan-center-q', type: 'text', maxlength: '2000', placeholder: t('scan.center.search.ph') });
    function runGeo() {
      var q = geoInput.value.trim(); if (!q) return;
      d.geoMsg = '';
      geo.search(q, i18n.getLang()).then(function (rows) {
        if (!S.draft) return;
        if (!rows.length) { d.geo = null; d.geoMsg = t('scan.center.none'); renderPanel(); return; }
        if (rows.length === 1) { setCenter({ lat: rows[0].lat, lng: rows[0].lng, label: rows[0].label, isBiz: false }); return; }
        d.geo = rows; renderPanel();
      }, function () { if (S.draft) { d.geoMsg = t('scan.center.none'); renderPanel(); } });
    }
    geoInput.addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); runGeo(); } });

    var recents = (b.centers || []).slice(0, 6);

    function selectOf(id, values, current, fmt, onPick) {
      return h('select', { class: 'select', id: id, onchange: function (e) { onPick(e.target.value); } },
        values.map(function (v) { return h('option', { value: String(v), selected: String(v) === String(current) }, fmt(v)); }));
    }

    return h('div', { class: 'panel-pad', id: 'draft-form' },
      h('div', { class: 'form-title' },
        h('h2', { class: 'panel-title', text: t('scan.new.title') }),
        h('button', { class: 'btn btn-icon btn-quiet', type: 'button', 'aria-label': t('scan.cancel'), onclick: closeDraft }, ui.icon('close'))),

      S.businesses.length > 1 ? h('div', { class: 'field' },
        h('label', { class: 'field-label', for: 'scan-biz', text: t('scan.business') }),
        h('select', { class: 'select', id: 'scan-biz', onchange: function (e) {
          var nb = bizById(e.target.value); S.bizId = nb.id; S.scanId = latestScanId(nb.id); openDraft(nb); renderSide(); renderTop();
        } }, S.businesses.map(function (x) { return h('option', { value: x.id, selected: x.id === b.id }, x.name); }))) : null,

      h('div', { class: 'field' },
        h('label', { class: 'field-label', for: 'scan-kw', text: t('scan.keywords') }),
        chips.el, suggest,
        h('div', { class: 'field-hint', text: t('scan.keywords.hint') })),

      h('div', { class: 'field' },
        h('span', { class: 'field-label', id: 'center-label', text: t('scan.center') }),
        !c0 ? h('div', { class: 'msg msg-info', id: 'center-needed', style: { 'margin-top': '0' } },
          wideArea(b) ? t('scan.center.wide', { n: i18n.fmtNum(Math.round(b.area.spanKm)) }) : t('scan.center.needed'), ' ',
          b.placeId ? h('button', { class: 'link-btn', type: 'button', id: 'set-biz-point', onclick: function () { setBusinessPoint(b); } }, t('scan.center.setPoint')) : null) : null,
        h('div', { class: 'chips', role: 'group', 'aria-labelledby': 'center-label' },
          point ? h('button', { class: 'chip chip-btn', type: 'button', id: 'center-biz', 'aria-pressed': c0 && c0.isBiz ? 'true' : 'false',
            onclick: function () { setCenter({ lat: b.lat, lng: b.lng, label: '', isBiz: true }); } }, pointName(b)) : null,
          recents.map(function (c) {
            var on = !!c0 && !c0.isBiz && sameSpot(c);
            return h('button', { class: 'chip chip-btn', type: 'button', 'aria-pressed': on ? 'true' : 'false',
              onclick: function () { setCenter({ lat: c.lat, lng: c.lng, label: c.label, isBiz: false }); } }, h('bdi', { text: c.label }));
          }),
          c0 && !c0.isBiz && !recents.some(sameSpot)
            ? h('span', { class: 'chip chip-btn', 'aria-pressed': 'true' }, h('bdi', { text: c0.label || t('scan.center.custom') })) : null),
        h('div', { class: 'row', style: { 'margin-top': '6px' } }, geoInput,
          h('button', { class: 'btn', type: 'button', id: 'scan-center-go', onclick: runGeo }, t('scan.center.search'))),
        d.geo ? h('ul', { class: 'geo-results', id: 'geo-results' }, d.geo.map(function (r) {
          return h('li', null, h('button', { type: 'button', onclick: function () { setCenter({ lat: r.lat, lng: r.lng, label: r.label, isBiz: false }); } }, h('bdi', { text: r.label })));
        })) : null,
        d.geoMsg ? h('div', { class: 'field-error', text: d.geoMsg }) : null,
        c0 && c0.isBiz && isAreaPoint(b) ? h('div', { class: 'field-hint', id: 'sab-hint', text: t('scan.center.sab') }) : null,
        // The business has no point of its own yet: the centre chosen here can become it.
        !point && b.placeId && c0 && !c0.isBiz ? h('div', { class: 'field-hint', id: 'keep-point' }, t('scan.center.noPoint'), ' ',
          h('button', { class: 'link-btn', type: 'button', id: 'keep-biz-point', onclick: function () { keepAsBusinessPoint(b, c0); } }, t('scan.center.keep'))) : null,
        c0 ? h('div', { class: 'field-hint', text: t('scan.center.drag') }) : null),

      h('div', { class: 'row-2' },
        h('div', { class: 'field' },
          h('label', { class: 'field-label', for: 'scan-grid', text: t('scan.grid') }),
          selectOf('scan-grid', GRID_SIZES, d.gridSize, function (v) { return v + '×' + v; },
            function (v) { d.gridSize = parseInt(v, 10); renderPanel(); drawMap(true); })),
        h('div', { class: 'field' },
          h('label', { class: 'field-label', for: 'scan-spacing', text: t('scan.spacing') }),
          selectOf('scan-spacing', SPACINGS, d.spacingKm, function (v) { return i18n.fmtDistance(v); },
            function (v) { d.spacingKm = parseFloat(v); d.spacingFromSpan = false; renderPanel(); drawMap(true); }))),
      d.spacingFromSpan ? h('div', { class: 'field-hint', id: 'span-hint', style: { 'margin-top': '-6px', 'margin-bottom': '12px' },
        text: t('scan.spacing.span', { n: i18n.fmtNum(Math.round(b.spanKm)) }) }) : null,

      h('div', { class: 'plan', id: 'scan-plan' },
        h('strong', { text: t('scan.summary', { n: points, w: i18n.fmtNum(extent, extent % 1 ? 1 : 0) }) }),
        h('div', { text: demo ? t('scan.cost.demo') : t('scan.cost.real', { n: requests }) }),
        quotaNote ? h('div', { class: 'plan-warn', id: 'quota-note', text: quotaNote }) : null),

      h('details', { class: 'adv', open: d.advOpen, ontoggle: function (e) { d.advOpen = e.target.open; } },
        h('summary', { text: t('scan.advanced') }),
        h('div', { class: 'field' },
          h('label', { class: 'field-label', for: 'scan-radius', text: t('scan.radius') }),
          selectOf('scan-radius', ['auto'].concat(RADII), d.radius, function (v) {
            return v === 'auto' ? t('scan.radius.auto', { r: i18n.fmtDistance(core.autoRadiusM(d.spacingKm) / 1000) }) : i18n.fmtDistance(v / 1000);
          }, function (v) { d.radius = v === 'auto' ? 'auto' : parseInt(v, 10); })),
        h('div', { class: 'field', style: { 'margin-bottom': '0' } },
          h('label', { class: 'field-label', for: 'scan-depth', text: t('scan.depth') }),
          selectOf('scan-depth', [20, 60], d.depth, function (v) { return t('scan.depth.' + v); },
            function (v) { d.depth = parseInt(v, 10); renderPanel(); }))),

      d.error ? h('div', { class: 'msg msg-err', id: 'draft-error', style: { 'margin-bottom': '12px', 'margin-top': '0' }, text: d.error }) : null,
      !demo && !hasKey() ? h('div', { class: 'msg msg-info', style: { 'margin-bottom': '12px', 'margin-top': '0' } }, t('scan.needKey'), ' ',
        h('button', { class: 'link-btn', type: 'button', onclick: connectKey }, t('demo.connect'))) : null,

      h('button', { class: 'btn btn-primary btn-block', type: 'button', id: 'start-scan', disabled: !demo && !hasKey(),
        onclick: function () { chips.commit(); startScans(); } }, ui.icon('play'), t('scan.start')));
  }

  function startScans() {
    var d = S.draft, b = bizById(d.bizId);
    if (!d.keywords.length) { d.error = t('scan.needKeyword'); renderPanel(); return; }
    if (b.placeId && !hasKey()) { d.error = t('scan.needKey'); renderPanel(); return; }
    if (!d.center) {
      d.error = t('scan.needCenter'); renderPanel();
      var q = $('scan-center-q'); if (q) q.focus();
      return;
    }
    var center = { lat: d.center.lat, lng: d.center.lng, label: d.center.isBiz ? '' : (d.center.label || t('scan.center.custom')) };
    var busy = scanner.isBusy();
    var scans = d.keywords.map(function (kw) {
      return makeScan(b, kw, {
        center: center, gridSize: d.gridSize, spacingKm: d.spacingKm,
        radiusM: d.radius === 'auto' ? core.autoRadiusM(d.spacingKm) : d.radius, depth: d.depth
      });
    });
    // remember the search terms and a named custom centre for next time
    var changed = false;
    d.keywords.forEach(function (kw) {
      if (!(b.keywords || []).some(function (x) { return core.normKeyword(x) === core.normKeyword(kw); })) { b.keywords = (b.keywords || []).concat([kw]); changed = true; }
    });
    if (!d.center.isBiz && d.center.label && d.center.label !== t('scan.center.custom')) {
      var rest = (b.centers || []).filter(function (c) { return !(Math.abs(c.lat - center.lat) < 1e-6 && Math.abs(c.lng - center.lng) < 1e-6); });
      b.centers = [{ label: d.center.label, lat: center.lat, lng: center.lng }].concat(rest).slice(0, 6);
      changed = true;
    }
    var saveBiz = changed ? store.put('businesses', b) : Promise.resolve();
    saveBiz.then(function () { return store.putMany('scans', scans); }).then(function () {
      scans.forEach(function (s) { S.scans.push(s); });
      S.draft = null; S.bizId = b.id; S.scanId = scans[0].id; S.tab = 'summary'; S.pointIdx = null; S.ghostIdx = null; S.places = {};
      renderAll(true);
      if (busy) ui.toast(t('scan.busy'));
      scans.forEach(function (s) { scanner.enqueue(s.id); });
    });
  }

  function rescan(b, sc) {
    var fresh = makeScan(b, sc.keyword, { center: sc.center, gridSize: sc.gridSize, spacingKm: sc.spacingKm, radiusM: sc.radiusM, depth: sc.depth });
    if (b.placeId && !hasKey()) { connectKey(); return; }
    var busy = scanner.isBusy();
    store.put('scans', fresh).then(function () {
      S.scans.push(fresh); S.scanId = fresh.id; S.tab = 'summary'; S.pointIdx = null; S.ghostIdx = null; S.places = {};
      renderAll(true);
      if (busy) ui.toast(t('scan.busy'));
      scanner.enqueue(fresh.id);
    });
  }

  function resumeScan(sc) {
    if (!sc.demo && !hasKey()) { connectKey(); return; }
    sc.status = 'queued';
    store.put('scans', sc).then(function () { renderPanel(); scanner.enqueue(sc.id); });
  }

  function deleteScan(sc) {
    ui.confirm({ title: t('res.delete'), text: t('res.delete.confirm'), danger: true }).then(function (yes) {
      if (!yes) return;
      store.remove('scans', sc.id).then(function () {
        S.scans = S.scans.filter(function (s) { return s.id !== sc.id; });
        S.scanId = latestScanId(S.bizId); S.pointIdx = null; S.ghostIdx = null; S.tab = 'summary';
        return loadPlaces(scan());
      }).then(function () { renderAll(true); });
    });
  }

  // ── Sharing ─────────────────────────────────────────────────────────────────
  // What goes on a report image: the title, two lines of context, headline numbers and the rank key.
  function imageInfo(b, sc) {
    var st = core.scanStats(sc), depth = sc.depth || 20, lang = i18n.getLang();
    function iso(txt) { return '\u2066' + txt + '\u2069'; }
    var legend = [{ k: 1, label: iso('1–3') }, { k: 2, label: iso('4–10') }, { k: 3, label: iso('11–20') }];
    if (depth > 20) legend.push({ k: 4, label: iso('21–60') });
    legend.push({ k: depth > 20 ? 5 : 4, label: iso(depth + '+') + ' ' + t('common.notFound') });
    var ghostName = S.ghostIdx !== null ? (placeName(sc, sc.dict[S.ghostIdx]) || t('pt.unnamed')) : '';
    var gst = S.ghostIdx !== null ? core.statsFromRanks(core.ranksFor(sc, S.ghostIdx), depth) : st;
    return {
      rtl: i18n.dir() === 'rtl',
      title: (ghostName || b.name) + ' · ' + t('fmt.quote', { s: sc.keyword }),
      lines: [
        metaLine(sc) + ' · ' + t('res.center', { label: centerLabel(sc) }),
        i18n.fmtDate(sc.completedAt || sc.createdAt, lang) + ' · ' + (sc.demo ? t('demo.scanNote') : t('res.source.google'))
      ],
      stats: gst.n ? [
        { value: i18n.fmtNum(gst.avg, 1), label: t('res.avg') },
        { value: i18n.fmtPct(gst.top3 / gst.n), label: t('res.top3') },
        { value: gst.found + '/' + gst.n, label: t('res.found') }
      ] : [],
      legend: legend,
      footer: t('rep.made')
    };
  }

  function shareImage(b, sc) {
    mapview.exportImage(imageInfo(b, sc)).then(function (blob) {
      var safe = (b.name + '-' + sc.keyword).replace(/[\\/:*?"<>|]+/g, ' ').trim().slice(0, 80);
      ui.download(blob, safe + '-' + String(sc.completedAt || sc.createdAt).slice(0, 10) + '.png');
    }, function () { ui.toast(t('res.share.imageFail'), 5000); });
  }

  // Printing a live map is unreliable, so the printed page is the same image as the download.
  function sharePrint(b, sc) {
    var img = $('print-img');
    mapview.exportImage(imageInfo(b, sc)).then(function (blob) {
      var url = URL.createObjectURL(blob);
      function cleanup() {
        document.body.classList.remove('print-image');
        window.removeEventListener('afterprint', cleanup);
        setTimeout(function () { URL.revokeObjectURL(url); }, 1000);
      }
      img.onload = function () {
        img.onload = null;
        document.body.classList.add('print-image');
        window.addEventListener('afterprint', cleanup);
        window.print();
      };
      img.src = url;
    }, function () { window.print(); });
  }

  function shareLink(b, sc) {
    if (!/^https?:$/.test(location.protocol)) { ui.toast(t('res.share.linkLocal'), 6000); return; }
    var names = {};
    Object.keys(S.places).forEach(function (id) { names[id] = { name: S.places[id].name }; });
    names[sc.targetPlaceId] = { name: b.name };
    core.encodeReport(core.buildReport(sc, b, names, i18n.getLang())).then(function (str) {
      var url = location.origin + location.pathname + '#r=' + str;
      var copied = navigator.clipboard && navigator.clipboard.writeText ? navigator.clipboard.writeText(url) : Promise.reject(new Error('no clipboard'));
      copied.then(function () { ui.toast(t('res.share.copied')); }, function () {
        ui.modal({ title: t('res.share.link'), render: function (api) {
          var box = h('textarea', { class: 'input ltr', dir: 'ltr', rows: '4', readonly: true, id: 'share-url' });
          box.value = url;
          ui.mount(api.body, h('p', { class: 'modal-lead', text: t('res.share.copyFail') }), box);
          ui.mount(api.foot, h('button', { class: 'btn btn-primary', type: 'button', onclick: function () { api.close(); } }, t('common.close')));
          setTimeout(function () { box.focus(); box.select(); }, 60);
        } });
      });
    });
  }

  // ── All scans ───────────────────────────────────────────────────────────────
  function renderScansPage() {
    var el = $('view-scans'); if (!el) return;
    var list = S.scans.slice().sort(function (a, b) { return when(b) - when(a); });
    if (!list.length) { ui.mount(el, h('h1', { class: 'page-title', text: t('scans.title') }), h('p', { class: 'small', text: t('scans.empty') })); return; }
    ui.mount(el,
      h('h1', { class: 'page-title', text: t('scans.title') }),
      h('div', { class: 'table-wrap' }, h('table', { class: 'data', id: 'scans-table' },
        h('thead', null, h('tr', null,
          h('th', { text: t('scans.col.date') }), h('th', { text: t('scans.col.biz') }), h('th', { text: t('scans.col.kw') }),
          h('th', { text: t('scans.col.grid') }), h('th', { class: 'n', text: t('scans.col.avg') }), h('th', { class: 'n', text: t('scans.col.top3') }),
          h('th', { text: t('scans.col.status') }), h('th', null, h('span', { class: 'sr-only', text: t('scans.open') })))),
        h('tbody', null, list.map(function (s) {
          var b = bizById(s.businessId);
          var sm = s.summary || {};
          function open() { selectBusiness(s.businessId, s.id); }
          return h('tr', { class: 'clickable', onclick: open },
            h('td', { class: 'num', text: i18n.fmtDate(s.completedAt || s.createdAt, null, true) }),
            h('td', null, h('bdi', { text: b ? b.name : '–' }), s.demo ? [' ', h('span', { class: 'tag', text: t('badge.demo') })] : null),
            h('td', null, h('bdi', { text: s.keyword })),
            h('td', { class: 'num', text: s.gridSize + '×' + s.gridSize + ' · ' + i18n.fmtDistance(s.spacingKm) }),
            h('td', { class: 'n' }, sm.avg !== null && sm.avg !== undefined ?
              h('span', { style: { display: 'inline-flex', 'align-items': 'center', gap: '8px' } }, h('span', { class: 'swatch k' + classOfAvg(sm.avg) }), i18n.fmtNum(sm.avg, 1)) : '–'),
            h('td', { class: 'n', text: sm.n ? i18n.fmtPct(sm.top3 / sm.n) : '–' }),
            h('td', null, h('span', { class: 'status ' + s.status, text: t('scans.status.' + s.status) })),
            h('td', null, h('button', { class: 'btn btn-sm', type: 'button', onclick: function (e) { e.stopPropagation(); open(); } }, t('scans.open'))));
        })))));
  }

  // ── Dialog wiring ───────────────────────────────────────────────────────────
  function connectKey() {
    dialogs.openKey(function () {
      renderAll(false);
      // With a key in place the natural next step is a real business.
      if (hasKey() && !S.businesses.some(function (b) { return b.placeId; })) addBusiness();
    });
  }

  function addBusiness() {
    dialogs.openBusiness({ onSaved: function (b) { loadAll().then(function () { return selectBusiness(b.id); }).then(function () { openDraft(bizById(b.id)); }); } });
  }

  // From the new-scan form of a business with no point on the map: keep the centre
  // chosen there (a city, an address, a spot on the map) as the business's own point.
  function keepAsBusinessPoint(b, c) {
    return store.get('businesses', b.id).then(function (cur) {
      if (!cur || hasPoint(cur)) return;
      cur.lat = c.lat; cur.lng = c.lng; cur.pointSource = 'manual'; cur.spanKm = null; cur.pointAt = new Date().toISOString();
      cur.pointLabel = c.label && c.label !== t('scan.center.custom') ? String(c.label).slice(0, 200) : '';
      return store.put('businesses', cur).then(function () {
        S.businesses = S.businesses.map(function (x) { return x.id === cur.id ? cur : x; });
        if (S.draft && S.draft.bizId === cur.id && S.draft.center) { S.draft.center.isBiz = true; S.draft.center.label = ''; }
        renderTop();
        if (S.view === 'map') { renderPanel(); drawMap(false); }
        ui.toast(t('scan.center.kept'));
      });
    });
  }

  // From the same form: open the business itself to give its point (an address, a
  // place name, its Maps link) and come back to the form.
  function setBusinessPoint(b) {
    dialogs.openBusiness({
      business: b,
      onSaved: function (nb) {
        loadAll().then(function () { return selectBusiness(nb.id, S.scanId); }).then(function () { openDraft(bizById(nb.id)); });
      },
      onDeleted: function (id) { removeBusinesses([id]).then(function () { return selectBusiness(S.businesses[0] ? S.businesses[0].id : null); }); }
    });
  }

  function editBusiness(b) {
    dialogs.openBusiness({
      business: b,
      onSaved: function (nb) { loadAll().then(function () { return selectBusiness(nb.id, S.scanId); }); },
      onDeleted: function (id) { removeBusinesses([id]).then(function () { return selectBusiness(S.businesses[0] ? S.businesses[0].id : null); }); }
    });
  }

  function removeBusinesses(ids) {
    var doomed = S.scans.filter(function (s) { return ids.indexOf(s.businessId) >= 0; });
    var cur = scanner.current();
    var stopFirst = cur && ids.indexOf(cur.businessId) >= 0 ? scanner.stop() : Promise.resolve();
    return stopFirst.then(function () {
      return Promise.all(doomed.map(function (s) { return store.remove('scans', s.id); }));
    }).then(function () {
      return Promise.all(ids.map(function (id) { return store.remove('businesses', id); }));
    }).then(loadAll);
  }

  function openSettings() {
    dialogs.openSettings({
      onKey: connectKey,
      onChange: function (what) { if (what && what.lang) setLanguage(store.getSettings().uiLang); else renderAll(false); },
      onImported: function () { loadAll().then(function () { if (!biz() && S.businesses[0]) return selectBusiness(S.businesses[0].id); renderAll(false); }); },
      onClearDemo: function () {
        var ids = S.businesses.filter(function (b) { return b.demo; }).map(function (b) { return b.id; });
        return removeBusinesses(ids).then(function () { return selectBusiness(S.businesses[0] ? S.businesses[0].id : null); });
      }
    });
  }

  function setLanguage(lang) {
    store.saveSettings({ uiLang: lang });
    i18n.setLang(lang);
    document.documentElement.lang = lang;
    document.documentElement.dir = i18n.dir();
    mapview.applyDirection();
    renderAll(false);
    mapview.invalidate();
  }

  // ── Render everything ───────────────────────────────────────────────────────
  function renderAll(fit) {
    renderSide(); renderTop(); renderBanner(); renderUpdateBar();
    $('view-map').hidden = S.view !== 'map';
    $('view-scans').hidden = S.view !== 'scans';
    if (S.view === 'map') {
      renderPanel(); mapview.invalidate(); drawMap(fit); renderLegend(); renderProgress();
    } else {
      renderScansPage();
    }
  }

  // ── Scanner events ──────────────────────────────────────────────────────────
  var liveTimer = null;
  function livePanel() {
    if (liveTimer) return;
    liveTimer = setTimeout(function () {
      liveTimer = null;
      if (S.view === 'map' && !S.draft && S.tab === 'summary' && !S.shareOpen) renderPanel();
    }, 450);
  }

  function onScanEvent(evt) {
    if (evt.type === 'idle') { S.phase = null; renderProgress(); catchUp(false); return; }
    var i = -1;
    S.scans.forEach(function (s, k) { if (s.id === evt.scan.id) i = k; });
    if (i >= 0) S.scans[i] = evt.scan; else S.scans.push(evt.scan);
    var mine = S.scanId === evt.scan.id && S.view === 'map' && !S.draft;

    if (evt.type === 'start') {
      S.phase = 'points';
      if (mine) { renderPanel(); drawMap(false); renderLegend(); }
    } else if (evt.type === 'point') {
      if (mine) { if (!mapview.updatePoint(evt.scan, evt.index)) drawMap(false); livePanel(); }
    } else if (evt.type === 'phase') {
      S.phase = evt.phase;
    } else if (evt.type === 'end') {
      S.phase = null;
      if (mine) loadPlaces(evt.scan).then(function () { renderPanel(); drawMap(false); renderLegend(); });
      if (S.view === 'scans') renderScansPage();
      // The panel explains an interrupted scan when it is on screen; otherwise say so in a toast.
      if (!mine && evt.scan.status === 'incomplete' && evt.scan.error) ui.toast(stopText(evt.scan), 6000);
    }
    renderProgress();
  }

  // ── Shared report (read-only) ───────────────────────────────────────────────
  function renderReport(rep) {
    i18n.setLang(rep.l);
    document.documentElement.lang = rep.l; document.documentElement.dir = i18n.dir();
    var app = $('app'); if (app) app.remove();
    var sc = core.scanFromReport(rep);
    var st = core.scanStats(sc), depth = sc.depth;
    var missClass = depth > 20 ? 5 : 4;
    var parts = [];
    st.classes.forEach(function (count, i) {
      if (!count) return;
      var k = i + 1;
      parts.push({ k: k, count: count, label: k === missClass ? t('res.class.miss', { d: depth }) : t('res.class.' + k) });
    });
    document.title = (rep.b ? rep.b + ' · ' : '') + t('rep.title');

    var root = h('div', { class: 'report', id: 'report' },
      h('header', { class: 'report-head' },
        h('div', { class: 'brand' }, ui.brandMark()),
        h('div', { class: 'report-title' },
          h('div', { class: 'topbar-name' }, h('span', { class: 'name' }, h('bdi', { text: rep.b || t('rep.title') })),
            sc.demo ? h('span', { class: 'tag', text: t('badge.demo') }) : null),
          h('div', { class: 'topbar-sub' }, h('bdi', { text: t('fmt.quote', { s: rep.k }) }), ' · ', i18n.fmtDate(rep.t), ' · ', metaLine(sc))),
        h('a', { class: 'btn btn-sm', href: location.pathname, id: 'report-open' }, t('rep.open'))),
      h('div', { class: 'report-body' },
        h('section', { class: 'panel' }, h('div', { class: 'panel-pad' },
          st.n ? [
            h('div', { class: 'hero' },
              h('div', { class: 'hero-num', id: 'avg-rank', text: i18n.fmtNum(st.avg, 1) }),
              h('div', { class: 'hero-side' }, h('div', { class: 'hero-label' }, h('span', { class: 'swatch k' + classOfAvg(st.avg) }), t('res.avg')))),
            h('p', { class: 'hero-note', text: t('res.avg.note', { n: st.n, miss: depth + 1 }) }),
            h('div', { class: 'tiles' },
              tile(i18n.fmtPct(st.top3 / st.n), t('res.top3'), t('res.of', { a: st.top3, b: st.n })),
              tile(i18n.fmtPct(st.found / st.n), t('res.found'), t('res.of', { a: st.found, b: st.n })),
              tile(st.avgFound === null ? '–' : i18n.fmtNum(st.avgFound, 1), t('res.avgFound'), '')),
            h('div', { class: 'block' }, h('div', { class: 'block-title', text: t('res.dist') }),
              h('div', { class: 'seg' }, parts.map(function (p) {
                return h('div', { class: 'seg-part k' + p.k, style: { flex: p.count + ' 1 0' }, title: p.label + ': ' + p.count }, p.count / st.n >= 0.1 ? String(p.count) : '');
              })),
              h('div', { class: 'seg-legend' }, parts.map(function (p) {
                return h('span', null, h('span', { class: 'swatch k' + p.k }), p.label + ' · ', h('span', { class: 'num', text: String(p.count) }));
              })))
          ] : h('p', { class: 'small', text: t('res.noData') }),
          rep.m.length ? h('div', { class: 'block' },
            h('div', { class: 'block-title', text: t('rep.top') }),
            h('div', { class: 'table-wrap' }, h('table', { class: 'data stack c3', id: 'report-table', role: 'table' },
              h('thead', { role: 'rowgroup' }, h('tr', { role: 'row' },
                h('th', { role: 'columnheader', text: t('comp.col.name') }), h('th', { class: 'n', role: 'columnheader', text: t('comp.col.avg') }),
                h('th', { class: 'n', role: 'columnheader', text: t('comp.col.app') }), h('th', { class: 'n', role: 'columnheader', text: t('comp.col.top3') }))),
              h('tbody', { role: 'rowgroup' }, rep.m.map(function (row) {
                return h('tr', { role: 'row', class: row[4] ? 'you' : '' },
                  h('td', { role: 'cell' }, h('bdi', { text: row[0] || t('pt.unnamed') })),
                  h('td', { class: 'n', role: 'cell', text: i18n.fmtNum(row[1], 1) }),
                  h('td', { class: 'n', role: 'cell', text: row[2] + '%' }),
                  h('td', { class: 'n', role: 'cell', text: row[3] + '%' }));
              }))))) : null,
          h('p', { class: 'source' }, sc.demo ? h('span', { class: 'tag', text: t('demo.scanNote') }) : t('res.source.google')),
          h('p', { class: 'attrib', text: t('res.center', { label: '\u2068' + (sc.center.label || (rep.c[0].toFixed(4) + ', ' + rep.c[1].toFixed(4))) + '\u2069' }) }),
          h('p', { class: 'attrib', text: t('rep.made') }))),
        h('div', { class: 'mapwrap' }, h('div', { id: 'map' }),
          h('div', { class: 'legend', id: 'legend' },
            h('div', { class: 'legend-title', text: t('legend.title') }),
            legendRows(depth)))));
    document.body.insertBefore(root, document.body.firstChild);
    mapview.init('map');
    mapview.showScan(sc, { fit: true });
    mapview.setRankAttribution(!sc.demo);
    window.addEventListener('resize', function () { mapview.invalidate(); });
  }

  function renderReportError() {
    var app = $('app'); if (app) app.remove();
    document.body.insertBefore(h('div', { class: 'report-error', id: 'report-error' },
      ui.brandMark(),
      h('p', { text: t('rep.bad') }),
      h('a', { class: 'btn btn-primary', href: location.pathname }, t('rep.open'))), document.body.firstChild);
  }

  // ── Staying on the published version ────────────────────────────────────────
  // A tab left open keeps running the files it loaded (update.js). When the server
  // has a newer version the page reloads by itself, but only when nothing would be
  // lost and it will not be felt: on opening, on coming back to the tab, or while the
  // tab is hidden. Otherwise a bar offers the reload.
  var VIEW_KEY = 'brt.view';
  var shown = false;   // the app has drawn its first screen (or has given up trying)
  // Nothing is running, half-typed or open: a reload now loses nothing.
  function quiet() { return shown && !scanner.isBusy() && !S.draft && !S.shareOpen && !document.querySelector('#modal-root .modal-back'); }

  // What was on screen, kept across the reload (same tab only, and only for a moment).
  function saveView() {
    try {
      sessionStorage.setItem(VIEW_KEY, JSON.stringify({ at: Date.now(), bizId: S.bizId, scanId: S.scanId, view: S.view, tab: S.tab }));
    } catch (e) { /* storage is off: the app opens on its first business */ }
  }
  function takeView() {
    try {
      var v = JSON.parse(sessionStorage.getItem(VIEW_KEY) || 'null');
      sessionStorage.removeItem(VIEW_KEY);
      return v && typeof v === 'object' && Date.now() - v.at < 60000 ? v : null;
    } catch (e) { return null; }
  }
  function openFirstScreen() {
    var v = takeView();
    var b = v && bizById(v.bizId);
    if (!b) return selectBusiness(S.businesses[0] ? S.businesses[0].id : null);
    var sc = scanById(v.scanId);
    return selectBusiness(b.id, sc && sc.businessId === b.id ? sc.id : null).then(function () {
      if (v.view === 'scans') S.view = 'scans';
      if (['competitors', 'points'].indexOf(v.tab) >= 0 && scan()) S.tab = v.tab;
      if (S.view !== 'map' || S.tab !== 'summary') renderAll(true);
    });
  }

  function renderUpdateBar() {
    var el = $('update-bar'); if (!el) return;
    if (!S.updateBar) { el.hidden = true; return; }
    ui.mount(el,
      h('span', { class: 'banner-text', text: t('update.ready') }),
      h('button', { class: 'btn btn-sm btn-primary', type: 'button', id: 'update-now', onclick: function () {
        if (scanner.isBusy()) { ui.toast(t('update.busy'), 5000); return; }
        saveView(); update.reload();
      } }, ui.icon('refresh'), t('update.reload')));
    el.hidden = false;
  }

  // unfelt: a reload now would not interrupt anyone (the tab was just opened or returned to).
  function catchUp(unfelt) {
    if (!update || !update.enabled || !shown) return;   // while the app is still starting, it waits
    var bar = false;
    if (update.behind()) {
      if (quiet() && update.mayReload() && (unfelt || document.hidden)) { saveView(); update.reload(); return; }
      bar = true;
    }
    if (bar !== S.updateBar) { S.updateBar = bar; renderUpdateBar(); if (S.view === 'map') mapview.invalidate(); }
  }

  function watchVersion() {
    if (!update || !update.enabled) return;
    function look(unfelt) { return update.check().then(function () { catchUp(unfelt); }); }
    update.check(true).then(function () { catchUp(true); });
    document.addEventListener('visibilitychange', function () {
      if (document.hidden) catchUp(true);   // leaving the tab: take a version already known to be newer
      else look(true);                      // coming back to it
    });
    window.addEventListener('focus', function () { look(true); });
    setInterval(function () { look(false); }, update.EVERY_MS);
  }

  // ── Start ───────────────────────────────────────────────────────────────────
  function init() {
    if (update && update.reloading()) return;   // the page is already on its way to a newer version
    var settings = store.getSettings();
    i18n.setLang(settings.uiLang);
    document.documentElement.lang = i18n.getLang();
    document.documentElement.dir = i18n.dir();

    // A report link and the app are the same page with a different hash: reload when it changes.
    window.addEventListener('hashchange', function () { location.reload(); });
    if (/^#r=/.test(location.hash)) {
      var m = location.hash.match(/^#r=([zj][A-Za-z0-9_-]+)$/);
      if (m) core.decodeReport(m[1]).then(renderReport, renderReportError);
      else renderReportError();
      shown = true;     // a report holds nothing to lose: it simply reloads on a newer version
      watchVersion();
      return;
    }

    mapview.init('map');
    $('side-shade').addEventListener('click', closeSide);
    document.addEventListener('click', function (e) {
      if (S.shareOpen && !e.target.closest('.menu')) { S.shareOpen = false; if (S.view === 'map' && !S.draft) renderPanel(); }
    });
    window.addEventListener('resize', function () { mapview.invalidate(); });
    scanner.on(onScanEvent);
    watchVersion();

    store.open()
      .then(function () { return scanner.recover(); })
      .then(loadAll)
      .then(function () {
        if (!S.businesses.length && !S.scans.length && !store.isSeeded()) return seedDemo().then(loadAll);
      })
      .then(openFirstScreen)
      .then(function () { shown = true; document.documentElement.setAttribute('data-ready', '1'); })
      .catch(function (e) {
        console.error(e);
        ui.toast(t('err.unknown', { msg: String(e && e.message || e) }), 8000);
        shown = true;   // if a newer version is published, it is the likeliest cure
      })
      .then(function () { catchUp(true); });   // a newer version found while the app was starting
  }

  BRT.app = { state: S, init: init };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
