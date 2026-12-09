/*
 * BUZZ Rank Tracker — dialogs: connecting a Google key, adding or editing a
 * business, and settings.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var core = BRT.core, i18n = BRT.i18n, store = BRT.store, places = BRT.places, ui = BRT.ui, geo = BRT.geo;
  var h = ui.h, t = i18n.t;

  var DEMO_KEY_URL = 'https://mapsplatform.google.com/maps-demo-key/';
  var KNOWN_ERRORS = ['key', 'disabled', 'blocked', 'referrer', 'billing', 'quota', 'network', 'server', 'cap'];

  function errText(e) {
    var kind = e && e.kind;
    if (KNOWN_ERRORS.indexOf(kind) >= 0) return t('err.' + kind);
    if (kind === 'bad') return t('err.bad', { msg: String(e.message || '').slice(0, 200) });
    return t('err.unknown', { msg: String((e && e.message) || e || '').slice(0, 200) });
  }

  function setMsg(el, kind, text) {
    el.className = 'msg msg-' + kind;
    el.textContent = text;
    el.hidden = !text;
  }

  // ── Google key ──────────────────────────────────────────────────────────────
  function openKey(onSaved) {
    var saved = false;
    return ui.modal({
      title: t('key.title'), wide: true,
      onClose: function () { if (saved && onSaved) onSaved(); },
      render: function (api) {
        var input = h('input', { class: 'input ltr', id: 'key-input', type: 'text', dir: 'ltr', autocomplete: 'off',
          spellcheck: 'false', autocapitalize: 'off', placeholder: 'AIza…', autofocus: 'autofocus' });
        var msg = h('div', { class: 'msg', role: 'status', hidden: true });
        var btn = h('button', { class: 'btn btn-primary', type: 'button', id: 'key-test' }, t('key.test'));

        function test() {
          var key = input.value.trim();
          if (!key) { setMsg(msg, 'err', t('key.empty')); return; }
          btn.disabled = true;
          setMsg(msg, 'info', t('key.testing'));
          places.testKey(key).then(function () {
            store.saveSettings({ apiKey: key });
            saved = true;
            input.value = '';
            setMsg(msg, 'ok', t('key.ok'));
            setTimeout(function () { api.close(); }, 900);
          }, function (e) {
            btn.disabled = false;
            setMsg(msg, 'err', errText(e));
          });
        }
        btn.addEventListener('click', test);
        input.addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); test(); } });

        ui.mount(api.body,
          h('p', { class: 'modal-lead', text: t('key.lead') }),
          h('ol', { class: 'steps' },
            h('li', null, h('div', null,
              h('div', { class: 'step-title', text: t('key.step1.t') }),
              h('div', { class: 'step-text', text: t('key.step1.d') }),
              h('div', { style: { 'margin-top': '8px' } },
                h('a', { class: 'btn btn-sm', href: DEMO_KEY_URL, target: '_blank', rel: 'noopener' }, t('key.step1.link'), ui.icon('external'))))),
            h('li', null, h('div', null,
              h('div', { class: 'step-title', text: t('key.step2.t') }),
              h('div', { class: 'step-text', text: t('key.step2.d') }))),
            h('li', null, h('div', null,
              h('label', { class: 'step-title', for: 'key-input', text: t('key.step3.t') }),
              h('div', { class: 'row', style: { 'margin-top': '6px' } }, input, btn),
              msg))),
          h('p', { class: 'small', text: t('key.stored') }),
          h('p', { class: 'small', text: t('key.limits') }),
          h('details', { class: 'more' },
            h('summary', { text: t('key.regular.t') }),
            h('p', { text: t('key.regular.d') })));

        ui.mount(api.foot,
          store.getSettings().apiKey ? h('button', { class: 'btn btn-danger', type: 'button', onclick: function () {
            store.saveSettings({ apiKey: '' }); saved = true; ui.toast(t('key.removed')); api.close();
          } }, t('key.remove')) : null,
          h('span', { class: 'spacer' }),
          h('button', { class: 'btn', type: 'button', onclick: function () { api.close(); } }, t('common.close')));
      }
    });
  }

  // ── Business ────────────────────────────────────────────────────────────────
  function marketOf(lang, region) {
    if (lang === 'he' && region === 'IL') return 'il';
    if (lang === 'en' && region === 'US') return 'us';
    return 'custom';
  }

  // Is the business's point something other than a location of its own, as Google's
  // API gives it? 'area': the middle of its service area. 'link': read from its Maps
  // link. 'manual': given by the person (an address, a place name, coordinates, or a
  // spot chosen in the new-scan form).
  function derived(b) { return b.pointSource === 'link' || b.pointSource === 'area' || b.pointSource === 'manual'; }

  // opts: { business (when editing), onSaved(business), onDeleted(id) }
  function openBusiness(opts) {
    opts = opts || {};
    var editing = opts.business || null;
    var withKey = !!store.getSettings().apiKey;
    var dflt = store.getSettings().market;
    var state = {
      lang: editing ? (editing.lang || dflt.lang) : dflt.lang,
      region: editing ? (editing.region || dflt.region) : dflt.region,
      keywords: editing ? (editing.keywords || []).slice() : [],
      // picked.lat/lng are the business's own location, as Google's API gave it. A
      // business the API gave none keeps its point apart in "point": the middle of its
      // service area ('area'), one read from its Maps link ('link'), or the place the
      // person gave for it ('manual').
      picked: editing && editing.placeId ? {
        id: editing.placeId, name: editing.name, address: editing.address || '',
        lat: derived(editing) ? null : editing.lat, lng: derived(editing) ? null : editing.lng,
        uri: editing.uri || '', type: editing.type || '', sab: !!editing.sab, area: core.cleanArea(editing.area)
      } : null,
      point: editing && derived(editing) && typeof editing.lat === 'number' && typeof editing.lng === 'number'
        ? { lat: editing.lat, lng: editing.lng, spanKm: editing.spanKm || null, source: editing.pointSource, label: editing.pointLabel || '' } : null,
      link: null,       // the Maps link the search was made from, if any
      candidates: null
    };
    // Without a key (or for a business that was never linked) there is nothing to search: it is a demo business.
    var googleMode = withKey;

    return ui.modal({
      title: editing ? t('biz.edit.title') : t('biz.add.title'), wide: true,
      render: function (api) {
        var msg = h('div', { class: 'msg', role: 'status', hidden: true });
        var pickArea = h('div');
        var marketCustom = h('div', { class: 'row-2', hidden: marketOf(state.lang, state.region) !== 'custom' },
          h('div', { class: 'field' }, h('label', { class: 'field-label', for: 'biz-lang', text: t('biz.lang') }),
            h('input', { class: 'input ltr', id: 'biz-lang', dir: 'ltr', maxlength: '8', value: state.lang, oninput: function (e) { state.lang = e.target.value.trim(); } })),
          h('div', { class: 'field' }, h('label', { class: 'field-label', for: 'biz-region', text: t('biz.region') }),
            h('input', { class: 'input ltr', id: 'biz-region', dir: 'ltr', maxlength: '2', value: state.region, oninput: function (e) { state.region = e.target.value.trim().toUpperCase(); } })));
        function setMarket(v) {
          if (v === 'il') { state.lang = 'he'; state.region = 'IL'; }
          if (v === 'us') { state.lang = 'en'; state.region = 'US'; }
          marketCustom.hidden = v !== 'custom';
        }
        var marketSel = h('select', { class: 'select', id: 'biz-market', onchange: function (e) { setMarket(e.target.value); } },
          h('option', { value: 'il', selected: marketOf(state.lang, state.region) === 'il' }, t('biz.market.il')),
          h('option', { value: 'us', selected: marketOf(state.lang, state.region) === 'us' }, t('biz.market.us')),
          h('option', { value: 'custom', selected: marketOf(state.lang, state.region) === 'custom' }, t('biz.market.custom')));
        var chips = ui.chipInput({ id: 'biz-kw', values: state.keywords, placeholder: t('biz.keywords.ph') });

        // demo-mode fields
        var nameInput = h('input', { class: 'input', id: 'biz-name', type: 'text', maxlength: '120', value: editing ? editing.name : '', autofocus: 'autofocus' });
        var cityInput = h('input', { class: 'input', id: 'biz-city', type: 'text', maxlength: '160', value: editing ? (editing.address || '') : '' });

        var SHORT_LINK = /(maps\.app\.goo\.gl|goo\.gl\/maps|share\.google|g\.co\/kgs)/i;

        function areaPoint(c) { return { lat: c.area.lat, lng: c.area.lng, spanKm: c.area.spanKm, source: 'area' }; }

        // Choose a search result. A business Google's API gives no location (it shows
        // no address) gets the middle of its service area, which the API does give.
        // Without one, a search made from a Maps link uses the link's point, unless
        // the link is known to belong to a different business.
        function pick(c) {
          state.picked = c; state.point = null;
          var link = state.link;
          if (typeof c.lat !== 'number') {
            if (core.usableArea(c.area)) state.point = areaPoint(c);
            else if (!c.area && link && link.point) {
              var cid = core.cidOfUri(c.uri);
              if (!link.cid || !cid || link.cid === cid) state.point = { lat: link.point.lat, lng: link.point.lng, spanKm: link.spanKm, source: 'link' };
            }
          }
          drawPick();
        }

        // Shown for a business the API returned without a location of its own (it
        // shows no address). Google publishes no point for such a business: the app
        // takes the middle of its service area when that is a region, and otherwise
        // asks for the business's real place, which only its owner knows.
        function pointBlock(p) {
          var wide = !!p.area && !core.usableArea(p.area);
          var box = h('div', { class: 'field', id: 'biz-point' }, state.point
            ? h('span', { class: 'field-label', text: t('biz.point.label') })
            : h('label', { class: 'field-label', for: 'biz-point-q', text: t('biz.point.label') }));
          state.applyTyped = null;
          if (state.point) {
            var src = state.point.source;
            box.appendChild(h('div', { class: 'point-set', id: 'biz-point-set' },
              h('span', null, t(src === 'area' ? 'biz.point.fromArea' : (src === 'manual' ? 'biz.point.fromManual' : 'biz.point.from')), ' ',
                state.point.label ? [h('bdi', { text: state.point.label }), ' · '] : null,
                h('span', { class: 'num ltr', dir: 'ltr', text: state.point.lat.toFixed(5) + ', ' + state.point.lng.toFixed(5) })),
              h('button', { class: 'link-btn', type: 'button', id: 'biz-point-change', onclick: function () { state.point = null; drawPick(); } }, t('biz.point.change'))));
            box.appendChild(h('div', { class: 'field-hint', text: t(p.sab && src !== 'manual' ? 'biz.point.sabHint' : 'biz.point.setHint') }));
            return box;
          }
          // A service area the size of a country has no middle worth scanning around: say so first.
          if (wide) {
            box.appendChild(h('div', { class: 'field-hint', id: 'biz-point-wide', style: { 'margin-top': '0', 'margin-bottom': '8px' },
              text: t('biz.point.wide', { n: i18n.fmtNum(Math.round(p.area.spanKm)) }) }));
          }
          var q = h('input', { class: 'input', id: 'biz-point-q', type: 'text', dir: 'auto', maxlength: '2000', placeholder: t(wide ? 'biz.point.phWide' : 'biz.point.ph') });
          var go = h('button', { class: 'btn', type: 'button', id: 'biz-point-go' }, t('biz.point.go'));
          var err = h('div', { class: 'field-error', id: 'biz-point-error', hidden: true });
          var found = h('ul', { class: 'geo-results', id: 'biz-point-results', hidden: true });
          function fail(text) { err.textContent = text; err.hidden = false; }
          function setManual(row, after) {
            state.point = { lat: row.lat, lng: row.lng, spanKm: null, source: 'manual', label: row.named ? row.label : '' };
            drawPick();
            if (after) after();
          }
          // after: what to do once the point is set (Save uses it for a place typed but not yet looked up)
          function apply(after) {
            var text = q.value.trim();
            if (!text || go.disabled) return;
            err.hidden = true; found.hidden = true; ui.clear(found);
            if (SHORT_LINK.test(text)) { fail(t('biz.shortlink')); return; }
            var link = core.parseMapsLink(text);
            if (link.isLink) {
              // A Maps link: the business's own point in it (never just where the map was looking).
              if (!link.point) { fail(t('biz.point.bad')); return; }
              var cid = core.cidOfUri(p.uri);
              if (link.cid && cid && link.cid !== cid) { fail(t('biz.point.other')); return; }
              // For a business with no address, the point in its link is the middle of its
              // service area as Google Maps draws it: for a country-wide area, nowhere near the business.
              if (wide) { fail(t('biz.point.middle')); return; }
              state.point = { lat: link.point.lat, lng: link.point.lng, spanKm: link.spanKm, source: 'link' };
              drawPick();
              if (after) after();
              return;
            }
            var typed = core.extractLatLng(text);
            if (typed) { setManual({ lat: typed.lat, lng: typed.lng, label: '', named: false }, after); return; }
            // An address or a place name: look it up (OpenStreetMap's search, free).
            go.disabled = true; go.textContent = t('biz.search.busy');
            function done() { go.disabled = false; go.textContent = t('biz.point.go'); }
            geo.search(text, i18n.getLang()).then(function (rows) {
              if (api.closed || state.picked !== p) return;   // the dialog moved on while the search was out
              done();
              if (!rows.length) { fail(t('biz.point.none')); return; }
              if (rows.length === 1) { setManual({ lat: rows[0].lat, lng: rows[0].lng, label: rows[0].label, named: true }, after); return; }
              ui.mount(found, rows.map(function (r) {
                return h('li', null, h('button', { type: 'button', onclick: function () { setManual({ lat: r.lat, lng: r.lng, label: r.label, named: true }); } }, h('bdi', { text: r.label })));
              }));
              found.hidden = false;
            }, function () { if (api.closed || state.picked !== p) return; done(); fail(t('biz.point.none')); });
          }
          go.addEventListener('click', function () { apply(); });
          q.addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); apply(); } });
          state.applyTyped = function (after) { if (q.value.trim()) { apply(after); return true; } return false; };
          box.appendChild(h('div', { class: 'row' }, q, go));
          box.appendChild(found);
          box.appendChild(err);
          if (core.usableArea(p.area)) {
            // The point was taken away by hand: the middle of the service area is one click back.
            box.appendChild(h('div', { class: 'field-hint' }, t('biz.point.typeHint'), ' ', h('button', { class: 'link-btn', type: 'button', id: 'biz-point-area',
              onclick: function () { state.point = areaPoint(p); drawPick(); } }, t('biz.point.useArea'))));
          } else if (!wide) {
            box.appendChild(h('div', { class: 'field-hint', text: t('biz.point.hint') }));
          }
          return box;
        }

        function drawPick() {
          if (!googleMode) { ui.clear(pickArea); return; }
          if (state.picked) {
            var p = state.picked;
            ui.mount(pickArea,
              h('div', { class: 'picked', id: 'biz-picked' },
                h('div', { style: { 'min-width': '0' } },
                  h('div', { class: 'picked-name' }, h('bdi', { text: p.name })),
                  h('div', { class: 'cand-sub' }, h('bdi', { text: [p.type, p.address].filter(Boolean).join(' · ') })),
                  p.sab ? h('div', { style: { 'margin-top': '6px' } }, h('span', { class: 'tag tag-plain', text: t('biz.sab') })) : null),
                h('button', { class: 'btn btn-sm', type: 'button', onclick: function () {
                  state.picked = null; state.candidates = null; state.point = null; state.link = null; setMsg(msg, 'info', ''); drawPick();
                } }, t('biz.change'))),
              typeof p.lat !== 'number' ? pointBlock(p)
                : (p.sab ? h('p', { class: 'small', style: { 'margin-bottom': '14px' }, text: t('biz.sab.note') }) : null));
            return;
          }
          var q = h('input', { class: 'input', id: 'biz-search', type: 'text', maxlength: '2000', placeholder: t('biz.search.ph'), autofocus: 'autofocus',
            value: editing && !editing.placeId ? editing.name : '' });
          var go = h('button', { class: 'btn', type: 'button', id: 'biz-search-btn' }, ui.icon('search'), t('biz.search.btn'));
          var results = h('div');

          function drawResults() {
            if (state.candidates === null) { ui.clear(results); return; }
            if (!state.candidates.length) { ui.mount(results, h('div', { class: 'msg msg-info', text: t('biz.search.none') })); return; }
            ui.mount(results,
              h('div', { class: 'field-hint', style: { 'margin-top': '8px' }, text: t('biz.search.pick') }),
              h('ul', { class: 'cands', id: 'biz-cands' }, state.candidates.map(function (c) {
                return h('li', null, h('button', { class: 'cand', type: 'button', onclick: function () { setMsg(msg, 'info', ''); pick(c); } },
                  h('div', { class: 'cand-name' }, h('bdi', { text: c.name })),
                  h('div', { class: 'cand-sub' }, h('bdi', { text: [c.type, c.address || (c.sab ? t('biz.sab') : '')].filter(Boolean).join(' · ') }))));
              })));
          }

          function run() {
            var text = q.value.trim();
            if (!text) return;
            setMsg(msg, 'info', '');
            if (SHORT_LINK.test(text)) { setMsg(msg, 'err', t('biz.shortlink')); return; }
            var link = core.parseMapsLink(text);
            var pid = core.extractPlaceId(text);
            if (link.isLink && !pid && !link.name) { setMsg(msg, 'err', t('biz.link.noname')); return; }
            state.link = link.isLink && (link.point || link.cid) ? link : null;
            var notes = [];
            // A link says where the business is, which settles the market for the two built-in ones.
            var near = core.extractLatLng(text);
            var here = near ? core.marketForPoint(near.lat, near.lng) : '';
            var cur = marketOf(state.lang, state.region);
            if ((here === 'US' && cur === 'il') || (here === 'IL' && cur === 'us')) {
              var next = here === 'US' ? 'us' : 'il';
              setMarket(next); marketSel.value = next;
              notes.push(t('biz.market.auto', { market: t('biz.market.' + next) }));
            }
            go.disabled = true; go.lastChild.textContent = t('biz.search.busy');
            var market = { lang: state.lang || 'he', region: state.region || 'IL' };
            var job;
            if (pid) job = places.getPlace(pid, market.lang).then(function (p) { return [p]; });
            else job = places.findBusiness(link.name || text, market, near ? { lat: near.lat, lng: near.lng, radius: 5000 } : {});
            job.then(function (list) {
              state.candidates = list.filter(function (p) { return p.id && p.name; });
              // The link names one exact business: when it is among the results, take it.
              var cid = state.link && state.link.cid;
              var exact = cid ? state.candidates.filter(function (c) { return core.cidOfUri(c.uri) === cid; }) : [];
              if (exact.length === 1) {
                notes.unshift(t('biz.link.exact'));
                setMsg(msg, 'ok', notes.join(' '));
                pick(exact[0]);
                return;
              }
              if (cid && state.candidates.length) notes.unshift(t('biz.link.inexact'));
              setMsg(msg, 'info', notes.join(' '));
              drawResults();
            }, function (e) { setMsg(msg, 'err', errText(e)); }).then(function () {
              go.disabled = false; go.lastChild.textContent = t('biz.search.btn');
            });
          }
          go.addEventListener('click', run);
          q.addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); run(); } });

          ui.mount(pickArea,
            h('div', { class: 'field' },
              h('label', { class: 'field-label', for: 'biz-search', text: t('biz.search.label') }),
              h('div', { class: 'row' }, q, go),
              h('div', { class: 'field-hint', text: t('biz.search.hint') }),
              results));
          drawResults();
        }

        var marketField = h('div', { class: 'field' },
          h('label', { class: 'field-label', for: 'biz-market', text: t('biz.market') }), marketSel);
        var kwField = h('div', { class: 'field' },
          h('label', { class: 'field-label', for: 'biz-kw', text: t('biz.keywords') }), chips.el);

        if (googleMode) {
          ui.mount(api.body,
            editing && !editing.placeId ? h('div', { class: 'msg msg-info', style: { 'margin-bottom': '14px' }, text: t('biz.link.note') }) : null,
            marketField, marketCustom, pickArea, kwField, msg);
          drawPick();
        } else {
          ui.mount(api.body,
            h('div', { class: 'msg msg-info', style: { 'margin-bottom': '14px', 'margin-top': '0' }, text: t('biz.demo.note') }),
            h('div', { class: 'field' }, h('label', { class: 'field-label', for: 'biz-name', text: t('biz.name') }), nameInput),
            h('div', { class: 'field' }, h('label', { class: 'field-label', for: 'biz-city', text: t('biz.city') }), cityInput),
            kwField, msg);
        }

        var saveBtn = h('button', { class: 'btn btn-primary', type: 'button', id: 'biz-save' }, t('biz.save'));

        function finish(record) {
          // The cache of places holds a place's own location, as Google's API gave it:
          // a point read from a link, or the middle of a service area, stays out of it.
          var own = !derived(record);
          var extra = record.placeId ? store.put('places', {
            id: record.placeId, name: record.name, address: record.address, fullAddress: record.address,
            lat: own ? record.lat : null, lng: own ? record.lng : null, uri: record.uri || '', type: record.type || '', sab: !!record.sab,
            area: core.cleanArea(record.area),
            rating: null, reviews: null, lang: record.lang, fetchedAt: Date.now()
          }) : Promise.resolve();
          return extra.then(function () { return store.put('businesses', record); }).then(function () {
            api.close();
            if (opts.onSaved) opts.onSaved(record);
          });
        }

        function save() {
          chips.commit();
          setMsg(msg, 'info', '');
          var base = editing ? JSON.parse(JSON.stringify(editing)) : { id: core.uid(), createdAt: new Date().toISOString(), centers: [] };
          base.keywords = state.keywords.slice();
          if (googleMode) {
            if (!state.picked) { setMsg(msg, 'err', t('biz.needPick')); return; }
            var p = state.picked;
            // A place typed for the business but not yet looked up: look it up, then save.
            // (Several matches, or none: the field says so and waits for a choice.)
            if (typeof p.lat !== 'number' && !state.point && state.applyTyped && state.applyTyped(save)) return;
            saveBtn.disabled = true;
            store.getAll('businesses').then(function (all) {
              if (all.some(function (b) { return b.placeId === p.id && b.id !== base.id; })) {
                saveBtn.disabled = false; setMsg(msg, 'err', t('biz.exists')); return;
              }
              base.name = p.name; base.placeId = p.id; base.address = p.address || '';
              base.uri = p.uri || ''; base.type = p.type || ''; base.sab = !!p.sab;
              // The business's point: its own location when Google's API gave one, else the
              // middle of its service area, or the point read from its Maps link.
              var own = typeof p.lat === 'number' && typeof p.lng === 'number';
              var pt = own ? p : state.point;
              base.lat = pt ? pt.lat : null; base.lng = pt ? pt.lng : null;
              base.pointSource = own ? 'google' : (pt ? (pt.source || 'link') : '');
              base.spanKm = !own && pt && pt.spanKm ? pt.spanKm : null;
              // the name of the place a person gave for the business, to show it again
              base.pointLabel = !own && pt && pt.source === 'manual' && pt.label ? String(pt.label).slice(0, 200) : '';
              // when the point was given or moved: the next scan opens around a point newer than the last scan
              if (pt && (!editing || editing.lat !== base.lat || editing.lng !== base.lng)) base.pointAt = new Date().toISOString();
              // A result of a search made now already says whether Google gives an area.
              var fresh = typeof p.fetchedAt === 'number';
              base.area = core.cleanArea(p.area);
              base.areaChecked = fresh || own || !!(editing && editing.placeId === p.id && editing.areaChecked);
              base.lang = state.lang || 'he'; base.region = (state.region || 'IL').toUpperCase();
              base.demo = false;
              return finish(base);
            }).catch(function (e) { saveBtn.disabled = false; setMsg(msg, 'err', errText(e)); });
            return;
          }
          var name = nameInput.value.trim();
          var city = cityInput.value.trim();
          if (!name) { setMsg(msg, 'err', t('biz.needName')); nameInput.focus(); return; }
          base.name = name; base.demo = true; base.placeId = ''; base.lang = state.lang; base.region = state.region;
          var unchanged = editing && city === (editing.address || '') && typeof editing.lat === 'number';
          if (unchanged) { finish(base); return; }
          if (!city) { setMsg(msg, 'err', t('biz.geocode.fail')); cityInput.focus(); return; }
          saveBtn.disabled = true;
          setMsg(msg, 'info', t('biz.geocoding'));
          geo.search(city, i18n.getLang()).then(function (rows) {
            if (!rows.length) { saveBtn.disabled = false; setMsg(msg, 'err', t('biz.geocode.fail')); return; }
            base.address = city; base.lat = rows[0].lat; base.lng = rows[0].lng;
            if (base.demoStrength === undefined) base.demoStrength = 0.5 + (core.hashString(base.id) % 26) / 100;
            return finish(base);
          }).catch(function () { saveBtn.disabled = false; setMsg(msg, 'err', t('biz.geocode.fail')); });
        }
        saveBtn.addEventListener('click', save);

        ui.mount(api.foot,
          editing ? h('button', { class: 'btn btn-danger', type: 'button', id: 'biz-delete', onclick: function () {
            ui.confirm({ title: t('biz.delete'), text: t('biz.delete.confirm', { name: editing.name }), danger: true, okLabel: t('common.delete') }).then(function (yes) {
              if (!yes) return;
              api.close();
              if (opts.onDeleted) opts.onDeleted(editing.id);
            });
          } }, t('biz.delete')) : null,
          h('span', { class: 'spacer' }),
          h('button', { class: 'btn', type: 'button', onclick: function () { api.close(); } }, t('biz.cancel')),
          saveBtn);
      }
    });
  }

  // ── Settings ────────────────────────────────────────────────────────────────
  // opts: { onChange(), onKey(), onClearDemo(), onImported() }
  function openSettings(opts) {
    opts = opts || {};
    return ui.modal({
      title: t('set.title'), wide: true,
      render: function (api) {
        function draw() {
          var s = store.getSettings();
          var u = store.getUsage();
          var msg = h('div', { class: 'msg', role: 'status', hidden: true });

          function meter(label, used, cap, free) {
            var pct = cap > 0 ? Math.min(100, Math.round(used / cap * 100)) : 100;
            return h('div', { class: 'meter' },
              h('div', { class: 'meter-head' }, h('span', { text: label }), h('strong', { class: 'num', text: i18n.fmtNum(used) })),
              h('div', { class: 'meter-track' }, h('div', { class: 'meter-fill', style: { width: pct + '%' } })),
              h('div', { class: 'meter-note', text: t('set.usage.capNote', { used: i18n.fmtNum(used), cap: i18n.fmtNum(cap), free: i18n.fmtNum(free) }) }));
          }
          function capField(id, label, value, max, kind) {
            return h('div', { class: 'field' },
              h('label', { class: 'field-label', for: id, text: label }),
              h('input', { class: 'input num', id: id, type: 'number', min: '0', max: String(max), step: '50', value: String(value), dir: 'ltr',
                onchange: function (e) {
                  var patch = { pro: s.caps.pro, ent: s.caps.ent };
                  patch[kind] = e.target.value;
                  store.saveSettings({ caps: patch });
                  draw(); if (opts.onChange) opts.onChange();
                } }));
          }

          var fileInput = h('input', { type: 'file', accept: 'application/json,.json', hidden: true, id: 'set-import-file', onchange: function (e) {
            var f = e.target.files && e.target.files[0];
            if (!f) return;
            f.text().then(function (txt) { return store.importAll(JSON.parse(txt)); }).then(function (r) {
              setMsg(msg, 'ok', t('set.import.done', { b: r.businesses, s: r.scans }));
              if (opts.onImported) opts.onImported();
            }, function () { setMsg(msg, 'err', t('set.import.bad')); });
            e.target.value = '';
          } });

          ui.mount(api.body,
            !store.isPersistent() ? h('div', { class: 'msg msg-err', style: { 'margin-bottom': '14px', 'margin-top': '0' }, text: t('set.storage.memory') }) : null,

            h('div', { class: 'set-section' },
              h('div', { class: 'set-title', text: t('set.key') }),
              h('p', { class: 'small', id: 'set-key-state', text: s.apiKey ? t('key.saved', { last4: s.apiKey.slice(-4) }) : t('set.key.none') }),
              h('div', { style: { 'margin-top': '8px' } },
                h('button', { class: 'btn btn-sm', type: 'button', id: 'set-key-btn', onclick: function () { api.close(); if (opts.onKey) opts.onKey(); } },
                  ui.icon('key'), s.apiKey ? t('set.key.replace') : t('set.key.connect')))),

            h('div', { class: 'set-section' },
              h('div', { class: 'set-title', text: t('set.usage') }),
              h('div', { class: 'meter' },
                h('div', { class: 'meter-head' }, h('span', { text: t('set.usage.ids') })),
                h('div', { class: 'meter-note', text: t('set.usage.ids.note', { used: i18n.fmtNum(u.ids) }) })),
              meter(t('set.usage.pro'), u.pro, s.caps.pro, store.FREE.pro),
              meter(t('set.usage.ent'), u.ent, s.caps.ent, store.FREE.ent),
              h('p', { class: 'small', text: t('set.usage.note') })),

            h('div', { class: 'set-section' },
              h('div', { class: 'set-title', text: t('set.caps') }),
              h('div', { class: 'row-2' },
                capField('set-cap-pro', t('set.caps.pro'), s.caps.pro, store.FREE.pro, 'pro'),
                capField('set-cap-ent', t('set.caps.ent'), s.caps.ent, store.FREE.ent, 'ent')),
              h('label', { class: 'check' },
                h('input', { type: 'checkbox', id: 'set-ratings', checked: s.fetchRatings, onchange: function (e) {
                  store.saveSettings({ fetchRatings: e.target.checked }); if (opts.onChange) opts.onChange();
                } }),
                h('span', { text: t('set.ratings') })),
              h('p', { class: 'small', style: { 'margin-top': '8px' }, text: t('set.caps.note') })),

            h('div', { class: 'set-section' },
              h('div', { class: 'row-2' },
                h('div', { class: 'field', style: { 'margin-bottom': '0' } },
                  h('label', { class: 'field-label', for: 'set-lang', text: t('set.lang') }),
                  h('select', { class: 'select', id: 'set-lang', onchange: function (e) {
                    store.saveSettings({ uiLang: e.target.value });
                    if (opts.onChange) opts.onChange({ lang: true });
                    api.close();
                  } },
                    h('option', { value: 'he', selected: s.uiLang === 'he' }, 'עברית'),
                    h('option', { value: 'en', selected: s.uiLang === 'en' }, 'English'))))),

            h('div', { class: 'set-section' },
              h('div', { class: 'set-title', text: t('set.backup') }),
              h('p', { class: 'small', text: t('set.backup.note') }),
              h('div', { class: 'row', style: { 'margin-top': '10px', 'flex-wrap': 'wrap' } },
                h('button', { class: 'btn btn-sm', type: 'button', id: 'set-export', onclick: function () {
                  store.exportAll().then(function (data) {
                    ui.download(new Blob([JSON.stringify(data)], { type: 'application/json' }),
                      'buzz-rank-tracker-' + new Date().toISOString().slice(0, 10) + '.json');
                  });
                } }, t('set.export')),
                h('button', { class: 'btn btn-sm', type: 'button', id: 'set-import', onclick: function () { fileInput.click(); } }, t('set.import')),
                h('button', { class: 'btn btn-sm btn-danger', type: 'button', id: 'set-clear-demo', onclick: function () {
                  if (opts.onClearDemo) opts.onClearDemo().then(function () { setMsg(msg, 'ok', t('set.demo.cleared')); });
                } }, t('set.demo.clear')),
                fileInput),
              msg),

            h('div', { class: 'set-section' },
              h('div', { class: 'set-title', text: t('set.method') }),
              h('p', { class: 'small', text: t('set.method.body') })));
        }
        draw();
        ui.mount(api.foot, h('button', { class: 'btn btn-primary', type: 'button', onclick: function () { api.close(); } }, t('common.close')));
      }
    });
  }

  BRT.dialogs = { openKey: openKey, openBusiness: openBusiness, openSettings: openSettings, errText: errText };
})();
