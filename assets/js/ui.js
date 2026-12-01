/*
 * BUZZ Rank Tracker — small DOM toolkit: element builder, icons, dialogs, toast.
 * Text always goes in through textContent, so names that come back from Google
 * or from a backup file can never be interpreted as markup.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var i18n = BRT.i18n;

  var BOOLEAN = { disabled: 1, hidden: 1, checked: 1, selected: 1, required: 1, readonly: 1, open: 1, multiple: 1 };

  function append(parent, kid) {
    if (kid === null || kid === undefined || kid === false) return;
    if (Array.isArray(kid)) { kid.forEach(function (k) { append(parent, k); }); return; }
    if (kid instanceof Node) parent.appendChild(kid);
    else parent.appendChild(document.createTextNode(String(kid)));
  }

  // h('button', { class: 'btn', onclick: fn }, 'Label')
  function h(tag, attrs) {
    var el = document.createElement(tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) {
        var v = attrs[k];
        if (v === null || v === undefined) return;
        if (k === 'class') el.className = v;
        else if (k === 'text') el.textContent = v;
        else if (k === 'value') el.value = v;
        else if (k === 'style') Object.keys(v).forEach(function (s) { el.style.setProperty(s, v[s]); });
        else if (k === 'dataset') Object.keys(v).forEach(function (d) { el.dataset[d] = v[d]; });
        else if (k.slice(0, 2) === 'on' && typeof v === 'function') el.addEventListener(k.slice(2), v);
        else if (BOOLEAN[k]) { if (v) el.setAttribute(k, ''); }
        else el.setAttribute(k, v);
      });
    }
    for (var i = 2; i < arguments.length; i++) append(el, arguments[i]);
    return el;
  }

  function clear(el) { while (el.firstChild) el.removeChild(el.firstChild); return el; }
  function mount(el) { clear(el); for (var i = 1; i < arguments.length; i++) append(el, arguments[i]); return el; }

  // Line icons, 24×24, drawn here (static strings, never user data).
  var ICONS = {
    map: '<path d="M9 4 3 6.5v13L9 17l6 2.5 6-2.5v-13L15 6.5 9 4z"/><path d="M9 4v13M15 6.5v13"/>',
    list: '<path d="M8 6h12M8 12h12M8 18h12"/><circle cx="4" cy="6" r="1"/><circle cx="4" cy="12" r="1"/><circle cx="4" cy="18" r="1"/>',
    settings: '<circle cx="12" cy="12" r="3"/><path d="M12 2.5v3M12 18.5v3M2.5 12h3M18.5 12h3M5.3 5.3l2.1 2.1M16.6 16.6l2.1 2.1M5.3 18.7l2.1-2.1M16.6 7.4l2.1-2.1"/>',
    plus: '<path d="M12 5v14M5 12h14"/>',
    search: '<circle cx="11" cy="11" r="6.5"/><path d="m20 20-4.2-4.2"/>',
    close: '<path d="M6 6l12 12M18 6 6 18"/>',
    menu: '<path d="M4 7h16M4 12h16M4 17h16"/>',
    back: '<path d="M10 6l-6 6 6 6M4 12h16"/>',
    share: '<path d="M12 15V4M8 8l4-4 4 4"/><path d="M5 13v5a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2v-5"/>',
    refresh: '<path d="M20 11a8 8 0 0 0-14.5-4.5L4 8"/><path d="M4 4v4h4"/><path d="M4 13a8 8 0 0 0 14.5 4.5L20 16"/><path d="M20 20v-4h-4"/>',
    trash: '<path d="M4 7h16M10 4h4M6 7l1 12a2 2 0 0 0 2 2h6a2 2 0 0 0 2-2l1-12M10 11v6M14 11v6"/>',
    edit: '<path d="M4 20h4L19 9l-4-4L4 16v4z"/><path d="m13.5 6.5 4 4"/>',
    external: '<path d="M14 5h5v5M19 5l-8 8"/><path d="M18 14v4a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h4"/>',
    key: '<circle cx="8" cy="15" r="4"/><path d="m11 12 8-8M16 7l3 3M14 9l2 2"/>',
    stop: '<rect x="6" y="6" width="12" height="12" rx="2"/>',
    play: '<path d="M8 5v14l11-7-11-7z"/>'
  };
  function icon(name, cls) {
    var wrap = document.createElement('span');
    wrap.innerHTML = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false">' + (ICONS[name] || '') + '</svg>';
    var svg = wrap.firstChild;
    if (cls) svg.setAttribute('class', cls);
    return svg;
  }

  // The BUZZ mark for this tool: a honeycomb cell holding a 3×3 scan grid.
  function brandMark() {
    var wrap = document.createElement('span');
    wrap.innerHTML = '<svg class="brand-mark" viewBox="0 0 40 40" aria-hidden="true" focusable="false">' +
      '<path d="M20 2.5 35.2 11.25v17.5L20 37.5 4.8 28.75v-17.5z" fill="#ffce1c" stroke="#111" stroke-width="2.4" stroke-linejoin="round"/>' +
      '<g fill="#111"><circle cx="13.5" cy="14" r="1.9"/><circle cx="20" cy="14" r="1.9"/><circle cx="26.5" cy="14" r="1.9"/>' +
      '<circle cx="13.5" cy="20" r="1.9"/><circle cx="20" cy="20" r="3.1"/><circle cx="26.5" cy="20" r="1.9"/>' +
      '<circle cx="13.5" cy="26" r="1.9"/><circle cx="20" cy="26" r="1.9"/><circle cx="26.5" cy="26" r="1.9"/></g></svg>';
    return wrap.firstChild;
  }

  // ── Toast and hover tooltip ─────────────────────────────────────────────────
  var toastTimer = null;
  function toast(text, ms) {
    var el = document.getElementById('toast');
    if (!el) return;
    el.textContent = text; el.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { el.hidden = true; }, ms || 3200);
  }
  function tip(text, x, y) {
    var el = document.getElementById('tip');
    if (!el) return;
    if (!text) { el.hidden = true; return; }
    el.textContent = text; el.hidden = false;
    var w = el.offsetWidth, hgt = el.offsetHeight;
    var left = Math.max(6, Math.min(window.innerWidth - w - 6, x - w / 2));
    var top = y - hgt - 10; if (top < 6) top = y + 14;
    el.style.left = left + 'px'; el.style.top = top + 'px';
  }

  // ── Dialogs ─────────────────────────────────────────────────────────────────
  var openModals = [];
  function modal(opts) {
    var root = document.getElementById('modal-root');
    var lastFocus = document.activeElement;
    var titleId = 'm-' + Math.random().toString(36).slice(2, 8);
    var body = h('div', { class: 'modal-body' });
    var foot = h('div', { class: 'modal-foot' });
    var box = h('div', { class: 'modal' + (opts.wide ? ' modal-wide' : ''), role: 'dialog', 'aria-modal': 'true', 'aria-labelledby': titleId },
      h('div', { class: 'modal-head' },
        h('h2', { class: 'modal-title', id: titleId, text: opts.title }),
        h('button', { class: 'btn btn-quiet btn-icon', type: 'button', 'aria-label': i18n.t('common.close'), onclick: function () { api.close(); } }, icon('close'))),
      body, foot);
    var back = h('div', { class: 'modal-back' }, box);
    back.addEventListener('mousedown', function (e) { if (e.target === back) api.close(); });
    function onKey(e) {
      if (e.key === 'Escape' && openModals[openModals.length - 1] === api) { e.stopPropagation(); api.close(); }
      if (e.key === 'Tab') {
        var f = box.querySelectorAll('button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea, summary, [tabindex]:not([tabindex="-1"])');
        if (!f.length) return;
        var first = f[0], last = f[f.length - 1];
        if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
        else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
      }
    }
    var api = {
      el: box, body: body, foot: foot, closed: false,
      close: function (result) {
        if (api.closed) return;
        api.closed = true;
        document.removeEventListener('keydown', onKey, true);
        if (back.parentNode) back.parentNode.removeChild(back);
        openModals = openModals.filter(function (m) { return m !== api; });
        if (lastFocus && lastFocus.focus) { try { lastFocus.focus(); } catch (e) { /* element is gone */ } }
        if (opts.onClose) opts.onClose(result);
      }
    };
    document.addEventListener('keydown', onKey, true);
    root.appendChild(back);
    openModals.push(api);
    if (opts.render) opts.render(api);
    setTimeout(function () {
      var target = box.querySelector('[autofocus]') || box.querySelector('input, select, textarea') || box.querySelector('.modal-foot .btn-primary') || box.querySelector('button');
      if (target) target.focus();
    }, 30);
    return api;
  }

  function confirmDialog(opts) {
    return new Promise(function (resolve) {
      var settled = false;
      var m = modal({
        title: opts.title,
        onClose: function () { if (!settled) resolve(false); },
        render: function (api) {
          mount(api.body, h('p', { class: 'modal-lead', text: opts.text }));
          mount(api.foot,
            h('button', { class: 'btn', type: 'button', onclick: function () { api.close(); } }, i18n.t('common.cancel')),
            h('button', { class: 'btn ' + (opts.danger ? 'btn-danger' : 'btn-primary'), type: 'button', autofocus: 'autofocus',
              onclick: function () { settled = true; resolve(true); api.close(); } }, opts.okLabel || i18n.t('common.delete')));
        }
      });
      return m;
    });
  }

  // Keyword chips with an input: Enter or comma adds, × removes.
  function chipInput(opts) {
    var values = opts.values;
    var list = h('div', { class: 'chips' });
    var input = h('input', { class: 'input', type: 'text', id: opts.id, placeholder: opts.placeholder || '', autocomplete: 'off' });
    function draw() {
      mount(list, values.map(function (v, i) {
        return h('span', { class: 'chip' }, h('bdi', { text: v }),
          h('button', { class: 'chip-x', type: 'button', 'aria-label': i18n.t('biz.keywords.remove', { kw: v }),
            onclick: function () { values.splice(i, 1); draw(); if (opts.onChange) opts.onChange(values); } }, '×'));
      }));
      list.hidden = !values.length;
    }
    function commit() {
      var raw = input.value.split(',').map(function (s) { return s.trim().replace(/\s+/g, ' '); }).filter(Boolean);
      var changed = false;
      raw.forEach(function (v) {
        var exists = values.some(function (x) { return BRT.core.normKeyword(x) === BRT.core.normKeyword(v); });
        if (!exists && v.length <= 120) { values.push(v); changed = true; }
      });
      input.value = '';
      if (changed) { draw(); if (opts.onChange) opts.onChange(values); }
    }
    input.addEventListener('keydown', function (e) {
      if (e.key === 'Enter' || e.key === ',') { e.preventDefault(); commit(); }
      else if (e.key === 'Backspace' && !input.value && values.length) { values.pop(); draw(); if (opts.onChange) opts.onChange(values); }
    });
    input.addEventListener('blur', commit);
    draw();
    return { el: h('div', null, input, h('div', { style: { height: '6px' } }), list), input: input, commit: commit, redraw: draw };
  }

  function download(blob, filename) {
    var url = URL.createObjectURL(blob);
    var a = h('a', { href: url, download: filename });
    document.body.appendChild(a); a.click();
    setTimeout(function () { URL.revokeObjectURL(url); a.remove(); }, 1500);
  }

  BRT.ui = {
    h: h, clear: clear, mount: mount, icon: icon, brandMark: brandMark,
    toast: toast, tip: tip, modal: modal, confirm: confirmDialog, chipInput: chipInput, download: download
  };
})();
