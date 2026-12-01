/*
 * BUZZ Rank Tracker — the trend chart (average rank over time), drawn as SVG.
 * One series, so no legend: the block title names it. Position 1 is at the top.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var NS = 'http://www.w3.org/2000/svg';

  function el(name, attrs, text) {
    var n = document.createElementNS(NS, name);
    if (attrs) Object.keys(attrs).forEach(function (k) { n.setAttribute(k, attrs[k]); });
    if (text !== undefined) n.textContent = text;
    return n;
  }

  function niceMax(v) {
    if (v <= 5) return 5;
    if (v <= 10) return 10;
    if (v <= 21) return 21;
    return 61;
  }

  // items: [{ t: ms, avg: number, id, now: boolean, tip: string, short: string }] in time order.
  function trend(container, items, opts) {
    opts = opts || {};
    var W = 344, H = 156;
    var m = { top: 18, right: 14, bottom: 24, left: 26 };
    var pw = W - m.left - m.right, ph = H - m.top - m.bottom;
    var yMax = niceMax(Math.max.apply(null, items.map(function (d) { return d.avg; })));
    var t0 = items[0].t, t1 = items[items.length - 1].t;
    var byTime = t1 - t0 >= 24 * 3600 * 1000;

    function x(i) {
      if (items.length === 1) return m.left + pw / 2;
      if (byTime) return m.left + (items[i].t - t0) / (t1 - t0) * pw;
      return m.left + i / (items.length - 1) * pw;
    }
    function y(v) { return m.top + (v - 1) / (yMax - 1) * ph; }

    var svg = el('svg', { viewBox: '0 0 ' + W + ' ' + H, role: 'img', 'aria-label': opts.label || '' });
    // The time axis always runs left to right, also in a right-to-left page.
    svg.style.direction = 'ltr';

    [1, Math.round((1 + yMax) / 2), yMax].forEach(function (v) {
      svg.appendChild(el('line', { class: 'grid', x1: m.left, x2: W - m.right, y1: y(v), y2: y(v) }));
      svg.appendChild(el('text', { class: 'axis-text', x: m.left - 6, y: y(v) + 4, 'text-anchor': 'end' }, String(v)));
    });

    var pts = items.map(function (d, i) { return [x(i), y(d.avg)]; });
    if (pts.length > 1) {
      var line = pts.map(function (p, i) { return (i ? 'L' : 'M') + p[0].toFixed(1) + ' ' + p[1].toFixed(1); }).join(' ');
      var base = y(yMax);
      svg.appendChild(el('path', { class: 'area', d: line + ' L' + pts[pts.length - 1][0].toFixed(1) + ' ' + base + ' L' + pts[0][0].toFixed(1) + ' ' + base + ' Z' }));
      svg.appendChild(el('path', { class: 'line', d: line }));
    }

    var cross = el('line', { class: 'cross', y1: m.top, y2: m.top + ph, x1: 0, x2: 0, visibility: 'hidden' });
    svg.appendChild(cross);

    var dots = [];
    items.forEach(function (d, i) {
      var g = el('g');
      var hit = el('circle', { class: 'hit', cx: pts[i][0], cy: pts[i][1], r: 13, tabindex: 0, role: 'button', 'aria-label': d.tip });
      var dot = el('circle', { class: 'dot' + (d.now ? ' now' : ''), cx: pts[i][0], cy: pts[i][1], r: d.now ? 5 : 4 });
      g.appendChild(hit); g.appendChild(dot);
      svg.appendChild(g);
      dots.push(dot);
      function pick() { if (opts.onPick) opts.onPick(d.id); }
      hit.addEventListener('click', pick);
      hit.addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick(); } });
      hit.addEventListener('focus', function () { show(i); });
      hit.addEventListener('blur', hide);
    });

    // Direct labels, sparingly: the latest value, and the first when there is room.
    function valueLabel(i) {
      var above = pts[i][1] - 12 >= 12;
      svg.appendChild(el('text', {
        class: 'value', x: pts[i][0], y: above ? pts[i][1] - 11 : pts[i][1] + 20,
        'text-anchor': i === 0 && items.length > 1 ? 'start' : (i === items.length - 1 && items.length > 1 ? 'end' : 'middle')
      }, opts.fmt ? opts.fmt(items[i].avg) : String(items[i].avg)));
    }
    valueLabel(items.length - 1);
    if (items.length > 1 && pts[items.length - 1][0] - pts[0][0] > 70) valueLabel(0);

    svg.appendChild(el('text', { class: 'axis-text', x: m.left, y: H - 6, 'text-anchor': 'start' }, items[0].short));
    if (items.length > 1) svg.appendChild(el('text', { class: 'axis-text', x: W - m.right, y: H - 6, 'text-anchor': 'end' }, items[items.length - 1].short));

    function show(i) {
      cross.setAttribute('x1', pts[i][0]); cross.setAttribute('x2', pts[i][0]);
      cross.setAttribute('visibility', 'visible');
      dots.forEach(function (dn, k) { dn.classList.toggle('hover', k === i); });
      if (opts.tip) {
        var r = dots[i].getBoundingClientRect();
        opts.tip(items[i].tip, r.left + r.width / 2, r.top);
      }
    }
    function hide() {
      cross.setAttribute('visibility', 'hidden');
      dots.forEach(function (dn) { dn.classList.remove('hover'); });
      if (opts.tip) opts.tip(null);
    }
    // The pointer only has to be nearest to a point, not on it.
    svg.addEventListener('pointermove', function (e) {
      var r = svg.getBoundingClientRect();
      var px = (e.clientX - r.left) / r.width * W;
      var best = 0, bd = Infinity;
      pts.forEach(function (p, i) { var dd = Math.abs(p[0] - px); if (dd < bd) { bd = dd; best = i; } });
      show(best);
    });
    svg.addEventListener('pointerleave', hide);

    container.appendChild(svg);
    return svg;
  }

  BRT.charts = { trend: trend };
})();
