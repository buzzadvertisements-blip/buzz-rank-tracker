/*
 * BUZZ Rank Tracker — keeping an open tab on the published version.
 *
 * The app is a set of static files. A tab left open for days, or one the browser
 * restores from its own cache, goes on running the files it loaded and never sees
 * what was published since. This module asks the server which version is
 * published (one small request that skips the cache) and says when the tab is
 * behind. Reloading is left to the app, which knows when nothing would be lost.
 */
(function () {
  'use strict';
  var BRT = window.BRT = window.BRT || {};
  var core = BRT.core;

  var FILE = 'assets/js/version.js';
  var EVERY_MS = 15 * 60 * 1000;   // ask at most this often
  var AGAIN_MS = 10 * 60 * 1000;   // after a reload that did not help, do not reload unasked again for this long
  var KEY = 'brt.update';          // what this tab last reloaded for (kept for the tab's lifetime)

  var local = /^(localhost|127\.0\.0\.1)$/.test(location.hostname);
  if (local && window.__BRT_UPDATE_MS__ > 0) EVERY_MS = Number(window.__BRT_UPDATE_MS__);   // tests only

  var running = String(BRT.VERSION || '');
  var meta = document.querySelector('meta[name="brt-version"]');
  var page = meta ? String(meta.getAttribute('content') || '') : '';
  // Only the hosted, multi-file app has a server to ask: not the single-file build, not a file:// page.
  var enabled = /^https?:$/.test(location.protocol) && !!running && !!page;

  var published = '';   // the last version the server reported
  var lastAsk = 0;
  var asking = null;

  function read() { try { return JSON.parse(sessionStorage.getItem(KEY) || 'null'); } catch (e) { return null; } }
  function write(v) { try { sessionStorage.setItem(KEY, JSON.stringify(v)); return true; } catch (e) { return false; } }
  // Without a place to note "this tab already reloaded for that version", an unasked
  // reload could repeat without end: then the page only ever offers the reload.
  var canRemember = write(read());

  // Behind: the server has another version, or the page and its scripts are from
  // different versions (the browser kept an old copy of one of them).
  function behind() {
    if (!enabled) return false;
    return (!!published && published !== running) || page !== running;
  }
  function target() { return published && published !== running ? published : page + '+' + running; }

  // Resolves to behind(). Never rejects: offline, or a host that is down, is "not behind".
  function check(force) {
    if (!enabled) return Promise.resolve(false);
    if (asking) return asking;
    if (!force && Date.now() - lastAsk < EVERY_MS) return Promise.resolve(behind());
    lastAsk = Date.now();
    asking = fetch(FILE + '?t=' + lastAsk, { cache: 'no-store', credentials: 'omit' }).then(function (res) {
      if (!res.ok) throw new Error('http ' + res.status);
      return res.text();
    }).then(function (text) {
      var v = core.parseVersion(text);
      if (v) published = v;
    }).catch(function () { /* keep what is known */ }).then(function () { asking = null; return behind(); });
    return asking;
  }

  // A reload that did not bring the new version (the host was still handing out the
  // old files) must not become a loop: one unasked reload per version, then wait.
  function mayReload() {
    if (!canRemember) return false;
    var last = read();
    return !(last && last.target === target() && Date.now() - last.at < AGAIN_MS);
  }
  var reloading = false;
  function reload() {
    if (reloading) return;
    reloading = true;
    write({ target: target(), at: Date.now() });
    location.reload();
  }

  // The page and its scripts are from different versions: known without asking anyone,
  // and before the app has started, so nothing can be lost. Reload at once; the app
  // sees reloading() and does not start in between.
  if (behind() && mayReload()) reload();

  BRT.update = {
    enabled: enabled, running: running, EVERY_MS: EVERY_MS,
    check: check, behind: behind, mayReload: mayReload, reload: reload,
    reloading: function () { return reloading; }
  };
})();
