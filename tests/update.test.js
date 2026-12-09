// The update check (assets/js/update.js) run outside a browser, with stand-ins for
// the page, its storage and the server.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const core = require('../assets/js/core.js');

const source = fs.readFileSync(path.join(__dirname, '..', 'assets', 'js', 'update.js'), 'utf8');

// opts: page / running (the versions of index.html and of the scripts), published (what
// the server answers; null = unreachable), storage ('ok' | 'blocked'), kept (what this
// tab's storage already holds), protocol
function load(opts) {
  const env = { reloads: 0, asked: 0, mem: Object.assign({}, opts.kept) };
  const sessionStorage = opts.storage === 'blocked'
    ? { getItem() { throw new Error('blocked'); }, setItem() { throw new Error('blocked'); } }
    : { getItem: (k) => (k in env.mem ? env.mem[k] : null), setItem: (k, v) => { env.mem[k] = String(v); } };
  const window = { BRT: { VERSION: opts.running, core } };
  const document = { querySelector: () => (opts.page === null ? null : { getAttribute: () => opts.page }) };
  const location = { protocol: opts.protocol || 'https:', hostname: 'example.org', reload() { env.reloads++; } };
  env.published = opts.published === undefined ? opts.running : opts.published;
  const fetch = (url, init) => {
    env.asked++;
    env.lastUrl = url; env.lastInit = init;
    if (env.published === null) return Promise.reject(new Error('offline'));
    return Promise.resolve({ ok: true, text: () => Promise.resolve("BRT.VERSION = '" + env.published + "';") });
  };
  new Function('window', 'document', 'location', 'sessionStorage', 'fetch', source)(window, document, location, sessionStorage, fetch);
  env.update = window.BRT.update;
  return env;
}

test('an up-to-date tab is not behind, and asks the server without the cache', async () => {
  const env = load({ page: 'v1', running: 'v1' });
  assert.equal(env.update.enabled, true);
  assert.equal(env.update.behind(), false);
  assert.equal(await env.update.check(true), false);
  assert.equal(env.asked, 1);
  assert.match(env.lastUrl, /^assets\/js\/version\.js\?t=\d+$/);
  assert.equal(env.lastInit.cache, 'no-store');
  assert.equal(env.reloads, 0);
});

test('a newer version on the server puts the tab behind; reloading is left to the app', async () => {
  const env = load({ page: 'v1', running: 'v1', published: 'v2' });
  assert.equal(await env.update.check(true), true);
  assert.equal(env.reloads, 0);
  assert.equal(env.update.mayReload(), true);
  env.update.reload();
  env.update.reload();                                   // asked twice: one reload
  assert.equal(env.reloads, 1);
  assert.equal(env.update.reloading(), true);
  assert.equal(JSON.parse(env.mem['brt.update']).target, 'v2');
});

test('a reload that did not bring the new version is not repeated by itself', async () => {
  // the tab reloaded for v2 a minute ago and is still on v1: the host hands out old files
  const recent = { 'brt.update': JSON.stringify({ target: 'v2', at: Date.now() - 60 * 1000 }) };
  const env = load({ page: 'v1', running: 'v1', published: 'v2', kept: recent });
  assert.equal(await env.update.check(true), true);
  assert.equal(env.update.mayReload(), false);
  // ten minutes later it may try once more, and for another version at once
  const old = { 'brt.update': JSON.stringify({ target: 'v2', at: Date.now() - 11 * 60 * 1000 }) };
  const later = load({ page: 'v1', running: 'v1', published: 'v2', kept: old });
  await later.update.check(true);
  assert.equal(later.update.mayReload(), true);
  const other = load({ page: 'v1', running: 'v1', published: 'v3', kept: recent });
  await other.update.check(true);
  assert.equal(other.update.mayReload(), true);
});

test('a page and scripts from different versions reload at once, before the app starts', () => {
  const env = load({ page: 'v0', running: 'v1' });
  assert.equal(env.reloads, 1);
  assert.equal(env.update.reloading(), true);
  assert.equal(env.asked, 0);                            // known without asking anyone
  // and only once: after that reload the same mix is left for the bar
  const again = load({ page: 'v0', running: 'v1', kept: env.mem });
  assert.equal(again.reloads, 0);
  assert.equal(again.update.behind(), true);
  assert.equal(again.update.mayReload(), false);
});

test('without storage to remember a reload, the page never reloads by itself', async () => {
  const env = load({ page: 'v0', running: 'v1', storage: 'blocked' });
  assert.equal(env.reloads, 0);
  assert.equal(env.update.behind(), true);
  assert.equal(env.update.mayReload(), false);
});

test('an unreachable server, or an answer that is no version, is not "behind"', async () => {
  const offline = load({ page: 'v1', running: 'v1', published: null });
  assert.equal(await offline.update.check(true), false);
  const junk = load({ page: 'v1', running: 'v1', published: '<html>' });
  assert.equal(await junk.update.check(true), false);
});

test('checks are spaced out, and one answer serves everyone who asked meanwhile', async () => {
  const env = load({ page: 'v1', running: 'v1' });
  const [a, b] = await Promise.all([env.update.check(true), env.update.check(true)]);
  assert.deepEqual([a, b], [false, false]);
  assert.equal(env.asked, 1);
  env.published = 'v2';
  assert.equal(await env.update.check(), false);         // asked a moment ago: not again yet
  assert.equal(env.asked, 1);
  assert.equal(await env.update.check(true), true);
  assert.equal(env.asked, 2);
});

test('nothing to ask for a single file, a file:// page, or an unstamped page', async () => {
  for (const opts of [{ page: null, running: 'v1' }, { page: 'v1', running: 'v1', protocol: 'file:' }, { page: 'v1', running: '' }]) {
    const env = load(Object.assign({ published: 'v2' }, opts));
    assert.equal(env.update.enabled, false);
    assert.equal(await env.update.check(true), false);
    assert.equal(env.update.behind(), false);
    assert.equal(env.asked, 0);
    assert.equal(env.reloads, 0);
  }
});
