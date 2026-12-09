// The version stamp: an open tab reloads itself when the server has another version
// (assets/js/update.js), so the stamp must follow every change to a shipped file.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const core = require('../assets/js/core.js');

const root = path.join(__dirname, '..');
const page = fs.readFileSync(path.join(root, 'index.html'), 'utf8');
const versionFile = fs.readFileSync(path.join(root, 'assets', 'js', 'version.js'), 'utf8');

test('the stamp is up to date with the shipped files', () => {
  const run = spawnSync('python3', [path.join(root, 'tools', 'stamp_version.py'), '--check'], { encoding: 'utf8' });
  assert.equal(run.status, 0, (run.stderr || run.stdout || '').trim());
});

test('the page, its scripts and its styles all carry the same stamp', () => {
  const version = core.parseVersion(versionFile);
  assert.match(version, /^[0-9a-f]{10}$/);
  const meta = page.match(/<meta name="brt-version" content="([^"]*)">/);
  assert.ok(meta, 'the page says which version it is');
  assert.equal(meta[1], version);
  const local = [...page.matchAll(/(?:src|href)="(assets\/[^"]+)"/g)].map((m) => m[1]);
  assert.ok(local.length >= 14, 'found ' + local.length + ' local files');
  local.forEach((ref) => assert.ok(ref.endsWith('?v=' + version), ref));
});

test('the version file is loaded first and the update check right after the shared logic', () => {
  const scripts = [...page.matchAll(/<script src="assets\/([^"?]+)/g)].map((m) => m[1]);
  assert.equal(scripts[0], 'js/version.js');
  assert.ok(scripts.indexOf('js/update.js') > scripts.indexOf('js/core.js'));
  assert.ok(scripts.indexOf('js/update.js') < scripts.indexOf('js/app.js'));
});

test('the page may ask its own server which version is published', () => {
  const policy = page.match(/Content-Security-Policy" content="([^"]*)"/)[1];
  assert.match(policy, /connect-src 'self' /);
  assert.match(policy, /script-src 'self';/);   // and still runs nothing but its own files
});
