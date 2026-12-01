// Every piece of interface text the code asks for must exist in both languages.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const i18n = require('../assets/js/i18n.js');

const dir = path.join(__dirname, '..', 'assets', 'js');
const sources = fs.readdirSync(dir).filter(f => f.endsWith('.js') && f !== 'i18n.js')
  .map(f => fs.readFileSync(path.join(dir, f), 'utf8')).join('\n');

test('all keys used in the code exist in Hebrew and English', () => {
  const used = new Set();
  // keys ending in a dot are prefixes completed at run time; the next test covers those
  for (const m of sources.matchAll(/\bt\(\s*'([a-zA-Z0-9_.]+)'/g)) if (!m[1].endsWith('.')) used.add(m[1]);
  assert.ok(used.size > 150, 'found ' + used.size + ' keys');
  const missing = [];
  for (const k of used) for (const lang of ['he', 'en']) if (!(k in i18n.dict[lang])) missing.push(lang + ':' + k);
  assert.deepEqual(missing, []);
});

test('keys built at run time exist too', () => {
  const dynamic = [];
  for (let i = 0; i < 8; i++) dynamic.push('dir.' + i);
  for (const k of [1, 2, 3, 4]) dynamic.push('res.class.' + k);
  for (const k of ['key', 'disabled', 'blocked', 'referrer', 'billing', 'quota', 'network', 'server', 'cap', 'bad', 'unknown']) dynamic.push('err.' + k);
  for (const k of ['done', 'running', 'incomplete', 'queued']) dynamic.push('scans.status.' + k);
  for (const k of [20, 60]) dynamic.push('scan.depth.' + k);
  for (const k of dynamic) for (const lang of ['he', 'en']) assert.ok(k in i18n.dict[lang], lang + ':' + k);
});

test('both languages define the same keys and placeholders', () => {
  const he = Object.keys(i18n.dict.he).sort(), en = Object.keys(i18n.dict.en).sort();
  assert.deepEqual(he, en);
  const vars = s => (s.match(/\{\w+\}/g) || []).sort().join(',');
  for (const k of he) assert.equal(vars(i18n.dict.he[k]), vars(i18n.dict.en[k]), 'placeholders differ for ' + k);
});

test('formatting helpers', () => {
  assert.equal(i18n.t('res.of', { a: 3, b: 49 }, 'en'), '3 of 49');
  assert.equal(i18n.t('no.such.key'), 'no.such.key');
  assert.equal(i18n.fmtPct(0.612), '61%');
  assert.equal(i18n.fmtDistance(0.25, 'en'), '250 m');
  assert.equal(i18n.fmtDistance(1.5, 'en'), '1.5 km');
  assert.equal(i18n.fmtDistance(2, 'en'), '2 km');
  assert.equal(i18n.dir('he'), 'rtl'); assert.equal(i18n.dir('en'), 'ltr');
});
