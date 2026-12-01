// Run with:  node --test tests/
const test = require('node:test');
const assert = require('node:assert/strict');
const core = require('../assets/js/core.js');

test('grid: size, ordering and spacing', () => {
  const g = core.generateGrid(32.0853, 34.7818, 5, 1);
  assert.equal(g.length, 25);
  // centre point is the middle of the grid
  const mid = g[12];
  assert.equal(mid.r, 2); assert.equal(mid.c, 2);
  assert.ok(Math.abs(mid.lat - 32.0853) < 1e-6 && Math.abs(mid.lng - 34.7818) < 1e-6);
  // row 0 is north, column 0 is west
  assert.ok(g[0].lat > g[20].lat);
  assert.ok(g[0].lng < g[4].lng);
  // neighbours are ~1 km apart in both directions
  const ew = core.haversineKm(g[0].lat, g[0].lng, g[1].lat, g[1].lng);
  const ns = core.haversineKm(g[0].lat, g[0].lng, g[5].lat, g[5].lng);
  assert.ok(Math.abs(ew - 1) < 0.01, 'east-west ' + ew);
  assert.ok(Math.abs(ns - 1) < 0.01, 'north-south ' + ns);
});

test('grid: even sizes are centred between points', () => {
  const g = core.generateGrid(40, -74, 4, 2);
  const b = core.gridBounds(g);
  assert.ok(Math.abs((b.north + b.south) / 2 - 40) < 1e-5);
  assert.ok(Math.abs((b.east + b.west) / 2 + 74) < 1e-5);
});

test('compass sectors', () => {
  assert.equal(core.compassSector(32, 34, 32.1, 34), 0);      // north
  assert.equal(core.compassSector(32, 34, 32, 34.1), 2);      // east
  assert.equal(core.compassSector(32, 34, 31.9, 34), 4);      // south
  assert.equal(core.compassSector(32, 34, 32, 33.9), 6);      // west
  assert.equal(core.compassSector(32, 34, 32.1, 34.118), 1);  // north-east
  assert.equal(core.compassSector(32, 34, 32, 34), -1);
});

test('rank classes and labels', () => {
  assert.equal(core.rankClass(1, 20), 1);
  assert.equal(core.rankClass(3, 20), 1);
  assert.equal(core.rankClass(4, 20), 2);
  assert.equal(core.rankClass(10, 20), 2);
  assert.equal(core.rankClass(11, 20), 3);
  assert.equal(core.rankClass(20, 20), 3);
  assert.equal(core.rankClass(0, 20), 4);   // not found in a top-20 scan
  assert.equal(core.rankClass(34, 60), 4);
  assert.equal(core.rankClass(0, 60), 5);   // not found in a top-60 scan
  assert.equal(core.rankLabel(7, 20), '7');
  assert.equal(core.rankLabel(0, 20), '20+');
  assert.equal(core.rankLabel(0, 60), '60+');
});

test('stats: misses count as depth+1, pending points are ignored', () => {
  const s = core.statsFromRanks([1, 2, 3, 0, 12, null], 20);
  assert.equal(s.n, 5); assert.equal(s.total, 6);
  assert.equal(s.found, 4);
  assert.equal(s.top3, 3); assert.equal(s.top10, 3); assert.equal(s.top20, 4);
  assert.ok(Math.abs(s.avg - (1 + 2 + 3 + 21 + 12) / 5) < 1e-9);
  assert.ok(Math.abs(s.avgFound - (1 + 2 + 3 + 12) / 4) < 1e-9);
  assert.deepEqual(s.classes, [3, 0, 1, 1, 0]);
  assert.equal(s.best, 1); assert.equal(s.worst, 21);
  const empty = core.statsFromRanks([null, null], 20);
  assert.equal(empty.avg, null); assert.equal(empty.n, 0);
});

function tinyScan() {
  // dict: 0 = us, 1..3 = rivals. Three points with data, one pending.
  return {
    depth: 20, targetIdx: 0,
    dict: ['US', 'A', 'B', 'C'],
    points: [
      { rank: 1, ids: [0, 1, 2] },
      { rank: 3, ids: [1, 2, 0, 3] },
      { rank: 0, ids: [1, 3] },
      { rank: null, ids: null }
    ]
  };
}

test('competitors: aggregation and ordering', () => {
  const { rows, points } = core.competitors(tinyScan());
  assert.equal(points, 3);
  assert.equal(rows[0].placeId, 'A');           // in the top 3 at every point
  assert.equal(rows[0].top3, 3);
  assert.ok(Math.abs(rows[0].avgRank - (2 + 1 + 1) / 3) < 1e-9);
  const us = rows.find(r => r.isTarget);
  assert.equal(us.appearances, 2);
  assert.equal(us.top3, 2);
  assert.ok(Math.abs(us.appearancePct - 2 / 3) < 1e-9);
  assert.deepEqual(core.ranksFor(tinyScan(), 3), [0, 4, 2, null]);
});

test('name resolution picks the point that names the most unknown places', () => {
  const scan = tinyScan();
  const unresolved = new Set(['A', 'B', 'C']);
  const first = core.nextNamingPoint(scan, unresolved, new Set());
  assert.equal(first.index, 1); assert.equal(first.count, 3);
  const none = core.nextNamingPoint(scan, new Set(), new Set());
  assert.equal(none, null);
  assert.deepEqual([...core.listedPlaceIds(scan)].sort(), ['A', 'B', 'C', 'US']);
});

test('demo scans are deterministic and behave like a real one', () => {
  const opts = { seed: 'demo-1', lat: 32.0853, lng: 34.7818, size: 7, spacingKm: 1, depth: 20, strength: 0.6 };
  const a = core.demoResults(opts), b = core.demoResults(opts);
  assert.deepEqual(a.points.map(p => p.rank), b.points.map(p => p.rank));
  assert.equal(a.points.length, 49);
  a.points.forEach(p => {
    assert.ok(p.ids.length <= 20);
    assert.equal(new Set(p.ids).size, p.ids.length, 'no duplicates in a result list');
    const pos = p.ids.indexOf(0);
    assert.equal(p.rank, pos >= 0 ? pos + 1 : 0);
  });
  // a stronger business ranks better on the same competitor field
  const weak = core.statsFromRanks(core.demoResults({ ...opts, strength: 0.3 }).points.map(p => p.rank), 20);
  const strong = core.statsFromRanks(core.demoResults({ ...opts, strength: 0.95 }).points.map(p => p.rank), 20);
  assert.ok(strong.avg < weak.avg, `strong ${strong.avg} vs weak ${weak.avg}`);
  // ranks fall off with distance: the centre is at least as good as the corners on average
  const centre = core.effectiveRank(a.points[24].rank, 20);
  const corners = [0, 6, 42, 48].map(i => core.effectiveRank(a.points[i].rank, 20));
  assert.ok(centre <= corners.reduce((x, y) => x + y, 0) / 4);
});

test('share links round-trip', async () => {
  const demo = core.demoResults({ seed: 'share', lat: 31.2457, lng: 34.7925, size: 5, spacingKm: 2, depth: 20, strength: 0.7 });
  const scan = {
    id: 's1', keyword: 'מנעולן', gridSize: 5, spacingKm: 2, depth: 20,
    center: { lat: 31.2457, lng: 34.7925, label: 'באר שבע' },
    points: demo.points, dict: demo.dict, targetIdx: 0, status: 'done',
    completedAt: '2026-11-30T10:00:00.000Z', demo: true
  };
  const names = { 'demo:target': { name: 'העסק שלי' }, 'demo:c1': { name: 'מתחרה <b>1</b>' } };
  const rep = core.buildReport(scan, { name: 'העסק שלי' }, names, 'he');
  const str = await core.encodeReport(rep);
  assert.match(str, /^[zj][A-Za-z0-9_-]+$/);
  const back = await core.decodeReport(str);
  assert.deepEqual(back, rep);
  const rebuilt = core.scanFromReport(back);
  assert.deepEqual(rebuilt.points.map(p => p.rank), scan.points.map(p => p.rank));
  assert.equal(rebuilt.keyword, 'מנעולן');
  assert.equal(rebuilt.center.label, 'באר שבע');
  await assert.rejects(core.decodeReport('zAAAA'), /bad_link/);
  await assert.rejects(core.decodeReport('j' + Buffer.from('{"v":1,"g":3,"r":[1],"c":[1,2]}').toString('base64url')), /bad_link/);
});

test('parsing what people paste', () => {
  assert.equal(core.extractPlaceId('ChIJOR6AZXwyv2wRkEL53NqRvBk'), 'ChIJOR6AZXwyv2wRkEL53NqRvBk');
  assert.equal(core.extractPlaceId('https://www.google.com/maps/place/?q=place_id:ChIJOR6AZXwyv2wRkEL53NqRvBk'), 'ChIJOR6AZXwyv2wRkEL53NqRvBk');
  assert.equal(core.extractPlaceId('המרכז הארצי ללימודים'), '');
  assert.deepEqual(core.extractLatLng('32.0853, 34.7818'), { lat: 32.0853, lng: 34.7818 });
  assert.deepEqual(core.extractLatLng('https://www.google.com/maps/place/X/@31.2457,34.7925,15z'), { lat: 31.2457, lng: 34.7925 });
  assert.equal(core.extractLatLng('תל אביב'), null);
  assert.equal(core.extractLatLng('99.5, 34'), null);
  assert.equal(core.extractPlaceName('https://www.google.com/maps/place/See+Security+College/@32.08,34.80,17z'), 'See Security College');
  assert.equal(core.normKeyword('  קורס   סייבר '), 'קורס סייבר');
});

test('usage month follows Pacific time', () => {
  // 2026-12-01 05:00 UTC is still 30 November in Los Angeles
  assert.equal(core.usageMonth(new Date('2026-12-01T05:00:00Z')), '2026-11');
  assert.equal(core.usageMonth(new Date('2026-12-01T09:00:00Z')), '2026-12');
});

test('automatic search radius', () => {
  assert.equal(core.autoRadiusM(0.25), 500);
  assert.equal(core.autoRadiusM(1), 1000);
  assert.equal(core.autoRadiusM(5), 5000);
  assert.equal(core.autoRadiusM(25), 10000);
});

test('a crafted report link cannot smuggle bad values in', () => {
  const ok = core.sanitizeReport({ v: 1, b: 'x'.repeat(500), k: 'k', t: 'not a date', g: 2, s: 1, c: [32, 34.8], d: 99,
    r: [1, 'abc', 500, -7], m: [['<img src=x onerror=1>', '3.2', 150, -5, 'yes'], 'junk'], l: 'xx', x: 0 });
  assert.equal(ok.b.length, 200);
  assert.equal(ok.t, '');
  assert.equal(ok.d, 20);
  assert.deepEqual(ok.r, [1, -1, -1, -1]);
  assert.deepEqual(ok.m, [['<img src=x onerror=1>', 3.2, 100, 0, 1]]);   // kept as plain text, numbers clamped
  assert.equal(ok.l, 'he');
  assert.throws(() => core.sanitizeReport({ v: 1, g: 3, s: 1, c: [32, 34], r: [1, 2] }), /bad_link/);
  assert.throws(() => core.sanitizeReport({ v: 1, g: 1, s: 1, c: [320, 34], r: [1] }), /bad_link/);
  assert.throws(() => core.sanitizeReport({ v: 1, g: 1, s: 5000, c: [32, 34], r: [1] }), /bad_link/);
});

test('backup records are validated before they are stored', () => {
  const demo = core.demoResults({ seed: 'v', lat: 32, lng: 34.8, size: 3, spacingKm: 1, depth: 20 });
  const good = { id: 's', businessId: 'b', keyword: 'k', gridSize: 3, spacingKm: 1, center: { lat: 32, lng: 34.8 },
    dict: demo.dict, points: demo.points };
  assert.equal(core.validScan(good), true);
  assert.equal(core.validScan({ ...good, gridSize: 4 }), false);                       // wrong number of points
  assert.equal(core.validScan({ ...good, dict: ['only-one'] }), false);                // result ids point outside the dictionary
  assert.equal(core.validScan({ ...good, center: { lat: 'x', lng: 1 } }), false);
  assert.equal(core.validScan({ ...good, points: good.points.map(p => ({ ...p, rank: -3 })) }), false);
  assert.equal(core.validScan(null), false);
  assert.equal(core.validBusiness({ id: 'b', name: 'n', lat: 32, lng: 34, keywords: ['a'] }), true);
  assert.equal(core.validBusiness({ id: 'b', name: 'n', lat: '32' }), false);
  assert.equal(core.validBusiness({ id: 'b', name: 'n', keywords: [1] }), false);
  const place = core.cleanPlace({ id: 'p', name: 'x', uri: 'javascript:alert(1)', rating: '5', extra: 'dropped' });
  assert.equal(place.uri, '');                                                         // only https links survive
  assert.equal(place.rating, null);
  assert.equal('extra' in place, false);
  assert.equal(core.cleanPlace({ id: 'p', uri: 'https://maps.google.com/?cid=1' }).uri, 'https://maps.google.com/?cid=1');
  assert.equal(core.cleanPlace({ name: 'no id' }), null);
});
