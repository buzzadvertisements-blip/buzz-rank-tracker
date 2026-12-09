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

test('a full Google Maps link gives the business, its point and its id', () => {
  // A service-area business: the API returns no location for it, the link does.
  const link = 'https://www.google.com/maps/place/Pro+Air+Services/@39.8884775,-104.895262,9z/data=!3m1!4b1!4m6!3m5' +
    '!1s0x4a1f9ce696bf91d9:0xc0773c3a8164d98c!8m2!3d39.8884776!4d-104.895262!16s%2Fg%2F11yq40vxkr?hl=en&entry=ttu';
  const p = core.parseMapsLink(link);
  assert.equal(p.isLink, true);
  assert.equal(p.name, 'Pro Air Services');
  assert.deepEqual(p.point, { lat: 39.8884776, lng: -104.895262 });
  // The id is a 64-bit number: it must survive as text, digit for digit.
  assert.equal(p.cid, '13868619799487371660');
  assert.equal(core.cidOfUri('https://maps.google.com/?cid=13868619799487371660&g_mp=Cidnb29nbGU'), p.cid);
  assert.equal(core.extractCid('https://www.google.com/maps?cid=13868619799487371660'), p.cid);
  assert.equal(core.cidOfUri('https://maps.google.com/?q=coffee'), '');
  // Zoom 9 centred on the business: Google framed an area on the order of 100 km.
  assert.ok(p.spanKm > 90 && p.spanKm < 180, String(p.spanKm));
  // The business's own point wins over the middle of the map view.
  assert.deepEqual(core.extractLatLng(link), { lat: 39.8884776, lng: -104.895262 });

  // After the map is moved, the view says nothing about the business's size or place.
  const moved = core.parseMapsLink(link.replace('@39.8884775,-104.895262,9z', '@39.5,-105.2,12z'));
  assert.deepEqual(moved.point, { lat: 39.8884776, lng: -104.895262 });
  assert.deepEqual(moved.view, { lat: 39.5, lng: -105.2 });
  assert.equal(moved.spanKm, null);

  // A link that only shows a map view has no point of its own; plain text is not a link.
  const viewOnly = core.parseMapsLink('https://www.google.com/maps/place/Some+Shop/@32.08,34.78,17z');
  assert.equal(viewOnly.point, null);
  assert.deepEqual(viewOnly.view, { lat: 32.08, lng: 34.78 });
  assert.equal(viewOnly.cid, '');
  assert.equal(core.parseMapsLink('Pro Air Services').isLink, false);
  assert.equal(core.parseMapsLink('www.google.com/maps/place/Some+Shop/data=!4m2!3m1!1s0x1:0xff').cid, '255');
  assert.equal(core.parseMapsLink('Some Shop google.com/maps').isLink, false);
  assert.equal(core.parseMapsLink('32.0853, 34.7818').point, null);
});

test('market and first-scan spacing follow where and how wide the business is', () => {
  assert.equal(core.marketForPoint(39.8884776, -104.895262), 'US');   // Denver
  assert.equal(core.marketForPoint(21.3, -157.85), 'US');             // Honolulu
  assert.equal(core.marketForPoint(32.0853, 34.7818), 'IL');          // Tel Aviv
  assert.equal(core.marketForPoint(48.8566, 2.3522), '');             // Paris: neither built-in market
  const options = [0.25, 0.5, 1, 1.5, 2, 3, 5, 10, 15, 20];
  // The widest spacing whose 7×7 grid still fits inside the area.
  assert.equal(core.suggestSpacingKm(131.4, 7, options), 20);
  assert.equal(core.suggestSpacingKm(36.3, 7, options), 5);
  assert.equal(core.suggestSpacingKm(16, 7, options), 2);
  // A shop-sized area keeps the ordinary default, and so does a business with no known size.
  assert.equal(core.suggestSpacingKm(0.6, 7, options), null);
  assert.equal(core.suggestSpacingKm(null, 7, options), null);
});

test('a service area: its middle, its size, and when it is too wide to have a useful middle', () => {
  // A real answer for a business with no displayed address; Google Maps shows 32.0272424, 35.0015885 for it.
  const region = core.areaOfViewport({ low: { latitude: 31.2118, longitude: 34.73789 }, high: { latitude: 32.84268, longitude: 35.26529 } });
  assert.deepEqual([region.lat, region.lng], [32.02724, 35.00159]);
  assert.ok(region.spanKm > 175 && region.spanKm < 185, String(region.spanKm));
  assert.equal(core.usableArea(region), true);
  // The United States as a service area: no middle worth scanning around.
  const country = core.areaOfViewport({ low: { latitude: 15.776, longitude: -173.2992 }, high: { latitude: 72.7087, longitude: -66.3194 } });
  assert.ok(country.spanKm > 5000);
  assert.equal(core.usableArea(country), false);
  // A whole small country is too wide as well. A real answer: a business that serves all of
  // Israel. The middle of the rectangle (the point Google Maps shows for it) is in the
  // hills south of Hebron, nowhere near the business.
  const israel = core.areaOfViewport({ low: { latitude: 29.479700019648316, longitude: 34.267343649185555 },
    high: { latitude: 33.33280498995154, longitude: 35.89624396980589 } });
  assert.deepEqual([israel.lat, israel.lng], [31.406253, 35.081794]);
  assert.ok(israel.spanKm > 420 && israel.spanKm < 432, String(israel.spanKm));
  assert.equal(core.usableArea(israel), false);
  // A metropolitan area stays usable (Denver's, another real answer).
  assert.equal(core.usableArea({ lat: 39.888478, lng: -104.895262, spanKm: 127.6 }), true);
  assert.equal(core.usableArea({ lat: 40, lng: -100, spanKm: core.WIDE_AREA_KM }), true);
  assert.equal(core.usableArea({ lat: 40, lng: -100, spanKm: core.WIDE_AREA_KM + 1 }), false);
  // Across the 180° meridian the middle is on the far side, not at 0°.
  const pacific = core.areaOfViewport({ low: { latitude: -20, longitude: 170 }, high: { latitude: -10, longitude: -170 } });
  assert.equal(Math.abs(pacific.lng), 180);
  assert.equal(pacific.lat, -15);
  // Anything that is not a rectangle is no area.
  [null, {}, { low: { latitude: 1, longitude: 1 } }, { low: { latitude: 5, longitude: 1 }, high: { latitude: 4, longitude: 2 } },
    { low: { latitude: 'a', longitude: 1 }, high: { latitude: 2, longitude: 2 } },
    { low: { latitude: 1, longitude: 1 }, high: { latitude: 1, longitude: 1 } }].forEach((v) => assert.equal(core.areaOfViewport(v), null));
  assert.equal(core.usableArea(null), false);
  assert.deepEqual(core.cleanArea({ lat: 1, lng: 2, spanKm: 3, extra: 'x' }), { lat: 1, lng: 2, spanKm: 3 });
  assert.equal(core.cleanArea({ lat: 1, lng: 2 }), null);
  assert.equal(core.cleanArea({ lat: 100, lng: 2, spanKm: 3 }), null);
  // A backup keeps a business's area, and refuses one that is not an area.
  const biz = { id: 'b1', name: 'x', lat: null, lng: null };
  assert.equal(core.validBusiness(Object.assign({ area: { lat: 1, lng: 2, spanKm: 3 } }, biz)), true);
  assert.equal(core.validBusiness(Object.assign({ area: 'everywhere' }, biz)), false);
  assert.deepEqual(core.cleanPlace({ id: 'p1', area: { lat: 1, lng: 2, spanKm: 3 } }).area, { lat: 1, lng: 2, spanKm: 3 });
  assert.equal(core.cleanPlace({ id: 'p1', area: '<b>' }).area, null);
});

test('daily quotas: which day it is at Google, when it starts over, what was refused', () => {
  // 11:22 in Israel on 2 December is 01:22 that day in Los Angeles.
  const now = new Date('2026-12-02T09:22:00Z');
  assert.equal(core.usageDay(now), '2026-12-02');
  assert.equal(core.nextQuotaReset(now).toISOString(), '2026-12-03T08:00:00.000Z');
  // One second before Pacific midnight still belongs to the day before.
  assert.equal(core.usageDay(new Date('2026-12-02T07:59:59Z')), '2026-12-01');
  assert.equal(core.nextQuotaReset(new Date('2026-12-02T07:59:59Z')).toISOString(), '2026-12-02T08:00:00.000Z');
  // In summer Los Angeles is seven hours behind UTC.
  assert.equal(core.nextQuotaReset(new Date('2026-07-01T12:00:00Z')).toISOString(), '2026-07-02T07:00:00.000Z');

  const perDay = "Quota exceeded for quota metric 'SearchTextRequest' and limit 'SearchTextRequest per day' of service 'places.googleapis.com' for consumer 'project_number:123'.";
  assert.equal(core.quotaScope(perDay), 'day');
  assert.equal(core.quotaScope(perDay.replace('per day', 'per minute per user')), 'minute');
  assert.equal(core.quotaScope("Quota exceeded for quota metric 'SearchTextRequest'."), '');
  assert.equal(core.quotaScope(undefined), '');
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

test('the published version is read out of the version file as text', () => {
  assert.equal(core.parseVersion("(function () { var BRT = window.BRT = window.BRT || {}; BRT.VERSION = '8d7b2145b9'; })();"), '8d7b2145b9');
  assert.equal(core.parseVersion("/* a comment */\nBRT.VERSION='2026.12.09-b';\n"), '2026.12.09-b');
  // anything else is no version: an error page, an empty answer, markup
  ['', null, undefined, '<!doctype html><title>404</title>', "BRT.VERSION = '';", "BRT.VERSION = '<script>';",
    "BRT.VERSION = '" + 'x'.repeat(41) + "';", 'BRT.VERSION = 5;'].forEach((v) => assert.equal(core.parseVersion(v), ''));
});

test('coordinates pasted the way Google Maps shows them (degrees, minutes, seconds)', () => {
  // what Maps shows for 31.7011549, 34.971243; a place search would answer with the nearest address instead
  assert.deepEqual(core.extractLatLng('31°42\'04.2"N 34°58\'16.5"E'), { lat: 31.7011667, lng: 34.97125 });
  assert.deepEqual(core.extractLatLng('31°42′04.2″N 34°58′16.5″E'), { lat: 31.7011667, lng: 34.97125 });      // typographic marks
  assert.deepEqual(core.extractLatLng(' 31° 42\' 4.2" N , 34° 58\' 16.5" E '), { lat: 31.7011667, lng: 34.97125 });
  assert.deepEqual(core.extractLatLng('39°55\'37.2"N 105°08\'38.4"W'), { lat: 39.927, lng: -105.144 });      // west is negative
  assert.deepEqual(core.extractLatLng('33°52\'07.7"S 151°12\'33.5"E'), { lat: -33.8688056, lng: 151.2093056 });
  assert.deepEqual(core.extractLatLng('34°58\'16.5"E 31°42\'04.2"N'), { lat: 31.7011667, lng: 34.97125 });   // either order
  assert.deepEqual(core.extractLatLng('N 31°42\'04.2" E 34°58\'16.5"'), { lat: 31.7011667, lng: 34.97125 }); // letter in front
  assert.deepEqual(core.extractLatLng('31°42.07\'N 34°58.275\'E'), { lat: 31.7011667, lng: 34.97125 });      // decimal minutes
  assert.deepEqual(core.extractLatLng('31.7011°N 34.9712°E'), { lat: 31.7011, lng: 34.9712 });
  // not two coordinates and nothing else: left for the place search
  ['31°42\'04.2"N', '31°42\'04.2"N 34°58\'16.5"N', '31°42\'04.2" 34°58\'16.5"', '31°61\'04.2"N 34°58\'16.5"E',
    '91°00\'00"N 34°58\'16.5"E', 'רחוב 31°42\'04.2"N 34°58\'16.5"E', '25° בצל', '31°42\'04.2"N 34°58\'16.5"E ועוד'].forEach((v) =>
    assert.equal(core.extractLatLng(v), null, v));
  // plain decimals still work as before
  assert.deepEqual(core.extractLatLng('31.7011549, 34.971243'), { lat: 31.7011549, lng: 34.971243 });
});

test('two scans are comparable only when they cover the same ground the same way', () => {
  const a = { center: { lat: 31.701268, lng: 34.971255 }, gridSize: 15, spacingKm: 1.5, radiusM: 1500, depth: 20 };
  assert.equal(core.sameGrid(a, { ...a }), true);
  assert.equal(core.sameGrid(a, { ...a, center: { lat: 31.70127, lng: 34.97125 } }), true);    // the same spot, rounded
  assert.equal(core.sameGrid(a, { ...a, depth: undefined }), true);                             // older scans: depth 20
  assert.equal(core.sameGrid(a, { ...a, center: { lat: 32.0853, lng: 34.7818 } }), false);      // another town
  assert.equal(core.sameGrid(a, { ...a, center: { lat: 31.7023, lng: 34.971255 } }), false);    // 115 m away
  assert.equal(core.sameGrid(a, { ...a, gridSize: 7 }), false);
  assert.equal(core.sameGrid(a, { ...a, spacingKm: 1 }), false);
  assert.equal(core.sameGrid(a, { ...a, radiusM: 5000 }), false);
  assert.equal(core.sameGrid(a, { ...a, depth: 60 }), false);
  assert.equal(core.sameGrid(a, null), false);
  assert.equal(core.sameGrid({ gridSize: 7 }, a), false);
});
