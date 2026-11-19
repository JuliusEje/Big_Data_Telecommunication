// Run with: node --test src/lib/scoring.test.js
// Mock OpenCellID records exercising every factor of the scoring model.
import test from 'node:test';
import assert from 'node:assert/strict';
import {
  scoreCell, scoreCandidates, qualityTier, asuToDbm, dbmToScore,
  decayFromRatio, confidenceFromSamples, freshnessFromUpdated, haversineM,
} from './scoring.js';

const NOW = new Date('2026-11-16T12:00:00Z').getTime();
const freshTs = Math.floor(NOW / 1000 - 30 * 24 * 3600); // 30 days old

test('haversine sanity: Berlin <-> Hamburg ~ 255 km', () => {
  assert.ok(haversineM(52.52, 13.405, 53.55, 9.99) > 250_000 && haversineM(52.52, 13.405, 53.55, 9.99) < 260_000);
});

test('decay curve: high inside range, drops near edge, zero past cutoff', () => {
  assert.ok(decayFromRatio(0.1) > 0.95);
  assert.ok(decayFromRatio(0.5) > decayFromRatio(0.9));
  assert.ok(decayFromRatio(0.9) < 0.2);
  assert.ok(decayFromRatio(1.5) < 0.01); // smooth decay to ~0 at the cutoff
  assert.equal(decayFromRatio(1.6), 0);
});

test('confidence: 1 sample low, 50+ samples full', () => {
  assert.ok(confidenceFromSamples(1) < 0.3);
  assert.equal(confidenceFromSamples(50), 1);
  assert.equal(confidenceFromSamples(5000), 1);
});

test('freshness: fresh=1, decays to 0.5 after 4 years', () => {
  const year = 365.25 * 24 * 3600;
  assert.equal(freshnessFromUpdated(Math.floor(NOW / 1000) - year * 0.5, NOW), 1); // < 1 year old
  assert.equal(freshnessFromUpdated(Math.floor(NOW / 1000) - year * 1, NOW), 1);   // exactly 1 year
  assert.equal(freshnessFromUpdated(Math.floor(NOW / 1000) - year * 2.5, NOW), 0.75); // mid decay
  assert.equal(freshnessFromUpdated(Math.floor(NOW / 1000) - year * 4, NOW), 0.5);    // >= 4 years
  assert.equal(freshnessFromUpdated(0, NOW), 0.5); // unknown age
});

test('asu -> dbm conversions per 3GPP', () => {
  assert.equal(asuToDbm(25, 'GSM'), -63);
  assert.equal(asuToDbm(70, 'LTE'), -70);
  assert.equal(asuToDbm(1, 'LTE'), -139);
  assert.equal(asuToDbm(null, 'LTE'), null);
  assert.equal(dbmToScore(-80, 'LTE'), 1);
  assert.equal(dbmToScore(-120, 'LTE'), 0);
});

test('scoreCell: strong LTE close-in beats weak GSM edge case', () => {
  const lte = scoreCell({ radio: 'LTE', range: 5000, samples: 100, updated: freshTs, distance: 500 }, NOW);
  const gsm = scoreCell({ radio: 'GSM', range: 30_000, samples: 3, updated: 1, distance: 29_000 }, NOW);
  assert.ok(lte.score > gsm.score);
  assert.equal(lte.parts.signalScore, null); // no signal fields in aggregated data
});

test('scoreCell: signal fields (if present) dominate the blend', () => {
  const withSignal = scoreCell({ radio: 'LTE', range: 5000, samples: 100, updated: freshTs, distance: 4000, signal: -115 }, NOW);
  const without = scoreCell({ radio: 'LTE', range: 5000, samples: 100, updated: freshTs, distance: 4000 }, NOW);
  assert.ok(withSignal.score < without.score); // weak measured signal pulls the score down
  assert.equal(withSignal.parts.signalScore, dbmToScore(-115, 'LTE'));
  const good = scoreCell({ radio: 'LTE', range: 5000, samples: 100, updated: freshTs, distance: 4000, signal: -85 }, NOW);
  assert.ok(good.score > without.score); // strong measured signal lifts it
});

test('scoreCandidates: best serving cell wins, no naive summation of sectors', () => {
  // Three LTE sectors on the same site (same location): summing would give ~3x.
  const sectors = [1, 2, 3].map((cell) => ({
    radio: 'LTE', mcc: 262, net: 2, area: 435, cell, range: 5000, samples: 60,
    updated: freshTs, distance: 1000,
  }));
  const out = scoreCandidates(sectors, NOW);
  const single = scoreCell(sectors[0], NOW).score;
  assert.equal(out.best_serving_cell.score, Math.round(single * 1000) / 1000);
  assert.ok(out.overall_score <= 100);
  assert.equal(out.multi_cell_bonus, 0.05); // 3 overlapping LTE cells -> +5% capped at 10%
  assert.ok(out.caveats.includes('no direct signal measurement in data; estimate from tower metadata only'));
});

test('scoreCandidates: best cell wins regardless of sector order', () => {
  const cells = [
    { radio: 'LTE', mcc: 262, net: 2, area: 1, cell: 9, range: 5000, samples: 100, updated: freshTs, distance: 800 },
    { radio: 'GSM', mcc: 262, net: 2, area: 1, cell: 8, range: 30_000, samples: 5, updated: freshTs, distance: 1000 },
  ];
  const a = scoreCandidates(cells, NOW);
  const b = scoreCandidates([...cells].reverse(), NOW);
  assert.equal(a.best_serving_cell.cellid, b.best_serving_cell.cellid);
  assert.equal(a.best_serving_cell.radio, 'LTE');
});

test('scoreCandidates: caveats for low samples and stale records', () => {
  const out = scoreCandidates([
    { radio: 'GSM', mcc: 1, net: 1, area: 1, cell: 1, range: 5000, samples: 2, updated: 1_000_000_000, distance: 300 },
  ], NOW);
  assert.ok(out.caveats.some((c) => c.startsWith('best serving cell has only 2')));
  assert.ok(out.caveats.some((c) => c.includes('years ago')));
});

test('scoreCandidates: no candidates -> No Coverage', () => {
  const out = scoreCandidates([], NOW);
  assert.equal(out.overall_score, 0);
  assert.equal(out.quality_tier, 'No Coverage');
  assert.equal(out.best_serving_cell, null);
});

test('tier mapping', () => {
  assert.equal(qualityTier(0.75), 'Excellent');
  assert.equal(qualityTier(0.5), 'Good');
  assert.equal(qualityTier(0.3), 'Fair');
  assert.equal(qualityTier(0.05), 'Poor');
  assert.equal(qualityTier(0), 'No Coverage');
});
