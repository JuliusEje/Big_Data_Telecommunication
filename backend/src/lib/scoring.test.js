// Run with: node --test src/lib/scoring.test.js
// Mock OpenCellID records exercising every factor of the coverage rating.
import test from 'node:test';
import assert from 'node:assert/strict';
import {
  proximity, confidenceFromSamples, freshnessFromUpdated, cellWeight, quality, rateCoverage,
} from './scoring.js';

const NOW = new Date('2026-11-16T12:00:00Z').getTime();
const YEAR = 365.25 * 24 * 3600;
const fresh = Math.floor(NOW / 1000 - 30 * 24 * 3600); // 30 days old
// A "perfect" cell: at the mast, 50+ samples, fresh -> weight 1.
const strong = (radio, extra = {}) => ({ radio, range: 5000, samples: 100, updated: fresh, distance: 0, ...extra });

test('proximity: 1 at the mast, 0.75 at half range, 0 at and beyond the edge', () => {
  assert.equal(proximity(0, 5000), 1);
  assert.equal(proximity(2500, 5000), 0.75);
  assert.equal(proximity(5000, 5000), 0);
  assert.equal(proximity(9000, 5000), 0);
  assert.equal(proximity(50, 0), 0.75); // range 0 (unknown) -> 100 m floor
});

test('confidence: 1 sample low, 50+ samples full', () => {
  assert.ok(confidenceFromSamples(1) < 0.2);
  assert.equal(confidenceFromSamples(50), 1);
  assert.equal(confidenceFromSamples(5000), 1);
  assert.equal(confidenceFromSamples(0), 0);
});

test('freshness: 1 up to one year, 0.5 after four years and for unknown age', () => {
  const t = (years) => Math.floor(NOW / 1000 - YEAR * years);
  assert.equal(freshnessFromUpdated(t(0.5), NOW), 1);
  assert.equal(freshnessFromUpdated(t(2.5), NOW), 0.75);
  assert.equal(freshnessFromUpdated(t(4), NOW), 0.5);
  assert.equal(freshnessFromUpdated(0, NOW), 0.5);
});

test('cell weight multiplies the three factors', () => {
  assert.equal(cellWeight(strong('LTE'), NOW), 1);
  assert.equal(cellWeight(strong('LTE', { distance: 2500, updated: 0 }), NOW), 0.75 * 0.5);
});

test('quality labels: none / poor / good / very good', () => {
  assert.equal(quality(0, 0), 'none');
  assert.equal(quality(0.1, 1), 'poor');
  assert.equal(quality(1.99, 3), 'poor');
  assert.equal(quality(2, 2), 'good');
  assert.equal(quality(4, 4), 'very good');
});

test('one strong cell is poor, even directly at the mast (capacity / redundancy)', () => {
  assert.equal(rateCoverage([strong('LTE')], NOW).LTE.quality, 'poor');
});

test('more usable cells -> better rating', () => {
  const two = rateCoverage([strong('UMTS'), strong('UMTS')], NOW);
  const four = rateCoverage([1, 2, 3, 4].map(() => strong('GSM')), NOW);
  assert.equal(two.UMTS.quality, 'good');
  assert.equal(four.GSM.quality, 'very good');
});

test('weak cells count only partially: four edge cells are not "very good"', () => {
  const edge = [1, 2, 3, 4].map(() => strong('LTE', { distance: 4500 })); // 0.19 each
  const out = rateCoverage(edge, NOW).LTE;
  assert.equal(out.cells, 4);
  assert.equal(out.quality, 'poor');
});

test('technologies are rated independently; out-of-range and other radios are ignored', () => {
  const out = rateCoverage([
    strong('GSM'), strong('GSM'),
    strong('LTE', { distance: 6000 }), // beyond its 5 km range
    strong('NR'),                       // not rated
  ], NOW);
  assert.deepEqual(out.GSM, { quality: 'good', cells: 2, effective_cells: 2 });
  assert.deepEqual(out.LTE, { quality: 'none', cells: 0, effective_cells: 0 });
  assert.deepEqual(out.UMTS, { quality: 'none', cells: 0, effective_cells: 0 });
});
