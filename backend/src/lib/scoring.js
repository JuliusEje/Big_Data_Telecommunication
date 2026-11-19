// Coverage rating per radio technology (GSM / UMTS / LTE) from OpenCellID cell records.
//
// Idea: the more usable cells reach a point, the better the coverage - one cell alone has limited
// capacity (crowds, e.g. a concert) and no redundancy. Not every cell is equally useful, though, so
// each cell that reaches the point is counted with a weight between 0 and 1:
//
//   weight = proximity * confidence * freshness
//
// The weights are summed per technology ("effective cells") and mapped to a quality label.
// OpenCellID positions and ranges are estimates from crowd-sourced measurements, so the result is
// an estimate, not a guaranteed network quality. All tunable values live in the constants below.

/** Radio technologies rated by the coverage API (as required by the exam task). */
export const RADIOS = ['GSM', 'UMTS', 'LTE'];

/** Search radius (m) around the point. 100 km because the largest `range` in the data is ~98 km;
 * a cell further away can never reach the point. */
export const MAX_SEARCH_M = 100_000;

/** Minimum range (m): cells with range 0 (unknown) still cover their immediate surroundings. */
export const RANGE_FLOOR_M = 100;

/** Confidence: log10(samples + 1) / log10(CONFIDENCE_SAMPLE_NORM), capped at 1.
 * 1 sample -> 0.18, 10 samples -> 0.61, 50+ samples -> 1. */
export const CONFIDENCE_SAMPLE_NORM = 50;

/** Freshness by age of `updated`: 1.0 up to FRESH_YEARS, then linearly down to STALE_WEIGHT
 * after another STALE_SPAN_YEARS (old cell IDs are often re-planned or switched off). */
export const FRESH_YEARS = 1;
export const STALE_SPAN_YEARS = 3;
export const STALE_WEIGHT = 0.5;

/** Quality thresholds on the number of effective cells. */
export const VERY_GOOD_MIN = 4;
export const GOOD_MIN = 2;

/** Effective range of a cell in metres. */
export function effectiveRange(range) {
  return Math.max(Number(range) || 0, RANGE_FLOOR_M);
}

/** Proximity from r = distance / range: 1 at the mast, 0.75 at half the range, 0 at the edge. */
export function proximity(distance, range) {
  const r = distance / effectiveRange(range);
  return r >= 1 ? 0 : 1 - r * r;
}

/** Confidence in the record, from the number of measurements behind it. */
export function confidenceFromSamples(samples) {
  const s = Math.max(0, Number(samples) || 0);
  return Math.min(1, Math.log10(s + 1) / Math.log10(CONFIDENCE_SAMPLE_NORM));
}

/** Freshness for a Unix timestamp in seconds. `now` (ms) is injectable for tests. */
export function freshnessFromUpdated(updated, now = Date.now()) {
  const ts = Number(updated) || 0;
  if (ts <= 0) return STALE_WEIGHT; // unknown age -> treat as stale
  const ageYears = Math.max(0, (now / 1000 - ts) / (365.25 * 24 * 3600));
  if (ageYears <= FRESH_YEARS) return 1;
  return STALE_WEIGHT + (1 - STALE_WEIGHT) * (1 - Math.min(1, (ageYears - FRESH_YEARS) / STALE_SPAN_YEARS));
}

/** Weight (0..1) of one cell for the point. Expects { range, samples, updated, distance }. */
export function cellWeight(cell, now = Date.now()) {
  return proximity(cell.distance, cell.range)
    * confidenceFromSamples(cell.samples)
    * freshnessFromUpdated(cell.updated, now);
}

/** Map the coverage of one technology to its label. */
export function quality(effectiveCells, cellsInRange) {
  if (cellsInRange === 0) return 'none';
  if (effectiveCells >= VERY_GOOD_MIN) return 'very good';
  if (effectiveCells >= GOOD_MIN) return 'good';
  return 'poor';
}

/**
 * Rate GSM / UMTS / LTE for one point.
 * `cells`: candidate cells with { radio, range, samples, updated, distance (m) }.
 * Returns { GSM: { quality, cells, effective_cells }, UMTS: {...}, LTE: {...} }.
 */
export function rateCoverage(cells, now = Date.now()) {
  const sums = Object.fromEntries(RADIOS.map((r) => [r, { cells: 0, effective: 0 }]));
  for (const cell of cells) {
    const s = sums[cell.radio];
    if (!s || cell.distance >= effectiveRange(cell.range)) continue; // other radio or out of range
    s.cells += 1;
    s.effective += cellWeight(cell, now);
  }
  return Object.fromEntries(RADIOS.map((r) => [r, {
    quality: quality(sums[r].effective, sums[r].cells),
    cells: sums[r].cells,
    effective_cells: Math.round(sums[r].effective * 100) / 100,
  }]));
}
