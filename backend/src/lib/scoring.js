// Coverage rating: each cell reaching the point counts with weight = proximity * confidence * freshness,
// summed per technology. One cell alone is at most "poor" (limited capacity, no redundancy).
// Rationale: README 5.1.

export const RADIOS = ['GSM', 'UMTS', 'LTE'];

// largest `range` in the data is ~98 km, so a cell further away can never reach the point
export const MAX_SEARCH_M = 100_000;

// range 0 = unknown; such a cell still covers its immediate surroundings
export const RANGE_FLOOR_M = 100;

// 1 sample -> 0.18, 10 samples -> 0.61, 50+ samples -> 1
export const CONFIDENCE_SAMPLE_NORM = 50;

// old cell IDs are often re-planned or switched off: full weight for 1 year, then linearly down to 0.5
export const FRESH_YEARS = 1;
export const STALE_SPAN_YEARS = 3;
export const STALE_WEIGHT = 0.5;

export const VERY_GOOD_MIN = 4;
export const GOOD_MIN = 2;

export function effectiveRange(range) {
  return Math.max(Number(range) || 0, RANGE_FLOOR_M);
}

export function proximity(distance, range) {
  const r = distance / effectiveRange(range);
  return r >= 1 ? 0 : 1 - r * r;
}

export function confidenceFromSamples(samples) {
  const s = Math.max(0, Number(samples) || 0);
  return Math.min(1, Math.log10(s + 1) / Math.log10(CONFIDENCE_SAMPLE_NORM));
}

export function freshnessFromUpdated(updated, now = Date.now()) {
  const ts = Number(updated) || 0;
  if (ts <= 0) return STALE_WEIGHT;
  const ageYears = Math.max(0, (now / 1000 - ts) / (365.25 * 24 * 3600));
  if (ageYears <= FRESH_YEARS) return 1;
  return STALE_WEIGHT + (1 - STALE_WEIGHT) * (1 - Math.min(1, (ageYears - FRESH_YEARS) / STALE_SPAN_YEARS));
}

export function cellWeight(cell, now = Date.now()) {
  return proximity(cell.distance, cell.range)
    * confidenceFromSamples(cell.samples)
    * freshnessFromUpdated(cell.updated, now);
}

export function quality(effectiveCells, cellsInRange) {
  if (cellsInRange === 0) return 'none';
  if (effectiveCells >= VERY_GOOD_MIN) return 'very good';
  if (effectiveCells >= GOOD_MIN) return 'good';
  return 'poor';
}

export function rateCoverage(cells, now = Date.now()) {
  const sums = Object.fromEntries(RADIOS.map((r) => [r, { cells: 0, effective: 0 }]));
  for (const cell of cells) {
    const s = sums[cell.radio];
    if (!s || cell.distance >= effectiveRange(cell.range)) continue;
    s.cells += 1;
    s.effective += cellWeight(cell, now);
  }
  return Object.fromEntries(RADIOS.map((r) => [r, {
    quality: quality(sums[r].effective, sums[r].cells),
    cells: sums[r].cells,
    effective_cells: Math.round(sums[r].effective * 100) / 100,
  }]));
}
