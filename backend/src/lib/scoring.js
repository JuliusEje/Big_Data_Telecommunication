// Estimated cellular connection quality model for OpenCellID data.
//
// Input records are the aggregated `cell_towers` documents (OpenCellID CSV export:
// radio, mcc, net, area, cell, lon, lat, range, samples, updated, ...). Coordinates
// are crowd-sourced observation centroids, not surveyed mast positions, so every
// record is scored with a statistical confidence and freshness weight instead of
// being treated as ground truth.
//
// All tunable knobs live in CONSTANTS below.

/** Maximum distance (m) considered around the target point. 100 km because the
 * largest `range` in the dataset is ~98 km (UMTS); anything outside this circle
 * can never cover the point. */
export const MAX_SEARCH_M = 100_000;

/** Radios exposed by the coverage API (legacy tower-count breakdown). */
export const RADIOS = ['GSM', 'UMTS', 'LTE'];

/** Radio technology baseline weights: real-world throughput/latency capability. */
export const RADIO_WEIGHTS = {
  NR: 1.0,
  LTE: 0.85,
  UMTS: 0.45,
  GSM: 0.2,
  CDMA: 0.2,
  NBIOT: 0.15,
};

/** Radio tiers eligible for the multi-cell bonus (carrier aggregation / fallback). */
export const AGGREGATION_RADIOS = ['NR', 'LTE'];

/** Floor for the coverage ratio denominator: tiny `range` values would otherwise
 * produce hyper-inflated scores (r = d/range with range < 100 m). */
export const RANGE_FLOOR_M = 100;

/** Hard cutoff on the coverage ratio: beyond this the cell contributes nothing. */
export const RATIO_CUTOFF = 1.5;

/** Distance decay: exp(-DECAY_STEEPNESS * r^2). ~1 inside r<0.3, drops hard near
 * r=1, nearly 0 at r=1.5. */
export const DECAY_STEEPNESS = 2.2;

/** Confidence: log10(samples+1)/log10(CONFIDENCE_SAMPLE_NORM), capped at 1.
 * 1 sample = low confidence; ~50+ samples = full confidence. */
export const CONFIDENCE_SAMPLE_NORM = 50;

/** Freshness decay, by record age in years (relative to `updated`):
 * age <= FRESH_YEARS -> 1.0, decaying linearly to STALE_WEIGHT at age
 * FRESH_YEARS + STALE_SPAN_YEARS (spectrum re-farming makes old cell IDs unreliable). */
export const FRESH_YEARS = 1;
export const STALE_SPAN_YEARS = 3;
export const STALE_WEIGHT = 0.5;

/** Blend factor for direct signal measurements (dBm/ASU), when present in the
 * data: score = SIGNAL_BLEND * signalScore + (1-SIGNAL_BLEND) * metadataScore.
 * The aggregated cell_towers export has no signal fields, so this path only
 * activates for richer sources. */
export const SIGNAL_BLEND = 0.6;

/** dBm normalization thresholds per radio family: [best, worst]. ASU is converted
 * to dBm per 3GPP rules before normalizing. */
export const DBM_RANGE = {
  NR: [-80, -120], // SS-RSRP
  LTE: [-80, -120], // RSRP
  UMTS: [-65, -105], // RSCP
  GSM: [-65, -105], // RSSI
  CDMA: [-65, -105],
  NBIOT: [-80, -120],
};

/** Timing advance bonus: per-TA multiplier step, capped at TA_BONUS_MAX.
 * 1 TA ≈ 550 m of propagation distance. */
export const TA_BONUS_PER_STEP = 0.02;
export const TA_BONUS_MAX = 0.1;

/** Multi-cell bonus: up to AGGREGATION_BONUS_MAX added on top of the best serving
 * cell when several distinct high-tier cells overlap the point, with diminishing
 * returns per additional cell. */
export const AGGREGATION_BONUS_MAX = 0.1;
export const AGGREGATION_BONUS_PER_CELL = 0.025;

/** Quality tiers (overall_score 0-100). */
export const QUALITY_TIERS = [
  { min: 70, tier: 'Excellent' },
  { min: 45, tier: 'Good' },
  { min: 20, tier: 'Fair' },
  { min: 1, tier: 'Poor' },
  { min: 0, tier: 'No Coverage' },
];

/** Caveat thresholds. */
export const LOW_SAMPLE_THRESHOLD = 5;
export const OLD_CELL_YEARS = 2;

/** Haversine distance in meters between two [lat, lon] points. */
export function haversineM(lat1, lon1, lat2, lon2) {
  const R = 6_371_000;
  const rad = Math.PI / 180;
  const dPhi = (lat2 - lat1) * rad;
  const dLambda = (lon2 - lon1) * rad;
  const a = Math.sin(dPhi / 2) ** 2
    + Math.cos(lat1 * rad) * Math.cos(lat2 * rad) * Math.sin(dLambda / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}

/** Distance decay from the coverage ratio r = d / max(range, RANGE_FLOOR_M). */
export function decayFromRatio(r) {
  if (r > RATIO_CUTOFF) return 0;
  return Math.exp(-DECAY_STEEPNESS * r * r);
}

/** Statistical confidence for a crowd-sourced record. */
export function confidenceFromSamples(samples) {
  const s = Math.max(0, Number(samples) || 0);
  return Math.min(1, Math.log10(s + 1) / Math.log10(CONFIDENCE_SAMPLE_NORM));
}

/** Freshness multiplier for a Unix timestamp (seconds). `now` injectable for tests. */
export function freshnessFromUpdated(updated, now = Date.now()) {
  const ts = Number(updated) || 0;
  if (ts <= 0) return STALE_WEIGHT; // unknown age -> treat as stale
  const ageYears = Math.max(0, (now / 1000 - ts) / (365.25 * 24 * 3600));
  if (ageYears <= FRESH_YEARS) return 1;
  return STALE_WEIGHT + (1 - STALE_WEIGHT) * (1 - Math.min(1, (ageYears - FRESH_YEARS) / STALE_SPAN_YEARS));
}

/** Convert ASU to dBm per 3GPP rules, or pass dBm through. Returns null if absent. */
export function asuToDbm(asu, radio) {
  if (asu === null || asu === undefined || asu === '') return null;
  const v = Number(asu);
  if (!Number.isFinite(v)) return null;
  switch (radio) {
    case 'GSM': return 2 * v - 113; // TS 45.008
    case 'UMTS': return v <= 95 ? v - 116 : null; // TS 25.133 (0..95)
    case 'LTE': return v <= 97 ? v - 140 : null; // TS 36.133 (0..97)
    case 'NR': return v <= 253 ? 3 * v - 157 : null; // TS 38.133 (0..253)
    default: return null; // CDMA/NBIOT: no common ASU rule, require raw dBm
  }
}

/** Normalize a dBm measurement to 0..1 using per-radio thresholds. */
export function dbmToScore(dbm, radio) {
  if (dbm === null || dbm === undefined || dbm === '') return null;
  const [best, worst] = DBM_RANGE[radio] ?? DBM_RANGE.GSM;
  if (!Number.isFinite(Number(dbm))) return null;
  return Math.min(1, Math.max(0, (Number(dbm) - worst) / (best - worst)));
}

/** Timing advance bonus multiplier (>= 0, <= TA_BONUS_MAX). Lower is better. */
export function taBonus(ta) {
  const t = Number(ta);
  if (!Number.isFinite(t) || t < 0) return 0;
  return Math.min(TA_BONUS_MAX, t * TA_BONUS_PER_STEP);
}

/**
 * Composite score for a single candidate cell.
 * Expects: { radio, range, samples, updated, distance, signal?, asu?, ta? }
 * Returns { score, parts } with all sub-scores for debugging/UI.
 */
export function scoreCell(cell, now = Date.now()) {
  const radio = RADIO_WEIGHTS[cell.radio] !== undefined ? cell.radio : 'GSM';
  const range = Math.max(Number(cell.range) || 0, RANGE_FLOOR_M);
  const r = cell.distance / range;

  const proximity = decayFromRatio(r);
  const radioWeight = RADIO_WEIGHTS[radio];
  const confidence = confidenceFromSamples(cell.samples);
  const freshness = freshnessFromUpdated(cell.updated, now);

  const signal = dbmToScore(cell.signal ?? asuToDbm(cell.asu, radio), radio);
  const metadata = proximity * radioWeight * confidence * freshness;
  const score = signal === null
    ? metadata
    : SIGNAL_BLEND * (signal * radioWeight) + (1 - SIGNAL_BLEND) * metadata + taBonus(cell.ta);

  return {
    score,
    parts: {
      ratio: r,
      proximity,
      radioWeight,
      confidence,
      freshness,
      signalScore: signal,
      taBonus: signal === null ? 0 : taBonus(cell.ta),
    },
  };
}

/** Map an overall score (0..1) to a quality tier. */
export function qualityTier(score) {
  const pct = score * 100;
  return QUALITY_TIERS.find((t) => pct >= t.min)?.tier ?? 'No Coverage';
}

/**
 * Score a set of candidate cells for one point, handling sectors/bands on the
 * same physical site: the best composite wins as the serving cell, and multiple
 * *distinct* overlapping NR/LTE cells add a diminishing-returns bonus.
 * `candidates` need the scoreCell() input shape. Returns the full API payload.
 */
export function scoreCandidates(candidates, now = Date.now()) {
  let best = null; // { cell, score, parts }
  let overlapCount = 0; // distinct high-tier cells actually covering the point

  for (const cell of candidates) {
    const { score, parts } = scoreCell(cell, now);
    // Distinct = different cell identity (mcc-net-area-cell) among NR/LTE cells
    // whose estimated footprint reaches the point (ratio <= 1).
    if (AGGREGATION_RADIOS.includes(cell.radio) && parts.ratio <= 1) {
      overlapCount += 1;
    }
    if (!best || score > best.score) best = { cell, score, parts };
  }

  if (!best) {
    return {
      overall_score: 0,
      quality_tier: 'No Coverage',
      best_serving_cell: null,
      caveats: ['no candidate cells within search radius'],
    };
  }

  const bonus = Math.min(
    AGGREGATION_BONUS_MAX,
    Math.max(0, overlapCount - 1) * AGGREGATION_BONUS_PER_CELL,
  );
  const overall = Math.min(1, best.score + bonus);

  const caveats = [];
  const b = best.cell;
  const samples = Math.max(0, Number(b.samples) || 0);
  if (samples < LOW_SAMPLE_THRESHOLD) {
    caveats.push(`best serving cell has only ${samples} sample(s) (< ${LOW_SAMPLE_THRESHOLD})`);
  }
  const updated = Number(b.updated) || 0;
  const ageYears = updated > 0 ? (now / 1000 - updated) / (365.25 * 24 * 3600) : Infinity;
  if (ageYears > OLD_CELL_YEARS) {
    caveats.push(`best serving cell last updated ${
      Number.isFinite(ageYears) ? `${ageYears.toFixed(1)} years` : 'never'
    } ago (> ${OLD_CELL_YEARS} years)`);
  }
  if (best.parts.signalScore === null) {
    caveats.push('no direct signal measurement in data; estimate from tower metadata only');
  }

  return {
    overall_score: Math.round(overall * 100),
    quality_tier: qualityTier(overall),
    best_serving_cell: {
      cellid: `${b.mcc ?? ''}-${b.net ?? ''}-${b.area ?? ''}-${b.cell ?? ''}`,
      radio: b.radio,
      distance_m: Math.round(b.distance),
      range_m: Math.round(Number(b.range) || 0),
      samples,
      score: Math.round(best.score * 1000) / 1000,
      sub_scores: Object.fromEntries(Object.entries(best.parts).map(([k, v]) => [
        k, typeof v === 'number' ? Math.round(v * 1000) / 1000 : v,
      ])),
    },
    multi_cell_bonus: Math.round(bonus * 1000) / 1000,
    caveats,
  };
}
