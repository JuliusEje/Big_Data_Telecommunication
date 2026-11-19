import { Router } from 'express';
import CellTower from '../models/CellTower.js';
import {
  MAX_SEARCH_M, RADIOS, scoreCandidates, RATIO_CUTOFF, RANGE_FLOOR_M,
} from '../lib/scoring.js';

const router = Router();

// Quality = how many towers of that radio type cover the point (distance <= tower range).
// Tweak the thresholds here.
export function quality(towers) {
  if (towers >= 4) return 'very good';
  if (towers >= 2) return 'good';
  if (towers === 1) return 'poor';
  return 'none';
}

// GET /api/coverage?lat=52.2544&lon=13.4369[&mcc=262&net=2]
router.get('/', async (req, res, next) => {
  try {
    const lat = Number(req.query.lat);
    const lon = Number(req.query.lon);
    if (!req.query.lat || !req.query.lon || !Number.isFinite(lat) || !Number.isFinite(lon)
        || lat < -90 || lat > 90 || lon < -180 || lon > 180) {
      return res.status(400).json({ error: 'lat (-90..90) and lon (-180..180) are required numbers' });
    }
    // Optional operator filter (validated ints only -> no NoSQL injection).
    const operator = {};
    for (const key of ['mcc', 'net']) {
      const v = req.query[key];
      if (v !== undefined && /^\d+$/.test(String(v))) operator[key] = Number(v);
    }

    // One pass over the geo index: candidates within MAX_SEARCH_M, distance computed
    // by $geoNear. Only cells that could possibly cover the point survive the ratio
    // cutoff (d <= RATIO_CUTOFF * max(range, RANGE_FLOOR_M)), everything the JS
    // scorer needs travels through the pipeline in one round trip.
    const docs = await CellTower.aggregate([
      {
        $geoNear: {
          near: { type: 'Point', coordinates: [lon, lat] },
          distanceField: 'distance',
          maxDistance: MAX_SEARCH_M,
          spherical: true,
          key: 'location',
        },
      },
      { $match: { ...operator, radio: { $in: RADIOS } } },
      {
        $match: {
          $expr: {
            $lte: ['$distance', { $multiply: [RATIO_CUTOFF, { $max: [{ $toLong: '$range' }, RANGE_FLOOR_M] }] }],
          },
        },
      },
      {
        $project: {
          _id: 0, radio: 1, mcc: 1, net: 1, area: 1, cell: 1,
          range: 1, samples: 1, updated: 1, distance: 1,
        },
      },
    ]);

    // Legacy per-radio tower counts (still used by the existing UI breakdown).
    const covering = docs.filter((d) => d.distance <= Math.max(d.range, RANGE_FLOOR_M));
    const counts = Object.fromEntries(RADIOS.map((r) => [r, 0]));
    for (const d of covering) counts[d.radio] += 1;

    const candidates = docs.map((d) => ({ ...d, range: Number(d.range) }));

    res.json({
      lat,
      lon,
      ...scoreCandidates(candidates),
      result: Object.fromEntries(RADIOS.map((r) => [r, { towers: counts[r], quality: quality(counts[r]) }])),
    });
  } catch (err) {
    next(err);
  }
});

export default router;
