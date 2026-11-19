import { Router } from 'express';
import CellTower from '../models/CellTower.js';
import { MAX_SEARCH_M, RADIOS, RANGE_FLOOR_M, rateCoverage } from '../lib/scoring.js';
import { retryOnSwap } from '../lib/swapRetry.js';

const router = Router();

// GET /api/coverage?lat=52.2544&lon=13.4369[&mcc=262&net=2]
// -> { lat, lon, result: { GSM: { quality, cells, effective_cells }, UMTS: {...}, LTE: {...} } }
// The rating rule is documented in ../lib/scoring.js.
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

    // One pass over the 2dsphere index: GSM/UMTS/LTE cells within MAX_SEARCH_M (filtered inside
    // $geoNear), then only the cells whose range actually reaches the point.
    const cells = await retryOnSwap(() => CellTower.aggregate([
      {
        $geoNear: {
          near: { type: 'Point', coordinates: [lon, lat] },
          distanceField: 'distance',
          maxDistance: MAX_SEARCH_M,
          spherical: true,
          key: 'location',
          query: { ...operator, radio: { $in: RADIOS } },
        },
      },
      { $match: { $expr: { $lt: ['$distance', { $max: [{ $toLong: '$range' }, RANGE_FLOOR_M] }] } } },
      { $project: { _id: 0, radio: 1, range: 1, samples: 1, updated: 1, distance: 1 } },
    ]));

    res.json({ lat, lon, result: rateCoverage(cells) });
  } catch (err) {
    next(err);
  }
});

export default router;
