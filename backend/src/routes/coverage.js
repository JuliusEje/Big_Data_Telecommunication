import { Router } from 'express';
import CellTower from '../models/CellTower.js';

const router = Router();

const RADIOS = ['GSM', 'UMTS', 'LTE'];
const MAX_SEARCH_M = 35000; // search radius; no tower in the data reaches further than this

// Quality = how many towers of that radio type cover the point (distance <= tower range).
// Tweak the thresholds here.
export function quality(towers) {
  if (towers >= 4) return 'very good';
  if (towers >= 2) return 'good';
  if (towers === 1) return 'poor';
  return 'none';
}

// GET /api/coverage?lat=52.2544&lon=13.4369
router.get('/', async (req, res, next) => {
  try {
    const lat = Number(req.query.lat);
    const lon = Number(req.query.lon);
    if (!req.query.lat || !req.query.lon || !Number.isFinite(lat) || !Number.isFinite(lon)
        || lat < -90 || lat > 90 || lon < -180 || lon > 180) {
      return res.status(400).json({ error: 'lat (-90..90) and lon (-180..180) are required numbers' });
    }

    const rows = await CellTower.aggregate([
      {
        $geoNear: {
          near: { type: 'Point', coordinates: [lon, lat] },
          distanceField: 'distance',
          maxDistance: MAX_SEARCH_M,
          spherical: true,
          key: 'location',
        },
      },
      { $match: { radio: { $in: RADIOS }, $expr: { $lte: ['$distance', '$range'] } } },
      { $group: { _id: '$radio', towers: { $sum: 1 } } },
    ]);

    const counts = Object.fromEntries(rows.map((r) => [r._id, r.towers]));
    const result = Object.fromEntries(
      RADIOS.map((r) => [r, { towers: counts[r] ?? 0, quality: quality(counts[r] ?? 0) }]),
    );
    res.json({ lat, lon, result });
  } catch (err) {
    next(err);
  }
});

export default router;
