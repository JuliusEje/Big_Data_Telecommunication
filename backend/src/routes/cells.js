import { Router } from 'express';
import CellTower from '../models/CellTower.js';
import { retryOnSwap } from '../lib/swapRetry.js';

const router = Router();

// Only ever build queries from validated numbers (no raw req.query objects -> no NoSQL injection).
const int = (v) => (v !== undefined && /^-?\d+$/.test(String(v)) ? Number(v) : undefined);
const num = (v) => (v !== undefined && v !== '' && Number.isFinite(Number(v)) ? Number(v) : undefined);

// GET /api/cells?mcc=262&net=2&page=1&limit=50
router.get('/', async (req, res, next) => {
  try {
    const filter = {};
    const mcc = int(req.query.mcc);
    const net = int(req.query.net);
    if (mcc !== undefined) filter.mcc = mcc;
    if (net !== undefined) filter.net = net;

    const limit = Math.min(Math.max(int(req.query.limit) ?? 50, 1), 500);
    const page = Math.max(int(req.query.page) ?? 1, 1);

    const [items, total] = await retryOnSwap(() => Promise.all([
      CellTower.find(filter).sort({ _id: 1 }).skip((page - 1) * limit).limit(limit).lean(),
      CellTower.countDocuments(filter),
    ]));
    res.json({ page, limit, total, items });
  } catch (err) {
    next(err);
  }
});

// GET /api/cells/bbox?minLon=&minLat=&maxLon=&maxLat=&limit=
router.get('/bbox', async (req, res, next) => {
  try {
    const [minLon, minLat, maxLon, maxLat] = ['minLon', 'minLat', 'maxLon', 'maxLat'].map((k) => num(req.query[k]));
    if ([minLon, minLat, maxLon, maxLat].some((v) => v === undefined)) {
      return res.status(400).json({ error: 'minLon, minLat, maxLon, maxLat are required numbers' });
    }
    const limit = Math.min(Math.max(int(req.query.limit) ?? 200, 1), 1000);
    const items = await retryOnSwap(() => CellTower.find({
      location: { $geoWithin: { $box: [[minLon, minLat], [maxLon, maxLat]] } },
    }).limit(limit).lean());
    res.json({ count: items.length, items });
  } catch (err) {
    next(err);
  }
});

// GET /api/cells/stats  -> cell count per mcc
router.get('/stats', async (_req, res, next) => {
  try {
    const stats = await retryOnSwap(() => CellTower.aggregate([
      { $group: { _id: '$mcc', cells: { $sum: 1 } } },
      { $sort: { cells: -1 } },
      { $limit: 50 },
    ]));
    res.json(stats.map((s) => ({ mcc: s._id, cells: s.cells })));
  } catch (err) {
    next(err);
  }
});

export default router;
