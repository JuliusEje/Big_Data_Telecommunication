import express from 'express';
import cors from 'cors';
import mongoose from 'mongoose';
import cellsRouter from './routes/cells.js';
import coverageRouter from './routes/coverage.js';

const { PORT = 3000, MONGO_URI, MONGO_DB = 'telecom' } = process.env;

await mongoose.connect(MONGO_URI, { dbName: MONGO_DB });

const app = express();
app.use(cors());
app.use(express.json());

app.get('/api/health', async (_req, res) => {
  try {
    await mongoose.connection.db.command({ ping: 1 });
    res.json({ status: 'ok', mongo: 'up' });
  } catch (err) {
    res.status(503).json({ status: 'degraded', mongo: 'down', error: err.message });
  }
});

app.use('/api/cells', cellsRouter);
app.use('/api/coverage', coverageRouter);

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  console.error(err);
  res.status(500).json({ error: 'internal error' });
});

app.listen(PORT, () => console.log(`API listening on :${PORT}`));

const shutdown = async () => { await mongoose.disconnect(); process.exit(0); };
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
