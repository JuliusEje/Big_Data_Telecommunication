import { useState } from 'react';

const RADIOS = ['GSM', 'UMTS', 'LTE'];
const QUALITY_STYLE = {
  'very good': 'text-lime-500',
  good: 'text-amber-400',
  poor: 'text-red-500',
  none: 'text-slate-400',
};
const TIER_STYLE = {
  Excellent: 'text-lime-500',
  Good: 'text-amber-400',
  Fair: 'text-amber-400',
  Poor: 'text-red-500',
  'No Coverage': 'text-slate-400',
};

function formatDuration(ms) {
  return ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(2)} s`;
}

export default function App() {
  const [lat, setLat] = useState('52.254409790039');
  const [lon, setLon] = useState('13.436965942383');
  const [result, setResult] = useState(null);
  const [error, setError] = useState(null);
  const [loading, setLoading] = useState(false);
  const [elapsedMs, setElapsedMs] = useState(null);

  async function check(e) {
    e.preventDefault();
    setLoading(true);
    setError(null);
    setElapsedMs(null);
    const start = performance.now();
    try {
      const res = await fetch(`/api/coverage?lat=${encodeURIComponent(lat)}&lon=${encodeURIComponent(lon)}`);
      const body = await res.json();
      if (!res.ok) throw new Error(body.error || `HTTP ${res.status}`);
      setResult(body);
    } catch (err) {
      setResult(null);
      setError(err.message);
    } finally {
      setElapsedMs(performance.now() - start);
      setLoading(false);
    }
  }

  const input = 'w-full rounded border-2 border-black px-4 py-3 text-xl text-black';

  return (
    <main className="flex min-h-screen items-center justify-center bg-slate-200 p-6">
      <form onSubmit={check} className="grid w-full max-w-3xl grid-cols-1 gap-10 rounded bg-white p-10 md:grid-cols-2">
        <div className="flex flex-col gap-4">
          <label className="text-2xl font-bold text-black" htmlFor="lat">Latitude:</label>
          <input id="lat" className={input} inputMode="decimal" value={lat} onChange={(e) => setLat(e.target.value)} />

          <label className="mt-4 text-2xl font-bold text-black" htmlFor="lon">
            Longitude<span className="text-pink-600">:</span>
          </label>
          <input id="lon" className={input} inputMode="decimal" value={lon} onChange={(e) => setLon(e.target.value)} />

          <button
            type="submit"
            disabled={loading}
            className="mt-6 self-center rounded bg-green-600 px-8 py-4 text-lg font-bold text-white hover:bg-green-700 disabled:opacity-60"
          >
            {loading ? 'Checking…' : 'Check Cell Coverage!'}
          </button>
        </div>

        <div>
          <h2 className="text-2xl font-bold text-pink-600">Result:</h2>
          {error && <p className="mt-6 text-red-600">{error}</p>}
          {result && (
            <>
              <dl className="mt-8 grid grid-cols-2 gap-y-8 text-2xl">
                <dt className="text-pink-600">Score:</dt>
                <dd className={`font-bold ${TIER_STYLE[result.quality_tier] ?? ''}`}>
                  {result.overall_score}/100 · {result.quality_tier}
                </dd>
                <dt className="text-pink-600">Best cell:</dt>
                <dd className="text-black">
                  <span className="font-bold">{result.best_serving_cell?.radio ?? '–'}</span>
                  {result.best_serving_cell && (
                    <span className="block text-base text-slate-600">
                      {result.best_serving_cell.cellid} ·{' '}
                      {(result.best_serving_cell.distance_m / 1000).toFixed(1)} km ·{' '}
                      {result.best_serving_cell.samples} samples
                    </span>
                  )}
                </dd>
                {RADIOS.map((r) => (
                  <div key={r} className="contents">
                    <dt className="text-pink-600">{r}:</dt>
                    <dd
                      className={`font-bold ${QUALITY_STYLE[result.result[r].quality]}`}
                      title={`${result.result[r].towers} tower(s) in range`}
                    >
                      {result.result[r].quality}
                    </dd>
                  </div>
                ))}
              </dl>
              {result.caveats?.length > 0 && (
                <ul className="mt-8 list-disc pl-6 text-base text-amber-600">
                  {result.caveats.map((c) => <li key={c}>{c}</li>)}
                </ul>
              )}
            </>
          )}
          {elapsedMs !== null && (
            <p className="mt-8 text-lg text-slate-600">
              Total run time: <span className="font-bold text-black">{formatDuration(elapsedMs)}</span>
            </p>
          )}
        </div>
      </form>
    </main>
  );
}
