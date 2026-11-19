import { useMemo, useState } from 'react';
import LocationMap from './LocationMap.jsx';

const RADIOS = ['GSM', 'UMTS', 'LTE'];
const QUALITY_STYLE = {
  'very good': 'text-lime-500',
  good: 'text-amber-400',
  poor: 'text-red-500',
  none: 'text-slate-400',
};

export default function App() {
  const [lat, setLat] = useState('52.254409790039');
  const [lon, setLon] = useState('13.436965942383');
  const [result, setResult] = useState(null);
  const [error, setError] = useState(null);
  const [loading, setLoading] = useState(false);
  // Map re-centers only on submit, so clicking/typing doesn't make it jump around.
  const [focus, setFocus] = useState(() => [Number(lat), Number(lon)]);

  // Marker follows the inputs as long as they parse to valid coordinates.
  const position = useMemo(() => {
    const la = Number(lat);
    const lo = Number(lon);
    if (lat === '' || lon === '' || !Number.isFinite(la) || !Number.isFinite(lo)
        || la < -90 || la > 90 || lo < -180 || lo > 180) return null;
    return [la, lo];
  }, [lat, lon]);

  function pick(la, lo) {
    setLat(la.toFixed(6));
    setLon(lo.toFixed(6));
  }

  async function check(e) {
    e.preventDefault();
    setLoading(true);
    setError(null);
    if (position) setFocus(position);
    try {
      const res = await fetch(`/api/coverage?lat=${encodeURIComponent(lat)}&lon=${encodeURIComponent(lon)}`);
      const body = await res.json();
      if (!res.ok) throw new Error(body.error || `HTTP ${res.status}`);
      setResult(body);
    } catch (err) {
      setResult(null);
      setError(err.message);
    } finally {
      setLoading(false);
    }
  }

  const input = 'w-full rounded border-2 border-black px-4 py-3 text-xl text-black';

  return (
    <main className="flex min-h-screen flex-col items-center justify-center gap-6 bg-slate-200 p-6">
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
            <dl className="mt-8 grid grid-cols-2 gap-y-8 text-2xl">
              {RADIOS.map((r) => (
                <div key={r} className="contents">
                  <dt className="text-pink-600">{r}:</dt>
                  <dd
                    className={`font-bold ${QUALITY_STYLE[result.result[r].quality]}`}
                    title={`${result.result[r].cells} cell(s) in range, ${result.result[r].effective_cells} effective`}
                  >
                    {result.result[r].quality}
                  </dd>
                </div>
              ))}
            </dl>
          )}
        </div>
      </form>

      <section className="w-full max-w-3xl rounded bg-white p-4">
        <LocationMap position={position} focus={focus} onPick={pick} />
        <p className="mt-2 text-sm text-slate-500">Click on the map to pick a location.</p>
      </section>
    </main>
  );
}
