import { useEffect } from 'react';
import { CircleMarker, MapContainer, TileLayer, useMap, useMapEvents } from 'react-leaflet';
import 'leaflet/dist/leaflet.css';

// Re-centers the map whenever the given position changes (e.g. after a coverage check).
function Recenter({ position }) {
  const map = useMap();
  useEffect(() => {
    if (position) map.setView(position, Math.max(map.getZoom(), 13));
  }, [map, position?.[0], position?.[1]]);
  return null;
}

function ClickToPick({ onPick }) {
  useMapEvents({ click: (e) => onPick(e.latlng.lat, e.latlng.lng) });
  return null;
}

// OpenStreetMap view of the queried location. `position` is [lat, lon] or null.
// CircleMarker avoids Leaflet's default PNG marker icons, which break under Vite bundling.
export default function LocationMap({ position, focus, onPick }) {
  return (
    <MapContainer
      center={position ?? [51.1657, 10.4515]}
      zoom={position ? 13 : 6}
      className="h-96 w-full rounded"
    >
      <TileLayer
        attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'
        url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
      />
      {position && (
        <CircleMarker center={position} radius={9} pathOptions={{ color: '#db2777', fillColor: '#db2777', fillOpacity: 0.7 }} />
      )}
      <Recenter position={focus} />
      <ClickToPick onPick={onPick} />
    </MapContainer>
  );
}
