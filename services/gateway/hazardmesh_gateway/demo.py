"""Demo "Inject pothole": three synthetic vans report a shock at one road point, a few seconds apart,
on <prefix>raw-telemetry (schemas/raw.json). The engine then shows the cell 1/3 -> 2/3 -> 3/3.
Synthetic data only; vehicle ids VAN-901..903 are reserved for the demo."""
from __future__ import annotations

import json
import random
import time
import uuid
from pathlib import Path

# Points on named roads inside the validation box (data/osm-segments-blr.csv, (c) OpenStreetMap contributors, ODbL).
ROAD_POINTS = [
    (12.960768, 77.640974, "HAL Old Airport Road"),
    (12.974024, 77.645958, "6th Main Road"),
    (12.969402, 77.635950, "Indiranagar Double Road"),
    (12.956637, 77.601603, "Berlie Street Cross"),
    (12.982681, 77.636299, "Swamy Vivekananda Road"),
    (12.981761, 77.628226, "Murphy Road"),
]
DEMO_VANS = ("VAN-901", "VAN-902", "VAN-903")


def pothole_records(now_ms: int, rng: random.Random | None = None, point=None) -> tuple[dict, list[dict]]:
    """Returns (where, [3 raw records]); each record's event_ts_ms is set when it is sent."""
    rng = rng or random.Random()
    lat, lon, street = point or rng.choice(ROAD_POINTS)
    heading = round(rng.uniform(0, 359), 1)
    recs = []
    for vid in DEMO_VANS:
        recs.append({
            "schema_version": 1, "event_id": f"demo-{uuid.uuid4().hex[:20]}", "vehicle_id": vid,
            "event_ts_ms": now_ms,
            "lat": round(lat + rng.uniform(-2e-5, 2e-5), 6), "lon": round(lon + rng.uniform(-2e-5, 2e-5), 6),
            "speed_kmh": round(rng.uniform(25, 35), 1), "heading_deg": heading, "brake": True,
            "z_shock_g": round(rng.uniform(2.4, 2.8), 2),   # severity 2 (engine edges 1.45 / 2.25 g after speed factor)
        })
    return {"lat": lat, "lon": lon, "street_name": street, "vehicles": list(DEMO_VANS)}, recs


class RateLimit:
    def __init__(self, every_s: float, clock=time.monotonic):
        self.every_s, self.clock, self.last = every_s, clock, None

    def allow(self) -> bool:
        now = self.clock()
        if self.last is not None and now - self.last < self.every_s:
            return False
        self.last = now
        return True


def raw_validator():
    """Validator for schemas/raw.json (a copy ships in the package; a test keeps the two equal)."""
    from jsonschema.validators import validator_for
    sch = json.loads((Path(__file__).with_name("raw.schema.json")).read_text())
    return validator_for(sch)(sch)
