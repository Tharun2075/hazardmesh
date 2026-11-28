"""Road-desk export for a city works portal: confirmed hazard cells as Open311-style rows.

Field names follow Open311 GeoReport v2 service requests (open311.org): service_request_id, service_code,
service_name, description, lat, long, address, requested_datetime, updated_datetime, status. Extra columns:
vans (distinct vans that confirmed the cell) and data ("synthetic": every row comes from simulated vans).
Built only from the cells the gateway already holds (no extra Kafka reads). A cell is exported once it was
confirmed: status "open" while confirmed and not past its TTL, "closed" once the engine expired it or its
TTL passed. Suspect cells (fewer vans than required) are never exported.
"""
from __future__ import annotations

import csv
import io
from datetime import datetime, timezone

from .state import BRAKE

CSV_FIELDS = ("service_request_id", "service_code", "service_name", "description", "lat", "long", "address",
              "requested_datetime", "updated_datetime", "status", "vans", "data")
SERVICES = {"pothole": "Pothole", BRAKE: "Harsh braking hotspot"}


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _confirmed(cell: dict) -> bool:
    return cell["state"] == "confirmed" or (cell["state"] == "expired"
                                            and cell["vans_confirming"] >= cell["vans_required"])


def requests(cells: dict, confirmed_at: dict, now_ms: int) -> list[dict]:
    """cells: State.cells (key -> cell); confirmed_at: key -> ms the cell was first seen confirmed."""
    out = []
    for cid, c in cells.items():
        if not _confirmed(c):
            continue
        code = BRAKE if c.get("type") == BRAKE else "pothole"
        street = c["street_name"]
        closed = c["state"] == "expired" or now_ms > c["expires_at_ms"]
        where = f" on {street}" if street else ""
        out.append({
            "service_request_id": cid, "service_code": code, "service_name": SERVICES[code],
            "description": f"{SERVICES[code]}{where}, confirmed by {c['vans_confirming']} vans, severity {c['severity']}",
            "lat": round(float(c["lat"]), 6), "long": round(float(c["lon"]), 6), "address": street,
            "requested_datetime": iso(confirmed_at.get(cid, c["last_seen_ms"])),
            "updated_datetime": iso(c["last_seen_ms"]),
            "status": "closed" if closed else "open", "vans": c["vans_confirming"], "data": "synthetic"})
    out.sort(key=lambda r: (r["requested_datetime"], r["service_request_id"]))
    return out


def geojson(rows: list[dict]) -> dict:
    """RFC 7946 FeatureCollection, Point geometry [long, lat] (WGS 84), the row as properties."""
    return {"type": "FeatureCollection", "data": "synthetic",
            "features": [{"type": "Feature", "id": r["service_request_id"],
                          "geometry": {"type": "Point", "coordinates": [r["long"], r["lat"]]},
                          "properties": r} for r in rows]}


def _cell(v):
    # spreadsheet safety: a text cell starting with = + - @ is not read as a formula
    return "'" + v if isinstance(v, str) and v[:1] in ("=", "+", "-", "@") else v


def to_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\r\n")
    w.writerow(CSV_FIELDS)
    for r in rows:
        w.writerow([_cell(r[k]) for k in CSV_FIELDS])
    return buf.getvalue()
