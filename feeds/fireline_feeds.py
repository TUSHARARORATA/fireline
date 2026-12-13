#!/usr/bin/env python3
"""FireLine feeds: real public data -> Confluent topics (Avro, schemas owned by Flink).

    uv run --with 'confluent-kafka[avro,schemaregistry]' --with certifi python feeds/fireline_feeds.py assets
    ... fireline_feeds.py backfill     # 7 days of hourly weather + current incidents; caches 7 days of hotspots
    ... fireline_feeds.py replay       # send the cached hotspots one satellite hour at a time
    ... fireline_feeds.py live         # every 10 minutes: new hotspots and incident updates
                                       # (live weather: the managed HTTP Source connector, sql/06)

Sources (all public, no key needed):
- NASA FIRMS VIIRS NRT active fire CSVs (NOAA-20 and NOAA-21), Australia/NZ 7-day and global 24-hour files.
- OpenStreetMap power=substation via the Overpass API (operator, voltage).
- Open-Meteo hourly wind, gusts, temperature and humidity (past 7 days + current hour).
- NSW Rural Fire Service major incidents GeoJSON and VIC Emergency events GeoJSON.
"""

import argparse
import csv
import io
import json
import math
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CACHE = ROOT / "feeds" / "cache"
UA = {"User-Agent": "fireline-hackathon/1.0"}

# New South Wales, Victoria and the ACT.
SOUTH, WEST, NORTH, EAST = -39.5, 140.8, -28.0, 153.7

FIRMS = "https://firms.modaps.eosdis.nasa.gov/data/active_fire"
FIRMS_FILES = {
    "7d": [("noaa-20-viirs-c2", "J1_VIIRS_C2_Australia_NewZealand_7d.csv"),
           ("noaa-21-viirs-c2", "J2_VIIRS_C2_Australia_NewZealand_7d.csv")],
    "24h": [("noaa-20-viirs-c2", "J1_VIIRS_C2_Australia_NewZealand_24h.csv"),
            ("noaa-21-viirs-c2", "J2_VIIRS_C2_Australia_NewZealand_24h.csv")],
}
OVERPASS = "https://overpass-api.de/api/interpreter"
RFS = "https://www.rfs.nsw.gov.au/feeds/majorIncidents.json"
VIC = "https://emergency.vic.gov.au/public/events-geojson.json"
METEO = "https://api.open-meteo.com/v1/forecast"
METEO_FIELDS = "wind_speed_10m,wind_direction_10m,wind_gusts_10m,temperature_2m,relative_humidity_2m"


# ---------------------------------------------------------------- pure helpers (unit tested)

def cell(lat: float, lon: float) -> tuple[int, int]:
    """0.1 degree grid cell (about 11 km), the join key between hotspots and assets."""
    return math.floor(lat * 10), math.floor(lon * 10)


def site_cell(lat: float, lon: float) -> str:
    """0.02 degree cell (about 2 km): heat that returns to the same cell day after day is industrial."""
    return f"{math.floor(lat * 50)}_{math.floor(lon * 50)}"


def weather_cell(lat: float, lon: float) -> str:
    return f"{math.floor(lat * 2)}_{math.floor(lon * 2)}"


def weather_cell_centre(key: str) -> tuple[float, float]:
    a, b = (int(x) for x in key.split("_"))
    return a / 2 + 0.25, b / 2 + 0.25


def in_region(lat: float, lon: float) -> bool:
    return SOUTH <= lat <= NORTH and WEST <= lon <= EAST


def parse_voltage_kv(raw: str | None) -> float | None:
    """OSM voltage is in volts, sometimes several values: '132000;66000' -> 132.0."""
    if not raw:
        return None
    values = [float(v) for v in re.findall(r"\d+(?:\.\d+)?", raw)]
    return max(values) / 1000 if values else None


def hotspot_from_row(row: dict) -> dict | None:
    """One FIRMS CSV row -> a fire_hotspots record, or None if outside the region or low confidence."""
    lat, lon = float(row["latitude"]), float(row["longitude"])
    if not in_region(lat, lon) or row.get("confidence", "").lower() in ("l", "low"):
        return None
    detected = datetime.strptime(row["acq_date"] + row["acq_time"].zfill(4), "%Y-%m-%d%H%M").replace(tzinfo=timezone.utc)
    c_lat, c_lon = cell(lat, lon)
    sat = row.get("satellite", "")
    return {
        "hotspot_id": f"{sat}-{detected:%Y%m%d%H%M}-{lat:.4f}-{lon:.4f}",
        "latitude": lat,
        "longitude": lon,
        "frp_mw": float(row["frp"]) if row.get("frp") else None,
        "confidence": row.get("confidence"),
        "satellite": sat,
        "daynight": row.get("daynight"),
        "cell_lat": c_lat,
        "cell_lon": c_lon,
        "site_cell": site_cell(lat, lon),
        "weather_cell": weather_cell(lat, lon),
        "detected_at": detected,
    }


def asset_from_osm(element: dict) -> dict | None:
    tags = element.get("tags", {})
    lat = element.get("lat", element.get("center", {}).get("lat"))
    lon = element.get("lon", element.get("center", {}).get("lon"))
    if lat is None or lon is None or not in_region(lat, lon):
        return None
    c_lat, c_lon = cell(lat, lon)
    return {
        "asset_id": f"osm-{element['type']}-{element['id']}",
        "name": tags.get("name"),
        "operator": tags.get("operator"),
        "voltage_kv": parse_voltage_kv(tags.get("voltage")),
        "latitude": float(lat),
        "longitude": float(lon),
        "cell_lat": c_lat,
        "cell_lon": c_lon,
    }


def rfs_incidents(geojson: dict) -> list[dict]:
    """NSW RFS major incidents. pubDate is UTC ('13/12/2026 4:25:00 AM'); RFS gives no first-report time."""
    out = []
    for f in geojson.get("features", []):
        p, g = f.get("properties", {}), f.get("geometry") or {}
        geoms = g.get("geometries", []) if g.get("type") == "GeometryCollection" else [g]
        point = next((x["coordinates"] for x in geoms if x.get("type") == "Point"), None)
        if not point:
            continue
        desc = re.sub(r"<[^>]+>", "\n", p.get("description", ""))
        field = lambda name: (re.search(rf"{name}:\s*([^\n]+)", desc) or [None, None])[1]
        size = re.search(r"([\d.]+)\s*ha", field("SIZE") or "")
        updated = datetime.strptime(p["pubDate"], "%d/%m/%Y %I:%M:%S %p").replace(tzinfo=timezone.utc)
        out.append({
            "incident_id": "rfs-" + p.get("guid", "").rstrip("/").split("/")[-1],
            "agency": "NSW RFS",
            "title": p.get("title"),
            "fire_type": (field("TYPE") or "").strip() or None,
            "alert_level": p.get("category"),
            "status": (field("STATUS") or "").strip() or None,
            "size_ha": float(size.group(1)) if size else None,
            "latitude": float(point[1]),
            "longitude": float(point[0]),
            "reported_at": None,
            "updated_at": updated,
        })
    return out


def iso(value: str | None) -> datetime | None:
    """'2026-12-13T05:11:04.9937603Z' -> aware UTC datetime (VIC sends 7 fraction digits)."""
    if not value:
        return None
    value = re.sub(r"(\.\d{6})\d+", r"\1", value.replace("Z", "+00:00"))
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def vic_incidents(geojson: dict) -> list[dict]:
    """VIC Emergency fire events (category1 = Fire), with their first-report time `created`."""
    out = []
    for f in geojson.get("features", []):
        p, g = f.get("properties", {}), f.get("geometry") or {}
        if p.get("category1") != "Fire" or g.get("type") != "Point":
            continue
        try:
            size = float(p.get("size")) if p.get("size") not in (None, "") else None
        except ValueError:
            size = None
        out.append({
            "incident_id": f"vic-{p.get('id')}",
            "agency": "VIC Emergency",
            "title": p.get("sourceTitle") or p.get("location"),
            "fire_type": p.get("category2"),
            "alert_level": None,
            "status": p.get("status"),
            "size_ha": size,
            "latitude": float(g["coordinates"][1]),
            "longitude": float(g["coordinates"][0]),
            "reported_at": iso(p.get("created")),
            "updated_at": iso(p.get("updated") or p.get("created")),
        })
    return out


# ---------------------------------------------------------------- network

def fetch(url: str, data: bytes | None = None, timeout: int = 90) -> bytes:
    req = urllib.request.Request(url, data=data, headers=UA)
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except Exception as exc:  # retry politely
            if attempt == 2:
                raise
            print(f"  retry {url[:60]}... ({exc})")
            time.sleep(5 * (attempt + 1))
    raise RuntimeError("unreachable")


def firms_hotspots(kind: str) -> list[dict]:
    rows = []
    for folder, name in FIRMS_FILES[kind]:
        text = fetch(f"{FIRMS}/{folder}/csv/{name}").decode("utf-8")
        rows += [h for h in (hotspot_from_row(r) for r in csv.DictReader(io.StringIO(text))) if h]
    return sorted(rows, key=lambda h: h["detected_at"])


def weather_hours(cells: list[str], past_days: int) -> list[dict]:
    """Hourly weather per 0.5 degree cell, up to the current hour, oldest first."""
    now = datetime.now(timezone.utc)
    records = []
    for i in range(0, len(cells), 50):
        batch = cells[i:i + 50]
        centres = [weather_cell_centre(c) for c in batch]
        query = urllib.parse.urlencode({
            "latitude": ",".join(f"{a:.2f}" for a, _ in centres),
            "longitude": ",".join(f"{b:.2f}" for _, b in centres),
            "hourly": METEO_FIELDS, "past_days": past_days, "forecast_days": 1,
            "timezone": "GMT", "wind_speed_unit": "kmh",
        })
        data = json.loads(fetch(f"{METEO}?{query}"))
        for key, loc in zip(batch, data if isinstance(data, list) else [data]):
            h = loc["hourly"]
            for j, t in enumerate(h["time"]):
                at = datetime.fromisoformat(t).replace(tzinfo=timezone.utc)
                if at > now or h["wind_speed_10m"][j] is None:
                    continue
                records.append({
                    "weather_cell": key,
                    "wind_speed_kmh": h["wind_speed_10m"][j],
                    "wind_from_deg": h["wind_direction_10m"][j],
                    "wind_gust_kmh": h["wind_gusts_10m"][j],
                    "temperature_c": h["temperature_2m"][j],
                    "humidity_pct": h["relative_humidity_2m"][j],
                    "observed_at": at,
                })
        time.sleep(1)
    return sorted(records, key=lambda r: r["observed_at"])


def agency_incidents() -> list[dict]:
    out = []
    for url, parse in ((RFS, rfs_incidents), (VIC, vic_incidents)):
        try:
            out += parse(json.loads(fetch(url, timeout=45)))
        except Exception as exc:
            print(f"  could not read {url}: {exc}")
    return out


# ---------------------------------------------------------------- Kafka

def load_env() -> None:
    for line in (ROOT / ".env").read_text().splitlines():
        if "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


class Producer:
    """One Avro producer per topic, using the schema Flink registered when it created the table."""

    def __init__(self):
        from confluent_kafka import Producer as KafkaProducer
        from confluent_kafka.schema_registry import SchemaRegistryClient

        load_env()
        self.sr = SchemaRegistryClient({
            "url": os.environ["SCHEMA_REGISTRY_URL"],
            "basic.auth.user.info": f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:{os.environ['SCHEMA_REGISTRY_API_SECRET']}",
        })
        self.kafka = KafkaProducer({
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"].replace("SASL_SSL://", ""),
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"],
            "sasl.password": os.environ["KAFKA_API_SECRET"],
            "linger.ms": 50,
        })
        self.serializers = {}

    def _serializer(self, subject: str):
        from confluent_kafka.schema_registry.avro import AvroSerializer

        if subject not in self.serializers:
            try:
                schema = self.sr.get_latest_version(subject).schema.schema_str
                self.serializers[subject] = AvroSerializer(self.sr, schema, conf={"auto.register.schemas": False})
            except Exception:
                self.serializers[subject] = None
        return self.serializers[subject]

    def send(self, topic: str, records: list[dict], key_field: str | None = None) -> int:
        from confluent_kafka.serialization import MessageField, SerializationContext

        value_ser = self._serializer(f"{topic}-value")
        key_ser = self._serializer(f"{topic}-key") if key_field else None
        for r in records:
            value = value_ser(r, SerializationContext(topic, MessageField.VALUE))
            key = None
            if key_field:
                key = (key_ser({key_field: r[key_field]}, SerializationContext(topic, MessageField.KEY))
                       if key_ser else str(r[key_field]).encode())
            ts = r.get("detected_at") or r.get("observed_at") or r.get("updated_at")
            self.kafka.produce(topic, value=value, key=key,
                               timestamp=int(ts.timestamp() * 1000) if isinstance(ts, datetime) else 0)
            self.kafka.poll(0)
        self.kafka.flush(60)
        return len(records)


# ---------------------------------------------------------------- commands

def cmd_assets(producer: Producer) -> None:
    CACHE.mkdir(parents=True, exist_ok=True)
    cached = CACHE / "substations.json"
    if not cached.exists():
        query = (f'[out:json][timeout:170];(node["power"="substation"]({SOUTH},{WEST},{NORTH},{EAST});'
                 f'way["power"="substation"]({SOUTH},{WEST},{NORTH},{EAST}););out center tags;')
        cached.write_bytes(fetch(OVERPASS, urllib.parse.urlencode({"data": query}).encode(), timeout=200))
    assets = [a for a in (asset_from_osm(e) for e in json.loads(cached.read_text())["elements"]) if a]
    print(f"grid_assets: sent {producer.send('grid_assets', assets)} substations")


def cmd_backfill(producer: Producer) -> None:
    hotspots = firms_hotspots("7d")
    cells = sorted({h["weather_cell"] for h in hotspots})
    weather = weather_hours(cells, past_days=8)
    print(f"fire_weather: sent {producer.send('fire_weather', weather, key_field='weather_cell')} hourly rows for {len(cells)} cells")
    print(f"fire_hotspots: cached {len(hotspots)} hotspots "
          f"({hotspots[0]['detected_at']:%d %b %H:%M} to {hotspots[-1]['detected_at']:%d %b %H:%M} UTC); "
          "send them with `replay`")
    incidents = agency_incidents()
    print(f"agency_incidents: sent {producer.send('agency_incidents', incidents)} incidents")
    state = {"hotspots": [h["hotspot_id"] for h in hotspots], "cells": cells,
             "incidents": {i["incident_id"]: i["updated_at"].isoformat() for i in incidents},
             "weather_until": weather[-1]["observed_at"].isoformat() if weather else None}
    CACHE.mkdir(parents=True, exist_ok=True)
    (CACHE / "state.json").write_text(json.dumps(state))
    (CACHE / "hotspots_7d.json").write_text(json.dumps(hotspots, default=str))
    (CACHE / "incidents.json").write_text(json.dumps(incidents, default=str))


def cmd_replay(producer: Producer, pause: float) -> None:
    """Send the cached 7-day hotspots one satellite hour at a time, as they arrived from orbit.

    Sending a week at once lets Flink's time jump days in one step, and rows released key by key
    land out of order and get dropped by the 6-hour windows. Hour by hour matches live arrival."""
    hotspots = json.loads((CACHE / "hotspots_7d.json").read_text())
    by_hour: dict[str, list[dict]] = {}
    for h in hotspots:
        h["detected_at"] = datetime.fromisoformat(h["detected_at"])
        by_hour.setdefault(h["detected_at"].strftime("%Y-%m-%d %H"), []).append(h)
    for hour in sorted(by_hour):
        producer.send("fire_hotspots", by_hour[hour])
        print(f"{hour}:00 UTC  {len(by_hour[hour])} hotspots", flush=True)
        time.sleep(pause)


def cmd_live(producer: Producer, every: int, with_weather: bool) -> None:
    """Live weather normally comes from the managed HTTP Source connector (sql/06); --weather adds it here too."""
    state_file = CACHE / "state.json"
    state = json.loads(state_file.read_text())
    seen = set(state["hotspots"])
    while True:
        try:
            weather_until = datetime.fromisoformat(state["weather_until"]) if state.get("weather_until") else None
            fresh = [h for h in firms_hotspots("24h") if h["hotspot_id"] not in seen]
            cells = sorted(set(state["cells"]) | {h["weather_cell"] for h in fresh})
            weather = []
            if with_weather:
                weather = [w for w in weather_hours(cells, past_days=1) if not weather_until or w["observed_at"] > weather_until]
                producer.send("fire_weather", weather, key_field="weather_cell")
            producer.send("fire_hotspots", fresh)
            incidents = [i for i in agency_incidents() if state["incidents"].get(i["incident_id"]) != i["updated_at"].isoformat()]
            producer.send("agency_incidents", incidents)
            seen |= {h["hotspot_id"] for h in fresh}
            state.update(hotspots=sorted(seen), cells=cells,
                         weather_until=(weather[-1]["observed_at"].isoformat() if weather else state.get("weather_until")))
            state["incidents"].update({i["incident_id"]: i["updated_at"].isoformat() for i in incidents})
            state_file.write_text(json.dumps(state))
            print(f"{datetime.now(timezone.utc):%H:%M} UTC  +{len(fresh)} hotspots, +{len(weather)} weather rows, "
                  f"+{len(incidents)} incident updates", flush=True)
        except Exception as exc:
            print(f"live round failed, will retry: {exc}", flush=True)
        time.sleep(every)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["assets", "backfill", "replay", "live"])
    parser.add_argument("--every", type=int, default=600, help="seconds between live rounds")
    parser.add_argument("--pause", type=float, default=4.0, help="replay: seconds between satellite hours")
    parser.add_argument("--weather", action="store_true", help="live: also write hourly weather (normally the connector does)")
    args = parser.parse_args()
    producer = Producer()
    {"assets": lambda: cmd_assets(producer), "backfill": lambda: cmd_backfill(producer),
     "replay": lambda: cmd_replay(producer, args.pause),
     "live": lambda: cmd_live(producer, args.every, args.weather)}[args.command]()


if __name__ == "__main__":
    sys.exit(main())
