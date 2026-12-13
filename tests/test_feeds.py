"""Unit tests for the pure parts of the feed reader: grid keys and the parsers for each public feed."""

import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "feeds"))

import fireline_feeds as f  # noqa: E402


def test_grid_cells_floor_negative_latitudes_downwards():
    assert f.cell(-33.86, 151.21) == (-339, 1512)
    assert f.weather_cell(-33.86, 151.21) == "-68_302"
    assert f.weather_cell_centre("-68_302") == (-33.75, 151.25)
    assert f.site_cell(-33.86, 151.21) == "-1693_7560"


def test_hotspot_row_keeps_region_and_drops_low_confidence():
    row = {"latitude": "-36.5", "longitude": "146.2", "acq_date": "2026-12-12", "acq_time": "345",
           "satellite": "N20", "confidence": "n", "frp": "12.5", "daynight": "D"}
    h = f.hotspot_from_row(row)
    assert h["detected_at"] == datetime(2026, 12, 12, 3, 45, tzinfo=timezone.utc)
    assert h["hotspot_id"] == "N20-202612120345--36.5000-146.2000"
    assert (h["cell_lat"], h["cell_lon"], h["weather_cell"]) == (-365, 1462, "-73_292")
    assert f.hotspot_from_row({**row, "confidence": "l"}) is None
    assert f.hotspot_from_row({**row, "latitude": "-20.0"}) is None  # Queensland, outside the region


def test_osm_asset_uses_way_centre_and_highest_voltage():
    way = {"type": "way", "id": 7, "center": {"lat": -37.8, "lon": 145.0},
           "tags": {"name": "Brunswick Terminal Station", "operator": "AusNet", "voltage": "220000;66000"}}
    a = f.asset_from_osm(way)
    assert a["asset_id"] == "osm-way-7" and a["voltage_kv"] == 220.0 and a["operator"] == "AusNet"
    assert f.parse_voltage_kv(None) is None


def test_rfs_incident_reads_point_and_description_fields():
    feature = {"type": "Feature", "properties": {
        "title": "ATHOL RD, BALALA NSW", "category": "Advice",
        "guid": "https://incidents.rfs.nsw.gov.au/api/v1/incidents/689839", "pubDate": "13/12/2026 4:25:00 AM",
        "description": "ALERT LEVEL: Advice <br />STATUS: Being controlled <br />TYPE: Grass Fire <br />SIZE: 12 ha"},
        "geometry": {"type": "GeometryCollection", "geometries": [{"type": "Point", "coordinates": [151.1, -30.6]}]}}
    [i] = f.rfs_incidents({"features": [feature]})
    assert i["incident_id"] == "rfs-689839" and i["fire_type"] == "Grass Fire" and i["size_ha"] == 12.0
    assert i["status"] == "Being controlled" and i["alert_level"] == "Advice"
    assert i["updated_at"] == datetime(2026, 12, 13, 4, 25, tzinfo=timezone.utc)
    assert (i["latitude"], i["longitude"]) == (-30.6, 151.1)


def test_vic_incident_keeps_fires_only_and_parses_seven_digit_fractions():
    fire = {"properties": {"category1": "Fire", "category2": "Bushfire", "id": 1, "sourceTitle": "Reedy Lake",
                           "created": "2026-12-12T09:31:00Z", "updated": "2026-12-13T05:11:04.9937603Z",
                           "size": "5.87", "status": "Contained"},
            "geometry": {"type": "Point", "coordinates": [144.4, -38.2]}}
    flood = {"properties": {"category1": "Flood"}, "geometry": {"type": "Point", "coordinates": [0, 0]}}
    [i] = f.vic_incidents({"features": [fire, flood]})
    assert i["reported_at"] == datetime(2026, 12, 12, 9, 31, tzinfo=timezone.utc)
    assert i["updated_at"].second == 4 and i["size_ha"] == 5.87
