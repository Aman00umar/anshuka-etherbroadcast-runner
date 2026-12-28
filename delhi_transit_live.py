#!/usr/bin/env python3
"""Live Delhi DTC / DIMTS Bus Tracking via Transport Stack GTFS-RT + Compact Static GTFS Index.

Combines:
- Compact pre-indexed Delhi Static GTFS (`delhi_gtfs_index.json.gz`, ~277 KB)
- Real-time GTFS-RT `VehiclePositions.pb` from Delhi Transport Stack (`x-api-key` auth)

Provides:
1. Live approaching buses for a route (origin -> destination), including current bus stop,
   stops away, distance, speed, realistic ETA, boarding stop, and exact alighting stop.
2. Live approaching buses at the user's current standing stop(s) even without a destination.
3. Enrichment of Google Transit multi-leg bus routes with live approaching vehicles.
"""

from __future__ import annotations

import gzip
import json
import math
import os
import re
import struct
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

DEFAULT_GTFS_RT_URL = (
    "https://dts-backend.transportstack.in/api/dataset/otd/get-file"
    "?agency=delhi-buses&category=realtime_gtfs&filename=VehiclePositions.pb"
)
_INDEX_PATH = Path(__file__).resolve().parent / "delhi_gtfs_index.json.gz"
_CACHE_TTL_SEC = 12.0

_index_lock = threading.Lock()
_cached_index: Optional[Dict[str, Any]] = None

_rt_lock = threading.Lock()
_rt_cache: Dict[str, Any] = {"fetched_at": 0.0, "feed_ts": 0, "vehicles": []}


def _get_api_key() -> str:
    return (
        os.environ.get("DELHI_TRANSIT_API_KEY")
        or os.environ.get("DELHI_OTD_API_KEY")
        or ""
    ).strip()


def _get_rt_url() -> str:
    return (os.environ.get("DELHI_TRANSIT_GTFS_RT_URL") or DEFAULT_GTFS_RT_URL).strip()


def haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Computes great-circle distance in meters between two WGS84 points."""
    r = 6371000.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat / 2.0) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2.0) ** 2
    )
    return r * 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def _format_dist(meters: float) -> str:
    if meters < 1000.0:
        return f"{int(round(meters))} m"
    return f"{meters / 1000.0:.1f} km"


def _clean_bus_number(route_long: str, route_short: str = "") -> str:
    raw = (route_long or route_short or "").strip()
    cleaned = re.sub(r"(?:UP|DOWN)\d*$", "", raw, flags=re.IGNORECASE).strip()
    return cleaned or raw


def _load_gtfs_index() -> Optional[Dict[str, Any]]:
    global _cached_index
    if _cached_index is not None:
        return _cached_index
    with _index_lock:
        if _cached_index is not None:
            return _cached_index
        if not _INDEX_PATH.exists():
            return None
        try:
            with gzip.open(_INDEX_PATH, "rb") as gz:
                data = json.loads(gz.read().decode("utf-8"))
            if isinstance(data, dict) and "routes" in data and "stops" in data and "route_stops" in data:
                # Build fast reverse index: clean bus number -> list of route_ids
                by_bus_num: Dict[str, List[str]] = {}
                for rid, rinfo in data["routes"].items():
                    if not isinstance(rinfo, dict):
                        continue
                    num = _clean_bus_number(str(rinfo.get("l") or ""), str(rinfo.get("s") or "")).upper()
                    if num:
                        by_bus_num.setdefault(num, []).append(rid)
                data["by_bus_num"] = by_bus_num
                _cached_index = data
                return _cached_index
        except Exception as err:
            print(f"[DelhiTransit] Failed loading GTFS index: {err}")
    return None


def _read_varint(buf: bytes, pos: int) -> Tuple[int, int]:
    res = 0
    shift = 0
    n = len(buf)
    while pos < n:
        b = buf[pos]
        pos += 1
        res |= (b & 0x7F) << shift
        if not (b & 0x80):
            return res, pos
        shift += 7
    raise ValueError("Truncated varint in GTFS-RT payload")


def _parse_pb_fields(buf: bytes) -> Dict[int, List[Any]]:
    pos = 0
    n = len(buf)
    fields: Dict[int, List[Any]] = {}
    while pos < n:
        tag, pos = _read_varint(buf, pos)
        fn = tag >> 3
        wt = tag & 7
        if wt == 0:
            val, pos = _read_varint(buf, pos)
        elif wt == 1:
            val = buf[pos : pos + 8]
            pos += 8
        elif wt == 2:
            ln, pos = _read_varint(buf, pos)
            val = buf[pos : pos + ln]
            pos += ln
        elif wt == 5:
            val = buf[pos : pos + 4]
            pos += 4
        else:
            raise ValueError(f"Unsupported protobuf wire type {wt}")
        fields.setdefault(fn, []).append(val)
    return fields


def parse_gtfs_rt_vehicle_positions(pb_bytes: bytes) -> Dict[str, Any]:
    """Zero-dependency parser for GTFS-RT FeedMessage VehiclePositions."""
    root = _parse_pb_fields(pb_bytes)
    header = _parse_pb_fields(root[1][0]) if 1 in root and root[1] else {}
    feed_ts = int(header[3][0]) if 3 in header and header[3] else int(time.time())
    vehicles: List[Dict[str, Any]] = []

    for ent_bytes in root.get(2, []):
        try:
            ent = _parse_pb_fields(ent_bytes)
            if 4 not in ent or not ent[4]:
                continue
            vp = _parse_pb_fields(ent[4][0])
            trip = _parse_pb_fields(vp[1][0]) if 1 in vp and vp[1] else {}
            pos = _parse_pb_fields(vp[2][0]) if 2 in vp and vp[2] else {}
            veh = _parse_pb_fields(vp[8][0]) if 8 in vp and vp[8] else {}
            if 1 not in pos or 2 not in pos:
                continue
            lat = struct.unpack("<f", pos[1][0])[0]
            lng = struct.unpack("<f", pos[2][0])[0]
            spd = struct.unpack("<f", pos[5][0])[0] if 5 in pos and pos[5] else 0.0
            route_id = trip.get(5, [b""])[0].decode("utf-8", errors="replace").strip()
            trip_id = trip.get(1, [b""])[0].decode("utf-8", errors="replace").strip()
            veh_id = veh.get(1, [b""])[0].decode("utf-8", errors="replace").strip()
            veh_label = veh.get(2, [b""])[0].decode("utf-8", errors="replace").strip()
            v_ts = int(vp[5][0]) if 5 in vp and vp[5] else feed_ts
            if not route_id or not (-90.0 <= lat <= 90.0) or not (-180.0 <= lng <= 180.0):
                continue
            vehicles.append({
                "routeId": route_id,
                "tripId": trip_id,
                "vehicleId": veh_id or veh_label or ent.get(1, [b""])[0].decode("utf-8", errors="replace"),
                "lat": float(lat),
                "lng": float(lng),
                "speedKmh": round(max(0.0, float(spd)) * 3.6, 1),
                "timestamp": v_ts,
            })
        except Exception:
            continue

    return {"feedTs": feed_ts, "vehicles": vehicles}


def fetch_live_vehicle_positions(force_refresh: bool = False) -> Dict[str, Any]:
    """Fetches and caches live Delhi bus GPS positions (12s TTL)."""
    api_key = _get_api_key()
    if not api_key:
        return {"success": False, "error": "DELHI_TRANSIT_API_KEY is not configured."}

    now = time.time()
    with _rt_lock:
        if not force_refresh and _rt_cache["vehicles"] and (now - _rt_cache["fetched_at"] <= _CACHE_TTL_SEC):
            return {
                "success": True,
                "cached": True,
                "feedTs": _rt_cache["feed_ts"],
                "vehicles": _rt_cache["vehicles"],
            }

    try:
        resp = requests.get(
            _get_rt_url(),
            headers={"x-api-key": api_key},
            timeout=6.0,
        )
        if not resp.ok:
            return {"success": False, "error": f"Delhi Transit API HTTP {resp.status_code}"}
        parsed = parse_gtfs_rt_vehicle_positions(resp.content)
        with _rt_lock:
            _rt_cache["fetched_at"] = time.time()
            _rt_cache["feed_ts"] = parsed["feedTs"]
            _rt_cache["vehicles"] = parsed["vehicles"]
        return {
            "success": True,
            "cached": False,
            "feedTs": parsed["feedTs"],
            "vehicles": parsed["vehicles"],
        }
    except Exception as err:
        return {"success": False, "error": f"Live GTFS-RT fetch failed: {err}"}


def _estimate_eta_minutes(distance_m: float, speed_kmh: float, stops_away: int) -> int:
    # Urban Delhi bus speeds fluctuate at red lights; blend current GPS speed with realistic 18 km/h cruise
    effective_kmh = max(16.0, min(35.0, speed_kmh if speed_kmh >= 8.0 else 18.0))
    travel_mins = (distance_m / 1000.0) / effective_kmh * 60.0
    dwell_mins = max(0, stops_away) * 0.45
    return max(1, round(travel_mins + dwell_mins))


def _nearest_stops(stops: Dict[str, Dict[str, Any]], lat: float, lng: float, radius_m: float) -> Dict[str, float]:
    out: Dict[str, float] = {}
    for sid, st in stops.items():
        d = haversine_meters(lat, lng, st["lat"], st["lon"])
        if d <= radius_m:
            out[sid] = d
    return out


def _locate_bus_on_route(
    stops: Dict[str, Dict[str, Any]],
    sids: List[str],
    bus_lat: float,
    bus_lng: float,
) -> Tuple[int, float]:
    best_idx = 0
    best_d = 1e12
    for idx, sid in enumerate(sids):
        st = stops.get(sid)
        if not st:
            continue
        d = haversine_meters(bus_lat, bus_lng, st["lat"], st["lon"])
        if d < best_d:
            best_d = d
            best_idx = idx
    return best_idx, best_d


def query_live_dtc_buses_for_route(
    origin_lat: float,
    origin_lng: float,
    dest_lat: float,
    dest_lng: float,
    radius_m: int = 1200,
) -> Dict[str, Any]:
    """Finds direct Delhi bus routes from origin -> destination and matches live approaching buses."""
    idx = _load_gtfs_index()
    if idx is None:
        return {"success": False, "error": "Delhi static GTFS index is missing."}

    stops = idx["stops"]
    routes = idx["routes"]
    route_stops = idx["route_stops"]

    o_near = _nearest_stops(stops, origin_lat, origin_lng, float(radius_m))
    if not o_near and radius_m < 2200:
        o_near = _nearest_stops(stops, origin_lat, origin_lng, 2200.0)
    d_near = _nearest_stops(stops, dest_lat, dest_lng, float(radius_m))
    if not d_near and radius_m < 2200:
        d_near = _nearest_stops(stops, dest_lat, dest_lng, 2200.0)

    if not o_near or not d_near:
        return {
            "success": True,
            "hasDirectRoutes": False,
            "directRoutesCount": 0,
            "approachingBuses": [],
            "message": "आस-पास के 2 किमी दायरे में सीधा बस स्टॉप मेल नहीं मिला; मल्टी-लेग ट्रांज़िट देखें।",
        }

    # Match routes where boarding stop appears BEFORE alighting stop
    direct_matches: Dict[str, Tuple[Tuple[int, str, float], Tuple[int, str, float]]] = {}
    for rid, sids in route_stops.items():
        b_cands = [(i, sid, o_near[sid]) for i, sid in enumerate(sids) if sid in o_near]
        a_cands = [(i, sid, d_near[sid]) for i, sid in enumerate(sids) if sid in d_near]
        if not b_cands or not a_cands:
            continue
        best_b = min(b_cands, key=lambda x: x[2])
        valid_a = [a for a in a_cands if a[0] > best_b[0]]
        if valid_a:
            best_a = min(valid_a, key=lambda x: x[2])
            direct_matches[rid] = (best_b, best_a)

    direct_route_numbers = sorted(
        {
            _clean_bus_number(str(routes.get(rid, {}).get("l") or ""), str(routes.get(rid, {}).get("s") or ""))
            for rid in direct_matches
        }
    )

    rt_res = fetch_live_vehicle_positions()
    if not rt_res.get("success"):
        return {
            "success": True,
            "liveFeedAvailable": False,
            "liveFeedError": rt_res.get("error"),
            "hasDirectRoutes": bool(direct_matches),
            "directRoutesCount": len(direct_matches),
            "directBusNumbers": direct_route_numbers[:15],
            "approachingBuses": [],
        }

    feed_ts = int(rt_res.get("feedTs") or time.time())
    now_ts = int(time.time())
    approaching: List[Dict[str, Any]] = []
    just_passed: List[Dict[str, Any]] = []

    for veh in rt_res.get("vehicles") or []:
        rid = veh["routeId"]
        if rid not in direct_matches:
            continue
        b_info, a_info = direct_matches[rid]
        b_idx, b_sid, b_walk_m = b_info
        a_idx, a_sid, a_walk_m = a_info
        sids = route_stops[rid]

        bus_stop_idx, _ = _locate_bus_on_route(stops, sids, veh["lat"], veh["lng"])
        stops_away = b_idx - bus_stop_idx
        b_stop = stops[b_sid]
        a_stop = stops[a_sid]
        cur_stop = stops.get(sids[bus_stop_idx], {})
        dist_to_board = haversine_meters(veh["lat"], veh["lng"], b_stop["lat"], b_stop["lon"])
        r_meta = routes.get(rid, {})
        bus_num = _clean_bus_number(str(r_meta.get("l") or ""), str(r_meta.get("s") or ""))
        eta_min = _estimate_eta_minutes(dist_to_board, float(veh.get("speedKmh") or 0.0), max(0, stops_away))

        entry = {
            "busNumber": bus_num,
            "routeId": rid,
            "routeCode": str(r_meta.get("l") or ""),
            "routeDirection": str(r_meta.get("d") or ""),
            "agency": str(r_meta.get("a") or "DTC/DIMTS"),
            "vehicleNumber": veh["vehicleId"],
            "isElectric": "EV" in str(veh["vehicleId"]).upper(),
            "currentStop": str(cur_stop.get("n") or ""),
            "stopsAway": stops_away,
            "distanceToBoardingStop": _format_dist(dist_to_board),
            "distanceToBoardingMeters": round(dist_to_board),
            "speedKmh": veh["speedKmh"],
            "etaMinutes": eta_min,
            "gpsAgeSeconds": max(0, now_ts - int(veh.get("timestamp") or feed_ts)),
            "boardingStop": b_stop["n"],
            "walkToBoardingStop": _format_dist(b_walk_m),
            "alightingStop": a_stop["n"],
            "walkFromAlightingStop": _format_dist(a_walk_m),
            "rideStopsCount": a_idx - b_idx,
        }

        if stops_away >= 0:
            approaching.append(entry)
        elif stops_away >= -2 and dist_to_board <= 1200:
            just_passed.append(entry)

    approaching.sort(key=lambda x: (x["etaMinutes"], x["distanceToBoardingMeters"]))
    just_passed.sort(key=lambda x: x["distanceToBoardingMeters"])

    return {
        "success": True,
        "liveFeedAvailable": True,
        "totalLiveVehiclesInDelhi": len(rt_res.get("vehicles") or []),
        "feedAgeSeconds": max(0, now_ts - feed_ts),
        "hasDirectRoutes": bool(direct_matches),
        "directRoutesCount": len(direct_matches),
        "directBusNumbers": direct_route_numbers[:15],
        "approachingCount": len(approaching),
        "approachingBuses": approaching[:8],
        "recentlyPassedBuses": just_passed[:3],
    }


def query_nearby_live_buses_at_location(
    lat: float,
    lng: float,
    radius_m: int = 1000,
) -> Dict[str, Any]:
    """Lists nearest bus stops and all live buses currently approaching those stops."""
    idx = _load_gtfs_index()
    if idx is None:
        return {"success": False, "error": "Delhi static GTFS index is missing."}

    stops = idx["stops"]
    routes = idx["routes"]
    route_stops = idx["route_stops"]

    near_stops = _nearest_stops(stops, lat, lng, float(radius_m))
    if not near_stops and radius_m < 1800:
        near_stops = _nearest_stops(stops, lat, lng, 1800.0)

    if not near_stops:
        return {
            "success": True,
            "nearbyStops": [],
            "approachingBuses": [],
            "message": "आस-पास कोई डीटीसी बस स्टॉप नहीं मिला।",
        }

    sorted_stops = sorted(near_stops.items(), key=lambda x: x[1])
    stop_summaries = [
        {"stopId": sid, "name": stops[sid]["n"], "walkDistance": _format_dist(d)}
        for sid, d in sorted_stops[:5]
    ]

    # Map route_id -> best (nearest) boarding stop among near_stops
    route_board_map: Dict[str, Tuple[int, str, float]] = {}
    for rid, sids in route_stops.items():
        cands = [(i, sid, near_stops[sid]) for i, sid in enumerate(sids) if sid in near_stops]
        if cands:
            route_board_map[rid] = min(cands, key=lambda x: x[2])

    rt_res = fetch_live_vehicle_positions()
    if not rt_res.get("success"):
        return {
            "success": True,
            "liveFeedAvailable": False,
            "liveFeedError": rt_res.get("error"),
            "nearbyStops": stop_summaries,
            "approachingBuses": [],
        }

    feed_ts = int(rt_res.get("feedTs") or time.time())
    now_ts = int(time.time())
    approaching: List[Dict[str, Any]] = []

    for veh in rt_res.get("vehicles") or []:
        rid = veh["routeId"]
        if rid not in route_board_map:
            continue
        b_idx, b_sid, b_walk_m = route_board_map[rid]
        sids = route_stops[rid]
        bus_stop_idx, _ = _locate_bus_on_route(stops, sids, veh["lat"], veh["lng"])
        stops_away = b_idx - bus_stop_idx
        if stops_away < 0 or stops_away > 18:
            continue
        b_stop = stops[b_sid]
        cur_stop = stops.get(sids[bus_stop_idx], {})
        dist_to_board = haversine_meters(veh["lat"], veh["lng"], b_stop["lat"], b_stop["lon"])
        r_meta = routes.get(rid, {})
        bus_num = _clean_bus_number(str(r_meta.get("l") or ""), str(r_meta.get("s") or ""))
        eta_min = _estimate_eta_minutes(dist_to_board, float(veh.get("speedKmh") or 0.0), stops_away)
        final_stop = stops.get(sids[-1], {}).get("n") if sids else ""

        approaching.append({
            "busNumber": bus_num,
            "routeCode": str(r_meta.get("l") or ""),
            "routeDirection": str(r_meta.get("d") or ""),
            "towardsTerminal": str(final_stop or ""),
            "vehicleNumber": veh["vehicleId"],
            "isElectric": "EV" in str(veh["vehicleId"]).upper(),
            "currentStop": str(cur_stop.get("n") or ""),
            "stopsAway": stops_away,
            "distanceToBoardingStop": _format_dist(dist_to_board),
            "speedKmh": veh["speedKmh"],
            "etaMinutes": eta_min,
            "boardingStop": b_stop["n"],
            "walkToBoardingStop": _format_dist(b_walk_m),
            "gpsAgeSeconds": max(0, now_ts - int(veh.get("timestamp") or feed_ts)),
        })

    approaching.sort(key=lambda x: (x["etaMinutes"], x["stopsAway"]))
    return {
        "success": True,
        "liveFeedAvailable": True,
        "totalLiveVehiclesInDelhi": len(rt_res.get("vehicles") or []),
        "nearbyStops": stop_summaries,
        "approachingCount": len(approaching),
        "approachingBuses": approaching[:10],
    }


def enrich_transit_options_with_live_buses(transit_options: List[Dict[str, Any]]) -> None:
    """Attaches live approaching GTFS-RT buses to Google Transit BUS legs when available."""
    if not transit_options or not _get_api_key():
        return
    idx = _load_gtfs_index()
    if idx is None:
        return
    rt_res = fetch_live_vehicle_positions()
    if not rt_res.get("success"):
        return

    stops = idx["stops"]
    route_stops = idx["route_stops"]
    by_bus_num = idx.get("by_bus_num") or {}
    vehicles_by_rid: Dict[str, List[Dict[str, Any]]] = {}
    for v in rt_res.get("vehicles") or []:
        vehicles_by_rid.setdefault(v["routeId"], []).append(v)

    for opt in transit_options:
        for leg in opt.get("transitLegs") or []:
            if str(leg.get("vehicleType") or "").upper() != "BUS":
                continue
            line_num = re.sub(r"\s+", "", str(leg.get("lineNumber") or "")).upper()
            b_lat = leg.get("boardingLat")
            b_lng = leg.get("boardingLng")
            a_lat = leg.get("alightingLat")
            a_lng = leg.get("alightingLng")
            if not line_num or b_lat is None or b_lng is None:
                continue

            cand_rids = by_bus_num.get(line_num, [])
            best_live: Optional[Dict[str, Any]] = None
            for rid in cand_rids:
                sids = route_stops.get(rid) or []
                if not sids:
                    continue
                b_cands = [
                    (i, haversine_meters(float(b_lat), float(b_lng), stops[sid]["lat"], stops[sid]["lon"]))
                    for i, sid in enumerate(sids)
                    if sid in stops
                ]
                b_idx, b_dist = min(b_cands, key=lambda x: x[1])
                if b_dist > 700.0:
                    continue
                if a_lat is not None and a_lng is not None:
                    a_cands = [
                        (i, haversine_meters(float(a_lat), float(a_lng), stops[sid]["lat"], stops[sid]["lon"]))
                        for i, sid in enumerate(sids)
                        if sid in stops
                    ]
                    a_idx, a_dist = min(a_cands, key=lambda x: x[1])
                    if a_dist > 900.0 or a_idx <= b_idx:
                        continue

                for veh in vehicles_by_rid.get(rid, []):
                    bus_stop_idx, _ = _locate_bus_on_route(stops, sids, veh["lat"], veh["lng"])
                    stops_away = b_idx - bus_stop_idx
                    if stops_away < 0:
                        continue
                    dist_m = haversine_meters(veh["lat"], veh["lng"], float(b_lat), float(b_lng))
                    eta_min = _estimate_eta_minutes(dist_m, float(veh.get("speedKmh") or 0.0), stops_away)
                    cand = {
                        "vehicleNumber": veh["vehicleId"],
                        "isElectric": "EV" in str(veh["vehicleId"]).upper(),
                        "currentStop": str(stops.get(sids[bus_stop_idx], {}).get("n") or ""),
                        "stopsAway": stops_away,
                        "distanceToBoardingStop": _format_dist(dist_m),
                        "etaMinutes": eta_min,
                        "speedKmh": veh["speedKmh"],
                    }
                    if best_live is None or cand["etaMinutes"] < best_live["etaMinutes"]:
                        best_live = cand
            if best_live is not None:
                leg["liveNextBus"] = best_live


def find_nearest_bus_stops(
    lat: float,
    lng: float,
    radius_m: float = 150.0,
    limit: int = 3,
) -> List[Dict[str, Any]]:
    """Returns GTFS bus stops within radius_m of (lat, lng), sorted closest-first."""
    idx = _load_gtfs_index()
    if not idx:
        return []
    stops = idx["stops"]
    nearby = _nearest_stops(stops, float(lat), float(lng), float(radius_m))
    items: List[Dict[str, Any]] = []
    for sid, dist_m in sorted(nearby.items(), key=lambda x: x[1])[:max(1, int(limit))]:
        st = stops.get(sid) or {}
        items.append({
            "stopId": sid,
            "stopName": str(st.get("n") or sid),
            "latitude": st.get("lat"),
            "longitude": st.get("lon") if st.get("lon") is not None else st.get("lng"),
            "distanceMeters": round(float(dist_m), 1),
        })
    return items


def verify_boarded_bus_number(
    bus_number: str,
    origin_lat: float,
    origin_lng: float,
    dest_lat: float,
    dest_lng: float,
    dest_label: str = "",
) -> Dict[str, Any]:
    """Verifies if a boarded DTC/Cluster bus number goes toward (dest_lat, dest_lng).

    Checks GTFS routes matching the spoken bus/route number (or vehicle plate in live GTFS-RT),
    confirms whether the route passes near the destination AFTER the current location, and if
    wrong-route or wrong-direction, returns the next stop to alight and live alternative buses.
    """
    idx = _load_gtfs_index()
    if not idx:
        return {"ok": False, "error": "GTFS static index unavailable."}

    raw = str(bus_number or "").strip().upper()
    cleaned = "".join(ch for ch in raw if ch.isalnum())
    if not cleaned:
        return {"ok": False, "error": "Bus number is required."}

    routes = idx["routes"]
    stops = idx["stops"]
    route_stops = idx["route_stops"]
    by_bus_num = idx["by_bus_num"]

    candidate_rids: List[str] = []
    # 1. Direct match in by_bus_num (e.g., "879", "102A", "901")
    for suffix in ("", "UP", "DOWN"):
        probe = cleaned[:-len(suffix)] if suffix and cleaned.endswith(suffix) else cleaned
        if probe in by_bus_num:
            for rid in by_bus_num[probe]:
                if rid not in candidate_rids:
                    candidate_rids.append(rid)

    # 2. Match against route short/long name or live vehicle plate (e.g. DL1PC1234)
    if not candidate_rids:
        for k, rids in by_bus_num.items():
            if cleaned in k or k in cleaned:
                for rid in rids:
                    if rid not in candidate_rids:
                        candidate_rids.append(rid)

    if not candidate_rids:
        live = fetch_live_vehicle_positions(force_refresh=False)
        for v in live.get("vehicles") or []:
            vid = "".join(ch for ch in str(v.get("vehicleId") or "").upper() if ch.isalnum())
            if vid and (cleaned in vid or vid.endswith(cleaned)):
                rid = str(v.get("routeId") or "")
                if rid and rid not in candidate_rids:
                    candidate_rids.append(rid)

    if not candidate_rids:
        alts = query_live_dtc_buses_for_route(origin_lat, origin_lng, dest_lat, dest_lng, radius_m=1500)
        return {
            "ok": True,
            "busNumber": raw,
            "status": "UNKNOWN_ROUTE",
            "isCorrectBus": False,
            "destination": dest_label or "गंतव्य",
            "messageHi": f"बस नंबर {raw} का रूट डेटाबेस में नहीं मिला। कृपया कंडक्टर या ड्राइवर से कन्फर्म करें कि यह {dest_label or 'सही दिशा'} जाएगी या नहीं।",
            "recommendedLiveBuses": (alts.get("approachingBuses") or [])[:4],
        }

    correct_matches: List[Dict[str, Any]] = []
    reverse_matches: List[Dict[str, Any]] = []
    wrong_route_matches: List[Dict[str, Any]] = []

    for rid in candidate_rids:
        sids = route_stops.get(rid) or []
        if not sids:
            continue
        rinfo = routes.get(rid) or {}
        orig_idx, orig_dist = _locate_bus_on_route(stops, sids, origin_lat, origin_lng)
        dest_idx, dest_dist = _locate_bus_on_route(stops, sids, dest_lat, dest_lng)
        next_idx = min(orig_idx + 1, len(sids) - 1)
        next_stop_name = str((stops.get(sids[next_idx]) or {}).get("n") or "")
        alight_stop_name = str((stops.get(sids[dest_idx]) or {}).get("n") or "")
        upcoming_names = [
            str((stops.get(sids[i]) or {}).get("n") or "")
            for i in range(orig_idx + 1, min(len(sids), orig_idx + 5))
        ]
        entry = {
            "routeId": rid,
            "routeShort": str(rinfo.get("s") or raw),
            "routeDesc": str(rinfo.get("d") or ""),
            "agency": str(rinfo.get("a") or "DTC"),
            "origStopName": str((stops.get(sids[orig_idx]) or {}).get("n") or ""),
            "origDistMeters": round(orig_dist, 1),
            "destStopName": alight_stop_name,
            "destDistMeters": round(dest_dist, 1),
            "stopsRemaining": max(0, dest_idx - orig_idx),
            "nextStopName": next_stop_name,
            "upcomingStops": upcoming_names,
        }
        if dest_dist <= 1600.0 and orig_dist <= 2000.0:
            if orig_idx < dest_idx:
                correct_matches.append(entry)
            else:
                reverse_matches.append(entry)
        else:
            wrong_route_matches.append(entry)

    dest_text = dest_label or "आपके गंतव्य"
    if correct_matches:
        correct_matches.sort(key=lambda x: (x["destDistMeters"], x["stopsRemaining"]))
        best = correct_matches[0]
        direction_warning = ""
        if reverse_matches:
            direction_warning = f" (ध्यान रहे: बस सही दिशा यानी '{best['routeDesc']}' वाली होनी चाहिए, उल्टी तरफ न जा रही हो।)"
        return {
            "ok": True,
            "busNumber": raw,
            "status": "CORRECT_BUS",
            "isCorrectBus": True,
            "destination": dest_text,
            "matchedRoute": best,
            "messageHi": (
                f"बिल्कुल सही! बस {best['routeShort']} ({best['routeDesc']}) {dest_text} की तरफ ही जा रही है। "
                f"आराम से बैठिए, अभी {best['stopsRemaining']} स्टॉप बाकी हैं और आपको '{best['destStopName']}' स्टॉप पर उतरना है।{direction_warning}"
            ),
        }

    alts = query_live_dtc_buses_for_route(origin_lat, origin_lng, dest_lat, dest_lng, radius_m=1500)
    alt_buses = (alts.get("approachingBuses") or [])[:4]
    alt_text = ""
    if alt_buses:
        top_b = alt_buses[0]
        alt_text = f" वहां से आप बस {top_b['busNumber']} (लगभग {top_b['etaMinutes']} मिनट में) पकड़ सकते हैं।"

    if reverse_matches:
        rev = reverse_matches[0]
        return {
            "ok": True,
            "busNumber": raw,
            "status": "WRONG_DIRECTION",
            "isCorrectBus": False,
            "destination": dest_text,
            "matchedRoute": rev,
            "recommendedLiveBuses": alt_buses,
            "messageHi": (
                f"अरे! बस {rev['routeShort']} ({rev['routeDesc']}) उल्टी दिशा में जा रही है! "
                f"अगले स्टॉप '{rev['nextStopName']}' पर उतर जाइए और दूसरी तरफ का स्टॉप लीजिए।{alt_text}"
            ),
        }

    wrong = wrong_route_matches[0] if wrong_route_matches else {}
    next_stop = wrong.get("nextStopName") or "अगले स्टॉप"
    return {
        "ok": True,
        "busNumber": raw,
        "status": "WRONG_BUS",
        "isCorrectBus": False,
        "destination": dest_text,
        "matchedRoute": wrong,
        "recommendedLiveBuses": alt_buses,
        "messageHi": (
            f"यह बस {raw} ({wrong.get('routeDesc') or 'दूसरा रूट'}) {dest_text} के पास नहीं जाती है! "
            f"कृपया '{next_stop}' पर उतर जाइए।{alt_text}"
        ),
    }
