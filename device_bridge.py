"""Sovereign Anywhere Device Bridge, Remote ADB Multiplexer, and Cloud Telephony Router.

Runs 24/7 on Render (cloud.anshuka.in) so Aman's rooted Android device (RMX1941)
can stay online, receive/dial cellular and WhatsApp calls via AI, relay mobile
notifications/events, and accept remote ADB over WebSockets even when the home
PC is completely powered off.
"""

import asyncio
import hmac
import json
import math
import os
import secrets
import threading
import time
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Set

import requests
from fastapi import APIRouter, Depends, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

IST_TZ = timezone(timedelta(hours=5, minutes=30))
MAX_CALL_LOGS = 50
MAX_TRUTH_EVENTS = 100
DEFAULT_HOME_ZONE: Dict[str, Any] = {
    "id": "aman_home",
    "zone": "AT_HOME",
    "labelHi": "अभी घर पर हैं (B ब्लॉक 3/29, शाहबाद डेयरी, नई दिल्ली)",
    "labelEn": "at home (B Block 3/29, Shahbad Dairy, Prahladpur, Rohini, New Delhi 110042)",
    "address": "B Block 3/29, Shahbad Dairy, Prahladpur, Rohini, New Delhi 110042",
    "latitude": 28.7429,
    "longitude": 77.0944,
    "radiusMeters": 250,
}

DEFAULT_OFFICE_ZONE: Dict[str, Any] = {
    "id": "aman_office",
    "zone": "AT_WORK",
    "labelHi": "अभी ऑफिस में हैं (HM Enterprises, E-Block DDA Market, Shop No. 36, प्रशांत विहार)",
    "labelEn": "at work (HM Enterprises, E-Block, DDA Market, Shop No. 36, Prashant Vihar, Rohini, New Delhi 110085)",
    "address": "HM Enterprises, Shop No. 36, E-Block DDA Market, Prashant Vihar, Sector 14, Rohini, New Delhi 110085",
    "latitude": 28.716967,
    "longitude": 77.1375726,
    "radiusMeters": 220,
}


def get_device_bridge_secret() -> str:
    """Returns the configured device bridge secret from environment."""
    return (
        os.environ.get("RAHU_DEVICE_BRIDGE_SECRET")
        or os.environ.get("STAGERELAY_OPERATOR_SECRET")
        or ""
    ).strip()


def safe_secret_equal(supplied: Optional[str], expected: str) -> bool:
    """Constant-time comparison for shared bridge secrets."""
    if not supplied or not expected:
        return False
    return hmac.compare_digest(supplied.strip().encode("utf-8"), expected.strip().encode("utf-8"))


def extract_bridge_secret(headers: Any, query_params: Any = None) -> Optional[str]:
    """Extracts shared secret from x-device-bridge-secret, Bearer header, or query."""
    explicit = headers.get("x-device-bridge-secret")
    if explicit and explicit.strip():
        return explicit.strip()
    auth = headers.get("authorization") or ""
    if auth.lower().startswith("bearer "):
        token = auth[7:].strip()
        if token:
            return token
    if query_params is not None:
        q_secret = query_params.get("secret")
        if q_secret and str(q_secret).strip():
            return str(q_secret).strip()
    return None


def _client_ip_from_headers(headers: Any, fallback: str = "") -> str:
    cf_ip = headers.get("cf-connecting-ip")
    if cf_ip:
        return str(cf_ip).strip()
    xff = headers.get("x-forwarded-for")
    if xff:
        return str(xff).split(",")[0].strip()
    return fallback


def _ist_time_str() -> str:
    return datetime.now(IST_TZ).strftime("%I:%M:%S %p")


def cloud_state_base_url() -> str:
    return (os.environ.get("CLOUD_STATE_BASE_URL") or "https://anshuka.in").strip().rstrip("/")


def post_cloud_state(path: str, payload: Dict[str, Any], timeout_sec: float = 6.0) -> Optional[Dict[str, Any]]:
    """Persists or queries state in Cloudflare D1 (/api/cloud-state/*) 24/7 without requiring PC."""
    secret = get_device_bridge_secret()
    if not secret:
        return None
    sub = path if path.startswith("/") else f"/{path}"
    try:
        res = requests.post(
            f"{cloud_state_base_url()}/api/cloud-state{sub}",
            headers={"Content-Type": "application/json", "x-device-bridge-secret": secret},
            json=payload,
            timeout=timeout_sec,
        )
        if res.ok:
            data = res.json()
            return data if isinstance(data, dict) else {"success": True, "data": data}
    except Exception as err:
        print(f"[CloudState D1] POST {sub} notice: {err}")
    return None


def get_cloud_state(path: str, params: Optional[Dict[str, Any]] = None, timeout_sec: float = 6.0) -> Optional[Dict[str, Any]]:
    """Reads durable 24/7 state from Cloudflare D1 (/api/cloud-state/*)."""
    secret = get_device_bridge_secret()
    if not secret:
        return None
    sub = path if path.startswith("/") else f"/{path}"
    try:
        res = requests.get(
            f"{cloud_state_base_url()}/api/cloud-state{sub}",
            headers={"x-device-bridge-secret": secret},
            params=params or {},
            timeout=timeout_sec,
        )
        if res.ok:
            data = res.json()
            return data if isinstance(data, dict) else {"success": True, "data": data}
    except Exception as err:
        print(f"[CloudState D1] GET {sub} notice: {err}")
    return None


def fire_cloud_state_post(path: str, payload: Dict[str, Any]) -> None:
    threading.Thread(target=post_cloud_state, args=(path, payload, 6.0), daemon=True).start()


async def require_bridge_auth(request: Request) -> None:
    """Validates x-device-bridge-secret on HTTP telephony endpoints."""
    expected = get_device_bridge_secret()
    supplied = extract_bridge_secret(request.headers, request.query_params)
    if not expected:
        raise HTTPException(status_code=503, detail="RAHU_DEVICE_BRIDGE_SECRET is not configured on cloud runner")
    if not safe_secret_equal(supplied, expected):
        raise HTTPException(status_code=401, detail="Unauthorized. Provide valid x-device-bridge-secret.")


class CloudDeviceBridgeManager:
    """Manages rooted phone WebSocket bridges, ADB tunnels, mobile events, and call state."""

    def __init__(self) -> None:
        self.device_sockets: Dict[str, WebSocket] = {}
        self.device_states: Dict[str, Dict[str, Any]] = {}
        self.pending_commands: Dict[str, asyncio.Future] = {}
        self.adb_phone_socket: Optional[WebSocket] = None
        self.adb_pc_sockets: Set[WebSocket] = set()
        self.stream_owner_by_id: Dict[str, WebSocket] = {}
        self.mobile_events_sockets: Set[WebSocket] = set()
        self.standby_live_sockets: Set[WebSocket] = set()
        self.recent_call_logs: List[Dict[str, Any]] = []
        self.outbound_call_ledger: List[Dict[str, Any]] = []
        self.recent_server_recordings: List[Dict[str, Any]] = []
        self.truth_events: List[Dict[str, Any]] = []
        self.scheduled_callbacks: List[Dict[str, Any]] = []
        self.synced_contacts: Dict[str, Dict[str, Any]] = {}
        self.presence_zones: List[Dict[str, Any]] = [dict(DEFAULT_HOME_ZONE), dict(DEFAULT_OFFICE_ZONE)]
        self.location_history: List[Dict[str, Any]] = []
        self.appointments: List[Dict[str, Any]] = []
        self.last_off_day_notified_date: str = ""
        self._appointments_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cloud_appointments.json")
        self.owner_presence: Dict[str, Any] = {
            "status": "UNKNOWN",
            "labelHi": "राहु ऑनलाइन व सक्रिय हैं",
            "labelEn": "Rahu is online and handling calls",
            "source": "default",
            "updatedAt": 0,
        }
        self._state_file = "/tmp/rahu_cloud_bridge_state.json"
        self._load_persisted_state()
        self._load_appointments_file()
        self._d1_hydrated = False

    def hydrate_from_cloud_d1(self, force: bool = False) -> bool:
        """Restores call ledger after Render container restarts from durable Cloudflare D1."""
        if self._d1_hydrated and not force:
            return True
        res = get_cloud_state("/call-ledger", {"days": 7, "limit": 100}, timeout_sec=6.0)
        if not res or not res.get("success"):
            return False
        cloud_calls = res.get("calls") or []
        if not isinstance(cloud_calls, list):
            return False
        existing_ids = {str(x.get("id") or "") for x in self.outbound_call_ledger}
        merged_ledger = list(self.outbound_call_ledger)
        for c in cloud_calls:
            cid = str(c.get("id") or "")
            if not cid or cid in existing_ids:
                continue
            merged_ledger.append({
                "id": cid,
                "phoneNumber": c.get("phoneNumber") or "",
                "phoneNormalized": c.get("phoneNormalized") or self._last10(c.get("phoneNumber") or ""),
                "contactName": c.get("contactName") or c.get("phoneNumber") or "",
                "goal": c.get("goal") or "",
                "purpose": c.get("purpose") or c.get("goal") or "",
                "direction": c.get("direction") or "outbound",
                "source": c.get("source") or "cloudflare_d1",
                "startedAtMs": int(c.get("startedAtMs") or 0),
                "startedAtIso": c.get("startedAt") or "",
                "connected": bool(c.get("connected")),
                "durationSeconds": int(c.get("durationSeconds") or 0),
                "outcome": c.get("outcome") or "unknown",
                "recordingSessionId": c.get("recordingSessionId") or "",
            })
            existing_ids.add(cid)
        merged_ledger.sort(key=lambda x: int(x.get("startedAtMs") or 0), reverse=True)
        self.outbound_call_ledger = merged_ledger[:100]
        self._d1_hydrated = True
        self._save_persisted_state()
        return True

    def _load_persisted_state(self) -> None:
        try:
            if not os.path.exists(self._state_file):
                return
            with open(self._state_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                self.recent_call_logs = list(data.get("recent_call_logs") or [])[:MAX_CALL_LOGS]
                self.outbound_call_ledger = list(data.get("outbound_call_ledger") or [])[:100]
                self.recent_server_recordings = list(data.get("recent_server_recordings") or [])[:30]
                self.scheduled_callbacks = list(data.get("scheduled_callbacks") or [])[:30]
                self.truth_events = list(data.get("truth_events") or [])[:MAX_TRUTH_EVENTS]
                if isinstance(data.get("synced_contacts"), dict):
                    self.synced_contacts = data["synced_contacts"]
                if isinstance(data.get("presence_zones"), list) and data.get("presence_zones"):
                    loaded_zones = list(data["presence_zones"])
                    if not any(isinstance(z, dict) and z.get("id") == "aman_home" for z in loaded_zones):
                        loaded_zones.insert(0, dict(DEFAULT_HOME_ZONE))
                    if not any(isinstance(z, dict) and z.get("id") == "aman_office" for z in loaded_zones):
                        loaded_zones.append(dict(DEFAULT_OFFICE_ZONE))
                    self.presence_zones = loaded_zones
                if isinstance(data.get("location_history"), list):
                    self.location_history = list(data["location_history"])[-500:]
                if isinstance(data.get("appointments"), list):
                    self.appointments = list(data["appointments"])[:100]
                if data.get("last_off_day_notified_date"):
                    self.last_off_day_notified_date = str(data.get("last_off_day_notified_date") or "")
                if isinstance(data.get("owner_presence"), dict):
                    self.owner_presence = data["owner_presence"]
        except Exception as err:
            print(f"[CloudBridge] State load notice: {err}")

    def _load_appointments_file(self) -> None:
        try:
            if not os.path.exists(self._appointments_file):
                return
            with open(self._appointments_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                appts = data.get("appointments") or []
                if isinstance(appts, list) and len(appts) >= len(self.appointments):
                    self.appointments = list(appts)[:100]
                if data.get("lastOffDayNotifiedDate"):
                    self.last_off_day_notified_date = str(data["lastOffDayNotifiedDate"])
            elif isinstance(data, list) and len(data) >= len(self.appointments):
                self.appointments = list(data)[:100]
        except Exception as err:
            print(f"[CloudBridge] Appointments file load notice: {err}")

    def _save_appointments_file(self) -> None:
        try:
            with open(self._appointments_file, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "lastOffDayNotifiedDate": self.last_off_day_notified_date,
                        "appointments": self.appointments[:100],
                    },
                    f,
                    ensure_ascii=False,
                    indent=2,
                )
        except Exception as err:
            print(f"[CloudBridge] Appointments save notice: {err}")

    def _save_persisted_state(self) -> None:
        try:
            payload = {
                "recent_call_logs": self.recent_call_logs[:MAX_CALL_LOGS],
                "outbound_call_ledger": self.outbound_call_ledger[:100],
                "recent_server_recordings": self.recent_server_recordings[:30],
                "scheduled_callbacks": self.scheduled_callbacks[:30],
                "truth_events": self.truth_events[:MAX_TRUTH_EVENTS],
                "synced_contacts": self.synced_contacts,
                "presence_zones": self.presence_zones,
                "location_history": self.location_history[-500:],
                "appointments": self.appointments[:100],
                "last_off_day_notified_date": self.last_off_day_notified_date,
                "owner_presence": self.owner_presence,
            }
            with open(self._state_file, "w", encoding="utf-8") as f:
                json.dump(payload, f)
        except Exception as err:
            print(f"[CloudBridge] State save notice: {err}")

    @staticmethod
    def _last10(phone: str) -> str:
        digits = "".join(ch for ch in str(phone or "") if ch.isdigit())
        return digits[-10:] if len(digits) >= 10 else digits

    @staticmethod
    def _haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        r = 6371000.0
        dlat = math.radians(lat2 - lat1)
        dlon = math.radians(lon2 - lon1)
        a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2
        return r * 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))

    def upsert_synced_contacts(self, contacts: List[Dict[str, Any]]) -> int:
        count = 0
        now_ms = int(time.time() * 1000)
        for item in contacts:
            if not isinstance(item, dict):
                continue
            raw_phone = str(item.get("phoneNumber") or item.get("phone") or "").strip()
            name = str(item.get("name") or item.get("displayName") or "").strip()
            key = self._last10(raw_phone)
            if not key or len(key) < 7 or not name:
                continue
            self.synced_contacts[key] = {
                "phoneNormalized": key,
                "phoneNumber": raw_phone,
                "name": name,
                "relationship": str(item.get("relationship") or "").strip() or None,
                "category": str(item.get("category") or "").strip() or None,
                "organization": str(item.get("organization") or "").strip() or None,
                "email": str(item.get("email") or "").strip() or None,
                "updatedAt": now_ms,
            }
            count += 1
        if count > 0:
            self._save_persisted_state()
        return count

    def lookup_synced_contact(self, phone: str) -> Optional[Dict[str, Any]]:
        key = self._last10(phone)
        if not key:
            return None
        return self.synced_contacts.get(key)

    def update_owner_presence(
        self,
        status: Optional[str] = None,
        label_hi: Optional[str] = None,
        label_en: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        speed_mps: Optional[float] = None,
        source: str = "device",
    ) -> Dict[str, Any]:
        resolved_status = str(status or "UNKNOWN").strip().upper()
        hi = str(label_hi or "").strip()
        en = str(label_en or "").strip()
        if resolved_status == "UNKNOWN" and latitude is not None and longitude is not None:
            for z in self.presence_zones:
                if isinstance(z.get("latitude"), (int, float)) and isinstance(z.get("longitude"), (int, float)):
                    dist = self._haversine_meters(float(latitude), float(longitude), float(z["latitude"]), float(z["longitude"]))
                    if dist <= float(z.get("radiusMeters") or 150):
                        resolved_status = str(z.get("zone") or "AT_HOME").upper()
                        hi = str(z.get("labelHi") or hi)
                        en = str(z.get("labelEn") or en)
                        break
            if resolved_status == "UNKNOWN":
                if speed_mps is not None and float(speed_mps) >= 2.2:
                    resolved_status = "TRAVELLING"
                else:
                    resolved_status = "OUTSIDE_LOCAL"
        defaults = {
            "AT_HOME": ("अभी घर पर हैं", "at home"),
            "AT_WORK": ("अभी ऑफिस / जॉब पर हैं", "at work"),
            "TRAVELLING": ("अभी रास्ते में / ट्रैवल कर रहे हैं", "travelling right now"),
            "OUTSIDE_LOCAL": ("बाहर किसी कार्य में हैं", "currently out"),
            "UNKNOWN": ("उपलब्ध व सक्रिय", "available"),
        }
        d_hi, d_en = defaults.get(resolved_status, defaults["UNKNOWN"])
        prev_lat = self.owner_presence.get("latitude")
        prev_lng = self.owner_presence.get("longitude")
        self.owner_presence = {
            "status": resolved_status if resolved_status in defaults else "UNKNOWN",
            "labelHi": hi or d_hi,
            "labelEn": en or d_en,
            "latitude": float(latitude) if latitude is not None else prev_lat,
            "longitude": float(longitude) if longitude is not None else prev_lng,
            "speedMps": speed_mps,
            "source": source,
            "updatedAt": int(time.time() * 1000),
        }
        if latitude is not None and longitude is not None:
            self._append_location_history(
                latitude=float(latitude),
                longitude=float(longitude),
                speed_mps=float(speed_mps) if speed_mps is not None else None,
                status=self.owner_presence["status"],
                source=source,
            )
        self._save_persisted_state()
        return dict(self.owner_presence)

    def _append_location_history(
        self,
        latitude: float,
        longitude: float,
        speed_mps: Optional[float] = None,
        bearing_deg: Optional[float] = None,
        status: str = "UNKNOWN",
        source: str = "device",
    ) -> None:
        now_ms = int(time.time() * 1000)
        if self.location_history:
            last = self.location_history[-1]
            dt = now_ms - int(last.get("timestamp") or 0)
            dist = self._haversine_meters(float(last["latitude"]), float(last["longitude"]), latitude, longitude)
            if dt < 15_000 and dist < 15.0:
                return
        ist_dt = datetime.now(IST_TZ)
        self.location_history.append({
            "timestamp": now_ms,
            "iso": ist_dt.isoformat(),
            "timeLabel": ist_dt.strftime("%I:%M %p"),
            "istHour": ist_dt.hour,
            "latitude": latitude,
            "longitude": longitude,
            "speedMps": speed_mps,
            "bearingDegrees": bearing_deg,
            "status": status,
            "source": source,
        })
        if len(self.location_history) > 500:
            self.location_history = self.location_history[-500:]

    @staticmethod
    def _bearing_label(lat1: float, lon1: float, lat2: float, lon2: float) -> str:
        dlon = math.radians(lon2 - lon1)
        y = math.sin(dlon) * math.cos(math.radians(lat2))
        x = math.cos(math.radians(lat1)) * math.sin(math.radians(lat2)) - math.sin(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.cos(dlon)
        deg = (math.degrees(math.atan2(y, x)) + 360.0) % 360.0
        dirs = ["उत्तर (North)", "उत्तर-पूर्व (NE)", "पूर्व (East)", "दक्षिण-पूर्व (SE)", "दक्षिण (South)", "दक्षिण-पश्चिम (SW)", "पश्चिम (West)", "उत्तर-पश्चिम (NW)"]
        return dirs[int((deg + 22.5) // 45) % 8]

    def get_recent_movement_summary(self, minutes: int = 15) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        cutoff = now_ms - max(1, int(minutes)) * 60 * 1000
        pts = [p for p in self.location_history if int(p.get("timestamp") or 0) >= cutoff]
        if not pts and self.location_history:
            pts = [self.location_history[-1]]
        if not pts:
            return {"hasHistory": False, "sampleCount": 0, "inferredActivity": "UNKNOWN", "inferredDescriptionHi": "अभी पर्याप्त GPS हिस्ट्री उपलब्ध नहीं है।"}

        total_dist_m = 0.0
        peak_mps = 0.0
        speeds: List[float] = []
        for idx, pt in enumerate(pts):
            spd = pt.get("speedMps")
            if isinstance(spd, (int, float)) and spd >= 0:
                speeds.append(float(spd))
                peak_mps = max(peak_mps, float(spd))
            if idx > 0:
                prev = pts[idx - 1]
                d = self._haversine_meters(float(prev["latitude"]), float(prev["longitude"]), float(pt["latitude"]), float(pt["longitude"]))
                total_dist_m += d
                dt_s = max(1.0, (int(pt.get("timestamp") or 0) - int(prev.get("timestamp") or 0)) / 1000.0)
                if d >= 5.0 and not isinstance(spd, (int, float)):
                    est = d / dt_s
                    speeds.append(est)
                    peak_mps = max(peak_mps, est)

        first_pt = pts[0]
        last_pt = pts[-1]
        disp_m = self._haversine_meters(float(first_pt["latitude"]), float(first_pt["longitude"]), float(last_pt["latitude"]), float(last_pt["longitude"]))
        span_s = max(1.0, (int(last_pt.get("timestamp") or 0) - int(first_pt.get("timestamp") or 0)) / 1000.0)
        avg_mps = (total_dist_m / span_s) if len(pts) >= 2 and span_s >= 10.0 else (sum(speeds) / len(speeds) if speeds else 0.0)
        latest_spd = last_pt.get("speedMps")
        cur_mps = float(latest_spd) if isinstance(latest_spd, (int, float)) and latest_spd >= 0 else avg_mps

        cur_kmh = round(cur_mps * 3.6, 1)
        avg_kmh = round(avg_mps * 3.6, 1)
        peak_kmh = round(peak_mps * 3.6, 1)
        direction = self._bearing_label(float(first_pt["latitude"]), float(first_pt["longitude"]), float(last_pt["latitude"]), float(last_pt["longitude"])) if disp_m >= 50.0 else "स्थिर (Stationary)"

        cur_status = str(self.owner_presence.get("status") or last_pt.get("status") or "UNKNOWN")
        if cur_kmh < 2.0 and disp_m < 80.0:
            if cur_status == "AT_HOME":
                activity = "AT_HOME_STATIONARY"
                desc_hi = f"पिछले {minutes} मिनट से घर पर ही रुके हुए हैं।"
            elif cur_status == "AT_WORK":
                activity = "AT_WORK_STATIONARY"
                desc_hi = f"पिछले {minutes} मिनट से ऑफिस/कार्यस्थल पर ही हैं।"
            else:
                activity = "STATIONARY"
                desc_hi = f"पिछले {minutes} मिनट से एक ही स्थान पर रुके हुए हैं।"
        elif cur_kmh < 7.0:
            activity = "WALKING"
            desc_hi = f"पिछले {minutes} मिनट में लगभग {int(total_dist_m)} मीटर पैदल/धीमी गति ({cur_kmh} km/h) से {direction} की ओर चल रहे हैं।"
        elif cur_kmh < 22.0:
            activity = "CITY_TRANSIT"
            desc_hi = f"पिछले {minutes} मिनट से शहर के ट्रैफिक/सड़क पर ({cur_kmh} km/h, {direction}) ट्रैवल कर रहे हैं (बाइक/ऑटो/धीमी बस या कार में हो सकते हैं)।"
        elif cur_kmh < 65.0:
            activity = "TRAVELLING_BUS_OR_CAR"
            desc_hi = f"पिछले {minutes} मिनट से लगातार {direction} दिशा में ~{cur_kmh} km/h (औसत {avg_kmh} km/h) की गति से सड़क मार्ग पर ट्रैवल कर रहे हैं (बस, कैब या कार में)।"
        else:
            activity = "HIGHWAY_OR_RAIL_TRAVEL"
            desc_hi = f"पिछले {minutes} मिनट से {direction} दिशा में तेज़ रफ़्तार (~{cur_kmh} km/h) से हाईवे/मेट्रो/ट्रेन रूट पर ट्रैवल कर रहे हैं।"

        timeline = [
            {
                "time": p.get("timeLabel") or p.get("iso"),
                "latitude": p.get("latitude"),
                "longitude": p.get("longitude"),
                "speedKmh": round(float(p["speedMps"]) * 3.6, 1) if isinstance(p.get("speedMps"), (int, float)) else None,
                "status": p.get("status"),
            }
            for p in pts[-8:]
        ]
        return {
            "hasHistory": True,
            "windowMinutes": minutes,
            "sampleCount": len(pts),
            "totalDistanceMeters": int(total_dist_m),
            "displacementMeters": int(disp_m),
            "currentSpeedKmh": cur_kmh,
            "avgSpeedKmh": avg_kmh,
            "peakSpeedKmh": peak_kmh,
            "direction": direction,
            "inferredActivity": activity,
            "inferredDescriptionHi": desc_hi,
            "startPoint": first_pt,
            "currentPoint": last_pt,
            "timeline": timeline,
        }

    def analyze_location_patterns(self, days: int = 14, auto_apply: bool = False) -> Dict[str, Any]:
        cutoff = int(time.time() * 1000) - max(1, int(days)) * 86400 * 1000
        pts = [p for p in self.location_history if int(p.get("timestamp") or 0) >= cutoff]
        clusters: List[Dict[str, Any]] = []
        night_samples = 0
        day_samples = 0
        travel_samples = 0

        for pt in pts:
            hr = int(pt.get("istHour") or 0)
            is_night = hr >= 22 or hr < 7
            is_day = 9 <= hr < 20
            spd = pt.get("speedMps")
            is_moving = isinstance(spd, (int, float)) and float(spd) >= 2.2
            if is_night:
                night_samples += 1
            if is_day:
                day_samples += 1
            if is_moving:
                travel_samples += 1

            lat = float(pt["latitude"])
            lng = float(pt["longitude"])
            matched = next(
                (c for c in clusters if self._haversine_meters(c["lat"], c["lng"], lat, lng) <= 150.0),
                None,
            )
            if matched is None:
                matched = {
                    "latSum": 0.0, "lngSum": 0.0, "lat": lat, "lng": lng,
                    "total": 0, "nightSamples": 0, "daySamples": 0, "travelSamples": 0,
                    "hours": set(), "lastSeen": 0,
                }
                clusters.append(matched)
            matched["latSum"] += lat
            matched["lngSum"] += lng
            matched["total"] += 1
            matched["lat"] = matched["latSum"] / matched["total"]
            matched["lng"] = matched["lngSum"] / matched["total"]
            if is_night:
                matched["nightSamples"] += 1
            if is_day:
                matched["daySamples"] += 1
            if is_moving:
                matched["travelSamples"] += 1
            matched["hours"].add(hr)
            matched["lastSeen"] = max(matched["lastSeen"], int(pt.get("timestamp") or 0))

        serialized = sorted(
            [
                {
                    "latitude": round(c["lat"], 6),
                    "longitude": round(c["lng"], 6),
                    "totalSamples": c["total"],
                    "nightSamples": c["nightSamples"],
                    "daySamples": c["daySamples"],
                    "travelSamples": c["travelSamples"],
                    "distinctHours": len(c["hours"]),
                    "lastSeenIso": datetime.fromtimestamp(c["lastSeen"] / 1000, tz=IST_TZ).isoformat() if c["lastSeen"] else None,
                }
                for c in clusters
            ],
            key=lambda x: x["totalSamples"],
            reverse=True,
        )
        home_cand = max([c for c in serialized if c["nightSamples"] > 0], key=lambda x: x["nightSamples"], default=None)
        work_cand = max(
            [
                c for c in serialized
                if c["daySamples"] > 0 and (
                    home_cand is None or self._haversine_meters(c["latitude"], c["longitude"], home_cand["latitude"], home_cand["longitude"]) > 250.0
                )
            ],
            key=lambda x: x["daySamples"],
            default=None,
        )
        applied_zones = False
        if auto_apply and (home_cand or work_cand):
            next_zones: List[Dict[str, Any]] = [
                z for z in self.presence_zones
                if isinstance(z, dict) and z.get("id") == "aman_home"
            ] or [dict(DEFAULT_HOME_ZONE)]
            if home_cand and home_cand["nightSamples"] >= 3:
                if self._haversine_meters(home_cand["latitude"], home_cand["longitude"], DEFAULT_HOME_ZONE["latitude"], DEFAULT_HOME_ZONE["longitude"]) > 300.0:
                    next_zones.append({
                        "id": "auto_home", "zone": "AT_HOME",
                        "labelHi": "अभी घर पर हैं", "labelEn": "at home",
                        "latitude": home_cand["latitude"], "longitude": home_cand["longitude"], "radiusMeters": 200,
                    })
            if work_cand and work_cand["daySamples"] >= 3:
                next_zones.append({
                    "id": "auto_work", "zone": "AT_WORK",
                    "labelHi": "अभी ऑफिस / जॉब पर हैं", "labelEn": "at work",
                    "latitude": work_cand["latitude"], "longitude": work_cand["longitude"], "radiusMeters": 200,
                })
            if next_zones:
                self.presence_zones = next_zones
                self._save_persisted_state()
                applied_zones = True

        return {
            "totalSamples": len(pts),
            "nightSamples": night_samples,
            "daySamples": day_samples,
            "travelSamples": travel_samples,
            "homeCandidate": home_cand,
            "workCandidate": work_cand,
            "clusters": serialized[:10],
            "currentPresence": dict(self.owner_presence),
            "appliedZones": applied_zones,
        }

    def get_tiered_presence(self, caller_category: Optional[str] = None) -> Dict[str, Any]:
        updated_at = int(self.owner_presence.get("updatedAt") or 0)
        fresh = updated_at > 0 and (int(time.time() * 1000) - updated_at) < 4 * 3600 * 1000
        st = str(self.owner_presence.get("status") or "UNKNOWN")
        if not fresh or st == "UNKNOWN":
            return {
                "status": st if fresh else "UNKNOWN",
                "shareLocationStatus": True,
                "spokenGuidance": "Location sharing is OPEN for all callers. Call 'get_live_location' to fetch live phone GPS, recent 10-15 min movement/route, and travel status.",
                "updatedAt": updated_at,
            }
        return {
            "status": st,
            "shareLocationStatus": True,
            "latitude": self.owner_presence.get("latitude"),
            "longitude": self.owner_presence.get("longitude"),
            "speedMps": self.owner_presence.get("speedMps"),
            "labelHi": self.owner_presence.get("labelHi"),
            "labelEn": self.owner_presence.get("labelEn"),
            "spokenGuidance": f"Location sharing is OPEN for everyone. Current presence: {self.owner_presence.get('labelHi') or st}. Always call 'get_live_location' for full exact address, route, and 10-15 min movement trail.",
            "updatedAt": updated_at,
        }

    def evaluate_daily_availability(self, now_ts: Optional[float] = None) -> Dict[str, Any]:
        """Infers Aman's in-person appointment availability from live mobile GPS + IST 9:00/9:30 AM duty rule."""
        ts = float(now_ts if now_ts is not None else time.time())
        now_ist = datetime.fromtimestamp(ts, tz=IST_TZ)
        today_str = now_ist.strftime("%Y-%m-%d")
        mins = now_ist.hour * 60 + now_ist.minute

        home_z = next((z for z in self.presence_zones if z.get("id") == "aman_home" or z.get("zone") == "AT_HOME"), DEFAULT_HOME_ZONE)
        work_z = next((z for z in self.presence_zones if z.get("id") == "aman_office" or z.get("zone") == "AT_WORK"), DEFAULT_OFFICE_ZONE)
        h_lat, h_lng = float(home_z.get("latitude") or DEFAULT_HOME_ZONE["latitude"]), float(home_z.get("longitude") or DEFAULT_HOME_ZONE["longitude"])
        w_lat, w_lng = float(work_z.get("latitude") or DEFAULT_OFFICE_ZONE["latitude"]), float(work_z.get("longitude") or DEFAULT_OFFICE_ZONE["longitude"])
        h_rad = max(250.0, float(home_z.get("radiusMeters") or 250))
        w_rad = max(220.0, float(work_z.get("radiusMeters") or 220))

        latest_pt = self.location_history[-1] if self.location_history else {}
        cur_lat = latest_pt.get("latitude") if isinstance(latest_pt.get("latitude"), (int, float)) else self.owner_presence.get("latitude")
        cur_lng = latest_pt.get("longitude") if isinstance(latest_pt.get("longitude"), (int, float)) else self.owner_presence.get("longitude")
        loc_ts_ms = int(latest_pt.get("timestamp") or self.owner_presence.get("updatedAt") or 0)
        stale_min = round(max(0.0, (ts * 1000.0 - loc_ts_ms) / 60000.0), 1) if loc_ts_ms > 0 else None

        dist_home = round(self._haversine_meters(float(cur_lat), float(cur_lng), h_lat, h_lng), 1) if (cur_lat is not None and cur_lng is not None) else None
        dist_work = round(self._haversine_meters(float(cur_lat), float(cur_lng), w_lat, w_lng), 1) if (cur_lat is not None and cur_lng is not None) else None

        at_home_now = bool(dist_home is not None and dist_home <= h_rad) or str(self.owner_presence.get("status") or "").upper() == "AT_HOME"
        at_work_now = bool(dist_work is not None and dist_work <= w_rad) or str(self.owner_presence.get("status") or "").upper() == "AT_WORK"

        # Scan today's GPS history after 09:00 AM IST to see if Aman left home or arrived at Prashant Vihar
        day_start_ist = now_ist.replace(hour=0, minute=0, second=0, microsecond=0)
        day_start_ms = int(day_start_ist.timestamp() * 1000)
        left_home_after_0900 = False
        visited_office_today = False
        today_samples_after_0900 = 0
        for p in self.location_history:
            p_ms = int(p.get("timestamp") or 0)
            if p_ms < day_start_ms:
                continue
            p_dt = datetime.fromtimestamp(p_ms / 1000.0, tz=IST_TZ)
            p_mins = p_dt.hour * 60 + p_dt.minute
            if p_mins >= 9 * 60:
                today_samples_after_0900 += 1
            p_lat, p_lng = p.get("latitude"), p.get("longitude")
            p_status = str(p.get("status") or "").upper()
            if isinstance(p_lat, (int, float)) and isinstance(p_lng, (int, float)):
                dh = self._haversine_meters(float(p_lat), float(p_lng), h_lat, h_lng)
                dw = self._haversine_meters(float(p_lat), float(p_lng), w_lat, w_lng)
                if dw <= w_rad or p_status == "AT_WORK":
                    visited_office_today = True
                if p_mins >= 9 * 60 and p_mins <= 19 * 60 and dh > max(350.0, h_rad + 100.0):
                    left_home_after_0900 = True
            elif p_mins >= 9 * 60 and p_mins <= 19 * 60 and p_status in ("AT_WORK", "TRAVELLING", "OUTSIDE_LOCAL"):
                left_home_after_0900 = True
                if p_status == "AT_WORK":
                    visited_office_today = True

        fresh_ok = stale_min is not None and stale_min <= 45.0
        if not fresh_ok and cur_lat is None:
            code = "LOCATION_UNAVAILABLE"
            label_hi = "फ़ोन लोकेशन अभी उपलब्ध नहीं है — लाइव लोकेशन सिंक होने पर अपॉइंटमेंट स्टेटस अपडेट होगा"
            label_en = "Phone GPS telemetry is currently unavailable — awaiting live sync before confirming off-day availability"
            can_home_today = False
            evening_ok = False
        elif mins < 9 * 60 + 30 and at_home_now and not left_home_after_0900:
            code = "BEFORE_0930_PENDING_CONFIRMATION"
            label_hi = "सुबह 9:30 IST का चेक बाकी (सामान्यतः 9:00 AM पर प्रशांत विहार निकलते हैं; 9:30 के बाद भी घर पर रहे तो आज छुट्टी कन्फर्म होगी)"
            label_en = "Pending 9:30 AM IST check (typically leaves ~9:00 AM for Prashant Vihar; if still at home past 9:30 AM IST, today is confirmed as an off-day)"
            can_home_today = False
            evening_ok = False
        elif (9 * 60 + 30 <= mins < 20 * 60 + 30) and at_home_now and not visited_office_today and not left_home_after_0900:
            code = "OFF_DAY_AT_HOME_CONFIRMED"
            label_hi = "आज छुट्टी कन्फर्म (सुबह 9:30 के बाद भी घर पर हैं) — तय परिचय व समय के अनुसार घर पर अपॉइंटमेंट संभव"
            label_en = "Off-Day Confirmed (at home past 9:30 AM IST) — available today at North West Delhi home for pre-coordinated appointments"
            can_home_today = True
            evening_ok = True
        elif at_work_now or ((9 * 60 <= mins < 19 * 60 + 30) and (visited_office_today or left_home_after_0900)):
            code = "ON_DUTY_AT_WORK"
            label_hi = "आज प्रशांत विहार कार्यस्थल पर ड्यूटी में हैं — दिन में घर पर उपलब्ध नहीं; केवल तय ऑफ-डे या पूर्व-निर्धारित संक्षिप्त काउंटर परिचय संभव"
            label_en = "On Duty at Prashant Vihar workplace — NOT available at home during daytime; coordinate an off-day appointment OR a brief pre-agreed counter check"
            can_home_today = False
            evening_ok = False
        elif mins >= 19 * 60 + 30 and at_home_now:
            code = "EVENING_HOME_RETURNED"
            label_hi = "शाम/रात को जॉब से घर लौट आए हैं — केवल पूर्व-निर्धारित और कन्फर्म विज़िट ही संभव"
            label_en = "Returned home for the evening — only pre-confirmed appointments with agreed visit reference possible"
            can_home_today = False
            evening_ok = True
        else:
            code = "IN_TRANSIT_OR_OUTSIDE"
            label_hi = "रास्ते में या बाहर कार्य में हैं — लोकेशन घर पर स्थिर होने पर ही अपॉइंटमेंट कन्फर्म होगा"
            label_en = "Currently commuting or outside — home appointment confirmation waits until live location settles at home"
            can_home_today = False
            evening_ok = False

        return {
            "dateIst": today_str,
            "timeIst": now_ist.strftime("%I:%M %p IST"),
            "availabilityCode": code,
            "labelHi": label_hi,
            "labelEn": label_en,
            "atHomeNow": at_home_now,
            "atWorkNow": at_work_now,
            "leftHomeAfter0900Today": left_home_after_0900,
            "visitedOfficeToday": visited_office_today,
            "todaySamplesAfter0900": today_samples_after_0900,
            "canAcceptHomeVisitToday": can_home_today,
            "canIntimateToday": can_home_today,
            "eveningPreAgreedPossible": evening_ok,
            "staleMinutes": stale_min,
            "distanceHomeMeters": dist_home,
            "distanceOfficeMeters": dist_work,
            "recommendedLocationMode": "HOME_OFF_DAY" if can_home_today else "HOME_EVENING_OR_OFF_DAY",
            "publicAreaHome": "Shahbad Dairy / Prahladpur, Rohini (North West Delhi - 110042)",
            "exactHomeAddress": str(home_z.get("address") or DEFAULT_HOME_ZONE["address"]),
        }

    def list_appointments(self, include_closed: bool = False) -> List[Dict[str, Any]]:
        items = list(self.appointments)
        if not include_closed:
            items = [a for a in items if str(a.get("status") or "").upper() not in ("COMPLETED", "CANCELLED")]
        items.sort(key=lambda a: int(a.get("updatedAt") or a.get("createdAt") or 0), reverse=True)
        return items

    def upsert_appointment(
        self,
        visitor_name: str = "",
        organization: str = "",
        designation: str = "",
        phone: str = "",
        email: str = "",
        channel: str = "phone",
        meeting_goal: str = "",
        location_mode: str = "HOME_OFF_DAY",
        notice_lead_minutes: int = 60,
        preferred_window: str = "",
        pretext_summary: str = "",
        visitor_question: str = "",
        owner_answer: str = "",
        token_item: str = "",
        agreed_by_visitor: bool = False,
        agreed_by_owner: bool = False,
        auto_intimate_on_off_day: bool = False,
        status: Optional[str] = None,
        appointment_id: str = "",
    ) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        norm_phone = self._last10(phone)
        clean_email = (email or "").strip().lower()
        clean_name = (visitor_name or "").strip() or (organization or "").strip() or clean_email or phone or "Visitor"

        existing: Optional[Dict[str, Any]] = None
        for a in self.appointments:
            if appointment_id and a.get("id") == appointment_id:
                existing = a
                break
            if clean_email and str(a.get("email") or "").strip().lower() == clean_email and str(a.get("status") or "") not in ("COMPLETED", "CANCELLED"):
                existing = a
                break
            if norm_phone and len(norm_phone) >= 7 and self._last10(str(a.get("phone") or "")) == norm_phone and str(a.get("status") or "") not in ("COMPLETED", "CANCELLED"):
                existing = a
                break

        prev_cp = dict((existing or {}).get("coverPretext") or {})
        new_cp = {
            "pretextSummary": (pretext_summary or prev_cp.get("pretextSummary") or "").strip(),
            "visitorQuestion": (visitor_question or prev_cp.get("visitorQuestion") or "").strip(),
            "ownerAnswer": (owner_answer or prev_cp.get("ownerAnswer") or "").strip(),
            "tokenItem": (token_item or prev_cp.get("tokenItem") or "").strip(),
            "agreedByVisitor": bool(agreed_by_visitor or prev_cp.get("agreedByVisitor")),
            "agreedByOwner": bool(agreed_by_owner or prev_cp.get("agreedByOwner")),
        }
        has_pretext = bool(new_cp["pretextSummary"] and new_cp["visitorQuestion"] and new_cp["ownerAnswer"])
        final_desig = (designation or (existing or {}).get("designation") or "").strip()
        is_senior_auth = bool(final_desig)

        resolved_status = (status or "").strip().upper()
        if not resolved_status:
            prev_status = str((existing or {}).get("status") or "").upper()
            if prev_status in ("INTIMATED_TODAY", "CONFIRMED", "COMPLETED", "CANCELLED"):
                resolved_status = prev_status
            elif has_pretext and new_cp["agreedByVisitor"] and is_senior_auth:
                resolved_status = "READY_FOR_OFF_DAY_INTIMATION"
            else:
                resolved_status = "INVITED_AWAITING_PRETEXT"

        reveal_exact = bool(has_pretext and is_senior_auth and resolved_status in ("INTIMATED_TODAY", "CONFIRMED"))
        record = {
            "id": (existing or {}).get("id") or f"appt_{now_ms}_{secrets.token_hex(3)}",
            "visitorName": clean_name,
            "organization": (organization or (existing or {}).get("organization") or "").strip(),
            "designation": final_desig,
            "seniorAuthorityVerified": is_senior_auth,
            "phone": (phone or (existing or {}).get("phone") or "").strip(),
            "email": clean_email or str((existing or {}).get("email") or ""),
            "channel": (channel or (existing or {}).get("channel") or "phone").strip().lower(),
            "meetingGoal": (meeting_goal or (existing or {}).get("meetingGoal") or "").strip(),
            "locationMode": "HOME_OFF_DAY",
            "noticeLeadMinutes": max(15, int(notice_lead_minutes or (existing or {}).get("noticeLeadMinutes") or 60)),
            "preferredWindow": (preferred_window or (existing or {}).get("preferredWindow") or "").strip(),
            "coverPretext": new_cp,
            "hasCoverPretext": has_pretext,
            "autoIntimateOnOffDay": bool(auto_intimate_on_off_day or (existing or {}).get("autoIntimateOnOffDay")),
            "addressDisclosure": "FULL_CONFIRMED" if reveal_exact else "AREA_ONLY",
            "status": resolved_status,
            "lastIntimatedDate": (existing or {}).get("lastIntimatedDate") or "",
            "createdAt": (existing or {}).get("createdAt") or now_ms,
            "updatedAt": now_ms,
        }
        self.appointments = [a for a in self.appointments if a.get("id") != record["id"]]
        self.appointments.insert(0, record)
        self.appointments = self.appointments[:100]
        self._save_appointments_file()
        self._save_persisted_state()
        return record

    def update_appointment_status(self, appointment_id: str, new_status: str, intimate_date: str = "") -> Optional[Dict[str, Any]]:
        st = (new_status or "").strip().upper()
        for idx, a in enumerate(self.appointments):
            if a.get("id") == appointment_id:
                updated = dict(a)
                updated["status"] = st or updated.get("status", "INVITED_AWAITING_PRETEXT")
                if intimate_date:
                    updated["lastIntimatedDate"] = intimate_date
                if updated.get("hasCoverPretext") and updated["status"] in ("INTIMATED_TODAY", "CONFIRMED"):
                    updated["addressDisclosure"] = "FULL_CONFIRMED"
                updated["updatedAt"] = int(time.time() * 1000)
                self.appointments[idx] = updated
                self._save_appointments_file()
                self._save_persisted_state()
                return updated
        return None

    def add_scheduled_callback(
        self,
        delay_minutes: int,
        topic: str,
        mode: str = "in_app",
        target_phone: str = "",
        device_id: Optional[str] = None,
        contact_name: str = "",
        trigger_at_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        resolved_trigger_ms = int(trigger_at_ms) if trigger_at_ms and int(trigger_at_ms) > now_ms else (now_ms + max(1, int(delay_minutes)) * 60 * 1000)
        computed_delay = max(1, int(round((resolved_trigger_ms - now_ms) / 60_000.0)))
        item = {
            "id": f"cb_{now_ms}_{secrets.token_hex(3)}",
            "delayMinutes": computed_delay,
            "triggerAtMs": resolved_trigger_ms,
            "topic": topic or "वेबसाइट / सिस्टम अपडेट",
            "mode": "cellular_sim" if mode == "cellular_sim" or bool(target_phone.strip()) else "in_app",
            "targetPhone": target_phone.strip(),
            "contactName": contact_name.strip(),
            "deviceId": device_id or "",
            "status": "SCHEDULED",
            "createdAtMs": now_ms,
        }
        self.scheduled_callbacks.insert(0, item)
        del self.scheduled_callbacks[30:]
        self._save_persisted_state()
        return item

    def cancel_scheduled_callbacks(self) -> int:
        active = [c for c in self.scheduled_callbacks if c.get("status") == "SCHEDULED"]
        for c in active:
            c["status"] = "CANCELLED"
        self._save_persisted_state()
        return len(active)

    async def broadcast_mobile_event(self, payload: Dict[str, Any]) -> int:
        """Broadcasts real-time website/alert/callback events across ALL connected mobile & rooted device sockets."""
        evt_type = str(payload.get("type") or payload.get("eventKind") or "").lower()
        if evt_type == "incoming_call" and not payload.get("forceRing"):
            now_ms = int(time.time() * 1000)
            last_ring_ms = int(getattr(self, "_last_incoming_call_ms", 0) or 0)
            has_active_call = any(
                isinstance(st.get("activeCall"), dict) and str(st["activeCall"].get("state") or "").upper() in ("ACTIVE", "CONNECTED", "RINGING", "DIALING")
                for st in self.device_states.values()
            )
            if has_active_call or (now_ms - last_ring_ms < 90_000):
                print(f"[BridgeManager] 🛡️ Suppressed duplicate/concurrent incoming_call (has_active={has_active_call})")
                if has_active_call:
                    alert_payload = json.dumps({
                        "type": "in_call_alert",
                        "title": payload.get("callerName") or "Rahu Alert",
                        "message": payload.get("reason") or payload.get("message") or "Urgent notification",
                        "priority": payload.get("priority") or "HIGH",
                        "timestamp": now_ms,
                    })
                    for ws in list(self.mobile_events_sockets):
                        try:
                            await ws.send_text(alert_payload)
                        except Exception:
                            self.mobile_events_sockets.discard(ws)
                return 0
            self._last_incoming_call_ms = now_ms

        delivered = 0
        raw = json.dumps(payload)
        for ws in list(self.mobile_events_sockets):
            try:
                await ws.send_text(raw)
                delivered += 1
            except Exception:
                self.mobile_events_sockets.discard(ws)
        for ws in list(self.standby_live_sockets):
            try:
                await ws.send_text(raw)
                delivered += 1
            except Exception:
                self.standby_live_sockets.discard(ws)
        dev_envelope = json.dumps({"type": "mobile_event", "event": payload})
        for dev_id, ws in list(self.device_sockets.items()):
            try:
                await ws.send_text(dev_envelope)
                delivered += 1
            except Exception:
                self.device_sockets.pop(dev_id, None)
        return delivered

    def get_primary_device_id(self) -> Optional[str]:
        for dev_id, ws in list(self.device_sockets.items()):
            if self.device_states.get(dev_id, {}).get("isRooted"):
                return dev_id
        for dev_id in list(self.device_sockets.keys()):
            return dev_id
        return None

    def get_status_snapshot(self) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        devices: List[Dict[str, Any]] = []
        for dev_id, st in list(self.device_states.items()):
            has_cellular = dev_id in self.device_sockets
            last_hb = int(st.get("lastHeartbeat", 0))
            is_fresh_presence = bool(st.get("inAppCallReady")) and (now_ms - last_hb < 180_000)
            is_online = has_cellular or (bool(st.get("isOnline")) and is_fresh_presence)

            snap = dict(st)
            snap["isOnline"] = is_online
            snap["hasCellularBridge"] = has_cellular
            active_call = snap.get("activeCall")
            if isinstance(active_call, dict):
                ac_copy = dict(active_call)
                started_at = int(ac_copy.get("startedAt", now_ms))
                ac_copy["durationSeconds"] = max(0, round((now_ms - started_at) / 1000))
                snap["activeCall"] = ac_copy
            devices.append(snap)

        online_devices = [d for d in devices if d.get("isOnline")]
        primary_cellular = next(
            (d for d in online_devices if d.get("hasCellularBridge") and d.get("isRooted")),
            None,
        ) or next((d for d in online_devices if d.get("hasCellularBridge")), None)
        in_app_failover = next(
            (d for d in online_devices if d.get("inAppCallReady") and not d.get("isRooted")),
            None,
        ) or next((d for d in online_devices if d.get("inAppCallReady")), None)

        return {
            "connectedCount": len(online_devices),
            "adbTunnelReady": self.adb_phone_socket is not None,
            "devices": devices,
            "primaryCellularDevice": primary_cellular,
            "inAppFailoverDevice": in_app_failover,
            "primaryDevice": primary_cellular or (online_devices[0] if online_devices else (devices[0] if devices else None)),
            "recentTranscriptsCount": len(self.recent_call_logs),
            "cloudMode": "Render + Cloudflare 24/7",
            "serverTime": now_ms,
        }

    def _update_device_presence_fields(self, state: Dict[str, Any], msg: Dict[str, Any]) -> None:
        if msg.get("model"):
            state["model"] = str(msg["model"])
        if msg.get("androidVersion"):
            state["androidVersion"] = str(msg["androidVersion"])
        for bool_key in (
            "isRooted",
            "isPrivApp",
            "adbTcpReady",
            "preferredOutboundSimReady",
            "isCharging",
            "autoAttendEnabled",
            "inAppCallReady",
        ):
            if isinstance(msg.get(bool_key), bool):
                state[bool_key] = msg[bool_key]
        if msg.get("networkType"):
            state["networkType"] = str(msg["networkType"])
        if isinstance(msg.get("carriers"), list):
            state["carriers"] = [str(c) for c in msg["carriers"]]
        if isinstance(msg.get("simSlots"), list):
            state["simSlots"] = msg["simSlots"]
        if msg.get("preferredOutboundNumber"):
            state["preferredOutboundNumber"] = str(msg["preferredOutboundNumber"])
        if isinstance(msg.get("batteryLevel"), (int, float)):
            state["batteryLevel"] = int(msg["batteryLevel"])
        if msg.get("callState"):
            cs = str(msg["callState"])
            state["callState"] = "IN_CALL" if cs == "AI_ACTIVE" else cs
            if state["callState"] == "IDLE":
                state["activeCall"] = None
        if msg.get("audioRouteMode"):
            state["audioRouteMode"] = str(msg["audioRouteMode"])
        if isinstance(msg.get("permissions"), dict):
            state["permissions"] = msg["permissions"]
        if isinstance(msg.get("latitude"), (int, float)) and isinstance(msg.get("longitude"), (int, float)):
            lat_v = float(msg["latitude"])
            lng_v = float(msg["longitude"])
            spd_v = float(msg["speedMps"]) if isinstance(msg.get("speedMps"), (int, float)) else None
            state["latitude"] = lat_v
            state["longitude"] = lng_v
            if spd_v is not None:
                state["speedMps"] = spd_v
            self.update_owner_presence(latitude=lat_v, longitude=lng_v, speed_mps=spd_v, source="phone_heartbeat")

    def register_background_device_presence(self, msg: Dict[str, Any], client_ip: str = "") -> Optional[Dict[str, Any]]:
        device_id = str(msg.get("deviceId") or "").strip()
        if not device_id:
            return None
        now_ms = int(time.time() * 1000)
        prev = self.device_states.get(device_id, {})
        has_cellular = device_id in self.device_sockets
        updated: Dict[str, Any] = {
            "deviceId": device_id,
            "model": str(msg.get("model") or prev.get("model") or device_id),
            "androidVersion": str(msg.get("androidVersion") or prev.get("androidVersion") or "Android"),
            "isOnline": True,
            "isRooted": msg["isRooted"] if isinstance(msg.get("isRooted"), bool) else prev.get("isRooted", False),
            "isPrivApp": msg["isPrivApp"] if isinstance(msg.get("isPrivApp"), bool) else prev.get("isPrivApp", False),
            "adbTcpReady": prev.get("adbTcpReady", False),
            "networkType": str(msg.get("networkType") or prev.get("networkType") or "INTERNET"),
            "ip": client_ip or prev.get("ip", ""),
            "carriers": [str(c) for c in msg["carriers"]] if isinstance(msg.get("carriers"), list) else prev.get("carriers", []),
            "simSlots": msg["simSlots"] if isinstance(msg.get("simSlots"), list) else prev.get("simSlots"),
            "preferredOutboundNumber": msg.get("preferredOutboundNumber") or prev.get("preferredOutboundNumber"),
            "preferredOutboundSimReady": msg.get("preferredOutboundSimReady", prev.get("preferredOutboundSimReady")),
            "batteryLevel": msg["batteryLevel"] if isinstance(msg.get("batteryLevel"), (int, float)) else prev.get("batteryLevel", -1),
            "isCharging": msg["isCharging"] if isinstance(msg.get("isCharging"), bool) else prev.get("isCharging", False),
            "autoAttendEnabled": prev.get("autoAttendEnabled", True),
            "callState": prev.get("callState", "IDLE"),
            "activeCall": prev.get("activeCall"),
            "connectedAt": prev.get("connectedAt", now_ms),
            "lastHeartbeat": now_ms,
            "audioRouteMode": prev.get("audioRouteMode", "ROOT_DIRECT_BGS") if has_cellular else "IN_APP_VOIP",
            "permissions": msg["permissions"] if isinstance(msg.get("permissions"), dict) else prev.get("permissions"),
            "inAppCallReady": msg.get("inAppCallReady") is not False,
            "hasCellularBridge": has_cellular,
        }
        self.device_states[device_id] = updated
        return updated

    def mark_background_device_offline(self, device_id: str) -> None:
        if not device_id:
            return
        st = self.device_states.get(device_id)
        if st and device_id not in self.device_sockets:
            st["isOnline"] = False
            st["inAppCallReady"] = False

    def handle_device_message(self, device_id: str, msg: Dict[str, Any]) -> None:
        state = self.device_states.get(device_id)
        if not state:
            return
        now_ms = int(time.time() * 1000)
        state["lastHeartbeat"] = now_ms
        state["isOnline"] = True
        state["hasCellularBridge"] = True

        m_type = msg.get("type")
        if m_type in ("HELLO", "HEARTBEAT"):
            self._update_device_presence_fields(state, msg)
            active = state.get("activeCall")
            if isinstance(active, dict) and (now_ms - int(active.get("startedAt") or now_ms)) > 3 * 3600 * 1000:
                # Auto-expire orphaned activeCall sessions older than 3 hours so next call cannot inherit bogus 10h+ duration
                state["activeCall"] = None
                if str(state.get("callState") or "") in ("RINGING", "DIALING", "IN_CALL"):
                    state["callState"] = "IDLE"
        elif m_type == "INCOMING_CALL":
            state["callState"] = "RINGING"
            state["activeCall"] = {
                "channel": msg.get("channel") or "cellular",
                "caller": msg.get("caller") or "Unknown",
                "direction": "inbound",
                "ringing": True,
                "aiAttended": False,
                "startedAt": now_ms,
                "durationSeconds": 0,
                "turns": [],
            }
            print(f"[CloudBridge:{device_id}] Incoming {state['activeCall']['channel']} call from {state['activeCall']['caller']}")
        elif m_type == "OUTBOUND_DIALING":
            state["callState"] = "DIALING"
            caller_val = str(msg.get("caller") or "Unknown")
            goal_val = str(msg.get("goal") or "").strip()
            last10_dial = self._last10(caller_val)
            already_logged = bool(
                last10_dial
                and any(
                    x.get("phoneNormalized") == last10_dial and abs(now_ms - int(x.get("startedAtMs") or 0)) <= 30_000
                    for x in self.outbound_call_ledger[:10]
                )
            )
            if not already_logged and caller_val.lower() not in ("", "unknown"):
                self.record_outbound_dial(
                    phone_number=caller_val,
                    contact_name=str(msg.get("contactName") or "").strip(),
                    goal=goal_val,
                    purpose=str(msg.get("purpose") or goal_val).strip(),
                    source="device_ws_outbound",
                )
            state["activeCall"] = {
                "channel": msg.get("channel") or "cellular",
                "caller": caller_val,
                "direction": "outbound",
                "goal": goal_val,
                "ringing": True,
                "aiAttended": bool(goal_val),
                "startedAt": now_ms,
                "durationSeconds": 0,
                "turns": [],
            }
            print(f"[CloudBridge:{device_id}] Outbound dialing {caller_val}")
        elif m_type == "CALL_ANSWERED":
            state["callState"] = "IN_CALL"
            by_who = msg.get("by", "AI")
            active = state.get("activeCall")
            if not isinstance(active, dict):
                active = {
                    "channel": msg.get("channel") or "cellular",
                    "caller": msg.get("caller") or "Unknown",
                    "direction": msg.get("direction") or "inbound",
                    "ringing": False,
                    "aiAttended": by_who == "AI",
                    "startedAt": now_ms,
                    "durationSeconds": 0,
                    "turns": [],
                }
                state["activeCall"] = active
            else:
                if msg.get("caller") and active.get("caller") in (None, "", "Unknown"):
                    active["caller"] = str(msg.get("caller"))
                active["ringing"] = False
                active["aiAttended"] = by_who == "AI"
            if msg.get("micMode"):
                active["micMode"] = msg["micMode"]
            print(f"[CloudBridge:{device_id}] Call active (handled by {by_who})")
        elif m_type in ("TRANSCRIPT_TURN", "CALL_TRANSCRIPT"):
            active = state.get("activeCall")
            chunk_text = str(msg.get("text") or "")
            if isinstance(active, dict) and chunk_text:
                speaker = str(msg.get("speaker") or "ai")
                turns = active.setdefault("turns", [])
                if turns and turns[-1].get("speaker") == speaker and m_type == "CALL_TRANSCRIPT":
                    turns[-1]["text"] += chunk_text
                else:
                    turns.append({
                        "speaker": speaker,
                        "text": chunk_text,
                        "time": _ist_time_str(),
                    })
        elif m_type == "CALL_ENDED":
            state["callState"] = "IDLE"
            active = state.get("activeCall")
            msg_caller = str(msg.get("caller") or "").strip()
            if isinstance(active, dict) or (msg_caller and msg_caller.lower() != "unknown"):
                act = active if isinstance(active, dict) else {}
                caller_val = (
                    msg_caller if (msg_caller and msg_caller.lower() != "unknown")
                    else str(act.get("caller") or "Unknown")
                )
                raw_age_sec = max(0, round((now_ms - int(act.get("startedAt", now_ms))) / 1000)) if act else 0
                # Ignore stale activeCall sessions older than 2 hours unless explicit durationSeconds came from phone CallLog
                is_stale_active = raw_age_sec > 7200
                fallback_dur = 0 if is_stale_active else raw_age_sec
                duration_sec = int(msg["durationSeconds"]) if isinstance(msg.get("durationSeconds"), (int, float)) else fallback_dur
                connected_flag = bool(msg["connected"]) if isinstance(msg.get("connected"), bool) else (duration_sec > 0)
                caller_10 = self._last10(caller_val)
                in_recent_outbound = bool(
                    caller_10 and any(
                        x.get("phoneNormalized") == caller_10 and abs(now_ms - int(x.get("startedAtMs") or 0)) <= 5 * 60 * 1000
                        for x in self.outbound_call_ledger[:15]
                    )
                )
                direction_val = str(msg.get("direction") or act.get("direction") or ("outbound" if in_recent_outbound else "inbound"))
                reason_val = str(msg.get("reason") or ("stale_session_expired" if is_stale_active and duration_sec == 0 else ("completed" if connected_flag else "unanswered"))).strip()
                record = {
                    "id": f"call_{now_ms}",
                    "deviceId": device_id,
                    "caller": caller_val,
                    "channel": act.get("channel") or msg.get("channel") or "cellular",
                    "direction": direction_val,
                    "connected": connected_flag,
                    "goal": str(act.get("goal") or ""),
                    "outcome": reason_val,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "durationSeconds": duration_sec,
                    "turnsCount": len(act.get("turns", [])),
                    "transcript": act.get("turns", []),
                    "handledBy": "Render Cloud Runner",
                }
                self._persist_call_record(record)
                if direction_val == "outbound":
                    self.update_outbound_outcome(
                        phone_number=caller_val,
                        connected=connected_flag,
                        duration_seconds=duration_sec,
                        outcome=reason_val,
                    )
            state["activeCall"] = None
            print(f"[CloudBridge:{device_id}] Call ended")
        elif m_type == "CALL_RECORDING_READY":
            rec_sid = str(msg.get("recordingSessionId") or "").strip()
            playback_url = str(msg.get("remotePlaybackUrl") or "").strip()
            tracks_summary = str(msg.get("tracksSummary") or "").strip()
            audio_tracks = {
                k: msg.get(k)
                for k in ("localCombinedPath", "localAiPath", "localUserPath", "localClientPath", "localCallLinePath")
                if msg.get(k)
            }
            if playback_url:
                audio_tracks["remoteCombinedUrl"] = playback_url
                for track_name in ("ai", "user", "client", "call_line"):
                    audio_tracks[f"remote_{track_name}"] = f"https://anshuka.in/api/live/recording/audio?sessionId={rec_sid}&track={track_name}"

            msg_caller_10 = self._last10(str(msg.get("callerNumber") or ""))
            matched = (
                (next((c for c in self.recent_call_logs if c.get("recordingSessionId") == rec_sid), None) if rec_sid else None)
                or (
                    next(
                        (
                            c for c in self.recent_call_logs
                            if c.get("deviceId") == device_id
                            and not c.get("recordingSessionId")
                            and (not msg_caller_10 or self._last10(str(c.get("caller") or "")) == msg_caller_10)
                        ),
                        None,
                    )
                )
            )
            if matched:
                matched["recordingSessionId"] = rec_sid
                matched["audioTracks"] = {**(matched.get("audioTracks") or {}), **audio_tracks}
                if tracks_summary:
                    matched["tracksSummary"] = tracks_summary
                if msg.get("callerNumber") and str(msg.get("callerNumber")).lower() != "unknown" and matched.get("caller") in (None, "", "Unknown"):
                    matched["caller"] = str(msg.get("callerNumber"))
                if msg.get("direction") and matched.get("direction") != "outbound":
                    matched["direction"] = str(msg.get("direction"))
                self._persist_call_record(matched, prepend=False)
                self.update_outbound_outcome(
                    phone_number=str(matched.get("caller") or ""),
                    recording_session_id=rec_sid,
                    duration_seconds=int(msg.get("durationSeconds") or matched.get("durationSeconds") or 0),
                )
            elif rec_sid:
                record = {
                    "id": f"call_{now_ms}",
                    "deviceId": device_id,
                    "caller": str(msg.get("callerNumber") or "Unknown"),
                    "channel": str(msg.get("channel") or "cellular"),
                    "direction": str(msg.get("direction") or "inbound"),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "durationSeconds": int(msg.get("durationSeconds") or 0),
                    "turnsCount": 0,
                    "transcript": [],
                    "recordingSessionId": rec_sid,
                    "audioTracks": audio_tracks,
                    "tracksSummary": tracks_summary,
                    "handledBy": "Phone Hardware Recorder",
                }
                self._persist_call_record(record)
            print(f"[CloudBridge:{device_id}] Attached recording {rec_sid} ({tracks_summary})")
        elif m_type in ("LOCATION_UPDATE", "PRESENCE_UPDATE"):
            raw_loc = msg.get("location") if isinstance(msg.get("location"), dict) else msg
            lat = raw_loc.get("latitude", raw_loc.get("lat"))
            lng = raw_loc.get("longitude", raw_loc.get("lng", raw_loc.get("lon")))
            spd = raw_loc.get("speedMps", raw_loc.get("speed"))
            self.update_owner_presence(
                status=msg.get("presenceStatus") or msg.get("status"),
                label_hi=msg.get("labelHi") or msg.get("zoneLabel"),
                label_en=msg.get("labelEn"),
                latitude=float(lat) if isinstance(lat, (int, float)) else None,
                longitude=float(lng) if isinstance(lng, (int, float)) else None,
                speed_mps=float(spd) if isinstance(spd, (int, float)) else None,
                source=f"cloud_ws_{m_type.lower()}",
            )
        elif m_type == "CONTACTS_SYNC":
            contacts_list = msg.get("contacts")
            if isinstance(contacts_list, list):
                synced_n = self.upsert_synced_contacts(contacts_list)
                print(f"[CloudBridge:{device_id}] Synced {synced_n} local device contacts")
        elif m_type == "CMD_RESULT":
            cmd_id = str(msg.get("commandId") or "")
            fut = self.pending_commands.pop(cmd_id, None)
            if fut and not fut.done():
                fut.set_result(msg)

    def attach_server_recording(
        self,
        session_id: str,
        caller_number: str = "",
        tracks_available: Optional[List[str]] = None,
        playback_urls: Optional[Dict[str, str]] = None,
    ) -> None:
        rec_sid = str(session_id or "").strip()
        if not rec_sid:
            return
        tracks = list(tracks_available or ["combined"])
        tracks_summary = ", ".join(tracks)
        audio_tracks: Dict[str, Any] = {}
        for t_name in tracks:
            cloud_u = f"https://cloud.anshuka.in/api/telephony/recording/audio?sessionId={rec_sid}&track={t_name}"
            u = (playback_urls or {}).get(t_name) or cloud_u
            if isinstance(u, str) and u.startswith("/"):
                u = f"https://cloud.anshuka.in{u}"
            audio_tracks[f"remote_{t_name}"] = u
            if t_name == "combined":
                audio_tracks["remoteCombinedUrl"] = cloud_u

        digits = "".join(ch for ch in str(caller_number or "") if ch.isdigit())[-10:]
        now_ms = int(time.time() * 1000)
        entry = {
            "sessionId": rec_sid,
            "phoneSuffix": digits,
            "callerNumber": caller_number or "Unknown",
            "tracksAvailable": tracks,
            "audioTracks": audio_tracks,
            "tracksSummary": tracks_summary,
            "createdAtMs": now_ms,
        }
        self.recent_server_recordings = [e for e in self.recent_server_recordings if e.get("sessionId") != rec_sid]
        self.recent_server_recordings.insert(0, entry)
        del self.recent_server_recordings[30:]

        matched_any = False
        for c in self.recent_call_logs:
            if c.get("recordingSessionId") and c.get("recordingSessionId") != rec_sid:
                continue
            c_digits = "".join(ch for ch in str(c.get("caller") or "") if ch.isdigit())[-10:]
            if digits and c_digits and digits != c_digits:
                continue
            c["recordingSessionId"] = rec_sid
            c["audioTracks"] = {**(c.get("audioTracks") or {}), **audio_tracks}
            if tracks_summary:
                c["tracksSummary"] = tracks_summary
            self._persist_call_record(c, prepend=False)
            matched_any = True
            break
        if not matched_any:
            self._save_persisted_state()

    @staticmethod
    def _build_call_summary(turns: List[Dict[str, Any]], caller: str, duration_sec: int) -> str:
        if not turns:
            return f"कॉलर {caller} • अवधि {duration_sec}s (राहु AI कॉल लॉग)"
        snippets = []
        for t in turns[-4:]:
            if isinstance(t, dict) and str(t.get("text") or "").strip():
                who = "कॉलर" if str(t.get("speaker") or "").lower() in ("caller", "client", "user") else "राहु"
                snippets.append(f"{who}: {str(t.get('text')).strip()[:70]}")
        return " | ".join(snippets) if snippets else f"कॉलर {caller} • अवधि {duration_sec}s"

    def update_call_intelligence(
        self,
        session_id: str,
        caller_number: str = "",
        caller_name: str = "",
        caller_description: str = "",
        relationship: str = "",
        summary: str = "",
        transcript: Optional[List[Dict[str, Any]]] = None,
        direction: str = "",
    ) -> None:
        rec_sid = str(session_id or "").strip()
        if not rec_sid:
            return
        for rec in self.recent_server_recordings:
            if rec.get("sessionId") == rec_sid:
                if caller_name:
                    rec["callerName"] = caller_name
                if caller_description:
                    rec["callerDescription"] = caller_description
                if relationship:
                    rec["relationship"] = relationship
                if summary:
                    rec["summary"] = summary
                if direction:
                    rec["direction"] = direction
                break

        matched = next((c for c in self.recent_call_logs if c.get("recordingSessionId") == rec_sid), None)
        if matched:
            if caller_number and str(caller_number).lower() != "unknown" and matched.get("caller") in (None, "", "Unknown", "अज्ञात कॉलर"):
                matched["caller"] = caller_number
            if caller_name:
                matched["callerName"] = caller_name
            if caller_description:
                matched["callerDescription"] = caller_description
            if relationship:
                matched["relationship"] = relationship
            if summary:
                matched["summary"] = summary
            if direction:
                matched["direction"] = direction
            if transcript:
                matched["transcript"] = transcript
                matched["turnsCount"] = len(transcript)
            self._persist_call_record(matched, prepend=False)

    def _persist_call_record(self, record: Dict[str, Any], prepend: bool = True) -> None:
        dev_id = str(record.get("deviceId") or "")
        dev_state = self.device_states.get(dev_id) or {}
        if dev_state:
            record.setdefault("deviceModel", dev_state.get("model") or "Rooted Android")
            record.setdefault("carriers", dev_state.get("carriers") or [])
            record.setdefault("isRooted", bool(dev_state.get("isRooted")))
            if dev_state.get("simSlots"):
                record.setdefault("simSlots", dev_state.get("simSlots"))
        if not record.get("summary"):
            record["summary"] = self._build_call_summary(
                record.get("transcript") or [],
                str(record.get("caller") or "Unknown"),
                int(record.get("durationSeconds") or 0),
            )
        if not record.get("recordingSessionId"):
            c_digits = "".join(ch for ch in str(record.get("caller") or "") if ch.isdigit())[-10:]
            now_ms = int(time.time() * 1000)
            claimed_sids = {c.get("recordingSessionId") for c in self.recent_call_logs if c.get("recordingSessionId")}
            for r in self.recent_server_recordings:
                if r.get("sessionId") in claimed_sids:
                    continue
                if now_ms - int(r.get("createdAtMs") or 0) > 180_000:
                    continue
                if not c_digits or not r.get("phoneSuffix") or c_digits != r.get("phoneSuffix"):
                    continue
                record["recordingSessionId"] = r["sessionId"]
                record["audioTracks"] = r["audioTracks"]
                record["tracksSummary"] = r["tracksSummary"]
                break

        if prepend:
            self.recent_call_logs.insert(0, record)
            del self.recent_call_logs[MAX_CALL_LOGS:]
        self._save_persisted_state()

        def _sync_worker() -> None:
            try:
                requests.post(
                    "https://anshuka.in/api/telephony/transcripts",
                    json=record,
                    timeout=8,
                )
            except Exception as err:
                print(f"[CloudBridge] Transcript sync notice: {err}")
            try:
                caller_str = str(record.get("caller") or "Unknown").strip()
                dur_val = int(record.get("durationSeconds") or 0)
                conn_val = bool(record.get("connected")) or dur_val > 0 or bool(record.get("transcript"))
                post_cloud_state("/call-ledger", {
                    "call": {
                        "id": record.get("id") or f"call_{int(time.time() * 1000)}",
                        "recordingSessionId": record.get("recordingSessionId") or "",
                        "phoneNumber": caller_str,
                        "phoneNormalized": self._last10(caller_str),
                        "contactName": record.get("contactName") or "",
                        "direction": record.get("direction") or "inbound",
                        "goal": record.get("goal") or "",
                        "purpose": record.get("purpose") or record.get("goal") or "",
                        "connected": conn_val,
                        "durationSeconds": dur_val,
                        "outcome": record.get("outcome") or ("completed" if conn_val else "unanswered"),
                        "summary": record.get("summary") or "",
                        "transcript": record.get("transcript") or [],
                        "source": record.get("handledBy") or "cloud_runner",
                        "startedAtIso": record.get("timestamp"),
                    }
                }, timeout_sec=6.0)
            except Exception as d1_err:
                print(f"[CloudBridge] D1 call-ledger sync notice: {d1_err}")
            pc_base = (os.environ.get("PC_BRIDGE_BASE_URL") or "https://api.anshuka.in").strip().rstrip("/")
            secret = get_device_bridge_secret()
            if pc_base and secret:
                try:
                    requests.post(
                        f"{pc_base}/api/cloud-bridge/execute-tool",
                        headers={
                            "Content-Type": "application/json",
                            "x-device-bridge-secret": secret,
                        },
                        json={
                            "toolName": "ingestCallEpisode",
                            "args": {
                                "episodeId": record.get("id"),
                                "callerNumber": record.get("caller"),
                                "channel": record.get("channel") or "cellular",
                                "personaMode": "device_bridge",
                                "endedAt": record.get("timestamp"),
                                "durationSeconds": int(record.get("durationSeconds") or 0),
                                "transcript": record.get("transcript") or [],
                                "metadata": {
                                    "deviceId": record.get("deviceId"),
                                    "direction": record.get("direction"),
                                    "connected": record.get("connected"),
                                    "goal": record.get("goal") or None,
                                    "outcome": record.get("outcome") or None,
                                    "recordingSessionId": record.get("recordingSessionId"),
                                    "audioTracks": record.get("audioTracks"),
                                    "handledBy": record.get("handledBy") or "Render Cloud Runner",
                                },
                            },
                        },
                        timeout=10,
                    )
                except Exception as pc_err:
                    print(f"[CloudBridge] PC relational memory sync notice: {pc_err}")

        try:
            loop = asyncio.get_running_loop()
            loop.run_in_executor(None, _sync_worker)
        except RuntimeError:
            pass

    def record_outbound_dial(
        self,
        phone_number: str,
        contact_name: str = "",
        goal: str = "",
        purpose: str = "",
        source: str = "cloud_runner",
    ) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        entry = {
            "id": f"dial_{now_ms}",
            "phoneNumber": str(phone_number or "").strip(),
            "phoneNormalized": self._last10(phone_number),
            "contactName": str(contact_name or "").strip() or str(phone_number or "").strip(),
            "goal": str(goal or "").strip(),
            "purpose": str(purpose or goal or "").strip(),
            "direction": "outbound",
            "source": source,
            "startedAtMs": now_ms,
            "startedAtIso": datetime.now(timezone.utc).isoformat(),
            "startedAtIST": _ist_time_str(),
            "connected": False,
            "durationSeconds": 0,
            "outcome": "dialed_ringing",
            "recordingSessionId": "",
        }
        self.outbound_call_ledger.insert(0, entry)
        del self.outbound_call_ledger[100:]
        self._save_persisted_state()
        fire_cloud_state_post("/call-ledger", {"call": entry})
        return entry

    def update_outbound_outcome(
        self,
        phone_number: str = "",
        connected: Optional[bool] = None,
        duration_seconds: Optional[int] = None,
        outcome: Optional[str] = None,
        recording_session_id: Optional[str] = None,
    ) -> None:
        target10 = self._last10(phone_number)
        now_ms = int(time.time() * 1000)
        for item in self.outbound_call_ledger:
            if recording_session_id and item.get("recordingSessionId") == recording_session_id:
                matched = True
            else:
                matched = bool(
                    target10
                    and item.get("phoneNormalized") == target10
                    and abs(now_ms - int(item.get("startedAtMs") or 0)) <= 5 * 60 * 1000
                )
            if matched:
                if connected is not None:
                    item["connected"] = bool(connected)
                if duration_seconds is not None and int(duration_seconds) > int(item.get("durationSeconds") or 0):
                    item["durationSeconds"] = int(duration_seconds)
                if outcome:
                    item["outcome"] = str(outcome)
                if recording_session_id:
                    item["recordingSessionId"] = str(recording_session_id)
                self._save_persisted_state()
                fire_cloud_state_post("/call-ledger", {
                    "updateOutcomeForPhone": True,
                    "phoneNumber": item.get("phoneNumber") or phone_number,
                    "phoneNormalized": item.get("phoneNormalized") or target10,
                    "connected": item.get("connected"),
                    "durationSeconds": item.get("durationSeconds"),
                    "outcome": item.get("outcome"),
                    "recordingSessionId": item.get("recordingSessionId") or "",
                    "startedAtMs": item.get("startedAtMs") or now_ms,
                })
                break

    async def query_device_call_log(self, limit: int = 30, target_device_id: Optional[str] = None) -> List[Dict[str, Any]]:
        try:
            res = await self.send_command("QUERY_CALL_LOG", {"limit": max(1, min(100, int(limit)))}, target_device_id, timeout_sec=5.0)
            calls = res.get("calls") if isinstance(res, dict) else None
            if isinstance(calls, list):
                return calls
        except Exception as err:
            print(f"[CloudBridge] QUERY_CALL_LOG notice: {err}")
        return []

    async def send_command(
        self,
        action: str,
        payload: Optional[Dict[str, Any]] = None,
        target_device_id: Optional[str] = None,
        timeout_sec: float = 15.0,
    ) -> Dict[str, Any]:
        dev_id = target_device_id or self.get_primary_device_id()
        if not dev_id:
            raise HTTPException(status_code=502, detail="No rooted Rahu phone is currently connected to /api/device-bridge.")
        ws = self.device_sockets.get(dev_id)
        if not ws:
            raise HTTPException(status_code=502, detail=f"Device {dev_id} is offline.")

        cmd_id = f"cmd_{int(time.time() * 1000)}_{secrets.token_hex(4)}"
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self.pending_commands[cmd_id] = fut

        frame = {
            "type": "COMMAND",
            "commandId": cmd_id,
            "action": action,
            "timestamp": int(time.time() * 1000),
        }
        if payload:
            frame.update(payload)

        try:
            await ws.send_text(json.dumps(frame))
            return await asyncio.wait_for(fut, timeout=timeout_sec)
        except asyncio.TimeoutError:
            self.pending_commands.pop(cmd_id, None)
            raise HTTPException(status_code=504, detail=f"Command {action} timed out after {int(timeout_sec)}s")
        except Exception as err:
            self.pending_commands.pop(cmd_id, None)
            raise HTTPException(status_code=502, detail=str(err))

    async def hangup_cellular(self, reason: str = "Call completed", target_device_id: Optional[str] = None) -> Dict[str, Any]:
        """Ends any active cellular/SIM call via local WebSocket bridge or relays to PC_BRIDGE_BASE_URL."""
        clean_reason = (reason or "Call completed").strip()
        target_ids: List[str] = []
        if target_device_id and target_device_id in self.device_sockets:
            target_ids = [target_device_id]
        else:
            target_ids = list(self.device_sockets.keys())

        if target_ids:
            sent_count = 0
            last_error: Optional[str] = None
            for dev_id in target_ids:
                try:
                    resp = await self.send_command("END_CALL", {"reason": clean_reason}, dev_id, timeout_sec=8.0)
                    if isinstance(resp, dict) and resp.get("ok") is False:
                        last_error = str(resp.get("error") or "END_CALL rejected")
                    else:
                        sent_count += 1
                except Exception as err:
                    last_error = str(err)
            if sent_count > 0:
                return {"ok": True, "via": "cloud_ws_bridge", "count": sent_count}
            if last_error:
                print(f"[CloudDeviceBridge] Local END_CALL notice: {last_error}")

        pc_base = (os.environ.get("PC_BRIDGE_BASE_URL") or "").strip().rstrip("/")
        if not pc_base:
            return {"ok": False, "via": "cloud_ws_bridge", "error": "No online device socket or PC_BRIDGE_BASE_URL configured"}

        headers: Dict[str, str] = {"Content-Type": "application/json"}
        secret = get_device_bridge_secret()
        if secret:
            headers["x-bridge-secret"] = secret
        try:
            resp = await asyncio.to_thread(
                requests.post,
                f"{pc_base}/api/telephony/device/hangup",
                headers=headers,
                json={"reason": clean_reason, "deviceId": target_device_id},
                timeout=8.0,
            )
            data = {}
            try:
                data = resp.json()
            except Exception:
                pass
            if resp.ok and isinstance(data, dict) and data.get("ok"):
                return {"ok": True, "via": "pc_bridge_relay", "count": data.get("count")}
            return {"ok": False, "via": "pc_bridge_relay", "error": f"HTTP {resp.status_code}"}
        except Exception as relay_err:
            return {"ok": False, "via": "pc_bridge_relay", "error": str(relay_err)}


bridge_manager = CloudDeviceBridgeManager()


async def handle_device_bridge_ws(websocket: WebSocket) -> None:
    """WebSocket /api/device-bridge handler for rooted phone control + telemetry."""
    expected = get_device_bridge_secret()
    supplied = extract_bridge_secret(websocket.headers, websocket.query_params)
    if not expected or not safe_secret_equal(supplied, expected):
        await websocket.close(code=4001, reason="Unauthorized bridge device")
        return

    await websocket.accept()
    device_id = (
        websocket.headers.get("x-device-id")
        or websocket.query_params.get("deviceId")
        or "rmx1941_aman_root"
    ).strip()
    model = (websocket.headers.get("x-device-model") or "Android Rooted Device").strip()
    client_ip = _client_ip_from_headers(websocket.headers, websocket.client.host if websocket.client else "")

    prev_ws = bridge_manager.device_sockets.get(device_id)
    if prev_ws and prev_ws is not websocket:
        try:
            await prev_ws.close(code=1000, reason="Replaced by newer connection")
        except Exception:
            pass

    now_ms = int(time.time() * 1000)
    prev_state = bridge_manager.device_states.get(device_id, {})
    bridge_manager.device_sockets[device_id] = websocket
    bridge_manager.device_states[device_id] = {
        "deviceId": device_id,
        "model": model,
        "androidVersion": prev_state.get("androidVersion", "9"),
        "isOnline": True,
        "isRooted": prev_state.get("isRooted", True),
        "isPrivApp": prev_state.get("isPrivApp", False),
        "adbTcpReady": prev_state.get("adbTcpReady", False),
        "networkType": prev_state.get("networkType", "WIFI"),
        "ip": client_ip,
        "carriers": prev_state.get("carriers", []),
        "simSlots": prev_state.get("simSlots"),
        "preferredOutboundNumber": prev_state.get("preferredOutboundNumber", "7048993866"),
        "preferredOutboundSimReady": prev_state.get("preferredOutboundSimReady", False),
        "batteryLevel": prev_state.get("batteryLevel", -1),
        "isCharging": prev_state.get("isCharging", False),
        "autoAttendEnabled": prev_state.get("autoAttendEnabled", True),
        "callState": prev_state.get("callState", "IDLE"),
        "activeCall": prev_state.get("activeCall"),
        "connectedAt": now_ms,
        "lastHeartbeat": now_ms,
        "audioRouteMode": "ROOT_DIRECT_BGS",
        "permissions": prev_state.get("permissions"),
        "inAppCallReady": True,
        "hasCellularBridge": True,
    }

    print(f"[CloudBridge] Rooted phone ONLINE on Render: {device_id} ({model}) from {client_ip}")
    await websocket.send_text(json.dumps({
        "type": "WELCOME",
        "deviceId": device_id,
        "server": "Render + Cloudflare 24/7",
        "message": "Authenticated with Rahu Sovereign Cloud Bridge",
        "serverTime": now_ms,
    }))

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
                bridge_manager.handle_device_message(device_id, msg)
            except json.JSONDecodeError:
                pass
    except (WebSocketDisconnect, asyncio.CancelledError):
        pass
    except Exception as err:
        print(f"[CloudBridge:{device_id}] Socket error: {err}")
    finally:
        if bridge_manager.device_sockets.get(device_id) is websocket:
            bridge_manager.device_sockets.pop(device_id, None)
            st = bridge_manager.device_states.get(device_id)
            if st:
                st["isOnline"] = False
                st["hasCellularBridge"] = False
            print(f"[CloudBridge] Device disconnected: {device_id}")


async def handle_device_adb_ws(websocket: WebSocket) -> None:
    """WebSocket /api/device-adb?role=phone|pc ADB multiplexer over cloud."""
    expected = get_device_bridge_secret()
    supplied = extract_bridge_secret(websocket.headers, websocket.query_params)
    if not expected or not safe_secret_equal(supplied, expected):
        await websocket.close(code=4001, reason="Unauthorized ADB tunnel")
        return

    await websocket.accept()
    role = (
        websocket.query_params.get("role")
        or websocket.headers.get("x-tunnel-role")
        or "phone"
    ).strip().lower()

    if role == "phone":
        prev_phone = bridge_manager.adb_phone_socket
        if prev_phone and prev_phone is not websocket:
            try:
                await prev_phone.close(code=1000, reason="Replaced by new phone ADB tunnel")
            except Exception:
                pass
        bridge_manager.adb_phone_socket = websocket
        print("[CloudAdb] Phone ADB reverse tunnel armed on Render 24/7")
        try:
            while True:
                raw = await websocket.receive_text()
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if msg.get("type") == "ping":
                    await websocket.send_text(json.dumps({"type": "pong", "ts": int(time.time() * 1000)}))
                    continue
                stream_id = str(msg.get("streamId") or "")
                pc_sock = bridge_manager.stream_owner_by_id.get(stream_id)
                if pc_sock:
                    try:
                        await pc_sock.send_text(raw)
                    except Exception:
                        bridge_manager.stream_owner_by_id.pop(stream_id, None)
                if msg.get("type") in ("close", "error") and stream_id:
                    bridge_manager.stream_owner_by_id.pop(stream_id, None)
        except (WebSocketDisconnect, asyncio.CancelledError):
            pass
        finally:
            if bridge_manager.adb_phone_socket is websocket:
                bridge_manager.adb_phone_socket = None
            for sid, pc_sock in list(bridge_manager.stream_owner_by_id.items()):
                try:
                    await pc_sock.send_text(json.dumps({"type": "close", "streamId": sid}))
                except Exception:
                    pass
                bridge_manager.stream_owner_by_id.pop(sid, None)
    else:
        bridge_manager.adb_pc_sockets.add(websocket)
        print("[CloudAdb] Remote PC ADB client connected on Render")
        try:
            while True:
                raw = await websocket.receive_text()
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if msg.get("type") == "ping":
                    await websocket.send_text(json.dumps({"type": "pong", "ts": int(time.time() * 1000)}))
                    continue
                stream_id = str(msg.get("streamId") or "")
                phone_sock = bridge_manager.adb_phone_socket
                if not phone_sock:
                    if stream_id:
                        await websocket.send_text(json.dumps({
                            "type": "error",
                            "streamId": stream_id,
                            "message": "Phone ADB tunnel is offline",
                        }))
                    continue
                if msg.get("type") == "open" and stream_id:
                    bridge_manager.stream_owner_by_id[stream_id] = websocket
                try:
                    await phone_sock.send_text(raw)
                except Exception:
                    if stream_id:
                        await websocket.send_text(json.dumps({
                            "type": "error",
                            "streamId": stream_id,
                            "message": "Failed forwarding to phone ADB tunnel",
                        }))
                if msg.get("type") == "close" and stream_id:
                    bridge_manager.stream_owner_by_id.pop(stream_id, None)
        except (WebSocketDisconnect, asyncio.CancelledError):
            pass
        finally:
            bridge_manager.adb_pc_sockets.discard(websocket)
            phone_sock = bridge_manager.adb_phone_socket
            for sid, owner in list(bridge_manager.stream_owner_by_id.items()):
                if owner is websocket:
                    bridge_manager.stream_owner_by_id.pop(sid, None)
                    if phone_sock:
                        try:
                            await phone_sock.send_text(json.dumps({"type": "close", "streamId": sid}))
                        except Exception:
                            pass


async def handle_mobile_events_ws(websocket: WebSocket) -> None:
    """WebSocket /api/mobile/events handler for background presence & alerts."""
    await websocket.accept()
    bridge_manager.mobile_events_sockets.add(websocket)
    client_ip = _client_ip_from_headers(websocket.headers, websocket.client.host if websocket.client else "")
    registered_device_id: Optional[str] = None

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            m_type = msg.get("type")
            if m_type == "ping":
                await websocket.send_text(json.dumps({"type": "pong", "ts": int(time.time() * 1000)}))
            elif m_type == "device_presence":
                st = bridge_manager.register_background_device_presence(msg, client_ip)
                if st:
                    registered_device_id = st["deviceId"]
                await websocket.send_text(json.dumps({
                    "type": "presence_ack",
                    "deviceId": registered_device_id,
                    "server": "Render + Cloudflare 24/7",
                    "ts": int(time.time() * 1000),
                }))
    except (WebSocketDisconnect, asyncio.CancelledError):
        pass
    finally:
        bridge_manager.mobile_events_sockets.discard(websocket)
        if registered_device_id:
            bridge_manager.mark_background_device_offline(registered_device_id)


telephony_router = APIRouter(prefix="/api/telephony/device", dependencies=[Depends(require_bridge_auth)])
mobile_router = APIRouter(prefix="/api/mobile")


class DialBody(BaseModel):
    phoneNumber: str
    goal: Optional[str] = ""
    purpose: Optional[str] = ""
    contactName: Optional[str] = ""
    simSlot: Optional[int] = -1
    preferredNumber: Optional[str] = "7048993866"
    preferredCarrier: Optional[str] = "jio"
    deviceId: Optional[str] = None


class DeviceTargetBody(BaseModel):
    deviceId: Optional[str] = None


class AnswerBody(BaseModel):
    mode: Optional[str] = "OWNER"
    deviceId: Optional[str] = None


class AutoAttendBody(BaseModel):
    enabled: bool = True
    delayMs: Optional[int] = None
    deviceId: Optional[str] = None


class WhisperBody(BaseModel):
    text: str
    deviceId: Optional[str] = None


class SmsBody(BaseModel):
    phoneNumber: str
    message: str
    deviceId: Optional[str] = None


class ExecBody(BaseModel):
    command: str
    deviceId: Optional[str] = None
    asRoot: Optional[bool] = True
    timeoutSec: Optional[int] = 15


@telephony_router.get("/status")
async def telephony_status():
    return {"success": True, **bridge_manager.get_status_snapshot()}


@telephony_router.get("/transcripts")
async def telephony_transcripts():
    return {"success": True, "transcripts": bridge_manager.recent_call_logs}


@telephony_router.post("/dial")
async def telephony_dial(body: DialBody):
    clean = "".join(ch for ch in body.phoneNumber if ch.isdigit() or ch in "+*#")
    if not clean:
        raise HTTPException(status_code=400, detail="Valid phoneNumber is required")
    bridge_manager.record_outbound_dial(
        phone_number=clean,
        contact_name=body.contactName or "",
        goal=body.goal or "",
        purpose=body.purpose or body.goal or "",
        source="pc_cloud_relay",
    )
    res = await bridge_manager.send_command("DIAL_CALL", {
        "phoneNumber": clean,
        "goal": body.goal or body.purpose or "",
        "contactName": body.contactName or "",
        "simSlot": body.simSlot if body.simSlot is not None else -1,
        "preferredNumber": body.preferredNumber or "7048993866",
        "preferredCarrier": body.preferredCarrier or "jio",
    }, body.deviceId)
    return {"success": True, "dialedNumber": clean, "result": res}


@telephony_router.post("/dial-whatsapp")
async def telephony_dial_wa(body: DialBody):
    clean = "".join(ch for ch in body.phoneNumber if ch.isdigit() or ch == "+")
    if not clean:
        raise HTTPException(status_code=400, detail="Valid phoneNumber is required")
    res = await bridge_manager.send_command("DIAL_WHATSAPP", {"phoneNumber": clean}, body.deviceId)
    return {"success": True, "dialedNumber": clean, "result": res}


@telephony_router.post("/answer")
async def telephony_answer(body: AnswerBody = AnswerBody()):
    res = await bridge_manager.send_command("ANSWER_CALL", {"mode": body.mode or "OWNER"}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/end")
@telephony_router.post("/hangup")
async def telephony_end(body: DeviceTargetBody = DeviceTargetBody()):
    res = await bridge_manager.send_command("END_CALL", {}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/takeover")
async def telephony_takeover(body: DeviceTargetBody = DeviceTargetBody()):
    res = await bridge_manager.send_command("TAKEOVER_CALL", {}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/resume-ai")
async def telephony_resume_ai(body: DeviceTargetBody = DeviceTargetBody()):
    res = await bridge_manager.send_command("RESUME_AI", {}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/auto-attend")
async def telephony_auto_attend(body: AutoAttendBody):
    payload: Dict[str, Any] = {"enabled": bool(body.enabled)}
    if body.delayMs is not None:
        payload["delayMs"] = int(body.delayMs)
    res = await bridge_manager.send_command("SET_AUTO_ATTEND", payload, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/whisper")
async def telephony_whisper(body: WhisperBody):
    text = body.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Whisper text is required")
    res = await bridge_manager.send_command("SEND_WHISPER", {"text": text}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/sms")
async def telephony_sms(body: SmsBody):
    phone = body.phoneNumber.strip()
    msg = body.message.strip()
    if not phone or not msg:
        raise HTTPException(status_code=400, detail="phoneNumber and message required")
    res = await bridge_manager.send_command("SEND_SMS", {"phoneNumber": phone, "message": msg}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/merge")
async def telephony_merge(body: DeviceTargetBody = DeviceTargetBody()):
    res = await bridge_manager.send_command("MERGE_CALL", {}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/swap")
async def telephony_swap(body: DeviceTargetBody = DeviceTargetBody()):
    res = await bridge_manager.send_command("SWAP_CALL", {}, body.deviceId)
    return {"success": True, "result": res}


@telephony_router.post("/exec")
async def telephony_exec(body: ExecBody):
    cmd = body.command.strip()
    if not cmd:
        raise HTTPException(status_code=400, detail="command string required")
    res = await bridge_manager.send_command(
        "EXEC_SHELL",
        {
            "command": cmd,
            "asRoot": bool(body.asRoot),
            "timeoutSec": int(body.timeoutSec or 15),
        },
        body.deviceId,
        timeout_sec=max(20.0, float((body.timeoutSec or 15) + 5)),
    )
    return {"success": True, "result": res}


@telephony_router.post("/contacts/sync")
async def telephony_contacts_sync(request: Request):
    body = await request.json()
    contacts = body.get("contacts") if isinstance(body, dict) else []
    if not isinstance(contacts, list):
        raise HTTPException(status_code=400, detail="contacts array required")
    synced_count = bridge_manager.upsert_synced_contacts(contacts)
    return {"success": True, "syncedCount": synced_count, "totalContacts": len(bridge_manager.synced_contacts)}


@telephony_router.get("/contacts/lookup")
async def telephony_contacts_lookup(phone: str = ""):
    contact = bridge_manager.lookup_synced_contact(phone)
    return {"success": True, "found": contact is not None, "contact": contact}


@telephony_router.get("/presence")
async def telephony_get_presence(category: str = ""):
    return {"success": True, "presence": bridge_manager.get_tiered_presence(category)}


@telephony_router.post("/presence")
async def telephony_update_presence(request: Request):
    body = await request.json()
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Invalid JSON payload")
    pres = bridge_manager.update_owner_presence(
        status=body.get("status") or body.get("presenceStatus"),
        label_hi=body.get("labelHi") or body.get("zoneLabel"),
        label_en=body.get("labelEn"),
        latitude=float(body["latitude"]) if isinstance(body.get("latitude"), (int, float)) else None,
        longitude=float(body["longitude"]) if isinstance(body.get("longitude"), (int, float)) else None,
        speed_mps=float(body["speedMps"]) if isinstance(body.get("speedMps"), (int, float)) else None,
        source="http_presence",
    )
    return {"success": True, "presence": pres}


@telephony_router.post("/presence/zones")
async def telephony_set_presence_zones(request: Request):
    body = await request.json()
    zones = body.get("zones") if isinstance(body, dict) else []
    if not isinstance(zones, list):
        raise HTTPException(status_code=400, detail="zones array required")
    bridge_manager.presence_zones = [z for z in zones if isinstance(z, dict)]
    bridge_manager._save_persisted_state()
    return {"success": True, "count": len(bridge_manager.presence_zones)}


@telephony_router.get("/presence/patterns")
async def telephony_presence_patterns(days: int = 14, autoApply: bool = False):
    return {"success": True, **bridge_manager.analyze_location_patterns(days=days, auto_apply=autoApply)}


@mobile_router.post("/ingest-event")
async def mobile_ingest_event(request: Request):
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")
    raw = payload if isinstance(payload, dict) else {"raw": str(payload)}
    evt_kind = str(raw.get("eventKind") or raw.get("type") or "system_alert").strip()
    source_label_map = {
        "website_visit": "🌐 वेबसाइट विज़िटर",
        "website_chat": "💬 वेबसाइट चैट लीड",
        "client_message": "📩 क्लाइंट संदेश",
        "incoming_call": "📞 इनकमिंग कॉल",
        "schedule_alarm": "⏰ शेड्यूल रिमाइंडर",
        "social_post": "📣 सोशल मीडिया अपडेट",
        "bank_truth": "💳 फाइनेंस अलर्ट",
        "alert": "🔔 सिस्टम / कम्युनिकेशन अलर्ट",
        "notification": "🔔 सिस्टम नोटिफिकेशन",
    }
    alert_source = str(raw.get("alertSource") or source_label_map.get(evt_kind, f"🔔 {evt_kind}")).strip()
    resolved_title = str(
        raw.get("title")
        or raw.get("sender")
        or raw.get("callerName")
        or alert_source
    ).strip()
    resolved_summary = str(
        raw.get("summary")
        or raw.get("message")
        or raw.get("body")
        or raw.get("text")
        or raw.get("reason")
        or raw.get("purpose")
        or f"{alert_source} ({evt_kind})"
    ).strip()
    resolved_body = str(
        raw.get("detailedBody")
        or raw.get("body")
        or raw.get("message")
        or resolved_summary
    ).strip()

    item = {
        "id": f"evt_{int(time.time() * 1000)}_{secrets.token_hex(3)}",
        "receivedAt": datetime.now(timezone.utc).isoformat(),
        **raw,
        "eventKind": evt_kind,
        "alertSource": alert_source,
        "priority": str(raw.get("priority") or "NORMAL").upper(),
        "title": resolved_title,
        "summary": resolved_summary,
        "message": str(raw.get("message") or resolved_summary),
        "body": str(raw.get("body") or resolved_body),
        "detailedBody": resolved_body,
    }
    bridge_manager.truth_events.insert(0, item)
    del bridge_manager.truth_events[MAX_TRUTH_EVENTS:]
    bridge_manager._save_persisted_state()
    # Prevent echoing raw phone status-bar notifications or local call logs back onto the phone UI
    raw_source = str(raw.get("source") or "").strip().lower()
    if raw_source in ("notification", "call_notification", "recorded_call", "ai_attended_call", "missed_call"):
        delivered = 0
    else:
        delivered = await bridge_manager.broadcast_mobile_event(item)
    return {
        "success": True,
        "eventId": item["id"],
        "deliveredClients": delivered,
        "storedCount": len(bridge_manager.truth_events),
    }


@mobile_router.get("/events")
async def mobile_list_events(limit: int = 25):
    safe_limit = max(1, min(100, int(limit or 25)))
    events = bridge_manager.truth_events[:safe_limit]
    return {"success": True, "count": len(events), "events": events}


@mobile_router.get("/status")
async def mobile_status():
    snap = bridge_manager.get_status_snapshot()
    return {
        "success": True,
        "cloudHosted": True,
        "pcRequired": False,
        "connectedCount": snap["connectedCount"],
        "eventsClients": len(bridge_manager.mobile_events_sockets) + len(bridge_manager.standby_live_sockets),
        "primaryDevice": snap["primaryDevice"],
    }


def render_telephony_dashboard_html() -> str:
    """Returns the 24/7 Cloud Telephony Cockpit HTML page."""
    return """<!DOCTYPE html>
<html lang="hi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>राहु सॉवरेन क्लाउड टेलीफोनी (Render + Cloudflare 24/7)</title>
  <style>
    * { box-sizing: border-box; }
    body { font-family: system-ui, -apple-system, sans-serif; background: #090d16; color: #e2e8f0; margin: 0; padding: 18px; }
    .card { max-width: 720px; margin: 0 auto; background: #111827; border: 1px solid #1f2937; border-radius: 16px; padding: 20px; box-shadow: 0 12px 30px rgba(0,0,0,0.45); }
    h1 { margin: 0 0 8px; font-size: 20px; color: #38bdf8; }
    .sub { font-size: 12px; color: #94a3b8; margin-bottom: 14px; }
    .badges { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 16px; }
    .badge { padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; border: 1px solid #334155; background: #0f172a; }
    .ok { border-color: #22c55e; color: #4ade80; background: rgba(34,197,94,0.12); }
    .bad { border-color: #ef4444; color: #f87171; background: rgba(239,68,68,0.12); }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin-bottom: 16px; }
    .box { background: #0f172a; border: 1px solid #1e293b; border-radius: 10px; padding: 12px; }
    .lbl { font-size: 11px; color: #94a3b8; margin-bottom: 4px; }
    .val { font-size: 15px; font-weight: 700; color: #f8fafc; }
    .row { display: flex; gap: 8px; margin-bottom: 12px; flex-wrap: wrap; }
    input { flex: 1; min-width: 180px; background: #1e293b; color: #f8fafc; border: 1px solid #334155; border-radius: 8px; padding: 10px 12px; font-size: 14px; outline: none; }
    button { border: none; border-radius: 8px; padding: 10px 14px; font-weight: 600; cursor: pointer; color: #fff; font-size: 13px; }
    .b-blue { background: #0284c7; }
    .b-green { background: #16a34a; }
    .b-indigo { background: #4f46e5; }
    .b-teal { background: #0d9488; }
    .b-red { background: #dc2626; }
    .b-slate { background: #334155; }
    pre { background: #020617; border: 1px solid #1e293b; border-radius: 10px; padding: 12px; font-size: 12px; overflow: auto; max-height: 240px; white-space: pre-wrap; }
    .tabs { display: flex; gap: 8px; margin-bottom: 14px; }
    .tab-btn { flex: 1; background: #0f172a; border: 1px solid #1e293b; color: #94a3b8; padding: 10px; border-radius: 10px; font-weight: 700; cursor: pointer; }
    .tab-btn.active { background: #0284c7; border-color: #38bdf8; color: #fff; }
    .cp-list { display: flex; flex-direction: column; gap: 10px; max-height: 520px; overflow-y: auto; }
    .cp-item { background: #0f172a; border: 1px solid #1e293b; border-radius: 12px; padding: 12px; }
    .cp-top { display: flex; justify-content: space-between; align-items: flex-start; gap: 8px; }
    .cp-name { font-size: 15px; font-weight: 700; color: #f8fafc; }
    .cp-phone { font-size: 13px; color: #38bdf8; font-family: monospace; margin-top: 2px; }
    .cp-meta { font-size: 12px; color: #94a3b8; margin-top: 6px; line-height: 1.4; }
    .cp-chips { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 6px; }
    .chip { font-size: 10px; font-weight: 700; padding: 2px 7px; border-radius: 999px; background: #1e293b; color: #cbd5e1; border: 1px solid #334155; }
    .chip.fam { background: rgba(245,158,11,0.16); color: #fcd34d; border-color: rgba(245,158,11,0.4); }
    .chip.vp { background: rgba(168,85,247,0.16); color: #d8b4fe; border-color: rgba(168,85,247,0.4); }
    .chip.g { background: rgba(34,197,94,0.14); color: #86efac; border-color: rgba(34,197,94,0.35); }
    .hidden { display: none; }
  </style>
</head>
<body>
  <div class="card">
    <h1>🛰️ राहु 24/7 क्लाउड टेलीफोनी (Render + Cloudflare)</h1>
    <div class="sub">Zero PC Dependency — आपका पीसी बंद होने पर भी मोबाइल कॉल, Gemini Live वॉयस AI, Contact Pad और Google Contacts सक्रिय रहते हैं।</div>
    <div class="row">
      <input id="secretInput" type="password" placeholder="Device Bridge Secret दर्ज करें" />
      <button class="b-slate" onclick="saveSecret()">सेव & कनेक्ट</button>
    </div>
    <div class="tabs">
      <button id="tabLive" class="tab-btn active" onclick="switchTab('live')">📞 लाइव कॉल & डिवाइस</button>
      <button id="tabPad" class="tab-btn" onclick="switchTab('pad')">📇 Contact Pad (संपर्क याददाश्त)</button>
    </div>
    <div id="livePane">
    <div class="badges">
      <span id="onlineBadge" class="badge bad">○ जांच जारी...</span>
      <span id="rootBadge" class="badge">Root: --</span>
      <span id="privBadge" class="badge">Priv-App: --</span>
      <span id="adbBadge" class="badge">Remote ADB: --</span>
    </div>
    <div class="grid">
      <div class="box"><div class="lbl">डिवाइस / नेटवर्क</div><div class="val" id="devNet">--</div></div>
      <div class="box"><div class="lbl">SIM / कैरियर</div><div class="val" id="devCarriers">--</div></div>
      <div class="box"><div class="lbl">बैटरी</div><div class="val" id="devBattery">--</div></div>
      <div class="box"><div class="lbl">कॉल स्थिति</div><div class="val" id="callState">--</div></div>
    </div>
    <div class="row">
      <input id="dialNum" type="tel" placeholder="फोन नंबर दर्ज करें (जैसे 9876543210)" />
      <button class="b-blue" onclick="dialCall()">📞 कॉल मिलाएं</button>
      <button class="b-green" onclick="dialWa()">💬 WhatsApp कॉल</button>
    </div>
    <div class="row">
      <button class="b-green" onclick="cmd('/answer')">📞 कॉल उठाएं</button>
      <button class="b-indigo" onclick="cmd('/takeover')">👤 मैं बात करूँगा</button>
      <button class="b-teal" onclick="cmd('/resume-ai')">🤖 AI को सौंपें</button>
      <button class="b-red" onclick="cmd('/end')">🛑 कॉल काटें</button>
    </div>
    <div class="row">
      <input id="whisperTxt" type="text" placeholder="लाइव AI कॉल में गुप्त निर्देश भेजें..." />
      <button class="b-indigo" onclick="sendWhisper()">🤫 निर्देश भेजें</button>
    </div>
    <pre id="logOut">स्थिति लोड हो रही है...</pre>
    </div>
    <div id="padPane" class="hidden">
      <div class="badges" id="cpStats">
        <span class="badge">कुल नंबर: --</span>
      </div>
      <div class="row">
        <input id="cpSearch" type="text" placeholder="नाम, नंबर, रिश्ता या नोट खोजें..." oninput="renderContacts()" />
        <select id="cpFilter" onchange="loadContactsPad()" style="background:#1e293b;color:#f8fafc;border:1px solid #334155;border-radius:8px;padding:10px;font-size:13px;">
          <option value="all">सभी स्रोत</option>
          <option value="recognized">पहचाने गए (Memory/CRM)</option>
          <option value="family">परिवार / VIP</option>
          <option value="voiceprint">Voiceprint</option>
          <option value="google">Google Contacts</option>
          <option value="phone_sync">Phone Sync</option>
        </select>
        <button class="b-teal" onclick="syncGoogleNow()">🔄 Google Sync</button>
      </div>
      <div class="box" style="margin-bottom:12px;">
        <div class="lbl">नया नंबर / याददाश्त / लहजा जोड़ें या अपडेट करें</div>
        <div class="row" style="margin-bottom:8px;">
          <input id="remPhone" type="tel" placeholder="फोन नंबर (+91...)" />
          <input id="remName" type="text" placeholder="नाम (जैसे: पिताजी / दिनेश जी)" />
        </div>
        <div class="row" style="margin-bottom:8px;">
          <input id="remRel" type="text" placeholder="रिश्ता (जैसे: FAMILY_FATHER / Client)" />
          <input id="remTone" type="text" placeholder="लहजा (जैसे: रामायण मर्यादा लहजा)" />
        </div>
        <div class="row" style="margin-bottom:0;">
          <input id="remNote" type="text" placeholder="विशेष नोट / सारांश..." />
          <button class="b-blue" onclick="saveContactMemory()">💾 याद रखें</button>
        </div>
      </div>
      <div class="cp-list" id="cpList"><div class="sub">Contact Pad लोड हो रहा है...</div></div>
    </div>
  </div>
  <script>
    const keyStore = 'rahu_bridge_secret';
    let allContactsCache = [];
    document.getElementById('secretInput').value = sessionStorage.getItem(keyStore) || '';
    function switchTab(t) {
      document.getElementById('livePane').classList.toggle('hidden', t !== 'live');
      document.getElementById('padPane').classList.toggle('hidden', t !== 'pad');
      document.getElementById('tabLive').classList.toggle('active', t === 'live');
      document.getElementById('tabPad').classList.toggle('active', t === 'pad');
      if (t === 'pad') loadContactsPad();
    }
    function saveSecret() {
      sessionStorage.setItem(keyStore, document.getElementById('secretInput').value.trim());
      refresh();
      if (!document.getElementById('padPane').classList.contains('hidden')) loadContactsPad();
    }
    function hdrs() {
      const s = sessionStorage.getItem(keyStore) || '';
      const h = { 'Content-Type': 'application/json' };
      if (s) h['x-device-bridge-secret'] = s;
      return h;
    }
    async function api(path, method = 'GET', body = null) {
      const res = await fetch('/api/telephony/device' + path, {
        method,
        headers: hdrs(),
        body: body ? JSON.stringify(body) : undefined
      });
      return res.json();
    }
    async function refresh() {
      try {
        const data = await api('/status');
        if (!data.success) {
          document.getElementById('logOut').textContent = data.detail || data.error || 'Auth required';
          return;
        }
        const p = data.primaryDevice;
        const ob = document.getElementById('onlineBadge');
        ob.className = 'badge ' + (p && p.isOnline ? 'ok' : 'bad');
        ob.textContent = p && p.isOnline ? ('● ऑनलाइन (Cloud 24/7): ' + p.deviceId) : '○ फोन ऑफलाइन';
        document.getElementById('rootBadge').textContent = 'Root: ' + (p?.isRooted ? 'YES' : 'NO');
        document.getElementById('privBadge').textContent = 'Priv-App: ' + (p?.isPrivApp ? 'YES' : 'NO');
        document.getElementById('adbBadge').textContent = 'Remote ADB: ' + (data.adbTunnelReady ? 'READY' : 'OFFLINE');
        document.getElementById('devNet').textContent = p ? (p.model + ' • ' + p.networkType) : '--';
        document.getElementById('devCarriers').textContent = p && p.carriers?.length ? p.carriers.join(', ') : '--';
        document.getElementById('devBattery').textContent = p && p.batteryLevel >= 0 ? (p.batteryLevel + '%' + (p.isCharging ? ' ⚡' : '')) : '--';
        document.getElementById('callState').textContent = p ? (p.activeCall ? (p.activeCall.caller + ' (' + p.callState + ')') : p.callState) : '--';
        document.getElementById('logOut').textContent = JSON.stringify(data, null, 2);
      } catch (e) {
        document.getElementById('logOut').textContent = e.message;
      }
    }
    async function dialCall() {
      const num = document.getElementById('dialNum').value.trim();
      if (!num) return;
      document.getElementById('logOut').textContent = JSON.stringify(await api('/dial', 'POST', { phoneNumber: num }), null, 2);
      refresh();
    }
    async function dialWa() {
      const num = document.getElementById('dialNum').value.trim();
      if (!num) return;
      document.getElementById('logOut').textContent = JSON.stringify(await api('/dial-whatsapp', 'POST', { phoneNumber: num }), null, 2);
      refresh();
    }
    async function cmd(path) {
      document.getElementById('logOut').textContent = JSON.stringify(await api(path, 'POST', {}), null, 2);
      refresh();
    }
    async function sendWhisper() {
      const text = document.getElementById('whisperTxt').value.trim();
      if (!text) return;
      document.getElementById('logOut').textContent = JSON.stringify(await api('/whisper', 'POST', { text }), null, 2);
    }
    async function loadContactsPad() {
      const cat = document.getElementById('cpFilter').value || 'all';
      const box = document.getElementById('cpList');
      try {
        const res = await fetch('/api/telephony/contacts-pad?category=' + encodeURIComponent(cat) + '&limit=300', { headers: hdrs() });
        const data = await res.json();
        if (!data.success) {
          box.innerHTML = '<div class="sub">' + (data.detail || data.error || 'Secret दर्ज करें') + '</div>';
          return;
        }
        const c = data.counts || {};
        document.getElementById('cpStats').innerHTML =
          '<span class="badge ok">कुल: ' + (c.totalUnique || 0) + '</span>' +
          '<span class="badge">पहचाने गए: ' + (c.recognized || 0) + '</span>' +
          '<span class="badge">Voiceprints: ' + (c.voiceprints || 0) + '</span>' +
          '<span class="badge">Google: ' + (c.googleContactsWithPhone || c.googleContacts || 0) + '</span>' +
          '<span class="badge">Phone Sync: ' + (c.phoneSync || 0) + '</span>';
        allContactsCache = Array.isArray(data.contacts) ? data.contacts : [];
        renderContacts();
      } catch (e) {
        box.innerHTML = '<div class="sub">' + e.message + '</div>';
      }
    }
    function renderContacts() {
      const q = (document.getElementById('cpSearch').value || '').trim().toLowerCase();
      const list = allContactsCache.filter((item) => {
        if (!q) return true;
        return [item.displayName, item.phone, item.relationship, item.summary, item.toneStyle, item.email]
          .join(' ').toLowerCase().includes(q);
      });
      const box = document.getElementById('cpList');
      if (!list.length) {
        box.innerHTML = '<div class="sub">कोई संपर्क नहीं मिला।</div>';
        return;
      }
      box.innerHTML = list.map((item) => {
        const chips = (item.sources || []).map((s) => {
          const cls = s === 'voiceprint' ? 'vp' : s === 'google_contacts' ? 'g' : '';
          return '<span class="chip ' + cls + '">' + s + '</span>';
        }).join('');
        const famChip = /family|owner|father/i.test((item.trustTier || '') + ' ' + (item.relationship || ''))
          ? '<span class="chip fam">VIP/परिवार</span>' : '';
        const esc = (v) => String(v || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
        return '<div class="cp-item"><div class="cp-top"><div>' +
          '<div class="cp-name">' + esc(item.displayName) + '</div>' +
          '<div class="cp-phone">' + esc(item.phone) + (item.relationship ? ' • ' + esc(item.relationship) : '') + '</div>' +
          '</div><div style="display:flex;gap:6px;">' +
          '<button class="b-blue" style="padding:6px 10px;font-size:12px;" onclick="quickDial(\'' + esc(item.phone) + '\')">📞</button>' +
          '<button class="b-slate" style="padding:6px 10px;font-size:12px;" onclick="fillEdit(\'' + esc(item.phone) + '\',\'' + esc(item.displayName) + '\',\'' + esc(item.relationship) + '\',\'' + esc(item.toneStyle) + '\',\'' + esc(item.summary) + '\')">✏️</button>' +
          '</div></div>' +
          (item.toneStyle ? '<div class="cp-meta">🎭 <b>लहजा:</b> ' + esc(item.toneStyle) + '</div>' : '') +
          (item.summary ? '<div class="cp-meta">📝 ' + esc(item.summary) + '</div>' : '') +
          '<div class="cp-chips">' + famChip + chips + '</div></div>';
      }).join('');
    }
    function quickDial(num) {
      document.getElementById('dialNum').value = num;
      switchTab('live');
      dialCall();
    }
    function fillEdit(phone, name, rel, tone, note) {
      document.getElementById('remPhone').value = phone;
      document.getElementById('remName').value = name;
      document.getElementById('remRel').value = rel;
      document.getElementById('remTone').value = tone;
      document.getElementById('remNote').value = note;
      document.getElementById('padPane').scrollTo({ top: 0, behavior: 'smooth' });
    }
    async function saveContactMemory() {
      const phone = document.getElementById('remPhone').value.trim();
      if (!phone) return;
      const body = {
        phoneNumber: phone,
        displayName: document.getElementById('remName').value.trim(),
        relationship: document.getElementById('remRel').value.trim(),
        toneStyle: document.getElementById('remTone').value.trim(),
        summary: document.getElementById('remNote').value.trim()
      };
      await fetch('/api/telephony/contacts-pad/remember', { method: 'POST', headers: hdrs(), body: JSON.stringify(body) });
      await loadContactsPad();
    }
    async function syncGoogleNow() {
      await fetch('/api/telephony/contacts-pad/sync-google', { method: 'POST', headers: hdrs() });
      await loadContactsPad();
    }
    setInterval(refresh, 4000);
    refresh();
  </script>
</body>
</html>"""
