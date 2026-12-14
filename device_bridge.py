"""Sovereign Anywhere Device Bridge, Remote ADB Multiplexer, and Cloud Telephony Router.

Runs 24/7 on Render (cloud.anshuka.in) so Aman's rooted Android device (RMX1941)
can stay online, receive/dial cellular and WhatsApp calls via AI, relay mobile
notifications/events, and accept remote ADB over WebSockets even when the home
PC is completely powered off.
"""

import asyncio
import hmac
import json
import os
import secrets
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
        self.recent_server_recordings: List[Dict[str, Any]] = []
        self.truth_events: List[Dict[str, Any]] = []
        self.scheduled_callbacks: List[Dict[str, Any]] = []
        self._state_file = "/tmp/rahu_cloud_bridge_state.json"
        self._load_persisted_state()

    def _load_persisted_state(self) -> None:
        try:
            if not os.path.exists(self._state_file):
                return
            with open(self._state_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                self.recent_call_logs = list(data.get("recent_call_logs") or [])[:MAX_CALL_LOGS]
                self.recent_server_recordings = list(data.get("recent_server_recordings") or [])[:30]
                self.scheduled_callbacks = list(data.get("scheduled_callbacks") or [])[:30]
                self.truth_events = list(data.get("truth_events") or [])[:MAX_TRUTH_EVENTS]
        except Exception as err:
            print(f"[CloudBridge] State load notice: {err}")

    def _save_persisted_state(self) -> None:
        try:
            payload = {
                "recent_call_logs": self.recent_call_logs[:MAX_CALL_LOGS],
                "recent_server_recordings": self.recent_server_recordings[:30],
                "scheduled_callbacks": self.scheduled_callbacks[:30],
                "truth_events": self.truth_events[:MAX_TRUTH_EVENTS],
            }
            with open(self._state_file, "w", encoding="utf-8") as f:
                json.dump(payload, f)
        except Exception as err:
            print(f"[CloudBridge] State save notice: {err}")

    def add_scheduled_callback(
        self,
        delay_minutes: int,
        topic: str,
        mode: str = "in_app",
        target_phone: str = "",
        device_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        trigger_at_ms = now_ms + max(1, int(delay_minutes)) * 60 * 1000
        item = {
            "id": f"cb_{now_ms}_{secrets.token_hex(3)}",
            "delayMinutes": max(1, int(delay_minutes)),
            "triggerAtMs": trigger_at_ms,
            "topic": topic or "वेबसाइट / सिस्टम अपडेट",
            "mode": "cellular_sim" if mode == "cellular_sim" or bool(target_phone.strip()) else "in_app",
            "targetPhone": target_phone.strip(),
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
        elif m_type == "INCOMING_CALL":
            state["callState"] = "RINGING"
            state["activeCall"] = {
                "channel": msg.get("channel") or "cellular",
                "caller": msg.get("caller") or "Unknown",
                "ringing": True,
                "aiAttended": False,
                "startedAt": now_ms,
                "durationSeconds": 0,
                "turns": [],
            }
            print(f"[CloudBridge:{device_id}] Incoming {state['activeCall']['channel']} call from {state['activeCall']['caller']}")
        elif m_type == "CALL_ANSWERED":
            state["callState"] = "IN_CALL"
            by_who = msg.get("by", "AI")
            active = state.get("activeCall")
            if not isinstance(active, dict):
                active = {
                    "channel": msg.get("channel") or "cellular",
                    "caller": msg.get("caller") or "Unknown",
                    "ringing": False,
                    "aiAttended": by_who == "AI",
                    "startedAt": now_ms,
                    "durationSeconds": 0,
                    "turns": [],
                }
                state["activeCall"] = active
            else:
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
            if isinstance(active, dict):
                duration_sec = max(1, round((now_ms - int(active.get("startedAt", now_ms))) / 1000))
                record = {
                    "id": f"call_{now_ms}",
                    "deviceId": device_id,
                    "caller": active.get("caller", "Unknown"),
                    "channel": active.get("channel", "cellular"),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "durationSeconds": duration_sec,
                    "turnsCount": len(active.get("turns", [])),
                    "transcript": active.get("turns", []),
                    "handledBy": "Render Cloud Runner",
                }
                self._persist_call_record(record)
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

            matched = next((c for c in self.recent_call_logs if c.get("deviceId") == device_id and not c.get("recordingSessionId")), None)
            if matched:
                matched["recordingSessionId"] = rec_sid
                matched["audioTracks"] = audio_tracks
                if tracks_summary:
                    matched["tracksSummary"] = tracks_summary
                self._persist_call_record(matched, prepend=False)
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
            for r in self.recent_server_recordings:
                if now_ms - int(r.get("createdAtMs") or 0) > 180_000:
                    continue
                if c_digits and r.get("phoneSuffix") and c_digits != r.get("phoneSuffix"):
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
            loop = asyncio.get_running_loop()
            loop.run_in_executor(None, _sync_worker)
        except RuntimeError:
            pass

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

    async def broadcast_mobile_event(self, payload: Dict[str, Any]) -> int:
        delivered = 0
        raw = json.dumps(payload)
        for ws in list(self.mobile_events_sockets) + list(self.standby_live_sockets):
            try:
                await ws.send_text(raw)
                delivered += 1
            except Exception:
                self.mobile_events_sockets.discard(ws)
                self.standby_live_sockets.discard(ws)
        return delivered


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


@mobile_router.post("/ingest-event")
async def mobile_ingest_event(request: Request):
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")
    item = {
        "id": f"evt_{int(time.time() * 1000)}_{secrets.token_hex(3)}",
        "receivedAt": datetime.now(timezone.utc).isoformat(),
        **(payload if isinstance(payload, dict) else {"raw": payload}),
    }
    bridge_manager.truth_events.insert(0, item)
    del bridge_manager.truth_events[MAX_TRUTH_EVENTS:]
    bridge_manager._save_persisted_state()
    delivered = await bridge_manager.broadcast_mobile_event(item)
    return {
        "success": True,
        "eventId": item["id"],
        "deliveredClients": delivered,
        "storedCount": len(bridge_manager.truth_events),
    }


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
  </style>
</head>
<body>
  <div class="card">
    <h1>🛰️ राहु 24/7 क्लाउड टेलीफोनी (Render + Cloudflare)</h1>
    <div class="sub">Zero PC Dependency — आपका पीसी बंद होने पर भी मोबाइल कॉल, Gemini Live वॉयस AI और ADB ब्रिज सक्रिय रहते हैं।</div>
    <div class="row">
      <input id="secretInput" type="password" placeholder="Device Bridge Secret दर्ज करें" />
      <button class="b-slate" onclick="saveSecret()">सेव & कनेक्ट</button>
    </div>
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
  <script>
    const keyStore = 'rahu_bridge_secret';
    document.getElementById('secretInput').value = sessionStorage.getItem(keyStore) || '';
    function saveSecret() {
      sessionStorage.setItem(keyStore, document.getElementById('secretInput').value.trim());
      refresh();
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
    setInterval(refresh, 4000);
    refresh();
  </script>
</body>
</html>"""
