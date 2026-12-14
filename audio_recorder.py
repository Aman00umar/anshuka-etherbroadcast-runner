#!/usr/bin/env python3
"""Server-side multi-source PCM/WAV recorder for Cloud Runner Gemini Live call sessions."""

from __future__ import annotations

import array
import base64
import json
import os
import shutil
import threading
import time
import wave
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests

CANONICAL_SAMPLE_RATE = 16000
BYTES_PER_MS_16K = 32  # 16000 samples/sec * 2 bytes/sample / 1000
SYNC_THRESHOLD_MS = 120
CLOUD_RECORDING_URL = os.environ.get("CLOUD_RECORDING_URL", "https://anshuka.in/api/live/recording")
CLOUD_RUNNER_RECORDING_URL = os.environ.get("CLOUD_RUNNER_RECORDING_URL", "https://cloud.anshuka.in/api/live/recording")
MAX_LOCAL_BACKUP_DIRS = 20
RECORDINGS_ROOT = Path(os.environ.get("RAHU_CALL_RECORDINGS_DIR", "/tmp/rahu_call_recordings"))


def resample_pcm16_mono(pcm_bytes: bytes, source_rate: int, target_rate: int = CANONICAL_SAMPLE_RATE) -> bytes:
    """Linearly resample signed 16-bit little-endian mono PCM between sample rates."""
    even_len = len(pcm_bytes) & ~1
    if even_len <= 0 or source_rate <= 0 or target_rate <= 0:
        return b""
    if source_rate == target_rate:
        return pcm_bytes[:even_len]

    src_samples = array.array("h")
    src_samples.frombytes(pcm_bytes[:even_len])
    if os.sys.byteorder != "little":
        src_samples.byteswap()

    n_src = len(src_samples)
    if n_src == 0:
        return b""

    n_dst = max(1, (n_src * target_rate) // source_rate)
    ratio = source_rate / float(target_rate)
    dst_samples = array.array("h", [0]) * n_dst

    for i in range(n_dst):
        pos = i * ratio
        idx0 = min(n_src - 1, int(pos))
        idx1 = min(n_src - 1, idx0 + 1)
        frac = pos - idx0
        val = int(round(src_samples[idx0] + (src_samples[idx1] - src_samples[idx0]) * frac))
        if val > 32767:
            val = 32767
        elif val < -32768:
            val = -32768
        dst_samples[i] = val

    if os.sys.byteorder != "little":
        dst_samples.byteswap()
    return dst_samples.tobytes()


def mix_pcm_files_to_wav(pcm_paths: List[Path], out_wav_path: Path, sample_rate: int = CANONICAL_SAMPLE_RATE) -> bool:
    """Mix multiple time-aligned 16-bit mono PCM files into a clamped WAV file."""
    active = [p for p in pcm_paths if p.exists() and p.stat().st_size > 1]
    if not active:
        return False

    max_len = max((p.stat().st_size & ~1) for p in active)
    if max_len <= 0:
        return False

    out_wav_path.parent.mkdir(parents=True, exist_ok=True)
    handles = [open(p, "rb") for p in active]
    chunk_bytes = 8192

    try:
        with wave.open(str(out_wav_path), "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(sample_rate)

            remaining = max_len
            while remaining > 0:
                step = min(chunk_bytes, remaining) & ~1
                if step <= 0:
                    break
                n_samples = step // 2
                accum = [0] * n_samples
                for fh in handles:
                    raw = fh.read(step)
                    if not raw:
                        continue
                    usable = len(raw) & ~1
                    if usable <= 0:
                        continue
                    arr = array.array("h")
                    arr.frombytes(raw[:usable])
                    if os.sys.byteorder != "little":
                        arr.byteswap()
                    for idx, sample in enumerate(arr):
                        accum[idx] += sample

                mixed = array.array(
                    "h",
                    (max(-32768, min(32767, v)) for v in accum),
                )
                if os.sys.byteorder != "little":
                    mixed.byteswap()
                wf.writeframes(mixed.tobytes())
                remaining -= step
        return True
    finally:
        for fh in handles:
            try:
                fh.close()
            except Exception:
                pass


def write_wav_from_pcm_file(pcm_path: Path, wav_path: Path, sample_rate: int = CANONICAL_SAMPLE_RATE) -> bool:
    if not pcm_path.exists() or pcm_path.stat().st_size <= 1:
        return False
    pcm_len = pcm_path.stat().st_size & ~1
    wav_path.parent.mkdir(parents=True, exist_ok=True)
    with open(pcm_path, "rb") as src, wave.open(str(wav_path), "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        remaining = pcm_len
        while remaining > 0:
            chunk = src.read(min(16384, remaining))
            if not chunk:
                break
            usable = len(chunk) & ~1
            if usable > 0:
                wf.writeframes(chunk[:usable])
            remaining -= len(chunk)
    return True


class _TimelineTrackWriter:
    def __init__(self, path: Path, started_at_ms: int) -> None:
        self.path = path
        self.started_at_ms = started_at_ms
        self.bytes_written = 0
        self._fh: Optional[Any] = None
        self._lock = threading.Lock()

    def write(self, pcm_16k: bytes, now_ms: Optional[int] = None) -> None:
        even_len = len(pcm_16k) & ~1
        if even_len <= 0:
            return
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._lock:
            if self._fh is None:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                self._fh = open(self.path, "wb")
            elapsed_ms = max(0, ts - self.started_at_ms)
            expected_offset = max(0, (elapsed_ms * BYTES_PER_MS_16K) - even_len) & ~1
            if expected_offset - self.bytes_written > (SYNC_THRESHOLD_MS * BYTES_PER_MS_16K):
                gap = min(expected_offset - self.bytes_written, 10 * 60 * 1000 * BYTES_PER_MS_16K) & ~1
                if gap > 0:
                    self._fh.write(b"\x00" * gap)
                    self.bytes_written += gap
            self._fh.write(pcm_16k[:even_len])
            self.bytes_written += even_len

    def close(self) -> int:
        with self._lock:
            if self._fh is not None:
                try:
                    self._fh.flush()
                    self._fh.close()
                except Exception:
                    pass
                self._fh = None
            return self.bytes_written


class CloudSessionAudioRecorder:
    """Captures server-seen AI, client, user, and call-line PCM tracks during a Live session."""

    def __init__(
        self,
        session_id: str,
        caller_number: str = "",
        persona_mode: str = "owner",
        client_has_local_recorder: bool = False,
        base_dir: Path = RECORDINGS_ROOT,
    ) -> None:
        self.session_id = session_id
        self.caller_number = caller_number or "unknown"
        self.persona_mode = persona_mode
        self.client_has_local_recorder = client_has_local_recorder
        self.started_at_ms = int(time.time() * 1000)
        self.session_dir = base_dir / session_id
        self.ai_writer = _TimelineTrackWriter(self.session_dir / "ai.pcm", self.started_at_ms)
        self.client_writer = _TimelineTrackWriter(self.session_dir / "client.pcm", self.started_at_ms)
        self.user_writer = _TimelineTrackWriter(self.session_dir / "user.pcm", self.started_at_ms)
        self.call_line_writer = _TimelineTrackWriter(self.session_dir / "call_line.pcm", self.started_at_ms)
        self.transcripts: List[Dict[str, Any]] = []
        self.ai_chunks_count = 0
        self._finalized = False

    def append_ai_pcm(self, pcm_bytes: bytes, sample_rate: int = 24000) -> None:
        canonical = resample_pcm16_mono(pcm_bytes, sample_rate, CANONICAL_SAMPLE_RATE)
        if canonical:
            self.ai_chunks_count += 1
            self.ai_writer.write(canonical)

    def append_upstream_pcm(self, pcm_bytes: bytes, is_copilot_or_handover: bool, is_in_call: bool) -> None:
        if not pcm_bytes:
            return
        if is_in_call:
            if is_copilot_or_handover:
                self.call_line_writer.write(pcm_bytes)
            else:
                self.client_writer.write(pcm_bytes)
        else:
            self.user_writer.write(pcm_bytes)

    def append_transcript(self, speaker: str, text: str) -> None:
        clean = (text or "").strip()
        if not clean:
            return
        now_ms = int(time.time() * 1000)
        if self.transcripts and self.transcripts[-1]["speaker"] == speaker and now_ms - self.transcripts[-1]["timestamp"] < 2500:
            self.transcripts[-1]["text"] = f"{self.transcripts[-1]['text']} {clean}".strip()
        else:
            self.transcripts.append({"speaker": speaker, "text": clean, "timestamp": now_ms})

    def finalize(
        self,
        upload_if_needed: bool = True,
        on_uploaded: Optional[Any] = None,
    ) -> Optional[Dict[str, Any]]:
        if self._finalized:
            return None
        self._finalized = True

        ai_bytes = self.ai_writer.close()
        client_bytes = self.client_writer.close()
        user_bytes = self.user_writer.close()
        call_line_bytes = self.call_line_writer.close()

        if ai_bytes + client_bytes + user_bytes + call_line_bytes <= 0:
            shutil.rmtree(self.session_dir, ignore_errors=True)
            return None

        duration_sec = max(1, round(((int(time.time() * 1000)) - self.started_at_ms) / 1000))
        ai_wav = self.session_dir / "ai_16k.wav"
        client_wav = self.session_dir / "client_16k.wav"
        user_wav = self.session_dir / "user_16k.wav"
        call_line_wav = self.session_dir / "call_line_16k.wav"
        combined_wav = self.session_dir / "combined_16k.wav"

        has_ai = write_wav_from_pcm_file(self.ai_writer.path, ai_wav)
        has_client = write_wav_from_pcm_file(self.client_writer.path, client_wav)
        has_user = write_wav_from_pcm_file(self.user_writer.path, user_wav)
        has_call_line = write_wav_from_pcm_file(self.call_line_writer.path, call_line_wav)
        has_combined = mix_pcm_files_to_wav(
            [self.ai_writer.path, self.client_writer.path, self.user_writer.path, self.call_line_writer.path],
            combined_wav,
        )

        for p in (self.ai_writer.path, self.client_writer.path, self.user_writer.path, self.call_line_writer.path):
            try:
                if p.exists():
                    p.unlink()
            except Exception:
                pass

        tracks_available = []
        if has_combined:
            tracks_available.append("combined")
        if has_ai:
            tracks_available.append("ai")
        if has_client:
            tracks_available.append("client")
        if has_user:
            tracks_available.append("user")
        if has_call_line:
            tracks_available.append("call_line")

        meta = {
            "sessionId": self.session_id,
            "callerNumber": self.caller_number,
            "personaMode": self.persona_mode,
            "durationSeconds": duration_sec,
            "clientHasLocalRecorder": self.client_has_local_recorder,
            "tracksAvailable": tracks_available,
            "transcripts": self.transcripts,
            "aiBytes": ai_bytes,
            "clientBytes": client_bytes,
            "userBytes": user_bytes,
            "callLineBytes": call_line_bytes,
        }
        try:
            (self.session_dir / "metadata.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

        if upload_if_needed and tracks_available:
            self._upload_backup(
                duration_sec,
                ai_wav if has_ai else None,
                user_wav if has_user else None,
                client_wav if has_client else None,
                call_line_wav if has_call_line else None,
                combined_wav if has_combined else None,
                on_uploaded=on_uploaded,
            )

        self._prune_old_dirs()
        return meta

    def _upload_backup(
        self,
        duration_sec: int,
        ai_wav: Optional[Path],
        user_wav: Optional[Path],
        client_wav: Optional[Path],
        call_line_wav: Optional[Path],
        combined_wav: Optional[Path],
        on_uploaded: Optional[Any] = None,
    ) -> None:
        def _b64(p: Optional[Path]) -> str:
            if p is None or not p.exists() or p.stat().st_size <= 44 or p.stat().st_size > 10 * 1024 * 1024:
                return ""
            return base64.b64encode(p.read_bytes()).decode("ascii")

        payload = {
            "sessionId": self.session_id,
            "visitorId": "cloud_runner_backup",
            "customerId": self.caller_number,
            "callerNumber": self.caller_number,
            "channel": "cellular" if self.persona_mode.startswith("in_call") else "live_voice",
            "sourceMode": f"cloud_runner:{self.persona_mode}",
            "durationSeconds": duration_sec,
            "transcripts": self.transcripts,
            "audioMime": "audio/wav",
            "combinedAudioBase64": _b64(combined_wav),
            "aiAudioBase64": _b64(ai_wav),
            "userAudioBase64": _b64(user_wav),
            "clientAudioBase64": _b64(client_wav) or _b64(call_line_wav),
            "callLineAudioBase64": _b64(call_line_wav),
            "agentChunksCount": self.ai_chunks_count,
        }

        def _post() -> None:
            for target_url in (CLOUD_RECORDING_URL, CLOUD_RUNNER_RECORDING_URL):
                try:
                    res = requests.post(target_url, json=payload, timeout=15)
                    if res.ok:
                        if callable(on_uploaded):
                            try:
                                on_uploaded(res.json())
                            except Exception:
                                pass
                        return
                except Exception as err:
                    print(f"[CloudAudioRecorder] Backup upload notice ({target_url}) for {self.session_id}: {err}")

        threading.Thread(target=_post, daemon=True).start()

    def _prune_old_dirs(self) -> None:
        root = self.session_dir.parent
        if not root.exists():
            return
        dirs = sorted((d for d in root.iterdir() if d.is_dir()), key=lambda d: d.stat().st_mtime)
        while len(dirs) > MAX_LOCAL_BACKUP_DIRS:
            oldest = dirs.pop(0)
            shutil.rmtree(oldest, ignore_errors=True)
