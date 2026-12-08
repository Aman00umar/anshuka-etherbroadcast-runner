#!/usr/bin/env python3
"""Unit tests for Cloud Runner multi-source PCM resampling and WAV mixing."""

import struct
import tempfile
import unittest
import wave
from pathlib import Path

from audio_recorder import CloudSessionAudioRecorder, resample_pcm16_mono


def _pack_samples(samples):
    return struct.pack(f"<{len(samples)}h", *samples)


def _read_wav_samples(path: Path):
    with wave.open(str(path), "rb") as wf:
        raw = wf.readframes(wf.getnframes())
        rate = wf.getframerate()
    count = len(raw) // 2
    return rate, list(struct.unpack(f"<{count}h", raw))


class AudioRecorderTests(unittest.TestCase):
    def test_resample_24k_to_16k(self):
        src = _pack_samples([(i - 120) * 100 for i in range(240)])
        dst = resample_pcm16_mono(src, 24000, 16000)
        self.assertEqual(len(dst), 160 * 2)

    def test_multi_track_wav_files_and_clamped_mix(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = CloudSessionAudioRecorder(
                session_id="cr_test_01",
                caller_number="+919999554484",
                persona_mode="in_call_attendant",
                client_has_local_recorder=True,
                base_dir=Path(tmp),
            )
            # Feed 24kHz AI audio + 16kHz client audio + co-pilot call line
            rec.append_ai_pcm(_pack_samples([20000] * 240), sample_rate=24000)
            rec.append_upstream_pcm(_pack_samples([20000] * 160), is_copilot_or_handover=False, is_in_call=True)
            rec.append_upstream_pcm(_pack_samples([-3000] * 160), is_copilot_or_handover=True, is_in_call=True)
            rec.append_transcript("AI", "नमस्ते!")
            meta = rec.finalize(upload_if_needed=False)

            self.assertIsNotNone(meta)
            session_dir = Path(tmp) / "cr_test_01"
            ai_rate, ai_samples = _read_wav_samples(session_dir / "ai_16k.wav")
            client_rate, _ = _read_wav_samples(session_dir / "client_16k.wav")
            line_rate, _ = _read_wav_samples(session_dir / "call_line_16k.wav")
            comb_rate, comb_samples = _read_wav_samples(session_dir / "combined_16k.wav")

            self.assertEqual(ai_rate, 16000)
            self.assertEqual(client_rate, 16000)
            self.assertEqual(line_rate, 16000)
            self.assertEqual(comb_rate, 16000)
            self.assertEqual(len(ai_samples), 160)
            self.assertEqual(comb_samples[0], 32767)


if __name__ == "__main__":
    unittest.main()
