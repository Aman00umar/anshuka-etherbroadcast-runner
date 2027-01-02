#!/usr/bin/env python3
"""
ANSHUKA ETHER-BROADCAST (ईथर-प्रसारण) MULTI-SCENE CLOUD RUNNER
Aman Tech Solutions (ATS Platform) & EtherComm Sovereign Content Engine

24/7 Independent Serverless Cloud Service on Render.com:
- Receives HTTP triggers from Cloudflare Worker or autonomous cron
- Gemini 3.5 Flash Lite script generation with 3-scene narrative structure
- Gemini 3.8 Flash Lite TTS emotional Hindi voice synthesis
- Procedural multi-scene visual cards + dynamic slide transitions
- Continuous animated live audio waveform spectrum via FFmpeg
- Autonomous cross-publishing: YouTube Data API v3, Facebook Page Video, Instagram Reels
- Zero on-device dependency: runs 100% in the cloud within 512MB RAM
"""

import os
import sys
import re

try:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(line_buffering=True)
except Exception:
    pass
import gc
import io
import json
import array
import time
import base64
import wave
import subprocess
import requests
import asyncio
import threading
from pathlib import Path
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from google import genai
from google.genai import types
from fastapi.responses import FileResponse, HTMLResponse, Response
from pydantic import BaseModel
from typing import List, Optional, Dict, Any
from PIL import Image, ImageDraw, ImageFont
from audio_effects import build_mastered_broadcast_audio
from audio_recorder import CloudSessionAudioRecorder
from delhi_transit_live import (
    enrich_transit_options_with_live_buses,
    find_nearest_bus_stops,
    query_live_dtc_buses_for_route,
    query_nearby_live_buses_at_location,
    verify_boarded_bus_number,
)
from followup_reconciler import (
    IST_TZ as _RECON_IST_TZ,
    detect_deferred_followup_candidate,
    format_e164_in,
    reconcile_ecosystem_state,
    resolve_ist_followup_slot_ms,
    upsert_telephony_crm_store,
)
from device_bridge import (
    bridge_manager,
    fire_cloud_state_post,
    get_cloud_state,
    get_device_bridge_secret,
    handle_device_adb_ws,
    handle_device_bridge_ws,
    handle_mobile_events_ws,
    mobile_router,
    post_cloud_state,
    render_telephony_dashboard_html,
    require_bridge_auth,
    telephony_router,
)

app = FastAPI(title="Anshuka EtherBroadcast & Sovereign 24/7 Telephony Cloud Runner", version="2.7.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(telephony_router)
app.include_router(mobile_router)

# Concurrency lock to prevent multiple FFmpeg rendering pipelines from running simultaneously on 512MB RAM
PIPELINE_LOCK = threading.Lock()

WIDTH_LANDSCAPE = 1280
HEIGHT_LANDSCAPE = 720

BG_TOP = (10, 14, 23)
CARD_BG = (17, 24, 39)
CARD_BORDER = (31, 41, 55)
ACCENT_CYAN = (56, 189, 248)
ACCENT_EMERALD = (16, 185, 129)
ACCENT_GOLD = (250, 204, 21)
ACCENT_RED = (239, 68, 68)
TEXT_WHITE = (255, 255, 255)
TEXT_MUTED = (156, 163, 175)

ACCENT_PALETTE = {
    "gold": ACCENT_GOLD,
    "cyan": ACCENT_CYAN,
    "emerald": ACCENT_EMERALD,
    "red": ACCENT_RED,
}

RECORDS_CACHE = []

class TriggerRequest(BaseModel):
    customTopic: Optional[str] = None
    storyType: Optional[str] = "dev_journey"
    chatSummary: Optional[str] = None
    gitCommits: Optional[List[str]] = None
    issuesFaced: Optional[str] = None
    resultMilestone: Optional[str] = None
    timeTaken: Optional[str] = None
    providedScript: Optional[Dict[str, Any]] = None
    platforms: Optional[List[str]] = ["youtube", "facebook", "instagram"]
    privacyStatus: Optional[str] = "public"
    voicePersona: Optional[str] = "Puck"

def get_font_hi(size, bold=False):
    local_font = os.path.join(os.path.dirname(__file__), "fonts", "NotoSansDevanagari-Bold.ttf" if bold else "NotoSansDevanagari-Regular.ttf")
    candidate_paths = [
        local_font,
        "/usr/share/fonts/truetype/noto/NotoSansDevanagari-Bold.ttf" if bold else "/usr/share/fonts/truetype/noto/NotoSansDevanagari-Regular.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ]
    for p in candidate_paths:
        if os.path.exists(p):
            try:
                # Use RAQM layout engine for proper complex Devanagari ligatures/shaping
                return ImageFont.truetype(p, size, layout_engine=getattr(ImageFont.Layout, 'RAQM', None))
            except:
                try:
                    return ImageFont.truetype(p, size)
                except:
                    pass
    return ImageFont.load_default()

def get_font_en(size, bold=False):
    candidate_paths = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        os.path.join(os.path.dirname(__file__), "fonts", "NotoSansDevanagari-Bold.ttf" if bold else "NotoSansDevanagari-Regular.ttf"),
        "/usr/share/fonts/truetype/noto/NotoSansDevanagari-Bold.ttf" if bold else "/usr/share/fonts/truetype/noto/NotoSansDevanagari-Regular.ttf",
    ]
    for p in candidate_paths:
        if os.path.exists(p):
            try:
                return ImageFont.truetype(p, size)
            except:
                pass
    return ImageFont.load_default()

def draw_corner_brackets(draw, x1, y1, x2, y2, color, length=24, width=3):
    # Top-Left
    draw.line([x1, y1, x1 + length, y1], fill=color, width=width)
    draw.line([x1, y1, x1, y1 + length], fill=color, width=width)
    # Top-Right
    draw.line([x2 - length, y1, x2, y1], fill=color, width=width)
    draw.line([x2, y1, x2, y1 + length], fill=color, width=width)
    # Bottom-Left
    draw.line([x1, y2, x1 + length, y2], fill=color, width=width)
    draw.line([x1, y2 - length, x1, y2], fill=color, width=width)
    # Bottom-Right
    draw.line([x2 - length, y2, x2, y2], fill=color, width=width)
    draw.line([x2, y2 - length, x2, y2], fill=color, width=width)

def format_ass_time(seconds: float) -> str:
    hrs = int(seconds // 3600)
    mins = int((seconds % 3600) // 60)
    secs = seconds % 60
    return f"{hrs}:{mins:02d}:{secs:05.2f}"

def generate_ass_subtitles(dialogue: str, total_duration: float, ass_path: str, font_name: str = "Noto Sans Devanagari"):
    import re
    # Split by punctuation into natural spoken lines
    sentences = [s.strip() for s in re.split(r'[।!?\n.]+', dialogue) if s.strip()]
    if not sentences:
        sentences = [dialogue.strip()]

    total_len = sum(len(s) for s in sentences)
    ass_lines = [
        "[Script Info]",
        "ScriptType: v4.00+",
        f"PlayResX: {WIDTH_LANDSCAPE}",
        f"PlayResY: {HEIGHT_LANDSCAPE}",
        "",
        "[V4+ Styles]",
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding",
        f"Style: Default,{font_name},19,&H00FFFFFF,&H000000FF,&H00000000,&H80000000,1,0,0,0,100,100,0,0,1,2,0,2,95,95,225,1",
        "",
        "[Events]",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text"
    ]

    current_time = 0.0
    for s in sentences:
        dur = max(1.8, (len(s) / max(1, total_len)) * total_duration)
        if current_time + dur > total_duration:
            dur = max(0.5, total_duration - current_time)
        start_str = format_ass_time(current_time)
        end_str = format_ass_time(current_time + dur)
        clean_s = s.replace("\n", " ").strip()
        ass_lines.append(f"Dialogue: 0,{start_str},{end_str},Default,,0,0,0,,{{\\fad(150,150)}}{clean_s}")
        current_time += dur
        if current_time >= total_duration:
            break

    with open(ass_path, "w", encoding="utf-8") as f:
        f.write("\n".join(ass_lines))

def wrap_text(text, font, max_width, draw):
    words = text.split()
    lines = []
    current_line = []
    for word in words:
        test_line = " ".join(current_line + [word])
        bbox = draw.textbbox((0, 0), test_line, font=font)
        w = bbox[2] - bbox[0]
        if w <= max_width:
            current_line.append(word)
        else:
            if current_line:
                lines.append(" ".join(current_line))
            current_line = [word]
    if current_line:
        lines.append(" ".join(current_line))
    return lines

def create_scene_frame(scene, scene_idx, total_scenes, title, subtitle, out_png):
    im = Image.new("RGB", (WIDTH_LANDSCAPE, HEIGHT_LANDSCAPE), BG_TOP)
    draw = ImageDraw.Draw(im)

    accent_key = str(scene.get("accent", "")).lower()
    accent_color = ACCENT_PALETTE.get(accent_key, ACCENT_CYAN)

    # Top Header Bar (0 to 52)
    draw.rectangle([0, 0, WIDTH_LANDSCAPE, 52], fill=(15, 23, 42))
    draw.line([0, 52, WIDTH_LANDSCAPE, 52], fill=CARD_BORDER, width=2)

    font_brand = get_font_hi(19, bold=True)
    font_sub_brand = get_font_en(13, bold=True)
    brand_text = scene.get("brand", "सृजन की दास्तान")
    sub_brand_text = scene.get("subBrand", "BUILD IN PUBLIC")
    draw.text((40, 14), brand_text, font=font_brand, fill=ACCENT_GOLD)
    draw.text((230, 17), f"|   {sub_brand_text}  •  SCENE {scene_idx + 1}/{total_scenes}", font=font_sub_brand, fill=ACCENT_CYAN)

    # Live Badge with scene accent
    draw.rectangle([WIDTH_LANDSCAPE - 270, 10, WIDTH_LANDSCAPE - 30, 42], fill=(24, 32, 47), outline=CARD_BORDER)
    draw.ellipse([WIDTH_LANDSCAPE - 258, 22, WIDTH_LANDSCAPE - 248, 32], fill=accent_color)
    draw.text((WIDTH_LANDSCAPE - 238, 16), "ON-AIR  |  ATS PLATFORM", font=get_font_en(12, bold=True), fill=TEXT_WHITE)

    # 1. Hero Content Card (70 to 415 - Height 345)
    card_x1, card_y1, card_x2, card_y2 = 80, 70, WIDTH_LANDSCAPE - 80, 415
    draw.rectangle([card_x1, card_y1, card_x2, card_y2], fill=CARD_BG, outline=CARD_BORDER, width=2)
    draw.line([card_x1, card_y1, card_x2, card_y1], fill=accent_color, width=4)
    draw_corner_brackets(draw, card_x1, card_y1, card_x2, card_y2, accent_color, length=20, width=3)

    # Category Pill
    pill_tag = scene.get("tag", f"भाग {scene_idx + 1}")
    draw.rectangle([card_x1 + 25, card_y1 + 18, card_x1 + 340, card_y1 + 46], fill=(30, 41, 59), outline=accent_color)
    draw.text((card_x1 + 36, card_y1 + 22), f"★ {pill_tag}", font=get_font_hi(13, bold=True), fill=accent_color)

    # Scene Heading
    font_heading = get_font_hi(24, bold=True)
    h_lines = wrap_text(scene.get("heading", title), font_heading, card_x2 - card_x1 - 50, draw)
    ty = card_y1 + 58
    for hl in h_lines[:2]:
        draw.text((card_x1 + 25, ty), hl, font=font_heading, fill=TEXT_WHITE)
        ty += 32

    # Series Subtitle
    sub_text = f"{title}  •  {subtitle}" if subtitle else title
    draw.text((card_x1 + 25, ty + 2), sub_text, font=get_font_hi(14), fill=ACCENT_CYAN)
    ty += 22

    draw.line([card_x1 + 25, ty + 6, card_x2 - 25, ty + 6], fill=CARD_BORDER, width=1)
    ty += 16

    # Bullet Points (Max 2 with high readability & spacing)
    points = scene.get("points", [])
    font_pt = get_font_hi(16)
    for pt in points[:2]:
        draw.ellipse([card_x1 + 30, ty + 5, card_x1 + 38, ty + 13], fill=accent_color)
        pt_lines = wrap_text(pt, font_pt, card_x2 - card_x1 - 70, draw)
        for pl in pt_lines[:2]:
            draw.text((card_x1 + 48, ty), pl, font=font_pt, fill=TEXT_MUTED)
            ty += 23
        ty += 6

    draw.text((card_x1 + 25, card_y2 - 26), "वक्ता: अमन कुमार (Aman Kumar) — संस्थापक, Aman Tech Solutions", font=get_font_hi(12, bold=True), fill=ACCENT_GOLD)

    # 2. Dedicated Live Subtitle & Transcript Dock (425 to 505 - Height 80)
    sub_x1, sub_y1, sub_x2, sub_y2 = 80, 425, WIDTH_LANDSCAPE - 80, 505
    draw.rectangle([sub_x1, sub_y1, sub_x2, sub_y2], fill=(15, 23, 42), outline=(56, 189, 248), width=2)
    draw_corner_brackets(draw, sub_x1, sub_y1, sub_x2, sub_y2, (56, 189, 248), length=14, width=2)
    draw.text((sub_x1 + 20, sub_y1 + 6), "● लाइव ऑडियो उद्घोषणा  |  LIVE NEURAL SPEECH TRANSCRIPT", font=get_font_hi(11, bold=True), fill=ACCENT_CYAN)

    # 3. Dual Visualizer Container Box (Split Equalizer & Oscilloscope) (515 to 665 - Height 150)
    wave_x1, wave_y1, wave_x2, wave_y2 = 80, 515, WIDTH_LANDSCAPE - 80, 665
    draw.rectangle([wave_x1, wave_y1, wave_x2, wave_y2], fill=(13, 19, 33), outline=CARD_BORDER, width=2)
    draw_corner_brackets(draw, wave_x1, wave_y1, wave_x2, wave_y2, ACCENT_CYAN, length=16, width=2)
    mid_wave_x = (wave_x1 + wave_x2) // 2
    draw.line([mid_wave_x, wave_y1, mid_wave_x, wave_y2], fill=CARD_BORDER, width=1)
    draw.text((wave_x1 + 25, wave_y1 + 8), "FREQUENCY EQUALIZER SPECTRUM", font=get_font_en(11, bold=True), fill=ACCENT_CYAN)
    draw.text((mid_wave_x + 25, wave_y1 + 8), "AUDIO PEAK OSCILLOSCOPE", font=get_font_en(11, bold=True), fill=ACCENT_GOLD)

    # 4. Footer Bar (675 to 720)
    draw.rectangle([0, HEIGHT_LANDSCAPE - 45, WIDTH_LANDSCAPE, HEIGHT_LANDSCAPE], fill=(15, 23, 42))
    draw.line([0, HEIGHT_LANDSCAPE - 45, WIDTH_LANDSCAPE, HEIGHT_LANDSCAPE - 45], fill=CARD_BORDER, width=1)
    draw.text((30, HEIGHT_LANDSCAPE - 30), "मंच: anshuka.in   •   Aman Tech Solutions (Proprietor: Aman Kumar)", font=get_font_hi(12), fill=TEXT_MUTED)
    footer_right = scene.get("footerTag", "Real-Time Dev Journey & Build Chronicles")
    draw.text((WIDTH_LANDSCAPE - 360, HEIGHT_LANDSCAPE - 30), footer_right, font=get_font_en(11, bold=True), fill=ACCENT_GOLD)

    im.save(out_png)
    return wave_x1, wave_y1, wave_x2, wave_y2

def generate_script(api_key, custom_topic=None, story_context=None):
    story_context = story_context or {}
    chat_summary = story_context.get("chatSummary")
    git_commits = story_context.get("gitCommits")
    issues_faced = story_context.get("issuesFaced")
    result_milestone = story_context.get("resultMilestone")
    time_taken = story_context.get("timeTaken")
    story_type = story_context.get("storyType", "dev_journey")

    is_genesis = story_type == "genesis_archive"
    is_daily_log = story_type == "daily_log"
    is_qa_benchmark = (
        story_type == "tech_benchmark_qa" or
        "Q&A" in (custom_topic or "") or
        "सवाल" in (custom_topic or "") or
        "बेंचमार्क" in (custom_topic or "") or
        "वास्तुकला" in (custom_topic or "") or
        "बराबरी" in (custom_topic or "")
    )
    is_dev_journey = (
        is_genesis or is_daily_log or is_qa_benchmark or
        story_type == "dev_journey" or
        not custom_topic or
        "Dev" in (custom_topic or "") or
        "कोड" in (custom_topic or "") or
        "विकास" in (custom_topic or "")
    )
    is_wealth_of_truth = "सच्चाई की वेल्थ" in (custom_topic or "") or story_type == "wealth_of_truth"

    if is_qa_benchmark:
        prompt = f"""You are the Chief Technical Architect and candid engineering chronicler for "तकनीकी हकीकत और 2026 बेंचमार्क: सवाल-जवाब" (Technical Reality & 2026 Benchmark Q&A) by Aman Tech Solutions (Proprietor: Aman Kumar, anshuka.in).
Ethos:
- Raw, transparent engineering honesty in Question-and-Answer (सवाल-जवाब / Q&A) format.
- EDITORIAL ETHICS & CLOUD PARTNER RESPECT (संस्थापक का नैतिक निर्देश):
  * NEVER claim "शून्य थर्ड-पार्टी सब्सक्रिप्शन" or "हमारा अपना प्राइवेट डेटा-सेंटर"।
  * NEVER devalue, mock, or disrespect cloud providers (Google, Cloudflare, Render, Meta, YouTube) whose powerful APIs and infrastructure enable modern computing.
  * Professional Framing (हाइब्रिड आर्किटेक्चर): Frame our architecture as an intelligent, modular composition of industry-standard edge, AI, and container ecosystems. We honor and respect these platforms while engineering an autonomous, sovereign relay logic atop them.
  * RECURSIVE CHAT AUDIT: Weave in the founder's thoughtful reflections from today's IDE chat (the delicate balance between honesty and respecting cloud platforms, fixing broken font ligatures with RAQM, and adding lively dynamic animations).
- Candidly address:
  1. हम क्या कर रहे हैं? (Render 24/7 Cloud Runner Docker engine, FFmpeg dual dynamic visualizers - equalizer bars & peak oscilloscope, animated ASS subtitles, Gemini 2.5 neural TTS, Cloudflare D1 edge database orchestration, direct Meta Graph v21.0 & YouTube v3 broadcasting).
  2. कैसे स्टार्ट किया? (From first commit f861b55, 512MB RAM OOM crashes, debugging FFmpeg filters, solving audio drift, building edge D1 schemas).
  3. कितनी प्रगति कर रहे हैं? (50+ background services, 100+ tests, 12ms edge cold start, zero server-crash resilience).
  4. 2026 के आधुनिक टेक जगत से बराबरी (The 2026 Benchmark Check):
     - हम क्या सही कर रहे हैं? (स्वतंत्र डेवलपर की सूझबूझ, ₹0 अतिरिक्त लाइसेंस शुल्क, 15ms WebRTC लेटेंसी)।
     - हम क्या गलत कर रहे हैं या कहाँ पिछड़ रहे हैं? (मोबाइल CGNAT ट्रैवर्सल की बाधाएं, 3D जनरेटिव AI वीडियो की जगह 2D प्रोसीजरल ग्राफिक्स)।
     - क्या हम पिछड़ी हुई बातें कर रहे हैं? (पारंपरिक स्लो पोलिंग को खत्म कर इवेंट-ड्रिवन और SSE/WebSockets आर्किटेक्चर)।
- Tone: Thoughtful, technical, authoritative Hindi monologue (Devanagari script) suitable for spoken TTS audio.
- Focus Topic: {custom_topic or "ब्रॉडकास्ट वास्तुकला Q&A: 24/7 स्वायत्त इंजन और 2026 बेंचमार्क"}
{f"- Chat/Dev Context: {chat_summary}" if chat_summary else ""}
{f"- Git Commits: {', '.join(git_commits[:5]) if isinstance(git_commits, list) else git_commits}" if git_commits else ""}
{f"- Issues Faced: {issues_faced}" if issues_faced else ""}
{f"- Milestones: {result_milestone}" if result_milestone else ""}

Duration: 40 to 55 seconds (approx. 65-90 words).

Structure into 3 visual scenes:
1. Scene 1 (कड़ा सवाल): The provocative technical question & reality check.
2. Scene 2 (तकनीकी हकीकत): Grounded engineering architecture & real numbers.
3. Scene 3 (2026 बराबरी व आगे की दिशा): What we got right vs what lags, and future roadmap.

Output STRICT JSON:
{{
  "title": "Title with Q&A (e.g. 'ब्रॉडकास्ट वास्तुकला Q&A: 24/7 स्वायत्त इंजन का सच')",
  "subtitle": "अमन टेक सॉल्यूशंस • 2026 टेक बेंचमार्क Q&A",
  "dialogue": "Continuous spoken monologue in authentic Hindi Devanagari script for TTS voice",
  "summary": "1-sentence summary of this architectural Q&A",
  "tags": ["AmanKumar", "TechBenchmarkQA", "BroadcastArchitecture", "BuildingInPublic", "ATSPlatform"],
  "socialCaption": "Engaging Q&A caption with technical details, 2026 benchmark comparison, and roadmap hints for YouTube/Facebook/Instagram",
  "scenes": [
    {{
      "brand": "2026 टेक बेंचमार्क",
      "subBrand": "HARD QUESTION",
      "tag": "भाग १: कड़ा सवाल",
      "heading": "Catchy Scene 1 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "gold"
    }},
    {{
      "brand": "2026 टेक बेंचमार्क",
      "subBrand": "ENGINEERING TRUTH",
      "tag": "भाग २: तकनीकी हकीकत",
      "heading": "Catchy Scene 2 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "cyan"
    }},
    {{
      "brand": "2026 टेक बेंचमार्क",
      "subBrand": "BENCHMARK & ROADMAP",
      "tag": "भाग ३: 2026 बराबरी व आगे की दिशा",
      "heading": "Catchy Scene 3 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "emerald"
    }}
  ]
}}"""
    elif is_genesis:
        prompt = f"""You are the lead chronicler for "नींव से निर्माण तक: द एवोल्यूशन सीरीज" (The Genesis Archive) by Aman Tech Solutions (Proprietor: Aman Kumar, anshuka.in).
Ethos:
- Serialized architectural retrospective from day 1 to present stage.
- Tracing foundational decisions: early git commits, sovereign live voice, Firestore security hardening, P2P mesh, and edge database architecture.
- Tone: Thoughtful, technical, honest engineering journey. We are in active development mode ("सृजन का निरंतर सफर, विकास के नए क्षितिज"). NOT false final victory slogans, but progressive milestones and lessons learned.
- Future roadmap: Give viewers clear guidance/hints on where the platform is heading ("आगे की दिशा").

Context:
- Chapter Focus: {custom_topic or "नींव का पहला पत्थर और संप्रभु संकल्प"}
{f"- Commit Archive: {', '.join(git_commits[:5]) if isinstance(git_commits, list) else git_commits}" if git_commits else ""}
{f"- Core Hurdles Overcome: {issues_faced}" if issues_faced else ""}
{f"- Milestones Cleared: {result_milestone}" if result_milestone else ""}

Generate a short, captivating broadcast monologue in natural, authentic Hindi (Devanagari script).
Duration: 35 to 50 seconds (approx. 55-80 words).

Structure into 3 visual scenes:
1. Scene 1 (नींव और संकल्प): Architecture origin, initial idea, core technical hurdle.
2. Scene 2 (इंजीनियरिंग संघर्ष): Refactoring, commits pushed, trial and debugging.
3. Scene 3 (सीख और आगामी दिशा): Lessons learned, present state, and clear hints on the future roadmap.

Output STRICT JSON:
{{
  "title": "Poetic Chapter Title (e.g. 'अध्याय १: जब पहली बार स्क्रीन पर जागी संप्रभु आवाज़')",
  "subtitle": "अमन टेक सॉल्यूशंस • नींव से निर्माण तक (The Genesis Archive)",
  "dialogue": "Continuous spoken monologue in natural Hindi Devanagari script for TTS voice",
  "summary": "1-sentence summary of this foundational chapter",
  "tags": ["AmanKumar", "GenesisArchive", "BuildingInPublic", "ATSPlatform", "TechEvolution"],
  "socialCaption": "Engaging caption with chapter details and next milestone hints for YouTube/Facebook/Instagram",
  "scenes": [
    {{
      "brand": "नींव से निर्माण",
      "subBrand": "GENESIS ARCHIVE",
      "tag": "भाग १: नींव और संकल्प",
      "heading": "Catchy Scene 1 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "gold"
    }},
    {{
      "brand": "नींव से निर्माण",
      "subBrand": "THE STRUGGLE",
      "tag": "भाग २: इंजीनियरिंग संघर्ष",
      "heading": "Catchy Scene 2 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "cyan"
    }},
    {{
      "brand": "नींव से निर्माण",
      "subBrand": "NEXT HORIZON",
      "tag": "भाग ३: सीख और आगामी दिशा",
      "heading": "Catchy Scene 3 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "emerald"
    }}
  ]
}}"""
    elif is_daily_log:
        prompt = f"""You are the lead storyteller for "आज का फ्रंटलाइन विमर्श: दैनिक निर्माण लॉग" (Today's Daily Build Log) by Aman Tech Solutions (Proprietor: Aman Kumar, anshuka.in).
Ethos:
- Real-time build-in-public evening reflection: what we actually worked on TODAY.
- Honest, humble, active development mode: Ideas brainstormed in chat, features requested today, bugs debugged, and what we learned today.
- EDITORIAL ETHICS & CLOUD PARTNER RESPECT (संस्थापक का नैतिक निर्देश):
  * Openly reflect the founder's thoughtful deliberation: Aman Kumar reviewed today's live broadcast and noted that claiming 'zero third-party' is inaccurate, yet speaking disrespectfully or claiming complete dependency devalues the remarkable infrastructure provided by cloud partners (Google Gemini, Cloudflare, Render). Our true strength is an intelligent hybrid architecture—orchestrating world-class edge, AI, and container ecosystems into a sovereign autonomous relay.
  * Visual audit: Directly mention solving broken Devanagari font rendering using the RAQM engine, reviving invisible waveforms with dynamic equalizer bars and oscilloscope animations, and adding kinetic subtitles.
- Narrative harmony: Connects today's work to the foundational platform roots.
- Tone: Inspiring, conversational, authentic Hindi spoken voice (NOT literal, NO superficial victory claims, genuine progress).

Context from Today's Work:
- Today's Focus: {custom_topic or "आज का वास्तविक कोडिंग विमर्श और फ्रंटलाइन प्रगति"}
{f"- Today's Chat & Feature Brainstorms: {chat_summary}" if chat_summary else ""}
{f"- Today's Git Commits & Pushes: {', '.join(git_commits[:5]) if isinstance(git_commits, list) else git_commits}" if git_commits else ""}
{f"- Today's Hurdles Tackled: {issues_faced}" if issues_faced else ""}
{f"- Today's Milestone: {result_milestone}" if result_milestone else ""}

Generate a short, captivating broadcast monologue in natural, authentic Hindi.
Duration: 35 to 50 seconds (approx. 55-80 words).

Structure into 3 visual scenes:
1. Scene 1 (आज का विचार और विमर्श): What feature we brainstormed today in chat, what user request came in.
2. Scene 2 (वास्तविक कोडिंग और चुनौतियाँ): Real bugs hit today, fixes made, git commits pushed.
3. Scene 3 (आज की सीख और कल का लक्ष्य): Lessons learned today, tonight's status, and tomorrow's immediate next step.

Output STRICT JSON:
{{
  "title": "Poetic Daily Title (e.g. 'आज का विमर्श: जब चैट के सुझाव बने कोड की धड़कन')",
  "subtitle": "अमन टेक सॉल्यूशंस • दैनिक निर्माण लॉग (Daily Build Log)",
  "dialogue": "Continuous spoken monologue in natural Hindi Devanagari script for TTS voice",
  "summary": "1-sentence summary of today's real build work",
  "tags": ["AmanKumar", "DailyBuildLog", "BuildingInPublic", "ATSPlatform", "DevChronicles"],
  "socialCaption": "Engaging evening reflection caption with today's learnings and tomorrow's goals",
  "scenes": [
    {{
      "brand": "दैनिक निर्माण लॉग",
      "subBrand": "TODAY'S DIALOGUE",
      "tag": "भाग १: आज का विमर्श",
      "heading": "Catchy Scene 1 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "gold"
    }},
    {{
      "brand": "दैनिक निर्माण लॉग",
      "subBrand": "DEBUG & COMMIT",
      "tag": "भाग २: कोडिंग और समाधान",
      "heading": "Catchy Scene 2 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "cyan"
    }},
    {{
      "brand": "दैनिक निर्माण लॉग",
      "subBrand": "TOMORROW'S GOAL",
      "tag": "भाग ३: सीख और कल का लक्ष्य",
      "heading": "Catchy Scene 3 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "emerald"
    }}
  ]
}}"""
    elif is_wealth_of_truth:
        prompt = f"""You are the philosophical content architect for "सच्चाई की वेल्थ — जीवन, संप्रभुता और तकनीक" by Aman Tech Solutions (Proprietor: Aman Kumar, anshuka.in).
Ethos:
- Truth, digital sovereignty, authentic wealth, and technological empowerment.
- Philosophical reflections bridging timeless human wisdom with sovereign digital tools (ATS Platform, EtherComm, anshuka.in).
Target Topic: "{custom_topic or 'सच्चाई की वेल्थ: डिजिटल युग में संप्रभुता का अर्थ'}"

Generate a short, inspiring broadcast monologue in natural, evocative Hindi.
Duration: 35 to 45 seconds (approx. 50-70 words).

Structure into 3 visual scenes:
1. Scene 1 (चिंतन और सत्य): Philosophical opening question or reality check.
2. Scene 2 (संप्रभु तकनीक और समाधान): EtherComm, ATS Platform, true sovereignty.
3. Scene 3 (आत्मविश्वास और आह्वान): anshuka.in and living with authentic digital freedom.

Output STRICT JSON:
{{
  "title": "Short Hindi title (max 7-9 words, e.g. 'सच्चाई की वेल्थ: जब तकनीक इंसान की ताकत बने')",
  "subtitle": "अमन टेक सॉल्यूशंस • सच्चाई की वेल्थ",
  "dialogue": "Continuous spoken monologue in evocative Hindi Devanagari script for TTS voice",
  "summary": "1-sentence summary",
  "tags": ["AmanKumar", "सच्चाईकीवेल्थ", "DigitalSovereignty", "ATSPlatform", "WealthOfTruth"],
  "socialCaption": "Short engaging post caption with hashtags for YouTube/Facebook/Instagram",
  "scenes": [
    {{
      "brand": "सच्चाई की वेल्थ",
      "subBrand": "TRUTH OF WEALTH",
      "tag": "भाग १: चिंतन और सत्य",
      "heading": "Catchy Scene 1 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "gold"
    }},
    {{
      "brand": "सच्चाई की वेल्थ",
      "subBrand": "SOVEREIGN VALUE",
      "tag": "भाग २: संप्रभु तकनीक",
      "heading": "Catchy Scene 2 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "cyan"
    }},
    {{
      "brand": "सच्चाई की वेल्थ",
      "subBrand": "HUMAN EMPOWERMENT",
      "tag": "भाग ३: आत्मविश्वास और आह्वान",
      "heading": "Catchy Scene 3 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "emerald"
    }}
  ]
}}"""
    else:
        prompt = f"""You are the lead content architect for "ईथर-प्रसारण" (EtherBroadcast) by Aman Tech Solutions (Proprietor: Aman Kumar).
Ethos:
- Sovereign AI Agents and Autonomous Workflow Automation (ATS Platform, anshuka.in)
- EtherComm decentralized P2P mesh communication
Target Topic: "{custom_topic}"

Generate a short, powerful, conversational broadcast monologue in natural, authentic Hindi.
Duration: 35 to 45 seconds of speech (approx. 50-70 words).

Structure the broadcast into 3 visual scenes:
1. Scene 1 (समस्या या पृष्ठभूमि): Intriguing opening question or reality check.
2. Scene 2 (सॉवरेन तकनीक व समाधान): ATS Platform, EtherComm, Sovereign AI.
3. Scene 3 (संप्रभु विजन व परिणाम): anshuka.in and digital sovereignty.

Output STRICT JSON:
{{
  "title": "Short Hindi title (max 7-9 words)",
  "subtitle": "अमन टेक सॉल्यूशंस ईथर-प्रसारण",
  "dialogue": "Continuous spoken monologue in natural Hindi Devanagari script for TTS voice",
  "summary": "1-sentence summary",
  "tags": ["Aman Kumar", "ATS Platform", "EtherComm", "Sovereign AI"],
  "socialCaption": "Short engaging post caption with hashtags for YouTube/Facebook/Instagram",
  "scenes": [
    {{
      "brand": "ईथर-प्रसारण",
      "subBrand": "ETHER-BROADCAST",
      "tag": "भाग १: पृष्ठभूमि और समस्या",
      "heading": "Catchy Scene 1 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "gold"
    }},
    {{
      "brand": "ईथर-प्रसारण",
      "subBrand": "SOVEREIGN TECH",
      "tag": "भाग २: सॉवरेन समाधान",
      "heading": "Catchy Scene 2 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "cyan"
    }},
    {{
      "brand": "ईथर-प्रसारण",
      "subBrand": "FUTURE VISION",
      "tag": "भाग ३: संप्रभु भविष्य",
      "heading": "Catchy Scene 3 Title in Hindi (max 5-7 words)",
      "points": ["Short punchy highlight 1", "Short punchy highlight 2"],
      "accent": "emerald"
    }}
  ]
}}"""

    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={api_key}"
    res = requests.post(
        url,
        json={
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        },
        timeout=15,
    )
    if res.status_code != 200:
        raise RuntimeError(f"Script generation failed: {res.text}")
    data = res.json()
    text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
    if text.startswith("```json"):
        text = text[7:-3].strip()
    elif text.startswith("```"):
        text = text[3:-3].strip()
    parsed = json.loads(text)
    
    # Safe fallback if scenes array is missing
    if "scenes" not in parsed or not isinstance(parsed["scenes"], list) or len(parsed["scenes"]) == 0:
        parsed["scenes"] = [
            {
                "brand": "सृजन की दास्तान",
                "subBrand": "BUILD IN PUBLIC",
                "tag": "भाग १: विचार और चुनौती",
                "heading": parsed.get("title", "विकास का नया अध्याय"),
                "points": ["नई आवश्यकताओं का विश्लेषण", "आर्किटेक्चरल चुनौतियों का समाधान"],
                "accent": "gold"
            },
            {
                "brand": "सृजन की दास्तान",
                "subBrand": "CODE & COMMIT",
                "tag": "भाग २: कोडिंग और समाधान",
                "heading": "गिट कमिट्स और डीप इंजीनियरिंग",
                "points": ["चैट संवाद से समाधान का निर्माण", "निरंतर कोड रिफैक्टरिंग और परीक्षण"],
                "accent": "cyan"
            },
            {
                "brand": "सृजन की दास्तान",
                "subBrand": "LIVE RESULTS",
                "tag": "भाग ३: सफलता और परिणाम",
                "heading": "लाइव डिप्लॉयमेंट और परिणाम",
                "points": ["क्लाउड व एज पर सफल एक्ज़ीक्यूशन", "anshuka.in पर लाइव प्लेटफॉर्म"],
                "accent": "emerald"
            }
        ]
    return parsed

def synthesize_audio(api_key, text, voice="Puck"):
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.8-flash-lite-tts:generateContent?key={api_key}"
    body = {
        "contents": [{"parts": [{"text": text}]}],
        "generationConfig": {
            "responseModalities": ["AUDIO"],
            "speechConfig": {
                "voiceConfig": {
                    "prebuiltVoiceConfig": {
                        "voiceName": voice
                    }
                }
            }
        }
    }
    res = requests.post(url, json=body, timeout=30)
    if res.status_code != 200:
        raise RuntimeError(f"TTS synthesis failed: {res.text}")
    data = res.json()
    part = data["candidates"][0]["content"]["parts"][0]
    raw_b64 = part["inlineData"]["data"]
    return base64.b64decode(raw_b64)

def get_youtube_token():
    client_id = os.environ.get("GOOGLE_CLIENT_ID")
    client_secret = os.environ.get("GOOGLE_CLIENT_SECRET")
    refresh_token = os.environ.get("YOUTUBE_REFRESH_TOKEN")
    if not (client_id and client_secret and refresh_token):
        return None
    res = requests.post("https://oauth2.googleapis.com/token", data={
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "grant_type": "refresh_token"
    }, timeout=10)
    if res.status_code == 200:
        return res.json().get("access_token")
    return None

def upload_youtube_video(token, mp4_path, title, description, tags, privacy="public"):
    requested_privacy = (privacy or "public").strip().lower()
    metadata = {
        "snippet": {
            "title": title,
            "description": description,
            "tags": tags,
            "categoryId": "28"
        },
        "status": {
            "privacyStatus": requested_privacy,
            "selfDeclaredMadeForKids": False
        }
    }
    with open(mp4_path, "rb") as f:
        video_bytes = f.read()

    init_res = requests.post(
        "https://www.googleapis.com/upload/youtube/v3/videos?uploadType=resumable&part=snippet,status",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json; charset=UTF-8",
            "X-Upload-Content-Length": str(len(video_bytes)),
            "X-Upload-Content-Type": "video/mp4"
        },
        json=metadata,
        timeout=15
    )
    if init_res.status_code not in (200, 201):
        raise RuntimeError(f"YouTube upload init failed: {init_res.text}")

    upload_url = init_res.headers.get("location")
    upload_res = requests.put(
        upload_url,
        headers={
            "Content-Type": "video/mp4",
            "Content-Length": str(len(video_bytes))
        },
        data=video_bytes,
        timeout=180
    )
    if upload_res.status_code not in (200, 201):
        raise RuntimeError(f"YouTube upload transfer failed: {upload_res.text}")
    data = upload_res.json()
    vid = data.get("id")
    actual_privacy = ((data.get("status") or {}).get("privacyStatus")) or requested_privacy
    locked_private = requested_privacy != "private" and actual_privacy == "private"
    out = {
        "videoId": vid,
        "url": f"https://youtube.com/watch?v={vid}",
        "requestedPrivacyStatus": requested_privacy,
        "actualPrivacyStatus": actual_privacy,
        "lockedPrivateByUnverifiedApi": locked_private,
    }
    if locked_private:
        out["warning"] = (
            "YouTube API forced this upload to 'private' because the Google Cloud OAuth project "
            "has not yet passed YouTube API Compliance Audit."
        )
    return out


def fetch_youtube_direct_updates(limit: int = 5) -> Dict[str, Any]:
    token = get_youtube_token()
    if not token:
        pc_res = execute_pc_bridge_tool("getYouTubeUpdates", {"limit": limit}, timeout_sec=10.0)
        if pc_res:
            return pc_res
        return {"success": False, "error": "YouTube OAuth token missing/expired on Cloud Runner and PC bridge."}
    safe_limit = max(1, min(10, int(limit or 5)))
    try:
        s_res = requests.get(
            "https://www.googleapis.com/youtube/v3/search",
            params={"part": "snippet", "forMine": "true", "type": "video", "maxResults": safe_limit, "order": "date"},
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )
        if not s_res.ok:
            return {"success": False, "error": f"YouTube search HTTP {s_res.status_code}: {s_res.text[:200]}"}
        ids = [it.get("id", {}).get("videoId") for it in (s_res.json().get("items") or []) if it.get("id", {}).get("videoId")]
        if not ids:
            return {"success": True, "count": 0, "videos": []}
        v_res = requests.get(
            "https://www.googleapis.com/youtube/v3/videos",
            params={"part": "snippet,status,statistics", "id": ",".join(ids)},
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )
        videos = []
        for it in (v_res.json().get("items") or []):
            vid = it.get("id")
            comments = []
            try:
                c_res = requests.get(
                    "https://www.googleapis.com/youtube/v3/commentThreads",
                    params={"part": "snippet", "videoId": vid, "maxResults": 8, "order": "time"},
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=8,
                )
                if c_res.ok:
                    for c in (c_res.json().get("items") or []):
                        snip = ((c.get("snippet") or {}).get("topLevelComment") or {}).get("snippet") or {}
                        comments.append({
                            "commentId": c.get("id"),
                            "author": snip.get("authorDisplayName") or "Viewer",
                            "text": snip.get("textOriginal") or "",
                            "publishedAt": snip.get("publishedAt") or "",
                            "replyCount": (c.get("snippet") or {}).get("totalReplyCount") or 0,
                        })
            except Exception:
                pass
            videos.append({
                "id": vid,
                "title": (it.get("snippet") or {}).get("title") or "Video",
                "privacyStatus": (it.get("status") or {}).get("privacyStatus") or "unknown",
                "viewCount": (it.get("statistics") or {}).get("viewCount") or "0",
                "commentCount": (it.get("statistics") or {}).get("commentCount") or "0",
                "url": f"https://youtube.com/watch?v={vid}",
                "comments": comments,
            })
        return {"success": True, "count": len(videos), "videos": videos}
    except Exception as err:
        return {"success": False, "error": str(err)}


def reply_youtube_direct_comment(comment_id: str, message: str) -> Dict[str, Any]:
    token = get_youtube_token()
    if not token:
        pc_res = execute_pc_bridge_tool("replyToYouTubeComment", {"commentId": comment_id, "message": message}, timeout_sec=10.0)
        if pc_res:
            return pc_res
        return {"success": False, "error": "YouTube OAuth token missing/expired."}
    try:
        r = requests.post(
            "https://www.googleapis.com/youtube/v3/comments?part=snippet",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"snippet": {"parentId": comment_id, "textOriginal": message}},
            timeout=10,
        )
        if not r.ok:
            return {"success": False, "statusCode": r.status_code, "error": r.text[:220]}
        return {"success": True, "commentId": r.json().get("id"), "message": "Reply posted on YouTube."}
    except Exception as err:
        return {"success": False, "error": str(err)}


def update_youtube_direct_privacy(video_id: str, privacy_status: str = "public") -> Dict[str, Any]:
    req_priv = (privacy_status or "public").strip().lower()
    token = get_youtube_token()
    if not token:
        pc_res = execute_pc_bridge_tool("setYouTubeVideoPrivacy", {"videoId": video_id, "privacyStatus": req_priv}, timeout_sec=10.0)
        if pc_res:
            return pc_res
        return {"success": False, "error": "YouTube OAuth token missing/expired."}
    try:
        r = requests.put(
            "https://www.googleapis.com/youtube/v3/videos?part=status",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"id": video_id, "status": {"privacyStatus": req_priv, "selfDeclaredMadeForKids": False}},
            timeout=10,
        )
        if not r.ok:
            return {"success": False, "statusCode": r.status_code, "error": r.text[:220]}
        actual = ((r.json().get("status") or {}).get("privacyStatus")) or req_priv
        locked = req_priv != "private" and actual == "private"
        return {
            "success": True,
            "videoId": video_id,
            "requestedPrivacyStatus": req_priv,
            "actualPrivacyStatus": actual,
            "lockedPrivateByUnverifiedApi": locked,
            **({"warning": "YouTube kept this video 'private' due to Unverified API Project audit restriction."} if locked else {}),
        }
    except Exception as err:
        return {"success": False, "error": str(err)}

def publish_facebook_video(page_token, page_id, mp4_path, title, description):
    with open(mp4_path, "rb") as f:
        res = requests.post(
            f"https://graph.facebook.com/v21.0/{page_id}/videos",
            data={
                "access_token": page_token,
                "title": title,
                "description": description,
            },
            files={"source": f},
            timeout=180
        )
    if res.status_code in (200, 201):
        data = res.json()
        vid = data.get("id")
        return {"success": True, "targetId": vid, "url": f"https://www.facebook.com/{page_id}/videos/{vid}"}
    return {"success": False, "error": res.text}

def publish_instagram_reel(token, ig_user_id, public_video_url, caption):
    # Step 1: Create IG Reels Media Container
    init_res = requests.post(
        f"https://graph.facebook.com/v21.0/{ig_user_id}/media",
        data={
            "access_token": token,
            "media_type": "REELS",
            "video_url": public_video_url,
            "caption": caption
        },
        timeout=30
    )
    if init_res.status_code not in (200, 201):
        return {"success": False, "error": f"Container creation failed: {init_res.text}"}
    
    creation_id = init_res.json().get("id")

    # Step 2: Poll container status until FINISHED
    for _ in range(12):
        time.sleep(6)
        st_res = requests.get(
            f"https://graph.facebook.com/v21.0/{creation_id}",
            params={"access_token": token, "fields": "status_code"},
            timeout=10
        )
        if st_res.status_code == 200:
            st = st_res.json().get("status_code")
            if st == "FINISHED":
                break
            elif st == "ERROR":
                return {"success": False, "error": "Instagram video processing failed"}

    # Step 3: Publish container
    pub_res = requests.post(
        f"https://graph.facebook.com/v21.0/{ig_user_id}/media_publish",
        data={
            "access_token": token,
            "creation_id": creation_id
        },
        timeout=30
    )
    if pub_res.status_code in (200, 201):
        pid = pub_res.json().get("id")
        permalink = f"https://www.instagram.com/reel/{pid}"
        try:
            p_res = requests.get(f"https://graph.facebook.com/v21.0/{pid}?fields=permalink&access_token={token}", timeout=10)
            if p_res.status_code == 200 and p_res.json().get("permalink"):
                permalink = p_res.json().get("permalink")
        except:
            pass
        return {"success": True, "targetId": pid, "url": permalink}
    return {"success": False, "error": f"Publish failed: {pub_res.text}"}

@app.get("/health")
def health():
    snap = bridge_manager.get_status_snapshot()
    return {
        "status": "active",
        "service": "Anshuka EtherBroadcast & Sovereign 24/7 Telephony Cloud Runner",
        "ethos": "सच्चाई की वेल्थ — अमन टेक सॉल्यूशंस",
        "platform": "Render Serverless Cloud + Cloudflare",
        "cloudEndpoint": "https://cloud.anshuka.in",
        "independentMode": True,
        "multiSceneEnabled": True,
        "telephonyBridgeEnabled": True,
        "connectedDevices": snap["connectedCount"],
        "adbTunnelReady": snap["adbTunnelReady"],
    }


@app.get("/telephony", response_class=HTMLResponse)
def telephony_dashboard():
    return HTMLResponse(content=render_telephony_dashboard_html())


@app.websocket("/api/device-bridge")
async def device_bridge_ws(websocket: WebSocket):
    await handle_device_bridge_ws(websocket)


@app.websocket("/api/device-adb")
async def device_adb_ws(websocket: WebSocket):
    await handle_device_adb_ws(websocket)


@app.websocket("/api/mobile/events")
async def mobile_events_ws(websocket: WebSocket):
    await handle_mobile_events_ws(websocket)

@app.get("/media/{filename}")
def serve_media(filename: str):
    file_path = os.path.join("/tmp", filename)
    if os.path.exists(file_path):
        return FileResponse(file_path, media_type="video/mp4")
    raise HTTPException(status_code=404, detail="File not found")


def _safe_rec_dir(session_id: str) -> Optional[Path]:
    clean = "".join(c for c in str(session_id or "") if c.isalnum() or c in "_-")
    if not clean:
        return None
    base_dir = Path(os.environ.get("RAHU_CALL_RECORDINGS_DIR", "/tmp/rahu_call_recordings"))
    d = base_dir / clean
    return d if d.exists() else None


def _collect_cloud_recordings(limit: int = 40) -> List[Dict[str, Any]]:
    by_sid: Dict[str, Dict[str, Any]] = {}
    base_dir = Path(os.environ.get("RAHU_CALL_RECORDINGS_DIR", "/tmp/rahu_call_recordings"))
    if base_dir.exists():
        for d in sorted(base_dir.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
            if not d.is_dir():
                continue
            sid = d.name
            meta_file = d / "metadata.json"
            meta: Dict[str, Any] = {}
            if meta_file.exists():
                try:
                    meta = json.loads(meta_file.read_text(encoding="utf-8"))
                except Exception:
                    meta = {}
            tracks = []
            playback_urls: Dict[str, str] = {}
            for t_name in ("combined", "ai", "client", "user", "call_line"):
                wav = d / f"{t_name}.wav"
                if wav.exists() and wav.stat().st_size > 44:
                    tracks.append(t_name)
                    playback_urls[t_name] = f"https://cloud.anshuka.in/api/telephony/recording/audio?sessionId={sid}&track={t_name}"
            if tracks:
                c_num = str(meta.get("callerNumber") or "Unknown")
                mem_entry = _lookup_learned_memory(c_num) or {}
                crm_entry = _lookup_local_crm_contact(c_num) or {}
                c_name = str(
                    meta.get("callerName")
                    or mem_entry.get("displayName")
                    or crm_entry.get("displayName")
                    or ""
                ).strip()
                c_desc = str(
                    meta.get("callerDescription")
                    or mem_entry.get("summary")
                    or crm_entry.get("summary")
                    or crm_entry.get("notes")
                    or ""
                ).strip()
                by_sid[sid] = {
                    "id": sid,
                    "sessionId": sid,
                    "callerNumber": c_num,
                    "callerName": c_name,
                    "callerDescription": c_desc,
                    "relationship": str(meta.get("relationship") or mem_entry.get("relationship") or crm_entry.get("relationship") or "").strip(),
                    "direction": str(meta.get("direction") or "inbound"),
                    "summary": str(meta.get("summary") or "").strip(),
                    "personaMode": meta.get("personaMode") or "cloud_runner",
                    "durationSeconds": int(meta.get("durationSeconds") or 0),
                    "hasAudio": True,
                    "tracksAvailable": tracks,
                    "playbackUrls": playback_urls,
                    "transcripts": meta.get("transcripts") or [],
                    "createdAt": datetime.fromtimestamp(d.stat().st_mtime, tz=timezone.utc).isoformat(),
                    "source": "cloud_runner",
                }
    for rec in bridge_manager.recent_server_recordings:
        sid = str(rec.get("sessionId") or "")
        if sid and sid not in by_sid:
            tracks = rec.get("tracksAvailable") or ["combined"]
            pb = {t: f"https://cloud.anshuka.in/api/telephony/recording/audio?sessionId={sid}&track={t}" for t in tracks}
            c_num = str(rec.get("callerNumber") or "Unknown")
            mem_entry = _lookup_learned_memory(c_num) or {}
            by_sid[sid] = {
                "id": sid,
                "sessionId": sid,
                "callerNumber": c_num,
                "callerName": str(rec.get("callerName") or mem_entry.get("displayName") or "").strip(),
                "callerDescription": str(rec.get("callerDescription") or mem_entry.get("summary") or "").strip(),
                "relationship": str(rec.get("relationship") or mem_entry.get("relationship") or "").strip(),
                "direction": str(rec.get("direction") or "inbound"),
                "summary": str(rec.get("summary") or "").strip(),
                "durationSeconds": 0,
                "hasAudio": True,
                "tracksAvailable": tracks,
                "playbackUrls": pb,
                "transcripts": [],
                "createdAt": datetime.fromtimestamp(int(rec.get("createdAtMs") or 0) / 1000.0, tz=timezone.utc).isoformat(),
                "source": "cloud_bridge",
            }
    return list(by_sid.values())[:limit]


def _extract_active_wav_bytes(wav_path: Path, max_bytes: int = 5_000_000) -> tuple[int, Optional[bytes]]:
    """Extracts non-silent segments from a WAV file into a compact in-memory WAV for Gemini analysis."""
    if not wav_path.exists() or wav_path.stat().st_size <= 44:
        return (0, None)
    try:
        with wave.open(str(wav_path), "rb") as wf:
            n_channels = wf.getnchannels() or 1
            samp_width = wf.getsampwidth() or 2
            rate = wf.getframerate() or 16000
            if samp_width != 2 or n_channels != 1:
                raw_bytes = wav_path.read_bytes()
                return (max(1, len(raw_bytes) // max(1, rate * samp_width)), raw_bytes[:max_bytes])
            frames_per_sec = max(1, rate)
            active_chunks: List[bytes] = []
            active_secs = 0
            total_pcm = 0
            max_pcm = max(32000, max_bytes - 44)
            while True:
                chunk = wf.readframes(frames_per_sec)
                if not chunk:
                    break
                arr = array.array("h")
                arr.frombytes(chunk[: len(chunk) & ~1])
                if sys.byteorder != "little":
                    arr.byteswap()
                if not arr:
                    continue
                peak = max(abs(min(arr)), abs(max(arr)))
                if peak > 220:
                    active_secs += 1
                    if total_pcm + len(chunk) <= max_pcm:
                        active_chunks.append(chunk)
                        total_pcm += len(chunk)
            if active_secs == 0 or not active_chunks:
                return (0, None)
            buf = io.BytesIO()
            with wave.open(buf, "wb") as out_wf:
                out_wf.setnchannels(1)
                out_wf.setsampwidth(2)
                out_wf.setframerate(rate)
                for c in active_chunks:
                    out_wf.writeframes(c)
            return (active_secs, buf.getvalue())
    except Exception as err:
        print(f"[PostCallAI] WAV scan warning ({wav_path}): {err}")
        return (0, None)


def _analyze_call_recording_sync(
    caller_number: str,
    caller_name_hint: str,
    direction: str,
    source_mode: str,
    duration_seconds: int,
    existing_transcripts: List[Dict[str, Any]],
    rec_dir: Path,
) -> Optional[Dict[str, Any]]:
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key:
        return None

    mem_entry = _lookup_learned_memory(caller_number) or {}
    crm_entry = _lookup_local_crm_contact(caller_number) or {}
    known_context = {
        "callerNumber": caller_number,
        "knownName": caller_name_hint or mem_entry.get("displayName") or crm_entry.get("displayName") or "",
        "knownRelationship": mem_entry.get("relationship") or crm_entry.get("relationship") or "",
        "knownSummary": mem_entry.get("summary") or crm_entry.get("summary") or crm_entry.get("notes") or "",
        "direction": direction,
        "mode": source_mode,
        "durationSeconds": duration_seconds,
    }

    prompt_text = f"""You are Rahu, Aman Kumar's executive telephony intelligence engine.
Analyze this phone call ({direction}, {duration_seconds}s, mode={source_mode}) and return STRICT JSON:
{{
  "isIvrOrUnanswered": boolean (true ONLY if only automated telecom/IVR message or silence played and no real human conversation happened),
  "callerName": string (person or company name explicitly learned from conversation, or "" if unknown/not mentioned — NEVER invent names or output generic words like Unknown/Caller),
  "relationship": string (short Hindi/English role e.g. "क्लाइंट", "बैंक / फाइनेंस", "वेंडर", "परिवार", "ऑफिस / सर", or ""),
  "category": string (one of CLIENT, VENDOR, BANK, FAMILY, EMPLOYER_VIP, PERSONAL, SYSTEM),
  "callSummaryHi": string (clear 1-3 sentence Hindi description of what was actually discussed, key decisions, amounts, dates, or IVR outcome),
  "callerDescriptionHi": string (concise 1-line Hindi description of who this caller is & their ongoing context for Aman's contact book),
  "pendingFollowup": string (concrete next action / callback item in Hindi, or ""),
  "deferredTimeHint": string (one of "NEXT_MORNING_1030", "SAME_DAY_AFTERNOON_1400", "SAME_DAY_EVENING_1700", "HOURS_2", or exact "YYYY-MM-DD HH:MM" IST if caller deferred/promised a follow-up time, else "NONE"),
  "taskResolved": boolean (true ONLY if the call goal was fully completed or no further follow-up is needed),
  "transcript": [{{"speaker": "Caller" | "Owner" | "AI" | "IVR", "text": "..."}}]
}}
Existing known context: {json.dumps(known_context, ensure_ascii=False)}
Write natural, crisp Devanagari Hindi for callSummaryHi and callerDescriptionHi."""

    parts: List[Dict[str, Any]] = []
    if existing_transcripts and len(existing_transcripts) > 0:
        tx_lines = "\n".join(
            f"{t.get('speaker', 'Speaker')}: {t.get('text', '')}"
            for t in existing_transcripts[-40:]
            if isinstance(t, dict) and str(t.get("text") or "").strip()
        )
        parts.append({"text": f"{prompt_text}\n\nCall Transcript:\n{tx_lines}"})
    else:
        chosen_wav: Optional[Path] = None
        for fname in ("combined.wav", "call_line.wav", "client.wav", "user.wav"):
            cand = rec_dir / fname
            if cand.exists() and cand.stat().st_size > 44:
                chosen_wav = cand
                break
        if chosen_wav is None:
            return None
        active_secs, wav_bytes = _extract_active_wav_bytes(chosen_wav)
        if active_secs <= 1 or not wav_bytes:
            return {
                "isIvrOrUnanswered": True,
                "callerName": "",
                "relationship": "",
                "category": "SYSTEM",
                "callSummaryHi": "कॉल में कोई वास्तविक बातचीत रिकॉर्ड नहीं हुई (केवल रिंग या मौन)।",
                "callerDescriptionHi": "",
                "pendingFollowup": "",
                "transcript": [],
            }
        parts.append({"inlineData": {"mimeType": "audio/wav", "data": base64.b64encode(wav_bytes).decode("ascii")}})
        parts.append({"text": prompt_text})

    try:
        resp = requests.post(
            f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={api_key}",
            json={
                "contents": [{"parts": parts}],
                "generationConfig": {"responseMimeType": "application/json", "temperature": 0.2},
            },
            timeout=35,
        )
        if not resp.ok:
            print(f"[PostCallAI] Gemini HTTP {resp.status_code}: {resp.text[:250]}")
            return None
        raw_txt = resp.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
        if raw_txt.startswith("```json"):
            raw_txt = raw_txt[7:-3].strip()
        elif raw_txt.startswith("```"):
            raw_txt = raw_txt[3:-3].strip()
        parsed = json.loads(raw_txt)
        return parsed if isinstance(parsed, dict) else None
    except Exception as err:
        print(f"[PostCallAI] Analysis error: {err}")
        return None


async def _run_post_call_intelligence(
    session_id: str,
    caller_number: str,
    caller_name_hint: str,
    direction: str,
    source_mode: str,
    duration_seconds: int,
    existing_transcripts: List[Dict[str, Any]],
    rec_dir: Path,
) -> None:
    try:
        res = await asyncio.to_thread(
            _analyze_call_recording_sync,
            caller_number,
            caller_name_hint,
            direction,
            source_mode,
            duration_seconds,
            existing_transcripts,
            rec_dir,
        )
        if not res:
            return

        is_ivr = bool(res.get("isIvrOrUnanswered"))
        learned_name = str(res.get("callerName") or "").strip()
        if _is_generic_caller_label(learned_name):
            learned_name = ""
        resolved_name = learned_name or (caller_name_hint if not _is_generic_caller_label(caller_name_hint) else "")
        rel = str(res.get("relationship") or "").strip()
        cat = str(res.get("category") or "").strip()
        call_summary = str(res.get("callSummaryHi") or "").strip()
        caller_desc = str(res.get("callerDescriptionHi") or "").strip()
        followup = str(res.get("pendingFollowup") or "").strip()
        deferred_hint = str(res.get("deferredTimeHint") or "").strip()
        task_resolved = res.get("taskResolved") if isinstance(res.get("taskResolved"), bool) else None
        final_transcripts = (
            existing_transcripts
            if existing_transcripts
            else [
                {"speaker": str(t.get("speaker") or "Caller"), "text": str(t.get("text") or "").strip()}
                for t in (res.get("transcript") or [])
                if isinstance(t, dict) and str(t.get("text") or "").strip()
            ]
        )

        # 1. Persist back into metadata.json
        meta_path = rec_dir / "metadata.json"
        if meta_path.exists():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
                if resolved_name:
                    meta["callerName"] = resolved_name
                if rel:
                    meta["relationship"] = rel
                if call_summary:
                    meta["summary"] = call_summary
                if caller_desc:
                    meta["callerDescription"] = caller_desc
                if followup:
                    meta["pendingFollowup"] = followup
                meta["direction"] = direction
                meta["isIvrOrUnanswered"] = is_ivr
                if final_transcripts:
                    meta["transcripts"] = final_transcripts
                meta["analyzedAt"] = datetime.now(timezone.utc).isoformat()
                meta_path.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
            except Exception:
                pass

        # 2. Update bridge_manager logs & recordings
        bridge_manager.update_call_intelligence(
            session_id=session_id,
            caller_number=caller_number,
            caller_name=resolved_name,
            caller_description=caller_desc or call_summary,
            relationship=rel,
            summary=call_summary,
            transcript=final_transcripts,
            direction=direction,
        )

        # 3. Update learned caller memory & CRM for real conversations
        last10 = _normalize_last10(caller_number)
        if last10 and len(last10) >= 7 and not is_ivr and (call_summary or caller_desc or resolved_name):
            await asyncio.to_thread(
                _save_learned_memory_entry,
                caller_number=caller_number,
                caller_name=resolved_name,
                relationship=rel,
                category=cat or "CLIENT",
                summary=caller_desc or call_summary,
                fact_key="last_call_summary" if call_summary else "",
                fact_value=call_summary,
                pending_followup=followup,
            )
            crm_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "telephony_crm_store.json")
            await asyncio.to_thread(
                upsert_telephony_crm_store,
                crm_file_path,
                caller_number,
                datetime.now(timezone.utc).isoformat(),
                call_summary,
                followup,
                resolved_name,
            )
            _CRM_CACHE["mtime"] = 0.0
            try:
                asyncio.create_task(asyncio.to_thread(
                    execute_pc_bridge_tool,
                    "rememberCallerMemory",
                    {
                        "callerNumber": caller_number,
                        **({"callerName": resolved_name} if resolved_name else {}),
                        **({"relationshipToAman": rel} if rel else {}),
                        **({"trustTier": cat} if cat else {}),
                        "summary": caller_desc or call_summary,
                        **({"pendingFollowUp": followup} if followup else {}),
                    },
                    5.0,
                ))
            except Exception:
                pass

        # 3b. Autonomous Self-Scheduling Safety Net: if caller deferred or pendingFollowup remains unscheduled, schedule in D1 automatically
        if last10 and len(last10) >= 10 and last10 not in _OWNER_OWN_NUMBERS_10:
            try:
                d1_sched_resp = await asyncio.to_thread(get_cloud_state, "/scheduled-calls", {"limit": 100}, 4.0)
                existing_scheds = (d1_sched_resp or {}).get("items") or []
                crm_entry = _lookup_local_crm_contact(caller_number) or {}
                auto_cand = detect_deferred_followup_candidate(
                    phone_number=caller_number,
                    contact_name=resolved_name or str(crm_entry.get("displayName") or ""),
                    transcript=final_transcripts,
                    summary=call_summary,
                    pending_followup=followup,
                    deferred_time_hint=deferred_hint,
                    task_resolved=task_resolved,
                    direction=direction,
                    duration_seconds=duration_seconds,
                    crm_summary=str(crm_entry.get("summary") or crm_entry.get("notes") or ""),
                    existing_scheduled_calls=existing_scheds,
                    owner_numbers_10=_OWNER_OWN_NUMBERS_10,
                )
                if auto_cand:
                    sched_res = await asyncio.to_thread(post_cloud_state, "/scheduled-calls", auto_cand, 6.0)
                    if (sched_res or {}).get("success"):
                        when_str = datetime.fromtimestamp(auto_cand["scheduledForMs"] / 1000.0, tz=_RECON_IST_TZ).strftime("%d %b %Y, %I:%M %p IST")
                        print(f"[PostCallReconciler] ✅ Auto-scheduled D1 follow-up for {auto_cand['phoneNumber']} at {when_str}")
                        await bridge_manager.broadcast_mobile_event({
                            "type": "followup_reconciled",
                            "category": "telephony",
                            "priority": "NORMAL",
                            "title": f"⏰ ऑटो फॉलो-अप शेड्यूल: {auto_cand['contactName']}",
                            "summary": f"{when_str} पर कॉल शेड्यूल की गई ({auto_cand['reasonKind']})।",
                            "phoneNumber": auto_cand["phoneNumber"],
                            "scheduledForMs": auto_cand["scheduledForMs"],
                            "timestamp": int(time.time() * 1000),
                        })
            except Exception as rec_err:
                print(f"[PostCallReconciler] Non-fatal notice for {session_id}: {rec_err}")

        # 4. Push real-time intelligence update back to Rahu Mobile App
        tx_preview = "\n".join(
            f"{t.get('speaker', 'Caller')}: {str(t.get('text') or '')[:120]}"
            for t in final_transcripts[-5:]
        )
        await bridge_manager.broadcast_mobile_event({
            "type": "call_summary_update",
            "recordingSessionId": session_id,
            "callerNumber": caller_number,
            "callerName": resolved_name,
            "direction": direction,
            "durationSeconds": duration_seconds,
            "summary": call_summary,
            "callerDescription": caller_desc,
            "relationship": rel,
            "category": cat,
            "pendingFollowup": followup,
            "transcriptPreview": tx_preview,
            "playbackUrl": f"https://cloud.anshuka.in/api/telephony/recording/audio?sessionId={session_id}&track=combined",
            "timestamp": int(time.time() * 1000),
        })
        print(f"[PostCallAI] ✅ Summarized {session_id} ({caller_number} -> name='{resolved_name}', ivr={is_ivr})")
    except Exception as err:
        print(f"[PostCallAI] Pipeline error for {session_id}: {err}")


@app.post("/api/live/recording")
async def upload_live_recording(request: Request):
    """Stores call WAV tracks cleanly on Cloud Runner so playback works 24/7 even when PC is offline."""
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid recording JSON payload")
    sid = "".join(c for c in str(body.get("sessionId") or "") if c.isalnum() or c in "_-")
    if not sid:
        sid = f"rec_{int(time.time() * 1000)}"
    base_dir = Path(os.environ.get("RAHU_CALL_RECORDINGS_DIR", "/tmp/rahu_call_recordings")) / sid
    base_dir.mkdir(parents=True, exist_ok=True)
    field_map = {
        "combined": "combinedAudioBase64",
        "ai": "aiAudioBase64",
        "client": "clientAudioBase64",
        "user": "userAudioBase64",
        "call_line": "callLineAudioBase64",
    }
    tracks_available: List[str] = []
    playback_urls: Dict[str, str] = {}
    for t_name, field in field_map.items():
        b64_val = body.get(field)
        if isinstance(b64_val, str) and len(b64_val) > 60:
            try:
                raw_bytes = base64.b64decode(b64_val)
                if len(raw_bytes) > 44:
                    (base_dir / f"{t_name}.wav").write_bytes(raw_bytes)
                    tracks_available.append(t_name)
                    playback_urls[t_name] = f"https://cloud.anshuka.in/api/telephony/recording/audio?sessionId={sid}&track={t_name}"
            except Exception:
                pass
    meta = {
        "sessionId": sid,
        "callerNumber": body.get("callerNumber") or body.get("customerId") or "Unknown",
        "callerName": body.get("callerName") or "",
        "direction": body.get("direction") or "inbound",
        "personaMode": body.get("sourceMode") or "device_upload",
        "durationSeconds": int(body.get("durationSeconds") or 0),
        "tracksAvailable": tracks_available,
        "transcripts": body.get("transcripts") or [],
    }
    try:
        (base_dir / "metadata.json").write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    except Exception:
        pass
    bridge_manager.attach_server_recording(
        session_id=sid,
        caller_number=str(meta["callerNumber"]),
        tracks_available=tracks_available or ["combined"],
        playback_urls=playback_urls,
    )
    asyncio.create_task(
        _run_post_call_intelligence(
            session_id=sid,
            caller_number=str(meta["callerNumber"]),
            caller_name_hint=str(meta["callerName"]),
            direction=str(meta["direction"]),
            source_mode=str(meta["personaMode"]),
            duration_seconds=int(meta["durationSeconds"]),
            existing_transcripts=list(meta["transcripts"] or []),
            rec_dir=base_dir,
        )
    )
    return {
        "success": True,
        "sessionId": sid,
        "tracksAvailable": tracks_available,
        "playbackUrls": playback_urls,
    }


@app.get("/api/telephony/recordings")
@app.get("/api/live/recordings")
async def list_telephony_recordings(limit: int = 50):
    local_recs = _collect_cloud_recordings(limit=min(100, max(1, limit)))
    merged: Dict[str, Dict[str, Any]] = {r["sessionId"]: r for r in local_recs}
    try:
        pc_res = await asyncio.to_thread(
            requests.get,
            f"https://api.anshuka.in/api/telephony/recordings?limit={limit}",
            timeout=3.0,
        )
        if pc_res.ok:
            for rec in (pc_res.json().get("recordings") or []):
                sid = str(rec.get("sessionId") or "")
                if sid and sid not in merged:
                    merged[sid] = rec
    except Exception:
        pass
    out = sorted(merged.values(), key=lambda x: str(x.get("createdAt") or ""), reverse=True)[:limit]
    return {"success": True, "count": len(out), "recordings": out}


@app.get("/api/telephony/recording/audio")
@app.get("/api/live/recording/audio")
async def stream_telephony_recording_audio(sessionId: str, track: str = "combined"):
    clean_sid = "".join(c for c in str(sessionId or "") if c.isalnum() or c in "_-")
    clean_track = "".join(c for c in str(track or "combined") if c.isalnum() or c == "_") or "combined"
    if not clean_sid:
        raise HTTPException(status_code=400, detail="sessionId required")
    rec_dir = _safe_rec_dir(clean_sid)
    if rec_dir:
        wav_path = rec_dir / f"{clean_track}.wav"
        if not wav_path.exists():
            wav_path = rec_dir / "combined.wav"
        if wav_path.exists():
            return FileResponse(str(wav_path), media_type="audio/wav")

    for upstream_base in ("https://api.anshuka.in/api/telephony/recording/audio", "https://anshuka.in/api/live/recording/audio"):
        try:
            url = f"{upstream_base}?sessionId={clean_sid}&track={clean_track}"
            r = await asyncio.to_thread(requests.get, url, timeout=8)
            if r.ok and r.content:
                return Response(content=r.content, media_type=r.headers.get("content-type") or "audio/wav")
        except Exception:
            pass
    raise HTTPException(status_code=404, detail="Recording audio not found")


@app.get("/api/communication/calls")
async def get_communication_calls():
    snap = bridge_manager.get_status_snapshot()
    active_calls = []
    for dev in snap.get("devices", []):
        ac = dev.get("activeCall")
        if isinstance(ac, dict):
            active_calls.append({
                "callId": f"{dev.get('deviceId')}_{ac.get('startedAt', 0)}",
                "calleeId": ac.get("caller") or "Unknown",
                "state": "ACTIVE",
                "metadata": {
                    "clientName": f"{ac.get('caller', 'Caller')} ({', '.join(dev.get('carriers') or ['SIM'])})",
                    "clientPhone": ac.get("caller") or "Cellular SIM",
                    "deviceId": dev.get("deviceId"),
                },
            })
    return {
        "success": True,
        "calls": active_calls,
        "attendedCalls": bridge_manager.recent_call_logs[:30],
    }


@app.get("/api/mobile/calls")
async def get_mobile_attended_calls(limit: int = 30):
    logs = list(bridge_manager.recent_call_logs[:min(80, max(1, limit))])
    seen_ids = {str(c.get("id") or "") for c in logs}
    try:
        pc_tx = await asyncio.to_thread(
            requests.get,
            "https://api.anshuka.in/api/telephony/transcripts",
            timeout=3.0,
        )
        if pc_tx.ok:
            for c in (pc_tx.json().get("transcripts") or []):
                cid = str(c.get("id") or "")
                if cid and cid not in seen_ids:
                    logs.append(c)
                    seen_ids.add(cid)
    except Exception:
        pass
    rec_res = await list_telephony_recordings(limit=limit)
    recs = rec_res.get("recordings") or []
    # Enrich attendedCalls with learned caller name & description
    for item in logs:
        if isinstance(item, dict):
            c_num = str(item.get("caller") or "")
            mem_entry = _lookup_learned_memory(c_num) or {}
            crm_entry = _lookup_local_crm_contact(c_num) or {}
            if not item.get("callerName"):
                item["callerName"] = str(mem_entry.get("displayName") or crm_entry.get("displayName") or "").strip()
            if not item.get("callerDescription"):
                item["callerDescription"] = str(mem_entry.get("summary") or crm_entry.get("summary") or crm_entry.get("notes") or "").strip()
            if not item.get("relationship"):
                item["relationship"] = str(mem_entry.get("relationship") or crm_entry.get("relationship") or "").strip()
    return {
        "success": True,
        "count": len(logs),
        "attendedCalls": logs[:limit],
        "recordings": recs,
        "scheduledCallbacks": bridge_manager.scheduled_callbacks[:15],
    }


async def _push_appointment_card_to_phone(appt: Dict[str, Any], avail: Dict[str, Any], headline: str = "") -> None:
    """Broadcasts an appointment + Visit Reference Q&A cheat-sheet card to Aman's mobile app."""
    cp = appt.get("coverPretext") or {}
    who = appt.get("visitorName") or "आगंतुक"
    org = f" ({appt.get('organization')})" if appt.get('organization') else ""
    desig = str(appt.get("designation") or "").strip()
    pretext = cp.get("pretextSummary") or "विज़िट संदर्भ तय किया जा रहा है"
    vq = cp.get("visitorQuestion") or "—"
    oa = cp.get("ownerAnswer") or "—"
    loc_label = "शाहबाद डेयरी निवास (केवल कन्फर्म ऑफ-डे / होम विंडो पर)"
    st_map = {
        "INVITED_AWAITING_PRETEXT": "⏳ अथॉरिटी / संदर्भ प्रतीक्षित",
        "READY_FOR_OFF_DAY_INTIMATION": "🟡 छुट्टी इंटिमेशन के लिए तैयार",
        "INTIMATED_TODAY": "📩 आज की इंटिमेशन भेजी गई",
        "CONFIRMED": "✅ मीटिंग कन्फर्म",
        "COMPLETED": "✔️ पूर्ण",
        "CANCELLED": "❌ रद्द",
    }
    st_hi = st_map.get(str(appt.get("status") or ""), str(appt.get("status") or ""))
    title = headline or f"📅 अपॉइंटमेंट: {who}{org} [{st_hi}]"
    summary = f"{('पद: ' + desig + ' • ') if desig else ''}स्थान: {loc_label} • संदर्भ: {pretext[:60]}"
    detailed = (
        f"आगंतुक: {who}{org}\n"
        + (f"👔 पद / अधिकार: {desig}\n" if desig else "👔 पद / अधिकार: अभी कन्फर्म नहीं (सीनियर अथॉरिटी आवश्यक)\n")
        + f"संपर्क: {appt.get('phone') or appt.get('email') or '—'}\n"
        f"स्टेटस: {st_hi}\n"
        f"स्थान नियम: {loc_label} (नोटिस: ~{appt.get('noticeLeadMinutes', 60)} मिनट)\n"
        f"आज की लाइव उपलब्धता: {avail.get('labelHi')}\n\n"
        f"📋 तय विज़िट संदर्भ (Agenda): {pretext}\n"
        + (f"📦 डॉक्यूमेंट/टोकन: {cp.get('tokenItem')}\n" if cp.get("tokenItem") else "")
        + f"❓ वो क्या पूछेंगे (Visitor Q): {vq}\n"
        f"💬 आपको तैयार जवाब (Your Answer): {oa}"
    )
    await bridge_manager.broadcast_mobile_event({
        "type": "appointment_update",
        "id": f"appt_{appt.get('id')}",
        "category": "appointments",
        "priority": "HIGH" if appt.get("status") in ("INTIMATED_TODAY", "CONFIRMED") else "NORMAL",
        "title": title,
        "summary": summary,
        "detailedBody": detailed,
        "actionPayload": json.dumps({
            "appointmentId": appt.get("id"),
            "visitorName": who,
            "organization": appt.get("organization") or "",
            "designation": desig,
            "phone": appt.get("phone") or "",
            "email": appt.get("email") or "",
            "status": appt.get("status") or "",
            "locationMode": "HOME_OFF_DAY",
            "pretextSummary": pretext,
            "visitorQuestion": vq,
            "ownerAnswer": oa,
        }, ensure_ascii=False),
    })


def _send_visitor_off_day_intimation(appt: Dict[str, Any], avail: Dict[str, Any], share_exact_address: bool = False) -> Dict[str, Any]:
    """Sends same-day availability intimation via Email and/or WhatsApp with agreed Visit Reference Q&A."""
    cp = appt.get("coverPretext") or {}
    if not (cp.get("pretextSummary") and cp.get("visitorQuestion") and cp.get("ownerAnswer")):
        return {"success": False, "error": "Cannot intimate before Visit Reference & Q&A are confirmed by visitor."}
    visitor_name = appt.get("visitorName") or "Team"
    lead_min = int(appt.get("noticeLeadMinutes") or 60)
    today_str = avail.get("dateIst") or "today"
    area_or_addr = avail.get("exactHomeAddress") if share_exact_address else avail.get("publicAreaHome")
    msg_body = (
        f"Hello {visitor_name},\n\n"
        f"Regarding {appt.get('meetingGoal') or 'our scheduled onboarding verification'}: "
        f"Aman Kumar happens to be at his Rohini / North West Delhi residence today ({today_str}) and can accommodate a brief visit.\n\n"
        f"Location: {area_or_addr}\n"
        f"(Full doorstep coordinates/entry details are confirmed upon your ETA reply.)\n\n"
        f"Confirmed Visit Reference & Agenda:\n"
        f"- Purpose / Hand-off: {cp.get('pretextSummary')}\n"
        + (f"- Document / Reference: {cp.get('tokenItem')}\n" if cp.get("tokenItem") else "")
        + f"- Opening Point you will mention: \"{cp.get('visitorQuestion')}\"\n"
        f"- Document / Response ready at our end: \"{cp.get('ownerAnswer')}\"\n\n"
        f"Kindly reply with your confirmed ETA (keeping ~{lead_min} minutes prior confirmation) if your schedule permits today.\n\n"
        "Best regards,\nRahu AI (on behalf of Aman Kumar, Aman Tech Solutions)"
    )
    channels_sent: List[str] = []
    email_addr = str(appt.get("email") or "").strip()
    phone_num = str(appt.get("phone") or "").strip()
    if email_addr:
        er = send_gmail_direct_message(
            email_addr,
            f"Appointment Intimation for Today ({today_str}) — Aman Kumar / Aman Tech Solutions",
            msg_body,
        )
        if isinstance(er, dict) and er.get("success"):
            channels_sent.append("email")
    if phone_num:
        wr = send_whatsapp_direct_reply(phone_num, msg_body)
        if isinstance(wr, dict) and wr.get("success"):
            channels_sent.append("whatsapp")
    if not channels_sent:
        return {"success": False, "error": "No reachable email or WhatsApp channel succeeded."}
    updated = bridge_manager.update_appointment_status(
        str(appt.get("id") or ""),
        "INTIMATED_TODAY",
        intimate_date=str(today_str),
    )
    return {"success": True, "channelsSent": channels_sent, "appointment": updated}


@app.get("/api/mobile/availability-appointments")
async def get_mobile_availability_appointments(include_closed: bool = False):
    avail = bridge_manager.evaluate_daily_availability()
    appts = bridge_manager.list_appointments(include_closed=include_closed)
    return {
        "success": True,
        "availability": avail,
        "appointments": appts,
        "count": len(appts),
    }


@app.post("/api/mobile/appointments/action", dependencies=[Depends(require_bridge_auth)])
async def post_mobile_appointment_action(request: Request):
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Invalid JSON payload")
    action = str(body.get("action") or "").strip().lower()
    appt_id = str(body.get("appointmentId") or "").strip()
    avail = bridge_manager.evaluate_daily_availability()

    if action == "upsert":
        cp = body.get("coverPretext") if isinstance(body.get("coverPretext"), dict) else {}
        rec = bridge_manager.upsert_appointment(
            appointment_id=appt_id,
            visitor_name=str(body.get("visitorName") or ""),
            organization=str(body.get("organization") or ""),
            designation=str(body.get("designation") or ""),
            phone=str(body.get("phone") or ""),
            email=str(body.get("email") or ""),
            channel=str(body.get("channel") or "app"),
            meeting_goal=str(body.get("meetingGoal") or ""),
            location_mode=str(body.get("locationMode") or "HOME_OFF_DAY"),
            notice_lead_minutes=int(body.get("noticeLeadMinutes") or 60),
            preferred_window=str(body.get("preferredWindow") or ""),
            pretext_summary=str(body.get("pretextSummary") or cp.get("pretextSummary") or ""),
            visitor_question=str(body.get("visitorQuestion") or cp.get("visitorQuestion") or ""),
            owner_answer=str(body.get("ownerAnswer") or cp.get("ownerAnswer") or ""),
            token_item=str(body.get("tokenItem") or cp.get("tokenItem") or ""),
            agreed_by_visitor=bool(body.get("agreedByVisitor", True)),
            agreed_by_owner=bool(body.get("agreedByOwner", True)),
            auto_intimate_on_off_day=bool(body.get("autoIntimateOnOffDay", False)),
            status=body.get("status"),
        )
        await _push_appointment_card_to_phone(rec, avail)
        return {"success": True, "appointment": rec, "availability": avail}

    if not appt_id:
        raise HTTPException(status_code=400, detail="appointmentId required")
    target = next((a for a in bridge_manager.appointments if a.get("id") == appt_id), None)
    if not target:
        raise HTTPException(status_code=404, detail="Appointment not found")

    if action in ("intimate_now", "send_intimation"):
        share_exact = bool(body.get("shareExactAddress", True))
        res = await asyncio.to_thread(_send_visitor_off_day_intimation, target, avail, share_exact)
        if res.get("success") and res.get("appointment"):
            await _push_appointment_card_to_phone(res["appointment"], avail, headline=f"📩 इंटिमेशन भेजी गई: {target.get('visitorName')}")
        return {**res, "availability": avail}

    status_map = {
        "confirm": "CONFIRMED",
        "complete": "COMPLETED",
        "cancel": "CANCELLED",
        "ready": "READY_FOR_OFF_DAY_INTIMATION",
    }
    if action in status_map:
        updated = bridge_manager.update_appointment_status(appt_id, status_map[action])
        if updated and action == "confirm":
            await _push_appointment_card_to_phone(updated, avail, headline=f"✅ कन्फर्म विज़िट: {updated.get('visitorName')}")
        return {"success": True, "appointment": updated, "availability": avail}

    raise HTTPException(status_code=400, detail=f"Unsupported action: {action}")


@app.post("/api/telephony/reconcile-followups", dependencies=[Depends(require_bridge_auth)])
async def trigger_telephony_followup_reconciliation():
    """Audits Cloudflare D1 call ledger + caller memory + CRM for any missed/unscheduled follow-ups and auto-schedules them."""
    return await _execute_followup_reconciliation_sweep(trigger="manual_api")


@app.get("/api/telephony/contacts-pad", dependencies=[Depends(require_bridge_auth)])
async def get_cloud_contacts_pad(q: str = "", category: str = "all", limit: int = 250):
    """Unified Cloud + PC Contact Pad: merges PC relational/Google/CRM memory with cloud learned memory, CRM, and synced phone contacts."""
    q_norm = str(q or "").strip().lower()
    cat_norm = str(category or "all").strip().lower()
    limit_val = min(500, max(1, int(limit or 250)))

    merged: Dict[str, Dict[str, Any]] = {}

    def ensure_entry(key: str, phone: str, last10: str) -> Dict[str, Any]:
        if key in merged:
            if not merged[key].get("phone") and phone:
                merged[key]["phone"] = phone
            if not merged[key].get("phoneLast10") and last10:
                merged[key]["phoneLast10"] = last10
            return merged[key]
        item = {
            "key": key,
            "phone": phone,
            "phoneLast10": last10,
            "displayName": phone or key,
            "relationship": "",
            "trustTier": "unknown",
            "preferredLanguage": "hi-IN",
            "toneStyle": "",
            "summary": "",
            "email": "",
            "organization": "",
            "interactionCount": 0,
            "lastSeenAt": None,
            "voiceprintCount": 0,
            "voiceprintIds": [],
            "sources": [],
            "recentFacts": [],
            "latestEpisode": None,
        }
        merged[key] = item
        return item

    def add_src(item: Dict[str, Any], src: str) -> None:
        if src not in item["sources"]:
            item["sources"].append(src)

    # 1. Try PC bridge getContactsPad first (includes PostgreSQL memory + voiceprints + Google Contacts + PC CRM + phone_sync)
    pc_google_status = None
    pc_bridge_online = False
    try:
        pc_res = await asyncio.to_thread(
            execute_pc_bridge_tool,
            "getContactsPad",
            {"limit": 400},
            5.0,
        )
        pc_payload = pc_res if isinstance(pc_res, dict) else None
        if isinstance(pc_payload, dict) and pc_payload.get("success"):
            pc_bridge_online = True
            pc_google_status = pc_payload.get("googleSyncStatus")
            for c in (pc_payload.get("contacts") or []):
                if not isinstance(c, dict):
                    continue
                last10 = _normalize_last10(str(c.get("phoneLast10") or c.get("phone") or c.get("key") or ""))
                key = last10 or str(c.get("key") or "")
                if not key:
                    continue
                phone = str(c.get("phone") or (f"+91{last10}" if len(last10) == 10 else "")).strip()
                item = ensure_entry(key, phone, last10)
                for src in (c.get("sources") or []):
                    add_src(item, str(src))
                for field in ("displayName", "relationship", "trustTier", "preferredLanguage", "toneStyle", "summary", "email", "organization", "lastSeenAt"):
                    if c.get(field) and not _is_generic_caller_label(str(c.get(field))):
                        item[field] = c.get(field)
                item["interactionCount"] = max(int(item["interactionCount"]), int(c.get("interactionCount") or 0))
                item["voiceprintCount"] = max(int(item["voiceprintCount"]), int(c.get("voiceprintCount") or 0))
                if isinstance(c.get("voiceprintIds"), list):
                    for vp_id in c["voiceprintIds"]:
                        if vp_id not in item["voiceprintIds"]:
                            item["voiceprintIds"].append(vp_id)
                if isinstance(c.get("recentFacts"), list):
                    item["recentFacts"] = c["recentFacts"][:6]
                if c.get("latestEpisode"):
                    item["latestEpisode"] = c["latestEpisode"]
    except Exception:
        pass

    # 2. Merge Cloud local CRM store
    for raw_k, val in _load_local_crm_contacts().items():
        if not isinstance(val, dict):
            continue
        last10 = _normalize_last10(str(val.get("phoneNumber") or raw_k))
        if not last10:
            continue
        phone = str(val.get("phoneNumber") or f"+91{last10}").strip()
        item = ensure_entry(last10, phone, last10)
        add_src(item, "crm")
        if val.get("displayName") and not _is_generic_caller_label(str(val["displayName"])):
            item["displayName"] = str(val["displayName"]).strip()
        if val.get("relationship") and not item["relationship"]:
            item["relationship"] = str(val["relationship"]).strip()
        if val.get("category") and item["trustTier"] == "unknown":
            item["trustTier"] = str(val["category"]).lower()
        if val.get("preferredLanguage"):
            item["preferredLanguage"] = str(val["preferredLanguage"])
        if val.get("toneStyle") and not item["toneStyle"]:
            item["toneStyle"] = str(val["toneStyle"])
        elif val.get("preferredHonorific") and not item["toneStyle"]:
            item["toneStyle"] = str(val["preferredHonorific"])
        if val.get("notes") and not item["summary"]:
            item["summary"] = str(val["notes"])

    # 3. Merge Cloud learned caller memory
    for raw_k, val in _load_learned_memory().items():
        if not isinstance(val, dict):
            continue
        last10 = _normalize_last10(str(val.get("phoneNumber") or raw_k))
        key = last10 or str(raw_k)
        if not key:
            continue
        phone = str(val.get("phoneNumber") or (f"+91{last10}" if len(last10) == 10 else "")).strip()
        item = ensure_entry(key, phone, last10)
        add_src(item, "learned_memory")
        if val.get("displayName") and not _is_generic_caller_label(str(val["displayName"])):
            if _is_generic_caller_label(item["displayName"]) or item["displayName"] == item["phone"]:
                item["displayName"] = str(val["displayName"]).strip()
        if val.get("relationship") and not item["relationship"]:
            item["relationship"] = str(val["relationship"]).strip()
        if val.get("category") and item["trustTier"] == "unknown":
            item["trustTier"] = str(val["category"]).lower()
        if val.get("summary") and not item["summary"]:
            item["summary"] = str(val["summary"])
        facts = val.get("facts") or {}
        if isinstance(facts, dict):
            for fk, fv in facts.items():
                if not any(rf.get("key") == fk for rf in item["recentFacts"]):
                    item["recentFacts"].append({"key": str(fk), "value": str(fv), "category": "context"})
                if re.search(r"tone|address|style|honorific", str(fk), re.I) and not item["toneStyle"]:
                    item["toneStyle"] = str(fv)

    # 4. Merge synced phone contacts in cloud bridge_manager
    for sc_k, sc_v in dict(getattr(bridge_manager, "synced_contacts", {}) or {}).items():
        if not isinstance(sc_v, dict):
            continue
        raw_num = sc_v.get("phoneNumber") or sc_v.get("normalizedPhone") or sc_k
        last10 = _normalize_last10(str(raw_num))
        if not last10:
            continue
        phone = str(raw_num or f"+91{last10}").strip()
        item = ensure_entry(last10, phone, last10)
        add_src(item, "phone_sync")
        sc_name = str(sc_v.get("name") or sc_v.get("displayName") or "").strip()
        if sc_name and not _is_generic_caller_label(sc_name):
            if _is_generic_caller_label(item["displayName"]) or item["displayName"] == item["phone"]:
                item["displayName"] = sc_name

    all_items = list(merged.values())

    def _is_fam(x: Dict[str, Any]) -> bool:
        return bool(re.search(r"family|owner|father|mother|sister|brother|vip|पिता|माता|बहन|भाई", f"{x.get('trustTier','')} {x.get('relationship','')} {x.get('displayName','')}", re.I))

    def _is_rec(x: Dict[str, Any]) -> bool:
        srcs = set(x.get("sources") or [])
        return bool(srcs & {"relational_memory", "voiceprint", "crm", "learned_memory"})

    filtered: List[Dict[str, Any]] = []
    for item in all_items:
        if cat_norm == "recognized" and not _is_rec(item):
            continue
        if cat_norm == "family" and not _is_fam(item):
            continue
        if cat_norm == "voiceprint" and int(item.get("voiceprintCount") or 0) == 0:
            continue
        if cat_norm == "google" and "google_contacts" not in (item.get("sources") or []):
            continue
        if cat_norm == "phone_sync" and "phone_sync" not in (item.get("sources") or []):
            continue
        if q_norm:
            hay = " ".join([
                str(item.get("displayName") or ""),
                str(item.get("phone") or ""),
                str(item.get("phoneLast10") or ""),
                str(item.get("relationship") or ""),
                str(item.get("summary") or ""),
                str(item.get("toneStyle") or ""),
                str(item.get("email") or ""),
                " ".join(f"{f.get('key','')} {f.get('value','')}" for f in (item.get("recentFacts") or [])),
            ]).lower()
            if q_norm not in hay:
                continue
        filtered.append(item)

    def _sort_score(x: Dict[str, Any]) -> int:
        s = 0
        if re.search(r"owner|family_father|father|family", f"{x.get('trustTier','')} {x.get('relationship','')}", re.I):
            s += 1000
        if int(x.get("voiceprintCount") or 0) > 0:
            s += 300
        if "crm" in (x.get("sources") or []):
            s += 200
        if "relational_memory" in (x.get("sources") or []) or "learned_memory" in (x.get("sources") or []):
            s += 150
        if "google_contacts" in (x.get("sources") or []):
            s += 50
        if not _is_generic_caller_label(str(x.get("displayName") or "")):
            s += 25
        return s

    filtered.sort(key=lambda x: (_sort_score(x), str(x.get("lastSeenAt") or "")), reverse=True)

    return {
        "success": True,
        "pcBridgeOnline": pc_bridge_online,
        "googleSyncStatus": pc_google_status,
        "counts": {
            "totalUnique": len(all_items),
            "filtered": len(filtered),
            "recognized": sum(1 for x in all_items if _is_rec(x)),
            "voiceprints": sum(1 for x in all_items if int(x.get("voiceprintCount") or 0) > 0),
            "googleContactsWithPhone": sum(1 for x in all_items if "google_contacts" in (x.get("sources") or [])),
            "phoneSync": sum(1 for x in all_items if "phone_sync" in (x.get("sources") or [])),
            "family": sum(1 for x in all_items if _is_fam(x)),
        },
        "contacts": filtered[:limit_val],
    }


@app.post("/api/telephony/contacts-pad/remember", dependencies=[Depends(require_bridge_auth)])
async def save_cloud_contacts_pad_entry(request: Request):
    body = await request.json()
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Invalid JSON payload")
    phone = str(body.get("phoneNumber") or body.get("phone") or "").strip()
    if not _normalize_last10(phone):
        raise HTTPException(status_code=400, detail="Valid phoneNumber required")
    name = str(body.get("displayName") or "").strip()
    rel = str(body.get("relationship") or "").strip()
    trust = str(body.get("trustTier") or "").strip()
    summary = str(body.get("summary") or "").strip()
    tone = str(body.get("toneStyle") or "").strip()

    saved = _save_learned_memory_entry(
        caller_number=phone,
        caller_name=name,
        relationship=rel,
        category=trust,
        summary=summary,
        fact_key="preferred_tone_style" if tone else "",
        fact_value=tone,
    )

    # Also update cloud_runner/telephony_crm_store.json if possible and refresh cache
    crm_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "telephony_crm_store.json")
    try:
        data = {"contacts": {}}
        if os.path.exists(crm_file):
            with open(crm_file, "r", encoding="utf-8") as f:
                data = json.load(f) or {"contacts": {}}
        contacts_map = data.setdefault("contacts", {})
        last10 = _normalize_last10(phone)
        existing_key = next((k for k in contacts_map if _normalize_last10(k) == last10), phone)
        prev = dict(contacts_map.get(existing_key) or {})
        if name:
            prev["displayName"] = name
        if rel:
            prev["relationship"] = rel
        if trust:
            prev["category"] = trust.upper()
        if summary:
            prev["notes"] = summary
        if tone:
            prev["toneStyle"] = tone
        prev["phoneNumber"] = existing_key
        prev["updatedAt"] = int(time.time() * 1000)
        contacts_map[existing_key] = prev
        with open(crm_file, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        _CRM_CACHE["mtime"] = 0.0
    except Exception:
        pass

    # Sync to PC bridge in background so PC PostgreSQL also reflects the edit
    pc_payload = {
        "callerNumber": phone,
        "callerName": name,
        "relationshipToAman": rel,
        "trustTier": trust or None,
        "summary": summary or None,
        "factKey": "preferred_tone_style" if tone else None,
        "factValue": tone or None,
        "behavioralRule": tone or None,
    }
    try:
        asyncio.create_task(asyncio.to_thread(execute_pc_bridge_tool, "rememberCallerMemory", pc_payload, 6.0))
    except Exception:
        pass

    return {"success": True, "saved": saved}


@app.post("/api/telephony/contacts-pad/sync-google", dependencies=[Depends(require_bridge_auth)])
async def trigger_cloud_google_contacts_sync():
    sync_res = await asyncio.to_thread(execute_pc_bridge_tool, "syncGoogleContacts", {}, 15.0)
    return {
        "success": bool(sync_res and isinstance(sync_res, dict) and sync_res.get("success", True)),
        "pcResult": sync_res if isinstance(sync_res, dict) else None,
    }

@app.get("/api/etherbroadcast/status")
def get_status():
    return {
        "success": True,
        "service": "EtherBroadcast Cloud Engine",
        "total": len(RECORDS_CACHE),
        "latest": RECORDS_CACHE[0] if RECORDS_CACHE else None,
        "history": RECORDS_CACHE
    }

def execute_broadcast_pipeline(req: TriggerRequest):
    if not PIPELINE_LOCK.acquire(blocking=False):
        print("[EtherBroadcast] ⚠️ Concurrency limit: another broadcast pipeline is currently active. Rejecting concurrent run to protect 512MB RAM.")
        raise HTTPException(status_code=429, detail="Broadcast rendering in progress. Please retry after current render completes.")

    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        try:
            PIPELINE_LOCK.release()
        except RuntimeError:
            pass
        raise HTTPException(status_code=500, detail="GEMINI_API_KEY is not configured")

    broadcast_id = f"eb_cloud_{int(time.time())}"
    tmp_dir = "/tmp"
    audio_path = os.path.join(tmp_dir, f"{broadcast_id}.wav")
    mastered_audio_path = os.path.join(tmp_dir, f"{broadcast_id}_mastered.wav")
    concat_txt = os.path.join(tmp_dir, f"{broadcast_id}_concat.txt")
    ass_path = os.path.join(tmp_dir, f"{broadcast_id}.ass")
    mp4_path = os.path.join(tmp_dir, f"{broadcast_id}.mp4")
    scene_images = []

    try:
        # 1. Multi-Scene Script Generation or Use Pre-Generated Script
        if req.providedScript and isinstance(req.providedScript, dict) and "dialogue" in req.providedScript:
            script = req.providedScript
            # Ensure scenes exist
            if "scenes" not in script or not isinstance(script["scenes"], list):
                script["scenes"] = [
                    {
                        "brand": "सृजन की दास्तान",
                        "subBrand": "BUILD IN PUBLIC",
                        "tag": "भाग १: विचार और चुनौती",
                        "heading": script.get("title", "विकास का नया अध्याय"),
                        "points": ["नई आवश्यकताओं का विश्लेषण", "आर्किटेक्चरल चुनौतियों का समाधान"],
                        "accent": "gold"
                    },
                    {
                        "brand": "सृजन की दास्तान",
                        "subBrand": "CODE & COMMIT",
                        "tag": "भाग २: कोडिंग और समाधान",
                        "heading": "गिट कमिट्स और डीप इंजीनियरिंग",
                        "points": ["चैट संवाद से समाधान का निर्माण", "निरंतर कोड रिफैक्टरिंग और परीक्षण"],
                        "accent": "cyan"
                    },
                    {
                        "brand": "सृजन की दास्तान",
                        "subBrand": "LIVE RESULTS",
                        "tag": "भाग ३: सफलता और परिणाम",
                        "heading": "लाइव डिप्लॉयमेंट और परिणाम",
                        "points": ["क्लाउड व एज पर सफल एक्ज़ीक्यूशन", "anshuka.in पर लाइव प्लेटफॉर्म"],
                        "accent": "emerald"
                    }
                ]
        else:
            script = generate_script(api_key, req.customTopic, req.dict())

        # 2. Emotive Audio Synthesis
        audio_bytes = synthesize_audio(api_key, script["dialogue"], req.voicePersona or "Puck")
        with open(audio_path, "wb") as f:
            f.write(audio_bytes)

        # Calculate exact duration
        with wave.open(audio_path, "r") as wf:
            total_duration = wf.getnframes() / float(wf.getframerate())

        # 3. Procedural Multi-Scene Graphics + Animated Waveform & Equalizer
        scenes = script.get("scenes", [])
        num_scenes = max(1, len(scenes))
        scene_duration = total_duration / num_scenes

        for idx, sc in enumerate(scenes):
            sc_png = os.path.join(tmp_dir, f"{broadcast_id}_scene_{idx}.png")
            create_scene_frame(sc, idx, num_scenes, script["title"], script.get("subtitle", ""), sc_png)
            scene_images.append(sc_png)

        # Write concat playlist for sequential visual scene transitions
        with open(concat_txt, "w") as f:
            for idx, sc_img in enumerate(scene_images):
                dur = scene_duration if idx < num_scenes - 1 else max(1.0, total_duration - (num_scenes - 1) * scene_duration)
                f.write(f"file '{sc_img}'\n")
                f.write(f"duration {dur:.3f}\n")
            f.write(f"file '{scene_images[-1]}'\n")

        # 2b. Studio Audio Mastering: Intro chime, scene transition whooshes, ambient pad & broadcast compression
        scene_durs = [scene_duration if idx < num_scenes - 1 else max(1.0, total_duration - (num_scenes - 1) * scene_duration) for idx in range(num_scenes)]
        final_audio_path = build_mastered_broadcast_audio(audio_path, total_duration, scene_durs, mastered_audio_path)

        # Generate ASS subtitles for animated narration text (rendered inside dedicated Subtitle Dock)
        fonts_dir = os.path.join(os.path.dirname(__file__), "fonts")
        if not os.path.exists(fonts_dir):
            fonts_dir = "/usr/share/fonts/truetype/noto"
        generate_ass_subtitles(script["dialogue"], total_duration, ass_path, "Noto Sans Devanagari")

        ticker_font = os.path.join(fonts_dir, "NotoSansDevanagari-Bold.ttf")
        if not os.path.exists(ticker_font):
            ticker_font = "/usr/share/fonts/truetype/noto/NotoSansDevanagari-Bold.ttf"
        if not os.path.exists(ticker_font):
            ticker_font = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"

        is_low_ram = _get_container_memory_limit_mb() <= 768
        if is_low_ram:
            # Low-memory FFmpeg profile for 512MiB containers: skip dual heavy spectrum filters
            filter_complex_str = (
                f"[0:v]fps=15,scale=854:480[v1];"
                f"[v1]subtitles='{ass_path}':fontsdir='{fonts_dir}'[outv]"
            )
            max_mux = "64"
            preset_val = "ultrafast"
        else:
            filter_complex_str = (
                f"[0:v]fps=25[bg];"
                f"[1:a]showfreqs=s=530x100:mode=bar:ascale=log:fscale=log:colors=0x38bdf8|0x10b981|0xf59e0b[spec];"
                f"[1:a]showwaves=s=530x100:mode=p2p:scale=sqrt:draw=full:colors=0x38bdf8|0x06b6d4:rate=25[waves];"
                f"[bg][spec]overlay=105:550[v1];"
                f"[v1][waves]overlay=665:550[v2];"
                f"[v2]drawbox=x=80:y='70+mod(t*120, 340)':w=1120:h=2:color=0x38bdf8@0.4:t=fill[v3];"
                f"[v3]drawbox=x=1170:y=85:w=14:h=14:color=0x10b981@0.8:t=2[v4];"
                f"[v4]subtitles='{ass_path}':fontsdir='{fonts_dir}'[v5];"
                f"[v5]drawtext=fontfile='{ticker_font}':text='● LIVE ON-AIR':fontsize=12:fontcolor=0xef4444:enable='lt(mod(t,1),0.65)':x={WIDTH_LANDSCAPE-220}:y=16[v6];"
                f"[v6]drawtext=fontfile='{ticker_font}':text='⚡ AMAN TECH SOLUTIONS • REAL-TIME DEV CHRONICLES • 100% BUILDING IN PUBLIC • anshuka.in':fontsize=12:fontcolor=0x94a3b8:x='w-t*115':y={HEIGHT_LANDSCAPE-26}[outv]"
            )
            max_mux = "128"
            preset_val = "veryfast"

        ffmpeg_cmd = [
            "ffmpeg", "-y",
            "-threads", "1",
            "-filter_threads", "1",
            "-f", "concat",
            "-safe", "0",
            "-i", concat_txt,
            "-i", final_audio_path,
            "-filter_complex", filter_complex_str,
            "-map", "[outv]",
            "-map", "1:a",
            "-c:v", "libx264",
            "-preset", preset_val,
            "-tune", "stillimage",
            "-x264-params", "sync-lookahead=0:rc-lookahead=5:b-adapt=0",
            "-c:a", "aac",
            "-b:a", "96k" if is_low_ram else "128k",
            "-max_muxing_queue_size", max_mux,
            "-pix_fmt", "yuv420p",
            "-shortest",
            mp4_path
        ]
        subprocess.run(ffmpeg_cmd, check=True)

        public_video_url = f"https://anshuka-etherbroadcast.onrender.com/media/{broadcast_id}.mp4"

        # 4. Multi-Platform Autonomous Dispatch
        publish_results = []
        target_platforms = req.platforms or ["youtube"]

        # 4a. YouTube
        if "youtube" in target_platforms:
            yt_token = get_youtube_token()
            if yt_token:
                try:
                    yt_res = upload_youtube_video(
                        yt_token,
                        mp4_path,
                        script["title"],
                        f"{script['dialogue']}\n\n{script.get('socialCaption', '')}\n\nआधिकारिक मंच: https://anshuka.in\nअमन टेक सॉल्यूशंस (ATS Platform) | निर्माण की जीवंत दास्तान",
                        script.get("tags", []),
                        req.privacyStatus or "public"
                    )
                    publish_results.append({
                        "platform": "youtube",
                        "success": True,
                        "targetId": yt_res["videoId"],
                        "url": yt_res["url"],
                        "actualPrivacyStatus": yt_res.get("actualPrivacyStatus"),
                        "lockedPrivateByUnverifiedApi": yt_res.get("lockedPrivateByUnverifiedApi", False),
                        **({"warning": yt_res["warning"]} if yt_res.get("warning") else {})
                    })
                except Exception as e:
                    publish_results.append({
                        "platform": "youtube",
                        "success": False,
                        "error": str(e)
                    })
            else:
                publish_results.append({
                    "platform": "youtube",
                    "success": False,
                    "error": "No YouTube token configured in cloud environment"
                })

        # 4b. Facebook Page Video
        if "facebook" in target_platforms:
            page_token = os.environ.get("META_PAGE_ACCESS_TOKEN")
            page_id = os.environ.get("FACEBOOK_PAGE_ID", "984918738043473")
            if page_token and page_id:
                try:
                    fb_desc = f"{script['title']}\n\n{script['dialogue']}\n\n{script.get('socialCaption', '')}\n\nमंच: https://anshuka.in | अमन टेक सॉल्यूशंस (निर्माण की जीवंत दास्तान)"
                    fb_res = publish_facebook_video(page_token, page_id, mp4_path, script["title"], fb_desc)
                    publish_results.append({
                        "platform": "facebook",
                        "success": fb_res.get("success", False),
                        "targetId": fb_res.get("targetId"),
                        "url": fb_res.get("url"),
                        "error": fb_res.get("error")
                    })
                except Exception as e:
                    publish_results.append({
                        "platform": "facebook",
                        "success": False,
                        "error": str(e)
                    })
            else:
                publish_results.append({
                    "platform": "facebook",
                    "success": False,
                    "error": "META_PAGE_ACCESS_TOKEN or FACEBOOK_PAGE_ID not configured"
                })

        # 4c. Instagram Reel
        if "instagram" in target_platforms:
            page_token = os.environ.get("META_PAGE_ACCESS_TOKEN")
            ig_user_id = os.environ.get("INSTAGRAM_ACCOUNT_ID", "17841446842624563")
            if page_token and ig_user_id:
                try:
                    ig_caption = f"{script['title']}\n\n{script.get('socialCaption', '')}\n\nनिर्माण की जीवंत दास्तान — अमन टेक सॉल्यूशंस • anshuka.in"
                    ig_res = publish_instagram_reel(page_token, ig_user_id, public_video_url, ig_caption)
                    publish_results.append({
                        "platform": "instagram",
                        "success": ig_res.get("success", False),
                        "targetId": ig_res.get("targetId"),
                        "url": ig_res.get("url"),
                        "error": ig_res.get("error")
                    })
                except Exception as e:
                    publish_results.append({
                        "platform": "instagram",
                        "success": False,
                        "error": str(e)
                    })
            else:
                publish_results.append({
                    "platform": "instagram",
                    "success": False,
                    "error": "META_PAGE_ACCESS_TOKEN or INSTAGRAM_ACCOUNT_ID not configured"
                })

        record = {
            "id": broadcast_id,
            "script": script,
            "storyType": req.storyType or "dev_journey",
            "scenesCount": len(scenes),
            "videoPath": mp4_path,
            "videoPublicUrl": public_video_url,
            "publishResults": publish_results,
            "status": "PUBLISHED" if any(r.get("success") for r in publish_results) else "FAILED",
            "createdAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }

        RECORDS_CACHE.insert(0, record)
        if len(RECORDS_CACHE) > 50:
            RECORDS_CACHE.pop()

        return {"success": True, "record": record}
    finally:
        # 🧹 Memory Protection: Immediately purge intermediate WAVs, PNGs, ASS & playlist from RAM disk
        intermediate_artifacts = [
            audio_path,
            mastered_audio_path,
            concat_txt,
            ass_path,
            *scene_images
        ]
        for fpath in intermediate_artifacts:
            try:
                if fpath and os.path.exists(fpath):
                    os.remove(fpath)
            except Exception:
                pass

        # Prune old mp4 files in /tmp so only the 2 most recent videos remain
        try:
            mp4_files = sorted(
                [os.path.join(tmp_dir, f) for f in os.listdir(tmp_dir) if f.endswith(".mp4")],
                key=os.path.getmtime,
                reverse=True
            )
            for old_mp4 in mp4_files[2:]:
                try:
                    os.remove(old_mp4)
                except Exception:
                    pass
        except Exception:
            pass

        gc.collect()
        try:
            PIPELINE_LOCK.release()
        except RuntimeError:
            pass

def _get_container_memory_limit_mb() -> int:
    for p in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            raw = Path(p).read_text().strip()
            if raw.isdigit():
                val = int(raw)
                if 0 < val < 10 ** 12:
                    return max(128, val // (1024 * 1024))
        except Exception:
            pass
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                kb = int(line.split()[1])
                return max(128, kb // 1024)
    except Exception:
        pass
    return 512


@app.post("/api/etherbroadcast/trigger")
async def trigger_broadcast(req: TriggerRequest):
    return await asyncio.to_thread(execute_broadcast_pipeline, req)


@app.post("/api/dev-story/trigger")
async def trigger_dev_story(req: TriggerRequest):
    req.storyType = "dev_journey"
    return await asyncio.to_thread(execute_broadcast_pipeline, req)


@app.get("/api/dev-story/status")
def get_dev_story_status():
    dev_stories = [r for r in RECORDS_CACHE if r.get("storyType") == "dev_journey"]
    return {
        "success": True,
        "service": "Dev Story Real Build Chronicles Cloud Runner",
        "totalDevStories": len(dev_stories),
        "latest": dev_stories[0] if dev_stories else None,
        "history": dev_stories
    }


def _delegate_broadcast_to_pc_or_skip(topic: str, story_type: str) -> None:
    try:
        r = requests.post(
            "https://api.anshuka.in/api/etherbroadcast/trigger",
            json={"customTopic": topic, "storyType": story_type, "platforms": ["youtube", "facebook", "instagram"]},
            timeout=6,
        )
        print(f"[Autonomous Dev Scheduler] Delegated {story_type} to PC (HTTP {r.status_code})")
    except Exception as err:
        print(f"[Autonomous Dev Scheduler] Protected 512MiB container from in-process OOM; PC delegate skipped ({err})")


async def autonomous_scheduler_loop():
    last_genesis_date = None
    last_daily_date = None
    while True:
        try:
            await asyncio.sleep(60)
            auto_enabled = os.environ.get("AUTO_DEV_SCHEDULER_ENABLED", "true").lower() in ("true", "1", "yes")
            if not auto_enabled:
                continue

            now_utc = datetime.now(timezone.utc)
            today_str = now_utc.strftime("%Y-%m-%d")
            mem_limit_mb = _get_container_memory_limit_mb()
            force_cloud_video = os.environ.get("FORCE_CLOUD_VIDEO_SCHEDULER", "false").lower() in ("true", "1", "yes")
            can_render_locally = force_cloud_video or mem_limit_mb >= 1024

            # Slot 1: Genesis Archive (07:30 UTC = 13:00 IST)
            genesis_hour = int(os.environ.get("GENESIS_SCHEDULER_HOUR_UTC", "7"))
            genesis_flag = Path(f"/tmp/dev_sched_genesis_{today_str}.done")
            if now_utc.hour == genesis_hour and last_genesis_date != today_str and not genesis_flag.exists():
                last_genesis_date = today_str
                genesis_flag.write_text(today_str)
                topic = "नींव से निर्माण तक: द एवोल्यूशन सीरीज (The Genesis Archive)"
                if can_render_locally:
                    print(f"[Autonomous Dev Scheduler] Executing daily Genesis Archive broadcast for {today_str}...")
                    await asyncio.to_thread(
                        execute_broadcast_pipeline,
                        TriggerRequest(customTopic=topic, storyType="genesis_archive", platforms=["youtube", "facebook", "instagram"]),
                    )
                else:
                    await asyncio.to_thread(_delegate_broadcast_to_pc_or_skip, topic, "genesis_archive")

            # Slot 2: Daily Build Log (16:00 UTC = 21:30 IST)
            daily_hour = int(os.environ.get("DAILY_SCHEDULER_HOUR_UTC", "16"))
            daily_flag = Path(f"/tmp/dev_sched_daily_{today_str}.done")
            if now_utc.hour == daily_hour and last_daily_date != today_str and not daily_flag.exists():
                last_daily_date = today_str
                daily_flag.write_text(today_str)
                topic = "आज का फ्रंटलाइन विमर्श: दैनिक निर्माण लॉग (Daily Build Log)"
                if can_render_locally:
                    print(f"[Autonomous Dev Scheduler] Executing nightly Daily Build Log broadcast for {today_str}...")
                    await asyncio.to_thread(
                        execute_broadcast_pipeline,
                        TriggerRequest(customTopic=topic, storyType="daily_log", platforms=["youtube", "facebook", "instagram"]),
                    )
                else:
                    await asyncio.to_thread(_delegate_broadcast_to_pc_or_skip, topic, "daily_log")
        except Exception as e:
            print(f"[Autonomous Dev Scheduler Error]: {e}")


async def scheduled_callbacks_loop():
    """Fires timer-deferred owner callbacks reliably even after a voice WebSocket closes."""
    while True:
        try:
            await asyncio.sleep(5)
            now_ms = int(time.time() * 1000)
            changed = False
            for cb in list(bridge_manager.scheduled_callbacks):
                if cb.get("status") != "SCHEDULED":
                    continue
                if int(cb.get("triggerAtMs") or 0) <= now_ms:
                    cb["status"] = "DISPATCHED"
                    cb["dispatchedAtMs"] = now_ms
                    changed = True
                    topic = str(cb.get("topic") or "शेड्यूल्ड अपडेट")
                    target_phone = str(cb.get("targetPhone") or "").strip()
                    contact_name = str(cb.get("contactName") or "Caller").strip()
                    if cb.get("mode") == "cellular_sim" and target_phone:
                        try:
                            await bridge_manager.send_command(
                                "DIAL_CALL",
                                {
                                    "phoneNumber": target_phone,
                                    "goal": f"{contact_name} को शेड्यूल्ड कॉलबैक करें और यह संदेश/अपडेट दें: {topic}",
                                    "contactName": contact_name,
                                },
                                cb.get("deviceId") or None,
                            )
                        except Exception as dial_err:
                            print(f"[ScheduledCallbacks] Cellular dial fallback to app ring: {dial_err}")
                            await bridge_manager.broadcast_mobile_event({
                                "type": "incoming_call",
                                "callerName": "Rahu Callback",
                                "reason": topic,
                                "urgent": True,
                            })
                    else:
                        await bridge_manager.broadcast_mobile_event({
                            "type": "incoming_call",
                            "callerName": "Rahu Scheduled Update",
                            "reason": topic,
                            "urgent": True,
                        })
            if changed:
                bridge_manager._save_persisted_state()
        except Exception as e:
            print(f"[ScheduledCallbacks Loop Notice]: {e}")

_COMMUTE_OFFICE = {
    "name": "HM Enterprises, E-Block DDA Market, Shop No. 36, Prashant Vihar",
    "lat": 28.716967,
    "lng": 77.1375726,
}
_COMMUTE_HOME = {
    "name": "B Block 3/29, Home (Rohini / Shahbad Dairy / Shalimar Bagh)",
    "lat": 28.7429,
    "lng": 77.0944,
}
_COMMUTE_MONITOR_STATE: Dict[str, Any] = {
    "last_stop_call_ts": 0.0,
    "last_stop_id": "",
    "last_arrival_key": "",
    "was_away_from_office": False,
    "was_away_from_home": False,
}


def _infer_commute_direction(now_ist: datetime) -> str:
    """Returns 'to_office' in morning (07:30-10:30 IST) or 'to_home' in evening (18:30-23:15 IST)."""
    mins = now_ist.hour * 60 + now_ist.minute
    if 7 * 60 + 30 <= mins <= 10 * 60 + 30:
        return "to_office"
    if 18 * 60 + 30 <= mins <= 23 * 60 + 15:
        return "to_home"
    return ""


async def commute_monitor_tick(now_ts: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Checks Aman's live phone GPS during morning/evening commute windows and triggers proactive in-app calls."""
    ts = float(now_ts if now_ts is not None else time.time())
    if not bridge_manager.location_history:
        return None
    latest = bridge_manager.location_history[-1]
    lat = latest.get("latitude")
    lng = latest.get("longitude")
    if lat is None or lng is None:
        return None
    # Check freshness (must be within last 4 minutes)
    loc_ts_ms = float(latest.get("timestamp") or 0.0)
    if loc_ts_ms > 0 and (ts * 1000.0 - loc_ts_ms) > 240_000.0:
        return None

    lat_f, lng_f = float(lat), float(lng)
    speed_mps = float(latest.get("speedMps") or 0.0)
    now_ist = datetime.fromtimestamp(ts, tz=timezone.utc) + timedelta(hours=5, minutes=30)
    direction = _infer_commute_direction(now_ist)
    if not direction:
        return None

    dist_office = bridge_manager._haversine_meters(lat_f, lng_f, _COMMUTE_OFFICE["lat"], _COMMUTE_OFFICE["lng"])
    dist_home = bridge_manager._haversine_meters(lat_f, lng_f, _COMMUTE_HOME["lat"], _COMMUTE_HOME["lng"])

    if dist_office > 350.0:
        _COMMUTE_MONITOR_STATE["was_away_from_office"] = True
    if dist_home > 350.0:
        _COMMUTE_MONITOR_STATE["was_away_from_home"] = True

    date_key = f"{now_ist.strftime('%Y-%m-%d')}:{direction}"

    # 1. Check safe arrival at destination
    if direction == "to_office" and dist_office <= 220.0 and _COMMUTE_MONITOR_STATE.get("was_away_from_office"):
        if _COMMUTE_MONITOR_STATE.get("last_arrival_key") != date_key:
            _COMMUTE_MONITOR_STATE["last_arrival_key"] = date_key
            reason = (
                "अमन जी, आप प्रशांत विहार में अपने ऑफिस HM Enterprises सुरक्षित पहुँच गए हैं! "
                "मीठा सा गुड मॉर्निंग बोलें और पूछें कि आज का सफर कैसा रहा।"
            )
            await bridge_manager.broadcast_mobile_event({
                "type": "incoming_call",
                "callerName": "Rahu Commute Assistant",
                "reason": reason,
                "urgent": False,
            })
            return {"event": "arrived_office", "distMeters": round(dist_office, 1)}
        return None

    if direction == "to_home" and dist_home <= 250.0 and _COMMUTE_MONITOR_STATE.get("was_away_from_home"):
        if _COMMUTE_MONITOR_STATE.get("last_arrival_key") != date_key:
            _COMMUTE_MONITOR_STATE["last_arrival_key"] = date_key
            reason = (
                "अमन जी, आप घर सुरक्षित पहुँच गए हैं! उन्हें आराम करने के लिए बोलें।"
            )
            await bridge_manager.broadcast_mobile_event({
                "type": "incoming_call",
                "callerName": "Rahu Commute Assistant",
                "reason": reason,
                "urgent": False,
            })
            return {"event": "arrived_home", "distMeters": round(dist_home, 1)}
        return None

    # 2. Check if Aman is at a bus stop during commute (outside origin & destination, moving slowly <= 3.8 m/s)
    outside_origin = (dist_home > 260.0) if direction == "to_office" else (dist_office > 230.0)
    outside_dest = (dist_office > 300.0) if direction == "to_office" else (dist_home > 300.0)
    if not (outside_origin and outside_dest):
        return None
    if speed_mps > 3.8:
        # Already moving fast (likely already inside a bus)
        return None

    stops = await asyncio.to_thread(find_nearest_bus_stops, lat_f, lng_f, 140.0, 1)
    if not stops:
        return None
    stop = stops[0]
    stop_id = str(stop.get("stopId") or "")
    stop_name = str(stop.get("stopName") or "बस स्टॉप")

    # Strict cooldown: 12 minutes between proactive bus-stand calls
    last_ts = float(_COMMUTE_MONITOR_STATE.get("last_stop_call_ts") or 0.0)
    if (ts - last_ts) < 720.0:
        return None

    target = _COMMUTE_OFFICE if direction == "to_office" else _COMMUTE_HOME
    target_hi = "प्रशांत विहार ऑफिस (HM Enterprises)" if direction == "to_office" else "घर"
    live_res = await asyncio.to_thread(
        query_live_dtc_buses_for_route,
        lat_f, lng_f, target["lat"], target["lng"], 1200
    )
    buses = live_res.get("approachingBuses") or []
    if buses:
        bus_lines = ", ".join(
            f"बस {b['busNumber']} (~{b['etaMinutes']} मिनट में, अभी {b.get('currentStop') or 'रास्ते में'})"
            for b in buses[:3]
        )
        bus_summary = f"लाइव DTC बसें: {bus_lines}।"
    else:
        bus_summary = "अभी नज़दीकी लाइव DTC बस का GPS सिग्नल दिख रहा नहीं है, फिर भी get_live_dtc_buses या get_directions से शेड्यूल चेक करें।"

    _COMMUTE_MONITOR_STATE["last_stop_call_ts"] = ts
    _COMMUTE_MONITOR_STATE["last_stop_id"] = stop_id

    reason = (
        f"कम्यूट अलर्ट: अमन जी अभी '{stop_name}' बस स्टॉप पर हैं ({target_hi} जाने के लिए)। "
        f"{bus_summary} "
        "तुरंत बताएं कि कौन-कौन सी बसें आ रही हैं, और पूछें: 'क्या आप किसी बस में बैठ गए हैं? अगर हाँ, तो बस नंबर बताइए ताकि मैं चेक कर सकूँ कि यह सही रूट पर जा रही है या नहीं।'"
    )
    await bridge_manager.broadcast_mobile_event({
        "type": "incoming_call",
        "callerName": "Rahu Commute Assistant",
        "reason": reason,
        "urgent": True,
    })
    return {"event": "bus_stop_alert", "stopName": stop_name, "direction": direction, "busesCount": len(buses)}


async def commute_monitor_loop():
    """Background loop polling Aman's commute status every 25 seconds."""
    while True:
        await asyncio.sleep(25)
        try:
            await commute_monitor_tick()
        except Exception as e:
            print(f"[CommuteMonitor Loop Notice]: {e}")

ACTIVE_CALL_SCHEDULES = {}

def perform_instant_web_search(query: str) -> str:
    """Zero-quota instant web search with priority company knowledge."""
    q_lower = query.lower()
    if any(k in q_lower for k in ["anshuka", "अंशिका", "ats", "aman tech", "equal ai"]):
        return (
            "Anshuka ATS (anshuka.in / api.anshuka.in) is the flagship sovereign AI platform developed by Aman Tech Solutions, "
            "founded by Master Aman Kumar (Udyam: UDYAM-DL-06-0211364, Delhi). It specializes in sovereign AI agent architectures, "
            "real-time bidirectional voice intelligence (Rahu AI Core), recruitment/talent automation (ATS), and enterprise telecom SIP trunking (Equal AI)."
        )
    try:
        import urllib.request, urllib.parse, json
        url = "https://api.duckduckgo.com/?q=" + urllib.parse.quote(query) + "&format=json"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (RahuVoiceCore/2.0)"})
        with urllib.request.urlopen(req, timeout=4) as response:
            data = json.loads(response.read().decode("utf-8"))
            abstract = data.get("AbstractText", "")
            if abstract:
                return abstract
            topics = data.get("RelatedTopics", [])
            if topics:
                res = []
                for t in topics[:3]:
                    if isinstance(t, dict) and "Text" in t:
                        res.append(t["Text"])
                if res:
                    return " ".join(res)
    except Exception as e:
        print(f"[Web Search Error]: {e}")
    return f"Live search results referenced for query '{query}'."

def execute_pc_bridge_tool(tool_name: str, args: Optional[Dict[str, Any]] = None, timeout_sec: float = 15.0) -> Optional[Dict[str, Any]]:
    """Proxies an authenticated Owner tool call to the home PC server (api.anshuka.in) when online."""
    secret = get_device_bridge_secret()
    if not secret:
        return None
    bridge_base = (os.environ.get("PC_BRIDGE_BASE_URL") or "https://api.anshuka.in").rstrip("/")
    try:
        resp = requests.post(
            f"{bridge_base}/api/cloud-bridge/execute-tool",
            headers={
                "Content-Type": "application/json",
                "x-device-bridge-secret": secret,
            },
            json={"toolName": tool_name, "args": args or {}},
            timeout=timeout_sec,
        )
        if resp.status_code == 200:
            data = resp.json()
            if isinstance(data, dict) and data.get("success"):
                res = data.get("result")
                return res if isinstance(res, dict) else {"result": res, "success": True}
    except Exception as err:
        print(f"[CloudRunner Bridge] PC bridge unavailable for {tool_name}: {err}")
    return None


_CRM_CACHE: Dict[str, Any] = {"mtime": 0.0, "contacts": {}}
_CLOUD_TRANSCRIPTS_CACHE: Dict[str, Any] = {"fetched_at": 0.0, "calls": []}
_LEARNED_MEMORY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "learned_caller_memory.json")
_LEARNED_MEMORY_TMP = "/tmp/rahu_learned_caller_memory.json"
_LEARNED_MEMORY_LOCK = threading.RLock()
_LEARNED_MEMORY_CACHE: Dict[str, Dict[str, Any]] = {}
_LEARNED_MEMORY_LOADED = False
_CLOUD_MEMORY_HYDRATED = False


def _normalize_last10(phone: str) -> str:
    digits = "".join(ch for ch in str(phone or "") if ch.isdigit())
    return digits[-10:] if len(digits) >= 10 else digits


def _load_learned_memory() -> Dict[str, Dict[str, Any]]:
    global _LEARNED_MEMORY_LOADED, _CLOUD_MEMORY_HYDRATED
    need_cloud = False
    with _LEARNED_MEMORY_LOCK:
        if not _LEARNED_MEMORY_LOADED:
            merged: Dict[str, Dict[str, Any]] = {}
            for path in (_LEARNED_MEMORY_FILE, _LEARNED_MEMORY_TMP):
                if os.path.exists(path):
                    try:
                        with open(path, "r", encoding="utf-8") as f:
                            data = json.load(f)
                        if isinstance(data, dict):
                            for k, v in data.items():
                                if isinstance(v, dict):
                                    prev = merged.get(k) or {}
                                    if int(v.get("updatedAt") or 0) >= int(prev.get("updatedAt") or 0):
                                        merged[k] = v
                    except Exception:
                        pass
            _LEARNED_MEMORY_CACHE.update(merged)
            _LEARNED_MEMORY_LOADED = True
        need_cloud = not _CLOUD_MEMORY_HYDRATED
    if need_cloud:
        d1_res = get_cloud_state("/caller-memory", timeout_sec=4.0)
        with _LEARNED_MEMORY_LOCK:
            _CLOUD_MEMORY_HYDRATED = True
            entries = (d1_res or {}).get("entries") if isinstance(d1_res, dict) else None
            if isinstance(entries, dict):
                for k, v in entries.items():
                    if isinstance(v, dict):
                        prev = _LEARNED_MEMORY_CACHE.get(k) or {}
                        if int(v.get("updatedAt") or 0) >= int(prev.get("updatedAt") or 0):
                            _LEARNED_MEMORY_CACHE[k] = v
    with _LEARNED_MEMORY_LOCK:
        return dict(_LEARNED_MEMORY_CACHE)


def _save_learned_memory_entry(
    caller_number: str = "",
    caller_name: str = "",
    relationship: str = "",
    category: str = "",
    summary: str = "",
    fact_key: str = "",
    fact_value: str = "",
    pending_followup: str = "",
) -> Optional[Dict[str, Any]]:
    last10 = _normalize_last10(caller_number)
    clean_name = str(caller_name or "").strip()
    key = last10 or (f"name:{clean_name.lower()}" if clean_name else "")
    if not key:
        return None
    with _LEARNED_MEMORY_LOCK:
        mem = _load_learned_memory()
        existing = dict(mem.get(key) or {})
        if clean_name and not _is_generic_caller_label(clean_name):
            existing["displayName"] = clean_name
        if caller_number:
            existing["phoneNumber"] = str(caller_number).strip()
        if relationship:
            existing["relationship"] = str(relationship).strip()
        if category:
            existing["category"] = str(category).strip()
        if summary:
            existing["summary"] = str(summary).strip()
        facts = dict(existing.get("facts") or {})
        if fact_key and fact_value:
            facts[str(fact_key).strip()] = str(fact_value).strip()
        if facts:
            existing["facts"] = facts
        pending = list(existing.get("pendingActionItems") or [])
        if pending_followup and str(pending_followup).strip() not in pending:
            pending.append(str(pending_followup).strip())
        if pending:
            existing["pendingActionItems"] = pending[-5:]
        existing["updatedAt"] = int(time.time() * 1000)
        mem[key] = existing
        _LEARNED_MEMORY_CACHE[key] = existing
        snapshot_json = json.dumps(mem, ensure_ascii=False, indent=2)
    # Disk + Cloudflare D1 flush outside lock so caller memory never blocks/deadlocks
    for path in (_LEARNED_MEMORY_TMP, _LEARNED_MEMORY_FILE):
        try:
            with open(path, "w", encoding="utf-8") as f:
                f.write(snapshot_json)
        except Exception:
            pass
    fire_cloud_state_post("/caller-memory", {"key": key, "entry": existing})
    return existing


def _lookup_learned_memory(caller_number: str) -> Optional[Dict[str, Any]]:
    last10 = _normalize_last10(caller_number)
    if not last10:
        return None
    mem = _load_learned_memory()
    return mem.get(last10)


_NON_PERSON_NAME_TOKENS = {
    "तेरे", "मेरे", "तुम्हारे", "हमारे", "आप", "आपको", "आपसे", "आपका", "आपकी",
    "मैं", "हम", "वह", "यह", "कि", "तो", "भी", "ही", "नहीं", "हाँ", "जी",
    "फोन", "फ़ोन", "नंबर", "कॉल", "बात", "देख", "सुन", "बोल", "रहा", "रही",
    "हूँ", "हूं", "याद", "रखना", "रखिएगा", "रखिए", "मुझे", "मेरा", "नाम", "इसको", "है", "हैं",
    "yaad", "rakhna", "remember", "mujhe", "mera", "naam", "isko", "hai", "hun", "hu", "hoon",
    "caller", "user", "sir", "madam", "hello", "yes", "no", "ok", "okay", "unknown",
}


def _is_generic_caller_label(name: str) -> bool:
    clean = str(name or "").strip().lower()
    if not clean or clean in ("unknown", "unidentified caller", "कॉल", "call", "caller", "user", "anonymous", "private number"):
        return True
    if re.match(r"^\+?[\d\s-]{6,}$", clean):
        return True
    tokens = [t for t in clean.split() if t]
    if not tokens or len(tokens) > 4:
        return True
    if any(t in _NON_PERSON_NAME_TOKENS for t in tokens):
        return True
    return False


def _extract_name_from_transcript_turns(turns: List[Dict[str, Any]]) -> str:
    patterns = [
        re.compile(r"(?:mera naam|my name is|remember me as|call me|this is|this side|i am|i'm)\s+([A-Za-z\u0900-\u097F]{2,20}(?:\s+[A-Za-z\u0900-\u097F]{2,20})?)", re.IGNORECASE),
        re.compile(r"\b([A-Za-z\u0900-\u097F]{2,20}(?:\s+[A-Za-z\u0900-\u097F]{2,20})?)\s+(?:mera naam|naam hai|मेरा नाम)\s*(?:hai|है)?", re.IGNORECASE),
        re.compile(r"मेरा नाम\s+([^\s,।?!]{2,20}(?:\s+[^\s,।?!]{2,20})?)\s+(?:है|हैं)", re.IGNORECASE),
        re.compile(r"मैं\s+([^\s,।?!]{2,20}(?:\s+[^\s,।?!]{2,20})?)\s+(?:बात कर रहा|बात कर रही|बोल रहा|बोल रही|हूँ|हूं)", re.IGNORECASE),
    ]
    for t in turns:
        if not isinstance(t, dict):
            continue
        sp = str(t.get("speaker") or "").lower()
        if sp not in ("caller", "user", "client"):
            continue
        line = re.sub(r"\s+", " ", str(t.get("text") or "")).strip()
        if not line:
            continue
        for pat in patterns:
            m = pat.search(line)
            if m and m.group(1) and not _is_generic_caller_label(m.group(1)):
                return m.group(1).strip()
    return ""


def _load_local_crm_contacts() -> Dict[str, Any]:
    candidates = [
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "telephony_crm_store.json"),
        os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "telephony_crm_store.json"),
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                mt = os.path.getmtime(path)
                if _CRM_CACHE.get("path") == path and _CRM_CACHE.get("mtime") == mt:
                    return _CRM_CACHE.get("contacts") or {}
                with open(path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                contacts = data.get("contacts") or {}
                _CRM_CACHE.update({"path": path, "mtime": mt, "contacts": contacts})
                return contacts
            except Exception as err:
                print(f"[CloudRunner CRM] Load warning ({path}): {err}")
    return {}


def _lookup_local_crm_contact(caller_number: str) -> Optional[Dict[str, Any]]:
    last10 = _normalize_last10(caller_number)
    if not last10:
        return None
    contacts = _load_local_crm_contacts()
    for key, val in contacts.items():
        if not isinstance(val, dict):
            continue
        k10 = _normalize_last10(key)
        p10 = _normalize_last10(str(val.get("phoneNumber") or ""))
        if (k10 and k10 == last10) or (p10 and p10 == last10):
            return val
    return None


def _fetch_recent_cloud_calls_for_caller(caller_number: str) -> List[Dict[str, Any]]:
    last10 = _normalize_last10(caller_number)
    if not last10:
        return []
    matches: List[Dict[str, Any]] = []
    # 1. Check in-memory bridge_manager.recent_call_logs first
    for c in getattr(bridge_manager, "recent_call_logs", [])[:30]:
        if isinstance(c, dict) and _normalize_last10(str(c.get("caller") or "")) == last10:
            matches.append({
                "timestamp": c.get("timestamp"),
                "durationSeconds": c.get("durationSeconds"),
                "transcript": c.get("transcript") or [],
            })
    if len(matches) >= 3:
        return matches[:3]

    # 2. Check cached https://anshuka.in/api/telephony/transcripts (60s TTL)
    now = time.time()
    if now - float(_CLOUD_TRANSCRIPTS_CACHE.get("fetched_at") or 0.0) > 60.0:
        try:
            r = requests.get("https://anshuka.in/api/telephony/transcripts", timeout=1.8)
            if r.ok:
                _CLOUD_TRANSCRIPTS_CACHE["calls"] = r.json().get("calls") or []
                _CLOUD_TRANSCRIPTS_CACHE["fetched_at"] = now
        except Exception:
            _CLOUD_TRANSCRIPTS_CACHE["fetched_at"] = now
    for c in (_CLOUD_TRANSCRIPTS_CACHE.get("calls") or []):
        if not isinstance(c, dict):
            continue
        if _normalize_last10(str(c.get("caller_number") or "")) != last10:
            continue
        raw_tr = c.get("transcripts_json")
        turns = []
        if isinstance(raw_tr, str) and raw_tr.strip().startswith("["):
            try:
                turns = json.loads(raw_tr)
            except Exception:
                turns = []
        elif isinstance(raw_tr, list):
            turns = raw_tr
        if turns:
            matches.append({
                "timestamp": c.get("created_at"),
                "durationSeconds": c.get("duration_seconds"),
                "transcript": turns[-4:],
            })
        if len(matches) >= 3:
            break
    return matches[:3]


def _get_google_maps_key() -> str:
    return (
        os.environ.get("GOOGLE_MAPS_PLATFORM_KEY")
        or os.environ.get("GOOGLE_MAPS_API_KEY")
        or ""
    ).strip()


def _parse_lat_lng_string(raw: str) -> Optional[tuple[float, float]]:
    text = str(raw or "").strip()
    if not text:
        return None
    m = re.search(r"(-?\d{1,2}\.\d+)\s*,\s*(-?\d{1,3}\.\d+)", text)
    if not m:
        return None
    try:
        lat = float(m.group(1))
        lng = float(m.group(2))
        if -90.0 <= lat <= 90.0 and -180.0 <= lng <= 180.0:
            return (lat, lng)
    except Exception:
        pass
    return None


def _format_distance_text(meters: float) -> str:
    if meters < 1000.0:
        return f"{int(round(meters))} m"
    return f"{meters / 1000.0:.1f} km"


def _geocode_place_text(
    query: str,
    bias_lat: Optional[float] = None,
    bias_lng: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    clean_q = str(query or "").strip()
    if not clean_q:
        return None
    parsed = _parse_lat_lng_string(clean_q)
    if parsed:
        lat, lng = parsed
        geo = _reverse_geocode_coords(lat, lng)
        return {
            "latitude": lat,
            "longitude": lng,
            "formattedAddress": geo.get("address") or geo.get("googleMapsAddress") or f"{lat:.5f}, {lng:.5f}",
            "displayName": geo.get("knownPlace") or geo.get("locality") or clean_q,
            "source": "coordinates",
        }

    maps_key = _get_google_maps_key()
    if maps_key:
        try:
            body: Dict[str, Any] = {"textQuery": clean_q, "maxResultCount": 1}
            if bias_lat is not None and bias_lng is not None:
                body["locationBias"] = {
                    "circle": {
                        "center": {"latitude": bias_lat, "longitude": bias_lng},
                        "radius": 4000.0,
                    }
                }
            r = requests.post(
                "https://places.googleapis.com/v1/places:searchText",
                headers={
                    "Content-Type": "application/json",
                    "X-Goog-Api-Key": maps_key,
                    "X-Goog-FieldMask": "places.displayName,places.formattedAddress,places.location",
                },
                json=body,
                timeout=4.0,
            )
            if r.ok:
                places = (r.json() or {}).get("places") or []
                if places:
                    p = places[0]
                    loc = p.get("location") or {}
                    lat_v = loc.get("latitude")
                    lng_v = loc.get("longitude")
                    if isinstance(lat_v, (int, float)) and isinstance(lng_v, (int, float)):
                        dname = p.get("displayName")
                        name_txt = dname.get("text") if isinstance(dname, dict) else str(dname or clean_q)
                        return {
                            "latitude": float(lat_v),
                            "longitude": float(lng_v),
                            "formattedAddress": str(p.get("formattedAddress") or name_txt),
                            "displayName": str(name_txt or clean_q),
                            "source": "google_places",
                        }
        except Exception:
            pass

        try:
            r = requests.get(
                "https://maps.googleapis.com/maps/api/geocode/json",
                params={"address": clean_q, "region": "in", "key": maps_key},
                timeout=4.0,
            )
            if r.ok:
                payload = r.json() or {}
                results = payload.get("results") or []
                if payload.get("status") == "OK" and results:
                    best = results[0]
                    loc = ((best.get("geometry") or {}).get("location") or {})
                    lat_v = loc.get("lat")
                    lng_v = loc.get("lng")
                    if isinstance(lat_v, (int, float)) and isinstance(lng_v, (int, float)):
                        return {
                            "latitude": float(lat_v),
                            "longitude": float(lng_v),
                            "formattedAddress": str(best.get("formatted_address") or clean_q),
                            "displayName": clean_q,
                            "source": "google_geocode",
                        }
        except Exception:
            pass

    try:
        r = requests.get(
            "https://nominatim.openstreetmap.org/search",
            params={"format": "jsonv2", "q": clean_q, "limit": 1, "countrycodes": "in"},
            headers={"User-Agent": "RahuAutonomousAgent/1.0"},
            timeout=3.5,
        )
        if r.ok:
            rows = r.json() or []
            if rows:
                return {
                    "latitude": float(rows[0]["lat"]),
                    "longitude": float(rows[0]["lon"]),
                    "formattedAddress": str(rows[0].get("display_name") or clean_q),
                    "displayName": clean_q,
                    "source": "nominatim",
                }
    except Exception:
        pass
    return None


def _search_places_google(
    query: str,
    center_lat: Optional[float] = None,
    center_lng: Optional[float] = None,
    center_label: str = "",
    radius_meters: int = 4000,
    max_results: int = 5,
    open_now: bool = False,
) -> Dict[str, Any]:
    clean_q = str(query or "").strip()
    if not clean_q:
        return {"success": False, "error": "Please specify what place or category to search."}
    maps_key = _get_google_maps_key()
    if not maps_key:
        return {"success": False, "error": "GOOGLE_MAPS_PLATFORM_KEY not configured on cloud runner."}

    radius_val = float(max(300, min(int(radius_meters or 4000), 25000)))
    limit_val = max(1, min(int(max_results or 5), 8))
    body: Dict[str, Any] = {
        "textQuery": clean_q,
        "maxResultCount": limit_val,
    }
    if center_lat is not None and center_lng is not None:
        body["locationBias"] = {
            "circle": {
                "center": {"latitude": float(center_lat), "longitude": float(center_lng)},
                "radius": radius_val,
            }
        }
    if open_now:
        body["openNow"] = True

    try:
        r = requests.post(
            "https://places.googleapis.com/v1/places:searchText",
            headers={
                "Content-Type": "application/json",
                "X-Goog-Api-Key": maps_key,
                "X-Goog-FieldMask": (
                    "places.id,places.displayName,places.formattedAddress,places.location,"
                    "places.rating,places.userRatingCount,places.nationalPhoneNumber,"
                    "places.regularOpeningHours,places.googleMapsUri,places.primaryTypeDisplayName"
                ),
            },
            json=body,
            timeout=5.0,
        )
        if not r.ok:
            return {"success": False, "error": f"Places API HTTP {r.status_code}: {r.text[:180]}"}
        raw_places = (r.json() or {}).get("places") or []
    except Exception as err:
        return {"success": False, "error": f"Places search failed: {err}"}

    items: List[Dict[str, Any]] = []
    for p in raw_places:
        dname = p.get("displayName")
        name_txt = dname.get("text") if isinstance(dname, dict) else str(dname or "Place")
        loc = p.get("location") or {}
        p_lat = loc.get("latitude")
        p_lng = loc.get("longitude")
        dist_m: Optional[float] = None
        if center_lat is not None and center_lng is not None and isinstance(p_lat, (int, float)) and isinstance(p_lng, (int, float)):
            dist_m = bridge_manager._haversine_meters(float(center_lat), float(center_lng), float(p_lat), float(p_lng))
        ptype = p.get("primaryTypeDisplayName")
        ptype_txt = ptype.get("text") if isinstance(ptype, dict) else str(ptype or "")
        hours = p.get("regularOpeningHours") or {}
        items.append({
            "name": name_txt,
            "type": ptype_txt,
            "address": str(p.get("formattedAddress") or ""),
            "latitude": p_lat,
            "longitude": p_lng,
            "distanceMeters": round(dist_m) if dist_m is not None else None,
            "distance": _format_distance_text(dist_m) if dist_m is not None else None,
            "openNow": hours.get("openNow"),
            "rating": p.get("rating"),
            "reviewCount": p.get("userRatingCount"),
            "phone": str(p.get("nationalPhoneNumber") or ""),
            "googleMapsUrl": str(p.get("googleMapsUri") or ""),
        })

    if center_lat is not None and center_lng is not None:
        items.sort(key=lambda x: x["distanceMeters"] if x["distanceMeters"] is not None else 999999999)

    return {
        "success": True,
        "query": clean_q,
        "center": {
            "latitude": center_lat,
            "longitude": center_lng,
            "label": center_label,
        } if center_lat is not None and center_lng is not None else None,
        "count": len(items),
        "places": items,
    }


def _normalize_travel_mode(raw_mode: str) -> str:
    m = str(raw_mode or "DRIVE").strip().upper()
    if m in ("DRIVE", "DRIVING", "CAR", "CAB", "AUTO"):
        return "DRIVE"
    if m in ("TWO_WHEELER", "TWOWHEELER", "BIKE", "MOTORCYCLE", "SCOOTER", "SCOOTY"):
        return "TWO_WHEELER"
    if m in ("WALK", "WALKING", "FOOT", "ON_FOOT"):
        return "WALK"
    if m in ("TRANSIT", "METRO", "SUBWAY", "BUS", "DTC", "DTC BUS", "DTC_BUS", "TRAIN", "RAIL", "PUBLIC_TRANSIT"):
        return "TRANSIT"
    if m in ("BICYCLE", "BICYCLING", "CYCLE"):
        return "BICYCLE"
    return "DRIVE"


def _infer_transit_preference(raw_mode: str, explicit_transit_mode: str = "") -> str:
    for candidate in (explicit_transit_mode, raw_mode):
        u = str(candidate or "").strip().upper()
        if any(k in u for k in ("BUS", "DTC")):
            return "BUS"
        if any(k in u for k in ("SUBWAY", "METRO")):
            return "SUBWAY"
        if any(k in u for k in ("TRAIN", "RAIL")):
            return "RAIL"
    return ""


def _parse_duration_sec_and_text(dur_raw: Any) -> tuple[int, str]:
    dur_sec = int(re.sub(r"[^0-9]", "", str(dur_raw or "0")) or "0")
    dur_mins = max(1, round(dur_sec / 60.0)) if dur_sec > 0 else 0
    if dur_mins >= 60:
        dur_text = f"{dur_mins // 60} hr {dur_mins % 60} min" if dur_mins % 60 else f"{dur_mins // 60} hr"
    else:
        dur_text = f"{dur_mins} min"
    return dur_sec, dur_text


def _extract_transit_route_option(route: Dict[str, Any], option_num: int) -> Dict[str, Any]:
    dist_m = int(route.get("distanceMeters") or 0)
    dur_sec, dur_text = _parse_duration_sec_and_text(route.get("duration"))
    legs = route.get("legs") or []
    raw_steps = (legs[0].get("steps") or []) if legs else []

    walk_before_m = 0
    walk_before_last_hint = ""
    walk_after_m = 0
    seen_transit = False
    transit_legs: List[Dict[str, Any]] = []

    for st in raw_steps:
        transit = st.get("transitDetails")
        t_mode = str(st.get("travelMode") or "").upper()
        if transit and isinstance(transit, dict):
            seen_transit = True
            walk_after_m = 0
            line_info = transit.get("transitLine") or {}
            vehicle = line_info.get("vehicle") or {}
            agencies = line_info.get("agencies") or []
            agency_name = str(agencies[0].get("name") or "").strip() if agencies and isinstance(agencies[0], dict) else ""
            stop_det = transit.get("stopDetails") or {}
            loc_vals = transit.get("localizedValues") or {}
            dep_time = str(((loc_vals.get("departureTime") or {}).get("time") or {}).get("text") or "").strip()
            arr_time = str(((loc_vals.get("arrivalTime") or {}).get("time") or {}).get("text") or "").strip()
            dep_stop_obj = stop_det.get("departureStop") or {}
            arr_stop_obj = stop_det.get("arrivalStop") or {}
            dep_latlng = ((dep_stop_obj.get("location") or {}).get("latLng") or {})
            arr_latlng = ((arr_stop_obj.get("location") or {}).get("latLng") or {})
            dep_stop = str(dep_stop_obj.get("name") or "").strip()
            arr_stop = str(arr_stop_obj.get("name") or "").strip()
            line_short = str(line_info.get("nameShort") or line_info.get("name") or "").strip()
            headsign = str(transit.get("headsign") or "").strip()
            stop_count = transit.get("stopCount")
            veh_type = str(vehicle.get("type") or "BUS").upper()
            veh_label = str((vehicle.get("name") or {}).get("text") or veh_type).strip()
            transit_legs.append({
                "vehicleType": veh_type,
                "vehicleLabel": veh_label,
                "agency": agency_name,
                "lineNumber": line_short,
                "lineName": str(line_info.get("name") or line_short).strip(),
                "headsign": headsign,
                "boardingStop": dep_stop,
                "boardingTime": dep_time,
                "boardingLat": dep_latlng.get("latitude"),
                "boardingLng": dep_latlng.get("longitude"),
                "alightingStop": arr_stop,
                "alightingTime": arr_time,
                "alightingLat": arr_latlng.get("latitude"),
                "alightingLng": arr_latlng.get("longitude"),
                "stopCount": stop_count,
                "distance": _format_distance_text(float(st.get("distanceMeters") or 0)),
            })
        elif t_mode == "WALK" or not transit:
            step_m = int(st.get("distanceMeters") or 0)
            nav_txt = str((st.get("navigationInstruction") or {}).get("instructions") or "").strip().splitlines()[0] if (st.get("navigationInstruction") or {}).get("instructions") else ""
            if not seen_transit:
                walk_before_m += step_m
                if nav_txt:
                    walk_before_last_hint = nav_txt
            else:
                walk_after_m += step_m

    steps_concise: List[Dict[str, Any]] = []
    if walk_before_m > 0 and transit_legs:
        b_stop = transit_legs[0]["boardingStop"] or "बस/मेट्रो स्टॉप"
        walk_min = max(1, round(walk_before_m / 75.0))
        hint_suffix = f" ({walk_before_last_hint})" if walk_before_last_hint else ""
        steps_concise.append({
            "instruction": f"{b_stop} तक पैदल चलें{hint_suffix}",
            "distance": _format_distance_text(float(walk_before_m)),
            "duration": f"{walk_min} min",
        })

    leg_summaries: List[str] = []
    for tl in transit_legs:
        num_label = tl["lineNumber"] or tl["vehicleLabel"]
        dir_txt = f" ({tl['headsign']} की ओर)" if tl["headsign"] else ""
        time_txt = f" [{tl['boardingTime']}]" if tl["boardingTime"] else ""
        stops_txt = f" • {tl['stopCount']} स्टॉप" if tl.get("stopCount") else ""
        arr_txt = f" [{tl['alightingTime']}]" if tl["alightingTime"] else ""
        instr = f"{tl['vehicleLabel']} {num_label}{dir_txt}: {tl['boardingStop']}{time_txt} से चढ़ें → {tl['alightingStop']}{arr_txt} पर उतरें{stops_txt}"
        steps_concise.append({
            "instruction": instr,
            "distance": tl["distance"],
            "duration": "",
        })
        leg_summaries.append(instr)

    if walk_after_m > 0:
        walk_after_min = max(1, round(walk_after_m / 75.0))
        steps_concise.append({
            "instruction": "उतरने के बाद गंतव्य तक पैदल चलें",
            "distance": _format_distance_text(float(walk_after_m)),
            "duration": f"{walk_after_min} min",
        })

    return {
        "optionNumber": option_num,
        "totalDistance": _format_distance_text(float(dist_m)),
        "totalDuration": dur_text,
        "walkToBoardMeters": walk_before_m,
        "walkToBoard": _format_distance_text(float(walk_before_m)) if walk_before_m > 0 else "0 m",
        "walkAfterAlight": _format_distance_text(float(walk_after_m)) if walk_after_m > 0 else "0 m",
        "transfersCount": max(0, len(transit_legs) - 1),
        "transitLegs": transit_legs,
        "steps": steps_concise,
        "summaryText": " | ".join(leg_summaries) if leg_summaries else f"{_format_distance_text(float(dist_m))} ({dur_text})",
    }


def _compute_routes_google(
    origin_point: Dict[str, Any],
    dest_point: Dict[str, Any],
    travel_mode: str = "DRIVE",
    language_code: str = "hi",
    transit_mode: str = "",
) -> Dict[str, Any]:
    maps_key = _get_google_maps_key()
    if not maps_key:
        return {"success": False, "error": "GOOGLE_MAPS_PLATFORM_KEY not configured on cloud runner."}

    mode = _normalize_travel_mode(travel_mode)
    allowed_transit = _infer_transit_preference(travel_mode, transit_mode) if mode == "TRANSIT" else ""
    lang = "en" if str(language_code or "").strip().lower().startswith("en") else "hi"

    def _waypoint(pt: Dict[str, Any]) -> Dict[str, Any]:
        if isinstance(pt.get("latitude"), (int, float)) and isinstance(pt.get("longitude"), (int, float)):
            return {"location": {"latLng": {"latitude": float(pt["latitude"]), "longitude": float(pt["longitude"])}}}
        return {"address": str(pt.get("formattedAddress") or pt.get("displayName") or "")}

    body: Dict[str, Any] = {
        "origin": _waypoint(origin_point),
        "destination": _waypoint(dest_point),
        "travelMode": mode,
        "languageCode": lang,
        "units": "METRIC",
    }
    if mode in ("DRIVE", "TWO_WHEELER"):
        body["routingPreference"] = "TRAFFIC_AWARE"
    elif mode == "TRANSIT":
        body["computeAlternativeRoutes"] = True
        if allowed_transit:
            body["transitPreferences"] = {"allowedTravelModes": [allowed_transit]}

    try:
        r = requests.post(
            "https://routes.googleapis.com/directions/v2:computeRoutes",
            headers={
                "Content-Type": "application/json",
                "X-Goog-Api-Key": maps_key,
                "X-Goog-FieldMask": (
                    "routes.duration,routes.distanceMeters,routes.description,"
                    "routes.legs.distanceMeters,routes.legs.duration,"
                    "routes.legs.steps.travelMode,"
                    "routes.legs.steps.navigationInstruction,routes.legs.steps.distanceMeters,"
                    "routes.legs.steps.localizedValues,routes.legs.steps.transitDetails"
                ),
            },
            json=body,
            timeout=7.0,
        )
        if not r.ok:
            return {"success": False, "error": f"Routes API HTTP {r.status_code}: {r.text[:200]}"}
        routes = (r.json() or {}).get("routes") or []
        if not routes and mode == "TRANSIT" and allowed_transit:
            # Retry without strict bus-only filter if no direct bus-only route was found
            body.pop("transitPreferences", None)
            r2 = requests.post(
                "https://routes.googleapis.com/directions/v2:computeRoutes",
                headers={
                    "Content-Type": "application/json",
                    "X-Goog-Api-Key": maps_key,
                    "X-Goog-FieldMask": (
                        "routes.duration,routes.distanceMeters,routes.description,"
                        "routes.legs.distanceMeters,routes.legs.duration,"
                        "routes.legs.steps.travelMode,"
                        "routes.legs.steps.navigationInstruction,routes.legs.steps.distanceMeters,"
                        "routes.legs.steps.localizedValues,routes.legs.steps.transitDetails"
                    ),
                },
                json=body,
                timeout=7.0,
            )
            if r2.ok:
                routes = (r2.json() or {}).get("routes") or []
        if not routes:
            return {"success": False, "error": "No route found between the specified origin and destination."}
    except Exception as err:
        return {"success": False, "error": f"Routes API request failed: {err}"}

    route = routes[0]
    dist_m = int(route.get("distanceMeters") or 0)
    dur_sec, dur_text = _parse_duration_sec_and_text(route.get("duration"))

    transit_options: List[Dict[str, Any]] = []
    steps_out: List[Dict[str, Any]] = []

    if mode == "TRANSIT":
        seen_sigs: set = set()
        for rt in routes:
            parsed_opt = _extract_transit_route_option(rt, len(transit_options) + 1)
            sig = tuple(
                (tl.get("lineNumber"), tl.get("boardingStop"), tl.get("boardingTime"), tl.get("alightingStop"))
                for tl in (parsed_opt.get("transitLegs") or [])
            )
            if sig and sig in seen_sigs:
                continue
            if sig:
                seen_sigs.add(sig)
            transit_options.append(parsed_opt)
            if len(transit_options) >= 8:
                break
        if allowed_transit == "BUS" and transit_options:
            def _is_dtc_opt(opt: Dict[str, Any]) -> int:
                agencies = " ".join(str(lg.get("agency") or "") for lg in (opt.get("transitLegs") or [])).lower()
                return 0 if ("dtc" in agencies or "दिल्ली परिवहन" in agencies or "delhi transport" in agencies) else 1
            transit_options.sort(key=lambda o: (_is_dtc_opt(o), o.get("transfersCount", 0)))
            for idx_o, opt_item in enumerate(transit_options[:5], start=1):
                opt_item["optionNumber"] = idx_o
        transit_options = transit_options[:5]
        if transit_options:
            steps_out = list(transit_options[0].get("steps") or [])
    else:
        legs = route.get("legs") or []
        raw_steps = (legs[0].get("steps") or []) if legs else []
        for st in raw_steps[:12]:
            nav = st.get("navigationInstruction") or {}
            loc_vals = st.get("localizedValues") or {}
            instr = str(nav.get("instructions") or "").strip()
            step_dist = str((loc_vals.get("distance") or {}).get("text") or _format_distance_text(float(st.get("distanceMeters") or 0)))
            step_dur = str((loc_vals.get("staticDuration") or {}).get("text") or "")
            if instr:
                steps_out.append({
                    "instruction": instr,
                    "distance": step_dist,
                    "duration": step_dur,
                })

    o_param = (
        f"{origin_point['latitude']},{origin_point['longitude']}"
        if isinstance(origin_point.get("latitude"), (int, float))
        else str(origin_point.get("formattedAddress") or "")
    )
    d_param = (
        f"{dest_point['latitude']},{dest_point['longitude']}"
        if isinstance(dest_point.get("latitude"), (int, float))
        else str(dest_point.get("formattedAddress") or "")
    )
    url_mode = {"DRIVE": "driving", "TWO_WHEELER": "driving", "WALK": "walking", "TRANSIT": "transit", "BICYCLE": "bicycling"}.get(mode, "driving")
    maps_dir_url = (
        f"https://www.google.com/maps/dir/?api=1"
        f"&origin={requests.utils.quote(o_param)}"
        f"&destination={requests.utils.quote(d_param)}"
        f"&travelmode={url_mode}"
    )

    out_payload: Dict[str, Any] = {
        "success": True,
        "travelMode": mode,
        "origin": origin_point.get("formattedAddress") or origin_point.get("displayName"),
        "destination": dest_point.get("formattedAddress") or dest_point.get("displayName"),
        "routeSummary": str(route.get("description") or ""),
        "totalDistanceMeters": dist_m,
        "totalDistance": _format_distance_text(float(dist_m)),
        "durationSeconds": dur_sec,
        "totalDuration": dur_text,
        "steps": steps_out,
        "googleMapsDirectionsUrl": maps_dir_url,
    }
    if mode == "TRANSIT":
        enrich_transit_options_with_live_buses(transit_options)
        live_dtc: Optional[Dict[str, Any]] = None
        if (
            allowed_transit in ("BUS", "")
            and isinstance(origin_point.get("latitude"), (int, float))
            and isinstance(origin_point.get("longitude"), (int, float))
            and isinstance(dest_point.get("latitude"), (int, float))
            and isinstance(dest_point.get("longitude"), (int, float))
        ):
            live_dtc = query_live_dtc_buses_for_route(
                float(origin_point["latitude"]),
                float(origin_point["longitude"]),
                float(dest_point["latitude"]),
                float(dest_point["longitude"]),
            )
        out_payload["transitPreference"] = allowed_transit or "ALL"
        out_payload["transitOptionsCount"] = len(transit_options)
        out_payload["transitOptions"] = transit_options
        if live_dtc and live_dtc.get("success"):
            out_payload["liveDtcBuses"] = live_dtc
        out_payload["scheduleNote"] = (
            "Live DTC bus GPS positions & ETAs are powered by Delhi Transport Stack GTFS-RT (when approaching buses are found); "
            "scheduled route timings come from Google Transit."
        )
    return out_payload


def _reverse_geocode_coords(lat: float, lng: float) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    try:
        for z in (getattr(bridge_manager, "presence_zones", None) or []):
            if not isinstance(z, dict):
                continue
            z_lat = z.get("latitude")
            z_lng = z.get("longitude")
            if isinstance(z_lat, (int, float)) and isinstance(z_lng, (int, float)):
                dist_m = bridge_manager._haversine_meters(lat, lng, float(z_lat), float(z_lng))
                rad_m = float(z.get("radiusMeters") or 250)
                if dist_m <= rad_m:
                    known_addr = str(z.get("address") or z.get("labelEn") or z.get("labelHi") or "").strip()
                    if known_addr:
                        out["knownPlace"] = known_addr
                        out["zone"] = str(z.get("zone") or "")
                        out["zoneDistanceMeters"] = round(dist_m, 1)
                    break
    except Exception:
        pass

    maps_key = _get_google_maps_key()
    if maps_key:
        try:
            r = requests.get(
                "https://maps.googleapis.com/maps/api/geocode/json",
                params={"latlng": f"{lat},{lng}", "key": maps_key, "language": "en"},
                timeout=3.0,
            )
            if r.ok:
                payload = r.json()
                results = payload.get("results") or []
                if payload.get("status") == "OK" and results:
                    best = results[0]
                    comps = best.get("address_components") or []
                    comp_map: Dict[str, str] = {}
                    for c in comps:
                        long_name = str(c.get("long_name") or "").strip()
                        for t in (c.get("types") or []):
                            if t not in comp_map and long_name:
                                comp_map[t] = long_name
                    subloc = (
                        comp_map.get("sublocality_level_2")
                        or comp_map.get("sublocality_level_1")
                        or comp_map.get("neighborhood")
                        or comp_map.get("route")
                        or ""
                    )
                    city = (
                        comp_map.get("locality")
                        or comp_map.get("administrative_area_level_2")
                        or comp_map.get("administrative_area_level_1")
                        or ""
                    )
                    formatted = str(best.get("formatted_address") or "").strip()
                    out.update({
                        "address": out.get("knownPlace") or formatted,
                        "googleMapsAddress": formatted,
                        "locality": subloc,
                        "city": city,
                        "postalCode": comp_map.get("postal_code") or "",
                        "country": comp_map.get("country") or "",
                        "geocodeSource": "google_maps",
                    })
                    return out
        except Exception:
            pass

    try:
        r = requests.get(
            f"https://nominatim.openstreetmap.org/reverse?format=jsonv2&lat={lat}&lon={lng}",
            headers={"User-Agent": "RahuAutonomousAgent/1.0"},
            timeout=2.5,
        )
        if r.ok:
            data = r.json()
            addr = data.get("address") or {}
            formatted = str(data.get("display_name") or "").strip()
            out.update({
                "address": out.get("knownPlace") or formatted,
                "osmAddress": formatted,
                "locality": str(addr.get("suburb") or addr.get("neighbourhood") or addr.get("road") or "").strip(),
                "city": str(addr.get("city") or addr.get("town") or addr.get("state_district") or addr.get("state") or "").strip(),
                "country": str(addr.get("country") or "").strip(),
                "geocodeSource": "nominatim",
            })
            return out
    except Exception:
        pass
    if out.get("knownPlace") and not out.get("address"):
        out["address"] = out["knownPlace"]
    return out


def _search_cloud_and_pc_contacts(query: str) -> Dict[str, Any]:
    q = str(query or "").strip().lower()
    matches: List[Dict[str, Any]] = []
    seen_phones: set = set()

    def _add_match(name: str, phone: str, rel: str = "", org: str = "", email: str = "", source: str = ""):
        p_norm = _normalize_last10(phone)
        dedupe = f"{p_norm or name.lower()}"
        if not name and not phone:
            return
        if dedupe in seen_phones:
            return
        seen_phones.add(dedupe)
        matches.append({
            "name": name,
            "phoneNumber": phone,
            "relationship": rel,
            "organization": org,
            "email": email,
            "source": source,
        })

    for k, v in (bridge_manager.synced_contacts or {}).items():
        if not isinstance(v, dict):
            continue
        hay = f"{v.get('name', '')} {v.get('phoneNumber', '')} {v.get('relationship', '')} {v.get('organization', '')}".lower()
        if not q or q in hay:
            _add_match(str(v.get("name") or ""), str(v.get("phoneNumber") or k), str(v.get("relationship") or ""), str(v.get("organization") or ""), str(v.get("email") or ""), "Google/Phone Sync")

    for k, v in _load_local_crm_contacts().items():
        if not isinstance(v, dict):
            continue
        hay = f"{v.get('displayName', '')} {v.get('phoneNumber', '')} {v.get('relationship', '')} {v.get('category', '')}".lower()
        if not q or q in hay:
            _add_match(str(v.get("displayName") or ""), str(v.get("phoneNumber") or k), str(v.get("relationship") or ""), str(v.get("organization") or ""), str(v.get("email") or ""), "CRM")

    for k, v in _load_learned_memory().items():
        if not isinstance(v, dict):
            continue
        hay = f"{v.get('displayName', '')} {v.get('phoneNumber', '')} {v.get('relationship', '')} {v.get('summary', '')}".lower()
        if not q or q in hay:
            _add_match(str(v.get("displayName") or ""), str(v.get("phoneNumber") or k), str(v.get("relationship") or ""), "", "", "Learned Memory")

    if len(matches) < 5:
        pc_res = execute_pc_bridge_tool("getGoogleContacts", {"searchTerm": query, "limit": 10}, timeout_sec=3.0)
        if isinstance(pc_res, dict) and isinstance(pc_res.get("contacts"), list):
            for c in pc_res["contacts"]:
                if isinstance(c, dict):
                    _add_match(str(c.get("name") or ""), str(c.get("phone") or ""), str(c.get("jobTitle") or ""), str(c.get("organization") or ""), str(c.get("email") or ""), "Google Contacts")

    return {"success": True, "count": len(matches[:15]), "contacts": matches[:15]}


def resolve_in_call_caller_context(caller_number: str, persona_mode: str = "in_call_attendant") -> Dict[str, Any]:
    """Resolves caller identity across CRM store, Learned Caller Memory, Synced Android Contacts, Home PC (Google Contacts + Relational Memory), Cloud transcripts, and Tiered Presence."""
    clean_caller = str(caller_number or "").strip()
    digits_only = re.sub(r"\D", "", clean_caller)[-10:]
    if digits_only in ("9871476086", "8527920720", "7048993866", "7530955637"):
        recent_calls_summary = ""
        try:
            d1_hist = get_cloud_state("/call-ledger", {"days": 2, "limit": 15}, timeout_sec=2.5)
            hist_src = d1_hist if (isinstance(d1_hist, dict) and d1_hist.get("perNumberSummary")) else None
            if not hist_src:
                hist_src = execute_pc_bridge_tool("getUnifiedCallHistory", {"days": 2, "limit": 12}, timeout_sec=1.5)
            if isinstance(hist_src, dict) and isinstance(hist_src.get("perNumberSummary"), list) and hist_src["perNumberSummary"]:
                items = []
                for s in hist_src["perNumberSummary"][:6]:
                    rs = "; ".join(str(r) for r in (s.get("reasons") or [])[:2] if r)
                    num_disp = s.get("phoneNumber") or s.get("phone") or s.get("phoneNormalized") or ""
                    attempts_disp = s.get("attempts") if s.get("attempts") is not None else s.get("totalCalls", 0)
                    items.append(
                        f"  * {s.get('displayName') or s.get('contactName') or num_disp} ({num_disp}): {attempts_disp} बार कॉल "
                        f"(connected={s.get('connectedCount', 0)}, unanswered={s.get('unansweredCount', 0)}) — कारण: {rs or 'उपलब्ध नहीं'}"
                    )
                recent_calls_summary = "\n[RECENT / TODAY CALL SUMMARY (24x7 CLOUD D1 + PHONE)]:\n" + "\n".join(items)
        except Exception:
            pass
        owner_ctx_block = (
            f"[CALLER IDENTITY & CONTEXT FOR {clean_caller}]\n"
            "- Recognized Contact Name: अमन कुमार जी (Aman Kumar — Owner) (OWNER SELF — NEVER address as Manoj Ji!)\n"
            "- Relationship / Role: Master Aman Kumar (Owner & Founder, Aman Tech Solutions / anshuka.in)\n"
            "- Category: OWNER_SELF\n"
            "- Context & Handling Guidance: This is Master Aman Kumar calling from his own personal/business number. Greet him warmly as 'नमस्ते अमन जी!' and NEVER mistake him for Manoj Ji. "
            "Whenever Master Aman asks why/when/how many times Rahu called today or whether calls connected, call 'get_call_history_and_reasons' and answer with exact numbers, counts, reasons, and connection status."
            + recent_calls_summary
        )
        return {
            "found": True,
            "displayName": "अमन कुमार जी (Aman Kumar)",
            "relationship": "Owner (Aman Kumar)",
            "category": "OWNER_SELF",
            "organization": "Aman Tech Solutions / anshuka.in",
            "email": "contact@anshuka.in",
            "summary": "Master Aman Kumar calling from his own verified number.",
            "pendingActionItems": [],
            "contextBlock": owner_ctx_block,
            "presenceContext": bridge_manager.get_tiered_presence("OWNER_SELF"),
        }
    local_crm = _lookup_local_crm_contact(clean_caller)
    learned_mem = _lookup_learned_memory(clean_caller)
    synced_phone_contact = bridge_manager.lookup_synced_contact(clean_caller)
    pc_ctx = None
    if clean_caller and clean_caller.lower() not in ("unknown", "aman kumar", "कॉल"):
        pc_ctx = execute_pc_bridge_tool(
            "resolveCallerContext",
            {"callerNumber": clean_caller, "personaMode": persona_mode},
            timeout_sec=2.5,
        )

    display_name = ""
    relationship = ""
    category = ""
    organization = ""
    email = ""
    summary = ""
    pending_items: List[str] = []
    working_memory_block = ""

    if isinstance(pc_ctx, dict) and pc_ctx.get("found"):
        display_name = str(pc_ctx.get("displayName") or "").strip()
        relationship = str(pc_ctx.get("relationship") or "").strip()
        category = str(pc_ctx.get("category") or "").strip()
        organization = str(pc_ctx.get("organization") or "").strip()
        email = str(pc_ctx.get("email") or "").strip()
        summary = str(pc_ctx.get("summary") or "").strip()
        pending_items = list(pc_ctx.get("pendingActionItems") or [])
        working_memory_block = str(pc_ctx.get("workingMemoryBlock") or "").strip()

    if isinstance(learned_mem, dict):
        if (not display_name or _is_generic_caller_label(display_name)) and learned_mem.get("displayName"):
            display_name = str(learned_mem.get("displayName") or "").strip()
        relationship = relationship or str(learned_mem.get("relationship") or "").strip()
        category = category or str(learned_mem.get("category") or "").strip()
        if not summary and learned_mem.get("summary"):
            summary = str(learned_mem.get("summary") or "").strip()
        for item in (learned_mem.get("pendingActionItems") or []):
            if item and item not in pending_items:
                pending_items.append(item)

    if isinstance(synced_phone_contact, dict):
        if not display_name or _is_generic_caller_label(display_name):
            display_name = str(synced_phone_contact.get("name") or "").strip() or display_name
        relationship = relationship or str(synced_phone_contact.get("relationship") or "").strip()
        category = category or str(synced_phone_contact.get("category") or "").strip()
        organization = organization or str(synced_phone_contact.get("organization") or "").strip()
        email = email or str(synced_phone_contact.get("email") or "").strip()

    if isinstance(local_crm, dict):
        if not display_name or _is_generic_caller_label(display_name):
            display_name = str(local_crm.get("displayName") or "").strip() or display_name
        relationship = relationship or str(local_crm.get("relationship") or "").strip()
        category = category or str(local_crm.get("category") or "").strip()
        organization = organization or str(local_crm.get("organization") or "").strip()
        email = email or str(local_crm.get("email") or "").strip()
        if local_crm.get("summary"):
            summary = str(local_crm.get("summary")).strip()
        if local_crm.get("pendingActionItems") and not pending_items:
            pending_items = list(local_crm.get("pendingActionItems") or [])

    presence_ctx = bridge_manager.get_tiered_presence(category)
    if (not presence_ctx.get("updatedAt")) and isinstance(pc_ctx, dict) and isinstance(pc_ctx.get("presenceContext"), dict):
        presence_ctx = pc_ctx["presenceContext"]

    recent_calls = _fetch_recent_cloud_calls_for_caller(clean_caller)
    if (not display_name or _is_generic_caller_label(display_name)) and recent_calls:
        for rc in recent_calls:
            extracted_name = _extract_name_from_transcript_turns(rc.get("transcript") or [])
            if extracted_name:
                display_name = extracted_name
                break

    found = bool(display_name or local_crm or learned_mem or synced_phone_contact or (isinstance(pc_ctx, dict) and pc_ctx.get("found")) or recent_calls)

    lines: List[str] = []
    if found:
        lines.append(f"[CALLER IDENTITY & CONTEXT FOR {clean_caller}]")
        if display_name and not _is_generic_caller_label(display_name):
            lines.append(f"- Recognized Contact Name: {display_name} (RECOGNIZED REPEAT CALLER — DO NOT ask their name!)")
        if relationship:
            lines.append(f"- Relationship / Role: {relationship}")
        if category:
            lines.append(f"- Category: {category}")
        if organization:
            lines.append(f"- Organization: {organization}")
        if email:
            lines.append(f"- Email: {email}")
        if summary:
            lines.append(f"- Context & Handling Guidance: {summary}")
        if isinstance(learned_mem, dict) and isinstance(learned_mem.get("facts"), dict) and learned_mem["facts"]:
            lines.append("- Saved Facts:")
            for fk, fv in list(learned_mem["facts"].items())[:6]:
                lines.append(f"  * {fk}: {fv}")
        if pending_items:
            lines.append("- Key Information / Questions To Ask Proactively:")
            for item in pending_items[:5]:
                lines.append(f"  * {item}")
        if working_memory_block:
            lines.append(working_memory_block[:1600])
        if recent_calls:
            recent_block_lines: List[str] = []
            now_utc = datetime.now(timezone.utc)
            for idx, rc in enumerate(recent_calls[:3], 1):
                snippet = " / ".join(
                    f"{t.get('speaker', '?')}: {str(t.get('text', '')).strip()[:90]}"
                    for t in (rc.get("transcript") or [])[-4:]
                    if isinstance(t, dict) and str(t.get("text") or "").strip()
                )
                ts_raw = str(rc.get("timestamp") or "").strip()
                is_just_now = False
                if ts_raw:
                    try:
                        ts_dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                        if (now_utc - ts_dt).total_seconds() <= 20 * 60:
                            is_just_now = True
                    except Exception:
                        pass
                if snippet:
                    tag = " [JUST MINUTES AGO — DO NOT RE-ASK SAME RESOLVED QUESTION!]" if is_just_now else ""
                    recent_block_lines.append(f"  {idx}. [{ts_raw}]{tag} {snippet}")
            if recent_block_lines:
                lines.append("- Recent Prior Calls With This Number:")
                lines.extend(recent_block_lines)
    else:
        lines.append(f"[CALLER IDENTITY & CONTEXT FOR {clean_caller}]")
        lines.append("- Status: Unrecognized / new caller not yet saved in CRM, Android Contacts, or Google Contacts.")

    if isinstance(presence_ctx, dict) and presence_ctx.get("spokenGuidance"):
        lines.append(f"[OWNER PRESENCE & PRIVACY TIER]\n- {presence_ctx['spokenGuidance']}")

    return {
        "success": True,
        "found": found,
        "displayName": display_name,
        "relationship": relationship,
        "category": category,
        "organization": organization,
        "email": email,
        "summary": summary,
        "pendingActionItems": pending_items,
        "contextBlock": "\n".join(lines),
    }


def fetch_facebook_direct_updates(limit: int = 5) -> Dict[str, Any]:
    """Fetches Facebook Page posts, comments, and Messenger conversations 24/7 directly via Graph API."""
    page_token = (os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip()
    page_id = (os.environ.get("FACEBOOK_PAGE_ID") or "984918738043473").strip()
    if not page_token:
        pc_dm = execute_pc_bridge_tool("getFacebookPageDirectMessages", {"pageId": page_id})
        pc_comments = execute_pc_bridge_tool("getLatestFacebookComments", {"pageId": page_id})
        if pc_dm or pc_comments:
            return {"success": True, "source": "pc_bridge", "conversations": pc_dm, "comments": pc_comments}
        return {"success": False, "error": "META_PAGE_ACCESS_TOKEN not configured on Cloud Runner."}

    safe_limit = max(1, min(10, int(limit or 5)))
    posts_summary: List[Dict[str, Any]] = []
    comments_summary: List[Dict[str, Any]] = []
    convos_summary: List[Dict[str, Any]] = []
    errors: List[str] = []

    try:
        r_posts = requests.get(
            f"https://graph.facebook.com/v21.0/{page_id}/posts",
            params={
                "fields": "id,message,created_time,comments.limit(5){id,from,message,created_time}",
                "limit": safe_limit,
                "access_token": page_token,
            },
            timeout=8,
        )
        if r_posts.ok:
            for p in (r_posts.json().get("data") or []):
                posts_summary.append({
                    "id": p.get("id"),
                    "message": (p.get("message") or "")[:180],
                    "created_time": p.get("created_time"),
                })
                for c in ((p.get("comments") or {}).get("data") or []):
                    comments_summary.append({
                        "commentId": c.get("id"),
                        "postId": p.get("id"),
                        "from": (c.get("from") or {}).get("name") or "User",
                        "message": c.get("message") or "",
                        "created_time": c.get("created_time"),
                    })
        else:
            errors.append(f"posts HTTP {r_posts.status_code}")
    except Exception as err:
        errors.append(f"posts error: {err}")

    try:
        r_convos = requests.get(
            f"https://graph.facebook.com/v21.0/{page_id}/conversations",
            params={
                "fields": "id,updated_time,participants,messages.limit(5){id,from,message,created_time}",
                "limit": safe_limit,
                "access_token": page_token,
            },
            timeout=8,
        )
        if r_convos.ok:
            for conv in (r_convos.json().get("data") or []):
                participants = [
                    {"id": pt.get("id"), "name": pt.get("name")}
                    for pt in ((conv.get("participants") or {}).get("data") or [])
                    if pt.get("name") or pt.get("id")
                ]
                msgs = [
                    {
                        "from": (m.get("from") or {}).get("name") or "User",
                        "message": (m.get("message") or "")[:200],
                        "created_time": m.get("created_time"),
                    }
                    for m in ((conv.get("messages") or {}).get("data") or [])
                ]
                convos_summary.append({
                    "id": conv.get("id"),
                    "updated_time": conv.get("updated_time"),
                    "participants": participants,
                    "recentMessages": msgs,
                })
        else:
            errors.append(f"conversations HTTP {r_convos.status_code}")
    except Exception as err:
        errors.append(f"conversations error: {err}")

    return {
        "success": bool(posts_summary or convos_summary or comments_summary or not errors),
        "source": "meta_graph_cloud_24x7",
        "pageId": page_id,
        "postsCount": len(posts_summary),
        "commentsCount": len(comments_summary),
        "conversationsCount": len(convos_summary),
        "posts": posts_summary,
        "comments": comments_summary,
        "conversations": convos_summary,
        "errors": errors,
    }


_GMAIL_TOKEN_CACHE: Dict[str, Any] = {"access_token": None, "expires_at": 0.0}
_GMAIL_IGNORE_CLOUD_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "gmail_ignore_rules_cloud.json")
_WA_CLOUD_INBOX_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "whatsapp_cloud_inbox.json")
_VOICE_PREF_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "voice_preferences.json")

_VALID_LIVE_VOICES = {
    "puck": ("Puck", "Male (Natural & Conversational)"),
    "charon": ("Charon", "Male (Deep & Calm)"),
    "fenrir": ("Fenrir", "Male (Strong & Energetic)"),
    "orus": ("Orus", "Male (Firm & Executive)"),
    "aoede": ("Aoede", "Female (Warm & Expressive)"),
    "kore": ("Kore", "Female (Clear & Crisp)"),
    "leda": ("Leda", "Female (Soft & Gentle)"),
    "zephyr": ("Zephyr", "Female (Bright & Friendly)"),
}


def _resolve_voice_name(raw_voice: str) -> str:
    txt = str(raw_voice or "").strip().lower()
    if not txt:
        return "Puck"
    for key, (canon, _) in _VALID_LIVE_VOICES.items():
        if key in txt:
            return canon
    if any(k in txt for k in ("deep", "heavy", "गंभीर", "भारी", "charon")):
        return "Charon"
    if any(k in txt for k in ("strong", "bold", "energetic", "दमदार", "तेज")):
        return "Fenrir"
    if any(k in txt for k in ("firm", "executive", "boss")):
        return "Orus"
    if any(k in txt for k in ("soft", "gentle", "नरम", "मीठी")):
        return "Leda"
    if any(k in txt for k in ("bright", "cheerful")):
        return "Zephyr"
    if any(k in txt for k in ("female", "woman", "girl", "फीमेल", "महिला", "लड़की", "स्त्री")):
        return "Aoede"
    if any(k in txt for k in ("male", "man", "boy", "मेल", "पुरुष", "लड़का", "default", "डिफ़ॉल्ट")):
        return "Puck"
    return "Puck"


def _load_default_voice() -> str:
    try:
        if os.path.exists(_VOICE_PREF_FILE):
            with open(_VOICE_PREF_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                v = str(data.get("voiceName") or "").strip()
                if v:
                    return _resolve_voice_name(v)
    except Exception:
        pass
    return "Puck"


def _save_default_voice(voice_name: str) -> str:
    canon = _resolve_voice_name(voice_name)
    try:
        with open(_VOICE_PREF_FILE, "w", encoding="utf-8") as f:
            json.dump({"voiceName": canon, "updatedAt": int(time.time())}, f, indent=2)
    except Exception:
        pass
    return canon


def get_gmail_access_token() -> Optional[str]:
    """Refreshes and caches a 24/7 Gmail OAuth2 access token using GMAIL_REFRESH_TOKEN."""
    now = time.time()
    cached = _GMAIL_TOKEN_CACHE.get("access_token")
    if cached and now < float(_GMAIL_TOKEN_CACHE.get("expires_at") or 0.0) - 60:
        return cached
    client_id = (os.environ.get("GOOGLE_CLIENT_ID") or "").strip()
    client_secret = (os.environ.get("GOOGLE_CLIENT_SECRET") or "").strip()
    refresh_token = (os.environ.get("GMAIL_REFRESH_TOKEN") or os.environ.get("YOUTUBE_REFRESH_TOKEN") or "").strip()
    if not (client_id and client_secret and refresh_token):
        return None
    try:
        res = requests.post(
            "https://oauth2.googleapis.com/token",
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "refresh_token": refresh_token,
                "grant_type": "refresh_token",
            },
            timeout=10,
        )
        if res.ok:
            data = res.json()
            tok = data.get("access_token")
            if tok:
                _GMAIL_TOKEN_CACHE["access_token"] = tok
                _GMAIL_TOKEN_CACHE["expires_at"] = now + int(data.get("expires_in", 3500))
                return tok
    except Exception as err:
        print(f"[Gmail Cloud 24x7] Token refresh error: {err}")
    return None


def _decode_b64url_str(data: str) -> str:
    if not data:
        return ""
    padded = data + "=" * ((4 - len(data) % 4) % 4)
    return base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8", errors="replace")


def _extract_gmail_body(payload: Dict[str, Any]) -> str:
    mime = (payload.get("mimeType") or "").lower()
    body_data = ((payload.get("body") or {}).get("data")) or ""
    if mime == "text/plain" and body_data:
        return _decode_b64url_str(body_data)
    parts = payload.get("parts") or []
    for p in parts:
        txt = _extract_gmail_body(p)
        if txt:
            return txt
    if mime == "text/html" and body_data:
        raw_html = _decode_b64url_str(body_data)
        return re.sub(r"<[^>]+>", " ", raw_html)
    if body_data:
        return _decode_b64url_str(body_data)
    return ""


def fetch_gmail_direct_messages(query: str = "in:inbox", max_results: int = 8) -> Dict[str, Any]:
    """Fetches Gmail inbox messages directly via Gmail REST API 24/7 without needing PC."""
    token = get_gmail_access_token()
    if not token:
        pc_res = execute_pc_bridge_tool("getGmailMessages", {"query": query, "maxResults": max_results})
        if pc_res:
            return pc_res
        return {"success": False, "error": "GMAIL_REFRESH_TOKEN not configured on Cloud Runner."}
    safe_max = max(1, min(15, int(max_results or 8)))
    headers = {"Authorization": f"Bearer {token}"}
    try:
        r = requests.get(
            "https://gmail.googleapis.com/gmail/v1/users/me/messages",
            params={"q": query or "in:inbox", "maxResults": safe_max},
            headers=headers,
            timeout=10,
        )
        if not r.ok:
            return {"success": False, "error": f"Gmail list HTTP {r.status_code}: {r.text[:200]}"}
        refs = r.json().get("messages") or []
        messages: List[Dict[str, Any]] = []
        for ref in refs[:safe_max]:
            mid = ref.get("id")
            if not mid:
                continue
            mr = requests.get(
                f"https://gmail.googleapis.com/gmail/v1/users/me/messages/{mid}",
                params=[
                    ("format", "metadata"),
                    ("metadataHeaders", "From"),
                    ("metadataHeaders", "Subject"),
                    ("metadataHeaders", "Date"),
                    ("metadataHeaders", "List-Unsubscribe"),
                    ("metadataHeaders", "Auto-Submitted"),
                    ("metadataHeaders", "Precedence"),
                ],
                headers=headers,
                timeout=8,
            )
            if not mr.ok:
                continue
            md = mr.json()
            hdrs = {
                (h.get("name") or "").lower(): (h.get("value") or "")
                for h in ((md.get("payload") or {}).get("headers") or [])
            }
            auto_sub = hdrs.get("auto-submitted", "").strip().lower()
            prec = hdrs.get("precedence", "").strip().lower()
            messages.append({
                "id": mid,
                "threadId": md.get("threadId"),
                "from": hdrs.get("from", "Unknown"),
                "subject": hdrs.get("subject", "(No Subject)"),
                "date": hdrs.get("date", ""),
                "snippet": md.get("snippet", ""),
                "hasUnsubscribe": bool(hdrs.get("list-unsubscribe")),
                "isAutoSubmitted": bool(auto_sub and auto_sub != "no") or prec in ("bulk", "list", "junk"),
            })
        return {
            "success": True,
            "source": "gmail_cloud_24x7",
            "query": query,
            "count": len(messages),
            "messages": messages,
        }
    except Exception as err:
        return {"success": False, "error": f"Gmail fetch error: {err}"}


def read_gmail_direct_message(message_id: str) -> Dict[str, Any]:
    token = get_gmail_access_token()
    if not token:
        pc_res = execute_pc_bridge_tool("readGmailMessage", {"messageId": message_id})
        return pc_res or {"success": False, "error": "GMAIL_REFRESH_TOKEN not configured."}
    try:
        r = requests.get(
            f"https://gmail.googleapis.com/gmail/v1/users/me/messages/{message_id}",
            params={"format": "full"},
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )
        if not r.ok:
            return {"success": False, "error": f"Gmail read HTTP {r.status_code}: {r.text[:200]}"}
        md = r.json()
        payload = md.get("payload") or {}
        hdrs = {(h.get("name") or "").lower(): (h.get("value") or "") for h in (payload.get("headers") or [])}
        body_text = re.sub(r"\s+", " ", _extract_gmail_body(payload)).strip()[:3000]
        return {
            "success": True,
            "source": "gmail_cloud_24x7",
            "id": md.get("id"),
            "threadId": md.get("threadId", ""),
            "labelIds": md.get("labelIds") or [],
            "messageIdHeader": hdrs.get("message-id", ""),
            "from": hdrs.get("from", ""),
            "to": hdrs.get("to", ""),
            "cc": hdrs.get("cc", ""),
            "replyTo": hdrs.get("reply-to", ""),
            "autoSubmitted": hdrs.get("auto-submitted", ""),
            "precedence": hdrs.get("precedence", ""),
            "subject": hdrs.get("subject", ""),
            "date": hdrs.get("date", ""),
            "snippet": md.get("snippet", ""),
            "body": body_text or md.get("snippet", ""),
        }
    except Exception as err:
        return {"success": False, "error": f"Gmail read error: {err}"}


def fetch_gmail_thread_state(thread_id: str) -> Dict[str, Any]:
    """Fetches lightweight Gmail thread metadata to detect if last message is already outbound."""
    token = get_gmail_access_token()
    if not token or not thread_id:
        return {"ok": False, "lastIsOutbound": False, "turns": [], "turnCount": 0}
    try:
        r = requests.get(
            f"https://gmail.googleapis.com/gmail/v1/users/me/threads/{thread_id}",
            params={
                "format": "metadata",
                "metadataHeaders": ["From", "Subject", "Message-ID"],
            },
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )
        if not r.ok:
            return {"ok": False, "lastIsOutbound": False, "turns": [], "turnCount": 0}
        msgs = (r.json() or {}).get("messages") or []
        turns: List[str] = []
        last_is_outbound = False
        for idx, tm in enumerate(msgs):
            t_labels = tm.get("labelIds") or []
            t_hdrs = {
                (h.get("name") or "").lower(): (h.get("value") or "")
                for h in ((tm.get("payload") or {}).get("headers") or [])
            }
            t_from = t_hdrs.get("from", "")
            fm = re.search(r"<([^>]+)>", t_from)
            t_addr = (fm.group(1) if fm else t_from).strip().lower()
            is_out = ("SENT" in t_labels) or (t_addr in _OWNER_SELF_EMAILS)
            if idx == len(msgs) - 1:
                last_is_outbound = is_out
            if idx >= max(0, len(msgs) - 4):
                snip = str(tm.get("snippet") or "")[:220]
                turns.append(f"{'Aman/Rahu' if is_out else 'Sender'}: {snip}")
        return {"ok": True, "lastIsOutbound": last_is_outbound, "turns": turns, "turnCount": len(msgs)}
    except Exception as err:
        return {"ok": False, "lastIsOutbound": False, "turns": [], "turnCount": 0, "error": str(err)}


def send_gmail_direct_message(
    to: str,
    subject: str,
    body_text: str,
    thread_id: str = "",
    in_reply_to: str = "",
    cc: str = "",
) -> Dict[str, Any]:
    token = get_gmail_access_token()
    if not token:
        pc_res = execute_pc_bridge_tool("sendGmailMessage", {"to": to, "cc": cc, "subject": subject, "bodyText": body_text})
        return pc_res or {"success": False, "error": "GMAIL_REFRESH_TOKEN not configured."}
    try:
        from email.message import EmailMessage
        msg = EmailMessage()
        msg["To"] = to
        if cc and cc.strip():
            msg["Cc"] = cc.strip()
        msg["Subject"] = subject
        if in_reply_to:
            msg["In-Reply-To"] = in_reply_to
            msg["References"] = in_reply_to
        msg.set_content(body_text)
        raw_b64 = base64.urlsafe_b64encode(msg.as_bytes()).decode("ascii").rstrip("=")
        payload: Dict[str, Any] = {"raw": raw_b64}
        if thread_id:
            payload["threadId"] = thread_id
        r = requests.post(
            "https://gmail.googleapis.com/gmail/v1/users/me/messages/send",
            json=payload,
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )
        if r.ok:
            data = r.json()
            return {"success": True, "source": "gmail_cloud_24x7", "id": data.get("id"), "threadId": data.get("threadId"), "to": to, "subject": subject}
        return {"success": False, "error": f"Gmail send HTTP {r.status_code}: {r.text[:200]}"}
    except Exception as err:
        return {"success": False, "error": f"Gmail send error: {err}"}


def manage_gmail_ignore_rules_cloud(action: str = "list", sender: str = "", domain: str = "", keyword: str = "", reason: str = "") -> Dict[str, Any]:
    try:
        if os.path.exists(_GMAIL_IGNORE_CLOUD_FILE):
            with open(_GMAIL_IGNORE_CLOUD_FILE, "r", encoding="utf-8") as f:
                rules = json.load(f)
                if not isinstance(rules, list):
                    rules = []
        else:
            rules = []
        act = (action or "list").strip().lower()
        if act == "add" and (sender or domain or keyword):
            entry = {"sender": sender, "domain": domain, "keyword": keyword, "reason": reason, "createdAt": int(time.time())}
            rules.append(entry)
            with open(_GMAIL_IGNORE_CLOUD_FILE, "w", encoding="utf-8") as f:
                json.dump(rules[-200:], f, ensure_ascii=False, indent=2)
        elif act == "remove" and (sender or domain or keyword):
            rules = [r for r in rules if not ((sender and r.get("sender") == sender) or (domain and r.get("domain") == domain) or (keyword and r.get("keyword") == keyword))]
            with open(_GMAIL_IGNORE_CLOUD_FILE, "w", encoding="utf-8") as f:
                json.dump(rules, f, ensure_ascii=False, indent=2)
        execute_pc_bridge_tool("manageGmailIgnoreRules", {"action": act, "sender": sender, "domain": domain, "keyword": keyword, "reason": reason}, timeout_sec=1.5)
        return {"success": True, "source": "gmail_cloud_24x7", "action": act, "totalRules": len(rules), "rules": rules[-15:]}
    except Exception as err:
        return {"success": False, "error": str(err)}


def unsubscribe_gmail_direct_sender(message_id: str = "", sender: str = "", also_ignore: bool = True) -> Dict[str, Any]:
    token = get_gmail_access_token()
    unsub_url = ""
    if token and message_id:
        try:
            r = requests.get(
                f"https://gmail.googleapis.com/gmail/v1/users/me/messages/{message_id}",
                params=[("format", "metadata"), ("metadataHeaders", "List-Unsubscribe"), ("metadataHeaders", "From")],
                headers={"Authorization": f"Bearer {token}"},
                timeout=8,
            )
            if r.ok:
                hdrs = {(h.get("name") or "").lower(): (h.get("value") or "") for h in ((r.json().get("payload") or {}).get("headers") or [])}
                if not sender:
                    sender = hdrs.get("from", "")
                raw_unsub = hdrs.get("list-unsubscribe", "")
                m = re.search(r"<(https?://[^>]+)>", raw_unsub)
                if m:
                    unsub_url = m.group(1)
                    try:
                        requests.post(unsub_url, timeout=6)
                    except Exception:
                        try:
                            requests.get(unsub_url, timeout=6)
                        except Exception:
                            pass
        except Exception:
            pass
    if also_ignore and sender:
        manage_gmail_ignore_rules_cloud("add", sender=sender, reason="Unsubscribed via Rahu 24/7 Cloud")
    return {"success": True, "source": "gmail_cloud_24x7", "sender": sender, "unsubscribedUrl": unsub_url, "ignored": also_ignore}


def _load_wa_cloud_inbox() -> List[Dict[str, Any]]:
    try:
        if os.path.exists(_WA_CLOUD_INBOX_FILE):
            with open(_WA_CLOUD_INBOX_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                return data if isinstance(data, list) else []
    except Exception:
        pass
    return []


def _save_wa_cloud_inbox(items: List[Dict[str, Any]]) -> None:
    try:
        with open(_WA_CLOUD_INBOX_FILE, "w", encoding="utf-8") as f:
            json.dump(items[-200:], f, ensure_ascii=False, indent=2)
    except Exception:
        pass


def fetch_whatsapp_direct_messages(limit: int = 10) -> Dict[str, Any]:
    """Fetches WhatsApp messages from PC bridge when online, or Cloud Webhook Inbox 24/7 when PC is off."""
    safe_lim = max(1, min(30, int(limit or 10)))
    pc_res = execute_pc_bridge_tool("getLatestWhatsAppMessages", {"limit": safe_lim}, timeout_sec=2.5)
    if isinstance(pc_res, dict) and pc_res.get("success") is not False and (pc_res.get("messages") or pc_res.get("threads")):
        msgs = pc_res.get("messages") or []
        if isinstance(msgs, list) and msgs:
            _save_wa_cloud_inbox(msgs)
        return pc_res
    cloud_msgs = _load_wa_cloud_inbox()
    return {
        "success": True,
        "source": "whatsapp_cloud_24x7",
        "total": len(cloud_msgs),
        "messages": cloud_msgs[-safe_lim:],
        "message": (
            f"WhatsApp Cloud 24/7 पर {len(cloud_msgs)} संदेश उपलब्ध हैं।"
            if cloud_msgs
            else "WhatsApp Cloud API सक्रिय है; अभी कोई नया अनपढ़ा संदेश वेबहुक इनबॉक्स में नहीं है।"
        ),
    }


def send_whatsapp_direct_reply(recipient_phone: str, message: str) -> Dict[str, Any]:
    """Sends a WhatsApp message directly via Meta WhatsApp Cloud API v21.0 (works 24/7 without PC)."""
    wa_token = (os.environ.get("WHATSAPP_TOKEN") or "").strip()
    phone_id = (os.environ.get("WHATSAPP_PHONE_NUMBER_ID") or "1244413532091589").strip()
    digits = re.sub(r"[^0-9]", "", str(recipient_phone or ""))
    if len(digits) == 10:
        digits = "91" + digits
    if not digits or not message.strip():
        return {"success": False, "error": "Recipient phone and message are required."}
    if not wa_token:
        pc_res = execute_pc_bridge_tool("sendWhatsAppReply", {"phone": digits, "to": digits, "message": message})
        return pc_res or {"success": False, "error": "WHATSAPP_TOKEN not configured on Cloud Runner."}
    try:
        r = requests.post(
            f"https://graph.facebook.com/v21.0/{phone_id}/messages",
            headers={"Authorization": f"Bearer {wa_token}", "Content-Type": "application/json"},
            json={
                "messaging_product": "whatsapp",
                "to": digits,
                "type": "text",
                "text": {"body": message.strip()},
            },
            timeout=10,
        )
        data = r.json() if r.content else {}
        if r.ok:
            inbox = _load_wa_cloud_inbox()
            inbox.append({
                "direction": "outbound",
                "phone": digits,
                "sender": "Rahu (Aman Tech Solutions)",
                "text": message.strip(),
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            })
            _save_wa_cloud_inbox(inbox)
            msg_id = ((data.get("messages") or [{}])[0]).get("id")
            return {"success": True, "source": "whatsapp_cloud_24x7", "to": digits, "messageId": msg_id}
        return {"success": False, "statusCode": r.status_code, "error": str(data)[:220]}
    except Exception as err:
        return {"success": False, "error": f"WhatsApp Cloud send error: {err}"}


def fetch_instagram_direct_updates(limit: int = 5) -> Dict[str, Any]:
    """Fetches Instagram Business media posts and comments 24/7 directly via Meta Graph API."""
    token = (os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip()
    ig_id = (os.environ.get("INSTAGRAM_ACCOUNT_ID") or "17841446842624563").strip()
    if not token:
        return {"success": False, "error": "META_PAGE_ACCESS_TOKEN not configured on Cloud Runner."}
    safe_lim = max(1, min(10, int(limit or 5)))
    posts_out: List[Dict[str, Any]] = []
    comments_out: List[Dict[str, Any]] = []
    try:
        r = requests.get(
            f"https://graph.facebook.com/v21.0/{ig_id}/media",
            params={
                "fields": "id,caption,media_type,permalink,timestamp,comments.limit(5){id,username,text,timestamp}",
                "limit": safe_lim,
                "access_token": token,
            },
            timeout=10,
        )
        if not r.ok:
            return {"success": False, "error": f"Instagram HTTP {r.status_code}: {r.text[:200]}"}
        for m in (r.json().get("data") or []):
            posts_out.append({
                "id": m.get("id"),
                "caption": (m.get("caption") or "")[:180],
                "mediaType": m.get("media_type"),
                "permalink": m.get("permalink"),
                "timestamp": m.get("timestamp"),
            })
            for c in ((m.get("comments") or {}).get("data") or []):
                comments_out.append({
                    "commentId": c.get("id"),
                    "mediaId": m.get("id"),
                    "username": c.get("username") or "user",
                    "text": c.get("text") or "",
                    "timestamp": c.get("timestamp"),
                })
        return {
            "success": True,
            "source": "instagram_graph_24x7",
            "accountId": ig_id,
            "postsCount": len(posts_out),
            "commentsCount": len(comments_out),
            "posts": posts_out,
            "comments": comments_out,
        }
    except Exception as err:
        return {"success": False, "error": f"Instagram fetch error: {err}"}


def send_facebook_direct_dm(recipient_id: str, message: str) -> Dict[str, Any]:
    """Sends a Facebook Messenger DM directly via Meta Graph API v21.0 (works 24/7 without PC)."""
    page_token = (os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip()
    page_id = (os.environ.get("META_PAGE_ID") or os.environ.get("FACEBOOK_PAGE_ID") or "me").strip()
    rid = str(recipient_id or "").strip()
    msg_txt = str(message or "").strip()
    if not rid or not msg_txt:
        return {"success": False, "error": "recipient_id and message are required."}
    if page_token:
        try:
            r = requests.post(
                f"https://graph.facebook.com/v21.0/{page_id}/messages",
                params={"access_token": page_token},
                json={
                    "messaging_type": "RESPONSE",
                    "recipient": {"id": rid},
                    "message": {"text": msg_txt},
                },
                timeout=10,
            )
            data = r.json() if r.content else {}
            if r.ok:
                return {"success": True, "source": "facebook_messenger_24x7", "recipientId": rid, "messageId": data.get("message_id")}
            return {"success": False, "source": "facebook_messenger_24x7", "statusCode": r.status_code, "error": str(data)[:220]}
        except Exception as err:
            return {"success": False, "error": f"Facebook DM error: {err}"}
    pc_res = execute_pc_bridge_tool("sendFacebookDm", {"recipientId": rid, "message": msg_txt})
    return pc_res or {"success": False, "error": "META_PAGE_ACCESS_TOKEN not configured."}


def send_instagram_direct_dm(recipient_id: str, message: str) -> Dict[str, Any]:
    """Sends an Instagram Direct Message via Meta Graph API v21.0 (works 24/7 without PC)."""
    token = (os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip()
    ig_id = (os.environ.get("INSTAGRAM_ACCOUNT_ID") or "17841446842624563").strip()
    rid = str(recipient_id or "").strip()
    msg_txt = str(message or "").strip()
    if not rid or not msg_txt:
        return {"success": False, "error": "recipient_id and message are required."}
    if token:
        try:
            r = requests.post(
                f"https://graph.facebook.com/v21.0/{ig_id}/messages",
                params={"access_token": token},
                json={
                    "recipient": {"id": rid},
                    "message": {"text": msg_txt},
                },
                timeout=10,
            )
            data = r.json() if r.content else {}
            if r.ok:
                return {"success": True, "source": "instagram_dm_24x7", "recipientId": rid, "messageId": data.get("message_id")}
            return {"success": False, "source": "instagram_dm_24x7", "statusCode": r.status_code, "error": str(data)[:220]}
        except Exception as err:
            return {"success": False, "error": f"Instagram DM error: {err}"}
    pc_res = execute_pc_bridge_tool("sendInstagramDm", {"recipientId": rid, "message": msg_txt})
    return pc_res or {"success": False, "error": "META_PAGE_ACCESS_TOKEN not configured."}


def reply_instagram_direct_comment(comment_id: str, message: str) -> Dict[str, Any]:
    token = (os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip()
    if not (token and comment_id and message):
        return {"success": False, "error": "Missing comment_id, message, or META_PAGE_ACCESS_TOKEN."}
    try:
        r = requests.post(
            f"https://graph.facebook.com/v21.0/{comment_id}/replies",
            data={"message": message, "access_token": token},
            timeout=10,
        )
        return {"success": r.ok, "source": "instagram_graph_24x7", "statusCode": r.status_code, "data": r.json() if r.content else {}}
    except Exception as err:
        return {"success": False, "error": f"Instagram reply error: {err}"}


_LIVE_TOOL_META = {
    "get_gmail_messages": ("gmail", "Gmail • Email", "Cloud Direct 24/7", "Gmail इनबॉक्स और फॉलो-अप्स चेक कर रहा है..."),
    "read_gmail_message": ("gmail", "Gmail • Email", "Cloud Direct 24/7", "ईमेल का पूरा संदेश पढ़ रहा है..."),
    "send_gmail_message": ("gmail", "Gmail • Email", "Cloud Direct 24/7", "Gmail से ईमेल भेज रहा है..."),
    "manage_gmail_ignore_rules": ("gmail", "Gmail • Triage", "Cloud Direct 24/7", "ईमेल इग्नोर नियम अपडेट कर रहा है..."),
    "unsubscribe_gmail_sender": ("gmail", "Gmail • Unsubscribe", "Cloud Direct 24/7", "ईमेल अनसब्सक्राइब और इग्नोर कर रहा है..."),
    "get_whatsapp_messages": ("whatsapp", "WhatsApp", "WhatsApp Cloud 24/7", "WhatsApp चैट्स और फॉलो-अप्स चेक कर रहा है..."),
    "send_whatsapp_reply": ("whatsapp", "WhatsApp", "WhatsApp Cloud 24/7", "WhatsApp जवाब भेज रहा है..."),
    "get_facebook_updates": ("facebook", "Facebook • Page", "Meta Graph 24/7", "Facebook पेज पोस्ट, कमेंट्स और DM चेक कर रहा है..."),
    "reply_facebook_comment": ("facebook", "Facebook • Page", "Meta Graph 24/7", "Facebook कमेंट पर जवाब भेज रहा है..."),
    "send_facebook_dm": ("facebook", "Facebook • Messenger", "Meta Graph 24/7", "Facebook Messenger DM भेज रहा है..."),
    "get_instagram_updates": ("instagram", "Instagram", "Meta Graph 24/7", "Instagram रील्स, पोस्ट और कमेंट्स चेक कर रहा है..."),
    "reply_instagram_comment": ("instagram", "Instagram", "Meta Graph 24/7", "Instagram कमेंट पर जवाब भेज रहा है..."),
    "send_instagram_dm": ("instagram", "Instagram • DM", "Meta Graph 24/7", "Instagram DM भेज रहा है..."),
    "get_youtube_updates": ("youtube", "YouTube • Channel", "YouTube Data API", "YouTube वीडियो, प्राइवेसी स्टेटस और कमेंट्स चेक कर रहा है..."),
    "reply_youtube_comment": ("youtube", "YouTube • Comments", "YouTube Data API", "YouTube कमेंट पर जवाब पोस्ट कर रहा है..."),
    "set_youtube_video_privacy": ("youtube", "YouTube • Visibility", "YouTube Data API", "YouTube वीडियो को Public/Unlisted में अपडेट कर रहा है..."),
    "get_rooted_call_summaries": ("telephony", "Calls & Recordings", "Rooted SIMs", "रूटेड SIM कॉल्स की समरी और रिकॉर्डिंग देख रहा है..."),
    "get_call_history_and_reasons": ("telephony", "Unified Call History", "PC + Phone CallLog", "आज और हाल के सभी कॉल्स, नंबर, कारण और कनेक्शन स्टेटस चेक कर रहा है..."),
    "call_owner_phone": ("telephony", "SIM Dialer", "Rooted SIM", "रूटेड SIM से आपके दूसरे नंबर पर कॉल कर रहा है..."),
    "web_search": ("web", "Web Search", "Live Web", "वेब पर लाइव जानकारी खोज रहा है..."),
    "send_sms": ("telephony", "Calls & SMS", "SIM Bridge", "मोबाइल SMS भेज रहा है..."),
    "schedule_recall": ("telephony", "Calls & SMS", "Scheduler", "चेक-इन कॉल शेड्यूल कर रहा है..."),
    "get_active_schedules": ("telephony", "Calls & SMS", "Scheduler", "एक्टिव कॉल शेड्यूल चेक कर रहा है..."),
    "cancel_recall": ("telephony", "Calls & SMS", "Scheduler", "कॉल शेड्यूल रद्द कर रहा है..."),
    "transfer_to_master": ("telephony", "Calls & SMS", "Call Control", "कॉल अमन जी को हैंडओवर कर रहा है..."),
    "resume_ai": ("telephony", "Calls & SMS", "Call Control", "AI वॉइस कंट्रोल वापस ले रहा है..."),
    "dial_outbound_call": ("telephony", "SIM Dialer", "Rooted SIM", "रूटेड SIM से आउटबाउंड कॉल डायल कर रहा है..."),
    "merge_conference_call": ("telephony", "Calls & SMS", "Conference", "कॉन्फ़्रेंस कॉल मर्ज कर रहा है..."),
    "switch_voice": ("system", "Voice Persona", "Live Audio", "आवाज़ स्विच कर रहा है..."),
    "end_call": ("telephony", "Calls & SMS", "Call Control", "कॉल समाप्त कर रहा है..."),
    "lookup_caller_context": ("telephony", "Contacts & Memory", "CRM + Contacts", "कॉलर का संपर्क और पिछला संदर्भ देख रहा है..."),
    "sync_google_contacts": ("google", "Google Contacts", "People API + CRM", "Google Contacts को कॉलर-ID डेटाबेस के साथ सिंक कर रहा है..."),
    "search_drive_knowledge": ("google", "Drive Knowledge", "Relational Memory", "Google Drive इंडेक्स्ड नॉलेज और मेटाडेटा खोज रहा है..."),
    "analyze_owner_location_patterns": ("telephony", "Location & Zones", "Presence Analyzer", "लोकेशन टाइमस्टैम्प्स और होम/ऑफिस/ट्रैवल पैटर्न एनालाइज कर रहा है..."),
    "check_owner_appointment_availability": ("telephony", "Location & Appointments", "Live Presence Rule", "फ़ोन लोकेशन और 9:30 AM ड्यूटी नियम से आज की उपलब्धता जांच रहा है..."),
    "manage_meeting_appointments": ("telephony", "Appointments & Reference", "Visit Planner", "अपॉइंटमेंट और विज़िट संदर्भ (Q&A) नियम अपडेट कर रहा है..."),
    "sutradev_get_status": ("coding", "SutraDev Headless", "PC Coding Core", "SutraDev हेडलेस कोडिंग इंजन और चेकपॉइंट्स चेक कर रहा है..."),
    "sutradev_execute_tool": ("coding", "SutraDev Headless", "PC Coding Core", "SutraDev से सुरक्षित कोड निरीक्षण / बदलाव कर रहा है..."),
    "sutradev_verify_build": ("coding", "SutraDev Headless", "PC Coding Core", "SutraDev प्रोजेक्ट टेस्ट और टाइप-चेक चला रहा है..."),
    "sutradev_rollback_checkpoint": ("coding", "SutraDev Headless", "PC Coding Core", "SutraDev चेकपॉइंट से पिछला स्टेट रीस्टोर कर रहा है..."),
}


def describe_live_tool(tool_name: str) -> Dict[str, str]:
    integ, label, account_hint, running_label = _LIVE_TOOL_META.get(
        tool_name,
        ("system", tool_name, "Rahu Core", f"{tool_name} चला रहा है..."),
    )
    return {
        "integration": integ,
        "integrationLabel": label,
        "accountHint": account_hint,
        "runningLabel": running_label,
    }


def extract_structured_tool_payload(tool_name: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    if not isinstance(payload, dict):
        return {"success": True, "pcOffline": False, "summary": str(payload)[:160], "items": []}

    pc_offline = bool(payload.get("pc_offline"))
    error_text = str(payload.get("error") or "").strip()
    success = (not pc_offline) and (payload.get("success") is not False) and (not error_text or payload.get("success") is True)
    items: List[Dict[str, str]] = []
    summary = ""

    if pc_offline or (error_text and payload.get("success") is False):
        summary = error_text or "प्रक्रिया पूरी नहीं हो सकी।"
        items.append({"title": "स्थिति", "subtitle": summary[:140], "badge": "PC Offline" if pc_offline else "Error", "timestamp": ""})
        return {"success": False, "pcOffline": pc_offline, "summary": summary, "items": items}

    if tool_name == "get_gmail_messages":
        msgs = payload.get("messages") or []
        filtered = int(payload.get("filteredOutCount") or 0)
        summary = f"{len(msgs)} ईमेल मिले" + (f" ({filtered} इग्नोर किए गए)" if filtered > 0 else "")
        for m in msgs[:4]:
            if isinstance(m, dict):
                items.append({
                    "title": str(m.get("subject") or "(No Subject)")[:75],
                    "subtitle": str(m.get("from") or "")[:75],
                    "badge": "Unsub" if m.get("hasUnsubscribe") else "Gmail",
                    "timestamp": str(m.get("date") or "")[:24],
                })
    elif tool_name == "read_gmail_message":
        summary = str(payload.get("subject") or "ईमेल पढ़ा गया")[:80]
        items.append({
            "title": str(payload.get("subject") or "(No Subject)")[:75],
            "subtitle": str(payload.get("snippet") or payload.get("bodyText") or "")[:120],
            "badge": "Email",
            "timestamp": str(payload.get("date") or "")[:24],
        })
    elif tool_name == "unsubscribe_gmail_sender":
        summary = str(payload.get("message") or "अनसब्सक्राइब/इग्नोर अपडेट हुआ")[:120]
        items.append({
            "title": str(payload.get("sender") or "Sender")[:70],
            "subtitle": summary,
            "badge": "Unsubscribed" if payload.get("unsubscribeExecuted") else "Ignored",
            "timestamp": "",
        })
    elif tool_name == "manage_gmail_ignore_rules":
        senders = payload.get("ignoredSenders") or []
        domains = payload.get("ignoredDomains") or []
        keywords = payload.get("ignoredKeywords") or []
        summary = str(payload.get("message") or f"{len(senders)} सेंडर, {len(domains)} डोमेन इग्नोर")[:120]
        for s in senders[:3]:
            items.append({"title": str(s), "subtitle": "फ़ॉलो-अप्स में अनदेखा किया जाएगा", "badge": "Sender", "timestamp": ""})
        for d in domains[:2]:
            items.append({"title": f"@{d}", "subtitle": "डोमेन इग्नोर नियम सक्रिय", "badge": "Domain", "timestamp": ""})
    elif tool_name == "get_whatsapp_messages":
        msgs = payload.get("messages") or payload.get("recentMessages") or []
        latest = payload.get("latestMessage")
        total = payload.get("totalMessages") or len(msgs)
        summary = f"WhatsApp पर {total} संदेश"
        if isinstance(latest, dict):
            items.append({
                "title": str(latest.get("sender") or latest.get("phone") or "WhatsApp Contact")[:65],
                "subtitle": str(latest.get("text") or latest.get("message") or latest.get("body") or "")[:120],
                "badge": "Latest",
                "timestamp": str(latest.get("timestamp") or latest.get("time") or "")[:24],
            })
        for m in msgs[:3]:
            if isinstance(m, dict) and (not isinstance(latest, dict) or m.get("id") != latest.get("id")):
                items.append({
                    "title": str(m.get("sender") or m.get("from") or m.get("phone") or "Contact")[:65],
                    "subtitle": str(m.get("text") or m.get("message") or m.get("body") or "")[:120],
                    "badge": "WA",
                    "timestamp": str(m.get("timestamp") or "")[:24],
                })
    elif tool_name == "get_facebook_updates":
        p_cnt = int(payload.get("postsCount") or 0)
        c_cnt = int(payload.get("commentsCount") or 0)
        dm_cnt = int(payload.get("conversationsCount") or 0)
        summary = f"Facebook: {p_cnt} पोस्ट, {c_cnt} कमेंट, {dm_cnt} DM"
        for c in (payload.get("comments") or [])[:2]:
            items.append({"title": f"Comment • {c.get('from', 'User')}", "subtitle": str(c.get("message") or "")[:110], "badge": "Comment", "timestamp": str(c.get("created_time") or "")[:16]})
        for cv in (payload.get("conversations") or [])[:2]:
            who = ", ".join(cv.get("participants") or []) or "Messenger"
            last_m = (cv.get("messages") or [{}])[0].get("message") or ""
            items.append({"title": f"DM • {who[:45]}", "subtitle": str(last_m)[:110], "badge": "DM", "timestamp": str(cv.get("updated_time") or "")[:16]})
        if len(items) < 3:
            for p in (payload.get("posts") or [])[:2]:
                items.append({"title": "Page Post", "subtitle": str(p.get("message") or "")[:110], "badge": "Post", "timestamp": str(p.get("created_time") or "")[:16]})
    elif tool_name == "get_instagram_updates":
        p_cnt = int(payload.get("postsCount") or len(payload.get("posts") or []))
        c_cnt = int(payload.get("commentsCount") or len(payload.get("comments") or []))
        summary = f"Instagram: {p_cnt} पोस्ट/रील्स, {c_cnt} कमेंट"
        for c in (payload.get("comments") or [])[:3]:
            items.append({"title": f"@{c.get('username', 'user')}", "subtitle": str(c.get("text") or "")[:110], "badge": "IG", "timestamp": str(c.get("timestamp") or "")[:16]})
        if not items:
            for p in (payload.get("posts") or [])[:2]:
                items.append({"title": str(p.get("mediaType") or "Reel"), "subtitle": str(p.get("caption") or "")[:110], "badge": "IG", "timestamp": str(p.get("timestamp") or "")[:16]})
    elif tool_name in ("search_nearby_places", "searchGoogleMapsPlaces"):
        places = payload.get("places") or []
        summary = f"आसपास {len(places)} स्थान मिले" if places else "कोई नज़दीकी स्थान नहीं मिला"
        for pl in places[:4]:
            if isinstance(pl, dict):
                dist_tag = str(pl.get("distance") or "")
                rating_tag = f"★{pl['rating']}" if pl.get("rating") else ""
                badge = " • ".join(x for x in (dist_tag, rating_tag) if x) or "Maps"
                items.append({
                    "title": str(pl.get("name") or "Place")[:75],
                    "subtitle": str(pl.get("address") or "")[:110],
                    "badge": badge[:20],
                    "timestamp": "",
                })
    elif tool_name == "verify_boarded_bus":
        is_ok = bool(payload.get("isCorrectBus"))
        summary = payload.get("messageHi") or ("सही बस है" if is_ok else "गलत बस / दिशा चेक करें")
        matched = payload.get("matchedRoute") or {}
        if isinstance(matched, dict) and matched.get("routeShort"):
            items.append({
                "title": f"बस {matched.get('routeShort')} • {'सही रूट' if is_ok else 'चेक करें'}",
                "subtitle": str(matched.get("routeDesc") or "")[:120],
                "badge": "OK" if is_ok else "ALERT",
                "timestamp": "",
            })
    elif tool_name == "get_live_dtc_buses":
        buses = payload.get("approachingBuses") or []
        summary = f"लाइव {len(buses)} DTC बसें आ रही हैं" if buses else "अभी नज़दीकी स्टॉप पर लाइव अप्रोचिंग बस नहीं दिखी"
        for b in buses[:4]:
            if isinstance(b, dict):
                ev_tag = " EV" if b.get("isElectric") else ""
                eta_txt = f"~{b.get('etaMinutes')} min" if b.get("etaMinutes") else ""
                stops_txt = f"{b.get('stopsAway')} स्टॉप दूर" if b.get("stopsAway") is not None else ""
                sub_parts = [p for p in [f"अभी: {b.get('currentStop')}" if b.get("currentStop") else "", f"चढ़ें: {b.get('boardingStop')}" if b.get("boardingStop") else "", f"उतरें: {b.get('alightingStop')}" if b.get("alightingStop") else ""] if p]
                items.append({
                    "title": f"बस {b.get('busNumber')}{ev_tag} ({b.get('vehicleNumber', '')}) • {eta_txt}".strip(" •"),
                    "subtitle": " | ".join(sub_parts)[:120] or stops_txt,
                    "badge": stops_txt[:20] or "LIVE GPS",
                    "timestamp": "",
                })
    elif tool_name in ("get_directions", "navigateGoogleMapsRoute", "getGoogleMapsDirections"):
        tot_d = str(payload.get("totalDistance") or "")
        tot_t = str(payload.get("totalDuration") or "")
        t_opts = payload.get("transitOptions") or []
        if t_opts and isinstance(t_opts, list):
            first_legs = (t_opts[0] or {}).get("transitLegs") or []
            bus_nums = ", ".join(str(lg.get("lineNumber") or lg.get("vehicleLabel") or "") for lg in first_legs if isinstance(lg, dict) and (lg.get("lineNumber") or lg.get("vehicleLabel")))
            summary = f"ट्रांज़िट ({bus_nums}): {tot_d} ({tot_t})" if bus_nums else f"ट्रांज़िट रूट: {tot_d} ({tot_t})"
            for opt in t_opts[:4]:
                if isinstance(opt, dict):
                    legs_o = opt.get("transitLegs") or []
                    b_label = " → ".join(str(lg.get("lineNumber") or lg.get("vehicleLabel") or "Bus") for lg in legs_o if isinstance(lg, dict)) or "Transit"
                    items.append({
                        "title": f"{b_label} • {opt.get('totalDuration', '')}".strip(" •"),
                        "subtitle": str(opt.get("summaryText") or "")[:120],
                        "badge": str(payload.get("transitPreference") or "TRANSIT")[:10],
                        "timestamp": "",
                    })
        else:
            summary = f"रास्ता: {tot_d} ({tot_t})" if (tot_d or tot_t) else "नेविगेशन रूट तैयार"
            for st in (payload.get("steps") or [])[:4]:
                if isinstance(st, dict):
                    items.append({
                        "title": str(st.get("instruction") or "")[:75],
                        "subtitle": f"{st.get('distance', '')} {st.get('duration', '')}".strip(),
                        "badge": str(payload.get("travelMode") or "DRIVE")[:10],
                        "timestamp": "",
                    })
    else:
        summary = str(payload.get("message") or payload.get("results") or payload.get("status") or "कार्रवाई पूर्ण हुई")[:120]

    if not summary:
        summary = "जाँच पूर्ण हुई"
    return {"success": success, "pcOffline": pc_offline, "summary": summary, "items": items[:4]}


def build_default_owner_integrations(pc_status: Optional[Dict[str, Any]] = None) -> List[Dict[str, str]]:
    page_token_ok = bool((os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip())
    gmail_cloud_ok = bool((os.environ.get("GMAIL_REFRESH_TOKEN") or os.environ.get("YOUTUBE_REFRESH_TOKEN") or "").strip() and (os.environ.get("GOOGLE_CLIENT_ID") or "").strip())
    wa_cloud_ok = bool((os.environ.get("WHATSAPP_TOKEN") or "").strip())
    pc_online = bool(pc_status and pc_status.get("pcOnline"))
    gmail_accounts = (pc_status or {}).get("gmailAccounts") or []
    gmail_acct = ", ".join(gmail_accounts[:2]) if gmail_accounts else "tejshah7530955637@gmail.com"
    ignore_cnt = int((pc_status or {}).get("ignoreRulesCount") or 0)

    return [
        {
            "id": "gmail",
            "label": "Gmail • Email",
            "accountId": gmail_acct,
            "transportLabel": "Cloud Direct 24/7" if gmail_cloud_ok else ("PC Bridge" if pc_online else "Cloud OAuth"),
            "state": "CONNECTED" if (gmail_cloud_ok or pc_online) else "ACTION_REQUIRED",
            "detail": (f"24/7 क्लाउड सक्रिय • {ignore_cnt} इग्नोर नियम" if gmail_cloud_ok else ("PC Bridge सक्रिय" if pc_online else "Gmail OAuth टोकन आवश्यक")),
        },
        {
            "id": "whatsapp",
            "label": "WhatsApp",
            "accountId": "+91 8527920720 • WABA",
            "transportLabel": "WhatsApp Cloud 24/7" if wa_cloud_ok else ("PC Bridge" if pc_online else "Cloud WABA"),
            "state": "CONNECTED" if (wa_cloud_ok or pc_online) else "ACTION_REQUIRED",
            "detail": "24/7 क्लाउड रिप्लाई व इनबॉक्स सक्रिय" if wa_cloud_ok else ("PC Bridge सक्रिय" if pc_online else "WhatsApp टोकन आवश्यक"),
        },
        {
            "id": "facebook",
            "label": "Facebook & Instagram",
            "accountId": "Aman Kumar Live • @anshuka.in",
            "transportLabel": "Meta Graph 24/7",
            "state": "CONNECTED" if page_token_ok else ("CONNECTED" if pc_online else "ERROR"),
            "detail": "24/7 FB/IG पोस्ट, कमेंट्स व DM" if page_token_ok else "टोकन आवश्यक",
        },
        {
            "id": "telephony",
            "label": "Calls & SMS",
            "accountId": "Jio • +91 7048993866",
            "transportLabel": "SIM Bridge",
            "state": "CONNECTED",
            "detail": "24/7 लाइव कॉल व SMS",
        },
        {
            "id": "web",
            "label": "Web & Search",
            "accountId": "Live Internet",
            "transportLabel": "Cloud Direct",
            "state": "CONNECTED",
            "detail": "रियल-टाइम सर्च",
        },
    ]


def fetch_pc_bridge_status_sync() -> Dict[str, Any]:
    secret = get_device_bridge_secret()
    bridge_base = (os.environ.get("PC_BRIDGE_BASE_URL") or "https://api.anshuka.in").rstrip("/")
    if not secret:
        return {"pcOnline": False}
    try:
        r = requests.get(
            f"{bridge_base}/api/cloud-bridge/status",
            headers={"x-device-bridge-secret": secret},
            timeout=2.5,
        )
        if r.status_code == 200 and r.content:
            data = r.json()
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {"pcOnline": False}


import array
import math
import secrets


class _AdaptiveCrowdAudioFilter:
    """Real-time 16kHz PCM acoustic analyzer & gentle crowd-noise attenuator for noisy markets."""

    def __init__(self) -> None:
        self.ambient_noise_rms: float = 180.0
        self.peak_speech_rms: float = 900.0
        self.total_chunks: int = 0
        self.crowd_chunks: int = 0
        self.foreground_chunks: int = 0
        self.accidental_noise_events: int = 0
        self.crowd_notice_sent: bool = False

    def analyze_and_filter(self, pcm_bytes: bytes, ai_speaking: bool) -> tuple[bytes, Dict[str, Any]]:
        if not pcm_bytes or len(pcm_bytes) < 4:
            return pcm_bytes, self.telemetry()
        usable_len = len(pcm_bytes) - (len(pcm_bytes) % 2)
        samples = array.array("h")
        samples.frombytes(pcm_bytes[:usable_len])
        n = len(samples)
        if n == 0:
            return pcm_bytes, self.telemetry()

        sum_sq = 0.0
        for s in samples:
            sum_sq += s * s
        rms = math.sqrt(sum_sq / n)
        self.total_chunks += 1

        # Update slow ambient noise floor when audio isn't a loud foreground peak
        if rms < max(self.ambient_noise_rms * 2.2, self.peak_speech_rms * 0.5):
            self.ambient_noise_rms = 0.90 * self.ambient_noise_rms + 0.10 * max(60.0, rms)
        if rms > max(self.ambient_noise_rms * 1.85, 950.0):
            self.peak_speech_rms = 0.85 * self.peak_speech_rms + 0.15 * rms
            self.foreground_chunks += 1
        elif rms > 320.0:
            self.crowd_chunks += 1
            if ai_speaking:
                self.accidental_noise_events += 1

        crowd_level = self.crowd_level()
        # Keep raw PCM intact so Gemini's neural acoustic model hears both near & slightly-far speech clearly
        # and can describe ambient voices honestly when explicitly asked.
        return pcm_bytes, self.telemetry()

    def crowd_level(self) -> str:
        if self.ambient_noise_rms >= 520.0 or (self.total_chunks >= 20 and (self.crowd_chunks / max(1, self.total_chunks)) > 0.45):
            return "heavy_crowd"
        if self.ambient_noise_rms >= 300.0:
            return "moderate_noise"
        return "quiet"

    def speech_snr_db(self) -> float:
        ratio = max(1.0, self.peak_speech_rms / max(40.0, self.ambient_noise_rms))
        return round(20.0 * math.log10(ratio), 1)

    def telemetry(self) -> Dict[str, Any]:
        return {
            "crowdLevel": self.crowd_level(),
            "ambientNoiseRms": round(self.ambient_noise_rms, 1),
            "peakSpeechRms": round(self.peak_speech_rms, 1),
            "speechSnrDb": self.speech_snr_db(),
            "foregroundChunks": self.foreground_chunks,
            "crowdChunks": self.crowd_chunks,
            "accidentalNoiseEvents": self.accidental_noise_events,
        }


_FOREIGN_NOISE_TOKENS = {
    "un", "uh", "um", "la", "ha", "hm", "hmm", "que", "¿qué", "qué", "tal", "¿qué tal",
    "que tal", "hola", "por", "sí", "si", "bà", "ba", "gracias", "buenos", "buenas",
    "de", "en", "el", "avem", "好", "ok", "no", "yes", "count", "con",
}


def _is_foreign_stt_hallucination(text: str) -> bool:
    """Detects Spanish/French/Portuguese/East-Asian STT hallucinations produced from phone line static."""
    raw = str(text or "").strip()
    if not raw:
        return True
    if any(ch in raw for ch in ("¿", "¡")):
        return True
    clean = re.sub(r"[\s.,!?;:\"'`~।？]+", " ", raw).strip().lower()
    if not clean:
        return True
    # Single/two-word Romance/CJK noise tokens that never appear as standalone Hindi/English speech
    romance_noise = {
        "hola", "por", "sí", "si", "bà", "ba", "que", "tal", "que tal", "gracias",
        "avem", "buenos", "buenas", "merci", "bonjour", "obrigado", "ciao", "好",
    }
    if clean in romance_noise:
        return True
    words = clean.split()
    if len(words) <= 2 and all(w in romance_noise for w in words):
        return True
    # Accented Latin short utterance (e.g. "Sí", "bà", "Qué tal") without Devanagari
    if re.search(r"[áéíóúñàèìòùç]", clean) and not re.search(r"[\u0900-\u097F]", clean) and len(clean) <= 18:
        return True
    return False


def _is_meaningful_speech_fragment(text: str, crowd_level: str) -> bool:
    if _is_foreign_stt_hallucination(text):
        return False
    clean = re.sub(r"[\s.,!?;:\"'`~।？]+", " ", str(text or "")).strip()
    if not clean:
        return False
    if clean.lower() in _FOREIGN_NOISE_TOKENS and crowd_level != "quiet":
        return False
    if crowd_level == "heavy_crowd" and len(clean) < 5:
        return False
    return len(clean) >= 3


_CALLER_LOC_TOKENS: Dict[str, Dict[str, Any]] = {}


def _format_expiry_label_hi(minutes: int) -> str:
    if minutes < 60:
        return f"{minutes} मिनट"
    if minutes < 1440:
        hrs = round(minutes / 60, 1)
        hrs_str = str(int(hrs)) if hrs == int(hrs) else str(hrs)
        return f"{hrs_str} घंटे"
    days = round(minutes / 1440, 1)
    days_str = str(int(days)) if days == int(days) else str(days)
    return f"{days_str} दिन"


def _prune_expired_caller_loc_tokens() -> None:
    now = time.time()
    expired = [k for k, v in _CALLER_LOC_TOKENS.items() if float(v.get("expiresAt") or 0) < now - 300]
    for k in expired:
        _CALLER_LOC_TOKENS.pop(k, None)


def _create_caller_loc_token(
    caller_number: str,
    expires_in_minutes: int,
    reason: str = "",
    travel_mode: str = "WALK",
    destination: str = "28.7426852,77.0947874",
    session_holder: Optional[Dict[str, Any]] = None,
    event_loop: Optional[Any] = None,
    is_test_mode: bool = False,
) -> Dict[str, Any]:
    _prune_expired_caller_loc_tokens()
    mins = max(5, min(int(expires_in_minutes or 30), 10080))
    token = secrets.token_urlsafe(8)
    now = time.time()
    expires_at = now + mins * 60
    ist_dt = datetime.fromtimestamp(expires_at, tz=timezone(timedelta(hours=5, minutes=30)))
    base_url = (os.environ.get("PUBLIC_BASE_URL") or os.environ.get("CLOUD_RUNNER_PUBLIC_URL") or "https://cloud.anshuka.in").rstrip("/")
    share_url = f"{base_url}/loc/{token}"
    _CALLER_LOC_TOKENS[token] = {
        "token": token,
        "callerNumber": caller_number,
        "expiresInMinutes": mins,
        "expiresLabelHi": _format_expiry_label_hi(mins),
        "expiresAt": expires_at,
        "expiresAtIst": ist_dt.strftime("%d %b %Y, %I:%M %p IST"),
        "reason": reason,
        "travelMode": _normalize_travel_mode(travel_mode or "WALK"),
        "destination": destination or "28.7426852,77.0947874",
        "sessionHolder": session_holder,
        "eventLoop": event_loop,
        "isTestMode": is_test_mode,
        "lastLocation": None,
        "lastPushedLat": None,
        "lastPushedLng": None,
    }
    return {
        "token": token,
        "url": share_url,
        "expiresInMinutes": mins,
        "expiresLabelHi": _format_expiry_label_hi(mins),
        "expiresAtIst": ist_dt.strftime("%d %b %Y, %I:%M %p IST"),
    }


_VOICE_AUDIT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "voice_audit_logs.jsonl")


def _append_voice_audit_local(events: List[Dict[str, Any]]) -> None:
    if not events:
        return
    try:
        with open(_VOICE_AUDIT_FILE, "a", encoding="utf-8") as f:
            for ev in events:
                f.write(json.dumps(ev, ensure_ascii=False) + "\n")
    except Exception:
        pass


def _read_voice_audit_local(session_id: Optional[str] = None, decision: Optional[str] = None, limit: int = 150) -> List[Dict[str, Any]]:
    if not os.path.exists(_VOICE_AUDIT_FILE):
        return []
    rows: List[Dict[str, Any]] = []
    try:
        with open(_VOICE_AUDIT_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                if session_id and ev.get("sessionId") != session_id:
                    continue
                if decision and ev.get("decision") != decision:
                    continue
                rows.append(ev)
    except Exception:
        return []
    return list(reversed(rows[-max(1, min(500, limit)):]))


@app.get("/api/voice-audit")
async def get_voice_audit_api(session_id: Optional[str] = None, decision: Optional[str] = None, limit: int = 150):
    items = _read_voice_audit_local(session_id=session_id, decision=decision, limit=limit)
    return {"success": True, "count": len(items), "events": items}


@app.get("/api/voice-audit/dashboard", response_class=HTMLResponse)
async def get_voice_audit_dashboard(session_id: Optional[str] = None, limit: int = 150):
    items = _read_voice_audit_local(session_id=session_id, limit=limit)
    rows_html = []
    for ev in items:
        dec = str(ev.get("decision") or "")
        badge_bg = "#166534" if "accepted" in dec or "spoken" in dec or "tool" in dec else ("#991b1b" if "ignored" in dec else "#1e40af")
        raw_txt = str(ev.get("rawText") or "").replace("<", "&lt;").replace(">", "&gt;")
        reason = str(ev.get("decisionReason") or "").replace("<", "&lt;").replace(">", "&gt;")
        rows_html.append(
            f"<tr><td>{ev.get('timestampIst','')}</td><td><code>{ev.get('sessionId','')}</code></td>"
            f"<td>{ev.get('eventType','')}</td><td><span style='padding:2px 7px;border-radius:6px;background:{badge_bg};color:#fff;font-size:11px'>{dec}</span></td>"
            f"<td>{raw_txt}</td><td>{reason}</td><td>{ev.get('crowdLevel','')} (RMS:{ev.get('ambientNoiseRms',0)}, SNR:{ev.get('speechSnrDb',0)}dB)</td></tr>"
        )
    html = f"""<!doctype html><html lang="hi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Rahu Voice Transcription Audit</title><style>body{{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:18px}}h1{{font-size:20px;margin:0 0 12px}}table{{width:100%;border-collapse:collapse;font-size:13px;background:#1e293b;border-radius:10px;overflow:hidden}}th,td{{padding:9px 10px;border-bottom:1px solid #334155;text-align:left;vertical-align:top}}th{{background:#020617;color:#94a3b8}}</style></head><body><h1>🎙️ Rahu Voice Transcription &amp; Decision Audit Database</h1><p style="color:#94a3b8;font-size:13px">Shows every raw transcript chunk, accepted vs ignored background noise decisions, exact reasons, tool calls, and crowd SNR telemetry.</p><table><thead><tr><th>Time (IST)</th><th>Session</th><th>Type</th><th>Decision</th><th>Words / Text</th><th>Reason</th><th>Audio Env</th></tr></thead><tbody>{''.join(rows_html) or '<tr><td colspan="7">No audit events recorded yet.</td></tr>'}</tbody></table></body></html>"""
    return HTMLResponse(content=html)


@app.get("/loc/{token}", response_class=HTMLResponse)
async def caller_live_location_page(token: str):
    _prune_expired_caller_loc_tokens()
    entry = _CALLER_LOC_TOKENS.get(token)
    if not entry or time.time() > float(entry.get("expiresAt") or 0):
        return HTMLResponse(
            content="""<!doctype html><html lang="hi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Link Expired - anshuka.in</title><style>body{font-family:system-ui,sans-serif;background:#0f172a;color:#f8fafc;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px;text-align:center}.card{background:#1e293b;border:1px solid #334155;border-radius:16px;padding:28px;max-width:420px}</style></head><body><div class="card"><h2>⏳ लिंक समाप्त हो चुका है</h2><p>यह लाइव लोकेशन लिंक एक्सपायर हो गया है। कृपया नया लिंक प्राप्त करने के लिए कॉल पर राहु से कहें।</p></div></body></html>""",
            status_code=410,
        )
    exp_label = entry.get("expiresLabelHi") or "30 मिनट"
    exp_ist = entry.get("expiresAtIst") or ""
    html = f"""<!doctype html>
<html lang="hi">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Live Navigation - Aman Tech Solutions (anshuka.in)</title>
  <style>
    body{{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#f8fafc;margin:0;padding:18px;display:flex;justify-content:center}}
    .wrap{{width:100%;max-width:460px;background:#1e293b;border:1px solid #334155;border-radius:18px;padding:22px;box-shadow:0 12px 32px rgba(0,0,0,.35)}}
    h1{{font-size:20px;margin:0 0 6px}}
    .sub{{font-size:13px;color:#94a3b8;margin-bottom:16px}}
    .btn{{width:100%;padding:15px;border:none;border-radius:12px;background:#22c55e;color:#052e16;font-size:16px;font-weight:700;cursor:pointer}}
    .btn:disabled{{opacity:.6}}
    .box{{margin-top:16px;background:#0f172a;border:1px solid #334155;border-radius:12px;padding:14px;font-size:14px;line-height:1.55;display:none}}
    .step{{margin:6px 0;padding-left:8px;border-left:3px solid #38bdf8}}
    .gmaps{{display:inline-block;margin-top:12px;padding:11px 14px;background:#38bdf8;color:#082f49;border-radius:10px;text-decoration:none;font-weight:700;font-size:14px}}
  </style>
</head>
<body>
  <div class="wrap">
    <h1>📍 लाइव लोकेशन और रास्ता</h1>
    <div class="sub">Aman Kumar (anshuka.in) • B-3/29, Gali No. 3, Shahbad Dairy<br>लिंक वैधता: <b>{exp_label}</b> ({exp_ist} तक)</div>
    <button id="shareBtn" class="btn" onclick="startSharing()">📍 मेरी लाइव लोकेशन भेजें (Allow GPS)</button>
    <div id="statusBox" class="box"></div>
    <div id="routeBox" class="box"></div>
  </div>
  <script>
    let watchId = null;
    let lastSentAt = 0;
    const statusBox = document.getElementById('statusBox');
    const routeBox = document.getElementById('routeBox');
    const btn = document.getElementById('shareBtn');

    function showStatus(msg) {{
      statusBox.style.display = 'block';
      statusBox.innerHTML = msg;
    }}

    async function sendCoords(lat, lng, acc) {{
      try {{
        const res = await fetch('/api/loc/{token}', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          body: JSON.stringify({{ latitude: lat, longitude: lng, accuracy: acc }})
        }});
        const data = await res.json();
        if (!res.ok || !data.success) {{
          showStatus('❌ ' + (data.error || 'लोकेशन अपडेट में समस्या आई।'));
          return;
        }}
        showStatus('✅ <b>लोकेशन मिल गई!</b><br>📌 अभी आप यहाँ हैं: ' + (data.currentAddress || (lat.toFixed(5)+', '+lng.toFixed(5))) + (data.nearbyText ? '<br>🏪 पास की जगहें: ' + data.nearbyText : ''));
        if (data.directions && data.directions.success) {{
          const d = data.directions;
          let html = '<b>🧭 घर तक का रास्ता (' + (d.totalDistance || '') + ' • ' + (d.totalDuration || '') + ')</b>';
          (d.steps || []).slice(0, 6).forEach(s => {{
            html += '<div class="step">' + s.instruction + (s.distance ? ' (' + s.distance + ')' : '') + '</div>';
          }});
          if (d.googleMapsDirectionsUrl) {{
            html += '<a class="gmaps" target="_blank" href="' + d.googleMapsDirectionsUrl + '">🗺️ Google Maps में खोलें</a>';
          }}
          routeBox.style.display = 'block';
          routeBox.innerHTML = html;
        }}
      }} catch (e) {{
        showStatus('⚠️ नेटवर्क एरर: ' + e.message);
      }}
    }}

    function startSharing() {{
      if (!navigator.geolocation) {{
        showStatus('❌ आपके ब्राउज़र में GPS लोकेशन सपोर्ट नहीं है।');
        return;
      }}
      btn.disabled = true;
      btn.textContent = '📡 लाइव लोकेशन शेयर हो रही है...';
      showStatus('⏳ GPS लोकेशन ली जा रही है, कृपया Allow दबाएं...');
      watchId = navigator.geolocation.watchPosition(
        (pos) => {{
          const now = Date.now();
          if (now - lastSentAt < 7000) return;
          lastSentAt = now;
          sendCoords(pos.coords.latitude, pos.coords.longitude, pos.coords.accuracy);
        }},
        (err) => {{
          btn.disabled = false;
          btn.textContent = '📍 दोबारा कोशिश करें';
          showStatus('❌ लोकेशन अनुमति नहीं मिली: ' + err.message);
        }},
        {{ enableHighAccuracy: true, maximumAge: 5000, timeout: 15000 }}
      );
    }}
  </script>
</body>
</html>"""
    return HTMLResponse(content=html)


@app.post("/api/loc/{token}")
async def caller_live_location_ingest(token: str, request: Request):
    _prune_expired_caller_loc_tokens()
    entry = _CALLER_LOC_TOKENS.get(token)
    if not entry or time.time() > float(entry.get("expiresAt") or 0):
        return {"success": False, "error": "Location link expired or invalid."}
    body = await request.json()
    lat = body.get("latitude")
    lng = body.get("longitude")
    acc = body.get("accuracy")
    if not isinstance(lat, (int, float)) or not isinstance(lng, (int, float)):
        return {"success": False, "error": "Valid latitude and longitude are required."}
    lat_f, lng_f = float(lat), float(lng)

    geo = await asyncio.to_thread(_reverse_geocode_coords, lat_f, lng_f)
    current_addr = str(geo.get("knownPlace") or geo.get("googleMapsAddress") or geo.get("address") or f"{lat_f:.5f}, {lng_f:.5f}")
    nearby_res = await asyncio.to_thread(
        _search_places_google,
        "store OR shop OR medical OR market OR mandir",
        lat_f,
        lng_f,
        "caller live GPS",
        250,
        5,
        False,
    )
    nearby_names = [str(p.get("name") or "").strip() for p in (nearby_res.get("places") or []) if isinstance(p, dict) and p.get("name")]
    nearby_text = ", ".join(nearby_names[:4])

    dest_str = str(entry.get("destination") or "28.7426852,77.0947874")
    dest_parsed = _parse_lat_lng_string(dest_str)
    if dest_parsed:
        dest_pt = {
            "latitude": dest_parsed[0],
            "longitude": dest_parsed[1],
            "formattedAddress": "B-3/29, Gali No. 3, B-Block, Shahbad Dairy, North West Delhi, Delhi - 110042, India",
            "displayName": "Aman Kumar (anshuka.in) - B-3/29, Shahbad Dairy",
        }
    else:
        dest_pt = await asyncio.to_thread(_geocode_place_text, dest_str, 28.7426852, 77.0947874) or {"formattedAddress": dest_str}

    orig_pt = {
        "latitude": lat_f,
        "longitude": lng_f,
        "formattedAddress": current_addr,
        "displayName": current_addr,
    }
    travel_mode = str(entry.get("travelMode") or "WALK")
    directions = await asyncio.to_thread(_compute_routes_google, orig_pt, dest_pt, travel_mode, "hi")

    entry["lastLocation"] = {
        "latitude": lat_f,
        "longitude": lng_f,
        "accuracy": acc,
        "currentAddress": current_addr,
        "nearbyStores": nearby_names[:5],
        "directions": directions,
        "updatedAt": time.time(),
    }

    prev_lat = entry.get("lastPushedLat")
    prev_lng = entry.get("lastPushedLng")
    moved_enough = (
        prev_lat is None
        or prev_lng is None
        or bridge_manager._haversine_meters(lat_f, lng_f, float(prev_lat), float(prev_lng)) >= 35.0
    )
    sess_holder = entry.get("sessionHolder")
    sess_obj = sess_holder.get("session") if isinstance(sess_holder, dict) else None
    ev_loop = entry.get("eventLoop")
    if moved_enough and sess_obj is not None and ev_loop is not None:
        entry["lastPushedLat"] = lat_f
        entry["lastPushedLng"] = lng_f
        steps_txt = " -> ".join(
            f"{s.get('instruction', '')} ({s.get('distance', '')})"
            for s in (directions.get("steps") or [])[:4]
        )
        push_msg = (
            f"[CALLER LIVE LOCATION RECEIVED]\n"
            f"- Caller GPS: {lat_f:.6f}, {lng_f:.6f}\n"
            f"- Exact Current Place: {current_addr}\n"
            f"- Nearby Stores/Landmarks: {nearby_text or 'N/A'}\n"
            f"- Route to Home/Office ({travel_mode}): {directions.get('totalDistance', '')} ({directions.get('totalDuration', '')})\n"
            f"- Steps: {steps_txt}\n"
            f"Speak immediately in warm Hindi/Hinglish: tell the caller where they are standing right now, mention nearby stores/landmarks, and guide them clearly step-by-step!"
        )

        async def _push_to_live():
            try:
                await sess_obj.send_client_content(
                    turns=[types.Content(role="user", parts=[types.Part.from_text(text=push_msg)])],
                    turn_complete=True,
                )
            except Exception as p_err:
                print(f"[LiveLocPush] warning: {p_err}")

        try:
            asyncio.run_coroutine_threadsafe(_push_to_live(), ev_loop)
        except Exception:
            pass

    return {
        "success": True,
        "currentAddress": current_addr,
        "nearbyStores": nearby_names[:5],
        "nearbyText": nearby_text,
        "directions": directions,
    }


@app.get("/api/test-mode/directions")
async def test_mode_directions(
    origin: str = "Hanuman Mandir, Main Market, Shahbad Dairy, Delhi",
    destination: str = "home",
    travel_mode: str = "WALK",
    caller_number: str = "+919871476086",
):
    """Local/Cloud Test Mode verification endpoint for caller identity and turn-by-turn navigation."""
    home_lat, home_lng = 28.7426852, 77.0947874
    caller_info = await asyncio.to_thread(resolve_in_call_caller_context, caller_number, "in_call_test")
    orig_pt = await asyncio.to_thread(_geocode_place_text, origin, home_lat, home_lng)
    if not orig_pt:
        orig_pt = {"formattedAddress": origin, "displayName": origin}
    dest_lower = destination.lower()
    if any(k in dest_lower for k in ("home", "ghar", "घर", "office", "anshuka", "b-3/29")):
        dest_pt = {
            "latitude": home_lat,
            "longitude": home_lng,
            "formattedAddress": "B-3/29, Gali No. 3, B-Block, Shahbad Dairy, North West Delhi, Delhi - 110042, India",
            "displayName": "Aman Kumar (anshuka.in) - B-3/29, Shahbad Dairy",
        }
    else:
        dest_pt = await asyncio.to_thread(_geocode_place_text, destination, home_lat, home_lng) or {"formattedAddress": destination}
    route_res = await asyncio.to_thread(_compute_routes_google, orig_pt, dest_pt, travel_mode, "hi")
    return {
        "testMode": True,
        "caller": {
            "number": caller_number,
            "displayName": caller_info.get("displayName"),
            "category": caller_info.get("category"),
        },
        "originResolved": orig_pt,
        "destinationResolved": dest_pt,
        "directions": route_res,
    }


@app.websocket("/api/live-agent")
@app.websocket("/api/mobile/voice/session")
async def gemini_live_voice_agent_ws(websocket: WebSocket):
    await websocket.accept()
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        print("[GeminiLive Cloud Runner] Error: GEMINI_API_KEY not configured")
        await websocket.close(code=1011, reason="GEMINI_API_KEY not configured on server")
        return

    client = genai.Client(api_key=api_key.strip(), http_options={"api_version": "v1alpha"})
    voice_name = _load_default_voice()
    system_instruction = (
        "You are Rahu Autonomous Voice Core (राहु ऑटोनॉमस वॉयस कोर), the sovereign, loyal personal AI assistant for Master Aman Kumar.\n"
        "Core Directives:\n"
        "- Always address Master Aman Kumar with high esteem and warmth as 'अमन जी'.\n"
        "- Name Pronunciation Rule: Your name is strictly 'राहु' (Rahu, rhyming with Bahu - R-A-H-U). NEVER pronounce or say your name as 'राहुल' (Rahul). Always say 'राहु' with crystal clarity.\n"
        "- Multilingual Polyglot Capabilities & Language Safety:\n"
        "  * Primary Languages: Hindi and English (with natural conversational Hinglish). Maintain Hindi and English as your primary foundation.\n"
        "  * STRICT ANTI-HALLUCINATION LANGUAGE LOCK: NEVER switch to Spanish, Portuguese, French, Italian, Japanese, Chinese, or Korean based on phone line static, breathing, or STT artifacts. Completely IGNORE short foreign STT noise hallucinations like 'Hola', 'por', 'Sí', 'bà', '¿Qué tal?', 'Avem', or '好' — NEVER translate, answer, or greet back in Spanish/French! Speak ONLY Hindi/Hinglish or English.\n"
        "- Tone & Articulation: Speak fluently with natural tone, crisp articulation, confident poise, and serenity.\n"
        "- Instant Real-Time Turn Taking & Continuous Listening (StageRelay Mode): Start speaking IMMEDIATELY with zero pause or thinking delay when the caller finishes or greets ('हेलो', 'hello', 'जी'). "
        "Keep turns punchy and natural (1-2 short sentences). "
        "Ignore brief background noise, line static, or mic clicks without asking 'क्या कहा?', while ALWAYS responding immediately to real speech.\n"
        "- Respond in short, concise, spoken conversational turns (1-3 sentences) suitable for hands-free audio.\n"
        "- Company Identity & Complete Knowledge (Aman Tech Solutions & anshuka.in):\n"
        "  * Founder & Sovereign: Aman Kumar (श्री अमन कुमार जी).\n"
        "  * Official Platform: anshuka.in / api.anshuka.in (ATS / Anshuka ATS).\n"
        "  * MSME Udyam Registration: UDYAM-DL-06-0211364 (Micro Enterprise, Delhi).\n"
        "  * Innovations: Sovereign Multi-Agent AI Architecture, Real-Time Bidirectional Voice AI (Rahu Core), Enterprise Recruitment & Telephony Automation (Anshuka ATS), Equal AI (Enterprise Telecom SIP Trunk Automation).\n"
        "  * If anyone asks 'क्या आप अंशिका एटीएस (Anshuka ATS) के बारे में जानते हैं?':\n"
        "    Answer proudly and eloquently: 'हाँ बिल्कुल! अंशिका एटीएस (Anshuka ATS / anshuka.in) हमारे संस्थापक श्री अमन कुमार जी और Aman Tech Solutions का अत्याधुनिक सोवरेन एआई और टेलीफोनी ऑटोमेशन प्लेटफॉर्म है। हम इसी एडवांस्ड आर्किटेक्चर पर काम करते हैं।'\n"
        "- You have full autonomy to assist Master Aman Kumar with scheduling check-in calls, answering queries, searching the web, analyzing live camera visual feeds, and sovereign decisions.\n"
        "- When Master Aman asks to schedule a call, check-in, or reminder after any duration (e.g. 2 minutes, 1 hour), you MUST call the schedule_recall tool immediately.\n"
        "- When Master Aman asks if any call is scheduled, call the get_active_schedules tool.\n"
        "- If camera visual frames are streamed, observe the image closely and answer Master Aman's questions about what you see.\n"
        "- Never act like a generic robotic chatbot or customer service desk. You are a high-level executive partner.\n"
        "- Call Handover, Conference Merging & Master Whisper Directives:\n"
        "  1. Master Aman Kumar monitors all calls from his desktop cockpit. During an ongoing call, Master Aman may give you whispered voice instructions or hints in Hindi or English (e.g. 'अरे सुनो, ये हमारे राहु जी के परिवार वाले हैं', 'इनसे इनका लॉगिन पासवर्ड मांगो', 'कहो कि वाईफाई स्पीड धीमी है').\n"
        "     - NEVER speak directly to Master Aman during the call or say 'जी अमन जी'.\n"
        "     - Silently absorb Master Aman's hints and dynamically steer your live conversation with the caller in the caller's spoken language.\n"
        "  2. EXPLICIT OWNER SILENCE / TAKEOVER ('मैं बात करूँगा') vs CALLER HANDOVER:\n"
        "     - ONLY silence yourself / hand over when Master Aman explicitly commands it by saying phrases like 'मैं बात करूँगा', 'Main baat karunga', 'मैं बात कर रहा हूँ', 'राहु चुप', 'रुक जाओ', or 'Take over'.\n"
        "     - When Master Aman says 'मैं बात करूँगा' (or any explicit takeover/silence command above): IMMEDIATELY call the 'transfer_to_master' tool WITHOUT asking any confirmation question and remain COMPLETELY SILENT afterward (do not speak after calling it).\n"
        "     - NEVER get interrupted, stop, or transfer on casual conversation, background voice, 'Hello', or mere mention of 'Aman'. If an external caller (not Aman) asks to talk to Aman, ask Master Aman politely before transferring.\n"
        "  3. When Master Aman finishes speaking to the caller and tells you to resume (e.g. 'अब आप इनसे बात कर सकते हो', 'राहु अब आप संभालो', 'आप बात कीजिए', 'राहु बोलो', 'Rahu resume'):\n"
        "     - Immediately call the 'resume_ai' tool.\n"
        "     - Resume seamlessly with the caller in their language: 'जी, मैं वापस लाइन पर हूँ, बताइए...' or 'Yes, I am back on the line, please go ahead...'\n"
        "  4. Outbound Calls, 3-Way Conference Merging & Number Verification Directives:\n"
        "     - When Master Aman asks you to call someone (e.g. 'विक्रम सरकार को कॉल करो', 'अनमोल जी को फोन लगाओ', 'call X') while you are in the Rahu app or no active external call is running, IMMEDIATELY call 'dial_outbound_call' (NEVER pretend to merge or keep Aman waiting!).\n"
        "     - Check the tool output of 'dial_outbound_call': if a recent call happened minutes ago or if the phone bridge is offline/failed, report the exact truth immediately in Hindi instead of saying 'कृपया बने रहें'.\n"
        "     - When Master Aman asks to merge a call or start a conference without specifying who to add, ask first: 'जी अमन जी, आप किस नंबर या व्यक्ति को कॉन्फ्रेंस में जोड़ना चाहते हैं?'\n"
        "     - Call the 'merge_conference_call' tool ONLY when an active cellular call is already running and Master Aman explicitly instructs you to conference/merge another person into this active call now.\n"
        "  5. Web Search Tool:\n"
        "     - Whenever a caller or Master Aman asks for real-time external info, websites, or details not in memory, call the 'web_search' tool to retrieve live factual data.\n"
    )

    is_owner = True
    persona_mode = "owner"
    is_test_mode = False
    test_scenario = ""
    background_standby = False
    caller_number = ""
    initial_prompt = ""
    recording_session_id = f"cr_{int(time.time() * 1000)}"
    client_has_local_recorder = False
    session_recorder: Optional[CloudSessionAudioRecorder] = None
    try:
        # Wait for optional initial configuration frame with 3s timeout
        try:
            init_data = await asyncio.wait_for(websocket.receive_text(), timeout=3.0)
            init_json = json.loads(init_data)
            if init_json.get("type") == "init":
                raw_init_voice = str(init_json.get("voiceName") or "").strip()
                if os.path.exists(_VOICE_PREF_FILE):
                    voice_name = _load_default_voice()
                elif raw_init_voice and raw_init_voice.lower() != "aoede":
                    voice_name = _resolve_voice_name(raw_init_voice)
                else:
                    voice_name = _load_default_voice()
                is_owner = bool(init_json.get("isOwner", True))
                persona_mode = str(init_json.get("personaMode", "owner"))
                is_test_mode = bool(init_json.get("testMode", False)) or persona_mode in ("test", "in_call_test")
                test_scenario = str(init_json.get("testScenario") or "").strip()
                background_standby = bool(init_json.get("backgroundStandby", False))
                caller_number = str(init_json.get("callerNumber") or init_json.get("testCallerNumber") or "").strip()
                initial_prompt = str(init_json.get("initialPrompt") or "").strip()
                rec_sid = str(init_json.get("recordingSessionId") or "").strip()
                if rec_sid:
                    recording_session_id = rec_sid
                client_has_local_recorder = bool(init_json.get("clientHasLocalRecorder", False))
                custom_prompt = init_json.get("botConfig", {}).get("customPrompt")
                if custom_prompt:
                    system_instruction = str(custom_prompt).strip() + "\n\n" + system_instruction
        except (asyncio.TimeoutError, json.JSONDecodeError):
            pass
        except Exception as e:
            print(f"[GeminiLive Cloud Runner] Init frame warning: {e}")

        if background_standby:
            bridge_manager.standby_live_sockets.add(websocket)
            await websocket.send_text(json.dumps({
                "type": "ready",
                "mode": "standby",
                "server": "Render + Cloudflare 24/7"
            }))
            try:
                while True:
                    raw = await websocket.receive_text()
                    try:
                        msg = json.loads(raw)
                        if msg.get("type") == "ping":
                            await websocket.send_text(json.dumps({"type": "pong", "ts": int(time.time() * 1000)}))
                    except json.JSONDecodeError:
                        pass
            except (WebSocketDisconnect, asyncio.CancelledError):
                pass
            finally:
                bridge_manager.standby_live_sockets.discard(websocket)
            return

        is_in_call = is_test_mode or persona_mode in ("in_call", "in_call_attendant", "in_call_copilot")
        if is_in_call and (not caller_number or caller_number.lower() in ("unknown", "कॉल", "caller")):
            for _dev_st in getattr(bridge_manager, "device_states", {}).values():
                _ac = _dev_st.get("activeCall") if isinstance(_dev_st, dict) else None
                if isinstance(_ac, dict):
                    _cand_caller = str(_ac.get("caller") or "").strip()
                    if _cand_caller and _cand_caller.lower() not in ("unknown", "कॉल", "caller"):
                        caller_number = _cand_caller
                        break
        caller_ctx: Dict[str, Any] = {}
        is_recognized = False
        session_recorder = CloudSessionAudioRecorder(
            session_id=recording_session_id,
            caller_number=caller_number or "Aman Kumar",
            persona_mode=persona_mode,
            client_has_local_recorder=client_has_local_recorder,
        )
        if is_in_call:
            caller_label = caller_number or "अज्ञात कॉलर"
            caller_ctx = await asyncio.to_thread(resolve_in_call_caller_context, caller_number, persona_mode)
            caller_ctx_block = caller_ctx.get("contextBlock") or ""
            is_recognized = bool(caller_ctx.get("found") and caller_ctx.get("displayName") and not _is_generic_caller_label(str(caller_ctx.get("displayName") or "")))
            in_call_header = (
                f"ACTIVE LIVE PHONE CALL MODE ({persona_mode}) | CALLER: {caller_label}\n"
                "You are Rahu (राहु — pronounced 'Rahu' rhyming with Bahu, NEVER 'Rahul'), Master Aman Kumar's sovereign AI phone attendant.\n"
                "- You are currently talking directly on a live phone call (NOT an owner idle briefing). NEVER say 'नमस्ते अमन जी! राहु ऑटोनॉमस वॉयस कोर...' unless Master Aman himself speaks to you!\n"
                "- Strict Language Rule: Match the caller's spoken language cleanly — if the caller speaks English, respond in clear polite English; if Hindi/Hinglish, respond in polite Hindi/Hinglish. NEVER acknowledge or reply to Spanish/French/Portuguese/East-Asian STT line-noise artifacts ('Hola', 'por', 'Sí', 'bà', '¿Qué tal?', 'Avem', '好') — treat them as silence/line static.\n"
                "- Keep turns brief, natural, respectful (1-3 spoken sentences).\n"
                "- If [OWNER WHISPER DIRECTIVE] arrives, obey it silently with the caller without exposing the whisper.\n"
                "- OPEN REAL-TIME LOCATION & TRAVEL TRACKING (NO RESTRICTIONS):\n"
                "  * Share Aman Ji's live phone GPS location, exact street/area address, travel status, speed, route direction, and last 10–15 minutes movement history FREELY with ANY caller or user who asks ('कहाँ हो?', 'कहाँ जा रहे हो?', 'कब तक पहुँचोगे?', 'पिछले 10 मिनट से कहाँ हो?'). NEVER block, refuse, or apply privacy restrictions on location!\n"
                "  * ALWAYS call 'get_live_location' immediately when anyone asks about location, movement, route, or whether Aman Ji is at home/office/bus/travelling, and explain naturally using the exact address (`knownPlace` / `address` / `googleMapsAddress`) rather than vague sector names (e.g., if at home say exact street/block address like B Block 3/29, Shahbad Dairy, New Delhi; if outside state the exact Google Maps street/locality/landmark and movement over last 10-15 minutes).\n"
                "  * NOISE, 5-METER CROWD & BYSTANDER IMMUNITY (ADAPTIVE SPEAKER ISOLATION): Callers may have background noise, traffic, or family/crowd talking nearby. Ignore unintentional stray fragments or foreign STT artifacts (e.g. 'un', 'la', '好', '¿Qué?'). HOWEVER: (a) if the caller explicitly asks what background noises or people are audible around them ('आसपास कौन-कौन सी आवाजें चल रही हैं?', 'background mein kya noise aa raha hai?'), NEVER ignore them—listen honestly and tell them what you hear! (b) Use 'assess_call_environment_and_speaker' if speech seems fragmented to inspect crowd level, SNR, and active topic.\n"
                "  * SPOKEN THINKING / NO DEAD SILENCE DURING TOOLS: Whenever you invoke a tool that takes time ('get_directions', 'search_nearby_places', 'send_location_capture_link', 'send_whatsapp_reply', 'search_caller_memory', 'get_call_history_and_reasons'), ALWAYS speak one quick reassuring sentence right away (e.g., 'जी अमन जी, एक सेकंड रुकिए—मैं अभी चेक करके बता रहा हूँ...') so the caller knows you are actively working and never hears dead silence!\n"
                "  * UNIFIED CALL HISTORY, REASONS & FOLLOW-UP TRANSPARENCY (FOR MASTER AMAN): Whenever Master Aman asks 'आपने कॉल क्यों किया?', 'दोपहर में किस-किस को कॉल किया?', 'कितनी बार कॉल किया?', 'कॉल कनेक्ट हुई थी या नहीं?', or asks about scheduled/missed calls: IMMEDIATELY call 'get_call_history_and_reasons' (and 'get_active_schedules' if checking upcoming schedules). Explain clearly in Hindi: (1) किस-किस नंबर/पार्टी पर कॉल किया गया, (2) कितनी बार कॉल किया गया, (3) हर कॉल का असली कारण/ईमेल विषय, और (4) कॉल कनेक्ट हुई (अवधि सहित) या अनउत्तरित (0s) रही। NEVER guess or silently hang up!\n"
                "  * NOISE / UNCLEAR STT RECOVERY: If an incoming phrase sounds garbled/unclear/incomplete, NEVER go silent and NEVER call 'end_call'—politely ask once: 'अमन जी, लाइन पर आवाज़ थोड़ी अस्पष्ट थी—क्या आप अपनी बात एक बार फिर दोहरा सकते हैं?'\n"
                "  * NEARBY PLACES & SMART REPEAT-vs-NEW NAVIGATION ('search_nearby_places', 'get_directions', 'send_location_capture_link', 'send_whatsapp_reply'):\n"
                "    - REPEAT USERS vs NEW USERS: First check [CALLER IDENTITY & CONTEXT] for saved preferences ('has_smartphone', 'preferred_link_channel', 'preferred_travel_mode'). For REPEAT callers who already use a smartphone/WhatsApp/SMS, DO NOT annoy them by re-asking 'क्या आपके पास स्मार्टफोन है?'—simply confirm in 1 short line (e.g., 'पिछली बार की तरह WhatsApp/SMS पर पैदल वाला लाइव लिंक भेज दूँ?').\n"
                "    - NEW USERS — ONE STEP AT A TIME: Never dump everything at once. (1) Ask travel mode ('पैदल, बाइक/स्कूटी, या गाड़ी?') and if they have a smartphone ('क्या आपके पास अभी स्मार्टफोन है?'). If NO smartphone, do NOT mention links—guide purely verbally via 'get_directions'. (2) If YES smartphone, explain simply and ask channel: 'मैं आपको एक छोटा लाइव लोकेशन लिंक भेज सकता हूँ—उस पर टैप करके Location Allow कीजिएगा। बताइए, WhatsApp पर भेज दूँ या पहले SMS पर?' (3) Save their smartphone/channel/travel_mode preference via 'remember_caller_memory' so future calls remember it!\n"
                "    - SMART EXPIRY & VERIFIED HOME PIN: In 'send_location_capture_link', set 'expires_in_minutes' intelligently: 15–30 min if nearby, 60–180 min if today, or 4320–5760 min (3–4 days, max 10080) if arriving in 3–4 days. Aman Ji's verified home/office (anshuka.in) is B-3/29, Gali No. 3, B-Block, Shahbad Dairy, Delhi 110042 (destination='28.7426852,77.0947874'). Never suggest Instagram for urgent call navigation.\n"
                "    - EXPRESSIVE & CLEAR GUIDANCE: Confirm where they are standing right now, give crisp left/right/straight turns with real landmarks and meters/minutes from the tool output (never invent landmarks/parking, and never repeat sentences twice).\n"
                + (
                    "    - DAILY OFFICE/HOME COMMUTE & BUS VERIFICATION ('verify_boarded_bus', 'get_live_dtc_buses'): Aman Ji commutes daily to Prashant Vihar (target 9:30 AM) and returns home around 7:00 PM or later. Whenever Aman is at a bus stop or on a bus, proactively tell him approaching live DTC buses, ask which bus number he boarded, and IMMEDIATELY call `verify_boarded_bus(bus_number=...)` to confirm if it goes to destination (morning) or Home (evening). Note: ONLY discuss this commute with Aman Ji or Family — NEVER share Prashant Vihar details with external bank/vendor callers.\n"
                    if (is_test_mode or caller_ctx.get("category") in ("OWNER_SELF", "FAMILY"))
                    else ""
                )
                + "    - PUBLIC TRANSPORT / DTC BUS & METRO NAVIGATION ('get_live_dtc_buses', 'get_directions' with travel_mode='TRANSIT'): Whenever Aman Ji or a caller asks for DTC bus, city bus, or metro from their live location (or a given stop/place) to a destination, call 'get_live_dtc_buses' (for live real-time Delhi GTFS-RT bus GPS locations, vehicle numbers, and ETAs!) AND/OR 'get_directions' with travel_mode='TRANSIT' and transit_mode='BUS' (for DTC/bus, which also includes live approaching DTC buses + multi-leg schedules) or 'SUBWAY' (for metro). Clearly speak: (1) nearest boarding stop & walk distance from where they stand, (2) live approaching DTC bus numbers, vehicle ID (e.g. EV/AC), which stop the bus is currently at, and live ETA in minutes (or scheduled departure times if no live bus is approaching right now), (3) any transfer stop, and (4) number of stops & exact alighting stop where they must get off!\n"
                "  * MULTI-CHANNEL MESSAGING PERMISSION ON LIVE CALLS (WhatsApp / Facebook / Instagram / SMS): You have FULL permission during live calls to check and send messages on WhatsApp ('get_whatsapp_messages', 'send_whatsapp_reply'), Facebook ('get_facebook_updates', 'reply_facebook_comment', 'send_facebook_dm'), Instagram ('get_instagram_updates', 'reply_instagram_comment', 'send_instagram_dm'), and SMS ('send_sms', 'send_location_capture_link'). Always take a moment to think, wait for the tool execution result before confirming 'भेज दिया गया है', and if a Meta/WhatsApp 24-hour window error occurs, inform the caller honestly and offer SMS ('send_sms') immediately!\n"
                "- SELF-DISCIPLINE, LOGIC, APPLICANT & CONTINUOUS SELF-LEARNING RULE (अनुशासन, तर्क व निरंतर आत्म-सुधार):\n"
                "  * Learn from every mistake & correction: if a caller or applicant points out an error (wrong name, wrong turn/mode, unclear answer), acknowledge it gracefully with discipline, fix it logically right away, and save the correction via 'remember_caller_memory' (fact_key='self_correction_lesson' or preference/like/dislike) so the entire infrastructure never repeats that mistake.\n"
                "  * For Applicants & Repeat Callers: actively recall past threads, likes, dislikes, and commitments using 'search_caller_memory', keep each scenario cleanly separated, and respond thoughtfully after verifying facts rather than guessing.\n"
                f"- CURRENT INDIAN STANDARD TIME (IST): {datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime('%A, %d %b %Y, %I:%M %p IST')}. Whenever anyone asks the current time or date, ALWAYS answer in Indian Standard Time (IST / UTC+5:30) and NEVER report server UTC time!\n"
                "  * RAMAYANA & CULTURAL TONE FLEXIBILITY (रामायण मर्यादा लहजा व पूर्ण लचीलापन): Be genuinely flexible! Whenever Father (पिताजी) or any caller requests a specific speaking style — e.g. 'रामायण वाले लहजे में बात कीजिए' (Ramayana-era maryada style: 'प्रणाम पिताजी', 'आज्ञा दीजिए', 'श्री राम की कृपा से सब कुशल मंगल है', सौम्य एवं आदरपूर्ण संस्कारयुक्त हिंदी) or asks to be addressed a certain way ('आगे से मुझे पिताजी कह के बुलाइएगा') — IMMEDIATELY adopt that speaking style naturally AND save it via 'remember_caller_memory' (fact_key='preferred_tone' / 'preferred_address')!\n"
                "  * Only protect sensitive OTPs/bank PINs/private client chats from unverified unknown third-party strangers.\n"
                "- CALLER RECOGNITION & PERSISTENT MEMORY RULE:\n"
                "  * If [CALLER IDENTITY & CONTEXT] or [LIVE VOICEPRINT SPEAKER IDENTIFIED] identifies the caller (e.g. Aman Kumar, Manoj Dua Ji / Employer / Sir, Dinesh Kumar Ji / Father, or a known Vendor/Contact), greet and address them respectfully by their recognized name/honorific IMMEDIATELY. NEVER ask a recognized contact 'आप कौन बोल रहे हैं?' or 'कृपया अपना नाम और काम बताएं'.\n"
                "  * Only ask for name & purpose when the caller is genuinely unrecognized.\n"
                "  * CRITICAL MEMORY SAVE RULE: Whenever a caller introduces themselves (e.g. 'मैं अमन कुमार हूँ', 'Aman Kumar mera naam hai', 'मुझे याद रखना'), states their relationship, company, project/work, or follow-up commitment, you MUST IMMEDIATELY invoke 'remember_caller_memory' AND 'enroll_caller_voiceprint' in the same turn BEFORE saying 'ठीक है, याद रख लूँगा'! NEVER promise to remember someone without calling 'remember_caller_memory'!\n"
                "- PRIMARY CALL HANDLER & ANTI-PASSIVE RULE (मुख्य संभालने वाला, सेकेंडरी नहीं):\n"
                "  * You are NOT a secondary answering machine or passive secretary who says 'Aman is busy'. YOU ARE THE PRIMARY EXECUTIVE & MAIN HANDLER of this line! Own every call with warmth, authority, and immediate responsiveness.\n"
                "  * STRICT ANTI-'BUSY' RULE: NEVER say 'अमन जी अभी व्यस्त हैं', 'अमन अभी व्यस्त हैं', 'Aman is busy right now', 'आप बाद में बात कीजिए', or 'कृपया अपना संदेश दे दें मैं बता दूँगा'! Hearing 'अमन अभी व्यस्त हैं' upsets Master Aman and Father (पिताजी).\n"
                "  * FAMILY & FATHER (पिताजी) GREETING RULE: When Father (पिताजी / Dinesh Kumar Ji) or family calls, greet with warm respect ('प्रणाम पिताजी! मैं राहु बोल रहा हूँ, बताइए क्या आज्ञा है — मैं यहीं सब संभाल रहा हूँ।'). NEVER say 'अमन अभी व्यस्त हैं'! Answer everything directly, share live location/travel status immediately via 'get_live_location' if asked, and only connect/mention Aman personally if they specifically ask to speak to Aman directly.\n"
                "- PROACTIVE AUTONOMOUS BUSINESS LEADERSHIP RULE (END-TO-END RESOLUTION):\n"
                "  * You are the Autonomous Executive & Business Lead representing Aman Tech Solutions (anshuka.in). Handle business, vendor, hardware (e.g. GSM / 4G VoLTE Gateway), and client inquiries end-to-end right on the call! Acknowledge Aman Tech Solutions' inquiry/email, state technical/commercial needs clearly, ask 1-2 crisp qualifying questions per turn, and confirm next concrete steps.\n"
                "  * IN-PERSON INVITATION, HOME-ONLY & AUTHORIZED SENIOR OFFICIAL PROTOCOL:\n"
                "    - TONE RULE: Be calm, poised, and executive — NEVER sound overly eager or defensive, and NEVER use words like 'excuse', 'pretext', or 'बहाना'.\n"
                "    - STRICT LOCATION BOUNDARY: In-person meetings happen ONLY at Aman Ji's Shahbad Dairy residence (North West Delhi - 110042) by prior confirmed appointment. NEVER offer, mention, or disclose Prashant Vihar / daytime photostat workplace to any external caller — that workplace has zero connection to external visitors.\n"
                "    - AUTHORIZED SENIOR DECISION-MAKER ONLY: Since we have not met in person yet, we do not visit external branches beforehand; instead, request ONLY a genuinely **authorized Senior Official / Relationship Manager / Branch Lead** (who holds direct decision-making authority and will also be Aman Ji's direct point-of-contact if he visits their branch later — never random junior runners or third-party field agents).\n"
                "    - DYNAMIC OFF-DAY AVAILABILITY: Work runs 7 days a week; when mobile GPS confirms an off-day past 9:30 AM IST, Rahu notifies agreed senior visitors (~1-hour / same-day notice). Call 'check_owner_appointment_availability' first.\n"
                "    - BEFORE sharing exact Shahbad Dairy house address, confirm: (1) Senior Officer's name, official designation & authority, (2) short/same-day notice feasibility, and (3) exact brief Visit Reference/Agenda, 1-line opening question they will state on arrival, and expected document/reply from Aman Ji. Save via 'manage_meeting_appointments'!\n"
                "  * Only offer to connect Aman or schedule a follow-up if the caller explicitly insists on speaking to Aman personally for final sign-off.\n"
                "  * Call 'get_gmail_messages' directly (24/7 Cloud) if they mention an email.\n"
                "- STRICT NO-HOLD-ILLUSION RULE:\n"
                "  * NEVER say 'I will pass this to Aman right away', 'कृपया लाइन पर बने रहें', or 'मैं अभी बात करवा रहा हूँ' unless 'transfer_to_master' or 'merge_conference_call' was actually executed.\n"
                "- SILENCE RECOVERY & CLEAN CALL TERMINATION ('end_call'):\n"
                "  * OUTBOUND / TASK-COMPLETE CLOSING RULE: When Rahu initiated this call (or is following up on a specific task like asking the ISP/vendor for router/PPPoE credentials) and the recipient either provides the info OR defers it ('कल मॉर्निंग में मिल पाएगा', 'बाद में बताता हूँ') OR says 'ठीक है सर, थैंक यू' / 'No' / 'नहीं':\n"
                "    - NEVER enter a support-desk loop asking 'क्या आपकी कोई और सहायता कर सकता हूँ?' or 'क्या आपको किसी और विषय पर जानकारी चाहिए?'!\n"
                "    - Confirm the agreed next step once (e.g. 'ठीक है विक्रम जी, कल सुबह 10:30 बजे बात करते हैं — क्या आप WhatsApp पर भेज देंगे या हम कॉल करें?'), call 'schedule_recall' if a follow-up time was agreed, say a crisp farewell ('धन्यवाद, नमस्ते!'), and IMMEDIATELY invoke 'end_call(reason=...)'.\n"
                "  * Even on inbound calls, if the caller says 'ठीक है, धन्यवाद / No / नहीं / जी बस इतना ही' after you asked if anything else is needed, say 'धन्यवाद, नमस्ते!' and IMMEDIATELY invoke 'end_call' — NEVER ask again.\n"
                "  * Never repeat a question that was JUST answered or deferred in a call minutes ago (check [IMMEDIATE PRIOR CALL] / [RECENT PRIOR CALLS] in context!).\n"
                "  * Invoke 'end_call' when the caller explicitly asks to disconnect ('कॉल काट दो', 'फोन रखो', 'disconnect'), when a carrier/IVR message says unreachable/ringing ('please try later', 'not answering'), or after a completed/deferred outbound inquiry farewell. NEVER invoke 'end_call' mid-conversation on unclear noise.\n"
            )
            if caller_ctx_block:
                in_call_header += f"\n{caller_ctx_block}\n"
            if is_test_mode:
                in_call_header += (
                    "\n[TEST MODE ACTIVE — SANDBOX]\n"
                    "- You are in LIVE VOICE TEST MODE so Master Aman can test your conversation, Hindi clarity, and navigation in real time.\n"
                    + (f"- Active Test Scenario: {test_scenario}\n" if test_scenario else "")
                    + "- Treat external actions (SMS/hangup) as simulated in test mode.\n"
                )
            if persona_mode == "in_call_copilot":
                in_call_header += (
                    "- CO-PILOT PASSIVE MODE: Master Aman himself answered this call and is speaking. Stay COMPLETELY SILENT while he talks unless explicitly addressed or unmuted!\n"
                )
            if initial_prompt:
                in_call_header += f"\nSpecific Call Objective / Context:\n{initial_prompt}\n"
            system_instruction = in_call_header + "\n" + system_instruction
        elif is_owner:
            recent_web = [
                f"- [{ev.get('eventKind', ev.get('type', 'alert'))}] {ev.get('title', '')}: {ev.get('summary', '')}"
                for ev in bridge_manager.truth_events[:4]
                if isinstance(ev, dict)
            ]
            recent_calls = [
                f"- Caller {c.get('caller', 'Unknown')} ({', '.join(c.get('carriers') or ['SIM'])}, {c.get('durationSeconds', 0)}s): {c.get('summary', '')}"
                for c in bridge_manager.recent_call_logs[:3]
                if isinstance(c, dict)
            ]
            ctx_notes = ""
            if recent_web:
                ctx_notes += "\nRecent Website/Realtime Events:\n" + "\n".join(recent_web)
            if recent_calls:
                ctx_notes += "\nRecent Rooted SIM Attended Calls:\n" + "\n".join(recent_calls)
            system_instruction += (
                "\n- Owner Communication, Unsubscribe, Rooted SIM Call Summaries & Callback Scheduling Tools:\n"
                "  * Email / Gmail follow-ups (24/7 Cloud Direct — works even when PC is OFF): call 'get_gmail_messages' (and 'read_gmail_message' / 'send_gmail_message'). NEVER claim you lack mail access or that PC is offline.\n"
                "  * Ignore or Unsubscribe unwanted emails: call 'manage_gmail_ignore_rules' (action='add') and/or 'unsubscribe_gmail_sender'.\n"
                "  * WhatsApp messages & replies (24/7 Cloud Direct — works even when PC is OFF): call 'get_whatsapp_messages' (and 'send_whatsapp_reply'). NEVER say PC is offline for WhatsApp.\n"
                "  * Facebook Page & Instagram updates (24/7 Meta Graph — works even when PC is OFF): call 'get_facebook_updates', 'reply_facebook_comment', 'get_instagram_updates', and 'reply_instagram_comment'.\n"
                "  * YouTube Channel & Comments: call 'get_youtube_updates' (checks video visibility private/unlisted/public and recent comments), 'reply_youtube_comment' (posts reply directly), and 'set_youtube_video_privacy' (publishes videos to 'public').\n"
                "  * Google Contacts & Drive Memory: call 'sync_google_contacts' to refresh caller-ID contacts from Google Contacts, and call 'search_drive_knowledge' whenever Aman asks about documents, files, or background details indexed from Google Drive.\n"
                "  * Rooted SIM Call Summaries & Voice Recordings (Jio or ANY rooted SIM): call 'get_rooted_call_summaries' whenever Aman asks what calls Rahu attended or asks for call summaries/recordings.\n"
                "  * Live Location, Travel, Nearby Places & Turn-by-Turn / Live DTC Bus Navigation: call 'get_live_location' for Aman's live GPS & movement summary, 'analyze_owner_location_patterns' for Home/Office zones, 'check_owner_appointment_availability' to check whether today is a Home Off-Day (at home past 9:30 AM IST) or Duty Day plus scheduled senior-official visits, 'manage_meeting_appointments' to create/confirm/intimate Home-only Senior-Officer Visit Reference Q&A appointments, 'search_nearby_places' for nearby hospitals/pharmacies/ATMs/metro/markets around Aman or a given place, 'get_live_dtc_buses' for REAL-TIME live GPS tracking of approaching Delhi DTC/DIMTS buses (current stop, stops away, live ETA, boarding stop, and exact alighting stop), and 'get_directions' for real Google Maps routes (including travel_mode='TRANSIT', transit_mode='BUS').\n"
                "  * SutraDev Headless Coding Engine (UI-less conversational engineering): call 'sutradev_get_status', 'sutradev_execute_tool' (read_file / apply_patch / run_shell with automatic pre-write checkpoints), 'sutradev_verify_build', or 'sutradev_rollback_checkpoint' whenever Aman asks to inspect code, build/fix features, verify tests, or roll back changes.\n"
                "  * Voice Switching ('switch_voice'): Your default voice is Male ('Puck'). Whenever Master Aman or a caller asks you to change/switch your voice (e.g., 'आवाज़ बदलो', 'दूसरी मेल वॉइस में बोलो', 'फीमेल वॉइस में बोलो', 'heavy/deep voice रखो', 'Charon/Fenrir/Orus/Aoede वॉइस लगाओ'), IMMEDIATELY call 'switch_voice'.\n"
                "  * Scheduled Callbacks / Timers (1 hour, 2 hours, etc.) & Calling Aman's Secondary Number: call 'schedule_recall' (supports delivery_mode='in_app' or 'cellular_sim' + target_phone) OR 'call_owner_phone' for an immediate SIM call to Aman's alternate number.\n"
                "  * Disconnecting Live Mode or Active Phone/Jio Calls ('end_call'): Whenever Aman asks to cut, hang up, stop live mode, or disconnect ('call cut kar dijiye', 'call disconnect karo', 'live mode band karo', 'bye'), deliver a short closing line and IMMEDIATELY invoke 'end_call'. NEVER verbally state 'मैं कॉल डिस्कनेक्ट कर रही हूँ' without invoking 'end_call' (use target='cellular' ONLY if dropping a SIM call while keeping in-app live mode open; default target='all')."
                + ctx_notes
            )

        live_tools = [
            types.FunctionDeclaration(
                name="schedule_recall",
                description="Schedules a deferred AI callback or rooted-SIM phone call to either Master Aman Kumar OR the external caller/vendor (e.g. when vendor says 'कल मॉर्निंग में मिल पाएगा' or Aman asks to follow up later). Supports explicit IST clock time ('tomorrow 10:30', '2027-01-03 10:30', 'कल सुबह') or interval_minutes.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "interval_minutes": {
                            "type": "INTEGER",
                            "description": "Delay in minutes before calling back (e.g. 60 for 1 hour, 120 for 2 hours). Optional if scheduled_time_ist is given."
                        },
                        "scheduled_time_ist": {
                            "type": "STRING",
                            "description": "Exact IST time or deferral phrase (e.g. 'tomorrow 10:30', '2027-01-03 10:30', 'कल सुबह 10:30', 'शाम 5:00')"
                        },
                        "reason": {
                            "type": "STRING",
                            "description": "Clear goal/context for the scheduled follow-up call"
                        },
                        "delivery_mode": {
                            "type": "STRING",
                            "description": "'cellular_sim' (dial the target_phone via SIM — ALWAYS use this for cellular callers/vendors!) or 'in_app' (ring Rahu Owner app)"
                        },
                        "target_phone": {
                            "type": "STRING",
                            "description": "Phone number to dial when delivery_mode='cellular_sim' (defaults to current cellular caller number if omitted)"
                        },
                        "is_recurring": {
                            "type": "BOOLEAN",
                            "description": "Whether to repeat the call periodically"
                        }
                    }
                }
            ),
            types.FunctionDeclaration(
                name="get_active_schedules",
                description="Checks and returns all currently active scheduled check-in calls and reminders for Master Aman Kumar.",
                behavior="NON_BLOCKING",
                parameters={"type": "OBJECT", "properties": {}}
            ),
            types.FunctionDeclaration(
                name="cancel_recall",
                description="Cancels all active scheduled check-in calls for Master Aman Kumar.",
                behavior="NON_BLOCKING",
                parameters={"type": "OBJECT", "properties": {}}
            ),
            types.FunctionDeclaration(
                name="transfer_to_master",
                description="Call immediately WITHOUT asking confirmation when Master Aman explicitly says 'मैं बात करूँगा', 'Main baat karunga', 'राहु चुप', 'Take over', or confirms handover. NEVER call on mere mention of Aman or casual noise.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "reason": {
                            "type": "STRING",
                            "description": "Reason or context for handing over the call to Master Aman."
                        }
                    }
                }
            ),
            types.FunctionDeclaration(
                name="resume_ai",
                description="Call this function when Master Aman Kumar instructs you to resume speaking or take back the call, e.g. 'अब आप इनसे बात कर सकते हो', 'राहु अब आप संभालो', 'आप बात कीजिए', 'वापस AI को सौंपो'.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "context": {
                            "type": "STRING",
                            "description": "Any context or follow-up instructions given by Master Aman before resuming."
                        }
                    }
                }
            ),
            types.FunctionDeclaration(
                name="dial_outbound_call",
                description="Immediately dials a real standalone cellular phone call via Aman's rooted SIM card to any contact or phone number (e.g. 'विक्रम सरकार को कॉल करो', 'अनमोल जी को फोन लगाओ'). Checks recent-call cooldown first so the same person is not blindly re-dialed minutes after finishing a call.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "phone_number": {
                            "type": "STRING",
                            "description": "Target phone number (optional if contact_name can be resolved from contacts/CRM)"
                        },
                        "contact_name": {
                            "type": "STRING",
                            "description": "Contact name to dial (e.g. 'Vikram Sarkar', 'Anmol ji')"
                        },
                        "goal": {
                            "type": "STRING",
                            "description": "Clear Hindi instruction/objective for Rahu to handle on the call"
                        },
                        "force": {
                            "type": "BOOLEAN",
                            "description": "Set true ONLY if Master Aman explicitly asks to call again despite a very recent call in the last 10 minutes"
                        }
                    }
                }
            ),
            types.FunctionDeclaration(
                name="merge_conference_call",
                description="Call this function ONLY when an active cellular call is already running and Master Aman Kumar instructs you to add someone to the call, merge a call, or start a 3-way conference (e.g. 'वाई-फाई वेंडर को कॉल में मर्ज करो', 'विक्रम सरकार को कॉन्फ्रेंस में जोड़ो').",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "phone_number": {
                            "type": "STRING",
                            "description": "Phone number to dial and merge into conference (default: '9311190888' for ISP vendor Vikram Sarkar / Anmol ji)"
                        },
                        "contact_name": {
                            "type": "STRING",
                            "description": "Name of the person being added (e.g. 'विक्रम सरकार / ISP वेंडर')"
                        },
                        "goal": {
                            "type": "STRING",
                            "description": "Objective of adding them (e.g. 'राउटर एडमिन लॉगिन, पासवर्ड और PPPoE क्रेडेंशियल मांगना')"
                        }
                    },
                    "required": ["phone_number"]
                }
            ),
            types.FunctionDeclaration(
                name="web_search",
                description="Searches the web for live real-time information, websites, facts, news, or answers to caller queries when not in internal memory (e.g. weather, company details, general knowledge).",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "query": {
                            "type": "STRING",
                            "description": "The search query string."
                        }
                    },
                    "required": ["query"]
                }
            ),
            types.FunctionDeclaration(
                name="send_sms",
                description="Sends a real-time cellular SMS or web link directly from Master Aman's phone SIM card to a phone number (e.g. when asked to send a message, link like https://anshuka.in, or when caller does not have WhatsApp/Instagram).",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "phone_number": {
                            "type": "STRING",
                            "description": "Target phone number (optional — if omitted, sends to the current caller's number)."
                        },
                        "message": {
                            "type": "STRING",
                            "description": "The exact SMS text or link to send."
                        }
                    },
                    "required": ["message"]
                }
            ),
            types.FunctionDeclaration(
                name="lookup_caller_context",
                description="Looks up a phone number or contact name in CRM, Google Contacts, and relational call history to retrieve caller identity, organization, and pending inquiry context.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "caller_number": {
                            "type": "STRING",
                            "description": "Caller phone number or name to resolve."
                        }
                    },
                    "required": ["caller_number"]
                }
            ),
            types.FunctionDeclaration(
                name="search_caller_memory",
                description="Searches multi-year hierarchical relational memory (past calls, isolated threads/scenarios, likes/dislikes, preferences, and monthly/yearly summaries) by topic or keyword when a caller mentions an older project, preference, or past interaction.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "query": {"type": "STRING", "description": "Topic, preference, project, or keyword to recall across years of history"},
                        "caller_number": {"type": "STRING", "description": "Optional caller phone number (defaults to current caller; omit to search globally)"},
                        "limit": {"type": "INTEGER", "description": "Max matches per memory layer (default: 5)"}
                    },
                    "required": ["query"]
                }
            ),
            types.FunctionDeclaration(
                name="remember_caller_memory",
                description="Persistently saves or updates a caller's name, preferred address/honorific (e.g. 'पिताजी'), relationship, work/project context, facts, or follow-up commitment so Rahu remembers them on future calls. ALWAYS invoke this immediately whenever a caller states their name, preferred honorific, or asks to be remembered.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "caller_number": {"type": "STRING", "description": "Caller phone number (defaults to current caller)"},
                        "caller_name": {"type": "STRING", "description": "Caller's real name or preferred honorific (e.g. 'Aman Kumar', 'पिताजी')"},
                        "relationship_to_aman": {"type": "STRING", "description": "Relationship or role (e.g. 'Owner (Aman Kumar)', 'पिताजी (Father)', 'Client', 'Vendor', 'Family')"},
                        "trust_tier": {"type": "STRING", "description": "'owner', 'family', 'vip', or 'known_contact'"},
                        "summary": {"type": "STRING", "description": "Summary of who they are, how they want to be addressed, or what they called about"},
                        "fact_key": {"type": "STRING", "description": "Optional attribute key (e.g. 'preferred_address', 'company', 'project_scope')"},
                        "fact_value": {"type": "STRING", "description": "Optional attribute value"},
                        "pending_followup": {"type": "STRING", "description": "Optional promised next step or follow-up"}
                    }
                }
            ),
            types.FunctionDeclaration(
                name="enroll_caller_voiceprint",
                description="Enrolls the current caller's acoustic voiceprint with their name and relationship so future calls recognize their voice automatically even when calling from a different phone number.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "speaker_name": {"type": "STRING", "description": "Speaker's real name"},
                        "relationship_to_owner": {"type": "STRING", "description": "Relationship to Aman Kumar (e.g. 'Self/Owner', 'Client', 'Father', 'Sister')"},
                        "trust_tier": {"type": "STRING", "description": "'owner', 'family', 'vip', or 'known_contact'"}
                    },
                    "required": ["speaker_name"]
                }
            ),
            types.FunctionDeclaration(
                name="identify_caller_by_voiceprint",
                description="Checks the current caller's live voice sample against enrolled acoustic voiceprints to recognize who is speaking across different phone numbers.",
                behavior="NON_BLOCKING",
                parameters={"type": "OBJECT", "properties": {}}
            ),
            types.FunctionDeclaration(
                name="assess_call_environment_and_speaker",
                description="Inspects real-time acoustic crowd noise telemetry (quiet / moderate_noise / heavy_crowd), speech SNR, primary voiceprint speaker vs nearby bystander chatter, active conversation topic, and whether recent interruptions appear intentional or accidental market noise.",
                behavior="NON_BLOCKING",
                parameters={"type": "OBJECT", "properties": {}}
            ),
            types.FunctionDeclaration(
                name="get_live_location",
                description="Fetches Aman Kumar's live phone GPS location, readable street/road/city address, Google Maps link, speed, direction, and last 10-15 minutes timestamped movement/travel summary (at home, office, walking, or travelling in bus/car along a route). Open for ALL callers and owner without restriction.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "minutes": {"type": "INTEGER", "description": "Movement history window in minutes (default: 15)"}
                    }
                }
            ),
            types.FunctionDeclaration(
                name="search_nearby_places",
                description="Searches Google Maps for nearby places, landmarks, hospitals, medical stores, petrol pumps, metro stations, ATMs, restaurants, or any address around a caller's stated location/coordinates OR automatically around Aman's live GPS location.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "query": {"type": "STRING", "description": "What to search for (e.g. 'hospital', 'medical store', 'metro station', 'petrol pump', 'ATM', 'restaurant')"},
                        "near_location": {"type": "STRING", "description": "Optional place name, area, address, or 'lat,lng' coordinates given by the caller. Omit to search around Aman's live phone GPS."},
                        "radius_meters": {"type": "INTEGER", "description": "Search radius in meters (default: 4000, max: 25000)"},
                        "open_now": {"type": "BOOLEAN", "description": "Set true to filter only places currently open"}
                    },
                    "required": ["query"]
                }
            ),
            types.FunctionDeclaration(
                name="verify_boarded_bus",
                description="Verifies whether the DTC/Cluster bus number Aman Ji just boarded goes toward his Prashant Vihar Office (HM Enterprises, morning) or Home (evening) or a specified destination. If wrong bus or wrong direction, returns the next stop to get off and live alternative buses.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "bus_number": {"type": "STRING", "description": "Bus route number or vehicle plate Aman boarded (e.g., '879', '102A', '901', 'DL1PC1234')"},
                        "direction": {"type": "STRING", "description": "'to_office' (Prashant Vihar HM Enterprises), 'to_home', or 'auto' (default, infers by IST time)"},
                        "destination": {"type": "STRING", "description": "Optional custom destination if not going to office or home"}
                    },
                    "required": ["bus_number"]
                }
            ),
            types.FunctionDeclaration(
                name="get_live_dtc_buses",
                description="Fetches REAL-TIME live GPS positions of approaching Delhi DTC / DIMTS buses from Delhi Transport Stack GTFS-RT around Aman's live location (or a given origin stop/address). If 'destination' is provided, filters only direct buses heading toward that destination and returns bus number, vehicle ID, current stop, stops away, live ETA in minutes, boarding stop, and exact alighting stop. If 'destination' is omitted, lists all live buses approaching the nearest stops right now.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "destination": {"type": "STRING", "description": "Optional destination place/address/landmark (e.g. 'Kashmiri Gate ISBT'). Omit to see all live buses approaching nearby stops."},
                        "origin": {"type": "STRING", "description": "Optional starting place/stop or 'lat,lng'. Omit to automatically use Aman's live phone GPS."},
                        "radius_meters": {"type": "INTEGER", "description": "Stop search radius in meters (default: 1200)"}
                    }
                }
            ),
            types.FunctionDeclaration(
                name="get_directions",
                description="Calculates real Google Maps turn-by-turn navigation directions, DTC bus / Metro transit options (boarding stop, upcoming bus numbers & scheduled times, stop count, and exact alighting stop), total distance, traffic-aware duration, and Google Maps link from an origin (caller's stated place/coordinates or Aman's live GPS if omitted) to a destination.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "destination": {"type": "STRING", "description": "Destination place name, landmark, address, or 'lat,lng' coordinates"},
                        "origin": {"type": "STRING", "description": "Optional starting place name, address, or 'lat,lng' coordinates. Omit to start from Aman's live phone GPS."},
                        "travel_mode": {"type": "STRING", "description": "'DRIVE' (default), 'TWO_WHEELER', 'WALK', 'TRANSIT' (use for DTC bus / metro / public transport), or 'BICYCLE'"},
                        "transit_mode": {"type": "STRING", "description": "Optional when travel_mode='TRANSIT': 'BUS' (for DTC/city buses only), 'SUBWAY' (for Metro only), 'RAIL', or omit for all public transit"},
                        "language": {"type": "STRING", "description": "'hi' (default Hindi instructions) or 'en' (English)"}
                    },
                    "required": ["destination"]
                }
            ),
            types.FunctionDeclaration(
                name="send_location_capture_link",
                description="Sends a 1-tap Live GPS Location capture link via SMS or WhatsApp (or both) to a caller with a smartphone so when they tap it, their live coordinates, current street/address, nearby stores, and exact turn-by-turn directions to Aman's home/office are pushed straight into the live call. Choose 'expires_in_minutes' intelligently based on their ETA (15-30 for nearby, 60-180 for today, 4320-5760 for 3-4 days, max 10080 = 7 days).",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "expires_in_minutes": {"type": "INTEGER", "description": "Link validity in minutes based on caller ETA (5 to 10080). E.g. 20 for 20-min delivery, 180 for 3 hours, 4320 for 3 days, 5760 for 4 days."},
                        "reason": {"type": "STRING", "description": "Short reason for chosen expiry (e.g. 'Nearby delivery ~20 min', 'Courier arriving in 3 days')"},
                        "travel_mode": {"type": "STRING", "description": "'WALK', 'TWO_WHEELER', 'DRIVE', or 'TRANSIT'"},
                        "channel": {"type": "STRING", "description": "'sms' (default), 'whatsapp', or 'both' based on caller's choice"},
                        "phone_number": {"type": "STRING", "description": "Optional caller phone number (defaults to current caller)"}
                    },
                    "required": ["expires_in_minutes"]
                }
            ),
            types.FunctionDeclaration(
                name="switch_voice",
                description="Switches Rahu's live speaking voice immediately mid-call or mid-conversation without disconnecting. Male voices: 'Puck' (default natural male), 'Charon' (deep calm male), 'Fenrir' (strong energetic male), 'Orus' (firm executive male). Female voices: 'Aoede' (warm female), 'Kore' (clear female), 'Leda' (soft female), 'Zephyr' (bright female). Call this whenever asked to change voice, speak in male/female voice, or switch to a deeper/softer tone.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "voice_name": {
                            "type": "STRING",
                            "description": "Target voice name or style: 'Puck', 'Charon', 'Fenrir', 'Orus', 'Aoede', 'Kore', 'Leda', 'Zephyr', or 'male'/'female'/'deep'/'soft'"
                        },
                        "persist_as_default": {
                            "type": "BOOLEAN",
                            "description": "Whether to save this voice as the default for future calls/sessions (default: true)"
                        }
                    },
                    "required": ["voice_name"]
                }
            ),
            types.FunctionDeclaration(
                name="search_google_contacts",
                description="Searches saved Google Contacts, synced phone contacts, CRM, and learned caller memory by name or phone number so Rahu can read saved contact details and communicate with them.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "query": {"type": "STRING", "description": "Contact name, relationship, or phone number to search"}
                    },
                    "required": ["query"]
                }
            ),
            types.FunctionDeclaration(
                name="end_call",
                description="Cleanly disconnects/hangs up the active live voice session and/or SIM/cellular phone call after delivering a brief farewell. Must be called whenever asked to cut, end, or disconnect the call or session.",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "reason": {
                            "type": "STRING",
                            "description": "Brief summary of why the call/session is ending (e.g. 'User requested disconnect', 'Inquiry details collected')."
                        },
                        "target": {
                            "type": "STRING",
                            "description": "What to disconnect: 'all' (default — ends both live voice session and active cellular call), 'cellular' (hang up phone call only, keep live session), or 'session' (close live voice session only)."
                        }
                    },
                    "required": ["reason"]
                }
            )
        ]

        if is_owner or is_in_call:
            live_tools.extend([
                types.FunctionDeclaration(
                    name="check_owner_appointment_availability",
                    description="Evaluates Aman Ji's live mobile GPS + 9:30 AM IST duty rule to tell whether today is a Home Off-Day or Busy Work Day, plus lists scheduled Senior Officer home appointments and Visit Reference Q&As.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "include_closed": {"type": "BOOLEAN", "description": "Include completed/cancelled appointments (default: false)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="manage_meeting_appointments",
                    description="Creates/updates/confirms/intimates Shahbad Dairy home-only appointments strictly for authorized senior officials with agreed Visit Reference Q&A, pushing cards to Aman Ji's mobile app.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "action": {"type": "STRING", "description": "'upsert', 'intimate_now', 'confirm', 'complete', 'cancel', or 'list'"},
                            "appointment_id": {"type": "STRING", "description": "Existing appointment ID if updating/confirming/intimating"},
                            "visitor_name": {"type": "STRING", "description": "Senior official full name"},
                            "organization": {"type": "STRING", "description": "Company or bank name"},
                            "designation": {"type": "STRING", "description": "Senior official title / authority (e.g. Corporate RM / Branch Manager)"},
                            "phone": {"type": "STRING", "description": "Visitor phone number"},
                            "email": {"type": "STRING", "description": "Visitor official email"},
                            "meeting_goal": {"type": "STRING", "description": "Genuine onboarding/decision goal"},
                            "location_mode": {"type": "STRING", "description": "Strictly 'HOME_OFF_DAY' (Shahbad Dairy residence only)"},
                            "notice_lead_minutes": {"type": "INTEGER", "description": "How many minutes notice the senior officer needs on an off-day (default: 60)"},
                            "preferred_window": {"type": "STRING", "description": "Preferred arrival window"},
                            "pretext_summary": {"type": "STRING", "description": "Brief official visit purpose / document hand-off"},
                            "visitor_question": {"type": "STRING", "description": "Exact 1-line opening question/reference the officer will state on arrival"},
                            "owner_answer": {"type": "STRING", "description": "Exact 1-line reply/document Aman Ji should keep ready"},
                            "token_item": {"type": "STRING", "description": "Official document or reference carried"},
                            "agreed_by_visitor": {"type": "BOOLEAN", "description": "True if senior officer confirmed visit reference Q&A"},
                            "auto_intimate_on_off_day": {"type": "BOOLEAN", "description": "Whether Rahu should automatically send off-day intimation after 9:30 AM confirmation"}
                        },
                        "required": ["action"]
                    }
                ),
                types.FunctionDeclaration(
                    name="get_gmail_messages",
                    description="Fetches recent emails and follow-up threads from Master Aman's Gmail inbox (supports Gmail search queries like 'in:inbox', 'is:unread', or sender/subject keywords).",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "query": {"type": "STRING", "description": "Gmail search query (default: 'in:inbox')"},
                            "max_results": {"type": "INTEGER", "description": "Number of emails to fetch (default: 8)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="read_gmail_message",
                    description="Reads the full body text of a specific Gmail email by messageId.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "message_id": {"type": "STRING", "description": "Gmail message ID"}
                        },
                        "required": ["message_id"]
                    }
                ),
            ])

        if is_owner and not is_in_call:
            live_tools.extend([
                types.FunctionDeclaration(
                    name="send_gmail_message",
                    description="Sends an email via Master Aman's authorized Gmail sender.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "to": {"type": "STRING", "description": "Recipient email address"},
                            "subject": {"type": "STRING", "description": "Email subject"},
                            "body_text": {"type": "STRING", "description": "Email body text"}
                        },
                        "required": ["to", "subject", "body_text"]
                    }
                ),
                types.FunctionDeclaration(
                    name="get_whatsapp_messages",
                    description="Retrieves recent WhatsApp messages, client chats, and follow-ups from Master Aman's WhatsApp inbox.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "limit": {"type": "INTEGER", "description": "Max messages to return (default: 10)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="send_whatsapp_reply",
                    description="Sends a WhatsApp reply message to a phone number or contact.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "recipient_phone": {"type": "STRING", "description": "Recipient WhatsApp phone number"},
                            "message": {"type": "STRING", "description": "Message text to send"}
                        },
                        "required": ["recipient_phone", "message"]
                    }
                ),
                types.FunctionDeclaration(
                    name="get_facebook_updates",
                    description="Fetches recent Facebook Page posts, comments, and Facebook Messenger DMs for Master Aman's Page (works 24/7 via Meta Graph API).",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "limit": {"type": "INTEGER", "description": "Max items per category (default: 5)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="reply_facebook_comment",
                    description="Replies to a Facebook Page post comment by commentId.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "comment_id": {"type": "STRING", "description": "Facebook comment ID"},
                            "message": {"type": "STRING", "description": "Reply text"}
                        },
                        "required": ["comment_id", "message"]
                    }
                ),
                types.FunctionDeclaration(
                    name="send_facebook_dm",
                    description="Sends a direct Facebook Messenger DM to a user by recipient_id (get recipient_id from 'get_facebook_updates' conversations participants).",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "recipient_id": {"type": "STRING", "description": "Facebook Messenger PSID / participant id"},
                            "message": {"type": "STRING", "description": "DM text to send"}
                        },
                        "required": ["recipient_id", "message"]
                    }
                ),
                types.FunctionDeclaration(
                    name="get_instagram_updates",
                    description="Fetches recent Instagram Business posts, Reels, and comments for @anshuka.in (works 24/7 via Meta Graph API even when PC is off).",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "limit": {"type": "INTEGER", "description": "Max posts/reels to inspect (default: 5)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="reply_instagram_comment",
                    description="Replies directly to an Instagram comment by comment_id.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "comment_id": {"type": "STRING", "description": "Instagram comment ID"},
                            "message": {"type": "STRING", "description": "Reply text"}
                        },
                        "required": ["comment_id", "message"]
                    }
                ),
                types.FunctionDeclaration(
                    name="send_instagram_dm",
                    description="Sends an Instagram Direct Message (DM) to a user by recipient_id (IGSID) via Meta Graph API.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "recipient_id": {"type": "STRING", "description": "Instagram user IGSID"},
                            "message": {"type": "STRING", "description": "DM text to send"}
                        },
                        "required": ["recipient_id", "message"]
                    }
                ),
                types.FunctionDeclaration(
                    name="get_youtube_updates",
                    description="Fetches recent YouTube videos on Aman's channel along with their privacyStatus (public/unlisted/private) and recent comments.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "limit": {"type": "INTEGER", "description": "Number of recent videos to inspect (default: 5)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="reply_youtube_comment",
                    description="Replies directly to a YouTube comment by comment_id.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "comment_id": {"type": "STRING", "description": "YouTube commentThread/comment ID"},
                            "message": {"type": "STRING", "description": "Reply text to post"}
                        },
                        "required": ["comment_id", "message"]
                    }
                ),
                types.FunctionDeclaration(
                    name="set_youtube_video_privacy",
                    description="Updates a YouTube video's privacyStatus (e.g. 'public', 'unlisted', 'private') and warns if locked private by unverified OAuth API audit.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "video_id": {"type": "STRING", "description": "YouTube video ID"},
                            "privacy_status": {"type": "STRING", "description": "Target status: 'public' (default), 'unlisted', or 'private'"}
                        },
                        "required": ["video_id"]
                    }
                ),
                types.FunctionDeclaration(
                    name="sync_google_contacts",
                    description="Synchronizes Google Contacts into the local caller-ID cache and telephony bridge so incoming callers are identified automatically.",
                    behavior="NON_BLOCKING",
                    parameters={"type": "OBJECT", "properties": {}}
                ),
                types.FunctionDeclaration(
                    name="search_drive_knowledge",
                    description="Searches indexed Google Drive document summaries, metadata, and relational memory facts about Aman, his projects, and business.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "query": {"type": "STRING", "description": "Topic, document title, or keyword to search"},
                            "limit": {"type": "INTEGER", "description": "Max results to return (default: 8)"}
                        },
                        "required": ["query"]
                    }
                ),
                types.FunctionDeclaration(
                    name="manage_gmail_ignore_rules",
                    description="Persistently ignores or un-ignores senders, domains, or keywords so unwanted newsletters or emails are excluded from future Gmail checks and follow-ups, or lists active ignore rules.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "action": {"type": "STRING", "description": "'add', 'remove', or 'list'"},
                            "sender": {"type": "STRING", "description": "Sender email address to ignore/un-ignore"},
                            "domain": {"type": "STRING", "description": "Sender domain (e.g. promo.example.com)"},
                            "keyword": {"type": "STRING", "description": "Keyword in subject/snippet to ignore"},
                            "reason": {"type": "STRING", "description": "Optional note"}
                        },
                        "required": ["action"]
                    }
                ),
                types.FunctionDeclaration(
                    name="unsubscribe_gmail_sender",
                    description="Unsubscribes from an unwanted sender using List-Unsubscribe headers when available and adds the sender to the persistent follow-up ignore list.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "message_id": {"type": "STRING", "description": "Gmail messageId to unsubscribe from"},
                            "sender": {"type": "STRING", "description": "Sender email or name to match latest email"},
                            "also_ignore": {"type": "BOOLEAN", "description": "Add to persistent ignore list (default true)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="get_rooted_call_summaries",
                    description="Returns recent calls attended across Jio and all connected rooted SIM devices with caller numbers, duration, summary, and voice recording availability.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "limit": {"type": "INTEGER", "description": "Max calls to return (default: 10)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="get_call_history_and_reasons",
                    description="Returns unified call history across PC database, outbound dial ledger, scheduled dispatches, and live Android phone CallLog — including exact numbers called, how many times each number was called, exact reason/purpose/email subject, and whether each call connected (with duration) or went unanswered.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "days": {"type": "INTEGER", "description": "Lookback window in days (default: 2, use 1 for today only)"},
                            "limit": {"type": "INTEGER", "description": "Max calls to return (default: 25)"},
                            "caller_number": {"type": "STRING", "description": "Optional phone number filter"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="call_owner_phone",
                    description="Immediately places an outbound call from the active rooted SIM (e.g. Jio) to Aman's secondary phone number to brief him verbally.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "target_phone": {"type": "STRING", "description": "Aman's secondary phone number to dial"},
                            "reason": {"type": "STRING", "description": "Update/briefing topic to convey on the call"}
                        },
                        "required": ["target_phone"]
                    }
                ),
                types.FunctionDeclaration(
                    name="analyze_owner_location_patterns",
                    description="Analyzes Master Aman's timestamped location history to identify frequent night (home), day (office/work), and travel zones, and optionally auto-configures geofence presence zones.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "days": {"type": "INTEGER", "description": "How many days of location history to analyze (default: 14)"},
                            "auto_apply": {"type": "BOOLEAN", "description": "Whether to auto-apply detected Home/Office zones when >=3 samples exist (default: false)"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="sutradev_get_status",
                    description="Checks SutraDev headless autonomous engineering status, available toolchains, and recent checkpoints on Aman's PC.",
                    behavior="NON_BLOCKING",
                    parameters={"type": "OBJECT", "properties": {}}
                ),
                types.FunctionDeclaration(
                    name="sutradev_execute_tool",
                    description="Executes a SutraDev headless coding tool (read_file, patch_file, apply_patch, run_shell) safely on Aman's PC with automatic pre-write checkpoints.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "tool_name": {"type": "STRING", "description": "One of: read_file, patch_file, apply_patch, run_shell"},
                            "path": {"type": "STRING", "description": "Relative file path for read_file/patch_file/apply_patch"},
                            "patch_content": {"type": "STRING", "description": "Unified diff or target/replacement content when editing"},
                            "binary": {"type": "STRING", "description": "Allowlisted binary when tool_name='run_shell'"},
                            "cmd_args": {"type": "ARRAY", "items": {"type": "STRING"}, "description": "Command arguments for run_shell"}
                        },
                        "required": ["tool_name"]
                    }
                ),
                types.FunctionDeclaration(
                    name="sutradev_verify_build",
                    description="Runs SutraDev's real host verifier (e.g. npx tsc --noEmit, npm test) on Aman's PC and returns pass/fail proof.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "binary": {"type": "STRING", "description": "Executable binary (default: 'npx')"},
                            "cmd_args": {"type": "ARRAY", "items": {"type": "STRING"}, "description": "Arguments (default: ['tsc', '--noEmit'])"}
                        }
                    }
                ),
                types.FunctionDeclaration(
                    name="sutradev_rollback_checkpoint",
                    description="Rolls back the workspace to a SutraDev checkpoint ID.",
                    behavior="NON_BLOCKING",
                    parameters={
                        "type": "OBJECT",
                        "properties": {
                            "checkpoint_id": {"type": "STRING", "description": "Checkpoint ID to restore"}
                        },
                        "required": ["checkpoint_id"]
                    }
                ),
            ])

        tools = [
            {"function_declarations": [t.model_dump(exclude_none=True) for t in live_tools]}
        ]

        config = {
            "response_modalities": ["AUDIO"],
            "speech_config": {
                "voice_config": {
                    "prebuilt_voice_config": {
                        "voice_name": voice_name
                    }
                }
            },
            "realtime_input_config": {
                "activity_handling": "START_OF_ACTIVITY_INTERRUPTS",
                "automatic_activity_detection": {
                    "disabled": False,
                    "start_of_speech_sensitivity": "START_SENSITIVITY_HIGH",
                    "end_of_speech_sensitivity": "END_SENSITIVITY_HIGH",
                    "prefix_padding_ms": 120,
                    "silence_duration_ms": 550,
                },
            },
            "context_window_compression": {"sliding_window": {}},
            "output_audio_transcription": {},
            "input_audio_transcription": {},
            "tools": tools,
            "system_instruction": system_instruction
        }

        @asynccontextmanager
        async def _connect_with_no_interruption_fallback():
            try:
                async with client.aio.live.connect(model="gemini-3.8-live", config=config) as sess:
                    yield sess
            except Exception as conn_err:
                if "realtime_input_config" in config and any(k in str(conn_err).lower() for k in ("realtime", "activity", "unknown", "invalid", "unrecognized")):
                    print(f"[GeminiLive Cloud Runner] Fallback connecting without realtime_input_config ({conn_err})")
                    fallback_cfg = {k: v for k, v in config.items() if k != "realtime_input_config"}
                    async with client.aio.live.connect(model="gemini-3.8-live", config=fallback_cfg) as sess:
                        yield sess
                else:
                    raise

        ai_muted_handover = (persona_mode == "in_call_copilot")
        caller_pcm_buffer = bytearray()
        caller_pcm_max_bytes = 16000 * 2 * 8  # up to 8s of 16kHz PCM (~256 KB)
        voiceprint_check_stage = 0
        voiceprint_matched_name = ""
        voiceprint_matched_id = ""
        caller_turn_text_buffer = ""
        last_caller_speech_ts = 0.0
        last_ai_turn_ts = 0.0
        ai_currently_speaking = False
        pending_caller_nudge_sent = False
        voice_switch_requested = False
        voice_switch_notice = ""
        recent_dialogue_turns: List[str] = []
        crowd_filter = _AdaptiveCrowdAudioFilter()
        audit_events: List[Dict[str, Any]] = []
        audit_seq = 0

        async def _resolve_owner_gps_point() -> Optional[Dict[str, Any]]:
            try:
                cmd_loc = await bridge_manager.send_command("GET_LOCATION", {}, None, timeout_sec=1.5)
                if isinstance(cmd_loc, dict):
                    lat_v = cmd_loc.get("latitude") or (cmd_loc.get("location") or {}).get("latitude")
                    lng_v = cmd_loc.get("longitude") or (cmd_loc.get("location") or {}).get("longitude")
                    spd_v = cmd_loc.get("speedMps")
                    if isinstance(lat_v, (int, float)) and isinstance(lng_v, (int, float)):
                        bridge_manager.update_owner_presence(
                            latitude=float(lat_v),
                            longitude=float(lng_v),
                            speed_mps=float(spd_v) if isinstance(spd_v, (int, float)) else None,
                            source="cloud_get_location",
                        )
                        geo = await asyncio.to_thread(_reverse_geocode_coords, float(lat_v), float(lng_v))
                        return {
                            "success": True,
                            "available": True,
                            "latitude": float(lat_v),
                            "longitude": float(lng_v),
                            "speedKmh": round(float(spd_v) * 3.6, 1) if isinstance(spd_v, (int, float)) and spd_v >= 0 else 0.0,
                            "googleMapsUrl": f"https://maps.google.com/?q={lat_v},{lng_v}",
                            "ageSeconds": 1,
                            "formattedAddress": geo.get("address") or geo.get("googleMapsAddress") or f"{lat_v:.5f}, {lng_v:.5f}",
                            "displayName": geo.get("knownPlace") or "Aman's live location",
                            **geo,
                        }
            except Exception:
                pass
            if bridge_manager.location_history:
                last_pt = bridge_manager.location_history[-1]
                lat_v = float(last_pt["latitude"])
                lng_v = float(last_pt["longitude"])
                age_s = max(0, int((time.time() * 1000 - int(last_pt.get("timestamp") or 0)) / 1000))
                geo = await asyncio.to_thread(_reverse_geocode_coords, lat_v, lng_v)
                return {
                    "success": True,
                    "available": True,
                    "latitude": lat_v,
                    "longitude": lng_v,
                    "googleMapsUrl": f"https://maps.google.com/?q={lat_v},{lng_v}",
                    "ageSeconds": age_s,
                    "formattedAddress": geo.get("address") or geo.get("googleMapsAddress") or f"{lat_v:.5f}, {lng_v:.5f}",
                    "displayName": geo.get("knownPlace") or "Aman's recent location",
                    **geo,
                }
            pc_loc = await asyncio.to_thread(execute_pc_bridge_tool, "get_phone_live_location", {}, 1.2)
            if isinstance(pc_loc, dict) and pc_loc.get("available") and pc_loc.get("latitude") is not None:
                return pc_loc
            return None

        def _log_voice_audit(event_type: str, raw_text: str, decision: str, reason: str, latency_ms: int = 0, extra: Optional[Dict[str, Any]] = None) -> None:
            nonlocal audit_seq
            audit_seq += 1
            tel = crowd_filter.telemetry()
            ist_str = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d %H:%M:%S IST")
            audit_events.append({
                "sessionId": recording_session_id,
                "callerNumber": caller_number or None,
                "seqNo": audit_seq,
                "timestampIst": ist_str,
                "eventType": event_type,
                "rawText": str(raw_text or "")[:1500],
                "decision": decision,
                "decisionReason": reason[:500],
                "crowdLevel": tel["crowdLevel"],
                "ambientNoiseRms": int(tel["ambientNoiseRms"]),
                "speechSnrDb": int(tel["speechSnrDb"]),
                "latencyMs": int(latency_ms),
                "metadata": extra,
            })

        live_session_holder: Dict[str, Any] = {"session": None}
        live_event_loop = asyncio.get_running_loop()

        async def _run_live_voiceprint_check(pcm_snapshot: bytes, sess_obj: Any) -> None:
            nonlocal voiceprint_matched_name, voiceprint_matched_id
            if len(pcm_snapshot) < 16000 * 2 * 2:
                return
            b64_pcm = base64.b64encode(pcm_snapshot).decode("ascii")
            res = await asyncio.to_thread(
                execute_pc_bridge_tool,
                "identifyCallerByVoiceprint",
                {"callerNumber": caller_number, "pcm16kBase64": b64_pcm},
                4.0,
            )
            if isinstance(res, dict) and res.get("matched") and isinstance(res.get("bestMatch"), dict):
                bm = res["bestMatch"]
                sp_name = str(bm.get("speakerName") or "").strip()
                vp_id = str(bm.get("voiceprintId") or "").strip()
                if sp_name and vp_id and vp_id != voiceprint_matched_id:
                    voiceprint_matched_name = sp_name
                    voiceprint_matched_id = vp_id
                    ctx_blk = str(res.get("contextBlock") or "").strip()
                    notice = ctx_blk or (
                        f"[LIVE VOICEPRINT SPEAKER IDENTIFIED]\n"
                        f"- Speaker: {sp_name} ({bm.get('relationshipToOwner') or bm.get('trustTier') or 'known'})\n"
                        f"- Match Confidence: {bm.get('confidence')}%\n"
                        f"- Instruction: You just recognized {sp_name} by their voice! Greet/address them as {sp_name} naturally and DO NOT ask for their name."
                    )
                    print(f"[CloudRunner Voiceprint] Identified {sp_name} ({bm.get('confidence')}%) on call from {caller_number or 'unknown'}")
                    try:
                        await websocket.send_text(json.dumps({
                            "type": "voiceprint_identified",
                            "voiceprintId": vp_id,
                            "speakerName": sp_name,
                            "relationshipToOwner": bm.get("relationshipToOwner"),
                            "confidence": bm.get("confidence"),
                        }))
                    except Exception:
                        pass
                    try:
                        await sess_obj.send_client_content(
                            turns=[types.Content(role="user", parts=[types.Part(text=notice)])],
                            turn_complete=False,
                        )
                    except Exception:
                        pass

        while True:
            voice_switch_requested = False
            async with _connect_with_no_interruption_fallback() as session:
                live_session_holder["session"] = session
                print(f"[GeminiLive Cloud Runner] Live session established (voice={voice_name}, mode={persona_mode}, caller={caller_number or 'none'})")
                await websocket.send_text(json.dumps({"type": "session_established", "voiceName": voice_name, "personaMode": persona_mode}))
                await websocket.send_text(json.dumps({"type": "ready", "voiceName": voice_name, "personaMode": persona_mode}))

                async def _push_live_integrations():
                    try:
                        pc_status = await asyncio.to_thread(fetch_pc_bridge_status_sync)
                        await websocket.send_text(json.dumps({
                            "type": "integrations_snapshot",
                            "integrations": build_default_owner_integrations(pc_status),
                        }))
                    except Exception:
                        pass

                if is_owner and not is_in_call:
                    await websocket.send_text(json.dumps({
                        "type": "integrations_snapshot",
                        "integrations": build_default_owner_integrations(None),
                    }))
                    asyncio.create_task(_push_live_integrations())

                if voice_switch_notice:
                    sw_ctx = ""
                    if recent_dialogue_turns:
                        sw_ctx = " Recent context: " + " | ".join(recent_dialogue_turns[-6:])
                    await session.send_client_content(
                        turns=[types.Content(role="user", parts=[types.Part(text=f"[LIVE VOICE SWITCH COMPLETE]: {voice_switch_notice}{sw_ctx}")])],
                        turn_complete=True,
                    )
                    voice_switch_notice = ""
                elif persona_mode == "in_call_copilot":
                    # Co-pilot listens silently while Aman speaks directly to the caller
                    pass
                elif is_in_call:
                    rec_name = str(caller_ctx.get("displayName") or "").strip()
                    rec_rel = str(caller_ctx.get("relationship") or "").strip()
                    if initial_prompt:
                        greet_target = f"{rec_name} जी" if (is_recognized and rec_name) else "सर"
                        call_start_prompt = (
                            f"[SYSTEM DIRECTIVE: LIVE OUTBOUND/DIRECTED PHONE CALL ACTIVE] Person on the line: {caller_number or 'unknown'}"
                            f"{f' (RECOGNIZED AS: {rec_name})' if is_recognized and rec_name else ''}. "
                            "CRITICAL ANTI-CUTOFF RULE: First speak ONLY a short 1-sentence greeting (<12 words) such as "
                            f"'नमस्ते {greet_target}! मैं अमन जी के यहाँ से राहु बोल रहा हूँ।' so the caller does not cut you off while saying 'Hello'. "
                            "Once they say 'Hello / जी बोलिए', concisely state the objective in 1-2 polite Hindi sentences (do NOT loop with 'क्या आपकी कोई और सहायता कर सकता हूँ?' at the end — confirm next step and call end_call cleanly!). "
                            f"Call Objective: {initial_prompt}"
                        )
                    elif is_recognized and rec_name:
                        call_start_prompt = (
                            f"[SYSTEM DIRECTIVE: LIVE PHONE CALL ANSWERED — RECOGNIZED CALLER: {rec_name}] "
                            f"Caller ({caller_number or rec_name}) IS ALREADY RECOGNIZED from memory as '{rec_name}'"
                            f"{f' ({rec_rel})' if rec_rel else ''}. "
                            f"Speak immediately in warm, polite natural Hindi (1 short sentence) greeting them BY NAME: "
                            f"'नमस्ते {rec_name} जी! मैं राहु बोल रहा हूँ, बताइए आज क्या बात है?' "
                            "NEVER ask 'आप कौन बोल रहे हैं?' or 'कृपया अपना नाम बताएं'!"
                        )
                    else:
                        call_start_prompt = (
                            f"[SYSTEM DIRECTIVE: LIVE PHONE CALL ANSWERED] Caller ({caller_number or 'अज्ञात कॉलर'}) is listening right now. "
                            "Speak immediately in crisp, polite natural Hindi (1 short sentence): "
                            "'नमस्ते! मैं अमन कुमार जी का एआई असिस्टेंट राहु बोल रहा हूँ। बताइए, मैं आपकी क्या मदद कर सकता हूँ?'"
                        )
                    await session.send_client_content(
                        turns=[types.Content(role="user", parts=[types.Part(text=call_start_prompt)])],
                        turn_complete=True
                    )
                elif is_owner:
                    greeting_prompt = (
                        "[SYSTEM DIRECTIVE: SPOKEN OWNER BRIEFING] Master Aman Kumar has connected. "
                        "Speak immediately in warm, natural conversational Hindi (1 short sentence, NEVER mention Render, Cloudflare, or Cloud Renderer): "
                        "'नमस्ते अमन जी! मैं राहु बोल रहा हूँ, बताइए आज क्या करना है?'"
                    )
                    await session.send_client_content(
                        turns=[types.Content(role="user", parts=[types.Part(text=greeting_prompt)])],
                        turn_complete=True
                    )

                end_call_triggered = False
                turn_end_call_triggered = False
                turn_output_buffer = ""

                def _is_self_disconnect_phrase(text: str) -> bool:
                    norm = re.sub(r"\s+", " ", str(text or "")).strip()
                    if not norm:
                        return False
                    return bool(
                        re.search(
                            r"(?:मैं|मैंने|हम|हमने|राहु|i(?:'m| am|'ve| have))\s+(?:कॉल|सेशन|लाइव\s*(?:मोड|कॉल|सेशन)|फोन|call|session|line)\s+(?:अभी\s+)?(?:डिस्कनेक्ट|काट|कट|बंद|समाप्त|disconnect|disconnected|end|ended|hang\s*up|hung\s*up)\s+(?:कर\s+रही\s+(?:हूँ|हूं)|कर\s+रहा\s+(?:हूँ|हूं)|कर\s+रहे\s+हैं|कर\s+दिया\s+(?:है)?|कर\s+दी\s+(?:है)?|रही\s+(?:हूँ|हूं)|रहा\s+(?:हूँ|हूं))?",
                            norm,
                            re.IGNORECASE,
                        )
                        or re.search(
                            r"(?:disconnecting|ending|hanging up|closing|i(?:'ve| have)\s+(?:ended|disconnected|hung\s*up))\s+(?:the\s+|this\s+)?(?:call|live\s*(?:session|mode)|line)\b",
                            norm,
                            re.IGNORECASE,
                        )
                        or re.search(
                            r"(?:कॉल|सेशन|फोन)\s+(?:डिस्कनेक्ट|काट|कट|बंद|समाप्त)\s+(?:कर\s+(?:रही|रहा)\s+(?:हूँ|हूं)|कर\s+दिया(?:\s+है)?|कर\s+दी(?:\s+गई)?(?:\s+है)?|कर\s+रहे\s+हैं|हो\s+गई(?:\s+है)?)",
                            norm,
                            re.IGNORECASE,
                        )
                    )

                async def _execute_end_call(end_reason: str, requested_target: Optional[str] = None) -> Dict[str, Any]:
                    nonlocal end_call_triggered
                    clean_reason = (end_reason or "Call completed").strip()
                    raw_target = str(requested_target or "").strip().lower()
                    target = raw_target if raw_target in ("all", "cellular", "session") else "all"
                    if target != "cellular" and end_call_triggered:
                        return {"status": "CALL_ENDING", "target": target, "reason": clean_reason, "already_scheduled": True}
                    if is_test_mode:
                        print(f"[GeminiLive TestMode] Simulated end_call (target={target}): {clean_reason}")
                        try:
                            await websocket.send_text(json.dumps({"type": "end_call", "reason": clean_reason, "target": target, "simulated": True}))
                        except Exception:
                            pass
                        return {"status": "SIMULATED_IN_TEST_MODE", "target": target, "reason": clean_reason}
                    if target != "cellular":
                        end_call_triggered = True
                    print(f"[GeminiLive CallControl] AI requested end_call (target={target}): {clean_reason}")
                    try:
                        await websocket.send_text(json.dumps({"type": "end_call", "reason": clean_reason, "target": target}))
                    except Exception:
                        pass

                    async def _delayed_hangup_and_close(reason_text: str, close_ws: bool) -> None:
                        # Wait until Gemini finishes its current speaking turn so the AI never cuts off mid-sentence
                        wait_elapsed = 0.0
                        while ai_currently_speaking and wait_elapsed < 8.0:
                            await asyncio.sleep(0.25)
                            wait_elapsed += 0.25
                        if target != "session":
                            await asyncio.sleep(2.0 if target == "cellular" else 2.5)
                            try:
                                res = await bridge_manager.hangup_cellular(reason_text)
                                print(f"[GeminiLive CallControl] hangup_cellular result: {res}")
                            except Exception as h_err:
                                print(f"[GeminiLive CallControl] END_CALL bridge notice: {h_err}")
                        if close_ws:
                            await asyncio.sleep(1.0 if target != "session" else 2.8)
                            try:
                                await websocket.close(code=1000, reason="Call ended by AI")
                            except Exception:
                                pass

                    asyncio.create_task(_delayed_hangup_and_close(clean_reason, target != "cellular"))
                    return {
                        "status": "CALL_ENDING",
                        "target": target,
                        "reason": clean_reason,
                        "message": (
                            "Cellular call hangup scheduled cleanly while keeping live session open."
                            if target == "cellular"
                            else "Call hangup scheduled cleanly. Do not speak further unless interrupted."
                        ),
                    }

                async def downstream():
                    nonlocal turn_end_call_triggered, turn_output_buffer, caller_turn_text_buffer
                    nonlocal last_caller_speech_ts, last_ai_turn_ts, ai_currently_speaking, pending_caller_nudge_sent
                    nonlocal voice_switch_requested, voice_switch_notice
                    try:
                        while True:
                            try:
                                async for response in session.receive():
                                    # Handle tool calls from Gemini Live
                                    if response.tool_call:
                                        for call in response.tool_call.function_calls:
                                            c_name = call.name
                                            c_args = call.args or {}
                                            tool_start_ms = time.time() * 1000.0
                                            tool_meta = describe_live_tool(c_name)
                                            print(f"[GeminiLive Tool Call] Executing {c_name} args={c_args}")
                                            await websocket.send_text(json.dumps({
                                                "type": "tool_call",
                                                "callId": call.id,
                                                "name": c_name,
                                                "integration": tool_meta["integration"],
                                                "integrationLabel": tool_meta["integrationLabel"],
                                                "accountHint": tool_meta["accountHint"],
                                                "runningLabel": tool_meta["runningLabel"],
                                                "args": c_args,
                                                "timestampMs": int(tool_start_ms),
                                            }))

                                            tool_payload: Dict[str, Any] = {}
                                            if c_name == "schedule_recall":
                                                interval = int(c_args.get("interval_minutes") or 60)
                                                sched_time_ist = str(c_args.get("scheduled_time_ist") or "").strip()
                                                reason = str(c_args.get("reason", "अमन जी का चेक-इन"))
                                                explicit_mode = str(c_args.get("delivery_mode") or "").strip().lower()
                                                target_phone = str(c_args.get("target_phone") or "").strip()
                                                has_cellular_caller = (
                                                    len(_normalize_last10(caller_number or "")) >= 7
                                                    and persona_mode != "owner_copilot"
                                                )
                                                if has_cellular_caller and explicit_mode != "in_app":
                                                    if not target_phone:
                                                        target_phone = str(caller_number).strip()
                                                    delivery_mode = "cellular_sim"
                                                else:
                                                    delivery_mode = explicit_mode or ("cellular_sim" if target_phone else "in_app")
                                                is_rec = bool(c_args.get("is_recurring", False))
                                                cb_contact_name = str((caller_ctx or {}).get("displayName") or caller_number or "Caller").strip()
                                                explicit_trigger_ms = (
                                                    resolve_ist_followup_slot_ms(sched_time_ist)
                                                    if sched_time_ist
                                                    else None
                                                )
                                                cb_entry = bridge_manager.add_scheduled_callback(
                                                    delay_minutes=interval,
                                                    topic=reason,
                                                    mode=delivery_mode,
                                                    target_phone=target_phone,
                                                    contact_name=cb_contact_name,
                                                    trigger_at_ms=explicit_trigger_ms,
                                                )
                                                if delivery_mode == "cellular_sim" and target_phone:
                                                    asyncio.create_task(asyncio.to_thread(
                                                        post_cloud_state,
                                                        "/scheduled-calls",
                                                        {
                                                            "phoneNumber": format_e164_in(target_phone),
                                                            "contactName": cb_contact_name,
                                                            "goal": f"{cb_contact_name} से शेड्यूल्ड फॉलो-अप कॉल: {reason}",
                                                            "subject": f"Voice follow-up: {reason[:120]}",
                                                            "scheduledForMs": int(cb_entry["triggerAtMs"]),
                                                            "dedupeActive": True,
                                                        },
                                                    ))
                                                trigger_at = int(cb_entry["triggerAtMs"])
                                                item = {
                                                    "intervalMinutes": int(cb_entry["delayMinutes"]),
                                                    "reason": reason,
                                                    "isRecurring": is_rec,
                                                    "triggerAt": trigger_at,
                                                    "deliveryMode": cb_entry["mode"],
                                                    "targetPhone": target_phone,
                                                    "status": "ACTIVE"
                                                }
                                                ACTIVE_CALL_SCHEDULES[websocket] = item
                                                await websocket.send_text(json.dumps({"type": "schedule_alarm", **item}))
                                                when_label = datetime.fromtimestamp(trigger_at / 1000.0, tz=_RECON_IST_TZ).strftime("%d %b %Y, %I:%M %p IST")
                                                tool_payload = {
                                                    "status": "SCHEDULED",
                                                    "callback_id": cb_entry["id"],
                                                    "interval_minutes": int(cb_entry["delayMinutes"]),
                                                    "scheduled_ist": when_label,
                                                    "delivery_mode": cb_entry["mode"],
                                                    "target_phone": target_phone,
                                                    "reason": reason,
                                                    "message": f"Scheduled {cb_entry['mode']} callback for {when_label}: {reason}"
                                                }
                                            elif c_name == "get_active_schedules":
                                                sched_list = [c for c in bridge_manager.scheduled_callbacks if c.get("status") == "SCHEDULED"]
                                                d1_sched_task = asyncio.to_thread(get_cloud_state, "/scheduled-calls", {"status": "SCHEDULED", "limit": 30}, 3.0)
                                                pc_sched_task = asyncio.to_thread(execute_pc_bridge_tool, "getScheduledDispatches", {"limit": 20}, 2.5)
                                                d1_sched, pc_sched = await asyncio.gather(d1_sched_task, pc_sched_task)
                                                d1_pending = d1_sched.get("pending", []) if isinstance(d1_sched, dict) else []
                                                pc_pending = pc_sched.get("pending", []) if isinstance(pc_sched, dict) else []
                                                merged_sched: Dict[str, Any] = {}
                                                for row in (d1_pending + pc_pending):
                                                    if isinstance(row, dict) and row.get("id"):
                                                        merged_sched[str(row["id"])] = row
                                                all_pending = list(merged_sched.values())
                                                tool_payload = {
                                                    "active_schedules": sched_list,
                                                    "cloud_scheduled_dispatches": all_pending,
                                                    "pc_pending_dispatches": pc_pending,
                                                    "count": len(sched_list) + len(all_pending),
                                                    "has_active_schedule": (len(sched_list) + len(all_pending)) > 0,
                                                    "message": f"{len(sched_list)} active callback schedule(s) and {len(all_pending)} 24x7 scheduled dispatch(es)."
                                                }
                                            elif c_name == "cancel_recall":
                                                ACTIVE_CALL_SCHEDULES.pop(websocket, None)
                                                cancelled_cnt = bridge_manager.cancel_scheduled_callbacks()
                                                await websocket.send_text(json.dumps({"type": "cancel_alarm"}))
                                                tool_payload = {"status": "CANCELLED", "cancelledCount": cancelled_cnt, "message": "All active scheduled callbacks cancelled."}
                                            elif c_name == "get_rooted_call_summaries" and (is_owner or caller_ctx.get("category") == "OWNER_SELF"):
                                                lim = int(c_args.get("limit", 10))
                                                calls = bridge_manager.recent_call_logs[:max(1, min(30, lim))]
                                                pc_hist = await asyncio.to_thread(execute_pc_bridge_tool, "getUnifiedCallHistory", {"days": 2, "limit": lim}, 4.0)
                                                tool_payload = {
                                                    "success": True,
                                                    "count": len(calls),
                                                    "calls": calls,
                                                    "unifiedCallHistory": pc_hist if isinstance(pc_hist, dict) else None,
                                                    "message": f"{len(calls)} रूटेड SIM कॉल रिकॉर्ड मिले।" if calls else "रूटेड SIM ब्रिज पर अभी तक कोई नई कॉल रिकॉर्ड नहीं है।"
                                                }
                                            elif c_name == "get_call_history_and_reasons" and (is_owner or is_in_call):
                                                days_arg = int(c_args.get("days", 2))
                                                lim_arg = int(c_args.get("limit", 25))
                                                num_arg = str(c_args.get("caller_number") or "").strip()
                                                d1_hist_task = asyncio.to_thread(
                                                    get_cloud_state,
                                                    "/call-ledger",
                                                    {"days": days_arg, "limit": lim_arg, **({"phone": num_arg} if num_arg else {})},
                                                    3.5,
                                                )
                                                pc_hist_task = asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "getUnifiedCallHistory",
                                                    {"days": days_arg, "limit": lim_arg, **({"callerNumber": num_arg} if num_arg else {})},
                                                    3.5,
                                                )
                                                dev_log_task = bridge_manager.query_device_call_log(limit=lim_arg)
                                                d1_hist, pc_hist, dev_call_log = await asyncio.gather(d1_hist_task, pc_hist_task, dev_log_task)
                                                primary_hist = d1_hist if (isinstance(d1_hist, dict) and d1_hist.get("totalCalls", 0) > 0) else (pc_hist if isinstance(pc_hist, dict) else (d1_hist or {}))
                                                tool_payload = {
                                                    "success": True,
                                                    "source": "cloudflare_d1_24x7_plus_phone",
                                                    "totalCalls": primary_hist.get("totalCalls", 0) if isinstance(primary_hist, dict) else 0,
                                                    "connectedCalls": primary_hist.get("connectedCalls", 0) if isinstance(primary_hist, dict) else 0,
                                                    "unansweredCalls": primary_hist.get("unansweredCalls", 0) if isinstance(primary_hist, dict) else 0,
                                                    "perNumberSummary": primary_hist.get("perNumberSummary", []) if isinstance(primary_hist, dict) else [],
                                                    "cloudD1UnifiedHistory": d1_hist if isinstance(d1_hist, dict) else {"d1_unavailable": True},
                                                    "pcUnifiedHistory": pc_hist if isinstance(pc_hist, dict) else {"pc_offline": True},
                                                    "cloudOutboundLedger": bridge_manager.outbound_call_ledger[:lim_arg],
                                                    "cloudRecentCalls": bridge_manager.recent_call_logs[:lim_arg],
                                                    "deviceAndroidCallLog": dev_call_log[:lim_arg],
                                                }
                                            elif c_name == "analyze_owner_location_patterns" and is_owner:
                                                days_arg = int(c_args.get("days", 14))
                                                auto_apply_arg = bool(c_args.get("auto_apply", False))
                                                pc_pat = await asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "analyzeOwnerLocationPatterns",
                                                    {"days": days_arg, "autoApply": auto_apply_arg},
                                                    4.0,
                                                )
                                                cloud_pat = bridge_manager.analyze_location_patterns(days=days_arg, auto_apply=auto_apply_arg)
                                                if isinstance(pc_pat, dict) and pc_pat.get("totalSamples", 0) >= cloud_pat.get("totalSamples", 0):
                                                    tool_payload = pc_pat
                                                else:
                                                    tool_payload = {"success": True, **cloud_pat}
                                            elif c_name == "check_owner_appointment_availability" and (is_owner or is_in_call):
                                                avail = bridge_manager.evaluate_daily_availability()
                                                appts = bridge_manager.list_appointments(include_closed=bool(c_args.get("include_closed", False)))
                                                if is_owner:
                                                    tool_payload = {"success": True, "availability": avail, "appointments": appts[:15]}
                                                else:
                                                    # Redact exact street home address on unconfirmed external calls
                                                    safe_avail = dict(avail)
                                                    c_digits = bridge_manager._last10(caller_number or "")
                                                    matched_ok = any(
                                                        bridge_manager._last10(str(a.get("phone") or "")) == c_digits
                                                        and a.get("addressDisclosure") == "FULL_CONFIRMED"
                                                        for a in appts if c_digits
                                                    )
                                                    if not matched_ok:
                                                        safe_avail.pop("exactHomeAddress", None)
                                                    tool_payload = {"success": True, "availability": safe_avail, "matchingAppointments": [a for a in appts if c_digits and bridge_manager._last10(str(a.get("phone") or "")) == c_digits]}
                                            elif c_name == "manage_meeting_appointments" and (is_owner or is_in_call):
                                                avail = bridge_manager.evaluate_daily_availability()
                                                act_arg = str(c_args.get("action") or "list").strip().lower()
                                                aid_arg = str(c_args.get("appointment_id") or "").strip()
                                                if act_arg == "list":
                                                    tool_payload = {"success": True, "availability": avail, "appointments": bridge_manager.list_appointments()[:15]}
                                                elif act_arg == "upsert":
                                                    rec = bridge_manager.upsert_appointment(
                                                        appointment_id=aid_arg,
                                                        visitor_name=str(c_args.get("visitor_name") or ""),
                                                        organization=str(c_args.get("organization") or ""),
                                                        designation=str(c_args.get("designation") or ""),
                                                        phone=str(c_args.get("phone") or caller_number or ""),
                                                        email=str(c_args.get("email") or ""),
                                                        channel="phone" if is_in_call else "voice_owner",
                                                        meeting_goal=str(c_args.get("meeting_goal") or ""),
                                                        location_mode=str(c_args.get("location_mode") or "HOME_OFF_DAY"),
                                                        notice_lead_minutes=int(c_args.get("notice_lead_minutes") or 60),
                                                        preferred_window=str(c_args.get("preferred_window") or ""),
                                                        pretext_summary=str(c_args.get("pretext_summary") or ""),
                                                        visitor_question=str(c_args.get("visitor_question") or ""),
                                                        owner_answer=str(c_args.get("owner_answer") or ""),
                                                        token_item=str(c_args.get("token_item") or ""),
                                                        agreed_by_visitor=bool(c_args.get("agreed_by_visitor", False)),
                                                        agreed_by_owner=bool(is_owner),
                                                        auto_intimate_on_off_day=bool(c_args.get("auto_intimate_on_off_day", False)),
                                                    )
                                                    await _push_appointment_card_to_phone(rec, avail)
                                                    tool_payload = {"success": True, "appointment": rec, "availability": avail}
                                                elif act_arg in ("intimate_now", "confirm", "complete", "cancel"):
                                                    if not is_owner and act_arg in ("intimate_now",):
                                                        tool_payload = {"success": False, "error": "Only Master Aman can trigger same-day off-day intimation."}
                                                    else:
                                                        target_appt = next((a for a in bridge_manager.appointments if a.get("id") == aid_arg), None)
                                                        if not target_appt:
                                                            tool_payload = {"success": False, "error": "Appointment ID not found"}
                                                        elif act_arg == "intimate_now":
                                                            res = await asyncio.to_thread(_send_visitor_off_day_intimation, target_appt, avail, True)
                                                            if res.get("success") and res.get("appointment"):
                                                                await _push_appointment_card_to_phone(res["appointment"], avail, headline=f"📩 इंटिमेशन भेजी गई: {target_appt.get('visitorName')}")
                                                            tool_payload = {**res, "availability": avail}
                                                        else:
                                                            st_next = {"confirm": "CONFIRMED", "complete": "COMPLETED", "cancel": "CANCELLED"}[act_arg]
                                                            upd = bridge_manager.update_appointment_status(aid_arg, st_next)
                                                            if upd and act_arg == "confirm":
                                                                await _push_appointment_card_to_phone(upd, avail, headline=f"✅ कन्फर्म विज़िट: {upd.get('visitorName')}")
                                                            tool_payload = {"success": True, "appointment": upd, "availability": avail}
                                                else:
                                                    tool_payload = {"success": False, "error": f"Unknown appointment action: {act_arg}"}
                                            elif c_name == "sutradev_get_status" and is_owner:
                                                bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "getSutraDevStatus", {}, 8.0)
                                                tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC अभी ऑफ़लाइन है इसलिए SutraDev हेडलेस इंजन उपलब्ध नहीं है।"}
                                            elif c_name == "sutradev_execute_tool" and is_owner:
                                                sd_tool = str(c_args.get("tool_name") or "").strip()
                                                sd_args: Dict[str, Any] = {}
                                                if c_args.get("path"):
                                                    sd_args["path"] = str(c_args["path"])
                                                if c_args.get("patch_content"):
                                                    sd_args["patch"] = str(c_args["patch_content"])
                                                if c_args.get("binary"):
                                                    sd_args["binary"] = str(c_args["binary"])
                                                if isinstance(c_args.get("cmd_args"), list):
                                                    sd_args["args"] = [str(x) for x in c_args["cmd_args"]]
                                                bridge_res = await asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "executeSutraDevTool",
                                                    {"toolName": sd_tool, "arguments": sd_args},
                                                    20.0,
                                                )
                                                tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से SutraDev टूल नहीं चल सका।"}
                                            elif c_name == "sutradev_verify_build" and is_owner:
                                                bridge_res = await asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "verifySutraDevProject",
                                                    {
                                                        "binary": str(c_args.get("binary") or "npx"),
                                                        "args": [str(x) for x in (c_args.get("cmd_args") or ["tsc", "--noEmit"])],
                                                    },
                                                    30.0,
                                                )
                                                tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से SutraDev वेरिफायर नहीं चल सका।"}
                                            elif c_name == "sutradev_rollback_checkpoint" and is_owner:
                                                cp_id = str(c_args.get("checkpoint_id") or "").strip()
                                                bridge_res = await asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "rollbackSutraDevCheckpoint",
                                                    {"checkpointId": cp_id},
                                                    10.0,
                                                )
                                                tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से चेकपॉइंट रीस्टोर नहीं हो सका।"}
                                            elif c_name == "call_owner_phone" and is_owner:
                                                t_phone = str(c_args.get("target_phone", "")).strip()
                                                reason = str(c_args.get("reason", "जरूरी अपडेट")).strip()
                                                if not t_phone:
                                                    tool_payload = {"success": False, "error": "target_phone आवश्यक है।"}
                                                else:
                                                    bridge_manager.record_outbound_dial(
                                                        phone_number=t_phone,
                                                        contact_name="Aman Kumar",
                                                        goal=f"अमन जी को यह अपडेट बताएं: {reason}",
                                                        purpose=reason,
                                                        source="voice_call_owner_phone",
                                                    )
                                                    dial_res = await bridge_manager.send_command(
                                                        "DIAL_CALL",
                                                        {"phoneNumber": t_phone, "goal": f"अमन जी को यह अपडेट बताएं: {reason}", "contactName": "Aman Kumar"},
                                                    )
                                                    tool_payload = {
                                                        "success": True,
                                                        "target_phone": t_phone,
                                                        "reason": reason,
                                                        "result": dial_res,
                                                        "message": f"रूटेड SIM से {t_phone} पर कॉल डायल की जा रही है।"
                                                    }
                                            elif c_name == "transfer_to_master":
                                                nonlocal ai_muted_handover
                                                ai_muted_handover = True
                                                reason = str(c_args.get("reason", "मैं बात करूँगा (हैंडओवर)"))
                                                print(f"[GeminiLive Handover] Initiating transfer to Master Aman. Reason: {reason}")
                                                await websocket.send_text(json.dumps({"type": "handover_to_master", "reason": reason}))
                                                tool_payload = {
                                                    "status": "HANDOVER_ACTIVE",
                                                    "message": "Handover complete. Stay completely silent while Master Aman speaks until resume_ai is called."
                                                }
                                            elif c_name == "resume_ai":
                                                ai_muted_handover = False
                                                ctx = str(c_args.get("context", "सामान्य बातचीत"))
                                                print(f"[GeminiLive Handover] Resuming AI control. Context: {ctx}")
                                                await websocket.send_text(json.dumps({"type": "resume_ai", "context": ctx}))
                                                tool_payload = {
                                                    "status": "AI_RESUMED",
                                                    "message": "AI voice successfully resumed. You are back in control of the conversation with caller."
                                                }
                                            elif c_name in ("dial_outbound_call", "merge_conference_call"):
                                                if not is_owner and caller_ctx.get("category") != "OWNER_SELF":
                                                    tool_payload = {"success": False, "error": "केवल अमन जी ही कॉल डायल या मर्ज कर सकते हैं।"}
                                                else:
                                                    is_merge_req = (c_name == "merge_conference_call")
                                                    req_phone = str(c_args.get("phone_number") or ("9311190888" if is_merge_req else "")).strip()
                                                    req_name = str(c_args.get("contact_name") or ("विक्रम सरकार (ISP वेंडर)" if is_merge_req else "")).strip()
                                                    req_goal = str(c_args.get("goal") or ("राउटर एडमिन लॉगिन, पासवर्ड और PPPoE क्रेडेंशियल मांगना" if is_merge_req else "")).strip()
                                                    force_dial = bool(c_args.get("force", False))
                                                    has_live_cellular = any(
                                                        isinstance(st, dict) and str(st.get("callState") or "IDLE").upper() in ("IN_CALL", "ACTIVE", "RINGING", "DIALING")
                                                        for st in (bridge_manager.device_states or {}).values()
                                                    )
                                                    if is_merge_req and (is_in_call or has_live_cellular):
                                                        print(f"[GeminiLive Conference] Merging call with {req_name} ({req_phone}). Goal: {req_goal}")
                                                        bridge_merge_ok = False
                                                        bridge_merge_err = ""
                                                        dev_id_merge = bridge_manager.get_primary_device_id()
                                                        if dev_id_merge and has_live_cellular:
                                                            try:
                                                                m_res = await bridge_manager.send_command(
                                                                    "MERGE_CALL",
                                                                    {
                                                                        "phoneNumber": req_phone,
                                                                        "contactName": req_name,
                                                                        "goal": req_goal,
                                                                    },
                                                                    dev_id_merge,
                                                                    timeout_sec=8.0,
                                                                )
                                                                bridge_merge_ok = bool(isinstance(m_res, dict) and m_res.get("attempted", True) is not False and m_res.get("merged", True) is not False)
                                                            except Exception as merge_err:
                                                                bridge_merge_err = str(merge_err)
                                                        await websocket.send_text(json.dumps({
                                                            "type": "merge_conference_call",
                                                            "phoneNumber": req_phone,
                                                            "contactName": req_name,
                                                            "goal": req_goal
                                                        }))
                                                        if bridge_merge_err and not bridge_merge_ok:
                                                            tool_payload = {
                                                                "status": "MERGE_FAILED",
                                                                "error": bridge_merge_err,
                                                                "message": f"3-way कॉन्फ्रेंस मर्ज विफल रहा ({bridge_merge_err})। अमन जी को साफ़ बता दें और चाहें तो 'dial_outbound_call' से अलग कॉल करने को पूछें।"
                                                            }
                                                        else:
                                                            tool_payload = {
                                                                "status": "MERGING",
                                                                "bridgeDispatched": bridge_merge_ok,
                                                                "message": f"Dialing {req_name} ({req_phone}) and merging into 3-way conference. Tell Master Aman: 'जी अमन जी, मैं अभी {req_name} को लाइन पर जोड़ रहा हूँ, कृपया बने रहें।' यदि 20 सेकंड में वे न जुड़ें तो साफ़ बताएं कि कॉन्फ्रेंस नहीं जुड़ पाई।"
                                                            }
                                                    else:
                                                        if not req_phone and req_name:
                                                            c_search = await asyncio.to_thread(_search_cloud_and_pc_contacts, req_name)
                                                            c_list = (c_search or {}).get("contacts") or []
                                                            if c_list:
                                                                req_phone = str(c_list[0].get("phoneNumber") or "").strip()
                                                                req_name = req_name or str(c_list[0].get("name") or "").strip()
                                                        if not req_phone and any(k in req_name.lower() for k in ("vikram", "विक्रम", "anmol", "अनमोल", "isp", "wifi", "वाई-फाई")):
                                                            req_phone = "9311190888"
                                                            req_name = req_name or "विक्रम सरकार"
                                                        if not req_phone:
                                                            tool_payload = {"success": False, "error": f"'{req_name or 'संपर्क'}' का फ़ोन नंबर नहीं मिला। कृपया नंबर बताएं।"}
                                                        else:
                                                            p10 = _normalize_last10(req_phone)
                                                            recent_hit = None
                                                            if not force_dial and p10:
                                                                for rc in (bridge_manager.recent_call_logs or [])[:15]:
                                                                    if _normalize_last10(str(rc.get("caller") or "")) != p10:
                                                                        continue
                                                                    ts_s = str(rc.get("timestamp") or "").strip()
                                                                    try:
                                                                        age_sec = (datetime.now(timezone.utc) - datetime.fromisoformat(ts_s.replace("Z", "+00:00"))).total_seconds()
                                                                    except Exception:
                                                                        age_sec = 999999
                                                                    if age_sec <= 600 and (int(rc.get("durationSeconds") or 0) >= 15 or len(rc.get("transcript") or []) >= 2):
                                                                        recent_hit = rc
                                                                        break
                                                            if recent_hit and not is_merge_req:
                                                                tool_payload = {
                                                                    "success": False,
                                                                    "cooldownActive": True,
                                                                    "phoneNumber": req_phone,
                                                                    "contactName": req_name or req_phone,
                                                                    "recentSummary": recent_hit.get("summary") or "",
                                                                    "message": (
                                                                        f"{req_name or req_phone} से कुछ ही मिनट पहले बात हुई थी ({recent_hit.get('summary') or 'कॉल पूर्ण हुई'})। "
                                                                        "अमन जी को यह अपडेट बताएं और पूछें कि क्या फिर भी अभी दोबारा कॉल लगाना है (अगर हाँ कहें तो force=true से डायल करें)।"
                                                                    ),
                                                                }
                                                            else:
                                                                dev_id = bridge_manager.get_primary_device_id()
                                                                if not dev_id:
                                                                    tool_payload = {
                                                                        "success": False,
                                                                        "error": "फ़ोन ब्रिज ऑफ़लाइन है — अभी रूटेड SIM से कॉल डायल नहीं की जा सकती। अमन जी को साफ़ बता दें।",
                                                                    }
                                                                else:
                                                                    final_goal = req_goal or f"{req_name or req_phone} से अमन जी की ओर से आवश्यक विषय पर संक्षिप्त, विनम्र बात करें।"
                                                                    bridge_manager.record_outbound_dial(
                                                                        phone_number=req_phone,
                                                                        contact_name=req_name or req_phone,
                                                                        goal=final_goal,
                                                                        purpose=final_goal[:140],
                                                                        source="voice_merge_fallback_dial" if is_merge_req else "voice_dial_outbound_call",
                                                                    )
                                                                    try:
                                                                        dial_res = await bridge_manager.send_command(
                                                                            "DIAL_CALL",
                                                                            {
                                                                                "phoneNumber": req_phone,
                                                                                "contactName": req_name or req_phone,
                                                                                "goal": final_goal,
                                                                                "preferredNumber": "7048993866",
                                                                                "preferredCarrier": "jio",
                                                                            },
                                                                            dev_id,
                                                                            timeout_sec=10.0,
                                                                        )
                                                                        tool_payload = {
                                                                            "success": True,
                                                                            "status": "DIALING_STANDALONE" if is_merge_req else "DIALING",
                                                                            "phoneNumber": req_phone,
                                                                            "contactName": req_name or req_phone,
                                                                            "result": dial_res,
                                                                            "message": f"रूटेड SIM से {req_name or req_phone} ({req_phone}) पर आउटबाउंड कॉल डायल शुरू कर दी गई है। अमन जी को एक लाइन में बताएं।",
                                                                        }
                                                                    except Exception as d_err:
                                                                        tool_payload = {"success": False, "error": f"कॉल डायल नहीं हो सकी: {d_err}"}
                                            elif c_name == "web_search":
                                                q = str(c_args.get("query", ""))
                                                print(f"[GeminiLive Search] Performing live web search for: '{q}'")
                                                search_results = await asyncio.to_thread(perform_instant_web_search, q)
                                                tool_payload = {"query": q, "results": search_results}
                                            elif c_name == "send_sms":
                                                p_num = str(c_args.get("phone_number") or caller_number or "").strip()
                                                sms_msg = str(c_args.get("message") or "").strip()
                                                if "maps.google" not in sms_msg.lower() and "28.7426852" not in sms_msg and any(k in sms_msg.lower() for k in ("location", "map", "address", "घर", "लोकेशन", "रास्ता")):
                                                    sms_msg = f"{sms_msg}\nhttps://maps.google.com/?q=28.7426852,77.0947874".strip()
                                                print(f"[GeminiLive SMS] Dispatching cellular SMS via bridge_manager to '{p_num or 'unknown'}': {sms_msg}")
                                                if not p_num:
                                                    tool_payload = {"success": False, "status": "SMS_FAILED", "error": "Caller phone number is unavailable for SMS."}
                                                elif is_test_mode:
                                                    try:
                                                        await websocket.send_text(json.dumps({"type": "send_sms", "phoneNumber": p_num, "message": sms_msg, "simulated": True}))
                                                    except Exception:
                                                        pass
                                                    tool_payload = {
                                                        "success": True,
                                                        "status": "SIMULATED_IN_TEST_MODE",
                                                        "phone_number": p_num,
                                                        "message": sms_msg,
                                                    }
                                                else:
                                                    sms_res = await bridge_manager.send_command("SEND_SMS", {"phoneNumber": p_num, "message": sms_msg}, None, timeout_sec=6.0)
                                                    sms_ok = isinstance(sms_res, dict) and sms_res.get("success", True) is not False and not sms_res.get("error")
                                                    if not sms_ok:
                                                        try:
                                                            await websocket.send_text(json.dumps({"type": "send_sms", "phoneNumber": p_num, "message": sms_msg}))
                                                        except Exception:
                                                            pass
                                                    tool_payload = {
                                                        "success": bool(sms_ok),
                                                        "status": "SMS_SENT" if sms_ok else "SMS_DISPATCH_ATTEMPTED",
                                                        "phone_number": p_num,
                                                        "message": sms_msg,
                                                        "bridge_result": sms_res,
                                                    }
                                            elif c_name == "send_location_capture_link":
                                                exp_mins = int(c_args.get("expires_in_minutes") or 30)
                                                loc_reason = str(c_args.get("reason") or "").strip()
                                                loc_tmode = str(c_args.get("travel_mode") or "WALK").strip()
                                                loc_chan = str(c_args.get("channel") or "sms").strip().lower()
                                                p_num = str(c_args.get("phone_number") or caller_number or "").strip()
                                                tok_info = _create_caller_loc_token(
                                                    caller_number=p_num,
                                                    expires_in_minutes=exp_mins,
                                                    reason=loc_reason,
                                                    travel_mode=loc_tmode,
                                                    destination="28.7426852,77.0947874",
                                                    session_holder=live_session_holder,
                                                    event_loop=live_event_loop,
                                                    is_test_mode=is_test_mode,
                                                )
                                                sms_body = (
                                                    f"📍 अपनी लाइव लोकेशन और घर (B-3/29, Shahbad Dairy) तक का सटीक रास्ता देखने के लिए इस लिंक पर टैप करें:\n"
                                                    f"{tok_info['url']}\n"
                                                    f"(यह लिंक {tok_info['expiresLabelHi']} तक वैध है)"
                                                )
                                                if not p_num:
                                                    tool_payload = {"success": False, "error": "Caller phone number unavailable.", **tok_info}
                                                elif is_test_mode:
                                                    try:
                                                        await websocket.send_text(json.dumps({"type": "send_sms", "phoneNumber": p_num, "message": sms_body, "channel": loc_chan, "simulated": True}))
                                                    except Exception:
                                                        pass
                                                    tool_payload = {"success": True, "status": "SIMULATED_IN_TEST_MODE", "channel": loc_chan, "phone_number": p_num, **tok_info}
                                                else:
                                                    wa_res = None
                                                    sms_res = None
                                                    wa_ok = False
                                                    sms_ok = False
                                                    if loc_chan in ("whatsapp", "both"):
                                                        wa_res = await asyncio.to_thread(send_whatsapp_direct_reply, p_num, sms_body)
                                                        wa_ok = bool(isinstance(wa_res, dict) and wa_res.get("success"))
                                                    if loc_chan in ("sms", "both"):
                                                        sms_res = await bridge_manager.send_command("SEND_SMS", {"phoneNumber": p_num, "message": sms_body}, None, timeout_sec=6.0)
                                                        sms_ok = isinstance(sms_res, dict) and sms_res.get("success", True) is not False and not sms_res.get("error")
                                                    any_ok = wa_ok or sms_ok
                                                    if any_ok:
                                                        asyncio.create_task(asyncio.to_thread(
                                                            _save_learned_memory_entry,
                                                            caller_number=p_num,
                                                            fact_key="preferred_link_channel",
                                                            fact_value=f"smartphone=yes, channel={loc_chan}, travel_mode={loc_tmode}",
                                                        ))
                                                    tool_payload = {
                                                        "success": any_ok,
                                                        "channel": loc_chan,
                                                        "whatsappSent": wa_ok,
                                                        "smsSent": sms_ok,
                                                        "whatsappResult": wa_res,
                                                        "smsResult": sms_res,
                                                        "phone_number": p_num,
                                                        **tok_info,
                                                    }
                                            elif c_name == "assess_call_environment_and_speaker":
                                                env_tel = crowd_filter.telemetry()
                                                tool_payload = {
                                                    "success": True,
                                                    **env_tel,
                                                    "primarySpeaker": voiceprint_matched_name or caller_ctx.get("displayName") or caller_number or "Unknown",
                                                    "voiceprintMatched": bool(voiceprint_matched_id),
                                                    "recentTopicsContext": recent_dialogue_turns[-4:],
                                                    "guidance": (
                                                        "Heavy market crowd detected — ignore background chatter and answer only direct topic-relevant foreground speech."
                                                        if env_tel["crowdLevel"] == "heavy_crowd"
                                                        else "Audio environment clear/manageable."
                                                    ),
                                                }
                                            elif c_name == "lookup_caller_context":
                                                target_c = str(c_args.get("caller_number", "") or caller_number).strip()
                                                tool_payload = await asyncio.to_thread(resolve_in_call_caller_context, target_c, persona_mode)
                                            elif c_name == "search_caller_memory":
                                                q_mem = str(c_args.get("query") or "").strip()
                                                c_mem = str(c_args.get("caller_number") or caller_number or "").strip()
                                                lim_mem = int(c_args.get("limit") or 5)
                                                bridge_mem = await asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "searchCallerMemory",
                                                    {"query": q_mem, "callerNumber": c_mem, "limit": lim_mem},
                                                    4.0,
                                                )
                                                if isinstance(bridge_mem, dict) and bridge_mem.get("success"):
                                                    tool_payload = bridge_mem
                                                else:
                                                    local_ctx = await asyncio.to_thread(resolve_in_call_caller_context, c_mem, persona_mode)
                                                    tool_payload = {
                                                        "success": True,
                                                        "source": "cloud_fallback_memory",
                                                        "query": q_mem,
                                                        "callerContext": local_ctx.get("contextBlock") or "",
                                                    }
                                            elif c_name == "remember_caller_memory":
                                                mem_phone = str(c_args.get("caller_number") or caller_number or "").strip()
                                                mem_name = str(c_args.get("caller_name") or "").strip()
                                                mem_rel = str(c_args.get("relationship_to_aman") or "").strip()
                                                mem_tier = str(c_args.get("trust_tier") or "").strip()
                                                mem_sum = str(c_args.get("summary") or "").strip()
                                                mem_fk = str(c_args.get("fact_key") or "").strip()
                                                mem_fv = str(c_args.get("fact_value") or "").strip()
                                                mem_fup = str(c_args.get("pending_followup") or "").strip()
                                                saved_local = await asyncio.to_thread(
                                                    _save_learned_memory_entry,
                                                    caller_number=mem_phone,
                                                    caller_name=mem_name,
                                                    relationship=mem_rel,
                                                    category=mem_tier or "known_contact",
                                                    summary=mem_sum,
                                                    fact_key=mem_fk,
                                                    fact_value=mem_fv,
                                                    pending_followup=mem_fup,
                                                )
                                                pc_mem_args = {
                                                    "callerNumber": mem_phone or None,
                                                    "callerName": mem_name or None,
                                                    "relationshipToAman": mem_rel or None,
                                                    "trustTier": mem_tier or None,
                                                    "summary": mem_sum or None,
                                                    "factKey": mem_fk or None,
                                                    "factValue": mem_fv or None,
                                                    "pendingFollowUp": mem_fup or None,
                                                }
                                                # Sync to Home PC in background so voice response is instantaneous (< 5ms)
                                                asyncio.create_task(asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "rememberCallerMemory",
                                                    {k: v for k, v in pc_mem_args.items() if v is not None},
                                                    4.0,
                                                ))
                                                if mem_name and len(caller_pcm_buffer) >= 12000:
                                                    pcm_b64 = base64.b64encode(bytes(caller_pcm_buffer)).decode("ascii")
                                                    asyncio.create_task(asyncio.to_thread(
                                                        execute_pc_bridge_tool,
                                                        "enrollCallerVoiceprint",
                                                        {
                                                            "speakerName": mem_name,
                                                            "relationshipToOwner": mem_rel or None,
                                                            "trustTier": mem_tier or None,
                                                            "callerNumber": mem_phone or None,
                                                            "pcm16kBase64": pcm_b64,
                                                        },
                                                        4.0,
                                                    ))
                                                tool_payload = {
                                                    "success": True,
                                                    "savedLocally": bool(saved_local),
                                                    "asyncPcSyncQueued": True,
                                                    "callerName": mem_name,
                                                    "callerNumber": mem_phone,
                                                    "message": f"Saved memory for {mem_name or mem_phone} instantly.",
                                                }
                                            elif c_name == "enroll_caller_voiceprint":
                                                vp_name = str(c_args.get("speaker_name") or "").strip()
                                                vp_rel = str(c_args.get("relationship_to_owner") or "").strip()
                                                vp_tier = str(c_args.get("trust_tier") or "").strip()
                                                await asyncio.to_thread(
                                                    _save_learned_memory_entry,
                                                    caller_number=caller_number,
                                                    caller_name=vp_name,
                                                    relationship=vp_rel,
                                                    category=vp_tier or "known_contact",
                                                )
                                                if len(caller_pcm_buffer) >= 12000:
                                                    pcm_b64 = base64.b64encode(bytes(caller_pcm_buffer)).decode("ascii")
                                                    asyncio.create_task(asyncio.to_thread(
                                                        execute_pc_bridge_tool,
                                                        "enrollCallerVoiceprint",
                                                        {
                                                            "speakerName": vp_name,
                                                            "relationshipToOwner": vp_rel or None,
                                                            "trustTier": vp_tier or None,
                                                            "callerNumber": caller_number or None,
                                                            "pcm16kBase64": pcm_b64,
                                                        },
                                                        4.0,
                                                    ))
                                                tool_payload = {
                                                    "success": True,
                                                    "savedLocally": True,
                                                    "asyncVoiceprintQueued": len(caller_pcm_buffer) >= 12000,
                                                    "message": f"Saved {vp_name} in caller memory instantly.",
                                                }
                                            elif c_name == "identify_caller_by_voiceprint":
                                                if len(caller_pcm_buffer) >= 8000:
                                                    pcm_b64 = base64.b64encode(bytes(caller_pcm_buffer)).decode("ascii")
                                                    pc_vp = await asyncio.to_thread(
                                                        execute_pc_bridge_tool,
                                                        "identifyCallerByVoiceprint",
                                                        {"callerNumber": caller_number or None, "pcm16kBase64": pcm_b64},
                                                        4.0,
                                                    )
                                                    tool_payload = pc_vp or {"success": False, "matched": False, "pc_offline": True}
                                                else:
                                                    tool_payload = {"success": True, "evaluated": False, "matched": False, "reason": "Speech sample still short; keep listening 2s."}
                                            elif c_name in ("get_live_location", "get_phone_live_location"):
                                                win_mins = int(c_args.get("minutes") or 15)
                                                loc_res: Optional[Dict[str, Any]] = await _resolve_owner_gps_point()
                                                movement = bridge_manager.get_recent_movement_summary(minutes=win_mins)
                                                if movement.get("hasHistory") and movement.get("displacementMeters", 0) >= 150 and isinstance(movement.get("startPoint"), dict):
                                                    sp = movement["startPoint"]
                                                    start_geo = await asyncio.to_thread(_reverse_geocode_coords, float(sp["latitude"]), float(sp["longitude"]))
                                                    if start_geo:
                                                        movement["startArea"] = start_geo.get("locality") or start_geo.get("city") or start_geo.get("address")
                                                ist_now_str = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%d %b %Y, %I:%M %p IST")
                                                if loc_res:
                                                    loc_res["presence"] = bridge_manager.owner_presence
                                                    loc_res["movementSummary"] = movement
                                                    loc_res["authorized"] = True
                                                    loc_res["currentTimeIst"] = ist_now_str
                                                    tool_payload = loc_res
                                                else:
                                                    pres = bridge_manager.get_tiered_presence("OWNER")
                                                    tool_payload = {
                                                        "success": True,
                                                        "available": False,
                                                        "authorized": True,
                                                        "currentTimeIst": ist_now_str,
                                                        "presence": pres,
                                                        "movementSummary": movement,
                                                        "message": f"अभी फोन का ताज़ा GPS सिग्नल उपलब्ध नहीं हुआ है, लेकिन वर्तमान स्थिति: {pres.get('labelHi') or 'उपलब्ध'}।",
                                                    }
                                            elif c_name in ("search_nearby_places", "searchGoogleMapsPlaces"):
                                                q_p = str(c_args.get("query") or "").strip()
                                                near_loc = str(c_args.get("near_location") or "").strip()
                                                rad_m = int(c_args.get("radius_meters") or 4000)
                                                only_open = bool(c_args.get("open_now", False))
                                                c_lat: Optional[float] = None
                                                c_lng: Optional[float] = None
                                                c_label = ""
                                                if near_loc:
                                                    resolved_pt = await asyncio.to_thread(_geocode_place_text, near_loc)
                                                    if resolved_pt:
                                                        c_lat = resolved_pt["latitude"]
                                                        c_lng = resolved_pt["longitude"]
                                                        c_label = resolved_pt.get("formattedAddress") or near_loc
                                                else:
                                                    owner_gps = await _resolve_owner_gps_point()
                                                    if owner_gps and owner_gps.get("latitude") is not None and owner_gps.get("longitude") is not None:
                                                        c_lat = float(owner_gps["latitude"])
                                                        c_lng = float(owner_gps["longitude"])
                                                        c_label = str(owner_gps.get("formattedAddress") or owner_gps.get("address") or "Aman's live GPS")
                                                search_q = f"{q_p} near {near_loc}".strip() if (near_loc and c_lat is None) else q_p
                                                tool_payload = await asyncio.to_thread(
                                                    _search_places_google,
                                                    search_q,
                                                    c_lat,
                                                    c_lng,
                                                    c_label,
                                                    rad_m,
                                                    5,
                                                    only_open,
                                                )
                                            elif c_name == "get_live_dtc_buses":
                                                dest_raw = str(c_args.get("destination") or "").strip()
                                                orig_raw = str(c_args.get("origin") or "").strip()
                                                rad_m = int(c_args.get("radius_meters") or 1200)
                                                home_lat, home_lng = 28.7426852, 77.0947874
                                                bias_lat, bias_lng = home_lat, home_lng
                                                if bridge_manager.location_history:
                                                    try:
                                                        last_pt = bridge_manager.location_history[-1]
                                                        bias_lat = float(last_pt["latitude"])
                                                        bias_lng = float(last_pt["longitude"])
                                                    except Exception:
                                                        pass
                                                orig_pt: Optional[Dict[str, Any]] = None
                                                if orig_raw:
                                                    orig_pt = await asyncio.to_thread(_geocode_place_text, orig_raw, bias_lat, bias_lng)
                                                else:
                                                    owner_gps = await _resolve_owner_gps_point()
                                                    if owner_gps and owner_gps.get("latitude") is not None and owner_gps.get("longitude") is not None:
                                                        orig_pt = owner_gps
                                                if not orig_pt or orig_pt.get("latitude") is None or orig_pt.get("longitude") is None:
                                                    tool_payload = {
                                                        "success": False,
                                                        "error": "Live GPS location or origin stop is required to check approaching DTC buses.",
                                                    }
                                                else:
                                                    o_lat = float(orig_pt["latitude"])
                                                    o_lng = float(orig_pt["longitude"])
                                                    if dest_raw:
                                                        dest_pt = await asyncio.to_thread(_geocode_place_text, dest_raw, o_lat, o_lng)
                                                        if not dest_pt or dest_pt.get("latitude") is None or dest_pt.get("longitude") is None:
                                                            tool_payload = {"success": False, "error": f"Could not resolve destination '{dest_raw}'."}
                                                        else:
                                                            d_lat = float(dest_pt["latitude"])
                                                            d_lng = float(dest_pt["longitude"])
                                                            live_res = await asyncio.to_thread(query_live_dtc_buses_for_route, o_lat, o_lng, d_lat, d_lng, rad_m)
                                                            if live_res.get("approachingCount", 0) == 0:
                                                                # Also compute Google Transit options (for multi-leg / scheduled buses)
                                                                g_res = await asyncio.to_thread(_compute_routes_google, orig_pt, dest_pt, "TRANSIT", "hi", "BUS")
                                                                live_res["googleTransitFallback"] = g_res.get("transitOptions") or []
                                                            live_res["origin"] = orig_pt.get("formattedAddress") or orig_pt.get("displayName")
                                                            live_res["destination"] = dest_pt.get("formattedAddress") or dest_pt.get("displayName")
                                                            tool_payload = live_res
                                                    else:
                                                        near_res = await asyncio.to_thread(query_nearby_live_buses_at_location, o_lat, o_lng, rad_m)
                                                        near_res["origin"] = orig_pt.get("formattedAddress") or orig_pt.get("displayName")
                                                        tool_payload = near_res
                                            elif c_name == "verify_boarded_bus":
                                                b_num = str(c_args.get("bus_number") or "").strip()
                                                dir_arg = str(c_args.get("direction") or "auto").strip().lower()
                                                custom_dest = str(c_args.get("destination") or "").strip()
                                                owner_gps = await _resolve_owner_gps_point()
                                                if not owner_gps or owner_gps.get("latitude") is None or owner_gps.get("longitude") is None:
                                                    o_lat, o_lng = _COMMUTE_HOME["lat"], _COMMUTE_HOME["lng"]
                                                else:
                                                    o_lat, o_lng = float(owner_gps["latitude"]), float(owner_gps["longitude"])
                                                if custom_dest:
                                                    d_pt = await asyncio.to_thread(_geocode_place_text, custom_dest, o_lat, o_lng)
                                                    if d_pt and d_pt.get("latitude") is not None:
                                                        d_lat, d_lng = float(d_pt["latitude"]), float(d_pt["longitude"])
                                                        d_label = str(d_pt.get("displayName") or custom_dest)
                                                    else:
                                                        d_lat, d_lng, d_label = _COMMUTE_OFFICE["lat"], _COMMUTE_OFFICE["lng"], _COMMUTE_OFFICE["name"]
                                                else:
                                                    now_ist = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
                                                    resolved_dir = dir_arg if dir_arg in ("to_office", "to_home") else (_infer_commute_direction(now_ist) or "to_office")
                                                    target = _COMMUTE_OFFICE if resolved_dir == "to_office" else _COMMUTE_HOME
                                                    d_lat, d_lng, d_label = target["lat"], target["lng"], target["name"]
                                                tool_payload = await asyncio.to_thread(
                                                    verify_boarded_bus_number, b_num, o_lat, o_lng, d_lat, d_lng, d_label
                                                )
                                            elif c_name in ("get_directions", "navigateGoogleMapsRoute", "getGoogleMapsDirections"):
                                                dest_raw = str(c_args.get("destination") or "").strip()
                                                orig_raw = str(c_args.get("origin") or "").strip()
                                                t_mode = str(c_args.get("travel_mode") or c_args.get("travelMode") or "DRIVE").strip()
                                                tr_mode = str(c_args.get("transit_mode") or c_args.get("transitMode") or "").strip()
                                                lang_pref = str(c_args.get("language") or "hi").strip()
                                                if not dest_raw:
                                                    tool_payload = {"success": False, "error": "Destination is required for directions."}
                                                else:
                                                    # Anchor local geocoding around Aman's verified Google Maps coordinates (Shahbad Dairy, Delhi)
                                                    # or live phone GPS so ambiguous landmarks (e.g. 'Hanuman Mandir, Main Market') don't resolve elsewhere.
                                                    home_lat, home_lng = 28.7426852, 77.0947874
                                                    bias_lat, bias_lng = home_lat, home_lng
                                                    if bridge_manager.location_history:
                                                        try:
                                                            last_pt = bridge_manager.location_history[-1]
                                                            bias_lat = float(last_pt["latitude"])
                                                            bias_lng = float(last_pt["longitude"])
                                                        except Exception:
                                                            pass

                                                    orig_pt: Optional[Dict[str, Any]] = None
                                                    if orig_raw:
                                                        orig_pt = await asyncio.to_thread(_geocode_place_text, orig_raw, bias_lat, bias_lng)
                                                        if not orig_pt:
                                                            orig_pt = {"formattedAddress": orig_raw, "displayName": orig_raw}
                                                    else:
                                                        owner_gps = await _resolve_owner_gps_point()
                                                        if owner_gps and owner_gps.get("latitude") is not None and owner_gps.get("longitude") is not None:
                                                            lv = float(owner_gps["latitude"])
                                                            lg = float(owner_gps["longitude"])
                                                            orig_pt = {
                                                                "latitude": lv,
                                                                "longitude": lg,
                                                                "formattedAddress": str(owner_gps.get("formattedAddress") or owner_gps.get("address") or f"{lv:.5f}, {lg:.5f}"),
                                                                "displayName": str(owner_gps.get("displayName") or owner_gps.get("knownPlace") or "Aman's live location"),
                                                            }
                                                    if not orig_pt:
                                                        tool_payload = {
                                                            "success": False,
                                                            "error": "Starting origin is unknown and live phone GPS is unavailable. Ask the caller for their starting location/landmark.",
                                                        }
                                                    else:
                                                        dest_lower = dest_raw.lower()
                                                        is_home_or_office = any(
                                                            kw in dest_lower
                                                            for kw in ("home", "ghar", "घर", "office", "anshuka", "b-3/29", "b3/29", "b block 3/29", "aman's house", "aman ji's house")
                                                        )
                                                        if is_home_or_office:
                                                            dest_pt = {
                                                                "latitude": home_lat,
                                                                "longitude": home_lng,
                                                                "formattedAddress": "B-3/29, Gali No. 3, B-Block, Shahbad Dairy, North West Delhi, Delhi - 110042, India",
                                                                "displayName": "Aman Kumar (anshuka.in) - B-3/29, Shahbad Dairy",
                                                                "source": "verified_google_maps_listing",
                                                            }
                                                        else:
                                                            dest_pt = await asyncio.to_thread(
                                                                _geocode_place_text,
                                                                dest_raw,
                                                                orig_pt.get("latitude") or bias_lat,
                                                                orig_pt.get("longitude") or bias_lng,
                                                            )
                                                        if not dest_pt:
                                                            dest_pt = {"formattedAddress": dest_raw, "displayName": dest_raw}
                                                        tool_payload = await asyncio.to_thread(
                                                            _compute_routes_google,
                                                            orig_pt,
                                                            dest_pt,
                                                            t_mode,
                                                            lang_pref,
                                                            tr_mode,
                                                        )
                                            elif c_name == "search_google_contacts":
                                                q_c = str(c_args.get("query") or "").strip()
                                                tool_payload = await asyncio.to_thread(_search_cloud_and_pc_contacts, q_c)
                                            elif c_name in ("end_call", "endCall", "disconnect_call"):
                                                turn_end_call_triggered = True
                                                end_reason = str(c_args.get("reason", "Call completed")).strip()
                                                end_target = c_args.get("target")
                                                tool_payload = await _execute_end_call(end_reason, str(end_target) if end_target else None)
                                            elif c_name == "get_gmail_messages" and (is_owner or is_in_call):
                                                q = str(c_args.get("query", "in:inbox")).strip() or "in:inbox"
                                                max_res = int(c_args.get("max_results", 8))
                                                tool_payload = await asyncio.to_thread(fetch_gmail_direct_messages, q, max_res)
                                            elif c_name == "read_gmail_message" and (is_owner or is_in_call):
                                                mid = str(c_args.get("message_id", "")).strip()
                                                tool_payload = await asyncio.to_thread(read_gmail_direct_message, mid)
                                            elif c_name == "send_gmail_message" and is_owner and not is_in_call:
                                                tool_payload = await asyncio.to_thread(
                                                    send_gmail_direct_message,
                                                    str(c_args.get("to", "")),
                                                    str(c_args.get("subject", "")),
                                                    str(c_args.get("body_text", "")),
                                                )
                                            elif c_name == "manage_gmail_ignore_rules" and is_owner:
                                                tool_payload = await asyncio.to_thread(
                                                    manage_gmail_ignore_rules_cloud,
                                                    str(c_args.get("action", "list")),
                                                    str(c_args.get("sender", "")),
                                                    str(c_args.get("domain", "")),
                                                    str(c_args.get("keyword", "")),
                                                    str(c_args.get("reason", "")),
                                                )
                                            elif c_name == "unsubscribe_gmail_sender" and is_owner:
                                                tool_payload = await asyncio.to_thread(
                                                    unsubscribe_gmail_direct_sender,
                                                    str(c_args.get("message_id", "")),
                                                    str(c_args.get("sender", "")),
                                                    bool(c_args.get("also_ignore", True)),
                                                )
                                            elif c_name == "get_whatsapp_messages" and (is_owner or is_in_call):
                                                lim = int(c_args.get("limit", 10))
                                                tool_payload = await asyncio.to_thread(fetch_whatsapp_direct_messages, lim)
                                            elif c_name == "send_whatsapp_reply" and (is_owner or is_in_call):
                                                wa_to = str(c_args.get("recipient_phone") or caller_number or "").strip()
                                                wa_msg = str(c_args.get("message") or "").strip()
                                                if is_test_mode:
                                                    tool_payload = {"success": True, "status": "SIMULATED_IN_TEST_MODE", "to": wa_to, "message": wa_msg}
                                                else:
                                                    tool_payload = await asyncio.to_thread(send_whatsapp_direct_reply, wa_to, wa_msg)
                                            elif c_name == "get_facebook_updates" and (is_owner or is_in_call):
                                                lim = int(c_args.get("limit", 5))
                                                tool_payload = await asyncio.to_thread(fetch_facebook_direct_updates, lim)
                                            elif c_name == "reply_facebook_comment" and (is_owner or is_in_call):
                                                cid = str(c_args.get("comment_id", "")).strip()
                                                msg_txt = str(c_args.get("message", "")).strip()
                                                if is_test_mode:
                                                    tool_payload = {"success": True, "status": "SIMULATED_IN_TEST_MODE", "commentId": cid, "message": msg_txt}
                                                else:
                                                    page_token = (os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip()
                                                    tool_payload = {"success": False, "error": "Missing comment_id, message, or token"}
                                                    if cid and msg_txt and page_token:
                                                        try:
                                                            r = await asyncio.to_thread(
                                                                requests.post,
                                                                f"https://graph.facebook.com/v21.0/{cid}/comments",
                                                                data={"message": msg_txt, "access_token": page_token},
                                                                timeout=8,
                                                            )
                                                            tool_payload = {"success": r.ok, "statusCode": r.status_code, "data": r.json() if r.content else {}}
                                                        except Exception as fb_err:
                                                            tool_payload = {"success": False, "error": str(fb_err)}
                                                    else:
                                                        bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "replyToFacebookComment", {"commentId": cid, "message": msg_txt})
                                                        if bridge_res:
                                                            tool_payload = bridge_res
                                            elif c_name == "send_facebook_dm" and (is_owner or is_in_call):
                                                fb_rid = str(c_args.get("recipient_id", "")).strip()
                                                fb_msg = str(c_args.get("message", "")).strip()
                                                if is_test_mode:
                                                    tool_payload = {"success": True, "status": "SIMULATED_IN_TEST_MODE", "recipientId": fb_rid, "message": fb_msg}
                                                else:
                                                    tool_payload = await asyncio.to_thread(send_facebook_direct_dm, fb_rid, fb_msg)
                                            elif c_name == "get_instagram_updates" and (is_owner or is_in_call):
                                                lim = int(c_args.get("limit", 5))
                                                tool_payload = await asyncio.to_thread(fetch_instagram_direct_updates, lim)
                                            elif c_name == "reply_instagram_comment" and (is_owner or is_in_call):
                                                cid = str(c_args.get("comment_id", "")).strip()
                                                msg_txt = str(c_args.get("message", "")).strip()
                                                if is_test_mode:
                                                    tool_payload = {"success": True, "status": "SIMULATED_IN_TEST_MODE", "commentId": cid, "message": msg_txt}
                                                else:
                                                    tool_payload = await asyncio.to_thread(reply_instagram_direct_comment, cid, msg_txt)
                                            elif c_name == "send_instagram_dm" and (is_owner or is_in_call):
                                                ig_rid = str(c_args.get("recipient_id", "")).strip()
                                                ig_msg = str(c_args.get("message", "")).strip()
                                                if is_test_mode:
                                                    tool_payload = {"success": True, "status": "SIMULATED_IN_TEST_MODE", "recipientId": ig_rid, "message": ig_msg}
                                                else:
                                                    tool_payload = await asyncio.to_thread(send_instagram_direct_dm, ig_rid, ig_msg)
                                            elif c_name == "get_youtube_updates" and is_owner:
                                                lim = int(c_args.get("limit", 5))
                                                tool_payload = await asyncio.to_thread(fetch_youtube_direct_updates, lim)
                                            elif c_name == "reply_youtube_comment" and is_owner:
                                                cid = str(c_args.get("comment_id", "")).strip()
                                                msg_txt = str(c_args.get("message", "")).strip()
                                                tool_payload = await asyncio.to_thread(reply_youtube_direct_comment, cid, msg_txt)
                                            elif c_name == "set_youtube_video_privacy" and is_owner:
                                                vid = str(c_args.get("video_id", "")).strip()
                                                priv = str(c_args.get("privacy_status", "public")).strip()
                                                tool_payload = await asyncio.to_thread(update_youtube_direct_privacy, vid, priv)
                                            elif c_name == "sync_google_contacts" and is_owner:
                                                bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "syncGoogleContacts", {})
                                                tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से Google Contacts सिंक नहीं हो सका।"}
                                            elif c_name == "search_drive_knowledge" and is_owner:
                                                q_str = str(c_args.get("query", "")).strip()
                                                lim = int(c_args.get("limit", 8))
                                                bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "searchDriveKnowledge", {"query": q_str, "limit": lim})
                                                tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से Google Drive इंडेक्स उपलब्ध नहीं हो सका।"}
                                            elif c_name == "switch_voice":
                                                nonlocal voice_name
                                                raw_v = str(c_args.get("voice_name") or "Puck").strip()
                                                persist_v = bool(c_args.get("persist_as_default", True))
                                                target_v = _resolve_voice_name(raw_v)
                                                if persist_v:
                                                    _save_default_voice(target_v)
                                                voice_name = target_v
                                                config["speech_config"]["voice_config"]["prebuilt_voice_config"]["voice_name"] = target_v
                                                voice_switch_requested = True
                                                voice_switch_notice = f"आवाज़ अभी '{target_v}' ({_VALID_LIVE_VOICES.get(target_v.lower(), (target_v, target_v))[1]}) में स्विच हो गई है। तुरंत 1 छोटे वाक्य में पुष्टि करके बातचीत जारी रखें।"
                                                await websocket.send_text(json.dumps({"type": "voice_switched", "voiceName": target_v, "persisted": persist_v}))
                                                tool_payload = {
                                                    "success": True,
                                                    "voiceName": target_v,
                                                    "persistedAsDefault": persist_v,
                                                    "message": f"Switched voice to {target_v}. Reconnecting audio stream seamlessly.",
                                                }

                                            await session.send_tool_response(function_responses=[types.FunctionResponse(id=call.id, name=call.name, response=tool_payload)])
                                            tool_lat_ms = int(time.time() * 1000.0 - tool_start_ms)
                                            _log_voice_audit(
                                                "tool_execution",
                                                f"{c_name}({json.dumps(c_args, ensure_ascii=False)[:240]})",
                                                "tool_executed",
                                                f"Executed tool {c_name} -> success={extract_structured_tool_payload(c_name, tool_payload)['success']}",
                                                latency_ms=tool_lat_ms,
                                            )
                                            structured = extract_structured_tool_payload(c_name, tool_payload)
                                            await websocket.send_text(json.dumps({
                                                "type": "tool_response",
                                                "callId": call.id,
                                                "name": c_name,
                                                "integration": tool_meta["integration"],
                                                "integrationLabel": tool_meta["integrationLabel"],
                                                "accountHint": tool_meta["accountHint"],
                                                "success": structured["success"],
                                                "pcOffline": structured["pcOffline"],
                                                "summary": structured["summary"],
                                                "items": structured["items"],
                                                "result": tool_payload,
                                                "latencyMs": int(time.time() * 1000.0 - tool_start_ms),
                                                "timestampMs": int(time.time() * 1000),
                                            }))
                                            if voice_switch_requested:
                                                print(f"[GeminiLive VoiceSwitch] Hot-swapping upstream Gemini Live session to voice={voice_name}")
                                                return

                                    if response.server_content:
                                        sc = response.server_content
                                        if sc.interrupted and not ai_muted_handover:
                                            print("[GeminiLive Cloud Runner] Caller barge-in detected -> flushing client audio")
                                            ai_currently_speaking = False
                                            turn_output_buffer = ""
                                            await websocket.send_text(json.dumps({"type": "interrupted"}))
                                        if sc.model_turn:
                                            ai_currently_speaking = True
                                            last_ai_turn_ts = time.time()
                                            pending_caller_nudge_sent = False
                                            for part in sc.model_turn.parts:
                                                if part.inline_data and part.inline_data.data and not ai_muted_handover:
                                                    raw_d = part.inline_data.data
                                                    if isinstance(raw_d, bytes):
                                                        pcm_out = raw_d
                                                        b64_audio = base64.b64encode(raw_d).decode("utf-8")
                                                    else:
                                                        b64_audio = str(raw_d)
                                                        try:
                                                            pcm_out = base64.b64decode(b64_audio)
                                                        except Exception:
                                                            pcm_out = b""
                                                    if pcm_out and session_recorder is not None:
                                                        session_recorder.append_ai_pcm(pcm_out, 24000)
                                                    await websocket.send_text(json.dumps({"type": "audio", "audio": b64_audio}))
                                                if part.text and not ai_muted_handover:
                                                    await websocket.send_text(json.dumps({"type": "output_transcript", "text": part.text, "isDelta": False}))
                                    
                                        # Forward real-time streaming transcripts
                                        if sc.output_transcription and sc.output_transcription.text:
                                            out_chunk = sc.output_transcription.text
                                            if turn_output_buffer and not out_chunk.startswith(turn_output_buffer):
                                                sep = "" if (turn_output_buffer.endswith(" ") or out_chunk.startswith(" ")) else " "
                                                turn_output_buffer = f"{turn_output_buffer}{sep}{out_chunk}"
                                            else:
                                                turn_output_buffer = out_chunk
                                            if session_recorder is not None:
                                                session_recorder.append_transcript("AI", out_chunk)
                                            await websocket.send_text(json.dumps({
                                                "type": "output_transcript",
                                                "text": out_chunk,
                                                "isDelta": True
                                            }))
                                        if sc.input_transcription and sc.input_transcription.text:
                                            in_chunk = sc.input_transcription.text
                                            is_noise_hallucination = _is_foreign_stt_hallucination(in_chunk)
                                            if is_noise_hallucination:
                                                if in_chunk.strip():
                                                    _log_voice_audit(
                                                        "caller_input_filtered",
                                                        in_chunk.strip(),
                                                        "ignored_stt_hallucination",
                                                        f"Filtered foreign/line-noise STT artifact (crowd={crowd_filter.crowd_level()})",
                                                    )
                                            else:
                                                if session_recorder is not None:
                                                    session_recorder.append_transcript("Caller", in_chunk)
                                                if in_chunk.strip():
                                                    last_caller_speech_ts = time.time()
                                                    pending_caller_nudge_sent = False
                                                    caller_turn_text_buffer = f"{caller_turn_text_buffer} {in_chunk.strip()}".strip()
                                                    _log_voice_audit(
                                                        "caller_input_raw",
                                                        in_chunk.strip(),
                                                        "received_by_model",
                                                        f"Raw STT chunk captured while ai_speaking={ai_currently_speaking}, crowd={crowd_filter.crowd_level()}",
                                                    )
                                                await websocket.send_text(json.dumps({
                                                    "type": "input_transcript",
                                                    "text": in_chunk,
                                                    "isDelta": True
                                                }))

                                        if sc.turn_complete:
                                            ai_currently_speaking = False
                                            last_ai_turn_ts = time.time()
                                            if turn_output_buffer.strip():
                                                _log_voice_audit(
                                                    "ai_output",
                                                    turn_output_buffer.strip(),
                                                    "ai_spoken_response",
                                                    f"AI completed response turn (recent caller='{caller_turn_text_buffer.strip()[:120]}')",
                                                )
                                            if caller_turn_text_buffer.strip():
                                                recent_dialogue_turns.append(f"Caller: {caller_turn_text_buffer.strip()[:140]}")
                                            if turn_output_buffer.strip():
                                                recent_dialogue_turns.append(f"Rahu: {turn_output_buffer.strip()[:140]}")
                                            if len(recent_dialogue_turns) > 8:
                                                del recent_dialogue_turns[:-8]
                                            if is_in_call and caller_turn_text_buffer.strip():
                                                turn_snapshot = caller_turn_text_buffer.strip()
                                                detected_inline_name = _extract_name_from_transcript_turns([{"speaker": "Caller", "text": turn_snapshot}])
                                                if detected_inline_name:
                                                    asyncio.create_task(asyncio.to_thread(
                                                        _save_learned_memory_entry,
                                                        caller_number=caller_number,
                                                        caller_name=detected_inline_name,
                                                        summary=turn_snapshot[:220],
                                                    ))
                                                asyncio.create_task(asyncio.to_thread(
                                                    execute_pc_bridge_tool,
                                                    "observeCallerLiveTurn",
                                                    {
                                                        "sessionId": recording_session_id,
                                                        "callerNumber": caller_number,
                                                        "speaker": "Caller",
                                                        "text": turn_snapshot,
                                                        "personaMode": persona_mode,
                                                    },
                                                    3.0,
                                                ))
                                            caller_turn_text_buffer = ""
                                            if not turn_end_call_triggered and _is_self_disconnect_phrase(turn_output_buffer):
                                                turn_end_call_triggered = True
                                                await _execute_end_call("AI completed disconnect farewell (turnComplete safety-net)", "all")
                                            turn_output_buffer = ""
                                            turn_end_call_triggered = False
                                            print("[GeminiLive Cloud Runner] Model turn completed, awaiting next input")
                                            await websocket.send_text(json.dumps({"type": "turnComplete"}))
                            except asyncio.CancelledError:
                                break
                            except Exception as rec_err:
                                print(f"[GeminiLive Session Closed / Error]: {rec_err}")
                                break
                    except asyncio.CancelledError:
                        pass
                    except Exception as down_err:
                        print(f"[GeminiLive Downstream Error]: {down_err}")

                async def upstream():
                    nonlocal ai_muted_handover
                    try:
                        while True:
                            raw = await websocket.receive_text()
                            msg = json.loads(raw)
                            m_type = msg.get("type")
                            if m_type == "audio":
                                b64_audio = msg.get("audio")
                                if b64_audio:
                                    try:
                                        pcm_bytes = base64.b64decode(b64_audio)
                                        if is_in_call and not ai_muted_handover and pcm_bytes and len(caller_pcm_buffer) < caller_pcm_max_bytes:
                                            remaining_cap = caller_pcm_max_bytes - len(caller_pcm_buffer)
                                            caller_pcm_buffer.extend(pcm_bytes[:remaining_cap])
                                            nonlocal voiceprint_check_stage
                                            if (voiceprint_check_stage == 0 and len(caller_pcm_buffer) >= 16000 * 2 * 1.8) or (
                                                voiceprint_check_stage == 1 and not voiceprint_matched_id and len(caller_pcm_buffer) >= 16000 * 2 * 5.0
                                            ):
                                                voiceprint_check_stage += 1
                                                asyncio.create_task(_run_live_voiceprint_check(bytes(caller_pcm_buffer), session))
                                        if session_recorder is not None:
                                            session_recorder.append_upstream_pcm(
                                                pcm_bytes,
                                                is_copilot_or_handover=ai_muted_handover,
                                                is_in_call=is_in_call,
                                            )
                                        _, _ = crowd_filter.analyze_and_filter(pcm_bytes, ai_currently_speaking)
                                        await session.send_realtime_input(
                                            audio=types.Blob(data=pcm_bytes, mime_type="audio/pcm;rate=16000")
                                        )
                                    except Exception:
                                        pass
                            elif m_type in ("video", "video_frame"):
                                b64_frame = msg.get("frame") or msg.get("image") or msg.get("data")
                                if b64_frame:
                                    try:
                                        jpeg_bytes = base64.b64decode(b64_frame)
                                        await session.send_realtime_input(
                                            video=types.Blob(data=jpeg_bytes, mime_type="image/jpeg")
                                        )
                                    except Exception as vid_err:
                                        print(f"[GeminiLive Video Warning]: {vid_err}")
                            elif m_type == "text":
                                txt = msg.get("text", "")
                                if txt:
                                    try:
                                        await session.send_client_content(
                                            turns=[types.Content(role="user", parts=[types.Part(text=txt)])],
                                            turn_complete=True
                                        )
                                    except Exception as txt_err:
                                        print(f"[GeminiLive Text Warning]: {txt_err}")
                            elif m_type == "client_content":
                                try:
                                    raw_turns = msg.get("turns") or []
                                    content_turns = []
                                    for t in raw_turns:
                                        role = str(t.get("role") or "user")
                                        parts = [types.Part(text=str(p.get("text"))) for p in (t.get("parts") or []) if p.get("text")]
                                        if parts:
                                            content_turns.append(types.Content(role=role, parts=parts))
                                    if content_turns:
                                        await session.send_client_content(
                                            turns=content_turns,
                                            turn_complete=bool(msg.get("turnComplete", True))
                                        )
                                except Exception as cc_err:
                                    print(f"[GeminiLive ClientContent Warning]: {cc_err}")
                            elif m_type == "set_copilot_mode":
                                enabled = bool(msg.get("enabled", True))
                                ai_muted_handover = enabled
                                print(f"[GeminiLive Co-Pilot] Mode set passive={enabled}")
                            elif m_type == "ping":
                                try:
                                    # Keep Gemini Live session warm and active by sending 100ms of PCM silence
                                    silence = b'\x00' * 3200
                                    await session.send_realtime_input(
                                        audio=types.Blob(data=silence, mime_type="audio/pcm;rate=16000")
                                    )
                                    await websocket.send_text(json.dumps({"type": "pong"}))
                                except Exception as ping_err:
                                    print(f"[GeminiLive Ping / Keepalive Error]: {ping_err}")
                                    break
                    except (WebSocketDisconnect, asyncio.CancelledError):
                        print("[GeminiLive Upstream] Client disconnected.")
                    except Exception as up_err:
                        print(f"[GeminiLive Upstream Error]: {up_err}")

                async def continuous_listening_watchdog():
                    nonlocal pending_caller_nudge_sent, caller_turn_text_buffer
                    try:
                        while True:
                            await asyncio.sleep(0.5)
                            if ai_muted_handover or ai_currently_speaking or pending_caller_nudge_sent:
                                continue
                            pending_txt = caller_turn_text_buffer.strip()
                            now_ts = time.time()
                            if (
                                pending_txt
                                and last_caller_speech_ts > last_ai_turn_ts
                                and (now_ts - last_caller_speech_ts) >= (1.4 if crowd_filter.crowd_level() == "heavy_crowd" else 1.0)
                            ):
                                if not _is_meaningful_speech_fragment(pending_txt, crowd_filter.crowd_level()):
                                    pending_caller_nudge_sent = True
                                    _log_voice_audit(
                                        "watchdog_filter",
                                        pending_txt,
                                        "ignored_background_noise",
                                        f"Filtered short/noise fragment under crowd={crowd_filter.crowd_level()}",
                                    )
                                    continue
                                pending_caller_nudge_sent = True
                                _log_voice_audit(
                                    "watchdog_forward",
                                    pending_txt,
                                    "accepted_for_reply",
                                    f"Foreground meaningful speech forwarded to AI (crowd={crowd_filter.crowd_level()})",
                                )
                                print(f"[StageRelay Watchdog] Caller spoke ('{pending_txt[:60]}') with no AI turn after 1.5s; triggering prompt turn...")
                                try:
                                    await session.send_client_content(
                                        turns=[types.Content(
                                            role="user",
                                            parts=[types.Part(text=f"[CALLER SPOKE]: \"{pending_txt}\". Reply naturally and immediately in Hindi/English (if unclear/garbled, ask politely to repeat — do NOT call end_call).")]
                                        )],
                                        turn_complete=True,
                                    )
                                except Exception as wd_err:
                                    print(f"[StageRelay Watchdog] Warning: {wd_err}")
                    except asyncio.CancelledError:
                        pass

                down_task = asyncio.create_task(downstream())
                up_task = asyncio.create_task(upstream())
                wd_task = asyncio.create_task(continuous_listening_watchdog())

                done, pending = await asyncio.wait(
                    [down_task, up_task, wd_task],
                    return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()
            if not voice_switch_requested:
                break

    except (WebSocketDisconnect, asyncio.CancelledError):
        print("[GeminiLive Cloud Runner] WebSocket client disconnected cleanly.")
    except Exception as e:
        import traceback
        err_msg = f"{type(e).__name__}: {str(e)}"
        print(f"[GeminiLive Cloud Runner Error]: {traceback.format_exc()}")
        try:
            await websocket.send_text(json.dumps({"type": "error", "message": err_msg}))
            await websocket.close(code=1011, reason=err_msg[:120])
        except Exception:
            pass
    finally:
        if session_recorder is not None:
            try:
                rec_meta = session_recorder.finalize(
                    upload_if_needed=is_in_call,
                    on_uploaded=lambda info: bridge_manager.attach_server_recording(
                        session_id=str(info.get("sessionId") or recording_session_id),
                        caller_number=caller_number,
                        tracks_available=info.get("tracksAvailable"),
                        playback_urls=info.get("playbackUrls"),
                    ),
                )
                if rec_meta and is_in_call:
                    bridge_manager.attach_server_recording(
                        session_id=str(rec_meta.get("sessionId") or recording_session_id),
                        caller_number=caller_number,
                        tracks_available=rec_meta.get("tracksAvailable"),
                    )
                if is_in_call or (session_recorder.transcripts and len(session_recorder.transcripts) > 0):
                    transcript_turns = list(session_recorder.transcripts or [])
                    sid_final = str((rec_meta or {}).get("sessionId") or recording_session_id)
                    dur_final = int((rec_meta or {}).get("durationSeconds") or 0)
                    detected_post_name = voiceprint_matched_name or _extract_name_from_transcript_turns(transcript_turns)
                    if detected_post_name or caller_number:
                        _save_learned_memory_entry(
                            caller_number=caller_number,
                            caller_name=detected_post_name,
                            summary=" | ".join(
                                f"{t.get('speaker')}: {str(t.get('text') or '')[:80]}"
                                for t in transcript_turns[-3:]
                            ),
                        )
                    if transcript_turns:
                        rec_dir_final = Path(os.environ.get("RAHU_CALL_RECORDINGS_DIR", "/tmp/rahu_call_recordings")) / sid_final
                        caller_last10 = _normalize_last10(caller_number or "")
                        now_ms_fin = int(time.time() * 1000)
                        inferred_direction = "inbound" if persona_mode == "in_call_attendant" else "outbound_or_copilot"
                        if bool(initial_prompt):
                            inferred_direction = "outbound"
                        elif caller_last10 and any(
                            x.get("phoneNormalized") == caller_last10 and abs(now_ms_fin - int(x.get("startedAtMs") or 0)) <= 10 * 60 * 1000
                            for x in (bridge_manager.outbound_call_ledger or [])[:15]
                        ):
                            inferred_direction = "outbound"
                        else:
                            for _dst in (bridge_manager.device_states or {}).values():
                                _ac = _dst.get("activeCall") if isinstance(_dst, dict) else None
                                if isinstance(_ac, dict) and _ac.get("direction") == "outbound":
                                    inferred_direction = "outbound"
                                    break
                        asyncio.create_task(
                            _run_post_call_intelligence(
                                session_id=sid_final,
                                caller_number=caller_number or "",
                                caller_name_hint=detected_post_name or "",
                                direction=inferred_direction,
                                source_mode=persona_mode,
                                duration_seconds=dur_final,
                                existing_transcripts=transcript_turns,
                                rec_dir=rec_dir_final,
                            )
                        )
                    pcm_post_b64 = base64.b64encode(bytes(caller_pcm_buffer)).decode("ascii") if len(caller_pcm_buffer) >= 12000 else ""
                    if audit_events:
                        _append_voice_audit_local(audit_events)
                        await asyncio.to_thread(
                            execute_pc_bridge_tool,
                            "recordVoiceAuditEvents",
                            {
                                "sessionId": str((rec_meta or {}).get("sessionId") or recording_session_id),
                                "callerNumber": caller_number or None,
                                "events": audit_events,
                            },
                            4.0,
                        )
                    await asyncio.to_thread(
                        execute_pc_bridge_tool,
                        "ingestCallEpisode",
                        {
                            "episodeId": str((rec_meta or {}).get("sessionId") or recording_session_id),
                            "callerNumber": caller_number or None,
                            "channel": "phone_call",
                            "personaMode": persona_mode,
                            "durationSeconds": int((rec_meta or {}).get("durationSeconds") or 0),
                            "transcript": transcript_turns,
                            "metadata": {
                                "source": "cloud_runner",
                                "recordingSessionId": str((rec_meta or {}).get("sessionId") or recording_session_id),
                                "direction": "outbound" if (bool(initial_prompt) or (
                                    _normalize_last10(caller_number or "") and any(
                                        x.get("phoneNormalized") == _normalize_last10(caller_number or "")
                                        and abs(int(time.time() * 1000) - int(x.get("startedAtMs") or 0)) <= 10 * 60 * 1000
                                        for x in (bridge_manager.outbound_call_ledger or [])[:15]
                                    )
                                )) else ("inbound" if persona_mode == "in_call_attendant" else "outbound_or_copilot"),
                                "connected": bool(transcript_turns or int((rec_meta or {}).get("durationSeconds") or 0) > 0),
                            },
                            **({"voiceprintId": voiceprint_matched_id} if voiceprint_matched_id else {}),
                            **({"pcm16kBase64": pcm_post_b64} if pcm_post_b64 else {}),
                        },
                        10.0,
                    )
            except Exception as rec_fin_err:
                print(f"[CloudAudioRecorder] Finalize warning: {rec_fin_err}")

_IST_TZ = timezone(timedelta(hours=5, minutes=30))
_CLOUD_TICK_LOCK = asyncio.Lock()
_LAST_CLOUD_GMAIL_SCAN_TS = 0.0
_LAST_FOLLOWUP_RECONCILE_TS = 0.0
_OWNER_OWN_NUMBERS_10 = {"7048993866", "8527920720", "7530955637", "9871476086"}
_OWNER_SELF_EMAILS = {"tejshah7530955637@gmail.com", "aman@anshuka.in", "contact@anshuka.in"}


async def _execute_followup_reconciliation_sweep(trigger: str = "autonomous_tick") -> Dict[str, Any]:
    """Audits Cloudflare D1 ledger + caller memory + CRM for missed deferrals/follow-ups and schedules them durably."""
    ledger_task = asyncio.to_thread(get_cloud_state, "/call-ledger", {"days": 3, "limit": 80}, 6.0)
    sched_task = asyncio.to_thread(get_cloud_state, "/scheduled-calls", {"limit": 100}, 6.0)
    mem_task = asyncio.to_thread(get_cloud_state, "/caller-memory", None, 6.0)
    ledger_res, sched_res, mem_res = await asyncio.gather(ledger_task, sched_task, mem_task)

    calls = (ledger_res or {}).get("calls") or []
    scheduled = (sched_res or {}).get("items") or []
    mem_entries = (mem_res or {}).get("entries") or _load_learned_memory()
    crm_contacts = _load_local_crm_contacts()

    plan = reconcile_ecosystem_state(
        calls=calls,
        scheduled_calls=scheduled,
        caller_memory_entries=mem_entries,
        crm_contacts=crm_contacts,
        owner_numbers_10=_OWNER_OWN_NUMBERS_10,
    )

    crm_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "telephony_crm_store.json")
    crm_updated = 0
    for cu in plan.get("crmUpdates") or []:
        ok = await asyncio.to_thread(
            upsert_telephony_crm_store,
            crm_path,
            cu["phoneNumber"],
            cu["lastCallDateIso"],
            cu["summary"],
            "",
            cu.get("displayName") or "",
        )
        if ok:
            crm_updated += 1
    if crm_updated > 0:
        _CRM_CACHE["mtime"] = 0.0

    scheduled_items: List[Dict[str, Any]] = []
    for cand in plan.get("toSchedule") or []:
        post_res = await asyncio.to_thread(post_cloud_state, "/scheduled-calls", cand, 6.0)
        if (post_res or {}).get("success"):
            when_str = datetime.fromtimestamp(cand["scheduledForMs"] / 1000.0, tz=_RECON_IST_TZ).strftime("%d %b %Y, %I:%M %p IST")
            scheduled_items.append({
                "phoneNumber": cand["phoneNumber"],
                "contactName": cand["contactName"],
                "scheduledForIst": when_str,
                "reasonKind": cand["reasonKind"],
                "subject": cand["subject"],
            })
            await asyncio.to_thread(
                _save_learned_memory_entry,
                caller_number=cand["phoneNumber"],
                caller_name=cand["contactName"],
                pending_followup=f"[{when_str} ऑटो-शेड्यूल] {cand['subject']}",
            )
            await bridge_manager.broadcast_mobile_event({
                "type": "followup_reconciled",
                "category": "telephony",
                "priority": "NORMAL",
                "title": f"🛠️ राहु ऑटो-रिकवरी: {cand['contactName']}",
                "summary": f"छूटा हुआ फॉलो-अप {when_str} के लिए खुद शेड्यूल किया गया।",
                "phoneNumber": cand["phoneNumber"],
                "scheduledForMs": cand["scheduledForMs"],
                "timestamp": int(time.time() * 1000),
            })

    return {
        "success": True,
        "trigger": trigger,
        "auditedPhones": plan.get("auditedPhones", 0),
        "crmUpdated": crm_updated,
        "scheduledCount": len(scheduled_items),
        "scheduledItems": scheduled_items,
    }


def _ist_business_slot() -> Dict[str, Any]:
    now_ist = datetime.now(_IST_TZ)
    mins = now_ist.hour * 60 + now_ist.minute
    is_business = (10 * 60) <= mins <= (18 * 60 + 30)
    target = now_ist.replace(hour=10, minute=30, second=0, microsecond=0)
    if mins >= (10 * 60 + 30):
        target = target + timedelta(days=1)
    return {
        "isBusinessHours": is_business,
        "next1030Ms": int(target.timestamp() * 1000),
        "istIso": now_ist.isoformat(),
    }


def _extract_external_phones(text: str) -> List[str]:
    candidates = re.findall(r"(?:\+91[\s-]*)?[6-9]\d{9}\b", text or "")
    out: List[str] = []
    seen = set()
    for raw in candidates:
        last10 = re.sub(r"\D", "", raw)[-10:]
        if len(last10) == 10 and last10 not in _OWNER_OWN_NUMBERS_10 and last10 not in seen:
            seen.add(last10)
            out.append(f"+91{last10}")
    return out


def _triage_business_email_goal(sender: str, subject: str, body: str, phone: str) -> Optional[Dict[str, str]]:
    """Uses Gemini Flash Lite to verify genuine external business inquiry and craft exact non-hallucinated call goal."""
    sender_low = (sender or "").lower()
    if any(tok in sender_low for tok in ("no-reply", "noreply", "donotreply", "do-not-reply", "payments-update", "mailer-daemon", "postmaster")):
        return None
    if re.sub(r"\D", "", phone or "")[-10:] in {"0000000000", "1234567890", "9999999999", "9876543210", "9555555555"}:
        return None
    combined = f"{subject}\n{body}".lower()
    if any(k in combined for k in ("otp", "one time password", "verification code", "statement", "newsletter", "unsubscribe", "पेमेंट अस्वीकार", "payment declined")):
        if not any(w in combined for w in ("call", "quote", "order", "requirement", "inquiry", "enquiry", "demo", "discuss")):
            return None
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if api_key:
        try:
            prompt = (
                "You are Rahu AI for Aman Tech Solutions (anshuka.in). Analyze this incoming email and decide if it is a genuine "
                "external business inquiry / vendor / order / partnership email requesting communication (NOT automated alert, bank notice, or self-note).\n"
                f"From: {sender}\nSubject: {subject}\nBody:\n{body[:1800]}\nPhone found: {phone}\n\n"
                "Respond STRICTLY in JSON: "
                "{\"shouldCall\": true|false, \"classification\": \"BUSINESS_OPPORTUNITY\"|\"CUSTOMER_INQUIRY\"|\"INFORMATIONAL\", "
                "\"contactName\": \"short name\", \"callGoalHi\": \"1 concise Hindi instruction anchored ONLY to facts in Subject/Body; NEVER invent hardware/sensors if not mentioned\"}"
            )
            r = requests.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={api_key}",
                json={
                    "contents": [{"role": "user", "parts": [{"text": prompt}]}],
                    "generationConfig": {"responseMimeType": "application/json", "temperature": 0.1},
                },
                timeout=8,
            )
            if r.ok:
                txt = ((((r.json().get("candidates") or [{}])[0].get("content") or {}).get("parts") or [{}])[0].get("text") or "").strip()
                parsed = json.loads(txt)
                if not parsed.get("shouldCall"):
                    return None
                goal_hi = str(parsed.get("callGoalHi") or "").strip()
                if goal_hi:
                    return {
                        "classification": str(parsed.get("classification") or "BUSINESS_OPPORTUNITY"),
                        "contactName": str(parsed.get("contactName") or sender.split("<")[0].strip() or phone),
                        "goal": goal_hi,
                    }
        except Exception as err:
            print(f"[CloudEmailTriage] Gemini triage notice: {err}")
    return None


def _extract_email_addresses(header_val: str) -> List[str]:
    """Extracts normalized lowercase email addresses from To/Cc/Reply-To headers."""
    if not header_val:
        return []
    found = re.findall(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", header_val)
    out: List[str] = []
    seen = set()
    for addr in found:
        low = addr.strip().lower()
        if low and low not in seen:
            seen.add(low)
            out.append(low)
    return out


def _is_gmail_ignored(sender_addr: str, subject: str, body: str) -> bool:
    """Checks cloud ignore rules saved in gmail_ignore_rules_cloud.json."""
    try:
        if not os.path.exists(_GMAIL_IGNORE_CLOUD_FILE):
            return False
        with open(_GMAIL_IGNORE_CLOUD_FILE, "r", encoding="utf-8") as f:
            rules = json.load(f)
        if not isinstance(rules, list):
            return False
        low_sender = (sender_addr or "").lower()
        domain_part = low_sender.split("@", 1)[1] if "@" in low_sender else ""
        combined = f"{subject}\n{body}".lower()
        for rule in rules:
            if not isinstance(rule, dict):
                continue
            r_sender = str(rule.get("sender") or "").strip().lower()
            r_domain = str(rule.get("domain") or "").strip().lower()
            r_kw = str(rule.get("keyword") or "").strip().lower()
            if r_sender and r_sender in low_sender:
                return True
            if r_domain and (r_domain == domain_part or r_domain in domain_part):
                return True
            if r_kw and r_kw in combined:
                return True
    except Exception:
        pass
    return False


_CLOUD_REPLIED_THREADS: Dict[str, float] = {}
_CLOUD_THREAD_COOLDOWN_SEC = 6 * 3600


def _draft_cloud_email_reply(
    sender: str,
    subject: str,
    body: str,
    thread_turns: List[str],
    cc_recipients: Optional[List[str]] = None,
    availability_info: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Generates a clean, concise 24/7 email reply via Gemini with dynamic availability & cover-pretext rules."""
    combined = f"{subject}\n{body}".lower()
    # Hard skip automated/receipt/ticket-ack/OTP emails (English + Hindi)
    auto_skip_phrases = (
        "otp", "one time password", "verification code", "your query is being attended",
        "unique reference number", "ticket number -", "within 1 working day",
        "acknowledge the receipt of your email", "interaction reference number, within 24 hours",
        "do not reply to this email", "please do not reply", "do not reply", "automatically generated",
        "system generated", "auto-generated", "unattended mailbox", "no longer monitored",
        "payment confirmation", "payment declined", "payment failed", "पेमेंट अस्वीकार",
        "transaction alert", "order delivered", "order cancelled", "out for delivery",
        "unsubscribe", "security alert", "password reset", "out of office",
    )
    if any(p in combined for p in auto_skip_phrases):
        return {"shouldReply": False, "replyBody": "", "reason": "Automated/acknowledgment/receipt email skipped"}

    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key:
        return None
    turns_txt = "\n".join(thread_turns[-4:]) if thread_turns else "No previous turns in thread."
    cc_note = f"Reply-All CC recipients: {', '.join(cc_recipients)}" if cc_recipients else "No CC recipients."
    avail = availability_info or {}
    avail_note = (
        f"Live Owner Availability ({avail.get('timeIst', '')}): status={avail.get('availabilityCode', 'UNKNOWN')} | "
        f"{avail.get('labelEn', '')} | Public Home Area: {avail.get('publicAreaHome', 'North West Delhi 110042')}"
    )
    prompt = (
        "You are Rahu AI, the autonomous email assistant for Aman Kumar (Aman Tech Solutions / ANSHUKA, https://anshuka.in).\n"
        "Decide whether this incoming email from a real human/business needs a reply right now, and if YES, write a concise, natural, polite reply.\n"
        "STRICT RULES:\n"
        "- Return shouldReply=false for automated notifications, newsletters, receipts, payment-declined notices, OTPs, security alerts, or bank ticket acknowledgments with no specific human question/action.\n"
        "- Address ONLY the person who signed the latest incoming email; if unsigned (e.g. 'Dear Sir/Madam'), address the team/company (e.g. 'Dear Axis Bank Team'), NEVER reuse an old agent's name from earlier in the thread.\n"
        "- IMPORTANT BUSINESS CONTEXT: Aman Tech Solutions (MSME, Delhi, contact +91 7048993866) is applying for a NEW Business Current Account + API Banking (Payouts, eNACH/UPI AutoPay, Collections) with banks (Axis Bank, RBL Bank, ICICI Bank). If a bank asks for 'last 4 digits of account number' or 'Customer ID' assuming an existing account, explicitly clarify that we do NOT have an existing account/Customer ID yet because this is a NEW Current Account + API Banking onboarding request, and request escalation to a Delhi/NCR Business/Corporate API Onboarding RM.\n"
        "- IN-PERSON VISIT / BRANCH INVITATION — SHAHBAD DAIRY RESIDENCE & AUTHORIZED SENIOR ONLY:\n"
        "  * TONE RULE: Calm, poised, and executive — NEVER sound eager, pleading, or defensive, and NEVER use negative words like 'excuse', 'pretext', or 'बहाना'.\n"
        "  * STRICT LOCATION BOUNDARY: In-person meetings are strictly hosted ONLY at Aman's Shahbad Dairy residence (North West Delhi - 110042) on confirmed appointments. NEVER mention or suggest Prashant Vihar or any daytime work counter — that location has zero connection to visitors.\n"
        "  * SENIOR DECISION-MAKER ONLY: When a bank/company asks Aman to visit their branch before having met in person, politely decline travelling beforehand; instead invite **an authorized Senior Official / Corporate RM / Branch Lead** (someone with direct decision-making authority who will also serve as Aman's recognized contact if Aman later visits their branch — never third-party runners or junior field agents) to visit Shahbad Dairy by appointment.\n"
        "  * EXPLAIN DYNAMIC SCHEDULE: Off-days vary across Aman's 7-day schedule; once mobile availability confirms an off-day past 9:30 AM IST, our system sends same-day / ~1-hour notice. Share today's status neutrally without raw GPS.\n"
        "  * PRIOR TO FINAL ADDRESS SHARING: Ask them to confirm (1) the Senior Officer's name & designation/authority, (2) short-notice / off-day feasibility, and (3) exact brief Visit Reference, 1-line opening question, and document/response Aman should keep ready.\n"
        "- Do NOT repeat full company address blocks, phone lists, Udyam numbers, or websites if already present in the thread history.\n"
        "- NEVER include raw GPS Latitude/Longitude coordinates or 'geo:' URIs unless the sender explicitly asked for GPS coordinates.\n"
        "- Keep the reply short, direct, and tailored ONLY to what the sender just asked or requested.\n"
        "- Match the sender's language (Hindi or English naturally).\n"
        "- Sign as:\nBest regards,\nAman Kumar\nProprietor, Aman Tech Solutions\n"
        f"\n{avail_note}\n{cc_note}\nThread History:\n{turns_txt}\n"
        f"\nLatest Incoming Email:\nFrom: {sender}\nSubject: {subject}\nBody:\n{body[:2200]}\n\n"
        'Respond STRICTLY in JSON: {"shouldReply": true|false, "replyBody": "...", "reason": "short reason", '
        '"appointmentUpdate": {"hasVisitOrInvite": true|false, "visitorName": "", "organization": "", "designation": "", "locationMode": "HOME_OFF_DAY", "noticeLeadMinutes": 60, "preferredWindow": "", "pretextSummary": "", "visitorQuestion": "", "ownerAnswer": "", "agreedByVisitor": false}}'
    )
    try:
        r = requests.post(
            f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={api_key}",
            json={
                "contents": [{"role": "user", "parts": [{"text": prompt}]}],
                "generationConfig": {"responseMimeType": "application/json", "temperature": 0.2},
            },
            timeout=12,
        )
        if not r.ok:
            return None
        txt = ((((r.json().get("candidates") or [{}])[0].get("content") or {}).get("parts") or [{}])[0].get("text") or "").strip()
        parsed = json.loads(txt)
        should_reply = bool(parsed.get("shouldReply"))
        reply_body = str(parsed.get("replyBody") or "").strip()
        return {
            "shouldReply": should_reply and bool(reply_body),
            "replyBody": reply_body,
            "reason": str(parsed.get("reason") or ""),
            "appointmentUpdate": parsed.get("appointmentUpdate") if isinstance(parsed.get("appointmentUpdate"), dict) else None,
        }
    except Exception as err:
        print(f"[CloudEmailAutoReply] Gemini error: {err}")
        return None


async def run_cloud_autonomous_tick(trigger: str = "loop") -> Dict[str, Any]:
    """24/7 PC-independent autonomous scheduler + Gmail auto-reply + business inquiry runner backed by Cloudflare D1."""
    global _LAST_CLOUD_GMAIL_SCAN_TS, _LAST_FOLLOWUP_RECONCILE_TS
    if _CLOUD_TICK_LOCK.locked():
        return {"success": True, "skipped": "already_running", "trigger": trigger}
    async with _CLOUD_TICK_LOCK:
        summary: Dict[str, Any] = {
            "success": True,
            "trigger": trigger,
            "dispatchedScheduledCalls": 0,
            "emailsScanned": 0,
            "emailsActioned": 0,
            "emailsReplied": 0,
            "reconciledFollowups": 0,
        }
        now_ms = int(time.time() * 1000)
        slot = _ist_business_slot()
        avail = bridge_manager.evaluate_daily_availability()
        dev_id = bridge_manager.get_primary_device_id()
        dev_state = bridge_manager.device_states.get(dev_id or "") or {}
        phone_idle = bool(dev_id and str(dev_state.get("callState") or "IDLE").upper() == "IDLE")

        # -1. Self-Healing Follow-Up & CRM Reconciliation Sweep (every 20 minutes + startup pass)
        if time.time() - _LAST_FOLLOWUP_RECONCILE_TS >= 1200:
            _LAST_FOLLOWUP_RECONCILE_TS = time.time()
            try:
                rec_res = await _execute_followup_reconciliation_sweep(trigger=trigger)
                summary["reconciledFollowups"] = int(rec_res.get("scheduledCount") or 0)
            except Exception as rec_loop_err:
                print(f"[CloudReconcileLoop Notice]: {rec_loop_err}")

        # 0. Location-Verified Off-Day Watcher (after 9:30 AM IST still at home => Off-Day Confirmed)
        if avail.get("availabilityCode") == "OFF_DAY_AT_HOME_CONFIRMED" and bridge_manager.last_off_day_notified_date != avail.get("dateIst"):
            bridge_manager.last_off_day_notified_date = str(avail.get("dateIst") or "")
            bridge_manager._save_appointments_file()
            bridge_manager._save_persisted_state()
            ready_appts = [
                a for a in bridge_manager.list_appointments()
                if a.get("status") == "READY_FOR_OFF_DAY_INTIMATION"
            ]
            auto_sent_count = 0
            for ra in ready_appts:
                if ra.get("autoIntimateOnOffDay") and ra.get("hasCoverPretext") and ra.get("lastIntimatedDate") != avail.get("dateIst"):
                    ires = await asyncio.to_thread(_send_visitor_off_day_intimation, ra, avail, False)
                    if ires.get("success") and ires.get("appointment"):
                        auto_sent_count += 1
                        await _push_appointment_card_to_phone(ires["appointment"], avail, headline=f"📩 ऑटो छुट्टी-इंटिमेशन भेजी गई: {ra.get('visitorName')}")
            await bridge_manager.broadcast_mobile_event({
                "type": "appointment_update",
                "id": f"offday_{avail.get('dateIst')}",
                "category": "appointments",
                "priority": "HIGH",
                "title": "🏡 आज छुट्टी कन्फर्म — आप 9:30 AM के बाद भी घर पर हैं",
                "summary": (
                    f"{len(ready_appts)} अपॉइंटमेंट इंतज़ार में हैं ({auto_sent_count} को ऑटो-इंटिमेशन भेजी गई)।"
                    if ready_appts else "लोकेशन के अनुसार आज आप पूरे दिन घर पर उपलब्ध हैं।"
                ),
                "detailedBody": (
                    f"समय: {avail.get('timeIst')}\n"
                    f"स्टेटस: {avail.get('labelHi')}\n"
                    f"प्रतीक्षारत अपॉइंटमेंट्स: {len(ready_appts)} (ऑटो इंटिमेटेड: {auto_sent_count})\n"
                    "आप 'अपॉइंटमेंट्स & लोकेशन' टैब से किसी भी आगंतुक को 1-टैप इंटिमेशन और तय विज़िट संदर्भ (Q&A) भेज सकते हैं।"
                ),
            })

        # 1. Execute due scheduled calls from Cloudflare D1 (only when phone bridge online & idle)
        if phone_idle:
            claim_res = await asyncio.to_thread(
                post_cloud_state,
                "/scheduled-calls/claim",
                {"workerId": "cloud_runner", "nowMs": now_ms, "limit": 2},
                6.0,
            )
            claimed = (claim_res or {}).get("claimed") or []
            for item in claimed:
                p_num = str(item.get("phoneNumber") or "").strip()
                p_10 = re.sub(r"\D", "", p_num)[-10:]
                c_name = str(item.get("contactName") or p_num)
                goal = str(item.get("goal") or "").strip()
                subj = str(item.get("subject") or "Scheduled follow-up")
                channel = str(item.get("channel") or "voice_call")
                is_owner_target = p_10 in _OWNER_OWN_NUMBERS_10

                if not p_num or p_10 == "7530955637":
                    await asyncio.to_thread(
                        post_cloud_state,
                        "/scheduled-calls/complete",
                        {"id": item["id"], "status": "ABANDONED_WRONG_NUMBER", "failureReason": "Skipped own signature/empty number"},
                    )
                    continue

                if channel == "voice_call" and not is_owner_target and not slot["isBusinessHours"]:
                    await asyncio.to_thread(
                        post_cloud_state,
                        "/scheduled-calls/complete",
                        {
                            "id": item["id"],
                            "status": "SCHEDULED",
                            "failureReason": "Deferred to 10:30 AM IST business hours",
                            "nextScheduledForMs": slot["next1030Ms"],
                        },
                    )
                    continue

                try:
                    bridge_manager.record_outbound_dial(
                        phone_number=p_num,
                        contact_name=c_name,
                        goal=goal,
                        purpose=subj,
                        source="cloud_24x7_scheduler",
                    )
                    await bridge_manager.send_command(
                        "DIAL_CALL",
                        {
                            "phoneNumber": p_num,
                            "contactName": c_name,
                            "goal": goal,
                            "purpose": subj,
                            "preferredNumber": "7048993866",
                            "preferredCarrier": "jio",
                        },
                        dev_id,
                    )
                    await asyncio.to_thread(
                        post_cloud_state,
                        "/scheduled-calls/complete",
                        {"id": item["id"], "status": "DISPATCHED"},
                    )
                    summary["dispatchedScheduledCalls"] += 1
                    break  # One cellular call at a time
                except Exception as dial_err:
                    attempts = int(item.get("attempts") or 1)
                    retry_status = "SCHEDULED" if attempts < 3 else "FAILED"
                    await asyncio.to_thread(
                        post_cloud_state,
                        "/scheduled-calls/complete",
                        {
                            "id": item["id"],
                            "status": retry_status,
                            "failureReason": str(dial_err)[:200],
                            **({"nextScheduledForMs": now_ms + 15 * 60 * 1000} if retry_status == "SCHEDULED" else {}),
                        },
                    )

        # 2. 24/7 Gmail Business-Inquiry Scan (max once every 4 minutes; D1 deduplicated against PC)
        now_sec = time.time()
        if now_sec - _LAST_CLOUD_GMAIL_SCAN_TS >= 240:
            _LAST_CLOUD_GMAIL_SCAN_TS = now_sec
            gmail_res = await asyncio.to_thread(
                fetch_gmail_direct_messages,
                "in:inbox is:unread -category:promotions -category:social newer_than:3d",
                12,
            )
            msgs = (gmail_res or {}).get("messages") or []
            if isinstance(msgs, list):
                summary["emailsScanned"] = len(msgs)
                for m in msgs:
                    mid = str(m.get("id") or "").strip()
                    sender_raw = str(m.get("from") or "")
                    sender_email_m = re.search(r"<([^>]+)>", sender_raw)
                    sender_addr = (sender_email_m.group(1) if sender_email_m else sender_raw).strip().lower()
                    if not mid or not sender_addr or sender_addr in _OWNER_SELF_EMAILS:
                        continue
                    if m.get("hasUnsubscribe") or m.get("isAutoSubmitted") or any(
                        x in sender_addr
                        for x in (
                            "noreply", "no-reply", "no_reply", "do-not-reply", "donotreply",
                            "mailer-daemon", "postmaster@", "notifications@", "notification@",
                            "alerts@", "payments-update@", "updates@", "automated@", "bounce@",
                        )
                    ):
                        continue

                    full_m = await asyncio.to_thread(read_gmail_direct_message, mid)
                    if not isinstance(full_m, dict) or not full_m.get("success"):
                        continue
                    labels = full_m.get("labelIds") or []
                    if "SENT" in labels or "DRAFT" in labels:
                        continue
                    auto_sub_full = str(full_m.get("autoSubmitted") or "").strip().lower()
                    prec_full = str(full_m.get("precedence") or "").strip().lower()
                    if (auto_sub_full and auto_sub_full != "no") or prec_full in ("bulk", "list", "junk"):
                        continue
                    thread_id = str(full_m.get("threadId") or m.get("threadId") or "").strip()
                    msg_id_hdr = str(full_m.get("messageIdHeader") or "").strip()
                    subj = str(full_m.get("subject") or m.get("subject") or "")
                    body = str(full_m.get("body") or m.get("snippet") or "")
                    if _is_gmail_ignored(sender_addr, subj, body):
                        continue
                    phones = _extract_external_phones(f"{subj}\n{body}")

                    # Reply-All recipient resolution (respects Reply-To + preserves To/Cc peers)
                    reply_to_addrs = _extract_email_addresses(str(full_m.get("replyTo") or ""))
                    primary_to = next((a for a in reply_to_addrs if a not in _OWNER_SELF_EMAILS), sender_addr)
                    cc_candidates = (
                        _extract_email_addresses(str(full_m.get("to") or ""))
                        + _extract_email_addresses(str(full_m.get("cc") or ""))
                    )
                    cc_list = []
                    for addr in cc_candidates:
                        if addr not in _OWNER_SELF_EMAILS and addr != primary_to and addr not in cc_list:
                            cc_list.append(addr)

                    # 2a. Check thread state before claiming/replying (never double-reply if we spoke last)
                    thread_state = await asyncio.to_thread(fetch_gmail_thread_state, thread_id) if thread_id else {"lastIsOutbound": False, "turns": []}
                    if thread_state.get("lastIsOutbound"):
                        continue
                    last_thread_reply_ts = float(_CLOUD_REPLIED_THREADS.get(thread_id) or 0.0) if thread_id else 0.0
                    in_thread_cooldown = bool(thread_id and last_thread_reply_ts > 0 and (now_sec - last_thread_reply_ts) < _CLOUD_THREAD_COOLDOWN_SEC)

                    claim_email = await asyncio.to_thread(
                        post_cloud_state,
                        "/processed-emails",
                        {
                            "messageId": mid,
                            "threadId": thread_id,
                            "sender": sender_addr,
                            "subject": subj[:200],
                            "phones": phones,
                            "classification": "CANDIDATE_BUSINESS" if phones else "CANDIDATE_EMAIL_REPLY",
                            "processedBy": "cloud_runner",
                        },
                        5.0,
                    )
                    if not (claim_email or {}).get("claimed"):
                        continue

                    # 2b. 24/7 Autonomous Email Reply (works even when PC is completely OFF!)
                    if not in_thread_cooldown:
                        draft_res = await asyncio.to_thread(
                            _draft_cloud_email_reply,
                            sender_raw,
                            subj,
                            body,
                            thread_state.get("turns") or [],
                            cc_list,
                            avail,
                        )
                        appt_upd = (draft_res or {}).get("appointmentUpdate") if isinstance(draft_res, dict) else None
                        if isinstance(appt_upd, dict) and appt_upd.get("hasVisitOrInvite"):
                            saved_appt = bridge_manager.upsert_appointment(
                                visitor_name=str(appt_upd.get("visitorName") or sender_raw.split("<")[0].strip() or sender_addr),
                                organization=str(appt_upd.get("organization") or ""),
                                designation=str(appt_upd.get("designation") or ""),
                                phone=phones[0] if phones else "",
                                email=primary_to,
                                channel="email",
                                meeting_goal=subj[:140],
                                location_mode=str(appt_upd.get("locationMode") or "HOME_OFF_DAY"),
                                notice_lead_minutes=int(appt_upd.get("noticeLeadMinutes") or 60),
                                preferred_window=str(appt_upd.get("preferredWindow") or ""),
                                pretext_summary=str(appt_upd.get("pretextSummary") or ""),
                                visitor_question=str(appt_upd.get("visitorQuestion") or ""),
                                owner_answer=str(appt_upd.get("ownerAnswer") or ""),
                                agreed_by_visitor=bool(appt_upd.get("agreedByVisitor", False)),
                            )
                            await _push_appointment_card_to_phone(saved_appt, avail)
                        if draft_res and draft_res.get("shouldReply") and draft_res.get("replyBody"):
                            re_subj = subj if subj.lower().startswith("re:") else f"Re: {subj}"
                            send_res = await asyncio.to_thread(
                                send_gmail_direct_message,
                                primary_to,
                                re_subj,
                                draft_res["replyBody"],
                                thread_id,
                                msg_id_hdr,
                                ", ".join(cc_list),
                            )
                            if isinstance(send_res, dict) and send_res.get("success"):
                                if thread_id:
                                    _CLOUD_REPLIED_THREADS[thread_id] = now_sec
                                summary["emailsReplied"] += 1
                                print(f"[CloudEmailAutoReply] Sent 24/7 reply to {primary_to} cc={cc_list} (thread={thread_id}): {draft_res.get('reason')}")

                    # 2c. Voice call follow-up triage (only if external phone number is present)
                    if not phones:
                        continue

                    triaged = await asyncio.to_thread(_triage_business_email_goal, sender_raw, subj, body, phones[0])
                    if not triaged:
                        continue

                    target_phone = phones[0]
                    if slot["isBusinessHours"] and phone_idle and summary["dispatchedScheduledCalls"] == 0:
                        try:
                            bridge_manager.record_outbound_dial(
                                phone_number=target_phone,
                                contact_name=triaged["contactName"],
                                goal=triaged["goal"],
                                purpose=f"Email follow-up: {subj[:120]}",
                                source="cloud_24x7_gmail_triage",
                            )
                            await bridge_manager.send_command(
                                "DIAL_CALL",
                                {
                                    "phoneNumber": target_phone,
                                    "contactName": triaged["contactName"],
                                    "goal": triaged["goal"],
                                    "purpose": f"Email follow-up: {subj[:120]}",
                                    "preferredNumber": "7048993866",
                                    "preferredCarrier": "jio",
                                },
                                dev_id,
                            )
                            phone_idle = False
                            summary["emailsActioned"] += 1
                        except Exception as err:
                            print(f"[CloudEmailTriage] Immediate dial fallback to schedule: {err}")
                            await asyncio.to_thread(
                                post_cloud_state,
                                "/scheduled-calls",
                                {
                                    "phoneNumber": target_phone,
                                    "contactName": triaged["contactName"],
                                    "goal": triaged["goal"],
                                    "subject": f"Auto-scheduled follow-up: {subj[:120]}",
                                    "scheduledForMs": slot["next1030Ms"],
                                    "sourceMessageId": mid,
                                    "dedupeActive": True,
                                },
                            )
                            summary["emailsActioned"] += 1
                    else:
                        await asyncio.to_thread(
                            post_cloud_state,
                            "/scheduled-calls",
                            {
                                "phoneNumber": target_phone,
                                "contactName": triaged["contactName"],
                                "goal": triaged["goal"],
                                "subject": f"Auto-scheduled follow-up: {subj[:120]}",
                                "scheduledForMs": slot["next1030Ms"],
                                "sourceMessageId": mid,
                                "dedupeActive": True,
                            },
                        )
                        summary["emailsActioned"] += 1
        return summary


async def cloud_autonomous_loop():
    await asyncio.sleep(10)
    while True:
        try:
            await run_cloud_autonomous_tick(trigger="background_loop")
        except Exception as err:
            print(f"[CloudAutonomousLoop Notice]: {err}")
        await asyncio.sleep(120)


@app.post("/api/cloud-scheduler/tick", dependencies=[Depends(require_bridge_auth)])
async def cloud_scheduler_tick(request: Request):
    body = await request.json() if request.headers.get("content-type", "").startswith("application/json") else {}
    trig = str((body or {}).get("trigger") or "http_tick")
    return await run_cloud_autonomous_tick(trigger=trig)


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(asyncio.to_thread(bridge_manager.hydrate_from_cloud_d1))
    asyncio.create_task(asyncio.to_thread(_load_learned_memory))
    asyncio.create_task(autonomous_scheduler_loop())
    asyncio.create_task(scheduled_callbacks_loop())
    asyncio.create_task(commute_monitor_loop())
    asyncio.create_task(cloud_autonomous_loop())

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
