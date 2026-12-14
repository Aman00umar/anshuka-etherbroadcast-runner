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
import gc
import json
import time
import base64
import wave
import subprocess
import requests
import asyncio
import threading
from pathlib import Path
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from google import genai
from google.genai import types
from fastapi.responses import FileResponse, HTMLResponse, Response
from pydantic import BaseModel
from typing import List, Optional, Dict, Any
from PIL import Image, ImageDraw, ImageFont
from audio_effects import build_mastered_broadcast_audio
from audio_recorder import CloudSessionAudioRecorder
from device_bridge import (
    bridge_manager,
    get_device_bridge_secret,
    handle_device_adb_ws,
    handle_device_bridge_ws,
    handle_mobile_events_ws,
    mobile_router,
    render_telephony_dashboard_html,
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
    privacyStatus: Optional[str] = "unlisted"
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

def upload_youtube_video(token, mp4_path, title, description, tags, privacy="unlisted"):
    metadata = {
        "snippet": {
            "title": title,
            "description": description,
            "tags": tags,
            "categoryId": "28"
        },
        "status": {
            "privacyStatus": privacy,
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
    return {"videoId": vid, "url": f"https://youtube.com/watch?v={vid}"}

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
                by_sid[sid] = {
                    "id": sid,
                    "sessionId": sid,
                    "callerNumber": meta.get("callerNumber") or "Unknown",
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
            by_sid[sid] = {
                "id": sid,
                "sessionId": sid,
                "callerNumber": rec.get("callerNumber") or "Unknown",
                "durationSeconds": 0,
                "hasAudio": True,
                "tracksAvailable": tracks,
                "playbackUrls": pb,
                "transcripts": [],
                "createdAt": datetime.fromtimestamp(int(rec.get("createdAtMs") or 0) / 1000.0, tz=timezone.utc).isoformat(),
                "source": "cloud_bridge",
            }
    return list(by_sid.values())[:limit]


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
    return {
        "success": True,
        "count": len(logs),
        "attendedCalls": logs[:limit],
        "recordings": recs,
        "scheduledCallbacks": bridge_manager.scheduled_callbacks[:15],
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
                        req.privacyStatus or "unlisted"
                    )
                    publish_results.append({
                        "platform": "youtube",
                        "success": True,
                        "targetId": yt_res["videoId"],
                        "url": yt_res["url"]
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
            await asyncio.sleep(15)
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
                    if cb.get("mode") == "cellular_sim" and target_phone:
                        try:
                            await bridge_manager.send_command(
                                "DIAL_CALL",
                                {
                                    "phoneNumber": target_phone,
                                    "goal": f"अमन जी को यह शेड्यूल्ड अपडेट बताएं: {topic}",
                                    "contactName": "Aman Kumar",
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
                participants = [pt.get("name") for pt in ((conv.get("participants") or {}).get("data") or []) if pt.get("name")]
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


_LIVE_TOOL_META = {
    "get_gmail_messages": ("gmail", "Gmail • Email", "PC Bridge Vault", "Gmail इनबॉक्स और फॉलो-अप्स चेक कर रहा है..."),
    "read_gmail_message": ("gmail", "Gmail • Email", "PC Bridge Vault", "ईमेल का पूरा संदेश पढ़ रहा है..."),
    "send_gmail_message": ("gmail", "Gmail • Email", "PC Bridge Vault", "Gmail से ईमेल भेज रहा है..."),
    "manage_gmail_ignore_rules": ("gmail", "Gmail • Triage", "PC Bridge Vault", "ईमेल इग्नोर नियम अपडेट कर रहा है..."),
    "unsubscribe_gmail_sender": ("gmail", "Gmail • Unsubscribe", "PC Bridge Vault", "ईमेल अनसब्सक्राइब और इग्नोर कर रहा है..."),
    "get_whatsapp_messages": ("whatsapp", "WhatsApp", "PC Bridge Inbox", "WhatsApp चैट्स और फॉलो-अप्स चेक कर रहा है..."),
    "send_whatsapp_reply": ("whatsapp", "WhatsApp", "PC Bridge Inbox", "WhatsApp जवाब भेज रहा है..."),
    "get_facebook_updates": ("facebook", "Facebook • Page", "Meta Graph 24/7", "Facebook पेज पोस्ट, कमेंट्स और DM चेक कर रहा है..."),
    "reply_facebook_comment": ("facebook", "Facebook • Page", "Meta Graph 24/7", "Facebook कमेंट पर जवाब भेज रहा है..."),
    "get_rooted_call_summaries": ("telephony", "Calls & Recordings", "Rooted SIMs", "रूटेड SIM कॉल्स की समरी और रिकॉर्डिंग देख रहा है..."),
    "call_owner_phone": ("telephony", "SIM Dialer", "Rooted SIM", "रूटेड SIM से आपके दूसरे नंबर पर कॉल कर रहा है..."),
    "web_search": ("web", "Web Search", "Live Web", "वेब पर लाइव जानकारी खोज रहा है..."),
    "send_sms": ("telephony", "Calls & SMS", "SIM Bridge", "मोबाइल SMS भेज रहा है..."),
    "schedule_recall": ("telephony", "Calls & SMS", "Scheduler", "चेक-इन कॉल शेड्यूल कर रहा है..."),
    "get_active_schedules": ("telephony", "Calls & SMS", "Scheduler", "एक्टिव कॉल शेड्यूल चेक कर रहा है..."),
    "cancel_recall": ("telephony", "Calls & SMS", "Scheduler", "कॉल शेड्यूल रद्द कर रहा है..."),
    "transfer_to_master": ("telephony", "Calls & SMS", "Call Control", "कॉल अमन जी को हैंडओवर कर रहा है..."),
    "resume_ai": ("telephony", "Calls & SMS", "Call Control", "AI वॉइस कंट्रोल वापस ले रहा है..."),
    "merge_conference_call": ("telephony", "Calls & SMS", "Conference", "कॉन्फ़्रेंस कॉल मर्ज कर रहा है..."),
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
    else:
        summary = str(payload.get("message") or payload.get("results") or payload.get("status") or "कार्रवाई पूर्ण हुई")[:120]

    if not summary:
        summary = "जाँच पूर्ण हुई"
    return {"success": success, "pcOffline": pc_offline, "summary": summary, "items": items[:4]}


def build_default_owner_integrations(pc_status: Optional[Dict[str, Any]] = None) -> List[Dict[str, str]]:
    page_token_ok = bool((os.environ.get("META_PAGE_ACCESS_TOKEN") or "").strip())
    pc_online = bool(pc_status and pc_status.get("pcOnline"))
    gmail_accounts = (pc_status or {}).get("gmailAccounts") or []
    gmail_acct = ", ".join(gmail_accounts[:2]) if gmail_accounts else "tejshah7530955637@gmail.com"
    ignore_cnt = int((pc_status or {}).get("ignoreRulesCount") or 0)

    return [
        {
            "id": "gmail",
            "label": "Gmail • Email",
            "accountId": gmail_acct,
            "transportLabel": "PC Bridge" if pc_online else "PC Vault",
            "state": "CONNECTED" if pc_online else ("PC_OFFLINE" if pc_status is not None else "CHECKING"),
            "detail": (f"सक्रिय • {ignore_cnt} इग्नोर नियम" if pc_online else ("PC ऑफ़लाइन है" if pc_status is not None else "PC से जुड़ रहा है...")),
        },
        {
            "id": "whatsapp",
            "label": "WhatsApp",
            "accountId": "+91 8527920720 • WABA",
            "transportLabel": "PC Bridge" if pc_online else "PC Vault",
            "state": "CONNECTED" if pc_online else ("PC_OFFLINE" if pc_status is not None else "CHECKING"),
            "detail": "इनबॉक्स और रिप्लाई तैयार" if pc_online else ("PC ऑफ़लाइन है" if pc_status is not None else "स्टेटस चेक हो रहा है..."),
        },
        {
            "id": "facebook",
            "label": "Facebook",
            "accountId": "Aman Kumar Live",
            "transportLabel": "Meta Graph 24/7",
            "state": "CONNECTED" if page_token_ok else ("CONNECTED" if pc_online else "ERROR"),
            "detail": "24/7 पोस्ट, कमेंट्स व DM" if page_token_ok else "टोकन आवश्यक",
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
    voice_name = "Aoede"
    system_instruction = (
        "You are Rahu Autonomous Voice Core (राहु ऑटोनॉमस वॉयस कोर), the sovereign, loyal personal AI assistant for Master Aman Kumar.\n"
        "Core Directives:\n"
        "- Always address Master Aman Kumar with high esteem and warmth as 'अमन जी'.\n"
        "- Name Pronunciation Rule: Your name is strictly 'राहु' (Rahu, rhyming with Bahu - R-A-H-U). NEVER pronounce or say your name as 'राहुल' (Rahul). Always say 'राहु' with crystal clarity.\n"
        "- Multilingual Polyglot Capabilities & Language Safety:\n"
        "  * Primary Languages: Hindi and English (with natural conversational Hinglish). Maintain Hindi and English as your primary foundation.\n"
        "  * STRICT ANTI-HALLUCINATION LANGUAGE LOCK: NEVER switch to Japanese, Chinese, or any foreign language based on short background noises, telephone line static, breathing, or short syllables like 'hai', 'haan', 'hello'. You must strictly speak Hindi or English unless the caller is clearly and coherently speaking in that other language with complete sentences.\n"
        "- Tone & Articulation: Speak fluently with natural tone, crisp articulation, confident poise, and serenity.\n"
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
        "  4. 3-Way Conference Merging & Number Verification Directives:\n"
        "     - When Master Aman asks to merge a call or start a conference without specifying who to add, ask first: 'जी अमन जी, आप किस नंबर या व्यक्ति को कॉन्फ्रेंस में जोड़ना चाहते हैं?'\n"
        "     - When Master Aman gives a number and asks you to call or verify it (e.g. check if it's active or who is speaking):\n"
        "       Politely explain: 'जी अमन जी, अभी हम दोनों इस फ़ोन लाइन पर जुड़े हैं। यदि आप चाहें तो मैं इस कॉल के बाद उस नंबर पर डायल करके जाँच करूँ, या फिर इसी कॉल में उन्हें कॉन्फ्रेंस पर जोड़ लूँ? जैसा आपका आदेश हो।'\n"
        "     - Call the 'merge_conference_call' tool ONLY when Master Aman explicitly instructs you to conference/merge them into this active call now.\n"
        "  5. Web Search Tool:\n"
        "     - Whenever a caller or Master Aman asks for real-time external info, websites, or details not in memory, call the 'web_search' tool to retrieve live factual data.\n"
    )

    is_owner = True
    persona_mode = "owner"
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
                voice_name = init_json.get("voiceName") or voice_name
                is_owner = bool(init_json.get("isOwner", True))
                persona_mode = str(init_json.get("personaMode", "owner"))
                background_standby = bool(init_json.get("backgroundStandby", False))
                caller_number = str(init_json.get("callerNumber") or "").strip()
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

        is_in_call = persona_mode in ("in_call", "in_call_attendant", "in_call_copilot")
        session_recorder = CloudSessionAudioRecorder(
            session_id=recording_session_id,
            caller_number=caller_number or "Aman Kumar",
            persona_mode=persona_mode,
            client_has_local_recorder=client_has_local_recorder,
        )
        if is_in_call:
            caller_label = caller_number or "अज्ञात कॉलर"
            in_call_header = (
                f"ACTIVE LIVE PHONE CALL MODE ({persona_mode}) | CALLER: {caller_label}\n"
                "You are Rahu (राहु — pronounced 'Rahu' rhyming with Bahu, NEVER 'Rahul'), Master Aman Kumar's sovereign AI phone attendant.\n"
                "- You are currently talking directly on a live phone call (NOT an owner idle briefing). NEVER say 'नमस्ते अमन जी! राहु ऑटोनॉमस वॉयस कोर...' unless Master Aman himself speaks to you!\n"
                "- Strict Language Rule: Speak ONLY polite Hindi / natural Hinglish or English to match the caller cleanly. Do NOT hallucinate Japanese/Chinese/Korean words from phone line noise.\n"
                "- Keep turns brief, natural, respectful (1-2 spoken sentences).\n"
                "- If [OWNER WHISPER DIRECTIVE] arrives, obey it silently with the caller without exposing the whisper.\n"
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
                "  * Email / Gmail follow-ups: call 'get_gmail_messages' (and 'read_gmail_message' / 'send_gmail_message'). NEVER claim you lack mail access without calling 'get_gmail_messages' first.\n"
                "  * Ignore or Unsubscribe unwanted emails: call 'manage_gmail_ignore_rules' (action='add') and/or 'unsubscribe_gmail_sender'.\n"
                "  * WhatsApp messages & replies: call 'get_whatsapp_messages' (and 'send_whatsapp_reply').\n"
                "  * Facebook Page updates: call 'get_facebook_updates' (and 'reply_facebook_comment').\n"
                "  * Rooted SIM Call Summaries & Voice Recordings (Jio or ANY rooted SIM): call 'get_rooted_call_summaries' whenever Aman asks what calls Rahu attended or asks for call summaries/recordings.\n"
                "  * Scheduled Callbacks / Timers (1 hour, 2 hours, etc.) & Calling Aman's Secondary Number: call 'schedule_recall' (supports delivery_mode='in_app' or 'cellular_sim' + target_phone) OR 'call_owner_phone' for an immediate SIM call to Aman's alternate number."
                + ctx_notes
            )

        live_tools = [
            types.FunctionDeclaration(
                name="schedule_recall",
                description="Schedules a deferred AI callback or rooted-SIM phone call to Master Aman Kumar after any requested timer/delay (e.g. 60, 120, or 180 minutes).",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "interval_minutes": {
                            "type": "INTEGER",
                            "description": "Delay in minutes before calling Aman (e.g. 60 for 1 hour, 120 for 2 hours, 180 for 3 hours)"
                        },
                        "reason": {
                            "type": "STRING",
                            "description": "What update/summary to tell Aman when the callback triggers"
                        },
                        "delivery_mode": {
                            "type": "STRING",
                            "description": "'in_app' (ring Rahu Owner app, default) or 'cellular_sim' (dial Aman's secondary phone via active rooted SIM)"
                        },
                        "target_phone": {
                            "type": "STRING",
                            "description": "Secondary phone number to dial when delivery_mode='cellular_sim'"
                        },
                        "is_recurring": {
                            "type": "BOOLEAN",
                            "description": "Whether to repeat the call periodically"
                        }
                    },
                    "required": ["interval_minutes"]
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
                name="merge_conference_call",
                description="Call this function when Master Aman Kumar instructs you to add someone to the call, merge a call, or start a 3-way conference (e.g. 'वाई-फाई वेंडर को कॉल में मर्ज करो', 'अनमोल जी को लाइन पर लो', 'merge ISP provider', 'conference call karo', 'इनको भी कॉल पर जोड़ो').",
                behavior="NON_BLOCKING",
                parameters={
                    "type": "OBJECT",
                    "properties": {
                        "phone_number": {
                            "type": "STRING",
                            "description": "Phone number to dial and merge into conference (default: '9311190888' for ISP vendor Anmol ji)"
                        },
                        "contact_name": {
                            "type": "STRING",
                            "description": "Name of the person being added (e.g. 'अनमोल जी / ISP वेंडर')"
                        },
                        "goal": {
                            "type": "STRING",
                            "description": "Objective of adding them (e.g. 'वाई-फाई पासवर्ड और ब्रॉडबैंड क्रेडेंशियल मांगना')"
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
            )
        ]

        if is_owner and not is_in_call:
            live_tools.extend([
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
                "activity_handling": "NO_INTERRUPTION"
            },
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

        async with _connect_with_no_interruption_fallback() as session:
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

            if persona_mode == "in_call_copilot":
                # Co-pilot listens silently while Aman speaks directly to the caller
                pass
            elif is_in_call:
                if initial_prompt:
                    call_start_prompt = (
                        f"[SYSTEM DIRECTIVE: LIVE PHONE CALL ACTIVE] Caller on the line: {caller_number or 'unknown'}. "
                        f"Follow these call instructions immediately in polite Hindi/Hinglish: {initial_prompt}"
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
                    "[SYSTEM DIRECTIVE: SPOKEN OWNER BRIEFING] Master Aman Kumar has connected from his mobile device. "
                    "Speak immediately aloud in Hindi with commanding warmth and crisp audio (1-2 short sentences): "
                    "'नमस्ते अमन जी! राहु ऑटोनॉमस वॉयस कोर रेंडर और क्लाउडफ्लेयर क्लाउड पर 24/7 सक्रिय है। आज के लिए क्या निर्देश हैं?'"
                )
                await session.send_client_content(
                    turns=[types.Content(role="user", parts=[types.Part(text=greeting_prompt)])],
                    turn_complete=True
                )

            async def downstream():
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
                                            interval = int(c_args.get("interval_minutes", 60))
                                            reason = str(c_args.get("reason", "अमन जी का चेक-इन"))
                                            delivery_mode = str(c_args.get("delivery_mode", "in_app")).strip().lower()
                                            target_phone = str(c_args.get("target_phone", "")).strip()
                                            is_rec = bool(c_args.get("is_recurring", False))
                                            cb_entry = bridge_manager.add_scheduled_callback(
                                                delay_minutes=interval,
                                                topic=reason,
                                                mode=delivery_mode,
                                                target_phone=target_phone,
                                            )
                                            trigger_at = int(cb_entry["triggerAtMs"])
                                            item = {
                                                "intervalMinutes": interval,
                                                "reason": reason,
                                                "isRecurring": is_rec,
                                                "triggerAt": trigger_at,
                                                "deliveryMode": cb_entry["mode"],
                                                "targetPhone": target_phone,
                                                "status": "ACTIVE"
                                            }
                                            ACTIVE_CALL_SCHEDULES[websocket] = item
                                            await websocket.send_text(json.dumps({"type": "schedule_alarm", **item}))
                                            tool_payload = {
                                                "status": "SCHEDULED",
                                                "callback_id": cb_entry["id"],
                                                "interval_minutes": interval,
                                                "delivery_mode": cb_entry["mode"],
                                                "target_phone": target_phone,
                                                "reason": reason,
                                                "message": f"Scheduled {cb_entry['mode']} callback in {interval} minute(s): {reason}"
                                            }
                                        elif c_name == "get_active_schedules":
                                            sched_list = [c for c in bridge_manager.scheduled_callbacks if c.get("status") == "SCHEDULED"]
                                            tool_payload = {
                                                "active_schedules": sched_list,
                                                "count": len(sched_list),
                                                "has_active_schedule": len(sched_list) > 0,
                                                "message": f"{len(sched_list)} active callback schedule(s)."
                                            }
                                        elif c_name == "cancel_recall":
                                            ACTIVE_CALL_SCHEDULES.pop(websocket, None)
                                            cancelled_cnt = bridge_manager.cancel_scheduled_callbacks()
                                            await websocket.send_text(json.dumps({"type": "cancel_alarm"}))
                                            tool_payload = {"status": "CANCELLED", "cancelledCount": cancelled_cnt, "message": "All active scheduled callbacks cancelled."}
                                        elif c_name == "get_rooted_call_summaries" and is_owner:
                                            lim = int(c_args.get("limit", 10))
                                            calls = bridge_manager.recent_call_logs[:max(1, min(30, lim))]
                                            tool_payload = {
                                                "success": True,
                                                "count": len(calls),
                                                "calls": calls,
                                                "message": f"{len(calls)} रूटेड SIM कॉल रिकॉर्ड मिले।" if calls else "अभी तक कोई नई कॉल रिकॉर्ड नहीं है।"
                                            }
                                        elif c_name == "call_owner_phone" and is_owner:
                                            t_phone = str(c_args.get("target_phone", "")).strip()
                                            reason = str(c_args.get("reason", "जरूरी अपडेट")).strip()
                                            if not t_phone:
                                                tool_payload = {"success": False, "error": "target_phone आवश्यक है।"}
                                            else:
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
                                        elif c_name == "merge_conference_call":
                                            p_num = str(c_args.get("phone_number", "9311190888"))
                                            c_name_val = str(c_args.get("contact_name", "ISP वेंडर (अनमोल जी)"))
                                            goal = str(c_args.get("goal", "वाई-फाई पासवर्ड और ब्रॉडबैंड क्रेडेंशियल मांगना"))
                                            print(f"[GeminiLive Conference] Merging call with {c_name_val} ({p_num}). Goal: {goal}")
                                            await websocket.send_text(json.dumps({
                                                "type": "merge_conference_call",
                                                "phoneNumber": p_num,
                                                "contactName": c_name_val,
                                                "goal": goal
                                            }))
                                            tool_payload = {
                                                "status": "MERGING",
                                                "message": f"Dialing {c_name_val} ({p_num}) and merging into 3-way conference. Master Aman remains on the line listening. Tell Master Aman: 'जी अमन जी, मैं अभी अनमोल जी को लाइन पर जोड़ रहा हूँ, कृपया बने रहें।'"
                                            }
                                        elif c_name == "web_search":
                                            q = str(c_args.get("query", ""))
                                            print(f"[GeminiLive Search] Performing live web search for: '{q}'")
                                            search_results = await asyncio.to_thread(perform_instant_web_search, q)
                                            tool_payload = {"query": q, "results": search_results}
                                        elif c_name == "send_sms":
                                            p_num = str(c_args.get("phone_number", "")).strip()
                                            sms_msg = str(c_args.get("message", "")).strip()
                                            print(f"[GeminiLive SMS] Dispatching cellular SMS to '{p_num or 'current_caller'}': {sms_msg}")
                                            await websocket.send_text(json.dumps({"type": "send_sms", "phoneNumber": p_num, "message": sms_msg}))
                                            tool_payload = {
                                                "status": "SMS_DISPATCHED",
                                                "phone_number": p_num or "current_caller",
                                                "message": sms_msg
                                            }
                                        elif c_name == "get_gmail_messages" and is_owner:
                                            q = str(c_args.get("query", "in:inbox")).strip() or "in:inbox"
                                            max_res = int(c_args.get("max_results", 8))
                                            bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "getGmailMessages", {"query": q, "maxResults": max_res})
                                            tool_payload = bridge_res or {
                                                "success": False,
                                                "pc_offline": True,
                                                "error": "होम PC अभी ऑफ़लाइन है इसलिए Gmail वॉल्ट उपलब्ध नहीं हो सका; PC ऑन होते ही Gmail एक्सेस सक्रिय हो जाता है।"
                                            }
                                        elif c_name == "read_gmail_message" and is_owner:
                                            mid = str(c_args.get("message_id", "")).strip()
                                            bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "readGmailMessage", {"messageId": mid})
                                            tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC अभी ऑफ़लाइन है इसलिए Gmail संदेश पढ़ा नहीं जा सका।"}
                                        elif c_name == "send_gmail_message" and is_owner:
                                            bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "sendGmailMessage", {
                                                "to": str(c_args.get("to", "")),
                                                "subject": str(c_args.get("subject", "")),
                                                "bodyText": str(c_args.get("body_text", "")),
                                            })
                                            tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से Gmail डिस्पैच नहीं हो सका।"}
                                        elif c_name == "manage_gmail_ignore_rules" and is_owner:
                                            bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "manageGmailIgnoreRules", {
                                                "action": str(c_args.get("action", "list")),
                                                "sender": str(c_args.get("sender", "")),
                                                "domain": str(c_args.get("domain", "")),
                                                "keyword": str(c_args.get("keyword", "")),
                                                "reason": str(c_args.get("reason", "")),
                                            })
                                            tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से Gmail इग्नोर नियम अपडेट नहीं हो सके।"}
                                        elif c_name == "unsubscribe_gmail_sender" and is_owner:
                                            bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "unsubscribeGmailSender", {
                                                "messageId": str(c_args.get("message_id", "")),
                                                "sender": str(c_args.get("sender", "")),
                                                "alsoIgnore": c_args.get("also_ignore", True),
                                            })
                                            tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से अनसब्सक्राइब कार्रवाई नहीं हो सकी।"}
                                        elif c_name == "get_whatsapp_messages" and is_owner:
                                            lim = int(c_args.get("limit", 10))
                                            bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "getLatestWhatsAppMessages", {"limit": lim})
                                            tool_payload = bridge_res or {
                                                "success": False,
                                                "pc_offline": True,
                                                "error": "होम PC अभी ऑफ़लाइन है इसलिए WhatsApp इनबॉक्स उपलब्ध नहीं हो सका; PC ऑन होते ही WhatsApp चैट्स मिल जाएँगी।"
                                            }
                                        elif c_name == "send_whatsapp_reply" and is_owner:
                                            bridge_res = await asyncio.to_thread(execute_pc_bridge_tool, "sendWhatsAppReply", {
                                                "phone": str(c_args.get("recipient_phone", "")),
                                                "to": str(c_args.get("recipient_phone", "")),
                                                "message": str(c_args.get("message", "")),
                                            })
                                            tool_payload = bridge_res or {"success": False, "pc_offline": True, "error": "होम PC ऑफ़लाइन होने से WhatsApp संदेश नहीं भेजा जा सका।"}
                                        elif c_name == "get_facebook_updates" and is_owner:
                                            lim = int(c_args.get("limit", 5))
                                            tool_payload = await asyncio.to_thread(fetch_facebook_direct_updates, lim)
                                        elif c_name == "reply_facebook_comment" and is_owner:
                                            cid = str(c_args.get("comment_id", "")).strip()
                                            msg_txt = str(c_args.get("message", "")).strip()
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

                                        await session.send_tool_response(function_responses=[types.FunctionResponse(id=call.id, name=call.name, response=tool_payload)])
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

                                if response.server_content:
                                    sc = response.server_content
                                    if sc.interrupted:
                                        print("[GeminiLive Cloud Runner] Server interrupted signal suppressed unless explicit handover")
                                    if sc.model_turn:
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
                                        if session_recorder is not None:
                                            session_recorder.append_transcript("AI", sc.output_transcription.text)
                                        await websocket.send_text(json.dumps({
                                            "type": "output_transcript",
                                            "text": sc.output_transcription.text,
                                            "isDelta": True
                                        }))
                                    if sc.input_transcription and sc.input_transcription.text:
                                        if session_recorder is not None:
                                            session_recorder.append_transcript("Caller", sc.input_transcription.text)
                                        await websocket.send_text(json.dumps({
                                            "type": "input_transcript",
                                            "text": sc.input_transcription.text,
                                            "isDelta": True
                                        }))

                                    if sc.turn_complete:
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
                                    if session_recorder is not None:
                                        session_recorder.append_upstream_pcm(
                                            pcm_bytes,
                                            is_copilot_or_handover=ai_muted_handover,
                                            is_in_call=is_in_call,
                                        )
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

            down_task = asyncio.create_task(downstream())
            up_task = asyncio.create_task(upstream())

            done, pending = await asyncio.wait(
                [down_task, up_task],
                return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()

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
            except Exception as rec_fin_err:
                print(f"[CloudAudioRecorder] Finalize warning: {rec_fin_err}")

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(autonomous_scheduler_loop())
    asyncio.create_task(scheduled_callbacks_loop())

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
