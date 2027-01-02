"""
Autonomous Follow-Up Reconciliation & Self-Scheduling Engine for Rahu Ecosystem.

Detects:
1. Deferred human commitments made during calls (e.g., "कल ही मिल पाएगा मॉर्निंग में",
   "tomorrow morning", "शाम को कॉल करना") even if the live-call AI forgot to call `schedule_recall`.
2. Missed/overdue pending follow-ups recorded in D1 `/call-ledger` or `/caller-memory` that have
   no active `SCHEDULED`/`CLAIMED` job in Cloudflare D1 `/scheduled-calls`.
3. Stale outbound inquiries that failed to connect cleanly on initial dial (bounded retry with strict
   opt-out, wrong-number, owner-number, and deduplication guards).
4. Stale `telephony_crm_store.json` entries whose `lastCallDate` or `summary` fell behind real calls.
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

IST_TZ = timezone(timedelta(hours=5, minutes=30))

DEFAULT_IGNORED_LAST10 = {"0000000000", "1234567890", "9999999999", "9876543210", "9555555555"}

_NEGATIVE_STOP_RE = re.compile(
    r"(?:wrong\s*number|invalid\s*number|not\s*in\s*service|does\s*not\s*exist|"
    r"do\s*not\s*call|don'?t\s*call|stop\s*calling|not\s*interested|unsubscribe|"
    r"payment\s*declined|no-?reply|donotreply|"
    r"गलत\s*नंबर|दोबारा\s*कॉल\s*(?:मत|न)\s*कर|कॉल\s*बंद\s*कर|पेमेंट\s*अस्वीकार)",
    re.IGNORECASE,
)

_DEFERRAL_SIGNAL_RE = re.compile(
    r"(?:कल\s*(?:ही|को|तक)?\s*(?:मिल\s*पाएगा|मॉर्निंग|सुबह|दोपहर|शाम|बात|भेज|बता|दे)|"
    r"मॉर्निंग\s*में|कल\s*मॉर्निंग|कल\s*सुबह|सुबह\s*(?:बात|कॉल|मिल|संपर्क)|"
    r"दोपहर\s*(?:में|को|के\s*बाद)|शाम\s*(?:में|को)|थोड़ी\s*देर\s*में|"
    r"दोबारा\s*(?:संपर्क|कॉल|बात)|बाद\s*में\s*(?:बात|कॉल|बता)|"
    r"tomorrow(?:\s*(?:morning|afternoon|evening))?|next\s*morning|"
    r"call\s*(?:me\s*)?(?:back|later|tomorrow)|in\s*the\s*morning|"
    r"pendingFollowup|follow[- ]?up\s*(?:required|needed|tomorrow|morning))",
    re.IGNORECASE,
)

_RESOLVED_SIGNAL_RE = re.compile(
    r"(?:जानकारी\s*(?:मिल|प्राप्त\s*हो)\s*गई|क्रेडेंशियल\s*(?:मिल|दे\s*दिए)|"
    r"लॉगिन\s*सफल|समस्या\s*(?:हल|सुलझ)\s*हो\s*गई|credentials\s*(?:received|shared|verified)|"
    r"issue\s*resolved|already\s*provided)",
    re.IGNORECASE,
)


def normalize_last10(phone: str) -> str:
    digits = re.sub(r"\D", "", str(phone or ""))
    if len(digits) >= 10:
        return digits[-10:]
    return digits


def format_e164_in(phone: str) -> str:
    raw = str(phone or "").strip()
    last10 = normalize_last10(raw)
    if len(last10) == 10 and (raw.startswith("+91") or raw.startswith("91") or len(re.sub(r"\D", "", raw)) == 10):
        return f"+91{last10}"
    return raw or (f"+91{last10}" if len(last10) == 10 else "")


def _safe_ts_ms(val: Any) -> int:
    if isinstance(val, (int, float)) and val > 1_000_000_000_000:
        return int(val)
    if isinstance(val, (int, float)) and val > 1_000_000_000:
        return int(val * 1000)
    raw = str(val or "").strip()
    if not raw:
        return 0
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=IST_TZ)
        return int(dt.timestamp() * 1000)
    except Exception:
        return 0


def resolve_ist_followup_slot_ms(
    hint_or_text: str = "",
    reference_ms: Optional[int] = None,
    now_ms: Optional[int] = None,
) -> int:
    """
    Resolves a human/AI time hint (e.g. 'NEXT_MORNING_1030', 'tomorrow 10:30', 'कल सुबह',
    '2027-01-03 10:30', 'SAME_DAY_EVENING_1700', 'AFTER_2_HOURS') into an epoch-ms timestamp
    in IST, automatically clamping external vendor calls into 10:00–19:00 IST and rolling
    any already-elapsed slot forward to the next safe business slot relative to `now_ms`.
    """
    current_ms = int(now_ms if now_ms is not None else datetime.now(IST_TZ).timestamp() * 1000)
    ref_ms = int(reference_ms if reference_ms is not None else current_ms)
    ref_dt = datetime.fromtimestamp(ref_ms / 1000.0, tz=IST_TZ)
    now_dt = datetime.fromtimestamp(current_ms / 1000.0, tz=IST_TZ)
    raw = str(hint_or_text or "").strip()
    low = raw.lower()

    target: Optional[datetime] = None

    # 1. Explicit ISO date/time e.g. 2027-01-03 10:30 or 2027-01-03T10:30+05:30
    iso_m = re.search(r"(\d{4}-\d{2}-\d{2})(?:[T\s](\d{1,2}):(\d{2}))?", raw)
    if iso_m:
        try:
            y, mo, d = map(int, iso_m.group(1).split("-"))
            hh = int(iso_m.group(2)) if iso_m.group(2) is not None else 10
            mm = int(iso_m.group(3)) if iso_m.group(3) is not None else 30
            target = datetime(y, mo, d, hh, mm, 0, tzinfo=IST_TZ)
        except Exception:
            target = None

    # 2. Structured hints & clock expressions
    if target is None:
        hhmm_m = re.search(r"\b(\d{1,2}):(\d{2})\s*(am|pm)?\b", low)
        explicit_hm: Optional[Tuple[int, int]] = None
        if hhmm_m:
            h, m = int(hhmm_m.group(1)), int(hhmm_m.group(2))
            ampm = (hhmm_m.group(3) or "").lower()
            if ampm == "pm" and h < 12:
                h += 12
            elif ampm == "am" and h == 12:
                h = 0
            if 0 <= h <= 23 and 0 <= m <= 59:
                explicit_hm = (h, m)

        hrs_m = re.search(r"(?:after[_\s]*|in\s*)?(\d+)\s*(?:hours?|hrs?|घंट[ेा])", low)
        if "hours_offset" in low or hrs_m:
            hours = int(hrs_m.group(1)) if hrs_m else 2
            target = ref_dt + timedelta(hours=max(1, min(24, hours)))
        elif "कल" in low or "tomorrow" in low or "next_morning" in low or "next_business_day" in low:
            h, m = explicit_hm or (10, 30)
            target = (ref_dt + timedelta(days=1)).replace(hour=h, minute=m, second=0, microsecond=0)
        elif "मॉर्निंग" in low or "morning" in low or "सुबह" in low:
            h, m = explicit_hm or (10, 30)
            cand = ref_dt.replace(hour=h, minute=m, second=0, microsecond=0)
            if cand <= ref_dt + timedelta(minutes=15):
                cand = cand + timedelta(days=1)
            target = cand
        elif "afternoon" in low or "दोपहर" in low:
            h, m = explicit_hm or (14, 0)
            cand = ref_dt.replace(hour=h, minute=m, second=0, microsecond=0)
            if cand <= ref_dt + timedelta(minutes=15):
                cand = (ref_dt + timedelta(days=1)).replace(hour=10, minute=30, second=0, microsecond=0)
            target = cand
        elif "evening" in low or "शाम" in low:
            h, m = explicit_hm or (17, 0)
            cand = ref_dt.replace(hour=h, minute=m, second=0, microsecond=0)
            if cand <= ref_dt + timedelta(minutes=15):
                cand = (ref_dt + timedelta(days=1)).replace(hour=10, minute=30, second=0, microsecond=0)
            target = cand
        elif explicit_hm is not None:
            h, m = explicit_hm
            cand = ref_dt.replace(hour=h, minute=m, second=0, microsecond=0)
            if cand <= ref_dt + timedelta(minutes=5):
                cand = cand + timedelta(days=1)
            target = cand

    if target is None:
        # Default next business slot relative to reference_ms
        if 10 <= ref_dt.hour < 18:
            target = ref_dt + timedelta(hours=2)
        else:
            days_add = 0 if ref_dt.hour < 10 else 1
            target = (ref_dt + timedelta(days=days_add)).replace(hour=10, minute=30, second=0, microsecond=0)

    # Clamp into safe IST calling window [10:00, 19:00)
    if target.hour < 10:
        target = target.replace(hour=10, minute=30, second=0, microsecond=0)
    elif target.hour >= 19:
        target = (target + timedelta(days=1)).replace(hour=10, minute=30, second=0, microsecond=0)

    # If the target slot has already passed relative to current wall time, roll forward safely
    if int(target.timestamp() * 1000) <= current_ms + 60_000:
        if 10 <= now_dt.hour < 18:
            rolled = now_dt + timedelta(minutes=15)
            target = rolled
        else:
            days_add = 0 if now_dt.hour < 10 else 1
            target = (now_dt + timedelta(days=days_add)).replace(hour=10, minute=30, second=0, microsecond=0)

    return int(target.timestamp() * 1000)


def _transcript_to_text(transcript: Any) -> Tuple[str, int]:
    if not isinstance(transcript, list):
        return ("", 0)
    lines: List[str] = []
    human_turns = 0
    for turn in transcript:
        if not isinstance(turn, dict):
            continue
        spk = str(turn.get("speaker") or turn.get("role") or "").strip()
        txt = str(turn.get("text") or "").strip()
        if not txt:
            continue
        if spk.lower() in ("caller", "client", "user"):
            human_turns += 1
        lines.append(f"{spk}: {txt}")
    return ("\n".join(lines), human_turns)


def build_followup_goal(
    contact_name: str,
    prior_summary: str,
    pending_followup: str,
    crm_summary: str = "",
    original_goal: str = "",
    deferred_from_ist: str = "",
) -> str:
    who = contact_name or "संपर्क"
    ctx_note = pending_followup or prior_summary or crm_summary or "अधूरी जानकारी प्राप्त करना"
    extra_goal = f"\nमूल उद्देश्य: {original_goal[:500]}" if original_goal else ""
    crm_line = f"\nवेंडर प्रोफ़ाइल संदर्भ: {crm_summary[:250]}" if crm_summary else ""
    date_ref = f" ({deferred_from_ist})" if deferred_from_ist else ""
    return (
        f"आप अमन कुमार जी (Aman Tech Solutions / ANSHUKA) के आधिकारिक AI कोऑर्डिनेटर राहु बोल रहे हैं। "
        f"आप {who} को पिछली बातचीत{date_ref} के तय फॉलो-अप के लिए विनम्र कॉल कर रहे हैं।\n"
        f"महत्वपूर्ण संदर्भ: पिछली कॉल में अधूरा/टला हुआ विषय था — \"{ctx_note[:280]}\"।{crm_line}{extra_goal}\n"
        "कॉल के नियम: पहले 1 छोटा विनम्र अभिवादन करें, फिर पिछले वादे/संदर्भ का ज़िक्र करके सटीक जानकारी (या ID/पासवर्ड की स्पेलिंग एक-एक अक्षर कन्फर्म करके) मांगें। "
        "यदि वे अभी भी किसी दूसरे तय समय पर टालें, तो स्पष्ट समय कन्फर्म करके 'schedule_recall' चलाएं और विनम्रता से 'end_call' करें।"
    )


def detect_deferred_followup_candidate(
    phone_number: str,
    contact_name: str = "",
    transcript: Any = None,
    summary: str = "",
    pending_followup: str = "",
    deferred_time_hint: str = "",
    task_resolved: Optional[bool] = None,
    direction: str = "",
    duration_seconds: int = 0,
    outcome: str = "",
    goal: str = "",
    purpose: str = "",
    call_started_ms: Optional[int] = None,
    crm_summary: str = "",
    existing_scheduled_calls: Sequence[Dict[str, Any]] = (),
    owner_numbers_10: Iterable[str] = (),
    now_ms: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """
    Evaluates a single call (or latest call cluster for a phone) and returns a Cloudflare D1
    `/scheduled-calls` payload if an unscheduled deferral or missed actionable follow-up exists.
    Returns None if resolved, blocked, duplicate, or not actionable.
    """
    last10 = normalize_last10(phone_number)
    if len(last10) < 10:
        return None
    owner_set: Set[str] = {normalize_last10(n) for n in owner_numbers_10 if n}
    if last10 in owner_set or last10 in DEFAULT_IGNORED_LAST10:
        return None

    current_ms = int(now_ms if now_ms is not None else datetime.now(IST_TZ).timestamp() * 1000)
    started_ms = int(call_started_ms or current_ms)

    # Check existing D1 /scheduled-calls state for this phone number
    dispatched_or_failed_after_last_call = 0
    for sc in existing_scheduled_calls:
        if not isinstance(sc, dict):
            continue
        if normalize_last10(str(sc.get("phoneNormalized") or sc.get("phoneNumber") or "")) != last10:
            continue
        st = str(sc.get("status") or "").upper()
        if st in ("SCHEDULED", "CLAIMED"):
            return None  # Active schedule already exists
        sc_ts = _safe_ts_ms(sc.get("updatedAtMs") or sc.get("scheduledForMs") or sc.get("createdAtMs"))
        if st in ("CANCELLED_BY_OWNER", "ABANDONED_WRONG_NUMBER") and sc_ts >= started_ms:
            return None
        if st in ("DISPATCHED", "FAILED") and sc_ts >= started_ms - 48 * 3600 * 1000:
            dispatched_or_failed_after_last_call += 1

    tx_text, human_turns = _transcript_to_text(transcript)
    combined = "\n".join(x for x in (tx_text, summary, pending_followup, goal, purpose) if x)

    if _NEGATIVE_STOP_RE.search(combined):
        return None
    if task_resolved is True or _RESOLVED_SIGNAL_RE.search("\n".join(x for x in (tx_text, summary) if x)):
        return None

    hint = str(deferred_time_hint or "").strip()
    if hint.upper() == "NONE":
        hint = ""

    has_deferral = bool(
        hint
        or _DEFERRAL_SIGNAL_RE.search(tx_text)
        or _DEFERRAL_SIGNAL_RE.search(summary)
        or (pending_followup and _DEFERRAL_SIGNAL_RE.search(pending_followup))
    )

    # Actionable outbound goal that failed to get a human reply on call
    is_actionable_outbound = (
        str(direction or "").lower() == "outbound"
        and bool(str(goal or purpose).strip())
        and (human_turns == 0 or str(outcome or "").lower() == "unanswered" or int(duration_seconds or 0) < 15)
    )

    if not has_deferral and not is_actionable_outbound:
        return None

    # Enforce strict retry ceiling when no human conversation confirmed a new commitment
    if not has_deferral and dispatched_or_failed_after_last_call >= 2:
        return None
    if has_deferral and dispatched_or_failed_after_last_call >= 4:
        return None

    slot_source_hint = hint or pending_followup or tx_text or summary
    scheduled_for_ms = resolve_ist_followup_slot_ms(
        hint_or_text=slot_source_hint,
        reference_ms=started_ms,
        now_ms=current_ms,
    )

    when_ist = datetime.fromtimestamp(started_ms / 1000.0, tz=IST_TZ).strftime("%d %b %Y, %I:%M %p IST")
    followup_reason = pending_followup or summary or purpose or "फॉलो-अप कॉल"
    built_goal = build_followup_goal(
        contact_name=contact_name or format_e164_in(phone_number),
        prior_summary=summary,
        pending_followup=pending_followup,
        crm_summary=crm_summary,
        original_goal=goal,
        deferred_from_ist=when_ist,
    )

    return {
        "phoneNumber": format_e164_in(phone_number),
        "phoneNormalized": last10,
        "contactName": (contact_name or crm_summary.split(".")[0][:40] or format_e164_in(phone_number)).strip(),
        "goal": built_goal,
        "subject": f"Auto-reconciled follow-up: {followup_reason[:95]}",
        "channel": "voice_call",
        "scheduledForMs": scheduled_for_ms,
        "dedupeActive": True,
        "reasonKind": "human_deferral" if has_deferral else "unanswered_outbound_retry",
        "deferredFromMs": started_ms,
    }


def reconcile_ecosystem_state(
    calls: Sequence[Dict[str, Any]],
    scheduled_calls: Sequence[Dict[str, Any]],
    caller_memory_entries: Optional[Dict[str, Any]] = None,
    crm_contacts: Optional[Dict[str, Any]] = None,
    owner_numbers_10: Iterable[str] = (),
    now_ms: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Audits D1 `/call-ledger` + `/caller-memory` + `/scheduled-calls` + CRM contacts together.
    For every external phone whose latest call stream ended with an unresolved deferral / pending
    action item (and has no newer resolved call and no active D1 scheduled call), produces:
      - `toSchedule`: list of D1 `/scheduled-calls` POST payloads
      - `crmUpdates`: list of `{phoneNormalized, lastCallDateIso, summary, pendingFollowup}` updates
    """
    current_ms = int(now_ms if now_ms is not None else datetime.now(IST_TZ).timestamp() * 1000)
    owner_set: Set[str] = {normalize_last10(n) for n in owner_numbers_10 if n}

    # Build CRM lookup by last10
    crm_by_10: Dict[str, Dict[str, Any]] = {}
    for k, v in (crm_contacts or {}).items():
        if not isinstance(v, dict):
            continue
        p10 = normalize_last10(str(v.get("phoneNumber") or k))
        if p10:
            crm_by_10[p10] = v

    mem_by_10: Dict[str, Dict[str, Any]] = {}
    for k, v in (caller_memory_entries or {}).items():
        if not isinstance(v, dict):
            continue
        p10 = normalize_last10(str(v.get("phoneNumber") or k))
        if p10:
            mem_by_10[p10] = v

    # Group calls per external last10 sorted newest-first
    calls_by_10: Dict[str, List[Dict[str, Any]]] = {}
    for c in calls:
        if not isinstance(c, dict):
            continue
        p10 = normalize_last10(str(c.get("phoneNormalized") or c.get("phoneNumber") or c.get("caller") or ""))
        if len(p10) < 10 or p10 in owner_set or p10 in DEFAULT_IGNORED_LAST10:
            continue
        calls_by_10.setdefault(p10, []).append(c)

    for p10 in calls_by_10:
        calls_by_10[p10].sort(
            key=lambda x: _safe_ts_ms(x.get("startedAtMs") or x.get("startedAt") or x.get("timestamp")),
            reverse=True,
        )

    to_schedule: List[Dict[str, Any]] = []
    crm_updates: List[Dict[str, Any]] = []

    for p10, cluster in calls_by_10.items():
        latest = cluster[0]
        latest_ms = _safe_ts_ms(latest.get("startedAtMs") or latest.get("startedAt") or latest.get("timestamp"))
        crm = crm_by_10.get(p10) or {}
        mem = mem_by_10.get(p10) or {}

        # Merge best human-spoken context within the same 4h session window (e.g. a brief 17s "Hello." redial right after a deferral call)
        recent_window = [
            c for c in cluster
            if latest_ms - _safe_ts_ms(c.get("startedAtMs") or c.get("startedAt") or c.get("timestamp")) <= 4 * 3600 * 1000
        ]
        best_human_call = latest
        best_score = (-1, -1, -1)
        for idx, c in enumerate(recent_window):
            c_tx, h_turns = _transcript_to_text(c.get("transcript"))
            c_sum = str(c.get("summary") or "")
            if idx == 0 and (_RESOLVED_SIGNAL_RE.search(c_tx + "\n" + c_sum) or _NEGATIVE_STOP_RE.search(c_tx + "\n" + c_sum)):
                best_human_call = c
                break
            has_def = 1 if (_DEFERRAL_SIGNAL_RE.search(c_tx) or _DEFERRAL_SIGNAL_RE.search(c_sum)) else 0
            dur = int(c.get("durationSeconds") or 0)
            score = (has_def, h_turns, dur)
            if score > best_score:
                best_score = score
                best_human_call = c

        best_ms = _safe_ts_ms(best_human_call.get("startedAtMs") or best_human_call.get("startedAt") or best_human_call.get("timestamp"))
        contact_name = str(
            crm.get("displayName")
            or mem.get("displayName")
            or latest.get("contactName")
            or format_e164_in(p10)
        ).strip()
        crm_summary = str(crm.get("summary") or crm.get("notes") or mem.get("summary") or "").strip()

        # Check if CRM lastCallDate is stale behind latest real call
        crm_last_ms = _safe_ts_ms(crm.get("lastCallDate"))
        if latest_ms > crm_last_ms + 60_000 and str(best_human_call.get("summary") or "").strip():
            crm_updates.append({
                "phoneNormalized": p10,
                "phoneNumber": format_e164_in(p10),
                "displayName": contact_name,
                "lastCallDateIso": datetime.fromtimestamp(latest_ms / 1000.0, tz=timezone.utc).isoformat(),
                "summary": str(best_human_call.get("summary") or "").strip(),
            })

        # Pick explicit goal/purpose from cluster (since inbound-tagged Phone Hardware Recorder rows may omit goal)
        cluster_goal = ""
        cluster_purpose = ""
        for c in cluster:
            if not cluster_goal and str(c.get("goal") or "").strip():
                cluster_goal = str(c.get("goal") or "").strip()
            if not cluster_purpose and str(c.get("purpose") or "").strip():
                cluster_purpose = str(c.get("purpose") or "").strip()

        pending_items = mem.get("pendingActionItems") or []
        mem_pending = str(pending_items[-1] or "").strip() if pending_items else ""

        candidate = detect_deferred_followup_candidate(
            phone_number=str(latest.get("phoneNumber") or format_e164_in(p10)),
            contact_name=contact_name,
            transcript=best_human_call.get("transcript") or latest.get("transcript"),
            summary=str(best_human_call.get("summary") or latest.get("summary") or ""),
            pending_followup=mem_pending,
            direction=str(latest.get("direction") or ("outbound" if cluster_goal else "")),
            duration_seconds=int(best_human_call.get("durationSeconds") or latest.get("durationSeconds") or 0),
            outcome=str(latest.get("outcome") or ""),
            goal=cluster_goal,
            purpose=cluster_purpose,
            call_started_ms=best_ms or latest_ms,
            crm_summary=crm_summary,
            existing_scheduled_calls=scheduled_calls,
            owner_numbers_10=owner_set,
            now_ms=current_ms,
        )
        if candidate:
            to_schedule.append(candidate)

    return {
        "auditedPhones": len(calls_by_10),
        "toSchedule": to_schedule,
        "crmUpdates": crm_updates,
    }


def upsert_telephony_crm_store(
    crm_path: str,
    phone_number: str,
    last_call_iso: str = "",
    summary: str = "",
    pending_followup: str = "",
    display_name: str = "",
) -> bool:
    """Safely updates `telephony_crm_store.json` with latest call outcome and timestamp."""
    last10 = normalize_last10(phone_number)
    if not last10 or not os.path.exists(crm_path):
        return False
    try:
        with open(crm_path, "r", encoding="utf-8") as f:
            data = json.load(f) or {}
        contacts = data.get("contacts")
        if not isinstance(contacts, dict):
            return False
        target_key = next((k for k in contacts if normalize_last10(k) == last10), None)
        if not target_key:
            return False
        entry = dict(contacts.get(target_key) or {})
        if display_name and not entry.get("displayName"):
            entry["displayName"] = display_name
        if last_call_iso:
            entry["lastCallDate"] = last_call_iso
        if summary:
            entry["lastCallSummary"] = summary
            # Keep original domain description while appending latest call status
            base_sum = str(entry.get("summary") or "").split(" | नवीनतम कॉल:")[0].strip()
            entry["summary"] = f"{base_sum} | नवीनतम कॉल: {summary[:220]}" if base_sum else summary
        if pending_followup:
            entry["pendingFollowup"] = pending_followup
        entry["updatedAt"] = int(datetime.now(timezone.utc).timestamp() * 1000)
        contacts[target_key] = entry
        data["lastUpdated"] = datetime.now(timezone.utc).isoformat()
        with open(crm_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False
