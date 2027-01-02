import json
import os
import tempfile
import unittest
from datetime import datetime

from followup_reconciler import (
    IST_TZ,
    detect_deferred_followup_candidate,
    reconcile_ecosystem_state,
    resolve_ist_followup_slot_ms,
    upsert_telephony_crm_store,
)


def _ms(iso_str: str) -> int:
    return int(datetime.fromisoformat(iso_str).timestamp() * 1000)


class FollowupReconcilerTests(unittest.TestCase):
    def test_resolve_morning_deferral_rolls_safely(self):
        call_ms = _ms("2027-01-01T22:16:14+05:30")
        early_next_morning = _ms("2027-01-02T08:00:00+05:30")
        slot_morning = resolve_ist_followup_slot_ms(
            "तो सर अभी तो नहीं मिल पाएगा, तो कल ही मिल पाएगा मॉर्निंग में।",
            reference_ms=call_ms,
            now_ms=early_next_morning,
        )
        self.assertEqual(slot_morning, _ms("2027-01-02T10:30:00+05:30"))

        evening_next_day = _ms("2027-01-02T20:36:00+05:30")
        slot_rolled = resolve_ist_followup_slot_ms(
            "कल ही मिल पाएगा मॉर्निंग में",
            reference_ms=call_ms,
            now_ms=evening_next_day,
        )
        self.assertEqual(slot_rolled, _ms("2027-01-03T10:30:00+05:30"))

    def test_detect_vikram_deferral_and_dedupe(self):
        cand = detect_deferred_followup_candidate(
            phone_number="+919311190888",
            contact_name="विक्रम सरकार",
            transcript=[
                {"speaker": "AI", "text": "हमें वाई-फाई राउटर का एडमिन लॉगिन आईडी और पासवर्ड चाहिए था।"},
                {"speaker": "Caller", "text": "तो सर अभी तो नहीं मिल पाएगा, तो कल ही मिल पाएगा मॉर्निंग में।"},
                {"speaker": "AI", "text": "ठीक है विक्रम जी, हम कल मॉर्निंग में बात कर लेंगे।"},
            ],
            summary="विक्रम ने बताया कि राउटर क्रेडेंशियल कल सुबह ही मिल पाएंगे।",
            call_started_ms=_ms("2027-01-01T22:16:14+05:30"),
            crm_summary="इंटरनेट वेंडर (PPPoE और राउटर पासवर्ड लेना है)",
            existing_scheduled_calls=[],
            owner_numbers_10={"8527920720"},
            now_ms=_ms("2027-01-02T20:36:00+05:30"),
        )
        self.assertIsNotNone(cand)
        self.assertEqual(cand["phoneNormalized"], "9311190888")
        self.assertEqual(cand["reasonKind"], "human_deferral")
        self.assertEqual(cand["scheduledForMs"], _ms("2027-01-03T10:30:00+05:30"))
        self.assertIn("पिछली बातचीत", cand["goal"])

        # Deduplicate when active SCHEDULED item already exists
        dup = detect_deferred_followup_candidate(
            phone_number="+919311190888",
            contact_name="विक्रम सरकार",
            transcript=[{"speaker": "Caller", "text": "कल ही मिल पाएगा मॉर्निंग में"}],
            existing_scheduled_calls=[{"phoneNormalized": "9311190888", "status": "SCHEDULED"}],
            owner_numbers_10={"8527920720"},
            now_ms=_ms("2027-01-02T20:36:00+05:30"),
        )
        self.assertIsNone(dup)

    def test_blocks_owner_optout_and_resolved(self):
        self.assertIsNone(
            detect_deferred_followup_candidate(
                phone_number="+918527920720",
                transcript=[{"speaker": "Caller", "text": "कल बात करेंगे"}],
                owner_numbers_10={"8527920720"},
            )
        )
        self.assertIsNone(
            detect_deferred_followup_candidate(
                phone_number="+919811112222",
                transcript=[{"speaker": "Caller", "text": "गलत नंबर है, दोबारा कॉल मत करना"}],
                owner_numbers_10={"8527920720"},
            )
        )
        self.assertIsNone(
            detect_deferred_followup_candidate(
                phone_number="+919811112222",
                summary="क्रेडेंशियल मिल गए और लॉगिन सफल रहा।",
                task_resolved=True,
                owner_numbers_10={"8527920720"},
            )
        )

    def test_reconcile_cluster_picks_prior_human_deferral_over_immediate_redial(self):
        res = reconcile_ecosystem_state(
            calls=[
                {
                    "phoneNumber": "+919311190888",
                    "phoneNormalized": "9311190888",
                    "startedAt": "2027-01-01T16:48:03Z",
                    "durationSeconds": 17,
                    "transcript": [{"speaker": "Caller", "text": "Hello."}],
                    "summary": "राहु ने दोबारा पूछा",
                },
                {
                    "phoneNumber": "+919311190888",
                    "phoneNormalized": "9311190888",
                    "startedAt": "2027-01-01T16:47:24Z",
                    "durationSeconds": 56,
                    "transcript": [
                        {"speaker": "Caller", "text": "तो सर अभी तो नहीं मिल पाएगा, तो कल ही मिल पाएगा मॉर्निंग में।"}
                    ],
                    "summary": "विक्रम सरकार ने कल सुबह बात करने को कहा",
                },
            ],
            scheduled_calls=[],
            crm_contacts={
                "9311190888": {
                    "phoneNumber": "9311190888",
                    "displayName": "अनमोल जी / विक्रम सरकार",
                    "lastCallDate": "2026-11-29T10:31:16.561Z",
                    "summary": "पुराना सारांश",
                }
            },
            owner_numbers_10={"8527920720"},
            now_ms=_ms("2027-01-02T20:36:00+05:30"),
        )
        self.assertEqual(len(res["toSchedule"]), 1)
        self.assertEqual(res["toSchedule"][0]["phoneNormalized"], "9311190888")
        self.assertEqual(len(res["crmUpdates"]), 1)

    def test_upsert_crm_store(self):
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "crm.json")
            with open(p, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "contacts": {
                            "9311190888": {
                                "phoneNumber": "9311190888",
                                "displayName": "विक्रम सरकार",
                                "summary": "राउटर क्रेडेंशियल लेना",
                                "lastCallDate": "2026-11-29T00:00:00Z",
                            }
                        }
                    },
                    f,
                    ensure_ascii=False,
                )
            ok = upsert_telephony_crm_store(
                p,
                "+919311190888",
                last_call_iso="2027-01-01T16:47:24Z",
                summary="कल सुबह बात होगी",
                pending_followup="सुबह कॉल करें",
            )
            self.assertTrue(ok)
            with open(p, "r", encoding="utf-8") as rf:
                updated = json.load(rf)["contacts"]["9311190888"]
            self.assertEqual(updated["lastCallDate"], "2027-01-01T16:47:24Z")
            self.assertEqual(updated["pendingFollowup"], "सुबह कॉल करें")


if __name__ == "__main__":
    unittest.main()
