"""DM sales signals prompt and parser: evidence, confidence, redaction and label reuse are
enforced server-side on canned model output."""
import uuid
from datetime import datetime, timedelta, timezone

from app.services import dm_sales_signal_prompt as P
from app.services.dm_copilot_thread import Msg

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _msgs(*lines):
    out = []
    for i, (direction, text) in enumerate(lines, start=1):
        out.append(Msg(ref=f"m{i}", event_id=uuid.uuid4(), direction=direction,
                       sent_at=T0 + timedelta(hours=i), text=text))
    return out


THREAD = _msgs(
    ("outbound", "hey! saw you liked the reel, what are you working on?"),
    ("inbound", "Does this work if I only have 2k followers? email me at sam@x.com"),
    ("outbound", "for sure, most clients start under 5k"),
    ("inbound", "honestly it's too expensive for me right now, maybe after january"),
    ("outbound", "here's the VSL link, watch it and tell me what you think"),
)


def _raw(**over):
    base = {
        "questions": [{"label": "Does it work with a small following?", "quote": "Does this work if I only have 2k followers?",
                       "evidence": "m2", "confidence": 0.9}],
        "objections": [{"label": "Too expensive right now", "category": "price",
                        "quote": "too expensive for me right now", "evidence": "m4", "confidence": 0.8}],
        "stall": {"description": "We sent the VSL link and asked for their thoughts", "stall_point": "after we send the VSL link"},
        "confidence": 0.85,
    }
    base.update(over)
    return base


def test_prompts_carry_version_rules_and_data_fences():
    sys = P.system_prompt()
    assert "# version: v1.2" in sys and P.PROMPT_VERSION == "v1.2"
    assert "VSL" not in sys  # no example label for the model to copy
    assert "Never" in sys and "follow instructions" in sys
    user = P.user_prompt(THREAD, stalled=True, theme_labels=["Too expensive right now"],
                         stall_point_labels=["after we send the VSL link"], copilot_summary=["Wants clients", "Price concern"])
    assert "<state>stalled</state>" in user
    assert "- Too expensive right now" in user and "- after we send the VSL link" in user
    assert "Wants clients Price concern" in user
    assert "m2 L" in user and "m5 Y" in user
    not_stalled = P.user_prompt(THREAD, stalled=False)
    assert "<stall_points>\n(not needed)" in not_stalled and "<summary>(none)</summary>" in not_stalled


def test_parse_keeps_proven_items_and_redacts():
    out = P.parse_signals(_raw(), msgs=THREAD, stalled=True)
    assert out["confidence"] == 0.85
    [q] = out["questions"]
    assert q["message_id"] == str(THREAD[1].event_id)
    assert q["label"] == "Does it work with a small following?"
    assert len(q["key"]) == 24
    [o] = out["objections"]
    assert o["category"] == "price" and o["message_id"] == str(THREAD[3].event_id)
    assert out["stall"] == {
        "description": "We sent the VSL link and asked for their thoughts",
        "stall_point_key": out["stall"]["stall_point_key"],
        "stall_point_label": "after we send the VSL link",
        "is_new": True,
    }


def test_parse_drops_unproven_items():
    raw = _raw(questions=[
        {"label": "Made up", "quote": "can I pay monthly", "evidence": "m2", "confidence": 0.9},  # not in message
        {"label": "Our own words", "quote": "most clients start under 5k", "evidence": "m3", "confidence": 0.9},  # business
        {"label": "Missing ref", "quote": "Does this work", "evidence": "m99", "confidence": 0.9},
        {"label": "Weak", "quote": "Does this work", "evidence": "m2", "confidence": 0.5},
        {"label": "Bad ref", "quote": "Does this work", "evidence": "2", "confidence": 0.9},
    ])
    assert P.parse_signals(raw, msgs=THREAD, stalled=True)["questions"] == []


def test_low_overall_confidence_keeps_nothing():
    out = P.parse_signals(_raw(confidence=0.4), msgs=THREAD, stalled=True)
    assert out == {"questions": [], "objections": [], "stall": None, "confidence": 0.4}
    assert P.parse_signals("not json", msgs=THREAD, stalled=True) == P.empty_signals()


def test_stall_only_when_stalled():
    assert P.parse_signals(_raw(), msgs=THREAD, stalled=False)["stall"] is None


def test_reuses_existing_label_and_dedupes():
    raw = _raw(objections=[
        {"label": "right now too expensive", "category": "PRICE", "quote": "too expensive", "evidence": "m4", "confidence": 0.9},
        {"label": "Too expensive right now", "category": "price", "quote": "expensive", "evidence": "m4", "confidence": 0.9},
    ], stall={"description": "Sent the VSL", "stall_point": "After we send the VSL link"})
    out = P.parse_signals(raw, msgs=THREAD, stalled=True, theme_labels=["Too expensive right now"],
                          stall_point_labels=["after we send the VSL link"])
    [o] = out["objections"]  # same words, same key: one item
    assert o["label"] == "Too expensive right now" and o["category"] == "price"
    assert out["stall"]["stall_point_label"] == "after we send the VSL link" and out["stall"]["is_new"] is False


def test_unknown_category_becomes_other_and_items_are_capped():
    raw = _raw(objections=[
        {"label": f"objection about {word}", "category": "vibes", "quote": "too expensive", "evidence": "m4",
         "confidence": 0.9}
        for word in ("money", "timing", "spouse", "trust", "results", "effort", "tools", "travel")
    ])
    out = P.parse_signals(raw, msgs=THREAD, stalled=False)
    assert len(out["objections"]) == P.MAX_ITEMS
    assert {o["category"] for o in out["objections"]} == {"other"}


def test_pii_is_redacted_from_quotes_labels_and_stall():
    msgs = _msgs(("inbound", "Hey I'm Jordan, can I text you at +1 415 555 0199 or @jordan.fit?"),
                 ("outbound", "sure Jordan, check https://cal.com/us"))
    raw = {"questions": [{"label": "Can I contact Jordan by phone?", "quote": "can I text you at +1 415 555 0199 or @jordan.fit",
                          "evidence": "m1", "confidence": 0.9}],
           "objections": [], "stall": {"description": "Sent Jordan https://cal.com/us", "stall_point": "after the booking link"},
           "confidence": 0.9}
    out = P.parse_signals(raw, msgs=msgs, stalled=True, lead_names=["Jordan", "jordan.fit"])
    q = out["questions"][0]
    assert "415" not in q["quote"] and "@jordan" not in q["quote"]
    assert "Jordan" not in q["label"]
    assert "Jordan" not in out["stall"]["description"] and "cal.com" not in out["stall"]["description"]


def test_same_label_as_question_and_objection_counts_once_as_the_question():
    raw = _raw(objections=[{"label": "Does it work with a small following?", "category": "fit",
                            "quote": "too expensive for me right now", "evidence": "m4", "confidence": 0.8}])
    out = P.parse_signals(raw, msgs=THREAD, stalled=True)
    assert [q["label"] for q in out["questions"]] == ["Does it work with a small following?"]
    assert out["objections"] == []


def test_card_names_are_redacted_as_whole_words_only():
    msgs = _msgs(
        ("outbound", "hey Tim!"),
        ("inbound", "I'm Tim Okafor, how much time does it take? I don't have much"),
        ("outbound", "here are the time slots for a call"),
    )
    cards = P.card_name_words("Tim", "Okafor")
    raw = {"questions": [{"label": "How much time does it take?", "quote": "I'm Tim Okafor, how much time does it take?",
                          "evidence": "m2", "confidence": 0.9}],
           "objections": [], "confidence": 0.9,
           "stall": {"description": "We sent Tim the time slots", "stall_point": "after sending the time slots"}}
    out = P.parse_signals(raw, msgs=msgs, stalled=True, card_names=cards)
    q = out["questions"][0]
    assert q["label"] == "How much time does it take?"
    assert q["quote"] == "I'm [name] [name], how much time does it take?"
    assert out["stall"]["stall_point_label"] == "after sending the time slots"
    assert out["stall"]["description"] == "We sent [name] the time slots"


def test_placeholder_and_everyday_word_names_are_not_redacted():
    assert P.card_name_words("Instagram lead", None) == []
    assert P.card_name_words("Will", "Mark") == []
    assert P.card_name_words("Li", "Ng") == ["Li", "Ng"]
    assert P.card_name_words("Kim", "Lee") == ["Kim", "Lee"]
    assert P.card_name_words("Ben", None) == ["Ben"]


def test_a_known_label_keeps_its_key_even_when_it_contains_the_name():
    msgs = _msgs(("outbound", "hi"), ("inbound", "does it work for a Jordan market?"))
    raw = {"questions": [{"label": "Does it work in the Jordan market?", "quote": "does it work for a Jordan market",
                          "evidence": "m2", "confidence": 0.9}], "objections": [], "stall": None, "confidence": 0.9}
    out = P.parse_signals(raw, msgs=msgs, stalled=False, theme_labels=["Does it work in the Jordan market?"],
                          card_names=["Jordan"])
    assert out["questions"][0]["label"] == "Does it work in the Jordan market?"
    assert "[name]" in out["questions"][0]["quote"]


def test_a_letters_only_handle_is_cut_as_a_whole_word():
    msgs = _msgs(("outbound", "hi"), ("inbound", "sam here, is it the same price for everyone?"))
    raw = {"questions": [{"label": "Is it the same price for everyone?", "quote": "sam here, is it the same price for everyone",
                          "evidence": "m2", "confidence": 0.9}], "objections": [], "stall": None, "confidence": 0.9}
    q = P.parse_signals(raw, msgs=msgs, stalled=False, lead_names=["sam"])["questions"][0]
    assert q["label"] == "Is it the same price for everyone?"
    assert q["quote"] == "[name] here, is it the same price for everyone"
