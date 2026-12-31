"""Test-event detection, step reset rules and snippets (no database)."""
import shutil
import subprocess
from datetime import datetime, timedelta
from types import SimpleNamespace as NS
from zoneinfo import ZoneInfo

import pytest

from app.services import funnel_tracking_rules as r
from app.services.funnel_snippets import build_snippet

NY = ZoneInfo("America/New_York")


@pytest.mark.parametrize(
    "url,host",
    [
        ("http://localhost:5173/quiz?a=1", "localhost"),
        ("https://User:pw@Shop.Example.COM./x", "shop.example.com"),
        ("http://[::1]:3000/", "::1"),
        ("example.com:8080", "example.com"),
        ("null", None),
        ("", None),
        (None, None),
        (123, None),
        ("http://[bad", None),
    ],
)
def test_page_host(url, host):
    assert r.page_host(url) == host


@pytest.mark.parametrize("host", ["localhost", "app.localhost", "mac.local", "127.0.0.1", "192.168.1.4", "10.0.0.2", "::1"])
def test_local_hosts(host):
    assert r.is_local_host(host)


@pytest.mark.parametrize("host", ["example.com", "localhost.example.com", "8.8.8.8", "notlocal", None])
def test_public_hosts(host):
    assert not r.is_local_host(host)


def test_is_test_event():
    live = NS(env="production", test_hosts=["*.vercel.app", "preview.example.com"])
    assert r.is_test_event(live, "localhost")
    assert r.is_test_event(live, "x.vercel.app")
    assert r.is_test_event(live, "preview.example.com")
    assert not r.is_test_event(live, "vercel.app")
    assert not r.is_test_event(live, "example.com")
    assert not r.is_test_event(live, None)  # no host on a live funnel is real
    assert not r.is_test_event(NS(env=None, test_hosts=None), "example.com")
    assert r.is_test_event(NS(env="staging", test_hosts=None), "example.com")
    assert r.is_test_event(NS(env="Development", test_hosts=None), None)


def test_event_host_prefers_page_url():
    assert r.event_host({"page_url": "https://a.com/x"}, "https://b.com") == "a.com"
    assert r.event_host({}, "http://localhost:5173") == "localhost"
    assert r.event_host(None, None) is None


def test_clean_test_hosts():
    assert r.clean_test_hosts(["https://Preview.Example.com/x", "preview.example.com", "*.Vercel.app"]) == [
        "preview.example.com", "*.vercel.app",
    ]
    for bad in ("*.com", "*", "a b", "", "*.*.com", "ex%ample.com"):
        with pytest.raises(ValueError):
            r.clean_test_hosts([bad])
    with pytest.raises(ValueError):
        r.clean_test_hosts([f"h{i}.example.com" for i in range(21)])


def test_steps_window_and_note():
    lo, hi = datetime(2026, 12, 1), datetime(2027, 1, 1)
    never = NS(steps_changed_at=None)
    assert r.steps_window_start(never, lo) == lo and r.steps_note(never, lo, hi, NY) == (None, False)
    inside = NS(steps_changed_at=datetime(2026, 12, 11, 3))  # Dec 10, 10pm in New York
    assert r.steps_window_start(inside, lo) == inside.steps_changed_at
    note, before = r.steps_note(inside, lo, hi, NY)
    assert "Dec 10" in note and "Counting from then" in note and not before
    note, before = r.steps_note(inside, datetime(2026, 11, 1), datetime(2026, 12, 1), NY)
    assert before and "before the change" in note
    assert r.steps_note(inside, datetime(2026, 12, 12), hi, NY) == (None, False)


def test_parse_changed_at():
    assert r.parse_changed_at("2026-01-05", NY) == datetime(2026, 1, 5, 5)
    assert r.parse_changed_at("2026-01-05T10:00:00Z", NY) == datetime(2026, 1, 5, 10)
    assert r.parse_changed_at("2026-01-05T10:00:00", NY) == datetime(2026, 1, 5, 15)
    assert r.parse_changed_at(None, NY) is None
    for bad in ("yesterday", "2026-13-01", (datetime.utcnow() + timedelta(days=3)).isoformat() + "Z"):
        with pytest.raises(ValueError):
            r.parse_changed_at(bad, NY)


@pytest.mark.parametrize("bad", [None, [], ["q1"], [{"label": "x"}], [{"event_name": "a"}, {"event_name": " a "}], [{"event_name": "x" * 101}]])
def test_clean_steps_rejects(bad):
    with pytest.raises(ValueError):
        r.clean_steps(bad)


def _step(name):
    return NS(event_name=name)


def test_snippets_carry_page_url_and_no_query_string():
    for kind in ("visitor", "video", "steps"):
        out = build_snippet(kind, "f-1", [_step("q1")])
        assert "metadata.page_url = location.origin + location.pathname" in out["snippet"]
        assert "%(" not in out["snippet"] and "location.href" not in out["snippet"]


def test_steps_snippet_lists_question_steps_only():
    out = build_snippet("steps", "f", [_step("view:/a"), _step("video_play"), _step("q1"), _step("q2")])
    assert out["event_names"] == ["q1", "q2"]
    assert 'var STEPS = ["q1", "q2"]' in out["snippet"]
    with pytest.raises(ValueError):
        build_snippet("steps", "f", [])


def test_snippet_values_cannot_break_out():
    evil = "</script><script>alert(1)//'\"%(api)s"
    s = build_snippet("steps", "f", [_step(evil)])["snippet"]
    assert s.count("</script>") == 1 and s.count("<script>") == 1
    v = build_snippet("video", "f", video_selector=evil)["snippet"]
    assert v.count("</script>") == 1 and v.count("<script>") == 1
    with pytest.raises(ValueError):
        build_snippet("video", "f", event_prefix="x'+alert(1)+'")


@pytest.mark.skipif(not shutil.which("node"), reason="node not installed")
@pytest.mark.parametrize("kind", ["visitor", "video", "steps"])
def test_snippets_survive_blocked_storage(kind):
    """With cookies blocked, reading window.localStorage throws; the page must keep working."""
    code = build_snippet(kind, "f", [_step("q1")])["snippet"]
    code = code[code.index("<script>") + len("<script>") : code.rindex("</script>")]
    page = """
    const sent = [];
    const blocked = { get() { throw new Error('SecurityError'); }, configurable: true };
    globalThis.window = globalThis;
    Object.defineProperty(globalThis, 'localStorage', blocked);
    Object.defineProperty(globalThis, 'sessionStorage', blocked);
    globalThis.location = { origin: 'https://a.co', pathname: '/p', search: '' };
    globalThis.document = { referrer: '', readyState: 'complete', querySelector: () => null,
      querySelectorAll: () => [], addEventListener() {} };
    globalThis.fetch = (u, o) => { sent.push(JSON.parse(o.body).event_name); return Promise.resolve(); };
    """
    check = {"visitor": "sent[0] === 'view:/p'", "video": "true", "steps": "(sweepStep('q1'), sent[0] === 'q1')"}[kind]
    run = subprocess.run(
        ["node", "-e", f"{page}\n{code}\nif (!({check})) throw new Error('not sent'); process.exit(0);"],
        capture_output=True, text=True, timeout=30,
    )
    assert run.returncode == 0, run.stderr[-800:]
