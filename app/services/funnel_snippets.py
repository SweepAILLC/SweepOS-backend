"""Tracking snippets for funnel pages. The web app and the MCP server both serve this text,
so a page tracked by an agent and one tracked by hand run the same code.

Three kinds, all posting to the public `/funnels/events` with the same visitor/session ids:
- visitor: one view per page load, with UTM and referrer.
- video:   play, watch time and percent milestones for `<video>` elements.
- steps:   `sweepStep('event_name')`, which the page calls as each question is completed.

Every value placed in the script goes through `_js`, which can't break out of the string or
the <script> tag. `page_url` never includes the query string or hash: those can carry an
email or token, and only the host matters (it tells test pages from live ones).
"""
from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Optional, Sequence

from app.core.config import settings
from app.services.funnel_dashboard import is_video_tracking_event_name

KINDS = ("visitor", "video", "steps")
VIDEO_PREFIXES = ("video", "vsl")
MAX_SELECTOR = 200


def _js(value: Any) -> str:
    """A JS literal that is safe inside an inline <script>."""
    text = json.dumps(value)  # ASCII only, so U+2028/2029 are already escaped
    return text.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")


def api_base() -> str:
    return (settings.BACKEND_PUBLIC_URL or settings.MCP_ISSUER_URL or "http://localhost:8000").rstrip("/")


_COMMON = """  var FUNNEL_ID = %(funnel_id)s;
  var API = %(api)s;
  function sid(storeName, key) {
    try {
      var store = window[storeName];  // reading it throws when the browser blocks storage
      var v = store.getItem(key);
      if (!v) { v = crypto.randomUUID(); store.setItem(key, v); }
      return v;
    } catch (e) { return null; }
  }
  var visitorId = sid('localStorage', 'sweep_vid');
  var sessionId = sid('sessionStorage', 'sweep_sid');
  function send(eventName, metadata) {
    metadata.page_url = location.origin + location.pathname;
    fetch(API + '/funnels/events', {
      method: 'POST', keepalive: true,
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        funnel_id: FUNNEL_ID,
        event_name: eventName,
        visitor_id: visitorId,
        session_id: sessionId,
        metadata: metadata
      })
    }).catch(function () {});
  }
"""

_UTM = """  function campaign() {
    var q = new URLSearchParams(location.search), utm = {};
    ['source', 'medium', 'campaign', 'term', 'content'].forEach(function (k) {
      var v = q.get('utm_' + k);
      if (v) utm[k] = v;
    });
    // Same normalizing as the view:<path> steps of a paired GoHighLevel funnel.
    var path = '/' + location.pathname.replace(/^\\/+|\\/+$/g, '').toLowerCase();
    var out = { path: path, referrer: document.referrer || null, utm: utm };
    return out;
  }
"""

_VISITOR = """  send('view:' + campaign().path.slice(0, 95), campaign());
"""

_STEPS = """  // The funnel's steps, in order. Call sweepStep('<event name>') when each one is completed.
  var STEPS = %(steps)s;
  window.sweepStep = function (eventName, metadata) {
    if (STEPS.indexOf(eventName) === -1) {
      console.warn('sweepStep: "' + eventName + '" is not a step of this funnel', STEPS);
      return;
    }
    // Once per session, so a refresh or a back button doesn't count the step twice.
    var key = 'sweep_step_' + FUNNEL_ID + '_' + eventName;
    try {
      if (sessionStorage.getItem(key)) return;
      sessionStorage.setItem(key, '1');
    } catch (e) {}
    var data = campaign();
    for (var k in metadata || {}) data[k] = metadata[k];
    send(eventName, data);
  };
"""

_VIDEO = """  var PREFIX = %(prefix)s;
  var HEARTBEAT_SEC = 15;
  var MILESTONES = [25, 50, 75, 90, 100];
  function loadState(key) {
    try {
      var raw = sessionStorage.getItem(key);
      if (raw) return JSON.parse(raw);
    } catch (e) {}
    return { started: false, ended: false, reached: {}, watchedSeconds: 0, lastHeartbeat: 0 };
  }
  function saveState(key, state) {
    try { sessionStorage.setItem(key, JSON.stringify(state)); } catch (e) {}
  }
  function wire(video, index) {
    var src = video.currentSrc || video.querySelector('source') && video.querySelector('source').src || '';
    var stateKey = 'sweep_vt_' + sessionId + '_' + (src || index);
    var state = loadState(stateKey);
    var lastTime = video.currentTime || 0;
    function percentComplete() {
      if (!video.duration || isNaN(video.duration)) return 0;
      return Math.min(100, Math.round((video.currentTime / video.duration) * 100));
    }
    function payload() {
      return {
        video_src: src,
        video_index: index,
        current_time: Math.round(video.currentTime * 10) / 10,
        duration: video.duration || null,
        percent: percentComplete(),
        watched_seconds: Math.round(state.watchedSeconds * 10) / 10
      };
    }
    video.addEventListener('play', function () {
      if (!state.started) {
        state.started = true;
        saveState(stateKey, state);
        send(PREFIX + '_play', payload());
      }
    });
    video.addEventListener('pause', function () {
      if (!video.ended) send(PREFIX + '_pause', payload());
    });
    video.addEventListener('timeupdate', function () {
      var t = video.currentTime;
      var delta = t - lastTime;
      // Only count forward, in-range playback as watched time; ignore big jumps (seeks/loops).
      if (!video.paused && delta > 0 && delta < 1.5) state.watchedSeconds += delta;
      lastTime = t;
      var pct = percentComplete();
      var dirty = false;
      MILESTONES.forEach(function (m) {
        if (pct >= m && !state.reached[m]) {
          state.reached[m] = true;
          dirty = true;
          send(PREFIX + '_' + m, payload());
        }
      });
      if (state.watchedSeconds - state.lastHeartbeat >= HEARTBEAT_SEC) {
        state.lastHeartbeat = state.watchedSeconds;
        dirty = true;
        send(PREFIX + '_watch_heartbeat', payload());
      }
      if (dirty) saveState(stateKey, state);
    });
    video.addEventListener('ended', function () {
      if (!state.ended) {
        state.ended = true;
        saveState(stateKey, state);
        send(PREFIX + '_complete', payload());
      }
    });
  }
  function init() {
    var videos = document.querySelectorAll(%(selector)s);
    for (var i = 0; i < videos.length; i++) wire(videos[i], i);
  }
  if (document.readyState === 'complete' || document.readyState === 'interactive') init();
  else document.addEventListener('DOMContentLoaded', init);
"""

_PLACEMENT = {
    "visitor": "Paste once in the <head> (or site-wide head code) of every page of the funnel.",
    "video": "Paste on the page that has the video, once. Don't add its events as steps.",
    "steps": (
        "Paste once in the <head> of the page with the questions, then call "
        "sweepStep('<event name>') when the visitor completes each question."
    ),
}


def build_snippet(
    kind: str,
    funnel_id: Any,
    steps: Sequence[Any] = (),
    *,
    video_selector: Optional[str] = None,
    event_prefix: Optional[str] = None,
) -> Dict[str, Any]:
    """{kind, snippet, placement, event_names}; ValueError on input the page couldn't use."""
    if kind not in KINDS:
        raise ValueError(f"kind must be one of: {', '.join(KINDS)}")
    values: Dict[str, str] = {"funnel_id": _js(str(funnel_id)), "api": _js(api_base())}
    events: List[str]
    if kind == "visitor":
        body, events = _UTM + _VISITOR, ["view:<path>"]
    elif kind == "steps":
        # Page views and video events have their own snippets.
        events = [
            s.event_name
            for s in steps
            if not s.event_name.startswith("view:") and not is_video_tracking_event_name(s.event_name)
        ]
        if not events:
            raise ValueError("This funnel has no question steps yet. Add its steps first.")
        values["steps"] = _js(events)
        body = _UTM + _STEPS
    else:
        prefix = (event_prefix or "video").strip().lower()
        if prefix not in VIDEO_PREFIXES:
            raise ValueError("event_prefix must be 'video' or 'vsl', or its events won't count as video")
        selector = (video_selector or "video").strip()
        if not selector or len(selector) > MAX_SELECTOR:
            raise ValueError(f"video_selector must be 1 to {MAX_SELECTOR} characters")
        values["prefix"], values["selector"] = _js(prefix), _js(selector)
        body = _VIDEO
        events = [f"{prefix}_{s}" for s in ("play", "pause", "25", "50", "75", "90", "100", "watch_heartbeat", "complete")]
    script = "<script>\n(function () {\n" + _fill(_COMMON + body, values) + "})();\n</script>"
    return {"kind": kind, "snippet": script, "placement": _PLACEMENT[kind], "event_names": events}


def _fill(template: str, values: Dict[str, str]) -> str:
    """Fill %(name)s slots in one pass, so a value can't be read as another slot."""
    return re.sub(r"%\((\w+)\)s", lambda m: values[m.group(1)], template)
