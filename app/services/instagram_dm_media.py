"""Photos, videos and voice notes in Instagram DMs, streamed from Meta's CDN.

Sweep does not keep copies. Ingest stores each attachment's type and Meta CDN link
(encrypted); the inbox fetches the file through the backend when someone opens the thread.
Meta's links are signed and expire: on a 403/404/410 the message is read again from the
Graph API for a fresh link.

Only Meta hosts are fetched (no SSRF through a forged link), redirects are checked against
the same list, and files are capped in size.
"""
from __future__ import annotations

import json
import logging
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

import httpx
from sqlalchemy.orm import Session
from sqlalchemy.orm.exc import ObjectDeletedError, StaleDataError

from app.core.encryption import decrypt_token
from app.models.instagram_dm_event import InstagramDmEvent
from app.services import instagram_login_client as ig_login
from app.services import meta_graph_client as meta
from app.services.instagram_dm_ingest import encrypt_attachments, template_item

logger = logging.getLogger(__name__)

ALLOWED_HOST_SUFFIXES = (".fbcdn.net", ".cdninstagram.com", ".fbsbx.com")
ALLOWED_HOSTS = {"lookaside.fbsbx.com", "lookaside.instagram.com"}
MAX_BYTES = 25 * 1024 * 1024
MAX_REDIRECTS = 3
# httpx timeouts are per read; a CDN trickling bytes would hold a web worker. Cap the whole fetch.
DOWNLOAD_DEADLINE_SEC = 45.0
EXPIRED_STATUSES = {403, 404, 410}
# Content types served inline; anything else is a download.
INLINE_PREFIXES = ("image/", "video/", "audio/")


class MediaError(Exception):
    def __init__(self, message: str, *, status_code: int = 502):
        super().__init__(message)
        self.status_code = status_code


class MediaExpired(Exception):
    pass


def allowed_url(url: Optional[str]) -> bool:
    if not isinstance(url, str):
        return False
    try:
        parsed = urlparse(url)
        port = parsed.port
    except ValueError:
        return False
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or not host or parsed.username or parsed.password:
        return False
    if port not in (None, 443):
        return False
    return host in ALLOWED_HOSTS or host.endswith(ALLOWED_HOST_SUFFIXES)


INSTAGRAM_PAGE_HOSTS = {"instagram.com", "www.instagram.com"}


def instagram_page_link(url: Optional[str]) -> Optional[str]:
    """An https link to a page on instagram.com (a shared reel or post), else None."""
    if not isinstance(url, str):
        return None
    try:
        parsed = urlparse(url)
    except ValueError:
        return None
    if parsed.scheme == "https" and (parsed.hostname or "").lower() in INSTAGRAM_PAGE_HOSTS and not parsed.username:
        return url
    return None


def _normalize(item: Dict[str, str]) -> Dict[str, str]:
    """Shared reels and posts arrive with an instagram.com page link, not a file: keep it as a link."""
    url = item.get("url")
    if url and not allowed_url(url):
        item = {k: v for k, v in item.items() if k != "url"}
        page = instagram_page_link(url)
        if page:
            item["link"] = page
    return item


def read_attachments(event: InstagramDmEvent) -> List[Dict[str, str]]:
    if not event.attachments_encrypted:
        return []
    try:
        items = json.loads(decrypt_token(event.attachments_encrypted))
    except Exception:
        logger.warning("instagram_dm media: could not read attachments event=%s", event.id)
        return []
    return [_normalize(i) for i in items if isinstance(i, dict)] if isinstance(items, list) else []


# Kinds that are files on Meta's CDN; with no stored link, /media/{index} asks the Graph API.
STREAMABLE_TYPES = {"image", "video", "audio", "file", "story", "story_mention"}
# Legacy media messages looked up per thread view (one Graph call each).
BACKFILL_PER_VIEW = 10


def is_legacy_media(event: InstagramDmEvent) -> bool:
    """A media message stored before attachment links were kept."""
    return not event.attachments_encrypted and event.message_type == "media"


def needs_backfill(event: InstagramDmEvent) -> bool:
    """Legacy media, or a message the history import stored empty (shares, stories, link cards
    and unsupported kinds were not asked for then)."""
    if is_legacy_media(event):
        return True
    return event.message_type == "unknown" and not event.attachments_encrypted and not event.text_encrypted


def public_attachments(event: InstagramDmEvent) -> List[Dict[str, Any]]:
    """What the inbox may see: type and title per attachment, never the CDN link."""
    items = read_attachments(event)
    if not items and is_legacy_media(event):
        return [{"index": 0, "type": "file", "title": None, "link": None, "has_media": True}]
    return [
        {
            "index": i,
            "type": a.get("type") or "file",
            "title": a.get("title"),
            # Link cards and instagram.com pages only; CDN file links stay server-side.
            "link": a.get("link"),
            # Whether /media/{index} can stream a file for it.
            "has_media": bool(a.get("url")) or (a.get("type") in STREAMABLE_TYPES and not a.get("link")),
        }
        for i, a in enumerate(items)
    ]


def download(url: str) -> Tuple[bytes, str]:
    """Fetch one Meta CDN file: (bytes, content type). Raises MediaExpired or MediaError."""
    deadline = time.monotonic() + DOWNLOAD_DEADLINE_SEC
    for _ in range(MAX_REDIRECTS + 1):
        if not allowed_url(url):
            raise MediaError("This attachment is not hosted by Instagram.", status_code=422)
        try:
            with httpx.stream("GET", url, timeout=20.0, follow_redirects=False) as resp:
                if resp.status_code in (301, 302, 303, 307, 308):
                    url = urljoin(url, resp.headers.get("location", ""))
                    continue
                if resp.status_code in EXPIRED_STATUSES:
                    raise MediaExpired()
                if resp.status_code >= 400:
                    raise MediaError("Instagram did not return the attachment.")
                declared = resp.headers.get("content-length")
                if declared and declared.isdigit() and int(declared) > MAX_BYTES:
                    raise MediaError("Attachment is too large to show here.", status_code=413)
                chunks: List[bytes] = []
                size = 0
                for chunk in resp.iter_bytes():
                    if time.monotonic() > deadline:
                        raise MediaError("Instagram took too long to send the attachment.", status_code=504)
                    size += len(chunk)
                    if size > MAX_BYTES:
                        raise MediaError("Attachment is too large to show here.", status_code=413)
                    chunks.append(chunk)
                ctype = (resp.headers.get("content-type") or "application/octet-stream").split(";")[0].strip().lower()
                return b"".join(chunks), ctype
        except httpx.HTTPError as e:
            raise MediaError("Could not reach Instagram for the attachment.") from e
    raise MediaError("Too many redirects for the attachment.")


def _first_url(node: Any) -> Optional[str]:
    """First Meta CDN link in a Graph API attachment object, wherever Meta put it."""
    if isinstance(node, str):
        return node if allowed_url(node) else None
    if isinstance(node, dict):
        for key in ("url", "file_url", "image_data", "video_data", "audio_data", "payload", "preview_url"):
            if key in node:
                found = _first_url(node[key])
                if found:
                    return found
        for value in node.values():
            found = _first_url(value)
            if found:
                return found
    if isinstance(node, list):
        for value in node:
            found = _first_url(value)
            if found:
                return found
    return None


UNSUPPORTED = "unsupported"


def graph_items(login_type: str, token: str, mid: str) -> Optional[List[Dict[str, str]]]:
    """The message's attachments as the Graph API returns them now (None if it could not be read).

    Order matches what ingest stores: attachments, then shared posts, then the story. A message
    Meta won't hand to apps comes back as a single {"type": "unsupported"} item.
    """
    params = {"fields": "attachments,shares,story,is_unsupported", "access_token": token}
    try:
        if login_type == "instagram_login":
            data = ig_login._get(f"{ig_login._graph_version()}/{mid}", params)
        else:
            data = meta._get(mid, params)
    except (ig_login.InstagramLoginError, meta.MetaGraphError) as e:
        logger.warning("instagram_dm media: graph read failed: %s", type(e).__name__)
        return None
    raw = data.get("attachments") if isinstance(data, dict) else None
    nodes = raw.get("data") if isinstance(raw, dict) else raw
    out: List[Dict[str, str]] = []
    for node in nodes if isinstance(nodes, list) else []:
        if not isinstance(node, dict):
            continue
        if isinstance(node.get("generic_template"), dict):
            out.append(template_item(node["generic_template"]))
            continue
        kind = (
            "image" if "image_data" in node else "video" if "video_data" in node
            else "audio" if "audio_data" in node else "file"
        )
        item = {"type": kind}
        url = _first_url(node)
        if url:
            item["url"] = url
        out.append(item)
    shares = data.get("shares") if isinstance(data, dict) else None
    for share in (shares.get("data") or []) if isinstance(shares, dict) else []:
        page = instagram_page_link(share.get("link")) if isinstance(share, dict) else None
        if page:
            out.append({"type": "share", "link": page})
    story = data.get("story") if isinstance(data, dict) and isinstance(data.get("story"), dict) else {}
    for key, kind in (("mention", "story_mention"), ("reply_to", "story")):
        node = story.get(key)
        if isinstance(node, dict):
            item = {"type": kind}
            if allowed_url(node.get("link")):
                item["url"] = node["link"]
            out.append(item)
    if not out and isinstance(data, dict) and data.get("is_unsupported"):
        return [{"type": UNSUPPORTED}]
    return out


def fresh_urls(login_type: str, token: str, mid: str) -> List[Optional[str]]:
    """One fresh CDN link per attachment, in order."""
    return [i.get("url") for i in graph_items(login_type, token, mid) or []]


def backfill_legacy(db: Session, org_id: uuid.UUID, events: List[InstagramDmEvent]) -> None:
    """Fill in attachments for media stored before links were kept, and for messages the history
    import stored empty. Best effort, bounded."""
    from app.services.instagram_dm_profiles import _allowed
    from app.services.instagram_dm_send import SendError, _connection

    legacy = [e for e in events if needs_backfill(e)][:BACKFILL_PER_VIEW]
    if not legacy:
        return
    try:
        login_type, token, _scope, _account = _connection(db, org_id)
    except SendError:
        return
    for event in legacy:
        if not _allowed(org_id):
            break
        items = graph_items(login_type, token, event.raw_ig_message_id)
        if items is None or not items:
            # Not readable through this connection (or gone): stop asking.
            event.message_type = "unavailable"
            continue
        if items[0]["type"] == UNSUPPORTED:
            event.message_type = UNSUPPORTED
            continue
        event.attachments_encrypted = encrypt_attachments(items)
        kinds = [i["type"] for i in items]
        event.message_type = "story_reply" if "story" in kinds else kinds[0]
    db.commit()


def fetch_attachment(db: Session, org_id: uuid.UUID, event: InstagramDmEvent, index: int) -> Tuple[bytes, str]:
    from app.services.instagram_dm_send import SendError, _connection

    items = read_attachments(event)
    legacy = not items and is_legacy_media(event)
    if not legacy and (index < 0 or index >= len(items)):
        raise MediaError("Attachment not found.", status_code=404)
    if items and not items[index].get("url") and items[index].get("link"):
        raise MediaError("This attachment is a link, not a file.", status_code=422)
    url = items[index].get("url") if items else None
    if url:
        try:
            return download(url)
        except MediaExpired:
            pass
    # Link expired (or never sent): read the message again for a fresh one.
    try:
        login_type, token, _scope, _account = _connection(db, org_id)
    except SendError as e:
        raise MediaError(str(e), status_code=409) from e
    urls = fresh_urls(login_type, token, event.raw_ig_message_id)
    new_url = urls[index] if 0 <= index < len(urls) else None
    if not new_url:
        raise MediaError("This attachment is no longer available from Instagram.", status_code=410)
    if legacy:
        # Stored before attachment links were kept: record what the Graph API returned.
        items = [{"type": "file", **({"url": u} if u else {})} for u in urls]
    items[index]["url"] = new_url
    event.attachments_encrypted = encrypt_attachments(items)
    db.commit()
    try:
        return download(new_url)
    except MediaExpired as e:
        raise MediaError("This attachment is no longer available from Instagram.", status_code=410) from e


# --- Voice note transcripts -------------------------------------------------------------

VOICE_TYPES = {"audio"}
TRANSCRIPT_FEATURE = "instagram_dm_voice_transcript"
_EXT = {"audio/mp4": "m4a", "audio/mpeg": "mp3", "audio/ogg": "ogg", "audio/wav": "wav", "audio/webm": "webm",
        "video/mp4": "mp4", "audio/aac": "m4a", "audio/x-m4a": "m4a"}


def read_transcript(event: InstagramDmEvent) -> Optional[str]:
    if not event.transcript_encrypted:
        return None
    try:
        return decrypt_token(event.transcript_encrypted)
    except Exception:
        logger.warning("instagram_dm transcript: could not decrypt event=%s", event.id)
        return None


def voice_index(event: InstagramDmEvent) -> Optional[int]:
    for i, a in enumerate(read_attachments(event)):
        if a.get("type") in VOICE_TYPES:
            return i
    return None


def transcribe_voice_note(db: Session, org_id: uuid.UUID, event: InstagramDmEvent) -> str:
    """Whisper transcript of the message's voice note, made once and stored encrypted.

    Usage and cost go to llm_usage_event (feature instagram_dm_voice_transcript). The text
    is never logged.
    """
    from app.core.encryption import encrypt_token
    from app.services.instagram_transcript_service import TranscriptUnavailableError, _whisper_transcribe

    existing = read_transcript(event)
    if existing is not None:
        return existing
    index = voice_index(event)
    if index is None:
        raise MediaError("This message has no voice note.", status_code=422)
    from app.services.dm_sales_signal_service import still_connected

    if not still_connected(db, org_id):
        # Disconnecting Instagram stops all analysis: no DM audio goes to Whisper.
        raise MediaError("Instagram is disconnected. Reconnect it to transcribe voice notes.", status_code=409)
    event_id = event.id
    body, ctype = fetch_attachment(db, org_id, event, index)
    if not ctype.startswith(("audio/", "video/")):
        raise MediaError("This attachment is not audio.", status_code=422)
    try:
        text = _whisper_transcribe(
            body, f"voice-note.{_EXT.get(ctype, 'mp4')}", org_id, feature=TRANSCRIPT_FEATURE
        )
    except TranscriptUnavailableError as e:
        raise MediaError("Transcription is not set up for this workspace.", status_code=503) from e
    except httpx.HTTPError as e:
        logger.warning("instagram_dm transcript: whisper failed org=%s: %s", org_id, type(e).__name__)
        raise MediaError("Could not transcribe the voice note. Try again in a moment.") from e
    event.transcript_encrypted = encrypt_token(text)
    try:
        db.commit()
    except (StaleDataError, ObjectDeletedError) as e:  # the message was deleted while Whisper ran
        db.rollback()
        raise MediaError("This conversation was deleted.", status_code=404) from e
    logger.info("instagram_dm transcript: stored org=%s event=%s chars=%d", org_id, event_id, len(text))
    return text
