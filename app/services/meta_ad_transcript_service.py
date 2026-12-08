"""Transcripts for Meta ads, the paid half of the Messaging Matrix input.

Order of preference per ad (cheapest first):
1. The ad is a boosted Instagram post that is already synced: reuse (or create) that
   post's transcript via instagram_transcript_service.transcribe_media.
2. The ad runs as an Instagram video that isn't synced (most ads: the media never ran
   organically): fetch its media_url with the ads token, download, Whisper.
3. The ad has a video: fetch Meta's short-lived `source` URL, download, Whisper. Meta
   often withholds `source` without Page permissions, hence step 2 first.
4. Image ad, or no speech could be read: use the ad copy (headline + primary text).
   A video ad that fell back to copy is retried after SPEECH_RETRY_HOURS, so the matrix
   reads what is said in the ad, not only what is written on it.

Only ads with at least AD_SPEND_FLOOR_CENTS of synced spend are transcribed, and at most
MAX_NEW_TRANSCRIPTS_PER_RUN per call, so Whisper cost stays bounded.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.instagram_media import InstagramMedia
from app.models.meta_ad import MetaAd
from app.models.meta_ad_insight_daily import MetaAdInsightDaily
from app.services import instagram_transcript_service as its
from app.services import meta_ads_client as mac

logger = logging.getLogger(__name__)

AD_SPEND_FLOOR_CENTS = 5000  # $50 lifetime synced spend
MAX_NEW_TRANSCRIPTS_PER_RUN = 40
SPEECH_RETRY_HOURS = 24  # a video ad stuck on its copy is retried for speech this often
# transcript_error prefix for a video that was read and has no usable speech (music only,
# too long for Whisper): not retried, so it isn't paid for again every day.
NO_SPEECH = "no speech:"
WHISPER_FEATURE = "meta_ad_transcript"

SOURCE_INSTAGRAM = "instagram"
SOURCE_WHISPER = "whisper"
SOURCE_AD_COPY = "ad_copy"


def ad_spend_cents_by_meta_id(db: Session, org_id: uuid.UUID) -> Dict[str, int]:
    """Total synced spend per ad (meta_ad_id -> cents), one grouped query."""
    rows = (
        db.query(MetaAdInsightDaily.entity_id, func.coalesce(func.sum(MetaAdInsightDaily.spend_cents), 0))
        .filter(MetaAdInsightDaily.org_id == org_id, MetaAdInsightDaily.level == "ad")
        .group_by(MetaAdInsightDaily.entity_id)
        .all()
    )
    return {str(entity_id): int(total or 0) for entity_id, total in rows}


def _find_instagram_media(db: Session, org_id: uuid.UUID, ig_media_id: str) -> Optional[InstagramMedia]:
    return (
        db.query(InstagramMedia)
        .filter(InstagramMedia.org_id == org_id, InstagramMedia.ig_media_id == ig_media_id)
        .first()
    )


def _set(ad: MetaAd, *, text: Optional[str], source: Optional[str], status: str, error: Optional[str] = None) -> None:
    ad.transcript = text[:50000] if text else None
    ad.transcript_source = source
    ad.transcript_status = status
    ad.transcript_error = error[:500] if error else None
    ad.transcribed_at = datetime.utcnow()


def _from_instagram(db: Session, org_id: uuid.UUID, ad: MetaAd) -> Optional[str]:
    if not ad.instagram_media_id:
        return None
    media = _find_instagram_media(db, org_id, ad.instagram_media_id)
    if media is None:
        return None  # not synced: _from_instagram_graph reads it
    if not (media.transcript_status == "ok" and media.transcript):
        if media.transcript_status != "unavailable" or not media.media_url:
            return None
        media = its.transcribe_media(db, org_id, media.id)
    return media.transcript if media.transcript_status == "ok" and media.transcript else None


def _from_instagram_graph(org_id: uuid.UUID, ad: MetaAd, token: str) -> Optional[str]:
    if not ad.instagram_media_id:
        return None
    url = mac.get_instagram_video_url(ig_media_id=ad.instagram_media_id, token=token)
    if not url:
        return None
    audio = its._download_media(url)  # signed and short-lived: used once, never stored
    text = its._whisper_transcribe(audio, f"ad_{ad.meta_ad_id}.mp4", org_id, feature=WHISPER_FEATURE)
    return text or ""  # "": Whisper ran and heard no speech


def needs_speech_retry(ad: MetaAd, now: Optional[datetime] = None) -> bool:
    """A video ad whose transcript is only its copy, last tried over SPEECH_RETRY_HOURS ago."""
    if ad.transcript_source != SOURCE_AD_COPY or not (ad.video_id or ad.instagram_media_id):
        return False
    if (ad.transcript_error or "").startswith(NO_SPEECH):
        return False
    now = now or datetime.utcnow()
    return ad.transcribed_at is None or ad.transcribed_at <= now - timedelta(hours=SPEECH_RETRY_HOURS)


def _from_video(org_id: uuid.UUID, ad: MetaAd, token: str) -> Optional[str]:
    if not ad.video_id:
        return None
    url = mac.get_video_source_url(video_id=ad.video_id, token=token)
    if not url:
        return None
    audio = its._download_media(url)  # the URL is signed and short-lived: used once, never stored
    text = its._whisper_transcribe(audio, f"ad_{ad.meta_ad_id}.mp4", org_id, feature=WHISPER_FEATURE)
    return text or ""  # "": Whisper ran and heard no speech


def transcribe_ad(db: Session, org_id: uuid.UUID, ad: MetaAd, token: str) -> MetaAd:
    """Fill one ad's transcript. Idempotent: an ad already `ok` is returned as is."""
    if ad.org_id != org_id:
        raise ValueError("Ad does not belong to this org")
    if ad.transcript_status == "ok" and ad.transcript and ad.transcript_source != SOURCE_AD_COPY:
        return ad

    if not (ad.video_id or ad.instagram_media_id or ad.ad_copy):
        # Synced before the creative fields were widened: fetch them once.
        from app.services.meta_ads_sync_service import apply_creative_fields

        try:
            apply_creative_fields(ad, mac.get_ad_creative(meta_ad_id=ad.meta_ad_id, token=token))
        except Exception as exc:  # noqa: BLE001 - one bad ad must not stop the batch
            logger.warning("meta ad creative fetch failed ad=%s: %s", ad.id, exc)

    video_error: Optional[str] = None
    heard_nothing: Optional[str] = None
    steps = (
        (lambda: _from_instagram(db, org_id, ad), SOURCE_INSTAGRAM),
        (lambda: _from_instagram_graph(org_id, ad, token), SOURCE_WHISPER),
        (lambda: _from_video(org_id, ad, token), SOURCE_WHISPER),
    )
    for read, source in steps:
        try:
            text = read()
        except its.TranscriptUnavailableError as exc:
            heard_nothing = str(exc)
            continue
        except Exception as exc:  # noqa: BLE001 - try the next way in
            logger.warning("meta ad speech read failed ad=%s: %s", ad.id, exc)
            video_error = str(exc)
            continue
        if text:
            _set(ad, text=text, source=source, status="ok")
            db.commit()
            return ad
        if text == "":
            heard_nothing = "the video has no speech Whisper could read"
    if heard_nothing:
        video_error = f"{NO_SPEECH} {heard_nothing}"

    if ad.ad_copy:
        _set(ad, text=ad.ad_copy, source=SOURCE_AD_COPY, status="ok", error=video_error)
    elif video_error:
        _set(ad, text=None, source=None, status="failed", error=video_error)
    else:
        _set(ad, text=None, source=None, status="unavailable", error="No video, Instagram post, or ad copy")
    db.commit()
    return ad


def eligible_ads(db: Session, org_id: uuid.UUID, spend_by_id: Dict[str, int]) -> List[MetaAd]:
    """Ads over the spend floor, highest spend first."""
    over = {mid for mid, cents in spend_by_id.items() if cents >= AD_SPEND_FLOOR_CENTS}
    if not over:
        return []
    ads = db.query(MetaAd).filter(MetaAd.org_id == org_id, MetaAd.meta_ad_id.in_(over)).all()
    return sorted(ads, key=lambda a: spend_by_id.get(a.meta_ad_id, 0), reverse=True)


def transcribe_eligible_ads(db: Session, org_id: uuid.UUID, *, limit: int = MAX_NEW_TRANSCRIPTS_PER_RUN) -> Dict[str, Any]:
    """Transcribe up to `limit` ads over the spend floor: untranscribed ones first, then
    video ads still on their copy (needs_speech_retry). Ads that failed or had nothing to
    read are not retried, so a sync-triggered run never retries forever."""
    spend = ad_spend_cents_by_meta_id(db, org_id)
    eligible = eligible_ads(db, org_id, spend)
    now = datetime.utcnow()
    todo = (
        [a for a in eligible if a.transcript_status == "unavailable" and a.transcribed_at is None]
        + [a for a in eligible if needs_speech_retry(a, now)]
    )[: max(0, limit)]
    if not todo:
        return {"attempted": 0, "ok": 0}
    try:
        token = mac.access_token_for_org(db, org_id)
    except mac.MetaAdsNotConnectedError:
        return {"attempted": 0, "ok": 0, "error": "meta_ads_not_connected"}
    ok = 0
    for ad in todo:
        try:
            transcribe_ad(db, org_id, ad, token)
            ok += 1 if ad.transcript_status == "ok" else 0
        except Exception:  # noqa: BLE001
            db.rollback()
            logger.exception("meta ad transcription crashed ad=%s", ad.id)
    return {"attempted": len(todo), "ok": ok}
