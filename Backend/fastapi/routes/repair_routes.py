"""Repair router: fix stored TV episode metadata (wrong-season pollution).

Bug this fixes
--------------
Season 1 and Season 2 (etc.) displaying identical metadata and thumbnails.
Older resolver builds could file ANOTHER season's title / thumbnail / overview
under an episode, and `Database.update_tv_show` only merges stream quality
entries — stored episode metadata was never refreshed afterwards, so the
wrong data stayed frozen in the database forever, even after the resolver
itself was fixed.

Automatic mode
--------------
Backend.helper.maintenance re-runs this repair automatically on a schedule
in `suspicious_only` mode: episodes that clearly carry real data are
skipped locally, so providers are only asked about episodes that look
wrong (placeholder titles, series artwork as the episode still, the same
still reused across different seasons).

How to repair
-------------
(Admin session required — same login as the Web UI.)

  POST /api/admin/tools/repair-episodes
       body: {} | {"tmdb_id": 12345} | {"imdb_id": "tt1234567"} | {"limit": 50}
       Re-resolves every stored episode (or one show / limited count) with the
       current season-aware resolver chain and rewrites wrong fields in place.

  GET /api/admin/tools/repair-episodes/status
       Progress: shows/episodes checked, episodes repaired, current show.

Only metadata fields are rewritten (title, thumbnail, overview, air date).
Streams, quality entries and structure are never touched. A freshly resolved
value is only applied when it is provider-grade; fallback-grade values (bare
"S02E05" titles, series artwork as the episode still) only fill gaps.
"""
from __future__ import annotations

import asyncio
import re
from typing import Optional

from fastapi import APIRouter, Depends

from Backend.fastapi.security.credentials import require_auth
from Backend.helper.encrypt import decode_string
from Backend.helper.metadata import extract_default_id, metadata
from Backend.logger import LOGGER

repair_router = APIRouter()


#----- ── Fallback detection ──────────────────────────────────────────────────
# Titles that are placeholder/generic ("S02E05", "Episode 5", "Season 2 Combined")
_EP_TITLE_FALLBACK_RE = re.compile(
    r"^(?:s\d{1,2}e\d{1,4}|e\d{1,4}|episode\s+\d+|season\s+\d+\s+combined)$",
    re.IGNORECASE,
)

_HEAL_FIELDS = ("title", "episode_backdrop", "overview", "released")


def _clean(value) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value)


def _is_fallback_title(value: str) -> bool:
    return (not value) or bool(_EP_TITLE_FALLBACK_RE.match(value))


#----- ── Auto-heal triage (suspicious_only mode) ─────────────────────────────
def _duplicated_backdrops(tv: dict) -> set:
    """Episode stills used by more than one episode inside the same show.

    The classic wrong-season symptom: season 2 episodes frozen with season 1
    thumbnails because an older resolver filed another season's data under
    them — several seasons then share the exact same still.
    """
    counts: dict = {}
    for season in tv.get("seasons") or []:
        for episode in season.get("episodes") or []:
            still = _clean(episode.get("episode_backdrop"))
            if still:
                counts[still] = counts.get(still, 0) + 1
    return {still for still, count in counts.items() if count > 1}


def _needs_heal(episode: dict, series_art: set, dup_backdrops: set) -> bool:
    """Cheap local check — no provider calls — for 'this episode looks wrong'."""
    if _is_fallback_title(_clean(episode.get("title"))):
        return True
    still = _clean(episode.get("episode_backdrop"))
    if not still or still in series_art:
        return True
    if still in dup_backdrops:
        return True
    return False


def _episode_updates(existing_episode: dict, fresh: dict, series_art: set) -> dict:
    """Return {field: new_value} to repair one stored episode.

    - A provider-grade fresh value always wins: the current resolver chain is
      season-aware, while stored data may be another season's leftover.
    - A fallback-grade fresh value (bare "S02E05" title, series artwork as
      the episode still) only fills gaps, never replaces real data.
    """
    fresh_values = {
        "title": _clean(fresh.get("episode_title")),
        "episode_backdrop": _clean(fresh.get("episode_backdrop")),
        "overview": _clean(fresh.get("episode_overview")),
        "released": _clean(fresh.get("episode_released")),
    }
    updates: dict = {}
    for field in _HEAL_FIELDS:
        fresh_value = fresh_values.get(field) or ""
        if not fresh_value:
            continue
        stale = _clean(existing_episode.get(field))

        if field == "title":
            fresh_fallback = _is_fallback_title(fresh_value)
        elif field == "episode_backdrop":
            fresh_fallback = fresh_value in series_art
        else:  # overview / released: any non-empty fresh value is authoritative
            fresh_fallback = False

        if fresh_value == stale:
            continue
        if fresh_fallback:
            if not stale:  # fallback-grade fresh values only fill gaps
                updates[field] = fresh_value
            continue
        updates[field] = fresh_value
    return updates


#----- ── Telegram entry → (channel, msg_id, filename) ────────────────────────
async def _entry_source(quality: dict) -> tuple:
    """Decode (channel, msg_id, filename) from a stored quality entry.

    Non-split entries carry a base62-encoded {chat_id, msg_id} in `id`;
    split entries carry the first part's chat_id / msg_id directly.
    """
    name = _clean(quality.get("name"))
    if not name:
        return None, None, None

    parts = quality.get("parts") or []
    if parts:
        part = parts[0] or {}
        try:
            return int(part["chat_id"]), int(part["msg_id"]), name
        except (KeyError, TypeError, ValueError):
            return None, None, None

    encoded = _clean(quality.get("id"))
    if not encoded:
        return None, None, None
    try:
        decoded = await decode_string(encoded)
        return int(decoded["chat_id"]), int(decoded["msg_id"]), name
    except Exception:
        return None, None, None


#----- ── Repair worker ────────────────────────────────────────────────────────
_STATUS: dict = {
    "running": False,
    "cancel_requested": False,
    "shows_checked": 0,
    "episodes_checked": 0,
    "episodes_repaired": 0,
    "current_show": "",
    "filter": {},
    "error": None,
    "started_at": 0.0,
    "finished_at": 0.0,
}
_TASK: Optional[asyncio.Task] = None
_LOCK = asyncio.Lock()
_SHOW_PAUSE = 0.15  # be gentle with metadata providers between shows


def repair_status() -> dict:
    return dict(_STATUS)


async def _repair_show(coll, tv: dict, suspicious_only: bool = False) -> tuple:
    """Re-resolve and repair every episode of one TV document. Returns (checked, repaired).

    With suspicious_only=True, episodes that pass the local triage check
    (_needs_heal) are skipped without touching any metadata provider.
    """
    from Backend.helper.pyro import clean_filename

    series_art = {_clean(tv.get("poster")), _clean(tv.get("backdrop"))}
    show_title = _clean(tv.get("title")) or str(tv.get("_id"))
    checked = repaired = 0
    dup_backdrops = _duplicated_backdrops(tv) if suspicious_only else set()

    for s_idx, season in enumerate(tv.get("seasons") or []):
        if _STATUS["cancel_requested"]:
            return checked, repaired
        try:
            season_number = int(season.get("season_number", -1))
        except (TypeError, ValueError):
            continue

        for e_idx, episode in enumerate(season.get("episodes") or []):
            if _STATUS["cancel_requested"]:
                return checked, repaired
            if suspicious_only and not _needs_heal(episode, series_art, dup_backdrops):
                continue
            checked += 1
            _STATUS["episodes_checked"] += 1

            qualities = episode.get("telegram") or []
            if not qualities:
                continue
            try:
                episode_number = int(episode.get("episode_number", -1))
            except (TypeError, ValueError):
                continue

            channel, msg_id, name = await _entry_source(qualities[0])
            if channel is None:
                continue

            try:
                fresh = await metadata(
                    clean_filename(name), channel, msg_id,
                    override_id=extract_default_id(name),
                )
            except Exception as e:
                LOGGER.debug(f"[REPAIR] resolve failed for '{name}': {e}")
                continue
            if not fresh or fresh.get("media_type") != "tv":
                continue

            # Only trust a resolution that targets this exact stored slot —
            # never import another season's data while repairing.
            try:
                fresh_season = int(fresh.get("season_number") or -1)
                fresh_episode = int(fresh.get("episode_number") or -1)
            except (TypeError, ValueError):
                continue
            if fresh_season != season_number or fresh_episode != episode_number:
                continue

            updates = _episode_updates(episode, fresh, series_art)
            if not updates:
                continue

            set_payload = {
                f"seasons.{s_idx}.episodes.{e_idx}.{field}": value
                for field, value in updates.items()
            }
            try:
                await coll.update_one({"_id": tv["_id"]}, {"$set": set_payload})
            except Exception as e:
                LOGGER.warning(
                    f"[REPAIR] DB write failed for '{show_title}' "
                    f"S{season_number:02d}E{episode_number:02d}: {e}"
                )
                continue
            repaired += 1
            _STATUS["episodes_repaired"] += 1
            LOGGER.info(
                f"[REPAIR] '{show_title}' S{season_number:02d}E{episode_number:02d} "
                f"repaired: {', '.join(sorted(updates))}"
            )
    return checked, repaired


async def _repair_loop(db, tmdb_id=None, imdb_id=None, limit=0, suspicious_only: bool = False) -> None:
    """Iterate storage DBs / TV collections and repair episode metadata."""
    try:
        query: dict = {}
        if tmdb_id is not None:
            query = {"tmdb_id": tmdb_id}
        elif imdb_id:
            query = {"imdb_id": imdb_id}

        limit = int(limit or 0)
        for db_key in sorted(k for k in db.dbs if str(k).startswith("storage_")):
            if _STATUS["cancel_requested"]:
                break
            coll = db.dbs[db_key]["tv"]
            async for tv in coll.find(query, {"seasons": 1, "title": 1, "poster": 1, "backdrop": 1}):
                if _STATUS["cancel_requested"]:
                    break
                _STATUS["current_show"] = _clean(tv.get("title")) or str(tv.get("_id"))
                await _repair_show(coll, tv, suspicious_only=suspicious_only)
                _STATUS["shows_checked"] += 1
                if limit and _STATUS["shows_checked"] >= limit:
                    break
                await asyncio.sleep(_SHOW_PAUSE)

        _STATUS["current_show"] = ""
        LOGGER.info(
            f"[REPAIR] Finished: {_STATUS['shows_checked']} shows checked, "
            f"{_STATUS['episodes_checked']} episodes checked, "
            f"{_STATUS['episodes_repaired']} episodes repaired"
        )
    except Exception as e:
        _STATUS["error"] = str(e)
        LOGGER.error(f"[REPAIR] Failed: {e}")
    finally:
        _STATUS["running"] = False
        _STATUS["cancel_requested"] = False


#----- ── Endpoints ───────────────────────────────────────────────────────────
@repair_router.post("/api/admin/tools/repair-episodes")
async def start_repair(payload: dict = None, _: bool = Depends(require_auth)):
    global _TASK
    payload = payload or {}
    async with _LOCK:
        if _STATUS["running"]:
            return {"ok": False, "message": "A repair is already running.", "status": repair_status()}
        if _TASK is not None and not _TASK.done():
            _TASK.cancel()

        tmdb_id = payload.get("tmdb_id")
        imdb_id = payload.get("imdb_id")
        try:
            limit = int(payload.get("limit") or 0)
        except (TypeError, ValueError):
            limit = 0
        if tmdb_id is not None:
            try:
                tmdb_id = int(tmdb_id)
            except (TypeError, ValueError):
                return {"ok": False, "message": "tmdb_id must be an integer."}

        from Backend import db

        _STATUS.update({
            "running": True,
            "cancel_requested": False,
            "shows_checked": 0,
            "episodes_checked": 0,
            "episodes_repaired": 0,
            "current_show": "",
            "filter": {"tmdb_id": tmdb_id} if tmdb_id is not None else ({"imdb_id": imdb_id} if imdb_id else {}),
            "error": None,
            "started_at": asyncio.get_event_loop().time(),
            "finished_at": 0.0,
        })
        _TASK = asyncio.get_event_loop().create_task(_repair_loop(db, tmdb_id, imdb_id, limit))
        scope = "one show" if (tmdb_id or imdb_id) else "all shows"
        return {"ok": True, "message": f"Episode metadata repair started ({scope}).", "status": repair_status()}


@repair_router.get("/api/admin/tools/repair-episodes/status")
async def get_repair_status(_: bool = Depends(require_auth)):
    return {"ok": True, "status": repair_status()}


@repair_router.post("/api/admin/tools/repair-episodes/cancel")
async def cancel_repair(_: bool = Depends(require_auth)):
    if not _STATUS["running"]:
        return {"ok": False, "message": "No repair is currently running."}
    _STATUS["cancel_requested"] = True
    return {"ok": True, "message": "Cancel requested — the repair stops after the current episode."}
