"""Automatic maintenance — keeps a populated database healthy without admin work.

Jobs
----
merge_chunks
    Merge split video chunks that were stored as SEPARATE stream entries
    (files named "<show> E01.mp4.000", ".mp4.001", ".mp4.002", …) back into
    ONE quality entry with a proper parts list, so Stremio shows a single
    "Split into N parts" stream instead of one broken entry per chunk.
    New uploads are grouped at ingest time (receiver + insert_media), but
    data indexed by older builds (or the upstream repo) was never grouped —
    those legacy entries are merged here automatically.

heal_metadata
    Re-resolve suspicious TV episodes with the season-aware resolver chain
    and rewrite wrong title / thumbnail / overview / air-date data — the
    automatic, gentle version of /api/admin/tools/repair-episodes. Only
    episodes that LOOK wrong (placeholder titles, series artwork as the
    episode still, the same still reused across different seasons) are
    re-resolved, so metadata providers are not hammered on every pass.

cleanup
    Remove episodes with zero streams, seasons with zero episodes and whole
    media documents with zero streams — empty shells left behind by deletes
    never show up as dead catalog entries again.

The jobs run once shortly after startup and then on a fixed interval
(Settings → Automatic Maintenance). Every job is idempotent and safe to
re-run: a pass never deletes a Telegram file, it only rewrites grouping /
metadata fields in the storage databases.
"""
from __future__ import annotations

import asyncio
import re
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from Backend import db
from Backend.helper.encrypt import decode_string
from Backend.helper.settings_manager import SettingsManager
from Backend.helper.split_files import parse_split_info, storage_part_number, strip_part_suffix
from Backend.logger import LOGGER

#----- Human-readable size ("50.00MB") → bytes (approx; legacy entries only)
_SIZE_RE = re.compile(r"^([\d.,]+)\s*([KMGT]?B?)$", re.IGNORECASE)
_SIZE_MULT = {
    "": 1, "B": 1,
    "K": 1024, "KB": 1024,
    "M": 1024 ** 2, "MB": 1024 ** 2,
    "G": 1024 ** 3, "GB": 1024 ** 3,
    "T": 1024 ** 4, "TB": 1024 ** 4,
}

MAINTENANCE_JOBS = ("merge_chunks", "heal_metadata", "cleanup")
_STARTUP_DELAY = 90        # let MongoDB / Telegram clients warm up first
_MIN_INTERVAL = 15         # minutes
_DEFAULT_INTERVAL = 360    # minutes


#----- Shared, importable status for the admin UI
_STATUS: Dict[str, Any] = {
    "running": False,
    "cancel_requested": False,
    "reason": "",
    "started_at": 0.0,
    "finished_at": 0.0,
    "next_run_at": 0.0,
    "jobs": [],
    "results": {},
}
_RUNNING_LOCK = asyncio.Lock()


def maintenance_status() -> dict:
    return dict(_STATUS)


#----- ── Chunk merge ─────────────────────────────────────────────────────────

def _readable_to_bytes(value) -> int:
    if isinstance(value, (int, float)):
        try:
            return int(value)
        except (TypeError, ValueError):
            return 0
    if not value:
        return 0
    m = _SIZE_RE.match(str(value).strip().upper())
    if not m:
        return 0
    try:
        return int(float(m.group(1).replace(",", "")) * _SIZE_MULT.get(m.group(2), 1))
    except (TypeError, ValueError):
        return 0


def _quality_lists(doc: dict, media_type: str) -> List[List[dict]]:
    """Every mutable telegram-quality list inside one media document."""
    if media_type == "movie":
        return [doc["telegram"]] if isinstance(doc.get("telegram"), list) else []
    lists = []
    for season in doc.get("seasons") or []:
        if not isinstance(season, dict):
            continue
        for episode in season.get("episodes") or []:
            if isinstance(episode, dict) and isinstance(episode.get("telegram"), list):
                lists.append(episode["telegram"])
    return lists


async def _entry_chunk_parts(quality: dict) -> Optional[Tuple[str, List[dict]]]:
    """(group_key, parts) if this quality entry is a split-file chunk, else None.

    Handles both shapes found in storage:
      * legacy entries — one Telegram message per entry, `id` holds a
        base62-encoded {chat_id, msg_id}, no `parts`/`group_key`
      * already-grouped entries — `parts` + `group_key` set (may still meet
        orphan chunks from the same split set in the same list)
    """
    name = str(quality.get("name") or "").strip()
    if not name:
        return None
    split = parse_split_info(name)
    parts = quality.get("parts") or []
    quality_key = str(quality.get("quality") or "").strip().lower()

    if split:
        base_key, _part_number = split
    elif parts:
        # Already-grouped entry: its name lost the ".NNN" suffix at ingest time,
        # but the stored group_key ("channel:quality:split_key") identifies the set.
        chat_prefix = f"{parts[0].get('chat_id')}:{quality_key}:"
        stored_key = str(quality.get("group_key") or "")
        if not stored_key.startswith(chat_prefix):
            return None
        base_key = stored_key[len(chat_prefix):]
    else:
        return None  # not a chunk, and nothing to group by

    collected: List[dict] = []
    if parts:
        for p in parts:
            try:
                # Preserve the stored part number exactly (0.5 for `.000`
                # chunks stored via storage_part_number) — int() would
                # flatten 0.5 back to 0 and re-create the collision.
                pn = p["part_number"]
                collected.append({
                    "part_number": pn if isinstance(pn, (int, float)) else 1,
                    "chat_id": int(p["chat_id"]),
                    "msg_id": int(p["msg_id"]),
                    "size_bytes": int(p.get("size_bytes") or 0),
                })
            except (KeyError, TypeError, ValueError):
                return None
    else:
        encoded = str(quality.get("id") or "")
        if not encoded:
            return None
        try:
            decoded = await decode_string(encoded)
            chat_id, msg_id = int(decoded["chat_id"]), int(decoded["msg_id"])
        except Exception:
            return None
        collected.append({
            # `.000` parses to part 0 — offset to 0.5 so a later re-ingest
            # of the same chunk matches this stored part number exactly.
            "part_number": storage_part_number(split[1]),
            "chat_id": chat_id,
            "msg_id": msg_id,
            "size_bytes": _readable_to_bytes(quality.get("size")),
        })

    if not collected:
        return None
    group_key = f"{collected[0]['chat_id']}:{quality_key}:{base_key}"
    return group_key, collected


async def _merge_chunk_list(qualities: List[dict]) -> Tuple[int, int]:
    """Merge chunk entries inside ONE quality list, in place. → (merged_groups, freed_entries)"""
    groups: Dict[str, dict] = {}
    keep: List[dict] = []

    for q in qualities:
        info = await _entry_chunk_parts(q)
        if info is None:
            keep.append(q)
            continue
        group_key, parts = info
        g = groups.setdefault(group_key, {"entries": [], "parts": {}})
        g["entries"].append(q)
        for p in parts:
            mk = (p["chat_id"], p["msg_id"])
            if mk not in g["parts"]:
                g["parts"][mk] = p

    merged_groups = freed = 0
    for group_key, g in groups.items():
        if len(g["entries"]) < 2:
            keep.extend(g["entries"])  # a lone chunk: nothing to merge with
            continue

        # Deterministic playback order: by part number, ties by message id
        merged_parts = sorted(g["parts"].values(), key=lambda p: (p["part_number"], p["msg_id"]))
        primary = _lowest_part_entry(g["entries"])
        #----- Detect zip-ness from the group key, not the entry name: the name
        #----- of an already-merged entry had its ".NNN" suffix stripped, so
        #----- split_archive_ext() misses it and a re-merge would silently drop
        #----- the zip flag — serving raw zip bytes instead of the inner video.
        archive = "zip" if group_key.endswith(".zip") else None

        try:
            new_id, new_size = await db._build_part_id_and_size(merged_parts, archive)
        except Exception as e:
            LOGGER.warning(f"[MAINT] could not rebuild split entry '{primary.get('name')}': {e}")
            keep.extend(g["entries"])
            continue

        primary["parts"] = merged_parts
        primary["group_key"] = group_key
        primary["id"] = new_id
        primary["size"] = new_size
        clean_name = strip_part_suffix(str(primary.get("name") or ""))
        if clean_name:
            primary["name"] = clean_name
        keep.append(primary)
        merged_groups += 1
        freed += len(g["entries"]) - 1
        LOGGER.info(
            f"[MAINT] merged {len(g['entries'])} chunk entries → 1 "
            f"({len(merged_parts)} parts, {new_size or '?'}) for '{clean_name or primary.get('name')}'"
        )

    qualities[:] = keep
    return merged_groups, freed


def _entry_part_number(quality: dict) -> float:
    """Lowest part number an entry stands for (filename suffix or its parts)."""
    numbers = []
    split = parse_split_info(str(quality.get("name") or "").strip())
    if split:
        numbers.append(split[1])
    for p in quality.get("parts") or []:
        try:
            if p.get("part_number") is not None:
                numbers.append(p["part_number"])
        except (TypeError, ValueError):
            pass
    return min(numbers) if numbers else 1 << 30


def _lowest_part_entry(entries: List[dict]) -> dict:
    """The surviving entry of a merged group: the one holding the first chunk."""
    return min(entries, key=lambda q: _entry_part_number(q))


async def merge_split_qualities() -> dict:
    """Whole-database pass: merge legacy split-chunk entries into grouped ones."""
    stats = {"docs": 0, "groups_merged": 0, "entries_freed": 0}
    for db_key in sorted(k for k in db.dbs if str(k).startswith("storage_")):
        storage = db.dbs[db_key]
        for coll_name, media_type in (("movie", "movie"), ("tv", "tv")):
            coll = storage[coll_name]
            async for doc in coll.find({}):
                if _STATUS["cancel_requested"]:
                    return stats
                stats["docs"] += 1
                changed = False
                for q_list in _quality_lists(doc, media_type):
                    try:
                        merged, freed = await _merge_chunk_list(q_list)
                    except Exception as e:
                        LOGGER.warning(f"[MAINT] chunk merge failed inside '{doc.get('title')}': {e}")
                        continue
                    if merged or freed:
                        stats["groups_merged"] += merged
                        stats["entries_freed"] += freed
                        changed = True
                if changed:
                    doc["updated_on"] = datetime.utcnow()
                    try:
                        await coll.replace_one({"_id": doc["_id"]}, doc)
                    except Exception as e:
                        LOGGER.error(f"[MAINT] DB write failed for '{doc.get('title')}': {e}")
    if stats["groups_merged"]:
        LOGGER.info(f"[MAINT] chunk merge: {stats['groups_merged']} groups merged, {stats['entries_freed']} duplicate entries removed")
    return stats


#----- ── Dead entry cleanup ──────────────────────────────────────────────────

async def cleanup_dead_entries() -> dict:
    """Drop empty episodes / seasons / media documents so they never surface in Stremio."""
    stats = {"movies_removed": 0, "episodes_removed": 0, "seasons_removed": 0, "shows_removed": 0}

    for db_key in sorted(k for k in db.dbs if str(k).startswith("storage_")):
        storage = db.dbs[db_key]

        # Movies with zero stream entries
        async for doc in storage["movie"].find({}):
            if _STATUS["cancel_requested"]:
                return stats
            if (doc.get("telegram") or []):
                continue
            try:
                await storage["movie"].delete_one({"_id": doc["_id"]})
                await db.purge_media_from_catalogs(doc.get("tmdb_id"), "movie")
                stats["movies_removed"] += 1
            except Exception as e:
                LOGGER.error(f"[MAINT] cleanup failed for movie '{doc.get('title')}': {e}")

        # TV: episodes without streams → seasons without episodes → empty shows
        async for doc in storage["tv"].find({}):
            if _STATUS["cancel_requested"]:
                return stats
            changed = False
            seasons = doc.get("seasons") or []
            for season in list(seasons):
                episodes = season.get("episodes") or []
                alive = [e for e in episodes if (e.get("telegram") or [])]
                if len(alive) != len(episodes):
                    stats["episodes_removed"] += len(episodes) - len(alive)
                    season["episodes"] = alive
                    changed = True
                if not season.get("episodes"):
                    seasons.remove(season)
                    stats["seasons_removed"] += 1
                    changed = True

            if not seasons:
                try:
                    await storage["tv"].delete_one({"_id": doc["_id"]})
                    await db.purge_media_from_catalogs(doc.get("tmdb_id"), "tv")
                    stats["shows_removed"] += 1
                except Exception as e:
                    LOGGER.error(f"[MAINT] cleanup failed for show '{doc.get('title')}': {e}")
                continue

            if changed:
                doc["seasons"] = seasons
                doc["updated_on"] = datetime.utcnow()
                try:
                    await storage["tv"].replace_one({"_id": doc["_id"]}, doc)
                except Exception as e:
                    LOGGER.error(f"[MAINT] DB write failed for show '{doc.get('title')}': {e}")

    removed = stats["movies_removed"] + stats["shows_removed"] + stats["episodes_removed"] + stats["seasons_removed"]
    if removed:
        LOGGER.info(f"[MAINT] cleanup: {stats}")
    return stats


#----- ── Episode metadata heal ───────────────────────────────────────────────

async def heal_episode_metadata() -> dict:
    """Automatic version of /api/admin/tools/repair-episodes (suspicious episodes only)."""
    from Backend.fastapi.routes import repair_routes

    if repair_routes._STATUS["running"]:
        return {"skipped": "a repair is already running"}

    async with repair_routes._LOCK:
        if repair_routes._STATUS["running"]:
            return {"skipped": "a repair is already running"}
        repair_routes._STATUS.update({
            "running": True,
            "cancel_requested": False,
            "shows_checked": 0,
            "episodes_checked": 0,
            "episodes_repaired": 0,
            "current_show": "",
            "filter": {},
            "error": None,
            "started_at": asyncio.get_event_loop().time(),
            "finished_at": 0.0,
        })
    # Not awaited under the lock (mirrors the manual endpoint)
    await repair_routes._repair_loop(db, None, None, 0, suspicious_only=True)
    return {
        "shows_checked": repair_routes._STATUS["shows_checked"],
        "episodes_checked": repair_routes._STATUS["episodes_checked"],
        "episodes_repaired": repair_routes._STATUS["episodes_repaired"],
    }


#----- ── Orchestration ───────────────────────────────────────────────────────

def _resolve_jobs(requested: Optional[List[str]], settings, manual: bool) -> List[str]:
    jobs = [j for j in (requested or list(MAINTENANCE_JOBS)) if j in MAINTENANCE_JOBS]
    if manual:
        return jobs
    if not settings.maintenance_merge_chunks:
        jobs = [j for j in jobs if j != "merge_chunks"]
    if not settings.maintenance_heal_metadata:
        jobs = [j for j in jobs if j != "heal_metadata"]
    if not settings.maintenance_cleanup_dead:
        jobs = [j for j in jobs if j != "cleanup"]
    return jobs


async def run_maintenance_once(jobs: Optional[List[str]] = None, reason: str = "manual") -> dict:
    """Run selected jobs once. Concurrent passes are rejected, never queued."""
    global _STATUS
    async with _RUNNING_LOCK:
        if _STATUS["running"]:
            return {"ok": False, "message": "A maintenance pass is already running.", "status": dict(_STATUS)}

        settings = SettingsManager.current()
        resolved = _resolve_jobs(jobs, settings, manual=(reason == "manual"))
        _STATUS.update({
            "running": True,
            "cancel_requested": False,
            "reason": reason,
            "started_at": time.time(),
            "finished_at": 0.0,
            "jobs": resolved,
            "results": {},
        })

    try:
        for job in resolved:
            if _STATUS["cancel_requested"]:
                break
            try:
                if job == "merge_chunks":
                    _STATUS["results"][job] = await merge_split_qualities()
                elif job == "heal_metadata":
                    _STATUS["results"][job] = await heal_episode_metadata()
                elif job == "cleanup":
                    _STATUS["results"][job] = await cleanup_dead_entries()
            except Exception as e:
                LOGGER.error(f"[MAINT] job '{job}' failed: {e}")
                _STATUS["results"][job] = {"error": str(e)}
        LOGGER.info(f"[MAINT] pass '{reason}' finished: {_STATUS['results']}")
        return {"ok": True, "message": "Maintenance finished.", "status": dict(_STATUS)}
    finally:
        _STATUS["running"] = False
        _STATUS["cancel_requested"] = False
        _STATUS["finished_at"] = time.time()


def _cancel_requested() -> bool:
    from Backend.fastapi.routes import repair_routes
    if _STATUS["cancel_requested"]:
        return True
    return bool(repair_routes._STATUS.get("cancel_requested"))


async def auto_maintenance_loop() -> None:
    """Startup task: one pass after boot, then a pass per configured interval."""
    await asyncio.sleep(_STARTUP_DELAY)
    while True:
        interval = _DEFAULT_INTERVAL
        try:
            settings = SettingsManager.current()
            interval = settings.maintenance_interval_minutes
            if settings.auto_maintenance:
                _STATUS["next_run_at"] = time.time() + interval * 60
                await run_maintenance_once(reason="scheduled")
        except Exception as e:
            LOGGER.error(f"[MAINT] scheduled pass failed: {e}")
        await asyncio.sleep(max(_MIN_INTERVAL, interval) * 60)
