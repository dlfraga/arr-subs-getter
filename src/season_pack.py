"""Sonarr season-pack grouping, evaluation, and replacement."""

import asyncio
import logging
import re
from datetime import datetime, timezone
from typing import Any, Optional

from .clients import BazarrClient, SonarrClient
from .config import config
from .journal import clear_pending_job, load_pending_jobs, save_pending_job
from .state import log_decision, state_manager

logger = logging.getLogger(__name__)

PACK_MEDIA = "season_pack"
_SEASON_TOKEN = re.compile(r"(?:^|[.\s_-])S(\d{1,2})(?:[.\s_-]|$)", re.IGNORECASE)
_EPISODE_TOKEN = re.compile(r"(?:^|[.\s_-])S?\d{1,2}E\d{1,3}", re.IGNORECASE)
_SEASON_WORD = re.compile(r"\bseason[\s._-]*\d{1,2}\b", re.IGNORECASE)

# Client status "completed" is not enough. Live Sonarr often reports completed
# while trackedDownloadState is still downloading.
_READY_TRACKED = {"importpending", "importblocked", "importing", "imported"}
_FAILED_QUEUE = {"failed", "failedpending"}
_ACTIVE_STEPS = {
    "before_grab",
    "grabbed",
    "downloading",
    "downloaded",
    "importing",
    "unresolved",
}
_EXISTING_FILE_REJECTION = re.compile(
    r"not an upgrade|existing file|cutoff|custom format|revision",
    re.IGNORECASE,
)
_COMMAND_RUNNING = {"queued", "started"}
_IMPORT_RETRY_DELAYS = (60, 300, 900)
_MAX_IMPORT_SUBMISSIONS = 3


def pack_item_id(series_id: int, season_number: int, download_id: str = "") -> str:
    base = f"{int(series_id)}:{int(season_number)}"
    if download_id:
        return f"{base}:{download_id}"
    return base


def season_retry_id(series_id: int, season_number: int) -> str:
    return f"{int(series_id)}:{int(season_number)}"


def release_parsed_as_full_season(title: str, release: Optional[dict[str, Any]] = None) -> bool:
    release = release or {}
    if release.get("fullSeason") is True:
        return True
    text = str(title or "")
    if not text or _EPISODE_TOKEN.search(text):
        return False
    return bool(_SEASON_TOKEN.search(text) or _SEASON_WORD.search(text))


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_time(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _pack_jobs() -> list[dict[str, Any]]:
    return [job for job in load_pending_jobs().values() if job.get("media_type") == PACK_MEDIA]


def _save_pack_job(job: dict[str, Any]) -> None:
    job["media_type"] = PACK_MEDIA
    job["item_id"] = pack_item_id(job["series_id"], job["season_number"], job.get("download_id") or "")
    job["retry_id"] = season_retry_id(job["series_id"], job["season_number"])
    save_pending_job(job)


def _clear_pack_job(job: dict[str, Any]) -> None:
    clear_pending_job(
        PACK_MEDIA,
        pack_item_id(job["series_id"], job["season_number"], job.get("download_id") or ""),
    )


def _event_release_title(event: dict[str, Any]) -> str:
    release = event.get("release") or {}
    episode_file = event.get("episodeFile") or {}
    return release.get("releaseTitle") or episode_file.get("sceneName") or ""


def _event_download_id(event: dict[str, Any]) -> str:
    release = event.get("release") or {}
    return str(event.get("downloadId") or release.get("downloadId") or "")


def _jobs_for_season(series_id: int, season_number: int) -> list[dict[str, Any]]:
    return [
        job for job in _pack_jobs()
        if int(job.get("series_id") or 0) == int(series_id)
        and int(job.get("season_number") or 0) == int(season_number)
    ]


def _job_for_download(series_id: int, season_number: int, download_id: str) -> Optional[dict[str, Any]]:
    if not download_id:
        return None
    for job in _jobs_for_season(series_id, season_number):
        if job.get("download_id") == download_id or job.get("replacement_download_id") == download_id:
            return job
    return None


def _active_job_for_season(series_id: int, season_number: int) -> Optional[dict[str, Any]]:
    for job in _jobs_for_season(series_id, season_number):
        if job.get("step") in _ACTIVE_STEPS:
            return job
    return None


async def _download_covers_multiple_episodes(sonarr: SonarrClient, download_id: str) -> bool:
    if not download_id:
        return False
    try:
        history = await sonarr.get_history_by_download_id(download_id)
    except Exception as exc:
        logger.warning(f"Could not read Sonarr history for download {download_id}: {exc}")
        return False
    if not isinstance(history, list):
        return False
    episode_ids = set()
    for row in history:
        if isinstance(row, dict) and row.get("episodeId"):
            episode_ids.add(int(row["episodeId"]))
    return len(episode_ids) > 1


def _history_event(row: dict[str, Any]) -> str:
    event = row.get("eventType")
    if isinstance(event, int):
        return {1: "grabbed", 3: "downloadfolderimported", 4: "downloadfailed"}.get(event, str(event))
    return str(event or "").replace("_", "").lower()


def _replacement_webhook(job: dict[str, Any], download_id: str, release_title: str) -> bool:
    if job.get("step") not in _ACTIVE_STEPS or job.get("step") == "unresolved":
        return False
    if download_id and download_id == (job.get("download_id") or ""):
        return False
    known = job.get("replacement_download_id") or ""
    if known:
        return bool(download_id) and download_id == known
    alternative = (job.get("alternative") or {}).get("title") or ""
    return bool(alternative and release_title and release_title == alternative)


async def handle_sonarr_pack_event(
    event: dict[str, Any],
    sonarr: SonarrClient,
    series_data: dict[str, Any],
    series_title: str,
) -> bool:
    """Return True when this import belongs to a season pack and must not swap alone."""
    series = event.get("series") or {}
    series_id = series.get("id")
    episodes = [ep for ep in (event.get("episodes") or []) if ep.get("id")]
    if not series_id or not episodes:
        return False
    season_number = int(episodes[0].get("seasonNumber") or 0)
    download_id = _event_download_id(event)
    release_title = _event_release_title(event)

    matched = _job_for_download(series_id, season_number, download_id)
    active = _active_job_for_season(series_id, season_number)
    if matched and matched.get("step") in _ACTIVE_STEPS and download_id == (matched.get("replacement_download_id") or ""):
        await _record_replacement_import(matched, event)
        return True
    if active and _replacement_webhook(active, download_id, release_title):
        if download_id and not active.get("replacement_download_id"):
            active["replacement_download_id"] = download_id
        await _record_replacement_import(active, event)
        return True
    if matched and matched.get("step") in _ACTIVE_STEPS and download_id == (matched.get("download_id") or ""):
        await _record_pack_episode(
            matched, event, sonarr, series_id, season_number, series_title, download_id, release_title,
            change_step=False,
        )
        if matched.get("step") in {"before_grab", "grabbed", "downloading", "downloaded", "importing"}:
            await _refresh_replace_episode_ids(sonarr, matched)
            if matched.get("step") == "importing":
                late_ids = [
                    int(ep["id"]) for ep in (event.get("episodes") or [])
                    if ep.get("id") and int(ep["id"]) in set(matched.get("replace_episode_ids") or [])
                ]
                if late_ids:
                    matched["late_pack_episode_ids"] = sorted(set(matched.get("late_pack_episode_ids") or []) | set(late_ids))
                    _save_pack_job(matched)
        return True

    collecting = matched if matched and matched.get("step") == "collecting" else None
    full_season = release_parsed_as_full_season(release_title, event.get("release") or {})
    shared = False
    if download_id and collecting is None and not full_season:
        shared = await _download_covers_multiple_episodes(sonarr, download_id)
    if collecting is None and not full_season and not shared:
        return False

    job = collecting or {
        "media_type": PACK_MEDIA,
        "series_id": series_id,
        "season_number": season_number,
        "series_title": series_title,
        "download_id": download_id,
        "release_title": release_title,
        "step": "collecting",
        "episodes": {},
        "first_seen_at": _now().isoformat(),
        "last_import_at": _now().isoformat(),
    }
    await _record_pack_episode(
        job, event, sonarr, series_id, season_number, series_title, download_id, release_title,
        change_step=True,
    )
    return True


async def _record_pack_episode(
    job: dict[str, Any],
    event: dict[str, Any],
    sonarr: SonarrClient,
    series_id: int,
    season_number: int,
    series_title: str,
    download_id: str,
    release_title: str,
    change_step: bool,
) -> None:
    episodes = job.setdefault("episodes", {})
    episode_file = event.get("episodeFile") or {}
    for ep in event.get("episodes") or []:
        episode_id = ep.get("id")
        if not episode_id:
            continue
        monitored = True
        has_file = True
        file_id = episode_file.get("id")
        try:
            episode_data = await sonarr.get_episode(episode_id)
            monitored = bool(episode_data.get("monitored", True))
            has_file = episode_data.get("hasFile") is not False
            file_id = episode_data.get("episodeFileId") or file_id
        except Exception as exc:
            logger.warning(f"Could not refresh episode {episode_id} for pack grouping: {exc}")
        episodes[str(episode_id)] = {
            "episode_id": episode_id,
            "season_number": ep.get("seasonNumber", season_number),
            "episode_number": ep.get("episodeNumber") or episodes.get(str(episode_id), {}).get("episode_number") or 0,
            "episode_file_id": file_id,
            "path": episode_file.get("path", ""),
            "media_info": episode_file.get("mediaInfo") or {},
            "has_file": has_file,
            "monitored": monitored,
        }
    job["last_import_at"] = _now().isoformat()
    if change_step:
        job["step"] = "collecting"
        job["release_title"] = release_title or job.get("release_title") or ""
        job["download_id"] = download_id or job.get("download_id") or ""
    _save_pack_job(job)
    logger.info(
        "Holding season pack %s S%02d download %s until import settles (%s episodes)",
        series_title,
        season_number,
        download_id,
        len(episodes),
    )


async def _record_replacement_import(job: dict[str, Any], event: dict[str, Any]) -> None:
    imported = job.setdefault("replacement_imports", {})
    episode_file = event.get("episodeFile") or {}
    for ep in event.get("episodes") or []:
        episode_id = ep.get("id")
        if not episode_id:
            continue
        imported[str(episode_id)] = {
            "episode_id": episode_id,
            "episode_file_id": episode_file.get("id"),
            "path": episode_file.get("path", ""),
            "media_info": episode_file.get("mediaInfo") or {},
            "season_number": ep.get("seasonNumber", job.get("season_number")),
            "episode_number": ep.get("episodeNumber") or 0,
        }
    job["last_replacement_import_at"] = _now().isoformat()
    if job.get("step") != "unresolved":
        job["step"] = "importing"
    _save_pack_job(job)


def _quiet_elapsed(job: dict[str, Any], field: str) -> bool:
    stamp = _parse_time(job.get(field))
    if stamp is None:
        return True
    return (_now() - stamp).total_seconds() >= config.pack_quiet_seconds


def _wait_elapsed(job: dict[str, Any], field: str, seconds: int) -> bool:
    stamp = _parse_time(job.get(field))
    if stamp is None:
        return True
    return (_now() - stamp).total_seconds() >= seconds


async def advance_season_packs(force: bool = False) -> Optional[dict[str, Any]]:
    last = None
    for job in list(_pack_jobs()):
        if job.get("unresolved") or job.get("step") == "unresolved":
            continue
        last = await _advance_one_pack(job, force=force)
    return last


async def _pack_import_complete(sonarr: SonarrClient, job: dict[str, Any]) -> tuple[bool, str]:
    download_id = job.get("download_id") or ""
    if not download_id:
        return False, "missing_download_id"
    try:
        queue = await sonarr.get_queue()
    except Exception as exc:
        logger.warning(f"Could not read Sonarr queue while waiting for pack import: {exc}")
        queue = []
    still_queued = False
    for item in queue or []:
        if isinstance(item, dict) and item.get("downloadId") == download_id:
            tracked = str(item.get("trackedDownloadState") or "").replace(" ", "").lower()
            if tracked not in {"imported", "failed"}:
                still_queued = True
    try:
        history = await sonarr.get_history_by_download_id(download_id)
    except Exception as exc:
        logger.warning(f"Could not read pack history for {download_id}: {exc}")
        if _wait_elapsed(job, "first_seen_at", config.pack_complete_wait_seconds):
            return True, "history_unavailable"
        return False, "history_unavailable"
    if not isinstance(history, list):
        if _wait_elapsed(job, "first_seen_at", config.pack_complete_wait_seconds):
            return True, "history_unavailable"
        return False, "history_unavailable"
    grabbed = set()
    imported = set()
    for row in history:
        if not isinstance(row, dict) or not row.get("episodeId"):
            continue
        event = _history_event(row)
        if event == "grabbed":
            grabbed.add(int(row["episodeId"]))
        if event == "downloadfolderimported":
            imported.add(int(row["episodeId"]))
    matched = bool(grabbed) and grabbed.issubset(imported)
    waited = _wait_elapsed(job, "first_seen_at", config.pack_complete_wait_seconds)
    if still_queued and not waited:
        return False, "pack_still_in_queue"
    if matched:
        return True, "history_complete"
    if waited:
        return True, "complete_wait_elapsed"
    return False, "pack_import_incomplete"


async def _advance_one_pack(job: dict[str, Any], force: bool = False) -> Optional[dict[str, Any]]:
    step = job.get("step") or ""
    if step == "collecting":
        sonarr = SonarrClient()
        try:
            complete, reason = await _pack_import_complete(sonarr, job)
        finally:
            await sonarr.close()
        if not complete:
            return {"action": "waiting", "reason": reason}
        if reason == "history_unavailable":
            await log_decision({
                "action": "keep",
                "reason": "pack_history_unavailable",
                "media_type": PACK_MEDIA,
                "series_id": job.get("series_id"),
                "season_number": job.get("season_number"),
                "title": job.get("series_title"),
            })
            _clear_pack_job(job)
            return {"action": "keep", "reason": "pack_history_unavailable"}
        if not force and not _quiet_elapsed(job, "last_import_at") and not _wait_elapsed(
            job, "first_seen_at", config.pack_max_wait_seconds
        ):
            return {"action": "waiting", "reason": "pack_import_settling"}
        return await _evaluate_collected_pack(job)
    if step in {"before_grab", "grabbed", "downloading", "downloaded", "importing"}:
        return await _advance_pack_replacement(job, force=force)
    if step == "fallback":
        return await _run_single_episode_fallback(job)
    return None


async def _evaluate_collected_pack(job: dict[str, Any]) -> dict[str, Any]:
    from . import processor

    sonarr = SonarrClient()
    bazarr = BazarrClient()
    try:
        reports = []
        lacking = []
        covered = []
        bazarr_error = ""
        episodes = list((job.get("episodes") or {}).values())
        episodes.sort(key=lambda item: int(item.get("episode_number") or 0))
        for index, episode in enumerate(episodes):
            if index and config.bazarr_search_interval_seconds > 0:
                await asyncio.sleep(config.bazarr_search_interval_seconds)
            report = await _evaluate_pack_episode(processor, sonarr, bazarr, job, episode)
            reports.append(report)
            if report.get("bazarr_error"):
                bazarr_error = report["bazarr_error"]
            if report.get("skipped"):
                continue
            if report.get("lacking"):
                lacking.append(report)
            else:
                covered.append(report)

        evaluated = [
            row for row in reports
            if not row.get("skipped") and row.get("monitored", True)
        ]
        await log_decision({
            "action": "pack_evaluate",
            "reason": "season_pack_coverage",
            "media_type": PACK_MEDIA,
            "series_id": job.get("series_id"),
            "season_number": job.get("season_number"),
            "title": job.get("series_title"),
            "download_id": job.get("download_id"),
            "release_title": job.get("release_title"),
            "episodes": [
                {
                    "episode_id": row.get("episode_id"),
                    "episode_number": row.get("episode_number"),
                    "lacking": row.get("lacking"),
                    "languages": row.get("languages"),
                    "reason": row.get("reason"),
                }
                for row in reports
            ],
        })

        if bazarr_error:
            await log_decision({
                "action": "keep",
                "reason": "keep_bazarr_error",
                "media_type": PACK_MEDIA,
                "series_id": job.get("series_id"),
                "season_number": job.get("season_number"),
                "title": job.get("series_title"),
                "error": bazarr_error,
            })
            _clear_pack_job(job)
            return {"action": "keep", "reason": "keep_bazarr_error"}

        if not evaluated or len(lacking) * 2 <= len(evaluated):
            job["step"] = "fallback"
            job["episode_reports"] = reports
            job["fallback_reason"] = "half_or_fewer_lack_coverage"
            _save_pack_job(job)
            return await _run_single_episode_fallback(job)

        replace_ids = await _original_pack_episode_ids(sonarr, job)
        if not replace_ids:
            await log_decision({
                "action": "keep",
                "reason": "pack_files_replaced_elsewhere",
                "media_type": PACK_MEDIA,
                "series_id": job.get("series_id"),
                "season_number": job.get("season_number"),
                "title": job.get("series_title"),
            })
            _clear_pack_job(job)
            return {"action": "keep", "reason": "pack_files_replaced_elsewhere"}
        job["replace_episode_ids"] = replace_ids
        job["pack_episode_numbers"] = [
            int((job.get("episodes") or {}).get(str(episode_id), {}).get("episode_number") or 0)
            for episode_id in replace_ids
        ]
        alternative = await _find_pack_alternative(sonarr, job, lacking, covered)
        if not alternative:
            job["step"] = "fallback"
            job["episode_reports"] = reports
            job["fallback_reason"] = "no_better_pack"
            _save_pack_job(job)
            await log_decision({
                "action": "pack_fallback",
                "reason": "no_better_pack",
                "media_type": PACK_MEDIA,
                "series_id": job.get("series_id"),
                "season_number": job.get("season_number"),
                "title": job.get("series_title"),
            })
            return await _run_single_episode_fallback(job)

        retry_id = season_retry_id(job["series_id"], job["season_number"])
        attempts = await state_manager.get_retry_count(PACK_MEDIA, retry_id)
        if attempts >= config.max_retries:
            await log_decision({
                "action": "keep",
                "reason": "pack_retry_limit",
                "media_type": PACK_MEDIA,
                "series_id": job.get("series_id"),
                "season_number": job.get("season_number"),
                "title": job.get("series_title"),
                "attempts": attempts,
            })
            _clear_pack_job(job)
            return {"action": "keep", "reason": "pack_retry_limit"}

        if config.dry_run:
            await log_decision({
                "action": "reject_dry_run",
                "reason": "season_pack_swap",
                "media_type": PACK_MEDIA,
                "series_id": job.get("series_id"),
                "season_number": job.get("season_number"),
                "alternative": alternative.get("title"),
            })
            _clear_pack_job(job)
            return {"action": "reject_dry_run", "reason": "season_pack_swap"}

        job["alternative"] = alternative
        job["episode_reports"] = reports
        # A pack swap replaces every episode the original pack still owns,
        # including episodes that already have subtitles and unmonitored ones.
        job["replace_episode_ids"] = replace_ids
        job["step"] = "before_grab"
        _save_pack_job(job)
        await state_manager.increment_retry(
            PACK_MEDIA,
            retry_id,
            job.get("release_title") or "",
            job.get("download_id") or "",
        )
        return await _advance_pack_replacement(job, force=True)
    finally:
        await sonarr.close()
        await bazarr.close()


async def _episode_import_download_id(sonarr: SonarrClient, episode_id: int) -> str:
    try:
        rows = await sonarr.get_history(int(episode_id), None)
    except Exception as exc:
        logger.warning(f"Could not read import history for episode {episode_id}: {exc}")
        return ""
    newest = None
    newest_date = None
    for row in rows or []:
        if not isinstance(row, dict) or _history_event(row) != "downloadfolderimported" or not row.get("downloadId"):
            continue
        stamp = _parse_time(row.get("date"))
        if newest is None:
            newest = row
            newest_date = stamp
            continue
        if stamp and (newest_date is None or stamp > newest_date):
            newest = row
            newest_date = stamp
    return str(newest.get("downloadId")) if newest else ""


async def _refresh_replace_episode_ids(sonarr: SonarrClient, job: dict[str, Any]) -> list[int]:
    replace_ids = await _original_pack_episode_ids(sonarr, job)
    job["replace_episode_ids"] = replace_ids
    job["pack_episode_numbers"] = [
        int((job.get("episodes") or {}).get(str(episode_id), {}).get("episode_number") or 0)
        for episode_id in replace_ids
    ]
    _save_pack_job(job)
    return replace_ids


async def _original_pack_episode_ids(sonarr: SonarrClient, job: dict[str, Any]) -> list[int]:
    """Episodes whose current file still came from this pack download."""
    original = job.get("download_id") or ""
    chosen = []
    for episode in (job.get("episodes") or {}).values():
        episode_id = episode.get("episode_id")
        if not episode_id:
            continue
        try:
            current = await sonarr.get_episode(int(episode_id))
        except Exception as exc:
            logger.warning(f"Could not refresh episode {episode_id} before pack swap: {exc}")
            current = {}
        file_id = current.get("episodeFileId") or episode.get("episode_file_id")
        imported_from = await _episode_import_download_id(sonarr, int(episode_id))
        if current and current.get("hasFile") is False and imported_from and imported_from not in {original, job.get("replacement_download_id") or ""}:
            continue
        replacement = job.get("replacement_download_id") or ""
        if imported_from and replacement and imported_from == replacement:
            chosen.append(int(episode_id))
            continue
        if imported_from and original and imported_from != original:
            continue
        if not imported_from and file_id and episode.get("episode_file_id") and file_id != episode.get("episode_file_id"):
            continue
        chosen.append(int(episode_id))
    return chosen


async def _evaluate_pack_episode(processor, sonarr, bazarr, job, episode) -> dict[str, Any]:
    episode_id = episode.get("episode_id")
    desc = (
        f"{job.get('series_title')} S{int(episode.get('season_number') or 0):02d}"
        f"E{int(episode.get('episode_number') or 0):02d}"
    )
    monitored = episode.get("monitored", True)
    try:
        current = await sonarr.get_episode(int(episode_id))
        monitored = bool(current.get("monitored", monitored))
    except Exception:
        pass
    if not monitored:
        return {
            "episode_id": episode_id,
            "episode_number": episode.get("episode_number"),
            "skipped": True,
            "monitored": False,
            "lacking": False,
            "reason": "unmonitored",
            "languages": {},
        }
    file_id = episode.get("episode_file_id")
    linked = await processor._sonarr_file_episode_ids(sonarr, file_id)
    if linked is None or len(linked) != 1:
        return {
            "episode_id": episode_id,
            "episode_number": episode.get("episode_number"),
            "skipped": True,
            "monitored": True,
            "lacking": False,
            "reason": "keep_multi_episode_file",
            "languages": {},
        }
    has_pt_audio, _, embedded = await processor._inspect_media(
        episode.get("path") or "", episode.get("media_info") or {}
    )
    if has_pt_audio:
        return {
            "episode_id": episode_id,
            "episode_number": episode.get("episode_number"),
            "skipped": False,
            "lacking": False,
            "reason": "portuguese_audio",
            "languages": processor._language_report({}),
            "coverage": {},
            "providers": [],
        }
    coverage = processor._embedded_language_coverage(embedded)
    missing = processor._missing_languages(coverage) if config.require_all_languages else (
        [] if processor._languages_satisfied(coverage) else processor._required_languages()
    )
    providers, bazarr_error = await processor._search_bazarr_episode(
        bazarr,
        [{"id": episode_id}],
        job.get("series_id"),
        coverage,
    )
    if not bazarr_error and missing:
        processor._apply_bazarr_coverage(
            coverage, providers, config.min_score_episode, missing
        )
    lacking = not processor._languages_satisfied(coverage)
    return {
        "episode_id": episode_id,
        "episode_number": episode.get("episode_number"),
        "episode_file_id": file_id,
        "skipped": False,
        "monitored": True,
        "lacking": lacking,
        "reason": "missing_coverage" if lacking else processor._keep_reason(coverage),
        "languages": processor._language_report(coverage),
        "coverage": coverage,
        "providers": providers,
        "bazarr_error": bazarr_error,
        "title": desc,
    }


def _mapped_episode_numbers(candidate: dict[str, Any]) -> list[int]:
    numbers = candidate.get("mappedEpisodeNumbers") or candidate.get("episodeNumbers") or []
    mapped = []
    for number in numbers:
        try:
            mapped.append(int(number))
        except (TypeError, ValueError):
            continue
    return mapped


def _release_covers_pack(candidate: dict[str, Any], episode_numbers: list[int]) -> bool:
    mapped = _mapped_episode_numbers(candidate)
    if not mapped:
        return True
    needed = {int(number) for number in episode_numbers if number}
    return needed.issubset(set(mapped))


def _is_full_season_release(candidate: dict[str, Any]) -> bool:
    if candidate.get("fullSeason") is True:
        return True
    numbers = candidate.get("episodeNumbers") or candidate.get("mappedEpisodeNumbers") or []
    if numbers:
        return False
    title = candidate.get("title") or candidate.get("releaseTitle") or ""
    return release_parsed_as_full_season(title, candidate)


def _pack_evidence_languages(processor, title: str, providers: list) -> set[str]:
    return set(processor.alternative_subtitle_evidence(title, providers))


async def _find_pack_alternative(sonarr, job, lacking, covered) -> Optional[dict[str, Any]]:
    from . import processor

    try:
        releases = await sonarr.get_season_releases(job["series_id"], job["season_number"])
        blocklist = await sonarr.get_blocklist()
        rejected = await state_manager.get_rejected_titles(
            PACK_MEDIA, season_retry_id(job["series_id"], job["season_number"])
        )
    except Exception as exc:
        logger.warning(f"Season pack search failed for {job.get('series_title')}: {exc}")
        return None

    usable = []
    for candidate in releases or []:
        if not isinstance(candidate, dict) or not _is_full_season_release(candidate):
            continue
        if not _release_covers_pack(candidate, job.get("pack_episode_numbers") or []):
            continue
        usable.append(candidate)
    usable = processor.list_usable_alternatives(
        usable,
        job.get("release_title") or "",
        job.get("download_id") or "",
        {},
        blocklist,
        rejected,
    )

    qualified = []
    for candidate in usable:
        title = candidate.get("title") or ""
        improved = 0
        loses_coverage = False
        for row in lacking:
            predicted = _pack_evidence_languages(processor, title, row.get("providers") or [])
            current = processor._covered_languages(row.get("coverage") or {})
            missing = set(processor._required_languages()) - current
            if current - predicted:
                loses_coverage = True
                break
            if predicted.intersection(missing):
                improved += 1
        if loses_coverage:
            continue
        for row in covered:
            predicted = _pack_evidence_languages(processor, title, row.get("providers") or [])
            current = processor._covered_languages(row.get("coverage") or {})
            if current - predicted:
                loses_coverage = True
                break
        if loses_coverage:
            continue
        if lacking and improved * 2 <= len(lacking):
            continue
        qualified.append(candidate)

    if not qualified:
        return None
    qualified.sort(key=lambda item: processor._release_rank(item), reverse=True)
    best = qualified[0]
    return {
        "guid": best.get("guid"),
        "indexerId": best.get("indexerId"),
        "title": best.get("title") or "",
        "fullSeason": True,
    }


async def _run_single_episode_fallback(job: dict[str, Any], episode_ids: Optional[set] = None) -> dict[str, Any]:
    from .processor import process_sonarr_event

    reports = job.get("episode_reports") or []
    lacking_ids = {
        row.get("episode_id")
        for row in reports
        if row.get("lacking") and not row.get("skipped")
    }
    if episode_ids is not None:
        lacking_ids = {episode_id for episode_id in lacking_ids if episode_id in episode_ids}
    episodes = job.get("episodes") or {}
    sonarr = SonarrClient()
    try:
        live = {}
        for episode_id in lacking_ids:
            try:
                live[episode_id] = await sonarr.get_episode(int(episode_id))
            except Exception:
                live[episode_id] = {}
    finally:
        await sonarr.close()
    for episode_id in sorted(lacking_ids):
        episode = episodes.get(str(episode_id)) or {}
        report = next((row for row in reports if row.get("episode_id") == episode_id), {})
        episode_number = episode.get("episode_number") or report.get("episode_number") or 0
        current = live.get(episode_id) or {}
        file_id = current.get("episodeFileId") if current.get("hasFile") else None
        event = {
            "eventType": "Download",
            "source": "sonarr",
            "_pack_fallback": True,
            "series": {
                "id": job.get("series_id"),
                "title": job.get("series_title"),
                "seriesType": "standard",
            },
            "episodes": [{
                "id": episode_id,
                "seasonNumber": episode.get("season_number") or job.get("season_number"),
                "episodeNumber": episode_number,
            }],
            "episodeFile": {
                "id": file_id,
                "path": episode.get("path") or "" if file_id else "",
                "mediaInfo": episode.get("media_info") or {} if file_id else {},
                "sceneName": job.get("release_title") or "",
            },
            "release": {"releaseTitle": job.get("release_title") or ""},
            "downloadId": job.get("download_id") or "",
        }
        await process_sonarr_event(event)
    await log_decision({
        "action": "pack_fallback",
        "reason": job.get("fallback_reason") or "single_episode",
        "media_type": PACK_MEDIA,
        "series_id": job.get("series_id"),
        "season_number": job.get("season_number"),
        "title": job.get("series_title"),
        "episode_ids": sorted(lacking_ids),
    })
    if episode_ids is None:
        _clear_pack_job(job)
    return {"action": "fallback", "reason": job.get("fallback_reason")}


def _queue_season(item: dict[str, Any]) -> Optional[int]:
    if item.get("seasonNumber") is not None:
        return int(item["seasonNumber"])
    episode = item.get("episode") or {}
    if isinstance(episode, dict) and episode.get("seasonNumber") is not None:
        return int(episode["seasonNumber"])
    return None


def _queue_rows_for_download(
    queue: list,
    download_id: str,
    title: str,
    series_id: int,
    season_number: int,
) -> list[dict[str, Any]]:
    rows = []
    for item in queue or []:
        if not isinstance(item, dict):
            continue
        if download_id and item.get("downloadId") == download_id:
            rows.append(item)
            continue
        if not title or item.get("title") != title:
            continue
        if item.get("seriesId") != series_id:
            continue
        season = _queue_season(item)
        if season != int(season_number):
            continue
        rows.append(item)
    return rows


def _download_state(rows: list[dict[str, Any]], history: list[dict[str, Any]], download_id: str) -> str:
    for row in history or []:
        if not isinstance(row, dict):
            continue
        event = _history_event(row)
        if download_id and row.get("downloadId") not in {download_id, None, ""}:
            continue
        if event == "downloadfailed":
            return "failed"
    for item in rows:
        status = str(item.get("status") or "").replace(" ", "").lower()
        tracked = str(item.get("trackedDownloadState") or "").replace(" ", "").lower()
        if status in _FAILED_QUEUE or tracked in _FAILED_QUEUE:
            return "failed"
        if tracked in _READY_TRACKED:
            return "downloaded"
        if status or tracked:
            return "downloading"
    if download_id and any(
        isinstance(row, dict)
        and row.get("downloadId") == download_id
        and _history_event(row) == "downloadfolderimported"
        for row in history or []
    ):
        return "imported"
    return "missing"


def _history_ids(rows: list) -> list:
    ids = []
    for row in rows or []:
        if isinstance(row, dict) and row.get("id") is not None:
            ids.append(row["id"])
    return ids


async def _snapshot_grab(sonarr: SonarrClient, job: dict[str, Any]) -> None:
    queue = await sonarr.get_queue()
    job["known_queue_download_ids"] = [
        item.get("downloadId") for item in queue or []
        if isinstance(item, dict) and item.get("downloadId")
    ]
    history_ids = []
    for episode_id in job.get("replace_episode_ids") or []:
        try:
            history_ids.extend(_history_ids(await sonarr.get_history(int(episode_id), "grabbed")))
        except Exception as exc:
            logger.warning(f"Could not snapshot grab history for episode {episode_id}: {exc}")
    job["known_history_ids"] = history_ids
    _save_pack_job(job)


async def _reconcile_grab(sonarr: SonarrClient, job: dict[str, Any]) -> str:
    title = (job.get("alternative") or {}).get("title") or ""
    known_queue = set(job.get("known_queue_download_ids") or [])
    known_history = set(job.get("known_history_ids") or [])
    queue = await sonarr.get_queue()
    for item in _queue_rows_for_download(
        queue, "", title, int(job["series_id"]), int(job["season_number"])
    ):
        download_id = item.get("downloadId") or ""
        if download_id and download_id not in known_queue:
            return download_id
    for episode_id in job.get("replace_episode_ids") or []:
        try:
            history = await sonarr.get_history(int(episode_id), "grabbed")
        except Exception:
            continue
        for row in history or []:
            if not isinstance(row, dict):
                continue
            if row.get("id") in known_history:
                continue
            if title and row.get("sourceTitle") not in {title, None, ""} and row.get("sourceTitle") != title:
                continue
            if row.get("downloadId"):
                return str(row["downloadId"])
    return ""


async def _replacement_queue_rows(sonarr: SonarrClient, job: dict[str, Any]) -> list[dict[str, Any]]:
    download_id = job.get("replacement_download_id") or ""
    if not download_id:
        return []
    queue = await sonarr.get_queue()
    return [
        item for item in queue or []
        if isinstance(item, dict) and item.get("downloadId") == download_id
    ]


def _remember_replacement_path(job: dict[str, Any], rows: list[dict[str, Any]]) -> None:
    output_path = next((row.get("outputPath") for row in rows if isinstance(row, dict) and row.get("outputPath")), "")
    if output_path and job.get("replacement_output_path") != output_path:
        job["replacement_output_path"] = output_path
        _save_pack_job(job)


def _queue_protocol(rows: list[dict[str, Any]]) -> str:
    for row in rows:
        protocol = row.get("protocol")
        if isinstance(protocol, dict):
            protocol = protocol.get("name") or protocol.get("id")
        if protocol:
            return str(protocol).replace(" ", "").lower()
    return ""


async def _remove_replacement_download(sonarr: SonarrClient, job: dict[str, Any]) -> dict[str, Any]:
    """Drop only the getter's replacement from the queue, without a redownload search.

    Torrents stay in the download client so seeding is not stopped. Usenet items
    can be removed from the client. Either way the download id and path are kept
    on the job for /status.
    """
    rows = await _replacement_queue_rows(sonarr, job)
    _remember_replacement_path(job, rows)
    protocol = _queue_protocol(rows)
    remove_from_client = protocol not in {"", "torrent"}
    removed = []
    seen = set()
    for row in rows:
        queue_id = row.get("id")
        download_id = row.get("downloadId")
        if queue_id is None or download_id in seen:
            continue
        seen.add(download_id)
        await sonarr.remove_queue_item(
            int(queue_id),
            blocklist=True,
            skip_redownload=True,
            remove_from_client=remove_from_client,
        )
        removed.append(int(queue_id))
    leftover = {
        "download_id": job.get("replacement_download_id") or "",
        "path": job.get("replacement_output_path") or "",
        "removed_queue_ids": removed,
        "removed_from_client": bool(removed) and remove_from_client,
        "left_in_client": bool(job.get("replacement_download_id")) and not (removed and remove_from_client),
    }
    job["leftover_replacement"] = leftover
    return leftover


async def _replacement_imported_episodes(
    sonarr: SonarrClient,
    job: dict[str, Any],
) -> Optional[set[int]]:
    download_id = job.get("replacement_download_id") or ""
    if not download_id:
        return set()
    try:
        history = await sonarr.get_history_by_download_id(download_id)
    except Exception as exc:
        logger.warning(f"Could not read replacement import history: {exc}")
        return None
    imported = set()
    for row in history or []:
        if (
            isinstance(row, dict)
            and row.get("episodeId")
            and row.get("downloadId") in {download_id, None, ""}
            and _history_event(row) == "downloadfolderimported"
        ):
            imported.add(int(row["episodeId"]))
    return imported


async def _multi_episode_gap(
    sonarr: SonarrClient,
    job: dict[str, Any],
    covered: set[int],
) -> list[int]:
    """A multi-episode file may be replaced only when every one of its episodes is covered."""
    missing = []
    seen_files = set()
    for episode_id in job.get("replace_episode_ids") or []:
        episode = (job.get("episodes") or {}).get(str(episode_id)) or {}
        file_id = episode.get("episode_file_id")
        if not file_id or file_id in seen_files:
            continue
        seen_files.add(file_id)
        try:
            linked = await sonarr.get_episodes_by_file_id(int(file_id))
        except Exception as exc:
            logger.warning(f"Could not read episodes for file {file_id}: {exc}")
            return [int(episode_id)]
        linked_ids = [int(row["id"]) for row in linked or [] if isinstance(row, dict) and row.get("id")]
        if len(linked_ids) <= 1:
            continue
        for linked_id in linked_ids:
            if linked_id not in covered:
                missing.append(linked_id)
    return sorted(set(missing))


async def _keep_incomplete_pack(
    sonarr: SonarrClient,
    job: dict[str, Any],
    missing_episode_ids: list[int],
) -> dict[str, Any]:
    alternative = (job.get("alternative") or {}).get("title") or ""
    removed = {}
    try:
        removed = await _remove_replacement_download(sonarr, job)
    except Exception as exc:
        logger.warning(f"Could not remove incomplete replacement download: {exc}")
        removed = {
            "download_id": job.get("replacement_download_id") or "",
            "path": job.get("replacement_output_path") or "",
        }
    retry_id = season_retry_id(job["series_id"], job["season_number"])
    await state_manager.increment_retry(
        PACK_MEDIA,
        retry_id,
        alternative,
        job.get("replacement_download_id") or "",
    )
    leftover = removed if isinstance(removed, dict) else {}
    await log_decision({
        "action": "keep",
        "reason": "keep_incomplete_pack",
        "media_type": PACK_MEDIA,
        "series_id": job.get("series_id"),
        "season_number": job.get("season_number"),
        "title": job.get("series_title"),
        "alternative": alternative,
        "missing_episode_ids": missing_episode_ids,
        "leftover_download_id": leftover.get("download_id") or job.get("replacement_download_id") or "",
        "leftover_path": leftover.get("path") or job.get("replacement_output_path") or "",
        "removed_queue_ids": leftover.get("removed_queue_ids") or [],
        "removed_from_client": leftover.get("removed_from_client"),
        "left_in_client": leftover.get("left_in_client"),
    })
    logger.info(
        "Keeping season pack %s S%s: replacement listing is missing episodes %s",
        job.get("series_title"),
        job.get("season_number"),
        missing_episode_ids,
    )
    _clear_pack_job(job)
    return {"action": "keep", "reason": "keep_incomplete_pack"}


async def _advance_pack_replacement(job: dict[str, Any], force: bool = False) -> dict[str, Any]:
    sonarr = SonarrClient()
    try:
        alternative = job.get("alternative") or {}
        title = alternative.get("title") or ""
        step = job.get("step")

        if step == "before_grab":
            if config.dry_run:
                _clear_pack_job(job)
                return {"action": "reject_dry_run"}
            if job.get("known_history_ids") is None:
                await _snapshot_grab(sonarr, job)
            found = await _reconcile_grab(sonarr, job)
            if found:
                job["replacement_download_id"] = found
                job["step"] = "grabbed"
                job["grabbed_at"] = job.get("grabbed_at") or _now().isoformat()
                _save_pack_job(job)
                step = "grabbed"
            else:
                try:
                    await sonarr.grab_release(alternative["guid"], int(alternative["indexerId"]))
                except Exception as exc:
                    logger.warning(f"Season pack grab failed: {exc}")
                    job["step"] = "fallback"
                    job["fallback_reason"] = "pack_grab_failed"
                    _save_pack_job(job)
                    return await _run_single_episode_fallback(job)
                found = await _reconcile_grab(sonarr, job)
                job["step"] = "grabbed"
                job["grabbed_at"] = _now().isoformat()
                if found:
                    job["replacement_download_id"] = found
                _save_pack_job(job)
                step = "grabbed"

        queue = await sonarr.get_queue()
        download_id = job.get("replacement_download_id") or ""
        rows = _queue_rows_for_download(
            queue, download_id, title, int(job["series_id"]), int(job["season_number"])
        )
        if rows and not download_id:
            download_id = rows[0].get("downloadId") or ""
            job["replacement_download_id"] = download_id
            _save_pack_job(job)
        if rows:
            _remember_replacement_path(job, rows)
        if job.get("episodes"):
            await _refresh_replace_episode_ids(sonarr, job)
        history = []
        if download_id:
            try:
                history = await sonarr.get_history_by_download_id(download_id)
            except Exception as exc:
                logger.warning(f"Could not read replacement history: {exc}")
        state = _download_state(rows, history, download_id)

        if state == "failed" and step in {"grabbed", "downloading", "before_grab"}:
            await log_decision({
                "action": "keep",
                "reason": "pack_download_failed",
                "media_type": PACK_MEDIA,
                "series_id": job.get("series_id"),
                "season_number": job.get("season_number"),
                "title": job.get("series_title"),
                "alternative": title,
            })
            _clear_pack_job(job)
            return {"action": "keep", "reason": "pack_download_failed"}

        if step in {"grabbed", "downloading"}:
            if state not in {"downloaded", "imported"}:
                job["step"] = "downloading"
                _save_pack_job(job)
                started = _parse_time(job.get("grabbed_at"))
                if started and (_now() - started).total_seconds() > config.pack_download_wait_seconds:
                    await log_decision({
                        "action": "keep",
                        "reason": "pack_download_timeout",
                        "media_type": PACK_MEDIA,
                        "series_id": job.get("series_id"),
                        "title": job.get("series_title"),
                    })
                    _clear_pack_job(job)
                    return {"action": "keep", "reason": "pack_download_timeout"}
                return {"action": "waiting", "reason": "pack_downloading"}
            job["step"] = "downloaded"
            _save_pack_job(job)
            step = "downloaded"

        if step == "downloaded":
            next_check = _parse_time(job.get("listing_next_check_at"))
            if next_check and _now() < next_check and not job.get("listing_ready"):
                return {"action": "waiting", "reason": "pack_listing_empty"}
            await _refresh_replace_episode_ids(sonarr, job)
            listing = await _wanted_manual_files(sonarr, job)
            imported = await _replacement_imported_episodes(sonarr, job)
            expected = set(job.get("replace_episode_ids") or [])
            if imported is not None and expected and expected.issubset(imported):
                job["step"] = "importing"
                job["import_requested_at"] = _now().isoformat()
                _save_pack_job(job)
                return await _finish_replacement_pack(job)
            if imported and expected and not expected.issubset(imported) and not listing["files"]:
                return await _mark_pack_unresolved(
                    job,
                    "replacement pack imported only part of the original pack",
                    missing_episode_ids=sorted(expected - imported),
                )
            if not listing["files"]:
                return await _wait_for_pack_listing(job)
            missing = sorted(expected - set(listing["episode_ids"]) - set(imported or []))
            covered = set(listing["episode_ids"]) | set(imported or [])
            multi_gap = await _multi_episode_gap(sonarr, job, covered)
            if missing or multi_gap:
                if imported:
                    return await _mark_pack_unresolved(
                        job,
                        "replacement pack imported only part of the original pack",
                        missing_episode_ids=missing or sorted(expected - imported),
                    )
                return await _keep_incomplete_pack(sonarr, job, missing or multi_gap)
            job["listing_ready"] = True
            job["download_episode_ids"] = listing["episode_ids"]
            job["step"] = "importing"
            job["import_requested_at"] = _now().isoformat()
            job["import_submissions"] = 0
            _save_pack_job(job)
            remaining = [
                item for item in listing["files"]
                if any(episode_id not in set(imported or []) for episode_id in (item.get("episodeIds") or []))
            ]
            await _submit_manual_import(sonarr, job, remaining or listing["files"])
            return {"action": "waiting", "reason": "pack_import_requested"}

        if step == "importing":
            return await _advance_pack_import(sonarr, job)

        return {"action": "waiting", "reason": step}
    finally:
        await sonarr.close()


def _rejection_text(rejection: Any) -> str:
    if isinstance(rejection, dict):
        return str(rejection.get("reason") or rejection.get("message") or "")
    return str(rejection or "")


def _listing_item_usable(item: dict[str, Any], series_id: int, season_number: int) -> bool:
    series = item.get("series") or {}
    item_series = series.get("id") if isinstance(series, dict) else item.get("seriesId")
    if item_series is None or int(item_series) != int(series_id):
        return False
    if item.get("seasonNumber") is None or int(item["seasonNumber"]) != int(season_number):
        return False
    rejections = item.get("rejections") or []
    if not rejections:
        return True
    return all(_EXISTING_FILE_REJECTION.search(_rejection_text(reason)) for reason in rejections)


async def _wanted_manual_files(sonarr: SonarrClient, job: dict[str, Any]) -> dict[str, Any]:
    download_id = job.get("replacement_download_id") or ""
    wanted = set(job.get("replace_episode_ids") or [])
    result = {"files": [], "episode_ids": [], "already_imported": False}
    if not download_id:
        return result
    try:
        items = await sonarr.get_manual_import(download_id)
    except Exception as exc:
        logger.warning(f"Could not list downloaded pack files: {exc}")
        items = None
    if items == [] and job.get("replacement_output_path"):
        try:
            items = await sonarr.get_manual_import("", job.get("replacement_output_path") or "")
        except Exception as exc:
            logger.warning(f"Could not list downloaded pack folder: {exc}")
            items = None
    if items is None:
        return result
    files = []
    episode_ids = []
    for item in items or []:
        if not isinstance(item, dict):
            continue
        if not _listing_item_usable(item, int(job["series_id"]), int(job["season_number"])):
            continue
        mapped = []
        for episode in item.get("episodes") or []:
            if isinstance(episode, dict) and episode.get("id"):
                mapped.append(int(episode["id"]))
            elif isinstance(episode, int):
                mapped.append(episode)
        chosen = [episode_id for episode_id in mapped if episode_id in wanted]
        if not chosen:
            continue
        if not item.get("path") or not item.get("quality") or not item.get("languages"):
            continue
        series = item.get("series") or {}
        files.append({
            "path": item.get("path"),
            "folderName": item.get("folderName"),
            "seriesId": series.get("id") or job.get("series_id"),
            "episodeIds": chosen,
            "releaseGroup": item.get("releaseGroup"),
            "quality": item.get("quality"),
            "languages": item.get("languages"),
            "indexerFlags": item.get("indexerFlags") or 0,
            "releaseType": item.get("releaseType"),
            "downloadId": download_id,
        })
        episode_ids.extend(chosen)
    result["files"] = files
    result["episode_ids"] = sorted(set(episode_ids))
    if not files and not items:
        imported = await _replacement_imported_episodes(sonarr, job)
        if imported is not None and wanted and wanted.issubset(imported):
            result["already_imported"] = True
    return result


def _command_status(command: Optional[dict[str, Any]]) -> str:
    if not command:
        return ""
    return str(command.get("status") or "").replace(" ", "").lower()


def _command_name(command: dict[str, Any]) -> str:
    return str(command.get("name") or command.get("commandName") or "").replace(" ", "").lower()


async def _running_manual_import(sonarr: SonarrClient) -> Optional[dict[str, Any]]:
    try:
        commands = await sonarr.get_commands()
    except Exception as exc:
        logger.warning(f"Could not list Sonarr commands: {exc}")
        raise
    for command in commands or []:
        if not isinstance(command, dict):
            continue
        if _command_name(command) == "manualimport" and _command_status(command) in _COMMAND_RUNNING:
            return command
    return None


async def _import_command_running(sonarr: SonarrClient, job: dict[str, Any]) -> bool:
    command_id = job.get("import_command_id")
    if command_id:
        try:
            command = await sonarr.get_command(int(command_id))
        except Exception as exc:
            logger.warning(f"Could not read ManualImport command {command_id}: {exc}")
            return True
        if command and _command_status(command) in _COMMAND_RUNNING:
            return True
        if command:
            job["import_command_id"] = None
            _save_pack_job(job)
            return False
    try:
        running = await _running_manual_import(sonarr)
    except Exception:
        return True
    if running and running.get("id") is not None:
        job["import_command_id"] = running["id"]
        _save_pack_job(job)
        return True
    return False


def _import_retry_delay(submissions: int) -> int:
    index = min(max(submissions, 1), len(_IMPORT_RETRY_DELAYS)) - 1
    return _IMPORT_RETRY_DELAYS[index]


async def _submit_manual_import(sonarr: SonarrClient, job: dict[str, Any], files: list[dict[str, Any]]) -> None:
    if not files:
        return
    if await _import_command_running(sonarr, job):
        return
    submissions = int(job.get("import_submissions") or 0)
    if submissions >= _MAX_IMPORT_SUBMISSIONS:
        return
    job["import_submissions"] = submissions + 1
    job["import_last_submitted_at"] = _now().isoformat()
    job["import_command_id"] = None
    _save_pack_job(job)
    try:
        result = await sonarr.run_command("ManualImport", importMode="auto", files=files)
    except Exception as exc:
        logger.warning(f"Manual import of season pack failed: {exc}")
        try:
            running = await _running_manual_import(sonarr)
        except Exception:
            return
        if running and running.get("id") is not None:
            job["import_command_id"] = running["id"]
            _save_pack_job(job)
        return
    if isinstance(result, dict) and result.get("id") is not None:
        job["import_command_id"] = result["id"]
        _save_pack_job(job)


def _files_for_episodes(files: list[dict[str, Any]], episode_ids: set[int]) -> list[dict[str, Any]]:
    chosen = []
    for item in files:
        ids = [episode_id for episode_id in (item.get("episodeIds") or []) if episode_id in episode_ids]
        if not ids:
            continue
        narrowed = dict(item)
        narrowed["episodeIds"] = ids
        chosen.append(narrowed)
    return chosen


async def _wait_for_pack_listing(job: dict[str, Any]) -> dict[str, Any]:
    if not job.get("listing_wait_started_at"):
        job["listing_wait_started_at"] = _now().isoformat()
        job["listing_attempts"] = 0
        job["listing_next_check_at"] = _now().isoformat()
        _save_pack_job(job)
    started = _parse_time(job.get("listing_wait_started_at"))
    if started and (_now() - started).total_seconds() >= config.pack_listing_wait_seconds:
        return await _mark_pack_unresolved(
            job,
            "downloaded pack listing stayed empty",
            missing_episode_ids=list(job.get("replace_episode_ids") or []),
        )
    next_check = _parse_time(job.get("listing_next_check_at"))
    if next_check and _now() < next_check:
        return {"action": "waiting", "reason": "pack_listing_empty"}
    attempts = int(job.get("listing_attempts") or 0) + 1
    delay = min(60, 5 * (2 ** (attempts - 1)))
    job["listing_attempts"] = attempts
    job["listing_next_check_at"] = (_now().timestamp() + delay)
    job["listing_next_check_at"] = datetime.fromtimestamp(
        job["listing_next_check_at"], timezone.utc
    ).isoformat()
    _save_pack_job(job)
    return {"action": "waiting", "reason": "pack_listing_empty"}


async def _advance_pack_import(sonarr: SonarrClient, job: dict[str, Any]) -> dict[str, Any]:
    await _refresh_replace_episode_ids(sonarr, job)
    imported = await _replacement_imported_episodes(sonarr, job)
    expected = set(job.get("replace_episode_ids") or [])
    late_ids = set(job.get("late_pack_episode_ids") or [])
    if late_ids and imported is not None and not late_ids.issubset(imported):
        listing = await _wanted_manual_files(sonarr, job)
        if listing["files"] and late_ids.issubset(set(listing["episode_ids"]) | imported):
            files = _files_for_episodes(listing["files"], late_ids - imported)
            if files and not await _import_command_running(sonarr, job):
                await _submit_manual_import(sonarr, job, files)
            job["late_pack_episode_ids"] = sorted(late_ids - imported)
            _save_pack_job(job)
        elif not listing["files"]:
            return await _mark_pack_unresolved(
                job,
                "late original-pack episode arrived after import started",
                missing_episode_ids=sorted(late_ids - imported),
            )
    if imported is None:
        return {"action": "waiting", "reason": "pack_import_history_unavailable"}
    if expected and expected.issubset(imported):
        return await _finish_replacement_pack(job)
    started = _parse_time(job.get("import_requested_at"))
    timed_out = bool(
        started and (_now() - started).total_seconds() > config.pack_import_wait_seconds
    )
    if await _import_command_running(sonarr, job):
        if timed_out:
            missing = [episode_id for episode_id in expected if episode_id not in imported]
            return await _mark_pack_unresolved(
                job,
                "replacement import did not finish",
                missing_episode_ids=missing,
            )
        return {"action": "waiting", "reason": "pack_importing"}

    missing = {episode_id for episode_id in expected if episode_id not in imported}
    submissions = int(job.get("import_submissions") or 0)
    last_submitted = _parse_time(job.get("import_last_submitted_at"))
    delay = _import_retry_delay(submissions or 1)
    delay_elapsed = last_submitted is None or (_now() - last_submitted).total_seconds() >= delay

    if timed_out or (submissions >= _MAX_IMPORT_SUBMISSIONS and delay_elapsed):
        return await _mark_pack_unresolved(
            job,
            "replacement import did not finish",
            missing_episode_ids=sorted(missing),
        )
    if submissions >= _MAX_IMPORT_SUBMISSIONS or not delay_elapsed:
        return {"action": "waiting", "reason": "pack_importing"}

    listing = await _wanted_manual_files(sonarr, job)
    files = _files_for_episodes(listing["files"], missing)
    if files:
        await _submit_manual_import(sonarr, job, files)
    return {"action": "waiting", "reason": "pack_importing"}


async def _replacement_files_present(sonarr: SonarrClient, job: dict[str, Any]) -> set[int]:
    present = set()
    for episode_id in job.get("replace_episode_ids") or []:
        try:
            episode = await sonarr.get_episode(int(episode_id))
        except Exception:
            continue
        if episode.get("hasFile") and episode.get("episodeFileId"):
            original = ((job.get("episodes") or {}).get(str(episode_id)) or {}).get("episode_file_id")
            if episode.get("episodeFileId") != original:
                present.add(int(episode_id))
    for episode_id, imported in (job.get("replacement_imports") or {}).items():
        original = ((job.get("episodes") or {}).get(str(episode_id)) or {}).get("episode_file_id")
        if imported.get("episode_file_id") and imported.get("episode_file_id") != original:
            present.add(int(episode_id))
    return present


async def _mark_pack_unresolved(
    job: dict[str, Any],
    reason: str,
    missing_episode_ids: Optional[list] = None,
) -> dict[str, Any]:
    job["step"] = "unresolved"
    job["unresolved"] = True
    job["last_error"] = reason
    _save_pack_job(job)
    logger.error(
        "Season pack %s S%s unresolved: %s",
        job.get("series_title"),
        job.get("season_number"),
        reason,
    )
    await log_decision({
        "action": "unresolved",
        "reason": reason,
        "media_type": PACK_MEDIA,
        "series_id": job.get("series_id"),
        "season_number": job.get("season_number"),
        "title": job.get("series_title"),
        "episode_ids": missing_episode_ids or [],
    })
    missing = set(missing_episode_ids or [])
    if missing:
        sonarr = SonarrClient()
        try:
            imported = await _replacement_imported_episodes(sonarr, job)
            no_file = set()
            still_old = set()
            for episode_id in missing:
                episode = await sonarr.get_episode(int(episode_id))
                if not episode.get("hasFile"):
                    no_file.add(int(episode_id))
                elif imported is None or int(episode_id) not in imported:
                    still_old.add(int(episode_id))
        finally:
            await sonarr.close()
        job["unresolved_no_file"] = sorted(no_file)
        job["unresolved_old_pack"] = sorted(still_old)
        job["leftover_replacement"] = {
            "download_id": job.get("replacement_download_id") or "",
            "path": job.get("replacement_output_path") or "",
            "left_in_client": True,
        }
        _save_pack_job(job)
        await log_decision({
            "action": "unresolved",
            "reason": reason,
            "media_type": PACK_MEDIA,
            "series_id": job.get("series_id"),
            "season_number": job.get("season_number"),
            "title": job.get("series_title"),
            "old_pack_episode_ids": sorted(still_old),
            "no_file_episode_ids": sorted(no_file),
            "leftover_download_id": job.get("replacement_download_id") or "",
            "leftover_path": job.get("replacement_output_path") or "",
        })
        if no_file:
            job["fallback_reason"] = "pack_import_unresolved"
            await _run_single_episode_fallback(job, no_file)
    return {"action": "unresolved", "reason": reason}


async def _finish_replacement_pack(job: dict[str, Any]) -> dict[str, Any]:
    """Evaluate the imported replacement once, then clear the job.

    Sonarr v4.0.20.3014 has no blocklist write that avoids DownloadFailedEvent.
    The old pack stays excluded in getter state.
    """
    await log_decision({
        "action": "pack_replaced",
        "reason": "replacement_imported",
        "media_type": PACK_MEDIA,
        "series_id": job.get("series_id"),
        "season_number": job.get("season_number"),
        "title": job.get("series_title"),
        "old_release": job.get("release_title"),
        "new_release": (job.get("alternative") or {}).get("title"),
        "blocklist": "getter_exclusion_only",
        "blocklist_reason": "no_sonarr_blocklist_without_redownload",
    })
    replacement_job = dict(job)
    replacement_job["download_id"] = job.get("replacement_download_id") or job.get("download_id") or ""
    replacement_job["release_title"] = (job.get("alternative") or {}).get("title") or ""
    replacement_job["episodes"] = {}
    replacement_job["step"] = "collecting"
    imports = job.get("replacement_imports") or {}
    sonarr = SonarrClient()
    try:
        for episode_id in job.get("replace_episode_ids") or []:
            imported = imports.get(str(episode_id)) or {}
            original = (job.get("episodes") or {}).get(str(episode_id)) or {}
            episode = await sonarr.get_episode(int(episode_id))
            replacement_job["episodes"][str(episode_id)] = {
                "episode_id": episode_id,
                "season_number": job.get("season_number"),
                "episode_number": imported.get("episode_number") or original.get("episode_number") or 0,
                "episode_file_id": episode.get("episodeFileId") or imported.get("episode_file_id"),
                "path": imported.get("path") or original.get("path") or "",
                "media_info": imported.get("media_info") or {},
                "has_file": episode.get("hasFile"),
            }
    finally:
        await sonarr.close()

    _clear_pack_job(job)
    if replacement_job["episodes"]:
        return await _evaluate_replacement_once(replacement_job)
    return {"action": "cleared", "reason": "replacement_imported"}


async def _evaluate_replacement_once(job: dict[str, Any]) -> dict[str, Any]:
    from . import processor

    sonarr = SonarrClient()
    bazarr = BazarrClient()
    try:
        reports = []
        lacking = 0
        evaluated = 0
        for index, episode in enumerate((job.get("episodes") or {}).values()):
            if index and config.bazarr_search_interval_seconds > 0:
                await asyncio.sleep(config.bazarr_search_interval_seconds)
            report = await _evaluate_pack_episode(processor, sonarr, bazarr, job, episode)
            reports.append(report)
            if report.get("skipped"):
                continue
            evaluated += 1
            if report.get("lacking"):
                lacking += 1
        await log_decision({
            "action": "pack_evaluate",
            "reason": "replacement_pack_coverage",
            "media_type": PACK_MEDIA,
            "series_id": job.get("series_id"),
            "season_number": job.get("season_number"),
            "title": job.get("series_title"),
            "download_id": job.get("download_id"),
            "release_title": job.get("release_title"),
            "episodes": [
                {
                    "episode_id": row.get("episode_id"),
                    "episode_number": row.get("episode_number"),
                    "lacking": row.get("lacking"),
                    "languages": row.get("languages"),
                    "reason": row.get("reason"),
                }
                for row in reports
            ],
        })
        attempts = await state_manager.get_retry_count(
            PACK_MEDIA, season_retry_id(job["series_id"], job["season_number"])
        )
        if evaluated and lacking * 2 > evaluated and attempts < config.max_retries:
            job["step"] = "collecting"
            job["episode_reports"] = reports
            job["first_seen_at"] = _now().isoformat()
            job["last_import_at"] = _now().isoformat()
            _save_pack_job(job)
            return {"action": "reevaluate", "reason": "replacement_still_lacking"}
        return {"action": "cleared", "reason": "replacement_evaluated"}
    finally:
        await sonarr.close()
        await bazarr.close()
