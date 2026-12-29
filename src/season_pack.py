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

# Queue states that mean the bytes are on disk. A grab alone is not enough.
_DOWNLOADED_QUEUE = {
    "completed",
    "importpending",
    "importblocked",
    "importing",
    "imported",
}
_FAILED_QUEUE = {"failed", "failedpending"}


def pack_item_id(series_id: int, season_number: int) -> str:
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


def _load_pack_job(series_id: int, season_number: int) -> Optional[dict[str, Any]]:
    jobs = load_pending_jobs()
    return jobs.get(f"{PACK_MEDIA}:{pack_item_id(series_id, season_number)}")


def _save_pack_job(job: dict[str, Any]) -> None:
    job["media_type"] = PACK_MEDIA
    job["item_id"] = pack_item_id(job["series_id"], job["season_number"])
    save_pending_job(job)


def _clear_pack_job(job: dict[str, Any]) -> None:
    clear_pending_job(PACK_MEDIA, pack_item_id(job["series_id"], job["season_number"]))


def _event_release_title(event: dict[str, Any]) -> str:
    release = event.get("release") or {}
    episode_file = event.get("episodeFile") or {}
    return release.get("releaseTitle") or episode_file.get("sceneName") or ""


def _event_download_id(event: dict[str, Any]) -> str:
    release = event.get("release") or {}
    return str(event.get("downloadId") or release.get("downloadId") or "")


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
        if not isinstance(row, dict):
            continue
        episode_id = row.get("episodeId")
        if episode_id:
            episode_ids.add(int(episode_id))
    return len(episode_ids) > 1


def _active_replacement(job: Optional[dict[str, Any]], download_id: str) -> bool:
    if not job or not download_id:
        return False
    if job.get("step") in {"collecting", "evaluating", "fallback"}:
        return False
    return download_id == (job.get("replacement_download_id") or "")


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
    job = _load_pack_job(series_id, season_number)

    if _active_replacement(job, download_id):
        await _record_replacement_import(job, event, sonarr)
        return True

    collecting = bool(job and job.get("step") == "collecting" and job.get("download_id") == download_id)
    full_season = release_parsed_as_full_season(release_title, event.get("release") or {})
    shared = False
    if download_id and not collecting and not full_season:
        shared = await _download_covers_multiple_episodes(sonarr, download_id)
        if not shared and job and job.get("download_id") == download_id:
            shared = True
    if not (collecting or full_season or shared):
        return False

    await _record_pack_episode(event, sonarr, series_id, season_number, series_title, download_id, release_title)
    return True


async def _record_pack_episode(
    event: dict[str, Any],
    sonarr: SonarrClient,
    series_id: int,
    season_number: int,
    series_title: str,
    download_id: str,
    release_title: str,
) -> None:
    job = _load_pack_job(series_id, season_number)
    if not job or job.get("step") != "collecting" or job.get("download_id") != download_id:
        job = {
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
            "evaluated": False,
        }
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
        if not monitored:
            await log_decision({
                "action": "skip",
                "reason": "unmonitored",
                "media_type": "episode",
                "episode_id": episode_id,
                "title": f"{series_title} S{season_number:02d}E{int(ep.get('episodeNumber') or 0):02d}",
                "pack": True,
            })
            continue
        episodes[str(episode_id)] = {
            "episode_id": episode_id,
            "season_number": ep.get("seasonNumber", season_number),
            "episode_number": ep.get("episodeNumber", 0),
            "episode_file_id": file_id,
            "path": episode_file.get("path", ""),
            "media_info": episode_file.get("mediaInfo") or {},
            "has_file": has_file,
        }
    job["last_import_at"] = _now().isoformat()
    job["release_title"] = release_title or job.get("release_title") or ""
    job["item_id"] = pack_item_id(series_id, season_number)
    _save_pack_job(job)
    logger.info(
        "Holding season pack %s S%02d download %s until import settles (%s episodes)",
        series_title,
        season_number,
        download_id,
        len(episodes),
    )


async def _record_replacement_import(job: dict[str, Any], event: dict[str, Any], sonarr: SonarrClient) -> None:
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
            "episode_number": ep.get("episodeNumber", 0),
        }
    job["last_replacement_import_at"] = _now().isoformat()
    job["step"] = "importing"
    _save_pack_job(job)


def _quiet_elapsed(job: dict[str, Any], field: str) -> bool:
    stamp = _parse_time(job.get(field))
    if stamp is None:
        return True
    return (_now() - stamp).total_seconds() >= config.pack_quiet_seconds


def _max_wait_elapsed(job: dict[str, Any]) -> bool:
    stamp = _parse_time(job.get("first_seen_at"))
    if stamp is None:
        return True
    return (_now() - stamp).total_seconds() >= config.pack_max_wait_seconds


async def advance_season_packs(force: bool = False) -> Optional[dict[str, Any]]:
    last = None
    for job in list(load_pending_jobs().values()):
        if job.get("media_type") != PACK_MEDIA:
            continue
        last = await _advance_one_pack(job, force=force)
    return last


async def _advance_one_pack(job: dict[str, Any], force: bool = False) -> Optional[dict[str, Any]]:
    step = job.get("step") or ""
    if step == "collecting":
        if not force and not _quiet_elapsed(job, "last_import_at") and not _max_wait_elapsed(job):
            return {"action": "waiting", "reason": "pack_import_settling"}
        return await _evaluate_collected_pack(job)
    if step in {"before_grab", "grabbed", "downloading", "downloaded", "before_delete", "deleted", "importing"}:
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

        evaluated = [row for row in reports if not row.get("skipped")]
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

        attempts = await state_manager.get_retry_count(PACK_MEDIA, job["item_id"])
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
        # Covered episodes are replaced too, but only after the pack evidence
        # showed they keep every language they already have. Sonarr's pack
        # import stays blocked while any expected episode still has its old file.
        job["replace_episode_ids"] = [
            row["episode_id"] for row in evaluated if row.get("episode_id")
        ]
        job["step"] = "before_grab"
        job["item_id"] = pack_item_id(job["series_id"], job["season_number"])
        _save_pack_job(job)
        await state_manager.increment_retry(
            PACK_MEDIA,
            job["item_id"],
            job.get("release_title") or "",
            job.get("download_id") or "",
        )
        return await _advance_pack_replacement(job, force=True)
    finally:
        await sonarr.close()
        await bazarr.close()


async def _evaluate_pack_episode(processor, sonarr, bazarr, job, episode) -> dict[str, Any]:
    episode_id = episode.get("episode_id")
    desc = (
        f"{job.get('series_title')} S{int(episode.get('season_number') or 0):02d}"
        f"E{int(episode.get('episode_number') or 0):02d}"
    )
    file_id = episode.get("episode_file_id")
    linked = await processor._sonarr_file_episode_ids(sonarr, file_id)
    if linked is None or len(linked) != 1:
        return {
            "episode_id": episode_id,
            "episode_number": episode.get("episode_number"),
            "skipped": True,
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
    providers: list[dict[str, Any]] = []
    bazarr_error = ""
    # Search even when embedded tracks already cover the episode. The pack
    # replacement check needs Bazarr release names to see whether a new pack
    # would drop a language this file already has.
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
        "lacking": lacking,
        "reason": "missing_coverage" if lacking else processor._keep_reason(coverage),
        "languages": processor._language_report(coverage),
        "coverage": coverage,
        "providers": providers,
        "bazarr_error": bazarr_error,
        "title": desc,
    }


def _is_full_season_release(candidate: dict[str, Any]) -> bool:
    if candidate.get("fullSeason") is True:
        return True
    numbers = candidate.get("episodeNumbers") or candidate.get("mappedEpisodeNumbers") or []
    if numbers:
        return False
    title = candidate.get("title") or candidate.get("releaseTitle") or ""
    return release_parsed_as_full_season(title, candidate)


def _pack_evidence_languages(processor, title: str, providers: list) -> set[str]:
    evidence = processor.alternative_subtitle_evidence(title, providers)
    return set(evidence)


async def _find_pack_alternative(sonarr, job, lacking, covered) -> Optional[dict[str, Any]]:
    from . import processor

    try:
        releases = await sonarr.get_season_releases(job["series_id"], job["season_number"])
        blocklist = await sonarr.get_blocklist()
        rejected = await state_manager.get_rejected_titles(PACK_MEDIA, job["item_id"])
    except Exception as exc:
        logger.warning(f"Season pack search failed for {job.get('series_title')}: {exc}")
        return None

    usable = []
    for candidate in releases or []:
        if not isinstance(candidate, dict) or not _is_full_season_release(candidate):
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
            # The current file's tracks do not prove the replacement pack has them.
            # If the pack cannot evidence a language this episode already has, reject it.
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


def _embedded_covers(row: dict[str, Any], current: set[str]) -> bool:
    coverage = row.get("coverage") or {}
    if not current:
        return False
    for lang in current:
        source = coverage.get(lang) or {}
        if not isinstance(source, dict) or source.get("source") != "embedded":
            return False
    return True


async def _run_single_episode_fallback(job: dict[str, Any]) -> dict[str, Any]:
    from .processor import process_sonarr_event

    reports = job.get("episode_reports") or []
    lacking_ids = {
        row.get("episode_id")
        for row in reports
        if row.get("lacking") and not row.get("skipped")
    }
    episodes = job.get("episodes") or {}
    for episode_id in sorted(lacking_ids):
        episode = episodes.get(str(episode_id)) or {}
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
                "episodeNumber": episode.get("episode_number") or 0,
            }],
            "episodeFile": {
                "id": episode.get("episode_file_id"),
                "path": episode.get("path") or "",
                "mediaInfo": episode.get("media_info") or {},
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
    _clear_pack_job(job)
    return {"action": "fallback", "reason": job.get("fallback_reason")}


def _queue_rows_for_download(queue: list, download_id: str, title: str) -> list[dict[str, Any]]:
    rows = []
    for item in queue or []:
        if not isinstance(item, dict):
            continue
        if download_id and item.get("downloadId") == download_id:
            rows.append(item)
            continue
        if title and (item.get("title") == title or item.get("downloadId") == title):
            rows.append(item)
    return rows


def _download_state(rows: list[dict[str, Any]], history: list[dict[str, Any]], download_id: str) -> str:
    for row in history or []:
        if not isinstance(row, dict):
            continue
        event = str(row.get("eventType") or "").lower()
        if download_id and row.get("downloadId") not in {download_id, None, ""}:
            continue
        if event in {"downloadfailed", "download_failed"}:
            return "failed"
    for item in rows:
        status = str(item.get("status") or "").replace(" ", "").lower()
        tracked = str(item.get("trackedDownloadState") or "").replace(" ", "").lower()
        if status in _FAILED_QUEUE or tracked in _FAILED_QUEUE:
            return "failed"
        size_left = item.get("sizeleft", item.get("sizeLeft"))
        downloaded = status in _DOWNLOADED_QUEUE or tracked in _DOWNLOADED_QUEUE
        if downloaded and (size_left in (None, 0, 0.0) or status == "completed" or tracked in _DOWNLOADED_QUEUE):
            return "downloaded"
        if status or tracked:
            return "downloading"
    if download_id and any(
        isinstance(row, dict)
        and row.get("downloadId") == download_id
        and str(row.get("eventType") or "").lower() in {"downloadfolderimported", "download_folder_imported"}
        for row in history or []
    ):
        return "imported"
    return "missing"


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
            try:
                await sonarr.grab_release(alternative["guid"], int(alternative["indexerId"]))
            except Exception as exc:
                logger.warning(f"Season pack grab failed: {exc}")
                job["step"] = "fallback"
                job["fallback_reason"] = "pack_grab_failed"
                _save_pack_job(job)
                return await _run_single_episode_fallback(job)
            job["step"] = "grabbed"
            job["grabbed_at"] = _now().isoformat()
            _save_pack_job(job)
            step = "grabbed"

        queue = await sonarr.get_queue()
        download_id = job.get("replacement_download_id") or ""
        rows = _queue_rows_for_download(queue, download_id, title)
        if rows and not download_id:
            download_id = rows[0].get("downloadId") or ""
            job["replacement_download_id"] = download_id
            _save_pack_job(job)
        history = []
        if download_id:
            try:
                history = await sonarr.get_history_by_download_id(download_id)
            except Exception as exc:
                logger.warning(f"Could not read replacement history: {exc}")
        if not download_id:
            history = []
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
            if state != "downloaded" and state != "imported":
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

        if step in {"downloaded", "before_delete"}:
            contained = await _episodes_in_download(sonarr, download_id)
            job["download_episode_ids"] = sorted(contained)
            replace_ids = [
                episode_id
                for episode_id in (job.get("replace_episode_ids") or [])
                if episode_id in contained
            ]
            job["replace_episode_ids"] = replace_ids
            job["step"] = "before_delete"
            _save_pack_job(job)
            deleted = []
            episodes = job.get("episodes") or {}
            for episode_id in replace_ids:
                episode = episodes.get(str(episode_id)) or {}
                file_id = episode.get("episode_file_id")
                if not file_id:
                    continue
                from . import processor
                linked = await processor._sonarr_file_episode_ids(sonarr, file_id)
                if linked is None or len(linked) != 1:
                    continue
                await sonarr.delete_episode_file(int(file_id))
                deleted.append(episode_id)
            if deleted:
                await sonarr.set_episodes_monitored(deleted, True)
            job["deleted_episode_ids"] = deleted
            job["step"] = "deleted"
            _save_pack_job(job)
            await _request_automatic_import(sonarr)
            job["step"] = "importing"
            job["import_requested_at"] = _now().isoformat()
            _save_pack_job(job)
            return {"action": "waiting", "reason": "pack_import_requested"}

        if step in {"deleted", "importing"}:
            if deleted_ids := job.get("deleted_episode_ids"):
                await sonarr.set_episodes_monitored(list(deleted_ids), True)
            imported = await _replacement_files_present(sonarr, job)
            expected = set(job.get("replace_episode_ids") or [])
            if expected and expected.issubset(imported):
                if not force and job.get("replacement_imports") and not _quiet_elapsed(job, "last_replacement_import_at"):
                    return {"action": "waiting", "reason": "replacement_pack_settling"}
                return await _finish_replacement_pack(job)
            if not job.get("manual_import_requested"):
                await _request_automatic_import(sonarr)
                await _request_manual_import(sonarr, job, set(job.get("download_episode_ids") or []))
                job["manual_import_requested"] = True
                _save_pack_job(job)
            return {"action": "waiting", "reason": "pack_importing"}

        return {"action": "waiting", "reason": step}
    finally:
        await sonarr.close()


async def _episodes_in_download(sonarr: SonarrClient, download_id: str) -> set[int]:
    if not download_id:
        return set()
    try:
        items = await sonarr.get_manual_import(download_id)
    except Exception as exc:
        logger.warning(f"Could not list downloaded pack files: {exc}")
        return set()
    found: set[int] = set()
    for item in items or []:
        if not isinstance(item, dict):
            continue
        for episode in item.get("episodes") or []:
            if isinstance(episode, dict) and episode.get("id"):
                found.add(int(episode["id"]))
            elif isinstance(episode, int):
                found.add(episode)
    return found


async def _request_automatic_import(sonarr: SonarrClient) -> None:
    try:
        await sonarr.run_command("RefreshMonitoredDownloads")
        await sonarr.run_command("ProcessMonitoredDownloads")
    except Exception as exc:
        logger.warning(f"Could not ask Sonarr to retry pack import: {exc}")


async def _request_manual_import(sonarr: SonarrClient, job: dict[str, Any], contained: set[int]) -> None:
    download_id = job.get("replacement_download_id") or ""
    if not download_id:
        return
    try:
        items = await sonarr.get_manual_import(download_id)
    except Exception as exc:
        logger.warning(f"Could not read pack files for manual import: {exc}")
        return
    files = []
    replace_ids = set(job.get("replace_episode_ids") or [])
    for item in items or []:
        if not isinstance(item, dict):
            continue
        episode_ids = []
        for episode in item.get("episodes") or []:
            if isinstance(episode, dict) and episode.get("id"):
                episode_ids.append(int(episode["id"]))
        if not episode_ids or not set(episode_ids).intersection(replace_ids or contained):
            continue
        if not item.get("path") or not item.get("quality") or not item.get("languages"):
            continue
        series = item.get("series") or {}
        files.append({
            "path": item.get("path"),
            "folderName": item.get("folderName"),
            "seriesId": series.get("id") or job.get("series_id"),
            "episodeIds": episode_ids,
            "releaseGroup": item.get("releaseGroup"),
            "quality": item.get("quality"),
            "languages": item.get("languages"),
            "indexerFlags": item.get("indexerFlags") or 0,
            "releaseType": item.get("releaseType"),
            "downloadId": download_id,
        })
    if not files:
        return
    try:
        await sonarr.run_command("ManualImport", importMode="auto", files=files)
    except Exception as exc:
        logger.warning(f"Manual import of season pack failed: {exc}")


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
    for episode_id in (job.get("replacement_imports") or {}):
        present.add(int(episode_id))
    return present


async def _finish_replacement_pack(job: dict[str, Any]) -> dict[str, Any]:
    """Evaluate the imported replacement once, then clear the job.

    Sonarr v4.0.20.3014 has no blocklist write that avoids DownloadFailedEvent.
    POST /history/failed/{id} calls MarkAsFailed without skipRedownload, and
    RedownloadFailedDownloadService then starts an unrestricted season search
    when AutoRedownloadFailed is on. The old pack stays excluded in getter state.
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
    # Evaluate the replacement pack once using the files now on disk.
    replacement_job = dict(job)
    replacement_job["download_id"] = job.get("replacement_download_id") or ""
    replacement_job["release_title"] = (job.get("alternative") or {}).get("title") or ""
    replacement_job["episodes"] = {}
    replacement_job["step"] = "collecting"
    replacement_job["evaluated_replacement"] = True
    imports = job.get("replacement_imports") or {}
    sonarr = SonarrClient()
    try:
        for episode_id in job.get("replace_episode_ids") or []:
            imported = imports.get(str(episode_id)) or {}
            episode = await sonarr.get_episode(int(episode_id))
            replacement_job["episodes"][str(episode_id)] = {
                "episode_id": episode_id,
                "season_number": job.get("season_number"),
                "episode_number": imported.get("episode_number") or 0,
                "episode_file_id": episode.get("episodeFileId") or imported.get("episode_file_id"),
                "path": imported.get("path") or "",
                "media_info": imported.get("media_info") or {},
                "has_file": episode.get("hasFile"),
            }
    finally:
        await sonarr.close()

    # Clear first so the one evaluation cannot see the old replacement job.
    _clear_pack_job(job)
    if replacement_job["episodes"]:
        replacement_job["first_seen_at"] = _now().isoformat()
        replacement_job["last_import_at"] = _now().isoformat()
        # Evaluate in place without starting another pack swap loop beyond MAX_RETRIES.
        result = await _evaluate_replacement_once(replacement_job)
        return result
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
                    "lacking": row.get("lacking"),
                    "languages": row.get("languages"),
                    "reason": row.get("reason"),
                }
                for row in reports
            ],
        })
        attempts = await state_manager.get_retry_count(PACK_MEDIA, pack_item_id(job["series_id"], job["season_number"]))
        if evaluated and lacking * 2 > evaluated and attempts < config.max_retries:
            # Leave a collecting job so a later pass can consider another pack,
            # still bounded by the per-season retry count.
            job["step"] = "collecting"
            job["episode_reports"] = reports
            job["item_id"] = pack_item_id(job["series_id"], job["season_number"])
            _save_pack_job(job)
            return {"action": "reevaluate", "reason": "replacement_still_lacking"}
        return {"action": "cleared", "reason": "replacement_evaluated"}
    finally:
        await sonarr.close()
        await bazarr.close()
