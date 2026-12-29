"""Webhook event processor with decision logic."""

import asyncio
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from .config import config
from .journal import (
    append_webhook,
    clear_pending_job,
    load_pending_job,
    load_webhook_queue,
    remove_webhook,
    save_pending_job,
)
from .state import state_manager, log_decision, add_to_whisper_queue
from .clients import RadarrClient, SonarrClient, BazarrClient
from .clients.bazarr import bazarr_internal_id
from .ffprobe import (
    has_portuguese_audio,
    has_acceptable_embedded_subtitles,
    check_webhook_mediainfo_audio,
    check_webhook_mediainfo_subtitles,
    classify_subtitle_language,
    embedded_coverage_from_tracks,
)
from .paths import resolve_media_path

logger = logging.getLogger(__name__)


class EventQueue:
    def __init__(self):
        self._queue: Optional[asyncio.Queue] = None
        self._processing = False
        self._accepting = True
        self._stop_event: Optional[asyncio.Event] = None
        self._restored = False
        self._lock: Optional[asyncio.Lock] = None
        self.current_event: Optional[dict[str, Any]] = None

    def _ensure_queue(self) -> asyncio.Queue:
        if self._queue is None:
            self._queue = asyncio.Queue()
        return self._queue

    def _ensure_lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    @property
    def accepting(self) -> bool:
        return self._accepting

    def stop_accepting(self) -> None:
        self._accepting = False

    async def restore(self) -> None:
        """Load webhooks that were queued but not finished before the last stop."""
        async with self._ensure_lock():
            if self._restored:
                return
            queue = self._ensure_queue()
            for event in load_webhook_queue():
                await queue.put(event)
            self._restored = True
    
    async def enqueue(self, event: dict[str, Any]) -> None:
        if not self._accepting:
            raise RuntimeError("webhook queue is not accepting events")
        async with self._ensure_lock():
            stored = append_webhook(event)
            await self._ensure_queue().put(stored)
    
    @property
    def depth(self) -> int:
        if self._queue is None:
            return 0
        return self._queue.qsize()

    async def _cancel_waiters(self, tasks: set[asyncio.Task]) -> None:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
    
    async def process_loop(self) -> None:
        self._queue = asyncio.Queue()
        self._restored = False
        self._processing = True
        self._accepting = True
        self._stop_event = asyncio.Event()
        await self.restore()
        try:
            while self._processing:
                get_task = asyncio.create_task(self._queue.get())
                stop_task = asyncio.create_task(self._stop_event.wait())
                timeout_task = asyncio.create_task(asyncio.sleep(1))
                done, pending = await asyncio.wait(
                    {get_task, stop_task, timeout_task},
                    return_when=asyncio.FIRST_COMPLETED
                )
                await self._cancel_waiters(pending)
                if timeout_task in done and get_task not in done and stop_task not in done:
                    try:
                        await retry_pending_replacement()
                    except Exception as exc:
                        logger.exception(f"Pending replacement retry failed: {exc}")
                    continue
                if stop_task in done or not self._processing:
                    if get_task in done and not get_task.cancelled():
                        # Leave the event on disk; it was not processed.
                        try:
                            get_task.result()
                        except Exception:
                            pass
                    break
                event = get_task.result()
                self.current_event = event
                try:
                    await process_event(event)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.exception(f"Error processing event: {e}")
                else:
                    queue_id = event.get("_queue_id")
                    if queue_id:
                        remove_webhook(queue_id)
                finally:
                    self.current_event = None
                    self._queue.task_done()
        finally:
            self._processing = False
            self._queue = None
            self._stop_event = None
            self._restored = False
    
    async def stop(self) -> None:
        self._accepting = False
        self._processing = False
        if self._stop_event is not None:
            self._stop_event.set()


event_queue = EventQueue()


async def process_event(event: dict[str, Any]) -> None:
    """Process a single webhook event."""
    event_type = event.get("eventType", "")
    source = event.get("source", "unknown")
    
    logger.info(f"Processing {source} event: {event_type}")
    
    if source == "radarr":
        await process_radarr_event(event)
    elif source == "sonarr":
        await process_sonarr_event(event)
    else:
        logger.warning(f"Unknown event source: {source}")


def _split_tags(raw_tags: Any) -> tuple[list[int], list[str]]:
    ids: list[int] = []
    labels: list[str] = []
    for tag in raw_tags or []:
        if isinstance(tag, int):
            ids.append(tag)
        elif isinstance(tag, str) and tag.isdigit():
            ids.append(int(tag))
        elif isinstance(tag, str):
            labels.append(tag.lower())
        elif isinstance(tag, dict):
            if tag.get("id") is not None:
                ids.append(int(tag["id"]))
            if tag.get("label"):
                labels.append(str(tag["label"]).lower())
    return ids, labels


async def _resolve_tag_labels(client, api_tags: Any, webhook_tags: Any) -> list[str]:
    api_ids, api_labels = _split_tags(api_tags)
    webhook_ids, webhook_labels = _split_tags(webhook_tags)
    labels = list({*api_labels, *webhook_labels})
    ids = list({*api_ids, *webhook_ids})
    if ids:
        labels.extend(await client.get_tag_labels(ids))
    return [label for label in labels if label]


def _has_excluded_tag(tag_labels: list[str]) -> bool:
    excluded = {tag.strip() for tag in config.excluded_tags if tag.strip()}
    return any(tag in excluded for tag in tag_labels)


async def _inspect_media(file_path: str, media_info: dict) -> tuple[bool, bool, list]:
    """Return (portuguese_audio, embedded_subs, subtitle_details)."""
    resolved = resolve_media_path(file_path) if file_path else ""
    file_available = bool(resolved and os.path.exists(resolved))

    if file_available:
        portuguese = await has_portuguese_audio(resolved)
        has_subs, details = await has_acceptable_embedded_subtitles(resolved)
        return portuguese, has_subs, details

    portuguese = check_webhook_mediainfo_audio(media_info) if media_info else False
    has_subs = False
    details: list = []
    if media_info:
        has_subs, langs = check_webhook_mediainfo_subtitles(media_info)
        details = [
            {"language": lang, "classified": classify_subtitle_language(lang)}
            for lang in langs
        ]
    return portuguese, has_subs, details


def _required_languages() -> list[str]:
    return list(config.required_languages)


def _empty_language_report() -> dict[str, Any]:
    return {lang: "missing" for lang in _required_languages()}


def _embedded_language_coverage(details: list) -> dict[str, dict]:
    if details and any(item.get("index") is not None or item.get("codec") for item in details):
        return embedded_coverage_from_tracks(details)
    coverage: dict[str, dict] = {}
    for item in details or []:
        classified = item.get("classified") or classify_subtitle_language(item.get("language", ""))
        if classified and classified not in coverage:
            coverage[classified] = {
                "source": "embedded",
                "index": item.get("index"),
                "codec": item.get("codec", ""),
                "language": item.get("language", ""),
            }
    return coverage


def _language_report(coverage: dict[str, Any]) -> dict[str, Any]:
    report = _empty_language_report()
    for lang in report:
        if coverage.get(lang):
            report[lang] = coverage[lang]
    return report


def _missing_languages(coverage: dict[str, Any]) -> list[str]:
    return [lang for lang in _required_languages() if not coverage.get(lang)]


def _languages_satisfied(coverage: dict[str, Any]) -> bool:
    required = _required_languages()
    if config.require_all_languages:
        return all(coverage.get(lang) for lang in required)
    return any(coverage.get(lang) for lang in required)


def _english_covered(coverage: dict[str, Any]) -> bool:
    if "en" not in _required_languages():
        return True
    return bool(coverage.get("en"))


def _pt_br_missing(coverage: dict[str, Any]) -> bool:
    return "pt-BR" in _required_languages() and not coverage.get("pt-BR")


async def _poll_bazarr_movie(bazarr: BazarrClient, radarr_id: int) -> Optional[dict]:
    wait = config.bazarr_sync_wait_seconds
    if wait:
        logger.info(f"Waiting {wait}s for Bazarr sync...")
        await asyncio.sleep(wait)
    for attempt in range(5):
        await bazarr.sync_movies()
        movie = await bazarr.get_movie_by_radarr_id(radarr_id)
        if movie:
            return movie
        if attempt < 4:
            await asyncio.sleep(2 if wait else 0)
    return None


async def _poll_bazarr_episode(
    bazarr: BazarrClient,
    sonarr_episode_id: int,
    sonarr_series_id: int = None
) -> Optional[dict]:
    wait = config.bazarr_sync_wait_seconds
    if wait:
        logger.info(f"Waiting {wait}s for Bazarr sync...")
        await asyncio.sleep(wait)
    for attempt in range(5):
        await bazarr.sync_series()
        episode = await bazarr.get_episode_by_sonarr_id(sonarr_episode_id, sonarr_series_id)
        if episode:
            return episode
        if attempt < 4:
            await asyncio.sleep(2 if wait else 0)
    return None


async def _provider_search_rows(
    bazarr: BazarrClient, kind: str, internal_id: int
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    search = (
        getattr(bazarr, "search_movie_providers", None)
        if kind == "movie"
        else getattr(bazarr, "search_episode_providers", None)
    )
    if search is not None:
        result = await search(internal_id)
        if isinstance(result, tuple) and len(result) == 2 and isinstance(result[0], list):
            outcomes = result[1] if isinstance(result[1], list) else []
            return result[0], outcomes
    getter = bazarr.get_movie_providers if kind == "movie" else bazarr.get_episode_providers
    rows = await getter(internal_id)
    return (rows if isinstance(rows, list) else []), []


def _provider_search_failed(rows: list, outcomes: list[dict[str, Any]]) -> bool:
    if rows or not outcomes:
        return False
    statuses = {str(item.get("status", "")).lower() for item in outcomes}
    return not statuses.intersection({"found", "empty", "excluded"})


async def _search_bazarr_movie(
    bazarr: BazarrClient, movie_id: int
) -> tuple[list[dict[str, Any]], str]:
    try:
        bazarr_movie = await _poll_bazarr_movie(bazarr, movie_id)
        if not bazarr_movie:
            return [], "Bazarr movie was not found"
        internal_id = bazarr_internal_id(bazarr_movie, "radarrId")
        rows, outcomes = await _provider_search_rows(bazarr, "movie", internal_id)
    except Exception as exc:
        logger.warning(f"Bazarr movie search failed for {movie_id}: {exc}")
        return [], str(exc)
    if _provider_search_failed(rows, outcomes):
        return [], "Bazarr provider search failed"
    return rows, ""


async def _search_bazarr_episode(
    bazarr: BazarrClient,
    episodes: list[dict[str, Any]],
    series_id: int,
    coverage: dict[str, Any],
) -> tuple[list[dict[str, Any]], str]:
    collected: list[dict[str, Any]] = []
    searched = False
    last_error = ""
    for ep in episodes:
        try:
            bazarr_episode = await _poll_bazarr_episode(bazarr, ep.get("id"), series_id)
            if not bazarr_episode:
                last_error = "Bazarr episode was not found"
                continue
            internal_id = bazarr_internal_id(bazarr_episode, "sonarrEpisodeId")
            rows, outcomes = await _provider_search_rows(bazarr, "episode", internal_id)
        except Exception as exc:
            logger.warning(f"Bazarr episode search failed for {ep.get('id')}: {exc}")
            return collected, str(exc)
        if _provider_search_failed(rows, outcomes):
            return collected, "Bazarr provider search failed"
        searched = True
        collected.extend(rows)
        still_missing = _missing_languages(coverage) if config.require_all_languages else (
            [] if _languages_satisfied(coverage) else _required_languages()
        )
        if not still_missing:
            break
        _apply_bazarr_coverage(coverage, rows, config.min_score_episode, still_missing)
        if _languages_satisfied(coverage):
            break
    if not searched:
        return [], last_error or "Bazarr episode was not found"
    return collected, ""


async def process_radarr_event(event: dict[str, Any]) -> None:
    """Process a Radarr webhook event."""
    radarr = RadarrClient()
    bazarr = BazarrClient()
    
    try:
        movie = event.get("movie", {})
        movie_id = movie.get("id")
        movie_title = movie.get("title", "Unknown")
        movie_file = event.get("movieFile", {}) or {}
        movie_file_id = movie_file.get("id")
        file_path = movie_file.get("path", "")
        release = event.get("release") or {}
        release_title = release.get("releaseTitle") or movie_file.get("sceneName", "")
        download_id = event.get("downloadId") or release.get("downloadId") or ""
        
        if not movie_id:
            logger.warning("Missing movie ID in event")
            return
        
        resolved_path = resolve_media_path(file_path) if file_path else ""
        movie_data = await radarr.get_movie(movie_id)
        if movie_data.get("hasFile") is False:
            await _recover_missing_radarr_file(radarr, movie_id, movie_title)
            return
        tag_labels = await _resolve_tag_labels(
            radarr, movie_data.get("tags", []), movie.get("tags", [])
        )
        
        if _has_excluded_tag(tag_labels):
            await log_decision({
                "action": "skip",
                "reason": "excluded_tag",
                "media_type": "movie",
                "movie_id": movie_id,
                "title": movie_title,
                "tags": tag_labels
            })
            logger.info(f"Skipping movie '{movie_title}' - has excluded tag")
            return
        
        if not movie_data.get("monitored", True):
            await log_decision({
                "action": "skip",
                "reason": "unmonitored",
                "media_type": "movie",
                "movie_id": movie_id,
                "title": movie_title
            })
            logger.info(f"Skipping movie '{movie_title}' - unmonitored")
            return
        
        media_info = movie_file.get("mediaInfo", {}) or {}
        has_pt_audio, _, embedded_subs = await _inspect_media(file_path, media_info)
        
        if has_pt_audio:
            await log_decision({
                "action": "keep",
                "reason": "portuguese_audio",
                "media_type": "movie",
                "movie_id": movie_id,
                "title": movie_title
            })
            logger.info(f"Keeping movie '{movie_title}' - has Portuguese audio")
            return

        coverage = _embedded_language_coverage(embedded_subs)
        missing = _missing_languages(coverage) if config.require_all_languages else (
            [] if _languages_satisfied(coverage) else _required_languages()
        )

        providers: list[dict[str, Any]] = []
        bazarr_error = ""
        if missing:
            providers, bazarr_error = await _search_bazarr_movie(bazarr, movie_id)
            if not bazarr_error:
                _apply_bazarr_coverage(coverage, providers, config.min_score_movie, missing)

        if _languages_satisfied(coverage):
            await log_decision({
                "action": "keep",
                "reason": _keep_reason(coverage),
                "media_type": "movie",
                "movie_id": movie_id,
                "title": movie_title,
                "languages": _language_report(coverage),
                "subtitles": embedded_subs
            })
            logger.info(f"Keeping movie '{movie_title}' - required languages covered")
            return

        await _reject_or_fallback(
            media_type="movie",
            item_id=movie_id,
            title=movie_title,
            release_title=release_title,
            download_id=download_id,
            resolved_path=resolved_path,
            coverage=coverage,
            find_alternative_fn=lambda: _find_radarr_alternative(
                radarr, movie_id, release_title, download_id, release, coverage, providers, bazarr_error
            ),
            reject_fn=lambda alternative: _reject_radarr_release(
                radarr, movie_id, movie_file_id, download_id, release_title, alternative,
                coverage, providers,
            ),
            extra={"movie_id": movie_id},
        )
        
    finally:
        await radarr.close()
        await bazarr.close()


async def process_sonarr_event(event: dict[str, Any]) -> None:
    """Process a Sonarr webhook event."""
    sonarr = SonarrClient()
    bazarr = BazarrClient()
    
    try:
        series = event.get("series", {})
        series_id = series.get("id")
        series_title = series.get("title", "Unknown")
        
        if not series_id:
            logger.warning("Missing series ID in event")
            return
        
        series_data = await sonarr.get_series(series_id)
        series_type = (
            series.get("seriesType")
            or series.get("type")
            or series_data.get("seriesType")
            or series_data.get("type")
            or ""
        ).lower()
        
        tag_labels = await _resolve_tag_labels(
            sonarr, series_data.get("tags", []), series.get("tags", [])
        )
        
        if series_type == "anime" or _has_excluded_tag(tag_labels):
            await log_decision({
                "action": "skip",
                "reason": "anime_or_excluded_tag",
                "media_type": "series",
                "series_id": series_id,
                "title": series_title,
                "series_type": series_type,
                "tags": tag_labels
            })
            logger.info(f"Skipping series '{series_title}' - anime or has excluded tag")
            return
        
        episodes = event.get("episodes", [])
        if not episodes:
            logger.warning("No episodes in Sonarr event")
            return

        monitored_episodes = []
        for ep in episodes:
            episode_id = ep.get("id")
            if not episode_id:
                continue
            episode_data = await sonarr.get_episode(episode_id)
            season = ep.get("seasonNumber", 0)
            ep_num = ep.get("episodeNumber", 0)
            ep_desc = f"{series_title} S{season:02d}E{ep_num:02d}"
            if episode_data.get("hasFile") is False:
                await _recover_missing_sonarr_file(sonarr, episode_id, ep_desc)
                continue
            if not episode_data.get("monitored", True):
                await log_decision({
                    "action": "skip",
                    "reason": "unmonitored",
                    "media_type": "episode",
                    "episode_id": episode_id,
                    "title": ep_desc
                })
                logger.info(f"Skipping episode '{ep_desc}' - unmonitored")
                continue
            monitored_episodes.append(ep)

        if not monitored_episodes:
            return

        episode_file = event.get("episodeFile", {}) or {}
        episode_file_id = episode_file.get("id")
        file_path = episode_file.get("path", "")
        release = event.get("release") or {}
        release_title = release.get("releaseTitle") or episode_file.get("sceneName", "")
        download_id = event.get("downloadId") or release.get("downloadId") or ""
        resolved_path = resolve_media_path(file_path) if file_path else ""
        media_info = episode_file.get("mediaInfo", {}) or {}

        first = monitored_episodes[0]
        first_desc = (
            f"{series_title} S{first.get('seasonNumber', 0):02d}E{first.get('episodeNumber', 0):02d}"
        )
        retry_id = first.get("id")
        episode_ids = [ep.get("id") for ep in monitored_episodes if ep.get("id")]

        has_pt_audio, _, embedded_subs = await _inspect_media(file_path, media_info)

        if has_pt_audio:
            await log_decision({
                "action": "keep",
                "reason": "portuguese_audio",
                "media_type": "episode",
                "episode_id": first.get("id"),
                "episode_file_id": episode_file_id,
                "title": first_desc
            })
            logger.info(f"Keeping '{first_desc}' - has Portuguese audio")
            return

        coverage = _embedded_language_coverage(embedded_subs)
        missing = _missing_languages(coverage) if config.require_all_languages else (
            [] if _languages_satisfied(coverage) else _required_languages()
        )

        providers: list[dict[str, Any]] = []
        bazarr_error = ""
        if missing:
            providers, bazarr_error = await _search_bazarr_episode(
                bazarr, monitored_episodes, series_id, coverage
            )

        if _languages_satisfied(coverage):
            await log_decision({
                "action": "keep",
                "reason": _keep_reason(coverage),
                "media_type": "episode",
                "episode_id": first.get("id"),
                "episode_file_id": episode_file_id,
                "title": first_desc,
                "languages": _language_report(coverage),
                "subtitles": embedded_subs
            })
            logger.info(f"Keeping '{first_desc}' - required languages covered")
            return

        await _reject_or_fallback(
            media_type="episode",
            item_id=retry_id,
            title=first_desc,
            release_title=release_title,
            download_id=download_id,
            resolved_path=resolved_path,
            coverage=coverage,
            find_alternative_fn=lambda: _find_sonarr_alternative(
                sonarr, first.get("id"), release_title, download_id, release, coverage, providers, bazarr_error
            ),
            reject_fn=lambda alternative: _reject_sonarr_release(
                sonarr,
                first.get("id"),
                episode_file_id,
                download_id,
                release_title,
                episode_ids,
                alternative,
                coverage,
                providers,
            ),
            extra={"episode_id": first.get("id"), "episode_file_id": episode_file_id},
        )
        
    finally:
        await sonarr.close()
        await bazarr.close()


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes"}
    return bool(value)


def _language_tokens(match: dict) -> set[str]:
    tokens: set[str] = set()
    language = match.get("language", "")
    if isinstance(language, dict):
        for key in ("code2", "code3", "name", "language"):
            if language.get(key):
                tokens.add(str(language[key]).lower())
    elif language:
        tokens.add(str(language).lower())
    for key in ("code2", "code3", "lang"):
        if match.get(key):
            tokens.add(str(match[key]).lower())
    return tokens


def _iter_provider_candidates(providers: list) -> list[tuple[str, dict]]:
    candidates: list[tuple[str, dict]] = []
    if isinstance(providers, dict):
        providers = providers.get("data", [])
    if not isinstance(providers, list):
        return candidates

    for item in providers:
        if not isinstance(item, dict):
            continue
        provider_name = str(item.get("provider", "")).lower()
        nested = item.get("matches", item.get("subtitles"))
        if isinstance(nested, list) and nested and isinstance(nested[0], dict):
            for match in nested:
                candidates.append((provider_name or str(match.get("provider", "")).lower(), match))
        else:
            candidates.append((provider_name, item))
    return candidates


def _parse_score(match: dict) -> int:
    score = match.get("score", match.get("score_without_hash", 0))
    if isinstance(score, str):
        try:
            score = int(score.replace("%", ""))
        except ValueError:
            score = 0
    try:
        return int(score)
    except (TypeError, ValueError):
        return 0


def _provider_release(match: dict) -> str:
    release = match.get("release") or match.get("title") or ""
    if not release and isinstance(match.get("release_info"), list):
        release = " ".join(str(part) for part in match["release_info"])
    return str(release)


def _classified_provider_language(match: dict) -> str:
    for token in _language_tokens(match):
        classified = classify_subtitle_language(token)
        if classified:
            return classified
        lowered = token.lower()
        if "english" in lowered:
            return "en"
        if "portuguese" in lowered or "brazil" in lowered:
            return "pt-BR"
    return ""


def _is_forced_match(match: dict) -> bool:
    title = str(match.get("release", match.get("release_info", match.get("title", "")))).lower()
    return _as_bool(match.get("forced", False)) or "forced" in title


def find_best_provider_match(
    providers: list[dict],
    min_score: int,
    is_movie: bool = True,
    language: Optional[str] = None,
) -> Optional[dict]:
    """Find the best matching subtitle from providers, excluding whisperai and forced."""
    best_match = None
    best_score = 0
    acceptable = {"english", "portuguese", "en", "eng", "pt", "por", "pb", "pob", "pt-br", "pt-pt"}

    for provider_name, match in _iter_provider_candidates(providers):
        if "whisper" in provider_name:
            continue
        if _is_forced_match(match):
            continue

        tokens = _language_tokens(match)
        classified = _classified_provider_language(match)
        if language:
            if classified != language:
                continue
        elif not tokens.intersection(acceptable) and not classified:
            continue

        score = _parse_score(match)
        if score >= min_score and score > best_score:
            best_score = score
            best_match = {
                "provider": provider_name,
                "language": next(iter(tokens), classified),
                "score": score,
                "release": _provider_release(match),
            }

    return best_match


def _apply_bazarr_coverage(
    coverage: dict[str, Any],
    providers: list,
    min_score: int,
    missing: list[str],
) -> None:
    for lang in missing:
        if coverage.get(lang):
            continue
        match = find_best_provider_match(providers, min_score, language=lang)
        if match:
            coverage[lang] = {
                "source": "bazarr",
                "provider": match.get("provider", ""),
                "score": match.get("score", 0),
                "language": match.get("language", lang),
            }


def _keep_reason(coverage: dict[str, Any]) -> str:
    covered = [coverage.get(lang) for lang in _required_languages() if coverage.get(lang)]
    sources = {item.get("source") for item in covered if isinstance(item, dict)}
    if not config.require_all_languages:
        if "embedded" in sources and "bazarr" not in sources:
            return "embedded_subtitles"
        if "bazarr" in sources and "embedded" not in sources:
            return "bazarr_provider_available"
        return "languages_covered" if sources else "embedded_subtitles"
    if sources == {"embedded"}:
        return "embedded_subtitles"
    if sources == {"bazarr"}:
        return "bazarr_provider_available"
    return "languages_covered"


def _normalize_release_key(value: Any) -> str:
    return " ".join(str(value or "").strip().lower().split())


# Radarr v7.1 UpgradeDiskSpecification and Sonarr v4 UpgradeDiskSpecification
# reject a candidate only because a file is already on disk. After that file is
# deleted, POST /api/v3/release still grabs the cached search result.
_EXISTING_FILE_REJECTION_PREFIXES = (
    "existing file meets cutoff:",
    "existing file on disk meets quality cutoff:",
    "existing file on disk is of equal or higher preference:",
    "existing file on disk is of equal or higher revision:",
    "existing file on disk meets custom format cutoff:",
    "existing file on disk has a equal or higher custom format score:",
    "existing file on disk has custom format score within custom format score increment:",
    "existing file on disk and quality profile",
)


def _rejection_text(reason: Any) -> str:
    if isinstance(reason, dict):
        for key in ("reason", "message", "Message", "Reason"):
            if reason.get(key):
                return str(reason[key])
        return str(reason)
    return str(reason or "")


def _is_existing_file_rejection(reason: Any) -> bool:
    text = _rejection_text(reason).strip().lower()
    if not text:
        return False
    if any(text.startswith(prefix) for prefix in _EXISTING_FILE_REJECTION_PREFIXES):
        return True
    return text.startswith("existing file") and (
        "cutoff" in text
        or "equal or higher" in text
        or "equal or better" in text
        or "custom format" in text
        or "not an upgrade" in text
        or "does not allow upgrades" in text
    )


def _release_is_usable(candidate: dict[str, Any]) -> bool:
    if _as_bool(candidate.get("approved", False)):
        return True
    rejections = candidate.get("rejections") or []
    if not rejections:
        return False
    return all(_is_existing_file_rejection(reason) for reason in rejections)


def _release_is_current(
    candidate: dict[str, Any],
    release_title: str,
    download_id: str,
    current_release: Optional[dict[str, Any]] = None,
) -> bool:
    current_release = current_release or {}
    candidate_title = _normalize_release_key(candidate.get("title") or candidate.get("releaseTitle"))
    current_titles = {
        _normalize_release_key(release_title),
        _normalize_release_key(current_release.get("releaseTitle") or current_release.get("title")),
    }
    current_titles.discard("")
    if candidate_title and candidate_title in current_titles:
        return True

    candidate_guid = _normalize_release_key(candidate.get("guid"))
    current_guids = {
        _normalize_release_key(current_release.get("guid")),
        _normalize_release_key(download_id),
    }
    current_guids.discard("")
    if candidate_guid and candidate_guid in current_guids:
        return True

    candidate_download = _normalize_release_key(
        candidate.get("downloadId") or candidate.get("download_id")
    )
    if download_id and candidate_download and candidate_download == _normalize_release_key(download_id):
        return True
    return False


def _blocklist_keys(blocklist: list[dict[str, Any]]) -> set[str]:
    keys: set[str] = set()
    for item in blocklist or []:
        for field in ("sourceTitle", "title", "guid", "torrentInfoHash"):
            key = _normalize_release_key(item.get(field))
            if key:
                keys.add(key)
    return keys


def _release_is_blocklisted(candidate: dict[str, Any], blocklist_keys: set[str]) -> bool:
    rejections = candidate.get("rejections") or []
    if any("blocklist" in str(reason).lower() for reason in rejections):
        return True
    for field in ("title", "guid", "releaseTitle"):
        key = _normalize_release_key(candidate.get(field))
        if key and key in blocklist_keys:
            return True
    return False


def _release_rank(candidate: dict[str, Any]) -> tuple:
    return (
        int(candidate.get("customFormatScore") or 0),
        int(candidate.get("qualityWeight") or 0),
        int(candidate.get("seeders") or 0),
    )


def _name_tokens(value: Any) -> list[str]:
    return re.findall(r"[a-z0-9]+", str(value or "").lower())


_MEDIA_EXTENSIONS = (".mkv", ".mp4", ".avi", ".m4v", ".ts", ".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt")


def _strip_media_extension(title: str) -> str:
    text = str(title or "").strip()
    lowered = text.lower()
    for extension in _MEDIA_EXTENSIONS:
        if lowered.endswith(extension):
            return text[: -len(extension)]
    return text


def _release_group(title: str) -> str:
    text = _strip_media_extension(title)
    if "-" not in text:
        return ""
    return re.sub(r"[^a-z0-9]", "", text.rsplit("-", 1)[-1].lower())


def _source_families(title: str) -> set[str]:
    compact = "".join(_name_tokens(title))
    tokens = set(_name_tokens(title))
    found: set[str] = set()
    if "webrip" in compact:
        found.add("webrip")
    if any(marker in compact for marker in ("bluray", "bdrip", "brrip", "bdremux")):
        found.add("bluray")
    if "hdtv" in compact:
        found.add("hdtv")
    if "dvdrip" in compact or "dvd" in tokens:
        found.add("dvd")
    if "webrip" not in found and (
        "webdl" in compact or "web" in tokens or tokens.intersection({"amzn", "nf", "dsnp", "hmax", "atvp"})
    ):
        found.add("webdl")
    return found


def subtitle_release_matches_alternative(subtitle_release: str, alternative_title: str) -> bool:
    """Match a Bazarr subtitle release name to an alternative by group and source.

    Bazarr+ scores and `matches` are computed against the current file, so they
    are not used here. The subtitle release name comes from `release_info`.
    """
    group = _release_group(alternative_title)
    if not group:
        return False
    subtitle_name = _strip_media_extension(subtitle_release)
    subtitle_tokens = set(_name_tokens(subtitle_name))
    # Whole-token match only. A substring check would treat group DH as present in ADHD.
    if group not in subtitle_tokens and group != _release_group(subtitle_name):
        return False
    alternative_sources = _source_families(_strip_media_extension(alternative_title))
    subtitle_sources = _source_families(subtitle_name)
    if not alternative_sources or not subtitle_sources:
        return False
    return bool(alternative_sources.intersection(subtitle_sources))


_EN_LANGUAGE_TOKENS = {"en", "eng", "english"}
_PT_LANGUAGE_TOKENS = {"pt", "por", "pob", "ptbr", "portuguese", "brazilian", "brazil"}
_SUBTITLE_MARKERS = {"sub", "subs", "subtitle", "subtitles", "legendado", "legendados", "leg"}
_AUDIO_MARKERS = {"multi", "dubbed", "dub", "dublado", "dualaudio"}


def _language_marked_as_subtitle(tokens: list[str], language_tokens: set[str]) -> bool:
    for index, token in enumerate(tokens):
        if token not in language_tokens and not any(token.startswith(lang) and token[len(lang):] in _SUBTITLE_MARKERS for lang in language_tokens):
            continue
        if any(token.startswith(lang) and token[len(lang):] in _SUBTITLE_MARKERS for lang in language_tokens):
            return True
        neighbors = tokens[max(0, index - 1):index] + tokens[index + 1:index + 2]
        if any(neighbor in _SUBTITLE_MARKERS for neighbor in neighbors):
            return True
    return False


def _title_has_audio_language_context(tokens: list[str]) -> bool:
    token_set = set(tokens)
    if token_set.intersection(_AUDIO_MARKERS):
        return True
    if "dual" in token_set and "audio" in token_set:
        return True
    return False


def _title_subtitle_languages(title: str) -> set[str]:
    """Return languages named as subtitles in the release title.

    Bare MULTi, multisub, and multi-subs do not name a subtitle language.
    A language word is ignored when the title marks it as audio, unless that
    language is explicitly tied to a subtitle marker such as ENG.SUBS.
    """
    tokens = _name_tokens(_strip_media_extension(title))
    required = set(_required_languages())
    audio_context = _title_has_audio_language_context(tokens)
    covered: set[str] = set()
    if "en" in required and (
        _language_marked_as_subtitle(tokens, _EN_LANGUAGE_TOKENS)
        or (not audio_context and set(tokens).intersection(_EN_LANGUAGE_TOKENS))
    ):
        covered.add("en")
    pt_compact = "ptbr" in "".join(tokens)
    if "pt-BR" in required and (
        _language_marked_as_subtitle(tokens, _PT_LANGUAGE_TOKENS)
        or (not audio_context and (set(tokens).intersection(_PT_LANGUAGE_TOKENS) or pt_compact))
    ):
        covered.add("pt-BR")
    return covered


def alternative_subtitle_evidence(
    alternative_title: str,
    providers: Optional[list] = None,
) -> dict[str, str]:
    evidence = {lang: "title" for lang in _title_subtitle_languages(alternative_title)}
    for provider_name, match in _iter_provider_candidates(providers or []):
        if "whisper" in provider_name or _is_forced_match(match):
            continue
        release_name = _provider_release(match)
        if not subtitle_release_matches_alternative(release_name, alternative_title):
            continue
        language = _classified_provider_language(match)
        # Do not apply MIN_SCORE here. Bazarr scores are computed against the
        # current file, so a subtitle made for the alternative can score low.
        if language in _required_languages() and language not in evidence:
            evidence[language] = "bazarr_release_match"
    return evidence


def _covered_languages(coverage: dict[str, Any]) -> set[str]:
    return {lang for lang in _required_languages() if coverage.get(lang)}


def evaluate_alternative(
    candidate: dict[str, Any],
    coverage: dict[str, Any],
    providers: Optional[list] = None,
) -> dict[str, Any]:
    title = candidate.get("title") or candidate.get("releaseTitle") or ""
    evidence = alternative_subtitle_evidence(title, providers)
    predicted = set(evidence)
    current = _covered_languages(coverage)
    missing = set(_required_languages()) - current
    lost = sorted(current - predicted)
    gained = sorted(predicted.intersection(missing))
    if lost:
        reason = "loses_covered_language:" + ",".join(lost)
        qualifies = False
    elif not gained:
        reason = "no_missing_language_evidence"
        qualifies = False
    else:
        reason = "improves_coverage"
        qualifies = True
    return {
        "title": title,
        "guid": candidate.get("guid"),
        "indexerId": candidate.get("indexerId"),
        "qualifies": qualifies,
        "reason": reason,
        "evidence": evidence,
        "languages": sorted(predicted),
        "customFormatScore": candidate.get("customFormatScore", 0),
    }


def pick_better_alternative(
    releases: list[dict[str, Any]],
    coverage: dict[str, Any],
    providers: Optional[list] = None,
) -> tuple[Optional[dict[str, Any]], list[dict[str, Any]]]:
    passed_over: list[dict[str, Any]] = []
    qualified: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for candidate in releases or []:
        evaluation = evaluate_alternative(candidate, coverage, providers)
        if evaluation["qualifies"]:
            qualified.append((candidate, evaluation))
        else:
            passed_over.append({
                "title": evaluation["title"],
                "reason": evaluation["reason"],
                "evidence": evaluation["evidence"],
            })
    if not qualified:
        return None, passed_over
    qualified.sort(
        key=lambda item: (len(item[1]["languages"]),) + _release_rank(item[0]),
        reverse=True,
    )
    best, evaluation = qualified[0]
    for candidate, other in qualified[1:]:
        passed_over.append({
            "title": other["title"],
            "reason": "ranked_below_selected_alternative",
            "evidence": other["evidence"],
        })
    return {
        "guid": best.get("guid"),
        "indexerId": best.get("indexerId"),
        "title": best.get("title") or best.get("releaseTitle") or "",
        "customFormatScore": best.get("customFormatScore", 0),
        "languages": evaluation["languages"],
        "evidence": evaluation["evidence"],
    }, passed_over


def list_usable_alternatives(
    releases: list[dict[str, Any]],
    release_title: str,
    download_id: str = "",
    current_release: Optional[dict[str, Any]] = None,
    blocklist: Optional[list[dict[str, Any]]] = None,
    rejected_titles: Optional[list[str]] = None,
) -> list[dict[str, Any]]:
    blocklist_keys = _blocklist_keys(blocklist or [])
    if not isinstance(rejected_titles, (list, tuple, set)):
        rejected_titles = []
    excluded_titles = {
        _normalize_release_key(title)
        for title in rejected_titles
        if _normalize_release_key(title)
    }
    excluded_titles.add(_normalize_release_key(release_title))
    excluded_titles.discard("")
    usable: list[dict[str, Any]] = []
    for candidate in releases or []:
        if not isinstance(candidate, dict):
            continue
        if not _release_is_usable(candidate):
            continue
        candidate_title = _normalize_release_key(candidate.get("title") or candidate.get("releaseTitle"))
        if candidate_title and candidate_title in excluded_titles:
            continue
        if _release_is_current(candidate, release_title, download_id, current_release):
            continue
        if _release_is_blocklisted(candidate, blocklist_keys):
            continue
        if not candidate.get("guid") or candidate.get("indexerId") is None:
            continue
        usable.append(candidate)
    return usable


def pick_best_alternative(
    releases: list[dict[str, Any]],
    release_title: str,
    download_id: str = "",
    current_release: Optional[dict[str, Any]] = None,
    blocklist: Optional[list[dict[str, Any]]] = None,
    rejected_titles: Optional[list[str]] = None,
) -> Optional[dict[str, Any]]:
    usable = list_usable_alternatives(
        releases, release_title, download_id, current_release, blocklist, rejected_titles
    )
    if not usable:
        return None
    usable.sort(key=_release_rank, reverse=True)
    best = usable[0]
    return {
        "guid": best.get("guid"),
        "indexerId": best.get("indexerId"),
        "title": best.get("title") or best.get("releaseTitle") or "",
        "customFormatScore": best.get("customFormatScore", 0),
    }


def _alternative_search_result(
    releases: list[dict[str, Any]],
    release_title: str,
    download_id: str,
    current_release: dict[str, Any],
    blocklist: list[dict[str, Any]],
    rejected_titles: list[str],
    coverage: dict[str, Any],
    providers: list[dict[str, Any]],
    bazarr_error: str,
) -> dict[str, Any]:
    if bazarr_error:
        return {
            "alternative": None,
            "keep_reason": "keep_bazarr_error",
            "passed_over": [],
            "bazarr_error": bazarr_error,
        }
    usable = list_usable_alternatives(
        releases, release_title, download_id, current_release, blocklist, rejected_titles
    )
    if not usable:
        return {"alternative": None, "keep_reason": "keep_no_alternative", "passed_over": []}
    alternative, passed_over = pick_better_alternative(usable, coverage, providers)
    if not alternative:
        return {
            "alternative": None,
            "keep_reason": "keep_no_better_alternative",
            "passed_over": passed_over,
        }
    return {"alternative": alternative, "keep_reason": "", "passed_over": passed_over}


async def _find_radarr_alternative(
    radarr: RadarrClient,
    movie_id: int,
    release_title: str,
    download_id: str,
    current_release: dict[str, Any],
    coverage: dict[str, Any],
    providers: list[dict[str, Any]],
    bazarr_error: str,
) -> dict[str, Any]:
    try:
        releases = await radarr.get_releases(movie_id)
        blocklist = await radarr.get_blocklist()
        rejected_titles = await state_manager.get_rejected_titles("movie", movie_id)
    except Exception as exc:
        logger.warning(f"Could not search Radarr alternatives for movie {movie_id}: {exc}")
        return {"alternative": None, "keep_reason": "keep_no_alternative", "passed_over": []}
    return _alternative_search_result(
        releases, release_title, download_id, current_release, blocklist, rejected_titles,
        coverage, providers, bazarr_error,
    )


async def _find_sonarr_alternative(
    sonarr: SonarrClient,
    episode_id: int,
    release_title: str,
    download_id: str,
    current_release: dict[str, Any],
    coverage: dict[str, Any],
    providers: list[dict[str, Any]],
    bazarr_error: str,
) -> dict[str, Any]:
    try:
        releases = await sonarr.get_releases(episode_id)
        blocklist = await sonarr.get_blocklist()
        rejected_titles = await state_manager.get_rejected_titles("episode", episode_id)
    except Exception as exc:
        logger.warning(f"Could not search Sonarr alternatives for episode {episode_id}: {exc}")
        return {"alternative": None, "keep_reason": "keep_no_alternative", "passed_over": []}
    return _alternative_search_result(
        releases, release_title, download_id, current_release, blocklist, rejected_titles,
        coverage, providers, bazarr_error,
    )


def _queue_has_item(queue: list[dict[str, Any]], media_type: str, item_id: int) -> bool:
    for item in queue or []:
        if media_type == "movie" and item.get("movieId") == item_id:
            return True
        if media_type != "movie":
            if item.get("episodeId") == item_id:
                return True
            episode = item.get("episode") or {}
            if episode.get("id") == item_id:
                return True
            episode_ids = item.get("episodeIds") or []
            if item_id in episode_ids:
                return True
    return False


def _pending_job(
    *,
    media_type: str,
    item_id: int,
    step: str,
    file_id: Optional[int],
    download_id: str,
    release_title: str,
    alternative: dict[str, Any],
    episode_ids: Optional[list[int]] = None,
) -> dict[str, Any]:
    job = {
        "media_type": media_type,
        "item_id": item_id,
        "step": step,
        "file_id": file_id,
        "download_id": download_id,
        "release_title": release_title,
        "alternative": alternative,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "attempts": 0,
        "unresolved": False,
    }
    if episode_ids is not None:
        job["episode_ids"] = episode_ids
    return job


HISTORY_CLOCK_SKEW = timedelta(seconds=120)
RETRY_DELAYS_SECONDS = (15, 30, 60, 120, 300)


def _parse_utc(value: Any) -> Optional[datetime]:
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _history_has_title(
    history: list[dict[str, Any]],
    title: str,
    started_at: Any = None,
) -> bool:
    """Count a grab only when it is dated at or after this pending job.

    A job saved without a timestamp cannot use history: an older grab of the
    same title must not clear the job. Queue membership is checked separately.
    """
    wanted = (title or "").strip().lower()
    started = _parse_utc(started_at)
    if not wanted or started is None:
        return False
    earliest = started - HISTORY_CLOCK_SKEW
    for event in history or []:
        source = str(event.get("sourceTitle") or event.get("title") or "").strip().lower()
        if source != wanted:
            continue
        grabbed_at = _parse_utc(event.get("date") or event.get("grabbed") or event.get("timestamp"))
        if grabbed_at is not None and grabbed_at >= earliest:
            return True
    return False


def _schedule_replacement_retry(job: dict[str, Any], error: str) -> dict[str, Any]:
    attempts = int(job.get("attempts") or 0) + 1
    job["attempts"] = attempts
    job["last_error"] = error
    job["step"] = "retry_grab"
    if attempts > len(RETRY_DELAYS_SECONDS):
        job["unresolved"] = True
        job["next_retry_at"] = None
        logger.error(
            "Replacement unresolved for %s %s after %s attempts: %s",
            job.get("media_type"),
            job.get("item_id"),
            attempts,
            error,
        )
    else:
        delay = RETRY_DELAYS_SECONDS[attempts - 1]
        job["unresolved"] = False
        job["next_retry_at"] = (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()
        logger.warning(
            "Replacement for %s %s is not queued; retrying in %ss",
            job.get("media_type"),
            job.get("item_id"),
            delay,
        )
    save_pending_job(job)
    return job


def _retry_due(job: dict[str, Any]) -> bool:
    if job.get("unresolved"):
        return False
    due = _parse_utc(job.get("next_retry_at"))
    if due is None:
        return True
    return datetime.now(timezone.utc) >= due


def _qualified_release_choices(
    releases: list[dict[str, Any]],
    release_title: str,
    download_id: str,
    coverage: dict[str, Any],
    providers: list,
    rejected_titles: list[str],
    blocklist: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    usable = list_usable_alternatives(
        releases, release_title, download_id, {}, blocklist, rejected_titles
    )
    qualified = []
    for candidate in usable:
        evaluation = evaluate_alternative(candidate, coverage, providers)
        if evaluation["qualifies"]:
            qualified.append(candidate)
    qualified.sort(
        key=lambda candidate: (
            len(evaluate_alternative(candidate, coverage, providers)["languages"]),
        ) + _release_rank(candidate),
        reverse=True,
    )
    return qualified


async def _grab_evidence_qualified_radarr(
    radarr: RadarrClient,
    movie_id: int,
    alternative: dict[str, Any],
    coverage: dict[str, Any],
    providers: list,
    release_title: str,
    download_id: str,
) -> tuple[bool, str, Optional[dict[str, Any]]]:
    """Retry the chosen grab, then other releases that already passed the evidence rules."""
    errors = []
    ordered = [alternative]
    try:
        await radarr.grab_release(alternative["guid"], int(alternative["indexerId"]))
        logger.info(f"Grabbed alternative release '{alternative.get('title')}' for movie {movie_id}")
        return True, "", alternative
    except Exception as exc:
        errors.append(str(exc))
        logger.warning(f"Direct grab failed for movie {movie_id}: {exc}")

    try:
        await radarr.grab_release(alternative["guid"], int(alternative["indexerId"]))
        logger.info(f"Retried grab of '{alternative.get('title')}' for movie {movie_id}")
        return True, "", alternative
    except Exception as exc:
        errors.append(str(exc))
        logger.warning(f"Retry grab failed for movie {movie_id}: {exc}")

    try:
        releases = await radarr.get_releases(movie_id)
        blocklist = await radarr.get_blocklist()
        rejected_titles = await state_manager.get_rejected_titles("movie", movie_id)
        ordered.extend(_qualified_release_choices(
            releases, release_title, download_id, coverage, providers, rejected_titles, blocklist
        ))
    except Exception as exc:
        errors.append(str(exc))
        logger.warning(f"Could not list evidence-qualified Radarr alternatives for movie {movie_id}: {exc}")

    seen = {(alternative.get("guid"), alternative.get("indexerId"))}
    for candidate in ordered[1:]:
        key = (candidate.get("guid"), candidate.get("indexerId"))
        if key in seen or not candidate.get("guid") or candidate.get("indexerId") is None:
            continue
        seen.add(key)
        if not evaluate_alternative(candidate, coverage, providers)["qualifies"]:
            continue
        try:
            await radarr.grab_release(candidate["guid"], int(candidate["indexerId"]))
            chosen = {
                "guid": candidate.get("guid"),
                "indexerId": candidate.get("indexerId"),
                "title": candidate.get("title") or candidate.get("releaseTitle") or "",
            }
            logger.info(f"Grabbed evidence-qualified fallback '{chosen['title']}' for movie {movie_id}")
            return True, "", chosen
        except Exception as exc:
            errors.append(str(exc))
            logger.warning(f"Fallback grab failed for movie {movie_id}: {exc}")
    return False, "; ".join(errors), None


async def _grab_evidence_qualified_sonarr(
    sonarr: SonarrClient,
    episode_id: int,
    alternative: dict[str, Any],
    coverage: dict[str, Any],
    providers: list,
    release_title: str,
    download_id: str,
) -> tuple[bool, str, Optional[dict[str, Any]]]:
    errors = []
    try:
        await sonarr.grab_release(alternative["guid"], int(alternative["indexerId"]))
        logger.info(f"Grabbed alternative release '{alternative.get('title')}' for episode {episode_id}")
        return True, "", alternative
    except Exception as exc:
        errors.append(str(exc))
        logger.warning(f"Direct grab failed for episode {episode_id}: {exc}")

    try:
        await sonarr.grab_release(alternative["guid"], int(alternative["indexerId"]))
        logger.info(f"Retried grab of '{alternative.get('title')}' for episode {episode_id}")
        return True, "", alternative
    except Exception as exc:
        errors.append(str(exc))
        logger.warning(f"Retry grab failed for episode {episode_id}: {exc}")

    try:
        releases = await sonarr.get_releases(episode_id)
        blocklist = await sonarr.get_blocklist()
        rejected_titles = await state_manager.get_rejected_titles("episode", episode_id)
        choices = _qualified_release_choices(
            releases, release_title, download_id, coverage, providers, rejected_titles, blocklist
        )
    except Exception as exc:
        errors.append(str(exc))
        choices = []
        logger.warning(f"Could not list evidence-qualified Sonarr alternatives for episode {episode_id}: {exc}")

    seen = {(alternative.get("guid"), alternative.get("indexerId"))}
    for candidate in choices:
        key = (candidate.get("guid"), candidate.get("indexerId"))
        if key in seen or not candidate.get("guid") or candidate.get("indexerId") is None:
            continue
        seen.add(key)
        try:
            await sonarr.grab_release(candidate["guid"], int(candidate["indexerId"]))
            chosen = {
                "guid": candidate.get("guid"),
                "indexerId": candidate.get("indexerId"),
                "title": candidate.get("title") or candidate.get("releaseTitle") or "",
            }
            logger.info(f"Grabbed evidence-qualified fallback '{chosen['title']}' for episode {episode_id}")
            return True, "", chosen
        except Exception as exc:
            errors.append(str(exc))
            logger.warning(f"Fallback grab failed for episode {episode_id}: {exc}")
    return False, "; ".join(errors), None


async def _reject_radarr_release(
    radarr: RadarrClient,
    movie_id: int,
    movie_file_id: Optional[int],
    download_id: str,
    release_title: str,
    alternative: dict[str, Any],
    coverage: Optional[dict[str, Any]] = None,
    providers: Optional[list] = None,
) -> dict[str, Any]:
    job = _pending_job(
        media_type="movie",
        item_id=movie_id,
        step="before_blocklist",
        file_id=movie_file_id,
        download_id=download_id,
        release_title=release_title,
        alternative=alternative,
    )
    job["coverage"] = coverage or {}
    job["providers"] = providers or []
    save_pending_job(job)
    grab_history_id = await radarr.find_grab_history_id(movie_id, download_id, release_title)
    if grab_history_id:
        await radarr.mark_failed(grab_history_id)
        logger.info("Marked release as failed in Radarr history")
    job["step"] = "before_delete"
    save_pending_job(job)
    if movie_file_id:
        await radarr.delete_movie_file(movie_file_id)
        logger.info("Deleted movie file from Radarr")
    job["step"] = "deleted"
    save_pending_job(job)

    await radarr.set_movie_monitored(movie_id, True)
    movie = await radarr.get_movie(movie_id)
    monitored = bool(movie.get("monitored"))
    if not monitored:
        logger.warning(f"Movie {movie_id} is still unmonitored after re-monitor")
    job["step"] = "before_grab"
    save_pending_job(job)

    grabbed, grab_error, chosen = await _grab_evidence_qualified_radarr(
        radarr, movie_id, alternative, coverage or {}, providers or [], release_title, download_id
    )
    if chosen:
        alternative = chosen
        job["alternative"] = chosen

    queued = False
    try:
        queued = _queue_has_item(await radarr.get_queue(), "movie", movie_id)
    except Exception as exc:
        logger.warning(f"Could not verify Radarr queue for movie {movie_id}: {exc}")

    if grabbed or queued:
        clear_pending_job()
    else:
        _schedule_replacement_retry(job, grab_error or "replacement was not queued")

    return {
        "grabbed": grabbed,
        "queued": queued or grabbed,
        "monitored": monitored,
        "grab_error": grab_error,
        "alternative": alternative,
        "fallback_search": False,
    }


async def _reject_sonarr_release(
    sonarr: SonarrClient,
    episode_id: int,
    episode_file_id: Optional[int],
    download_id: str,
    release_title: str,
    episode_ids: list[int],
    alternative: dict[str, Any],
    coverage: Optional[dict[str, Any]] = None,
    providers: Optional[list] = None,
) -> dict[str, Any]:
    job = _pending_job(
        media_type="episode",
        item_id=episode_id,
        step="before_blocklist",
        file_id=episode_file_id,
        download_id=download_id,
        release_title=release_title,
        alternative=alternative,
        episode_ids=episode_ids,
    )
    job["coverage"] = coverage or {}
    job["providers"] = providers or []
    save_pending_job(job)
    grab_history_id = await sonarr.find_grab_history_id(episode_id, download_id, release_title)
    if grab_history_id:
        await sonarr.mark_failed(grab_history_id)
        logger.info("Marked release as failed in Sonarr history")
    job["step"] = "before_delete"
    save_pending_job(job)
    if episode_file_id:
        await sonarr.delete_episode_file(episode_file_id)
        logger.info("Deleted episode file from Sonarr")
    job["step"] = "deleted"
    save_pending_job(job)

    await sonarr.set_episodes_monitored(episode_ids, True)
    job["step"] = "before_grab"
    save_pending_job(job)
    monitored = True
    for eid in episode_ids:
        episode = await sonarr.get_episode(eid)
        if not episode.get("monitored", False):
            monitored = False
            logger.warning(f"Episode {eid} is still unmonitored after re-monitor")

    grabbed, grab_error, chosen = await _grab_evidence_qualified_sonarr(
        sonarr, episode_id, alternative, coverage or {}, providers or [], release_title, download_id
    )
    if chosen:
        alternative = chosen
        job["alternative"] = chosen

    queued = False
    try:
        queued = _queue_has_item(await sonarr.get_queue(), "episode", episode_id)
    except Exception as exc:
        logger.warning(f"Could not verify Sonarr queue for episode {episode_id}: {exc}")

    if grabbed or queued:
        clear_pending_job()
    else:
        _schedule_replacement_retry(job, grab_error or "replacement was not queued")

    return {
        "grabbed": grabbed,
        "queued": queued or grabbed,
        "monitored": monitored,
        "grab_error": grab_error,
        "alternative": alternative,
        "fallback_search": not grabbed,
    }


async def _keep_no_alternative(
    *,
    media_type: str,
    retry_type: str,
    item_id: int,
    title: str,
    resolved_path: str,
    coverage: dict[str, Any],
    extra: dict[str, Any],
    reason: str = "keep_no_alternative",
    passed_over: Optional[list[dict[str, Any]]] = None,
    bazarr_error: str = "",
) -> None:
    languages = _language_report(coverage)
    english_ok = _english_covered(coverage)
    pt_missing = _pt_br_missing(coverage)
    decision = {
        "action": "keep",
        "reason": reason,
        "media_type": media_type,
        "title": title,
        "languages": languages,
        **extra,
    }
    if passed_over:
        decision["passed_over"] = passed_over
    if bazarr_error:
        decision["bazarr_error"] = bazarr_error
    if config.require_all_languages and english_ok and pt_missing:
        decision["pt_br"] = "via_translation"
        decision["note"] = "keep_pt_br_via_translation"
    await log_decision(decision)
    logger.info(f"Keeping '{title}' - {reason}")

    if not english_ok:
        await state_manager.mark_whisper_fallback(retry_type, item_id)
        await add_to_whisper_queue({
            "media_type": media_type,
            "title": title,
            "file_path": resolved_path,
            **extra,
        })
        logger.info(f"'{title}' added to Whisper queue because English is missing and no better alternative exists")


async def _reject_or_fallback(
    *,
    media_type: str,
    item_id: int,
    title: str,
    release_title: str,
    download_id: str,
    resolved_path: str,
    coverage: dict[str, Any],
    find_alternative_fn,
    reject_fn,
    extra: Optional[dict[str, Any]] = None,
) -> None:
    extra = extra or {}
    languages = _language_report(coverage)
    retry_type = "movie" if media_type == "movie" else "episode"
    retry_count = await state_manager.get_retry_count(retry_type, item_id)
    english_ok = _english_covered(coverage)
    pt_missing = _pt_br_missing(coverage)
    reject_reason = "missing_pt_br" if english_ok and pt_missing and config.require_all_languages else "no_subtitles"

    if retry_count >= config.max_retries:
        if config.require_all_languages and english_ok and pt_missing:
            await log_decision({
                "action": "keep",
                "reason": "keep_pt_br_via_translation",
                "media_type": media_type,
                "title": title,
                "attempts": retry_count,
                "languages": languages,
                **extra,
            })
            logger.info(
                f"Keeping '{title}' after {retry_count} retries - English covered, PT-BR via Bazarr translation"
            )
            return

        await state_manager.mark_whisper_fallback(retry_type, item_id)
        whisper_item = {
            "media_type": media_type,
            "title": title,
            "file_path": resolved_path,
            **extra,
        }
        await add_to_whisper_queue(whisper_item)
        await log_decision({
            "action": "whisper_fallback",
            "reason": "max_retries_reached",
            "media_type": media_type,
            "title": title,
            "attempts": retry_count,
            "languages": languages,
            **extra,
        })
        logger.info(f"'{title}' added to Whisper queue after {retry_count} retries")
        return

    search = await find_alternative_fn()
    alternative = search.get("alternative") if isinstance(search, dict) else search
    if not alternative:
        keep_reason = "keep_no_alternative"
        passed_over = []
        bazarr_error = ""
        if isinstance(search, dict):
            keep_reason = search.get("keep_reason") or keep_reason
            passed_over = search.get("passed_over") or []
            bazarr_error = search.get("bazarr_error") or ""
        await _keep_no_alternative(
            media_type=media_type,
            retry_type=retry_type,
            item_id=item_id,
            title=title,
            resolved_path=resolved_path,
            coverage=coverage,
            extra=extra,
            reason=keep_reason,
            passed_over=passed_over,
            bazarr_error=bazarr_error,
        )
        return

    if config.dry_run:
        await state_manager.increment_retry(retry_type, item_id, release_title, download_id)
        await log_decision({
            "action": "reject_dry_run",
            "reason": reject_reason,
            "media_type": media_type,
            "title": title,
            "release": release_title,
            "attempt": retry_count + 1,
            "languages": languages,
            "alternative": alternative,
            **extra,
        })
        logger.info(f"[DRY RUN] Would reject '{title}' - {reject_reason}")
        return

    result = await reject_fn(alternative)
    await state_manager.increment_retry(retry_type, item_id, release_title, download_id)
    await log_decision({
        "action": "reject",
        "reason": reject_reason,
        "media_type": media_type,
        "title": title,
        "release": release_title,
        "attempt": retry_count + 1,
        "languages": languages,
        "alternative": alternative,
        "grabbed": result.get("grabbed"),
        "queued": result.get("queued"),
        "monitored": result.get("monitored"),
        **extra,
    })
    logger.info(f"Rejected '{title}' - {reject_reason}, attempt {retry_count + 1}")

    if not result.get("queued"):
        await log_decision({
            "action": "grab_failed",
            "reason": "grab_failed",
            "media_type": media_type,
            "title": title,
            "release": release_title,
            "alternative": alternative,
            "grab_error": result.get("grab_error", ""),
            "fallback_search": result.get("fallback_search"),
            "monitored": result.get("monitored"),
            "languages": languages,
            **extra,
        })
        logger.error(f"grab_failed for '{title}': alternative was not queued after reject")


async def _recover_missing_radarr_file(radarr: RadarrClient, movie_id: int, title: str) -> None:
    """A webhook arrived after the file was already deleted. Finish the replacement if needed."""
    pending = load_pending_job()
    if pending and pending.get("media_type") == "movie" and pending.get("item_id") == movie_id:
        await resume_pending_job()
        return
    try:
        queued = _queue_has_item(await radarr.get_queue(), "movie", movie_id)
    except Exception as exc:
        logger.warning(f"Could not check Radarr queue for movie {movie_id}: {exc}")
        queued = False
    if queued:
        await log_decision({
            "action": "skip",
            "reason": "replacement_already_queued",
            "media_type": "movie",
            "movie_id": movie_id,
            "title": title,
        })
        return
    await radarr.set_movie_monitored(movie_id, True)
    job = {
        "media_type": "movie",
        "item_id": movie_id,
        "step": "unresolved",
        "unresolved": True,
        "title": title,
        "last_error": "file is missing and no evidence-qualified replacement is recorded",
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    save_pending_job(job)
    logger.error(f"Movie {movie_id} has no file and no evidence-qualified replacement job")
    await log_decision({
        "action": "unresolved",
        "reason": "missing_file_without_qualified_replacement",
        "media_type": "movie",
        "movie_id": movie_id,
        "title": title,
    })


async def _recover_missing_sonarr_file(sonarr: SonarrClient, episode_id: int, title: str) -> None:
    pending = load_pending_job()
    if pending and pending.get("media_type") == "episode" and (
        pending.get("item_id") == episode_id or episode_id in (pending.get("episode_ids") or [])
    ):
        await resume_pending_job()
        return
    try:
        queued = _queue_has_item(await sonarr.get_queue(), "episode", episode_id)
    except Exception as exc:
        logger.warning(f"Could not check Sonarr queue for episode {episode_id}: {exc}")
        queued = False
    if queued:
        await log_decision({
            "action": "skip",
            "reason": "replacement_already_queued",
            "media_type": "episode",
            "episode_id": episode_id,
            "title": title,
        })
        return
    await sonarr.set_episodes_monitored([episode_id], True)
    job = {
        "media_type": "episode",
        "item_id": episode_id,
        "episode_ids": [episode_id],
        "step": "unresolved",
        "unresolved": True,
        "title": title,
        "last_error": "file is missing and no evidence-qualified replacement is recorded",
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    save_pending_job(job)
    logger.error(f"Episode {episode_id} has no file and no evidence-qualified replacement job")
    await log_decision({
        "action": "unresolved",
        "reason": "missing_file_without_qualified_replacement",
        "media_type": "episode",
        "episode_id": episode_id,
        "title": title,
    })


async def retry_pending_replacement() -> Optional[dict[str, Any]]:
    job = load_pending_job()
    if not job or not _retry_due(job):
        return None
    if job.get("step") != "retry_grab":
        return None
    return await resume_pending_job()


async def resume_pending_job() -> Optional[dict[str, Any]]:
    """Finish a replacement that stopped after a destructive step. Safe to call twice."""
    job = load_pending_job()
    if not job:
        return None
    if job.get("unresolved") and job.get("step") == "unresolved":
        return {"action": "unresolved", "reason": job.get("last_error", "")}
    if job.get("step") == "retry_grab" and not _retry_due(job):
        return {"action": "waiting", "reason": "retry_backoff"}
    media_type = job.get("media_type")
    if media_type == "movie":
        return await _resume_radarr_job(job)
    if media_type == "episode":
        return await _resume_sonarr_job(job)
    logger.warning(f"Ignoring pending job with unknown media type: {media_type}")
    return None


async def _resume_radarr_job(job: dict[str, Any]) -> dict[str, Any]:
    radarr = RadarrClient()
    movie_id = int(job["item_id"])
    alternative = job.get("alternative") or {}
    try:
        movie = await radarr.get_movie(movie_id)
        if movie.get("hasFile"):
            clear_pending_job()
            return {"action": "cleared", "reason": "file_present"}

        queue = await radarr.get_queue()
        history = await radarr.get_history(movie_id, "grabbed")
        if _queue_has_item(queue, "movie", movie_id) or _history_has_title(
            history, alternative.get("title", ""), job.get("started_at")
        ):
            await radarr.set_movie_monitored(movie_id, True)
            clear_pending_job()
            await log_decision({
                "action": "resume",
                "reason": "replacement_already_grabbed",
                "media_type": "movie",
                "movie_id": movie_id,
                "alternative": alternative,
            })
            return {"action": "cleared", "reason": "replacement_already_grabbed"}

        step = job.get("step") or ""
        if step in {"before_blocklist", "before_delete"} and movie.get("hasFile") is not False:
            # File is still present or Radarr did not say it was deleted. Do not delete again here.
            clear_pending_job()
            return {"action": "cleared", "reason": "file_not_confirmed_deleted"}

        await radarr.set_movie_monitored(movie_id, True)
        grabbed = False
        grab_error = ""
        if alternative.get("guid") and alternative.get("indexerId") is not None:
            job["step"] = "before_grab"
            save_pending_job(job)
            grabbed, grab_error, chosen = await _grab_evidence_qualified_radarr(
                radarr,
                movie_id,
                alternative,
                job.get("coverage") or {},
                job.get("providers") or [],
                job.get("release_title") or "",
                job.get("download_id") or "",
            )
            if chosen:
                alternative = chosen
                job["alternative"] = chosen
        queued = _queue_has_item(await radarr.get_queue(), "movie", movie_id)
        if grabbed or queued:
            clear_pending_job()
        else:
            _schedule_replacement_retry(job, grab_error or "replacement was not queued")
        await log_decision({
            "action": "resume" if grabbed or queued else "unresolved",
            "reason": "grabbed" if grabbed or queued else "replacement_retry_scheduled",
            "media_type": "movie",
            "movie_id": movie_id,
            "alternative": alternative,
            "grab_error": grab_error,
        })
        return {"action": "resumed", "grabbed": grabbed, "queued": queued}
    finally:
        await radarr.close()


async def _resume_sonarr_job(job: dict[str, Any]) -> dict[str, Any]:
    sonarr = SonarrClient()
    episode_id = int(job["item_id"])
    episode_ids = job.get("episode_ids") or [episode_id]
    alternative = job.get("alternative") or {}
    try:
        episode = await sonarr.get_episode(episode_id)
        if episode.get("hasFile"):
            clear_pending_job()
            return {"action": "cleared", "reason": "file_present"}

        queue = await sonarr.get_queue()
        history = await sonarr.get_history(episode_id, "grabbed")
        if _queue_has_item(queue, "episode", episode_id) or _history_has_title(
            history, alternative.get("title", ""), job.get("started_at")
        ):
            await sonarr.set_episodes_monitored(episode_ids, True)
            clear_pending_job()
            await log_decision({
                "action": "resume",
                "reason": "replacement_already_grabbed",
                "media_type": "episode",
                "episode_id": episode_id,
                "alternative": alternative,
            })
            return {"action": "cleared", "reason": "replacement_already_grabbed"}

        step = job.get("step") or ""
        if step in {"before_blocklist", "before_delete"} and episode.get("hasFile") is not False:
            clear_pending_job()
            return {"action": "cleared", "reason": "file_not_confirmed_deleted"}

        await sonarr.set_episodes_monitored(episode_ids, True)
        grabbed = False
        grab_error = ""
        if alternative.get("guid") and alternative.get("indexerId") is not None:
            job["step"] = "before_grab"
            save_pending_job(job)
            grabbed, grab_error, chosen = await _grab_evidence_qualified_sonarr(
                sonarr,
                episode_id,
                alternative,
                job.get("coverage") or {},
                job.get("providers") or [],
                job.get("release_title") or "",
                job.get("download_id") or "",
            )
            if chosen:
                alternative = chosen
                job["alternative"] = chosen
        queued = _queue_has_item(await sonarr.get_queue(), "episode", episode_id)
        if grabbed or queued:
            clear_pending_job()
        else:
            _schedule_replacement_retry(job, grab_error or "replacement was not queued")
        await log_decision({
            "action": "resume" if grabbed or queued else "unresolved",
            "reason": "grabbed" if grabbed or queued else "replacement_retry_scheduled",
            "media_type": "episode",
            "episode_id": episode_id,
            "alternative": alternative,
            "grab_error": grab_error,
        })
        return {"action": "resumed", "grabbed": grabbed, "queued": queued}
    finally:
        await sonarr.close()
