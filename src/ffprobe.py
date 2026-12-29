"""FFprobe utilities for media inspection."""

import asyncio
import json
import os
import re
from typing import Any


PORTUGUESE_CODES = {
    "por", "pt", "pt-br", "pt_br", "pt-pt", "pt_pt",
    "pb", "pob", "portuguese", "brazilian",
}
ENGLISH_CODES = {"en", "eng", "english"}
ACCEPTABLE_LANGUAGES = PORTUGUESE_CODES | ENGLISH_CODES


async def run_ffprobe(file_path: str) -> dict[str, Any]:
    """Run ffprobe on a file and return parsed JSON output."""
    if not os.path.exists(file_path):
        return {}
    
    proc = await asyncio.create_subprocess_exec(
        "ffprobe",
        "-v", "quiet",
        "-print_format", "json",
        "-show_streams",
        file_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE
    )
    stdout, _ = await proc.communicate()
    
    if proc.returncode != 0:
        return {}
    
    try:
        return json.loads(stdout.decode())
    except json.JSONDecodeError:
        return {}


def normalize_language(lang: str) -> str:
    """Normalize language code to lowercase."""
    if not lang:
        return ""
    return lang.lower().strip()


def split_languages(value: Any) -> list[str]:
    if not value:
        return []
    if isinstance(value, list):
        parts = []
        for item in value:
            parts.extend(split_languages(item))
        return parts
    text = str(value)
    return [part.strip().lower() for part in re.split(r"[/,|;]+", text) if part.strip()]


def is_acceptable_language(lang: str) -> bool:
    """Check if language is English or Portuguese."""
    normalized = normalize_language(lang)
    if normalized in ACCEPTABLE_LANGUAGES:
        return True
    return any(token in ACCEPTABLE_LANGUAGES for token in split_languages(normalized))


def is_portuguese_audio(lang: str) -> bool:
    """Check if language is Portuguese."""
    normalized = normalize_language(lang)
    if normalized in PORTUGUESE_CODES:
        return True
    return any(token in PORTUGUESE_CODES for token in split_languages(normalized))


def is_full_dialogue_subtitle(stream: dict[str, Any]) -> bool:
    """True for full dialogue tracks. Forced and commentary tracks are ignored."""
    tags = stream.get("tags", {}) or {}
    title = str(tags.get("title", "")).lower()
    disposition = stream.get("disposition", {}) or {}
    if disposition.get("forced", 0) == 1 or "forced" in title:
        return False
    if disposition.get("comment", 0) == 1:
        return False
    if "commentary" in title or "comentário" in title or "comentario" in title:
        return False
    return True


def classify_subtitle_language(lang: str) -> str:
    """Map a subtitle language tag to en, pt-BR, or empty."""
    tokens = split_languages(lang) or [normalize_language(lang)]
    for token in tokens:
        normalized = token.replace("_", "-")
        if token in ENGLISH_CODES or normalized in ENGLISH_CODES:
            return "en"
        if (
            token in PORTUGUESE_CODES
            or normalized in PORTUGUESE_CODES
            or normalized.startswith("pt")
        ):
            return "pt-BR"
    return ""


async def has_portuguese_audio(file_path: str) -> bool:
    """Check if file has Portuguese audio track."""
    probe_data = await run_ffprobe(file_path)
    streams = probe_data.get("streams", [])
    
    for stream in streams:
        if stream.get("codec_type") == "audio":
            tags = stream.get("tags", {})
            lang = tags.get("language", "")
            title = tags.get("title", "")
            if is_portuguese_audio(lang) or is_portuguese_audio(title):
                return True
    
    return False


async def has_acceptable_embedded_subtitles(file_path: str) -> tuple[bool, list[dict]]:
    """
    Check if file has acceptable embedded subtitles (English or Portuguese, non-forced).
    Returns (has_acceptable, list_of_matching_subs).
    """
    probe_data = await run_ffprobe(file_path)
    streams = probe_data.get("streams", [])
    
    matching_subs = []
    
    for stream in streams:
        if stream.get("codec_type") != "subtitle":
            continue
        
        tags = stream.get("tags", {})
        lang = tags.get("language", "")
        title = tags.get("title", "")
        
        if not is_full_dialogue_subtitle(stream):
            continue
        
        classified = classify_subtitle_language(lang)
        if classified or is_acceptable_language(lang):
            matching_subs.append({
                "index": stream.get("index"),
                "language": lang,
                "classified": classified,
                "title": tags.get("title", ""),
                "codec": stream.get("codec_name", "")
            })
    
    return len(matching_subs) > 0, matching_subs


def embedded_coverage_from_tracks(tracks: list[dict]) -> dict[str, dict]:
    """Return the first embedded track covering each required language."""
    coverage: dict[str, dict] = {}
    for track in tracks:
        classified = track.get("classified") or classify_subtitle_language(track.get("language", ""))
        if classified and classified not in coverage:
            coverage[classified] = {
                "source": "embedded",
                "index": track.get("index"),
                "codec": track.get("codec", ""),
                "language": track.get("language", ""),
            }
    return coverage


def embedded_coverage_from_mediainfo(media_info: dict) -> dict[str, dict]:
    coverage: dict[str, dict] = {}
    _, langs = check_webhook_mediainfo_subtitles(media_info or {})
    for lang in langs:
        classified = classify_subtitle_language(lang)
        if classified and classified not in coverage:
            coverage[classified] = {
                "source": "embedded",
                "index": None,
                "codec": "",
                "language": lang,
            }
    return coverage


def check_webhook_mediainfo_audio(media_info: dict) -> bool:
    """Check webhook MediaInfo for Portuguese audio."""
    for lang in split_languages(media_info.get("audioLanguages", "")):
        if lang in PORTUGUESE_CODES or is_portuguese_audio(lang):
            return True
    return False


def check_webhook_mediainfo_subtitles(media_info: dict) -> tuple[bool, list[str]]:
    """
    Check webhook MediaInfo for acceptable subtitles.
    Returns (has_acceptable, list_of_languages).
    """
    langs = split_languages(media_info.get("subtitles", ""))
    acceptable = [lang for lang in langs if lang in ACCEPTABLE_LANGUAGES or is_acceptable_language(lang)]
    return len(acceptable) > 0, acceptable
