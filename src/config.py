"""Configuration management via environment variables."""

import os
from dataclasses import dataclass, field
from typing import Optional


def _get_bool_env(name: str, default: str = "false") -> bool:
    return os.environ.get(name, default).lower() == "true"


def _get_int_env(name: str, default: str) -> int:
    return int(os.environ.get(name, default))


def _get_list_env(name: str, default: str) -> list:
    return os.environ.get(name, default).lower().split(",")


@dataclass
class Config:
    @property
    def host(self) -> str:
        return os.environ.get("HOST", "0.0.0.0")
    
    @property
    def port(self) -> int:
        return int(os.environ.get("PORT", "8787"))
    
    @property
    def dry_run(self) -> bool:
        return os.environ.get("DRY_RUN", "false").lower() == "true"
    
    @property
    def radarr_url(self) -> str:
        return os.environ.get("RADARR_URL", "http://192.168.60.4:7878")
    
    @property
    def radarr_api_key(self) -> str:
        return os.environ.get("RADARR_API_KEY", "")
    
    @property
    def sonarr_url(self) -> str:
        return os.environ.get("SONARR_URL", "http://192.168.60.4:8989")
    
    @property
    def sonarr_api_key(self) -> str:
        return os.environ.get("SONARR_API_KEY", "")
    
    @property
    def bazarr_url(self) -> str:
        return os.environ.get("BAZARR_URL", "http://192.168.60.4:6767")
    
    @property
    def bazarr_api_key(self) -> str:
        return os.environ.get("BAZARR_API_KEY", "")
    
    @property
    def webhook_token(self) -> Optional[str]:
        return os.environ.get("WEBHOOK_TOKEN")
    
    @property
    def max_retries(self) -> int:
        return int(os.environ.get("MAX_RETRIES", "2"))
    
    @property
    def min_score_movie(self) -> int:
        return int(os.environ.get("MIN_SCORE_MOVIE", "80"))
    
    @property
    def min_score_episode(self) -> int:
        return int(os.environ.get("MIN_SCORE_EPISODE", "90"))
    
    @property
    def bazarr_sync_wait_seconds(self) -> int:
        return int(os.environ.get("BAZARR_SYNC_WAIT_SECONDS", "10"))

    @property
    def bazarr_search_interval_seconds(self) -> float:
        return float(os.environ.get("BAZARR_SEARCH_INTERVAL_SECONDS", "1"))

    @property
    def pack_quiet_seconds(self) -> int:
        return int(os.environ.get("PACK_QUIET_SECONDS", "45"))

    @property
    def pack_max_wait_seconds(self) -> int:
        return int(os.environ.get("PACK_MAX_WAIT_SECONDS", "600"))

    @property
    def pack_download_wait_seconds(self) -> int:
        return int(os.environ.get("PACK_DOWNLOAD_WAIT_SECONDS", "21600"))

    @property
    def pack_complete_wait_seconds(self) -> int:
        return int(os.environ.get("PACK_COMPLETE_WAIT_SECONDS", "1800"))

    @property
    def pack_import_wait_seconds(self) -> int:
        return int(os.environ.get("PACK_IMPORT_WAIT_SECONDS", "1800"))

    @property
    def pack_listing_wait_seconds(self) -> int:
        return int(os.environ.get("PACK_LISTING_WAIT_SECONDS", "600"))
    
    @property
    def excluded_tags(self) -> list:
        return os.environ.get("EXCLUDED_TAGS", "anime").lower().split(",")

    @property
    def required_languages(self) -> list:
        raw = os.environ.get("REQUIRED_LANGUAGES", "en,pt-BR")
        languages = []
        for part in raw.split(","):
            normalized = canonicalize_required_language(part)
            if normalized and normalized not in languages:
                languages.append(normalized)
        return languages or ["en", "pt-BR"]

    @property
    def require_all_languages(self) -> bool:
        return os.environ.get("REQUIRE_ALL_LANGUAGES", "true").lower() == "true"
    
    @property
    def config_path(self) -> str:
        return os.environ.get("CONFIG_PATH", "/config")
    
    @property
    def data_path(self) -> str:
        return os.environ.get("DATA_PATH", "/data")
    
    @property
    def state_file(self) -> str:
        return f"{self.config_path}/state.json"
    
    @property
    def decisions_log(self) -> str:
        return f"{self.config_path}/decisions.log"
    
    @property
    def whisper_queue(self) -> str:
        return f"{self.config_path}/whisper_queue.jsonl"


def canonicalize_required_language(value: str) -> str:
    token = (value or "").strip().lower().replace("_", "-")
    if token in {"en", "eng", "english"}:
        return "en"
    if token in {
        "pt", "pt-br", "por", "pob", "pb", "pt-pt",
        "portuguese", "brazilian", "portuguese-brazil",
    }:
        return "pt-BR"
    return value.strip()


config = Config()
