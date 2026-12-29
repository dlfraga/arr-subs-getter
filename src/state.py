"""State management for retry tracking and persistence."""

import asyncio
import json
import os
import tempfile
from datetime import datetime, timezone
from typing import Any

import aiofiles


class StateManager:
    def __init__(self, config_path: str = None):
        self._lock = asyncio.Lock()
        self._state: dict = {}
        self._loaded = False
        self._config_path = config_path
    
    @property
    def config_path(self) -> str:
        if self._config_path:
            return self._config_path
        from .config import config
        return config.config_path
    
    @property
    def state_file(self) -> str:
        return f"{self.config_path}/state.json"
    
    async def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        await self.load()
    
    async def load(self) -> None:
        async with self._lock:
            if os.path.exists(self.state_file):
                try:
                    async with aiofiles.open(self.state_file, "r") as f:
                        content = await f.read()
                        self._state = json.loads(content) if content.strip() else {}
                except (json.JSONDecodeError, IOError):
                    self._state = {}
            else:
                self._state = {}
            self._loaded = True
    
    async def save(self) -> None:
        async with self._lock:
            directory = os.path.dirname(self.state_file) or "."
            os.makedirs(directory, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(prefix="state.", suffix=".tmp", dir=directory)
            try:
                with os.fdopen(fd, "w") as tmp:
                    tmp.write(json.dumps(self._state, indent=2))
                    tmp.flush()
                    os.fsync(tmp.fileno())
                os.replace(tmp_path, self.state_file)
            except Exception:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)
                raise
    
    def _make_key(self, media_type: str, item_id: int) -> str:
        return f"{media_type}:{item_id}"
    
    async def get_retry_count(self, media_type: str, item_id: int) -> int:
        await self._ensure_loaded()
        key = self._make_key(media_type, item_id)
        return self._state.get(key, {}).get("attempts", 0)
    
    async def increment_retry(self, media_type: str, item_id: int, release_title: str, download_id: str = "") -> int:
        await self._ensure_loaded()
        key = self._make_key(media_type, item_id)
        
        if key not in self._state:
            self._state[key] = {
                "attempts": 0,
                "rejected_releases": [],
                "whisper_fallback": False,
                "created_at": datetime.now(timezone.utc).isoformat()
            }

        self._state[key].setdefault("attempts", 0)
        self._state[key].setdefault("rejected_releases", [])
        self._state[key]["attempts"] += 1
        self._state[key]["rejected_releases"].append({
            "title": release_title,
            "download_id": download_id,
            "rejected_at": datetime.now(timezone.utc).isoformat()
        })
        self._state[key]["updated_at"] = datetime.now(timezone.utc).isoformat()
        
        await self.save()
        return self._state[key]["attempts"]
    
    async def mark_whisper_fallback(self, media_type: str, item_id: int) -> None:
        await self._ensure_loaded()
        key = self._make_key(media_type, item_id)
        
        if key not in self._state:
            self._state[key] = {
                "attempts": 0,
                "rejected_releases": [],
                "created_at": datetime.now(timezone.utc).isoformat()
            }
        
        self._state[key].setdefault("attempts", 0)
        self._state[key].setdefault("rejected_releases", [])
        self._state[key]["whisper_fallback"] = True
        self._state[key]["updated_at"] = datetime.now(timezone.utc).isoformat()
        await self.save()
    
    async def get_rejected_titles(self, media_type: str, item_id: int) -> list[str]:
        await self._ensure_loaded()
        key = self._make_key(media_type, item_id)
        titles = []
        for item in self._state.get(key, {}).get("rejected_releases", []) or []:
            if isinstance(item, dict) and item.get("title"):
                titles.append(str(item["title"]))
            elif isinstance(item, str) and item:
                titles.append(item)
        return titles

    async def get_state(self, media_type: str, item_id: int) -> dict:
        await self._ensure_loaded()
        key = self._make_key(media_type, item_id)
        return self._state.get(key, {})
    
    async def get_all_states(self) -> dict:
        await self._ensure_loaded()
        return self._state.copy()
    
    async def get_whisper_fallback_items(self) -> list:
        await self._ensure_loaded()
        return [
            {"key": k, **v}
            for k, v in self._state.items()
            if v.get("whisper_fallback", False)
        ]


state_manager = StateManager()


async def log_decision(decision: dict[str, Any], config_path: str = None) -> None:
    if config_path is None:
        from .config import config
        config_path = config.config_path
    
    decisions_log = f"{config_path}/decisions.log"
    os.makedirs(config_path, exist_ok=True)
    entry = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **decision
    }
    async with aiofiles.open(decisions_log, "a") as f:
        await f.write(json.dumps(entry) + "\n")


async def add_to_whisper_queue(item: dict[str, Any], config_path: str = None) -> None:
    if config_path is None:
        from .config import config
        config_path = config.config_path
    
    whisper_queue = f"{config_path}/whisper_queue.jsonl"
    os.makedirs(config_path, exist_ok=True)
    entry = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **item
    }
    async with aiofiles.open(whisper_queue, "a") as f:
        await f.write(json.dumps(entry) + "\n")
