"""Radarr v7 API client."""

import aiohttp
from typing import Any, Optional

from ..config import config


class RadarrClient:
    def __init__(self, url: str = None, api_key: str = None):
        self.url = (url or config.radarr_url).rstrip("/")
        self.api_key = api_key or config.radarr_api_key
        self._session: Optional[aiohttp.ClientSession] = None
    
    @property
    def headers(self) -> dict:
        return {"X-Api-Key": self.api_key}
    
    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        return self._session
    
    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
    
    async def get_movie(self, movie_id: int) -> dict[str, Any]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/movie/{movie_id}",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return await resp.json()
    
    async def get_tags(self) -> list[dict[str, Any]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/tag",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return await resp.json()
    
    async def get_tag_labels(self, tag_ids: list[int]) -> list[str]:
        if not tag_ids:
            return []
        tags = await self.get_tags()
        tag_map = {t["id"]: t["label"].lower() for t in tags}
        return [tag_map.get(tid, "") for tid in tag_ids if tid in tag_map]
    
    async def get_history(self, movie_id: int, event_type: str = "grabbed") -> list[dict[str, Any]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/history/movie",
            params={"movieId": movie_id, "eventType": event_type},
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return await resp.json()
    
    async def find_grab_history_id(self, movie_id: int, download_id: str = None, source_title: str = None) -> Optional[int]:
        history = await self.get_history(movie_id, "grabbed")
        for event in history:
            if download_id and event.get("downloadId") == download_id:
                return event["id"]
            if source_title and event.get("sourceTitle") == source_title:
                return event["id"]
        if download_id or source_title:
            return None
        return history[0]["id"] if history else None
    
    async def mark_failed(self, grab_history_id: int) -> None:
        session = await self._get_session()
        async with session.post(
            f"{self.url}/api/v3/history/failed/{grab_history_id}",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
    
    async def delete_movie_file(self, movie_file_id: int) -> None:
        session = await self._get_session()
        async with session.delete(
            f"{self.url}/api/v3/moviefile/{movie_file_id}",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
    
    async def search_movie(self, movie_id: int) -> dict[str, Any]:
        session = await self._get_session()
        async with session.post(
            f"{self.url}/api/v3/command",
            headers=self.headers,
            json={"name": "MoviesSearch", "movieIds": [movie_id]}
        ) as resp:
            resp.raise_for_status()
            return await resp.json()
