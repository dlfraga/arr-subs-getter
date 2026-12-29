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
    
    async def get_history(self, movie_id: int, event_type: Optional[str] = "grabbed") -> list[dict[str, Any]]:
        session = await self._get_session()
        params = {"movieId": movie_id}
        if event_type:
            params["eventType"] = event_type
        async with session.get(
            f"{self.url}/api/v3/history/movie",
            params=params,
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

    async def get_releases(self, movie_id: int) -> list[dict[str, Any]]:
        session = await self._get_session()
        timeout = aiohttp.ClientTimeout(total=120)
        async with session.get(
            f"{self.url}/api/v3/release",
            params={"movieId": movie_id},
            headers=self.headers,
            timeout=timeout,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return data if isinstance(data, list) else []

    async def grab_release(self, guid: str, indexer_id: int) -> dict[str, Any]:
        session = await self._get_session()
        async with session.post(
            f"{self.url}/api/v3/release",
            headers=self.headers,
            json={"guid": guid, "indexerId": indexer_id},
        ) as resp:
            resp.raise_for_status()
            if resp.content_type and "json" in resp.content_type:
                return await resp.json()
            return {}

    async def set_movie_monitored(self, movie_id: int, monitored: bool = True) -> dict[str, Any]:
        movie = await self.get_movie(movie_id)
        movie["monitored"] = monitored
        session = await self._get_session()
        async with session.put(
            f"{self.url}/api/v3/movie/{movie_id}",
            headers=self.headers,
            json=movie,
        ) as resp:
            resp.raise_for_status()
            return await resp.json()

    async def get_blocklist(self) -> list[dict[str, Any]]:
        session = await self._get_session()
        records: list[dict[str, Any]] = []
        page = 1
        while True:
            async with session.get(
                f"{self.url}/api/v3/blocklist",
                params={"page": page, "pageSize": 200},
                headers=self.headers,
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()
            if isinstance(data, list):
                return data
            batch = data.get("records", []) if isinstance(data, dict) else []
            records.extend(batch)
            total = data.get("totalRecords", len(records)) if isinstance(data, dict) else len(records)
            if not batch or len(records) >= total or len(batch) < 200:
                break
            page += 1
        return records

    async def get_queue(self) -> list[dict[str, Any]]:
        session = await self._get_session()
        records: list[dict[str, Any]] = []
        page = 1
        while True:
            async with session.get(
                f"{self.url}/api/v3/queue",
                params={"page": page, "pageSize": 200},
                headers=self.headers,
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()
            if isinstance(data, list):
                return data
            batch = data.get("records", []) if isinstance(data, dict) else []
            records.extend(batch)
            total = data.get("totalRecords", len(records)) if isinstance(data, dict) else len(records)
            if not batch or len(records) >= total or len(batch) < 200:
                break
            page += 1
        return records
