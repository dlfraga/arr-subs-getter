"""Bazarr+ v2.8.2 API client."""

import aiohttp
from typing import Any, Optional

from ..config import config


class BazarrClient:
    def __init__(self, url: str = None, api_key: str = None):
        self.url = (url or config.bazarr_url).rstrip("/")
        self.api_key = api_key or config.bazarr_api_key
        self._session: Optional[aiohttp.ClientSession] = None
    
    @property
    def headers(self) -> dict:
        return {"X-API-KEY": self.api_key}
    
    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=60)
            self._session = aiohttp.ClientSession(timeout=timeout)
        return self._session
    
    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    def _unwrap(self, data: Any) -> list[dict[str, Any]]:
        if isinstance(data, dict):
            inner = data.get("data", data)
            return inner if isinstance(inner, list) else []
        return data if isinstance(data, list) else []
    
    async def get_movies(self, radarr_id: int = None) -> list[dict[str, Any]]:
        session = await self._get_session()
        params = {}
        if radarr_id is not None:
            params["radarrid[]"] = radarr_id
        async with session.get(
            f"{self.url}/api/movies",
            params=params,
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return self._unwrap(await resp.json())
    
    async def get_movie_by_radarr_id(self, radarr_id: int) -> Optional[dict[str, Any]]:
        movies = await self.get_movies(radarr_id)
        for movie in movies:
            if movie.get("radarrId") == radarr_id:
                return movie
        if not movies:
            movies = await self.get_movies()
            for movie in movies:
                if movie.get("radarrId") == radarr_id:
                    return movie
        return None

    async def get_series(self) -> list[dict[str, Any]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/series",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return self._unwrap(await resp.json())
    
    async def get_episodes(self, series_id: int = None) -> list[dict[str, Any]]:
        session = await self._get_session()
        params = {}
        if series_id is not None:
            params["seriesid[]"] = series_id
        async with session.get(
            f"{self.url}/api/episodes",
            params=params,
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return self._unwrap(await resp.json())
    
    async def get_episode_by_sonarr_id(
        self,
        sonarr_episode_id: int,
        sonarr_series_id: int = None
    ) -> Optional[dict[str, Any]]:
        series_ids: list[int] = []
        if sonarr_series_id is not None:
            try:
                for series in await self.get_series():
                    if series.get("sonarrSeriesId") == sonarr_series_id:
                        if series.get("id") is not None:
                            series_ids.append(series["id"])
                        series_ids.append(sonarr_series_id)
                        break
            except Exception:
                series_ids.append(sonarr_series_id)
            if sonarr_series_id not in series_ids:
                series_ids.append(sonarr_series_id)

        episode_lists = []
        for series_id in series_ids:
            try:
                episode_lists.append(await self.get_episodes(series_id))
            except Exception:
                continue
        if not episode_lists:
            try:
                episode_lists.append(await self.get_episodes())
            except Exception:
                return None

        for episodes in episode_lists:
            for episode in episodes:
                if episode.get("sonarrEpisodeId") == sonarr_episode_id:
                    return episode
        return None
    
    async def get_movie_providers(self, bazarr_movie_id: int) -> list[dict[str, Any]]:
        """Search providers using Bazarr's internal movie id as radarrid."""
        rows, _outcomes = await self.search_movie_providers(bazarr_movie_id)
        return rows

    async def search_movie_providers(
        self, bazarr_movie_id: int
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/providers/movies",
            params={"radarrid": bazarr_movie_id},
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            payload = await resp.json()
            return self._unwrap(payload), self._provider_outcomes(payload)
    
    async def get_episode_providers(self, bazarr_episode_id: int) -> list[dict[str, Any]]:
        """Search providers using Bazarr's internal episode id as episodeid."""
        rows, _outcomes = await self.search_episode_providers(bazarr_episode_id)
        return rows

    async def search_episode_providers(
        self, bazarr_episode_id: int
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/providers/episodes",
            params={"episodeid": bazarr_episode_id},
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            payload = await resp.json()
            return self._unwrap(payload), self._provider_outcomes(payload)

    def _provider_outcomes(self, payload: Any) -> list[dict[str, Any]]:
        if isinstance(payload, dict) and isinstance(payload.get("providers"), list):
            return [item for item in payload["providers"] if isinstance(item, dict)]
        return []
    
    async def sync_movies(self) -> None:
        """Trigger movie sync/refresh."""
        session = await self._get_session()
        try:
            async with session.post(
                f"{self.url}/api/system/tasks",
                headers=self.headers,
                params={"taskid": "update_movies"}
            ) as resp:
                await resp.read()
        except Exception:
            pass
        try:
            async with session.post(
                f"{self.url}/api/movies",
                headers=self.headers,
                params={"action": "scan-disk"}
            ) as resp:
                await resp.read()
        except Exception:
            pass
    
    async def sync_series(self) -> None:
        """Trigger series sync/refresh."""
        session = await self._get_session()
        try:
            async with session.post(
                f"{self.url}/api/system/tasks",
                headers=self.headers,
                params={"taskid": "update_series"}
            ) as resp:
                await resp.read()
        except Exception:
            pass
        try:
            async with session.post(
                f"{self.url}/api/series",
                headers=self.headers,
                params={"action": "scan-disk"}
            ) as resp:
                await resp.read()
        except Exception:
            pass


def bazarr_internal_id(record: dict[str, Any], upstream_key: str) -> Optional[int]:
    """Return Bazarr's local id, falling back to the upstream *arr id."""
    if record.get("id") is not None:
        return record["id"]
    return record.get(upstream_key)
