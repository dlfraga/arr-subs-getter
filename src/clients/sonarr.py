"""Sonarr v4 API client."""

import aiohttp
from typing import Any, Optional

from ..config import config


class SonarrClient:
    def __init__(self, url: str = None, api_key: str = None):
        self.url = (url or config.sonarr_url).rstrip("/")
        self.api_key = api_key or config.sonarr_api_key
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
    
    async def get_series(self, series_id: int) -> dict[str, Any]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/series/{series_id}",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return await resp.json()
    
    async def get_episode(self, episode_id: int) -> dict[str, Any]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/episode/{episode_id}",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            return await resp.json()

    async def get_episodes_by_file_id(self, episode_file_id: int) -> list[dict[str, Any]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/episode",
            params={"episodeFileId": episode_file_id},
            headers=self.headers,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return data if isinstance(data, list) else []
    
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
    
    async def get_history(self, episode_id: int, event_type: Optional[str] = "grabbed") -> list[dict[str, Any]]:
        session = await self._get_session()
        params = {"episodeId": episode_id}
        if event_type:
            params["eventType"] = event_type
        async with session.get(
            f"{self.url}/api/v3/history",
            params=params,
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return data.get("records", data) if isinstance(data, dict) else data
    
    async def find_grab_history_id(self, episode_id: int, download_id: str = None, source_title: str = None) -> Optional[int]:
        history = await self.get_history(episode_id, "grabbed")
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
    
    async def delete_episode_file(self, episode_file_id: int) -> None:
        session = await self._get_session()
        async with session.delete(
            f"{self.url}/api/v3/episodefile/{episode_file_id}",
            headers=self.headers
        ) as resp:
            resp.raise_for_status()
    
    async def search_episode(self, episode_ids: list[int]) -> dict[str, Any]:
        session = await self._get_session()
        async with session.post(
            f"{self.url}/api/v3/command",
            headers=self.headers,
            json={"name": "EpisodeSearch", "episodeIds": episode_ids}
        ) as resp:
            resp.raise_for_status()
            return await resp.json()

    async def get_releases(self, episode_id: int) -> list[dict[str, Any]]:
        session = await self._get_session()
        timeout = aiohttp.ClientTimeout(total=120)
        async with session.get(
            f"{self.url}/api/v3/release",
            params={"episodeId": episode_id},
            headers=self.headers,
            timeout=timeout,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return data if isinstance(data, list) else []

    async def get_season_releases(self, series_id: int, season_number: int) -> list[dict[str, Any]]:
        """Season search. Both seriesId and seasonNumber are required.

        On Sonarr v4.0.20.3014, seriesId without seasonNumber falls through to RSS.
        """
        session = await self._get_session()
        timeout = aiohttp.ClientTimeout(total=180)
        async with session.get(
            f"{self.url}/api/v3/release",
            params={"seriesId": series_id, "seasonNumber": season_number},
            headers=self.headers,
            timeout=timeout,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return data if isinstance(data, list) else []

    async def get_history_by_download_id(self, download_id: str) -> list[dict[str, Any]]:
        session = await self._get_session()
        records: list[dict[str, Any]] = []
        page = 1
        while True:
            async with session.get(
                f"{self.url}/api/v3/history",
                params={"downloadId": download_id, "page": page, "pageSize": 200},
                headers=self.headers,
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()
            if isinstance(data, list):
                return data
            batch = data.get("records", []) if isinstance(data, dict) else []
            records.extend(batch)
            total = data.get("totalRecords", len(records)) if isinstance(data, dict) else len(records)
            if not batch or len(records) >= total:
                break
            page += 1
        return records

    async def get_manual_import(self, download_id: str, folder: str = "") -> list[dict[str, Any]]:
        session = await self._get_session()
        params = {"filterExistingFiles": "false"}
        if download_id:
            params["downloadId"] = download_id
        if folder:
            params["folder"] = folder
        async with session.get(
            f"{self.url}/api/v3/manualimport",
            params=params,
            headers=self.headers,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return data if isinstance(data, list) else []

    async def get_command(self, command_id: int) -> Optional[dict[str, Any]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/command/{int(command_id)}",
            headers=self.headers,
        ) as resp:
            if resp.status == 404:
                return None
            resp.raise_for_status()
            data = await resp.json()
            return data if isinstance(data, dict) else None

    async def get_commands(self) -> list[dict[str, Any]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/command",
            headers=self.headers,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            return data if isinstance(data, list) else []

    async def run_command(self, name: str, **payload: Any) -> dict[str, Any]:
        session = await self._get_session()
        body = {"name": name}
        body.update(payload)
        async with session.post(
            f"{self.url}/api/v3/command",
            headers=self.headers,
            json=body,
        ) as resp:
            resp.raise_for_status()
            if resp.content_type and "json" in resp.content_type:
                data = await resp.json()
                return data if isinstance(data, dict) else {}
            return {}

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

    async def set_episodes_monitored(self, episode_ids: list[int], monitored: bool = True) -> Any:
        session = await self._get_session()
        async with session.put(
            f"{self.url}/api/v3/episode/monitor",
            headers=self.headers,
            json={"episodeIds": episode_ids, "monitored": monitored},
        ) as resp:
            resp.raise_for_status()
            if resp.content_type and "json" in resp.content_type:
                return await resp.json()
            return {}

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
            if not batch or len(records) >= total:
                break
            page += 1
        return records

    async def get_queue(self) -> list[dict[str, Any]]:
        session = await self._get_session()
        async with session.get(
            f"{self.url}/api/v3/queue",
            params={"page": 1, "pageSize": 200},
            headers=self.headers,
        ) as resp:
            resp.raise_for_status()
            data = await resp.json()
            if isinstance(data, list):
                return data
            if isinstance(data, dict):
                return data.get("records", [])
            return []

    async def ignore_queue_item(self, queue_id: int) -> None:
        """Stop Sonarr tracking this download without removing its files.

        On v4.0.20.3014, DELETE /queue/{id} with removeFromClient, blocklist,
        and changeCategory all false calls IgnoreDownload and StopTracking.
        Download history then records DownloadIgnored, and the next refresh
        restores the item as Ignored. CompletedDownloadService.Check runs only
        for Downloading and ImportBlocked, so an ignored download is not
        auto-imported.
        """
        session = await self._get_session()
        async with session.delete(
            f"{self.url}/api/v3/queue/{int(queue_id)}",
            params={
                "removeFromClient": "false",
                "blocklist": "false",
                "skipRedownload": "false",
                "changeCategory": "false",
            },
            headers=self.headers,
        ) as resp:
            resp.raise_for_status()

    async def remove_queue_item(
        self,
        queue_id: int,
        blocklist: bool = True,
        skip_redownload: bool = True,
        remove_from_client: bool = True,
    ) -> None:
        """Remove a queued download. skipRedownload keeps Sonarr from searching again.

        QueueController.Remove calls FailedDownloadService.MarkAsFailed with
        skipRedownload. RedownloadFailedDownloadService.Handle returns when
        DownloadFailedEvent.SkipRedownload is true, so no EpisodeSearch or
        SeasonSearch is queued. POST /history/failed/{id} does not pass that flag.
        """
        session = await self._get_session()
        async with session.delete(
            f"{self.url}/api/v3/queue/{int(queue_id)}",
            params={
                "removeFromClient": "true" if remove_from_client else "false",
                "blocklist": "true" if blocklist else "false",
                "skipRedownload": "true" if skip_redownload else "false",
            },
            headers=self.headers,
        ) as resp:
            resp.raise_for_status()
