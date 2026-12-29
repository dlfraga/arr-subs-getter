"""Sonarr and Radarr queue and history reads must follow every page."""

import pytest

from src.clients.radarr import RadarrClient
from src.clients.sonarr import SonarrClient


class _Response:
    def __init__(self, payload):
        self.payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def raise_for_status(self):
        return None

    async def json(self):
        return self.payload


class _Session:
    def __init__(self, pages):
        self.pages = pages
        self.calls = []

    def get(self, url, params=None, headers=None):
        self.calls.append((url, dict(params or {})))
        page = int((params or {}).get("page") or 1)
        return _Response(self.pages[page])


@pytest.mark.asyncio
async def test_sonarr_queue_reads_past_the_first_page():
    client = SonarrClient(url="http://sonarr", api_key="key")
    first_page = [{"downloadId": f"row-{index}"} for index in range(200)]
    session = _Session({
        1: {"page": 1, "pageSize": 200, "totalRecords": 201, "records": first_page},
        2: {"page": 2, "pageSize": 200, "totalRecords": 201, "records": [{"downloadId": "second", "trackedDownloadState": "importPending"}]},
    })

    async def get_session():
        return session

    client._get_session = get_session
    rows = await client.get_queue()
    assert rows[-1]["downloadId"] == "second"
    assert len(rows) == 201
    assert session.calls[1][1]["page"] == 2


@pytest.mark.asyncio
async def test_sonarr_episode_history_reads_every_page_newest_first():
    client = SonarrClient(url="http://sonarr", api_key="key")
    first_page = [{"downloadId": "new", "date": "2026-12-02"}] + [{"downloadId": f"mid-{index}"} for index in range(199)]
    session = _Session({
        1: {"totalRecords": 201, "records": first_page},
        2: {"totalRecords": 201, "records": [{"downloadId": "old", "date": "2026-12-01"}]},
    })

    async def get_session():
        return session

    client._get_session = get_session
    rows = await client.get_history(201, None)
    assert rows[0]["downloadId"] == "new"
    assert rows[-1]["downloadId"] == "old"
    assert len(rows) == 201
    assert session.calls[0][1]["sortDirection"] == "descending"
    assert session.calls[0][1]["pageSize"] == 200


@pytest.mark.asyncio
async def test_radarr_queue_reads_past_the_first_page():
    client = RadarrClient(url="http://radarr", api_key="key")
    first_page = [{"downloadId": f"row-{index}"} for index in range(200)]
    session = _Session({
        1: {"totalRecords": 201, "records": first_page},
        2: {"totalRecords": 201, "records": [{"downloadId": "second"}]},
    })

    async def get_session():
        return session

    client._get_session = get_session
    rows = await client.get_queue()
    assert rows[-1]["downloadId"] == "second"
    assert len(rows) == 201
