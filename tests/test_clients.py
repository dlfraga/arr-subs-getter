"""Tests for API clients."""

import os
import re
from unittest.mock import AsyncMock, patch, MagicMock

import pytest
from aioresponses import aioresponses

from src.clients import RadarrClient, SonarrClient, BazarrClient


class TestRadarrClient:
    @pytest.mark.asyncio
    async def test_get_movie(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:7878/api/v3/movie/123",
                payload={"id": 123, "title": "Test Movie", "monitored": True}
            )
            
            client = RadarrClient("http://localhost:7878", "test-key")
            try:
                movie = await client.get_movie(123)
                assert movie["id"] == 123
                assert movie["title"] == "Test Movie"
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_tags(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:7878/api/v3/tag",
                payload=[
                    {"id": 1, "label": "anime"},
                    {"id": 2, "label": "documentary"}
                ]
            )
            
            client = RadarrClient("http://localhost:7878", "test-key")
            try:
                tags = await client.get_tags()
                assert len(tags) == 2
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_tag_labels(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:7878/api/v3/tag",
                payload=[
                    {"id": 1, "label": "Anime"},
                    {"id": 2, "label": "Documentary"}
                ]
            )
            
            client = RadarrClient("http://localhost:7878", "test-key")
            try:
                labels = await client.get_tag_labels([1])
                assert "anime" in labels
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_mark_failed(self):
        with aioresponses() as m:
            m.post("http://localhost:7878/api/v3/history/failed/999")
            
            client = RadarrClient("http://localhost:7878", "test-key")
            try:
                await client.mark_failed(999)
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_delete_movie_file(self):
        with aioresponses() as m:
            m.delete("http://localhost:7878/api/v3/moviefile/456")
            
            client = RadarrClient("http://localhost:7878", "test-key")
            try:
                await client.delete_movie_file(456)
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_search_movie(self):
        with aioresponses() as m:
            m.post(
                "http://localhost:7878/api/v3/command",
                payload={"id": 1, "name": "MoviesSearch"}
            )
            
            client = RadarrClient("http://localhost:7878", "test-key")
            try:
                result = await client.search_movie(123)
                assert result["name"] == "MoviesSearch"
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_releases_and_grab(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:7878/api/v3/release?movieId=123",
                payload=[{"guid": "abc", "indexerId": 2, "approved": True}],
            )
            m.post("http://localhost:7878/api/v3/release", payload={"grabbed": True})
            client = RadarrClient("http://localhost:7878", "test-key")
            try:
                releases = await client.get_releases(123)
                assert releases[0]["guid"] == "abc"
                result = await client.grab_release("abc", 2)
                assert result["grabbed"] is True
            finally:
                await client.close()


class TestSonarrClient:
    @pytest.mark.asyncio
    async def test_get_series(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:8989/api/v3/series/100",
                payload={"id": 100, "title": "Test Series", "seriesType": "standard"}
            )
            
            client = SonarrClient("http://localhost:8989", "test-key")
            try:
                series = await client.get_series(100)
                assert series["id"] == 100
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_episode(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:8989/api/v3/episode/200",
                payload={"id": 200, "seasonNumber": 1, "episodeNumber": 5}
            )
            
            client = SonarrClient("http://localhost:8989", "test-key")
            try:
                episode = await client.get_episode(200)
                assert episode["id"] == 200
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_delete_episode_file(self):
        with aioresponses() as m:
            m.delete("http://localhost:8989/api/v3/episodefile/300")
            
            client = SonarrClient("http://localhost:8989", "test-key")
            try:
                await client.delete_episode_file(300)
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_search_episode(self):
        with aioresponses() as m:
            m.post(
                "http://localhost:8989/api/v3/command",
                payload={"id": 1, "name": "EpisodeSearch"}
            )
            
            client = SonarrClient("http://localhost:8989", "test-key")
            try:
                result = await client.search_episode([200, 201])
                assert result["name"] == "EpisodeSearch"
            finally:
                await client.close()


class TestBazarrClient:
    @pytest.mark.asyncio
    async def test_get_movies(self):
        with aioresponses() as m:
            m.get(
                re.compile(r"http://localhost:6767/api/movies.*"),
                payload={"data": [{"id": 1, "radarrId": 123, "title": "Test Movie"}]}
            )
            
            client = BazarrClient("http://localhost:6767", "test-key")
            try:
                movies = await client.get_movies()
                assert len(movies) == 1
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_movie_by_radarr_id(self):
        with aioresponses() as m:
            m.get(
                re.compile(r"http://localhost:6767/api/movies.*"),
                payload={"data": [
                    {"id": 1, "radarrId": 123, "title": "Test Movie"},
                    {"id": 2, "radarrId": 456, "title": "Other Movie"}
                ]}
            )
            
            client = BazarrClient("http://localhost:6767", "test-key")
            try:
                movie = await client.get_movie_by_radarr_id(123)
                assert movie is not None
                assert movie["id"] == 1
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_movie_providers(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:6767/api/providers/movies?radarrid=1",
                payload={"data": [
                    {
                        "provider": "opensubtitles",
                        "matches": [
                            {"language": "English", "score": 85}
                        ]
                    }
                ]}
            )
            
            client = BazarrClient("http://localhost:6767", "test-key")
            try:
                providers = await client.get_movie_providers(1)
                assert len(providers) == 1
                assert providers[0]["provider"] == "opensubtitles"
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_episode_by_sonarr_id(self):
        with aioresponses() as m:
            m.get(
                re.compile(r"http://localhost:6767/api/episodes.*"),
                payload={"data": [
                    {"id": 10, "sonarrEpisodeId": 200},
                    {"id": 11, "sonarrEpisodeId": 201}
                ]}
            )
            
            client = BazarrClient("http://localhost:6767", "test-key")
            try:
                episode = await client.get_episode_by_sonarr_id(200)
                assert episode is not None
                assert episode["id"] == 10
            finally:
                await client.close()

    @pytest.mark.asyncio
    async def test_get_episode_providers(self):
        with aioresponses() as m:
            m.get(
                "http://localhost:6767/api/providers/episodes?episodeid=10",
                payload={"data": [
                    {
                        "provider": "opensubtitles",
                        "matches": [
                            {"language": "English", "score": 92}
                        ]
                    }
                ]}
            )
            
            client = BazarrClient("http://localhost:6767", "test-key")
            try:
                providers = await client.get_episode_providers(10)
                assert len(providers) == 1
            finally:
                await client.close()
