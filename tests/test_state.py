"""Tests for state management."""

import asyncio
import json
import os
from unittest.mock import patch

import pytest

from src.state import StateManager, log_decision, add_to_whisper_queue


class TestStateManager:
    @pytest.mark.asyncio
    async def test_initial_retry_count_is_zero(self, state_manager):
        count = await state_manager.get_retry_count("movie", 123)
        assert count == 0

    @pytest.mark.asyncio
    async def test_increment_retry_increases_count(self, state_manager):
        await state_manager.increment_retry("movie", 123, "Test.Release", "dl123")
        count = await state_manager.get_retry_count("movie", 123)
        assert count == 1

    @pytest.mark.asyncio
    async def test_multiple_increments(self, state_manager):
        await state_manager.increment_retry("movie", 123, "Release1", "dl1")
        await state_manager.increment_retry("movie", 123, "Release2", "dl2")
        count = await state_manager.get_retry_count("movie", 123)
        assert count == 2

    @pytest.mark.asyncio
    async def test_separate_items_tracked_separately(self, state_manager):
        await state_manager.increment_retry("movie", 100, "Movie1", "")
        await state_manager.increment_retry("movie", 200, "Movie2", "")
        await state_manager.increment_retry("episode", 100, "Episode1", "")
        
        assert await state_manager.get_retry_count("movie", 100) == 1
        assert await state_manager.get_retry_count("movie", 200) == 1
        assert await state_manager.get_retry_count("episode", 100) == 1

    @pytest.mark.asyncio
    async def test_mark_whisper_fallback(self, state_manager):
        await state_manager.mark_whisper_fallback("movie", 123)
        state = await state_manager.get_state("movie", 123)
        assert state["whisper_fallback"] is True

    @pytest.mark.asyncio
    async def test_get_whisper_fallback_items(self, state_manager):
        await state_manager.mark_whisper_fallback("movie", 100)
        await state_manager.increment_retry("movie", 200, "Test", "")
        
        items = await state_manager.get_whisper_fallback_items()
        assert len(items) == 1
        assert items[0]["key"] == "movie:100"

    @pytest.mark.asyncio
    async def test_state_persists_to_file(self, temp_config_dir):
        manager1 = StateManager(config_path=temp_config_dir)
        await manager1.increment_retry("movie", 123, "Test", "")
        
        manager2 = StateManager(config_path=temp_config_dir)
        await manager2.load()
        count = await manager2.get_retry_count("movie", 123)
        assert count == 1

    @pytest.mark.asyncio
    async def test_rejected_releases_stored(self, state_manager):
        await state_manager.increment_retry("movie", 123, "Release.Title.1080p", "dl123")
        state = await state_manager.get_state("movie", 123)
        
        assert len(state["rejected_releases"]) == 1
        assert state["rejected_releases"][0]["title"] == "Release.Title.1080p"
        assert state["rejected_releases"][0]["download_id"] == "dl123"

    @pytest.mark.asyncio
    async def test_old_state_file_loads(self, temp_config_dir):
        state_path = os.path.join(temp_config_dir, "state.json")
        with open(state_path, "w") as f:
            json.dump({
                "movie:123": {
                    "attempts": 1,
                    "whisper_fallback": False,
                }
            }, f)

        manager = StateManager(config_path=temp_config_dir)
        await manager.load()
        assert await manager.get_retry_count("movie", 123) == 1
        assert await manager.get_rejected_titles("movie", 123) == []

        await manager.increment_retry("movie", 123, "Broken.Lance.2024.1080p.WEB.H264-Altansar", "dl-old")
        assert await manager.get_retry_count("movie", 123) == 2
        assert await manager.get_rejected_titles("movie", 123) == [
            "Broken.Lance.2024.1080p.WEB.H264-Altansar"
        ]


class TestLogDecision:
    @pytest.mark.asyncio
    async def test_log_decision_creates_file(self, temp_config_dir):
        await log_decision({
            "action": "keep",
            "reason": "embedded_subtitles",
            "movie_id": 123
        }, config_path=temp_config_dir)
        
        log_file = os.path.join(temp_config_dir, "decisions.log")
        assert os.path.exists(log_file)
        
        with open(log_file) as f:
            line = f.readline()
            data = json.loads(line)
            assert data["action"] == "keep"
            assert data["reason"] == "embedded_subtitles"
            assert "timestamp" in data


class TestWhisperQueue:
    @pytest.mark.asyncio
    async def test_add_to_whisper_queue(self, temp_config_dir):
        await add_to_whisper_queue({
            "media_type": "movie",
            "movie_id": 123,
            "title": "Test Movie",
            "file_path": "/data/movies/test.mkv"
        }, config_path=temp_config_dir)
        
        queue_file = os.path.join(temp_config_dir, "whisper_queue.jsonl")
        assert os.path.exists(queue_file)
        
        with open(queue_file) as f:
            line = f.readline()
            data = json.loads(line)
            assert data["media_type"] == "movie"
            assert data["movie_id"] == 123
            assert "timestamp" in data
