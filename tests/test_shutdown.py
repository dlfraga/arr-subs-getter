"""Shutdown, durable queue, and pending replacement resume."""

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.journal import (
    append_webhook,
    load_pending_job,
    load_webhook_queue,
    save_pending_job,
)
from src.processor import EventQueue, resume_pending_job
from src.server import create_app


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.asyncio
async def test_queued_webhook_is_persisted_and_restored(temp_config_dir, radarr_download_event):
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
        queue = EventQueue()
        await queue.enqueue({**radarr_download_event, "source": "radarr"})
        saved = load_webhook_queue(temp_config_dir)
        assert len(saved) == 1
        assert saved[0]["movie"]["id"] == 123

        restored = EventQueue()
        await restored.restore()
        assert restored.depth == 1
        event = restored._queue.get_nowait()
        assert event["movie"]["id"] == 123
        assert event["_queue_id"] == saved[0]["_queue_id"]


@pytest.mark.asyncio
async def test_processed_webhook_is_removed_from_disk(temp_config_dir, radarr_download_event):
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.process_event", new_callable=AsyncMock):
        queue = EventQueue()
        await queue.enqueue({**radarr_download_event, "source": "radarr"})
        task = asyncio.create_task(queue.process_loop())
        for _ in range(50):
            if not load_webhook_queue(temp_config_dir):
                break
            await asyncio.sleep(0.02)
        await queue.stop()
        await asyncio.wait_for(task, timeout=2)
        assert load_webhook_queue(temp_config_dir) == []


@pytest.mark.asyncio
async def test_reject_persists_pending_job_before_delete(temp_config_dir, radarr_download_event):
    from src.processor import _reject_radarr_release

    seen = {}

    async def delete_and_check(movie_file_id):
        seen["pending"] = load_pending_job(temp_config_dir)
        seen["file_id"] = movie_file_id

    radarr = AsyncMock()
    radarr.find_grab_history_id.return_value = 999
    radarr.delete_movie_file.side_effect = delete_and_check
    radarr.get_movie.return_value = {"id": 123, "monitored": True}
    radarr.get_queue.return_value = [{"movieId": 123}]
    alternative = {"guid": "alt-guid", "indexerId": 3, "title": "Alt.ENG.PT-BR"}

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
        await _reject_radarr_release(
            radarr, 123, 456, "abc123", "Current.Release", alternative
        )

    assert seen["file_id"] == 456
    assert seen["pending"]["step"] == "before_delete"
    assert seen["pending"]["item_id"] == 123
    assert load_pending_job(temp_config_dir) is None


@pytest.mark.asyncio
async def test_resume_grabs_after_delete_when_nothing_queued(temp_config_dir):
    radarr = AsyncMock()
    radarr.get_movie.return_value = {"id": 123, "hasFile": False, "monitored": False}
    radarr.get_queue.side_effect = [[], [{"movieId": 123}]]
    radarr.get_history.return_value = [{"sourceTitle": "Old.Release"}]
    radarr.grab_release.return_value = {}
    radarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.RadarrClient", return_value=radarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "movie",
            "item_id": 123,
            "step": "deleted",
            "file_id": 456,
            "release_title": "Old.Release",
            "alternative": {"guid": "alt-guid", "indexerId": 3, "title": "Alt.ENG.PT-BR"},
        })
        result = await resume_pending_job()

    assert result["action"] == "resumed"
    radarr.set_movie_monitored.assert_awaited_with(123, True)
    radarr.grab_release.assert_awaited_once_with("alt-guid", 3)
    radarr.search_movie.assert_not_called()
    assert load_pending_job(temp_config_dir) is None


@pytest.mark.asyncio
async def test_resume_does_not_grab_twice_when_already_queued(temp_config_dir):
    radarr = AsyncMock()
    radarr.get_movie.return_value = {"id": 123, "hasFile": False, "monitored": False}
    radarr.get_queue.return_value = [{"movieId": 123}]
    radarr.get_history.return_value = []
    radarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.RadarrClient", return_value=radarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "movie",
            "item_id": 123,
            "step": "before_grab",
            "alternative": {"guid": "alt-guid", "indexerId": 3, "title": "Alt.ENG.PT-BR"},
        })
        result = await resume_pending_job()
        again = await resume_pending_job()

    assert result["reason"] == "replacement_already_grabbed"
    assert again is None
    radarr.grab_release.assert_not_called()
    radarr.search_movie.assert_not_called()


@pytest.mark.asyncio
async def test_resume_does_not_grab_twice_when_history_has_alternative(temp_config_dir):
    radarr = AsyncMock()
    radarr.get_movie.return_value = {"id": 123, "hasFile": False, "monitored": True}
    radarr.get_queue.return_value = []
    radarr.get_history.return_value = [{
        "sourceTitle": "Alt.ENG.PT-BR",
        "date": "2026-12-29T03:00:00Z",
    }]
    radarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.RadarrClient", return_value=radarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "movie",
            "item_id": 123,
            "step": "before_grab",
            "started_at": "2026-12-29T02:59:00Z",
            "alternative": {"guid": "alt-guid", "indexerId": 3, "title": "Alt.ENG.PT-BR"},
        })
        result = await resume_pending_job()

    assert result["reason"] == "replacement_already_grabbed"
    radarr.grab_release.assert_not_called()


@pytest.mark.asyncio
async def test_old_lama_grab_does_not_clear_pending_job(temp_config_dir):
    radarr = AsyncMock()
    radarr.get_movie.return_value = {"id": 123, "hasFile": False, "monitored": False}
    radarr.get_queue.side_effect = [[], [{"movieId": 123}]]
    radarr.get_history.return_value = [{
        "sourceTitle": "Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA",
        "date": "2026-12-01T00:00:00Z",
    }]
    radarr.grab_release.return_value = {}
    radarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.RadarrClient", return_value=radarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "movie",
            "item_id": 123,
            "step": "deleted",
            "started_at": "2026-12-29T03:00:00Z",
            "alternative": {
                "guid": "lama-guid",
                "indexerId": 8,
                "title": "Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA",
            },
        })
        result = await resume_pending_job()

    assert result["action"] == "resumed"
    radarr.grab_release.assert_awaited_once_with("lama-guid", 8)
    assert load_pending_job(temp_config_dir) is None


@pytest.mark.asyncio
async def test_history_without_job_timestamp_does_not_skip_grab(temp_config_dir):
    radarr = AsyncMock()
    radarr.get_movie.return_value = {"id": 123, "hasFile": False, "monitored": True}
    radarr.get_queue.side_effect = [[], [{"movieId": 123}]]
    radarr.get_history.return_value = [{"sourceTitle": "Alt.ENG.PT-BR"}]
    radarr.grab_release.return_value = {}
    radarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.RadarrClient", return_value=radarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "movie",
            "item_id": 123,
            "step": "deleted",
            "alternative": {"guid": "alt-guid", "indexerId": 3, "title": "Alt.ENG.PT-BR"},
        })
        result = await resume_pending_job()

    assert result["grabbed"] is True
    radarr.grab_release.assert_awaited_once_with("alt-guid", 3)


@pytest.mark.asyncio
async def test_failed_direct_grab_tries_other_qualified_release(temp_config_dir):
    from src.processor import _reject_radarr_release

    radarr = AsyncMock()
    radarr.find_grab_history_id.return_value = 999
    radarr.get_movie.return_value = {"id": 123, "monitored": True}
    radarr.get_queue.return_value = [{"movieId": 123}]
    radarr.get_releases.return_value = [
        {
            "title": "Alt.One.ENG.PT-BR",
            "guid": "one-guid",
            "indexerId": 3,
            "approved": True,
            "rejections": [],
        },
        {
            "title": "Alt.Two.ENG.PT-BR",
            "guid": "two-guid",
            "indexerId": 4,
            "approved": True,
            "rejections": [],
        },
    ]
    radarr.get_blocklist.return_value = []

    async def grab(guid, indexer_id):
        if guid == "one-guid":
            raise RuntimeError("indexer refused")
        return {}

    radarr.grab_release.side_effect = grab

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        result = await _reject_radarr_release(
            radarr,
            123,
            456,
            "abc123",
            "Current.Release",
            {"guid": "one-guid", "indexerId": 3, "title": "Alt.One.ENG.PT-BR"},
            {"en": None, "pt-BR": None},
            [],
        )

    assert result["grabbed"] is True
    assert result["alternative"]["guid"] == "two-guid"
    radarr.search_movie.assert_not_called()
    assert load_pending_job(temp_config_dir) is None


@pytest.mark.asyncio
async def test_restart_after_radarr_deletion_grabs_again(temp_config_dir):
    radarr = AsyncMock()
    radarr.get_movie.return_value = {"id": 123, "hasFile": False, "monitored": False}
    radarr.get_queue.side_effect = [[], [{"movieId": 123}]]
    radarr.get_history.return_value = []
    radarr.grab_release.return_value = {}
    radarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.RadarrClient", return_value=radarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "movie",
            "item_id": 123,
            "step": "deleted",
            "started_at": "2026-12-29T03:00:00Z",
            "alternative": {"guid": "alt-guid", "indexerId": 3, "title": "Alt.ENG.PT-BR"},
        })
        result = await resume_pending_job()

    assert result["grabbed"] is True
    radarr.set_movie_monitored.assert_awaited_with(123, True)
    radarr.search_movie.assert_not_called()


@pytest.mark.asyncio
async def test_restart_after_sonarr_deletion_grabs_again(temp_config_dir):
    sonarr = AsyncMock()
    sonarr.get_episode.return_value = {"id": 200, "hasFile": False, "monitored": False}
    sonarr.get_queue.side_effect = [[], [{"episodeId": 200}]]
    sonarr.get_history.return_value = [{
        "sourceTitle": "Alt.Episode.ENG.PT-BR",
        "date": "2026-11-01T00:00:00Z",
    }]
    sonarr.grab_release.return_value = {}
    sonarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "episode",
            "item_id": 200,
            "episode_ids": [200],
            "step": "deleted",
            "started_at": "2026-12-29T03:00:00Z",
            "alternative": {"guid": "ep-guid", "indexerId": 4, "title": "Alt.Episode.ENG.PT-BR"},
        })
        result = await resume_pending_job()

    assert result["grabbed"] is True
    sonarr.grab_release.assert_awaited_once_with("ep-guid", 4)
    sonarr.search_episode.assert_not_called()


@pytest.mark.asyncio
async def test_resume_sonarr_after_delete(temp_config_dir):
    sonarr = AsyncMock()
    sonarr.get_episode.return_value = {"id": 200, "hasFile": False, "monitored": False}
    sonarr.get_queue.side_effect = [[], [{"episodeId": 200}]]
    sonarr.get_history.return_value = [{"sourceTitle": "Old.Episode"}]
    sonarr.grab_release.return_value = {}
    sonarr.close = AsyncMock()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": "episode",
            "item_id": 200,
            "episode_ids": [200],
            "step": "deleted",
            "alternative": {"guid": "ep-guid", "indexerId": 4, "title": "Alt.Episode.ENG.PT-BR"},
        })
        result = await resume_pending_job()

    assert result["action"] == "resumed"
    sonarr.set_episodes_monitored.assert_awaited_with([200], True)
    sonarr.grab_release.assert_awaited_once_with("ep-guid", 4)
    assert load_pending_job(temp_config_dir) is None


@pytest.mark.asyncio
async def test_shutdown_stops_accepting_webhooks(temp_config_dir, radarr_download_event):
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.process_event", new_callable=AsyncMock):
        app = create_app()
        async with TestClient(TestServer(app)) as client:
            from src.processor import event_queue
            event_queue.stop_accepting()
            resp = await client.post("/webhook", json=radarr_download_event)
            assert resp.status == 503
            assert load_webhook_queue(temp_config_dir) == []


def test_sigterm_exits_cleanly_while_idle(temp_config_dir):
    port = _free_port()
    env = os.environ.copy()
    env.update({
        "CONFIG_PATH": temp_config_dir,
        "DRY_RUN": "true",
        "PORT": str(port),
        "HOST": "127.0.0.1",
        "RADARR_API_KEY": "x",
        "SONARR_API_KEY": "x",
        "BAZARR_API_KEY": "x",
        "PYTHONUNBUFFERED": "1",
    })
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    proc = subprocess.Popen(
        [sys.executable, "-m", "src"],
        cwd=repo_root,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.time() + 8
        healthy = False
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    healthy = True
                    break
            except OSError:
                if proc.poll() is not None:
                    break
                time.sleep(0.05)
        assert healthy, proc.stdout.read().decode() if proc.stdout else "server did not start"
        started = time.time()
        proc.send_signal(signal.SIGTERM)
        try:
            code = proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2)
            output = proc.stdout.read().decode() if proc.stdout else ""
            pytest.fail(f"process did not exit within 10s after SIGTERM\n{output}")
        elapsed = time.time() - started
        assert code == 0
        assert elapsed < 10
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2)
