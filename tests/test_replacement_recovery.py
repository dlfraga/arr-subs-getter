"""Grab-first replacement recovery for Radarr and Sonarr."""

import json
import os
from unittest.mock import AsyncMock, patch

import pytest

from src.journal import load_pending_job, load_pending_jobs, pending_job_path, save_pending_job
from src.processor import _reject_radarr_release, _reject_sonarr_release, resume_pending_job


def _radarr():
    client = AsyncMock()
    client.get_movie.return_value = {
        "id": 123, "monitored": True, "hasFile": True, "movieFileId": 456,
    }
    client.get_history.return_value = []
    client.get_queue.return_value = []
    client.get_releases.return_value = []
    client.get_blocklist.return_value = []
    client.close = AsyncMock()
    return client


def _sonarr():
    client = AsyncMock()
    client.get_episode.return_value = {
        "id": 200, "monitored": True, "hasFile": True, "episodeFileId": 300,
    }
    client.get_history.return_value = []
    client.get_queue.return_value = []
    client.get_releases.return_value = []
    client.get_blocklist.return_value = []
    client.close = AsyncMock()
    return client


def _alt(title="Alt.ENG.PT-BR", guid="alt-guid", indexer=3):
    return {"guid": guid, "indexerId": indexer, "title": title}


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_grab_failure_keeps_current_file(temp_config_dir, app):
    client = _radarr() if app == "radarr" else _sonarr()
    client.grab_release.side_effect = RuntimeError("indexer refused")
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("asyncio.sleep", new_callable=AsyncMock):
        if app == "radarr":
            result = await _reject_radarr_release(
                client, 123, 456, "old-dl", "Current.Release", _alt()
            )
            client.delete_movie_file.assert_not_called()
        else:
            result = await _reject_sonarr_release(
                client, 200, 300, "old-dl", "Current.Episode", [200], _alt("Alt.Episode.ENG.PT-BR", "ep-guid", 4)
            )
            client.delete_episode_file.assert_not_called()
    assert result["kept"] is True
    assert load_pending_jobs(temp_config_dir) == {}
    client.mark_failed.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_failed_download_after_delete_is_not_treated_as_success(temp_config_dir, app):
    if app == "radarr":
        client = _radarr()
        client.get_movie.return_value = {"id": 123, "monitored": True, "hasFile": False}
        item_id, media = 123, "movie"
        title = "Alt.ENG.PT-BR"
    else:
        client = _sonarr()
        client.get_episode.return_value = {"id": 200, "monitored": True, "hasFile": False}
        item_id, media = 200, "episode"
        title = "Alt.Episode.ENG.PT-BR"
    client.get_history.return_value = [
        {"id": 20, "eventType": "grabbed", "sourceTitle": title, "downloadId": "new-dl"},
        {"id": 21, "eventType": "downloadFailed", "sourceTitle": title, "downloadId": "new-dl"},
    ]
    client.get_releases.return_value = []
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor.RadarrClient", return_value=client), \
         patch("src.processor.SonarrClient", return_value=client), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": media,
            "item_id": item_id,
            "episode_ids": [200],
            "step": "watching",
            "file_id": 456,
            "known_history_ids": [1],
            "replacement_download_id": "new-dl",
            "alternative": _alt(title),
            "release_title": "Current.Release",
            "coverage": {},
            "providers": [],
        })
        result = await resume_pending_job()

    assert result["action"] == "unresolved"
    assert result["reason"] == "replacement_download_failed"
    pending = load_pending_job(temp_config_dir, media, item_id)
    assert pending["unresolved"] is True
    assert pending["step"] == "unresolved"
    client.grab_release.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_failed_download_tries_another_qualified_release(temp_config_dir, app):
    failed_title = "Alt.ENG.PT-BR" if app == "radarr" else "Alt.Episode.ENG.PT-BR"
    next_title = "Next.ENG.PT-BR" if app == "radarr" else "Next.Episode.ENG.PT-BR"
    if app == "radarr":
        client = _radarr()
        client.get_movie.return_value = {"id": 123, "monitored": True, "hasFile": False}
        media, item_id = "movie", 123
        queue_item = {"movieId": 123, "title": next_title, "downloadId": "next-dl"}
        patch_target = "src.processor.RadarrClient"
    else:
        client = _sonarr()
        client.get_episode.return_value = {"id": 200, "monitored": True, "hasFile": False}
        media, item_id = "episode", 200
        queue_item = {"episodeId": 200, "title": next_title, "downloadId": "next-dl"}
        patch_target = "src.processor.SonarrClient"
    client.get_history.return_value = [
        {"id": 20, "eventType": "grabbed", "sourceTitle": failed_title, "downloadId": "new-dl"},
        {"id": 21, "eventType": "downloadFailed", "sourceTitle": failed_title, "downloadId": "new-dl"},
    ]
    client.get_releases.return_value = [{
        "title": next_title,
        "guid": "next-guid",
        "indexerId": 5,
        "approved": True,
        "rejections": [],
    }]
    queued = {"on": False}

    async def grab(guid, indexer_id):
        queued["on"] = True
        return {}

    async def queue():
        return [queue_item] if queued["on"] else []

    client.grab_release.side_effect = grab
    client.get_queue.side_effect = queue
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch(patch_target, return_value=client), \
         patch("src.processor.log_decision", new_callable=AsyncMock), \
         patch("asyncio.sleep", new_callable=AsyncMock):
        save_pending_job({
            "media_type": media,
            "item_id": item_id,
            "episode_ids": [200],
            "step": "watching",
            "known_history_ids": [1],
            "replacement_download_id": "new-dl",
            "alternative": _alt(failed_title),
            "tried_guids": ["alt-guid"],
            "release_title": "Current.Release",
            "coverage": {"en": None, "pt-BR": None},
            "providers": [],
        })
        result = await resume_pending_job()

    assert result["grabbed"] is True
    client.grab_release.assert_awaited_with("next-guid", 5)
    pending = load_pending_job(temp_config_dir, media, item_id)
    assert pending["alternative"]["guid"] == "next-guid"
    assert pending["step"] == "watching"


@pytest.mark.asyncio
async def test_two_unresolved_jobs_are_both_kept(temp_config_dir):
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
        save_pending_job({
            "media_type": "movie",
            "item_id": 123,
            "step": "unresolved",
            "unresolved": True,
            "last_error": "movie missing",
        })
        save_pending_job({
            "media_type": "episode",
            "item_id": 200,
            "step": "unresolved",
            "unresolved": True,
            "last_error": "episode missing",
        })
        jobs = load_pending_jobs(temp_config_dir)
    assert set(jobs) == {"movie:123", "episode:200"}


@pytest.mark.asyncio
async def test_legacy_single_job_file_is_migrated(temp_config_dir):
    legacy = {
        "media_type": "movie",
        "item_id": 123,
        "step": "watching",
        "alternative": _alt(),
    }
    with open(pending_job_path(temp_config_dir), "w") as handle:
        json.dump(legacy, handle)
    jobs = load_pending_jobs(temp_config_dir)
    assert jobs["movie:123"]["step"] == "watching"
    assert not os.path.exists(pending_job_path(temp_config_dir))


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_grab_timeout_that_succeeded_does_not_grab_twice(temp_config_dir, app):
    client = _radarr() if app == "radarr" else _sonarr()
    title = "Alt.ENG.PT-BR" if app == "radarr" else "Alt.Episode.ENG.PT-BR"
    item = {"movieId": 123} if app == "radarr" else {"episodeId": 200}
    calls = {"n": 0}

    async def grab(guid, indexer_id):
        calls["n"] += 1
        client.get_queue.return_value = [{**item, "title": title, "downloadId": "new-dl"}]
        raise TimeoutError("grab timed out")

    client.grab_release.side_effect = grab
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("asyncio.sleep", new_callable=AsyncMock):
        if app == "radarr":
            result = await _reject_radarr_release(client, 123, 456, "old-dl", "Current", _alt(title))
            client.delete_movie_file.assert_awaited_with(456)
        else:
            result = await _reject_sonarr_release(
                client, 200, 300, "old-dl", "Current", [200], _alt(title, "ep-guid", 4)
            )
            client.delete_episode_file.assert_awaited_with(300)
    assert result["grabbed"] is True
    assert calls["n"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("app,step", [
    ("radarr", "before_grab"),
    ("radarr", "grabbed"),
    ("radarr", "before_delete"),
    ("radarr", "watching"),
    ("sonarr", "before_grab"),
    ("sonarr", "grabbed"),
    ("sonarr", "before_delete"),
    ("sonarr", "watching"),
])
async def test_restart_at_each_step_does_not_grab_twice(temp_config_dir, app, step):
    title = "Alt.ENG.PT-BR" if app == "radarr" else "Alt.Episode.ENG.PT-BR"
    if app == "radarr":
        client = _radarr()
        client.get_queue.return_value = [{"movieId": 123, "title": title, "downloadId": "new-dl"}]
        media, item_id, file_id = "movie", 123, 456
        patch_target = "src.processor.RadarrClient"
    else:
        client = _sonarr()
        client.get_queue.return_value = [{"episodeId": 200, "title": title, "downloadId": "new-dl"}]
        media, item_id, file_id = "episode", 200, 300
        patch_target = "src.processor.SonarrClient"
    client.get_history.return_value = [{
        "id": 9, "eventType": "grabbed", "sourceTitle": title, "downloadId": "new-dl",
    }]
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch(patch_target, return_value=client), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": media,
            "item_id": item_id,
            "episode_ids": [200],
            "step": step,
            "file_id": file_id,
            "known_history_ids": [1],
            "alternative": _alt(title),
        })
        await resume_pending_job()

    client.grab_release.assert_not_called()
    if step in {"before_grab", "grabbed", "before_delete"}:
        if app == "radarr":
            client.delete_movie_file.assert_awaited_with(file_id)
        else:
            client.delete_episode_file.assert_awaited_with(file_id)
    pending = load_pending_job(temp_config_dir, media, item_id)
    assert pending is not None
    assert pending["step"] == "watching"


@pytest.mark.asyncio
async def test_earlier_grab_of_same_title_is_ignored(temp_config_dir):
    client = _radarr()
    client.get_history.return_value = [{
        "id": 5,
        "eventType": "grabbed",
        "sourceTitle": "Alt.ENG.PT-BR",
        "downloadId": "old-alt",
    }]
    client.grab_release.side_effect = RuntimeError("not grabbed")
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("asyncio.sleep", new_callable=AsyncMock):
        result = await _reject_radarr_release(
            client, 123, 456, "old-dl", "Current", _alt()
        )
    assert result["kept"] is True
    client.delete_movie_file.assert_not_called()


@pytest.mark.asyncio
async def test_status_lists_every_pending_job(temp_config_dir):
    from aiohttp.test_utils import TestClient, TestServer
    from src.server import create_app

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
        app = create_app()
        async with TestClient(TestServer(app)) as client:
            save_pending_job({"media_type": "movie", "item_id": 1, "step": "watching"})
            save_pending_job({"media_type": "episode", "item_id": 2, "step": "watching"})
            resp = await client.get("/status")
            data = await resp.json()
    ids = {(job["media_type"], job["item_id"]) for job in data["pending_replacements"]}
    assert ids == {("movie", 1), ("episode", 2)}
    assert len(data["pending_replacement"]) == 2
