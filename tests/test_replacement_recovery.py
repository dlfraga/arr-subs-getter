"""Grab-first replacement recovery for Radarr and Sonarr."""

import asyncio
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
    client.get_episodes_by_file_id.return_value = [{"id": 200, "episodeFileId": 300}]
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


@pytest.mark.asyncio
async def test_multi_episode_file_is_kept_before_grab(temp_config_dir):
    client = _sonarr()
    client.get_episodes_by_file_id.return_value = [
        {"id": 200, "episodeFileId": 300},
        {"id": 201, "episodeFileId": 300},
    ]
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
        result = await _reject_sonarr_release(
            client, 200, 300, "old-dl", "Current", [200, 201], _alt("Alt.Episode.ENG.PT-BR", "ep-guid", 4)
        )
    assert result["kept"] is True
    assert result["reason"] == "keep_multi_episode_file"
    client.grab_release.assert_not_called()
    client.delete_episode_file.assert_not_called()


@pytest.mark.asyncio
async def test_unknown_episode_file_coverage_is_kept(temp_config_dir):
    client = _sonarr()
    client.get_episodes_by_file_id.side_effect = RuntimeError("sonarr unavailable")
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
        result = await _reject_sonarr_release(
            client, 200, 300, "old-dl", "Current", [200], _alt("Alt.Episode.ENG.PT-BR", "ep-guid", 4)
        )
    assert result["reason"] == "keep_multi_episode_file"
    client.grab_release.assert_not_called()
    client.delete_episode_file.assert_not_called()


@pytest.mark.asyncio
async def test_single_episode_file_from_season_pack_can_be_replaced(temp_config_dir):
    client = _sonarr()
    queued = {"on": False}

    async def grab(*args, **kwargs):
        queued["on"] = True
        return {}

    async def queue():
        if not queued["on"]:
            return []
        return [{"episodeId": 200, "title": "Alt.Episode.ENG.PT-BR", "downloadId": "ep-dl"}]

    client.grab_release.side_effect = grab
    client.get_queue.side_effect = queue
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("asyncio.sleep", new_callable=AsyncMock):
        result = await _reject_sonarr_release(
            client, 200, 300, "old-dl", "Current", [200], _alt("Alt.Episode.ENG.PT-BR", "ep-guid", 4)
        )
    assert result["grabbed"] is True
    client.delete_episode_file.assert_awaited_with(300)


@pytest.mark.asyncio
async def test_multi_episode_file_is_rechecked_before_delete(temp_config_dir):
    client = _sonarr()
    client.get_episodes_by_file_id.side_effect = [
        [{"id": 200, "episodeFileId": 300}],
        [{"id": 200, "episodeFileId": 300}, {"id": 201, "episodeFileId": 300}],
    ]
    queued = {"on": False}

    async def grab(*args, **kwargs):
        queued["on"] = True
        return {}

    async def queue():
        if not queued["on"]:
            return []
        return [{"episodeId": 200, "title": "Alt.Episode.ENG.PT-BR", "downloadId": "ep-dl"}]

    client.grab_release.side_effect = grab
    client.get_queue.side_effect = queue
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        result = await _reject_sonarr_release(
            client, 200, 300, "old-dl", "Current", [200], _alt("Alt.Episode.ENG.PT-BR", "ep-guid", 4)
        )
    assert result["reason"] == "keep_multi_episode_file"
    client.delete_episode_file.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_pending_job_is_not_skipped_when_unmonitored(temp_config_dir, app):
    if app == "radarr":
        from src.processor import process_radarr_event
        event = {
            "source": "radarr",
            "movie": {"id": 123, "title": "Test Movie", "tags": []},
            "movieFile": {"id": 456, "path": "/movies/Test.Movie.mkv", "mediaInfo": {"subtitles": "eng / pob"}},
            "release": {"releaseTitle": "Test.Movie"},
        }
        client = _radarr()
        client.get_movie.return_value = {
            "id": 123, "title": "Test Movie", "monitored": False, "hasFile": True, "movieFileId": 999, "tags": [],
        }
        client.get_tag_labels.return_value = []
        media, item_id = "movie", 123
        patch_client = "src.processor.RadarrClient"
        runner = process_radarr_event
    else:
        from src.processor import process_sonarr_event
        event = {
            "source": "sonarr",
            "series": {"id": 100, "title": "Test Series", "seriesType": "standard", "tags": []},
            "episodes": [{"id": 200, "seasonNumber": 1, "episodeNumber": 5}],
            "episodeFile": {"id": 300, "path": "/tv/ep.mkv", "mediaInfo": {"subtitles": "eng / pob"}},
            "release": {"releaseTitle": "Test.Series.S01E05"},
        }
        client = _sonarr()
        client.get_series.return_value = {"id": 100, "title": "Test Series", "seriesType": "standard", "tags": []}
        client.get_tag_labels.return_value = []
        client.get_episode.return_value = {
            "id": 200, "monitored": False, "hasFile": True, "episodeFileId": 999,
        }
        media, item_id = "episode", 200
        patch_client = "src.processor.SonarrClient"
        runner = process_sonarr_event
    bazarr = AsyncMock()
    bazarr.close = AsyncMock()
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir, "BAZARR_SYNC_WAIT_SECONDS": "0"}), \
         patch(patch_client, return_value=client), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
        save_pending_job({
            "media_type": media,
            "item_id": item_id,
            "step": "watching",
            "file_id": 456 if app == "radarr" else 300,
            "alternative": _alt(),
        })
        await runner(event)
    reasons = [call.args[0].get("reason") for call in mock_log.call_args_list]
    assert "unmonitored" not in reasons
    if app == "radarr":
        client.set_movie_monitored.assert_awaited_with(123, True)
    else:
        client.set_episodes_monitored.assert_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_watching_job_times_out_only_when_not_queued(temp_config_dir, app):
    title = "Alt.ENG.PT-BR" if app == "radarr" else "Alt.Episode.ENG.PT-BR"
    if app == "radarr":
        client = _radarr()
        client.get_movie.return_value = {"id": 123, "monitored": True, "hasFile": False}
        media, item_id = "movie", 123
        patch_target = "src.processor.RadarrClient"
        queued_item = {"movieId": 123, "title": title, "downloadId": "new-dl"}
    else:
        client = _sonarr()
        client.get_episode.return_value = {"id": 200, "monitored": True, "hasFile": False}
        media, item_id = "episode", 200
        patch_target = "src.processor.SonarrClient"
        queued_item = {"episodeId": 200, "title": title, "downloadId": "new-dl"}
    client.get_history.return_value = [{
        "id": 9, "eventType": "grabbed", "sourceTitle": title, "downloadId": "new-dl",
    }]
    client.get_queue.return_value = []
    client.get_releases.return_value = []
    job = {
        "media_type": media,
        "item_id": item_id,
        "episode_ids": [200],
        "step": "watching",
        "file_id": 456,
        "known_history_ids": [1],
        "replacement_download_id": "new-dl",
        "alternative": _alt(title),
        "absent_since": "2020-01-01T00:00:00+00:00",
        "coverage": {},
        "providers": [],
    }
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch(patch_target, return_value=client), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job(job)
        result = await resume_pending_job()
    assert result["action"] == "unresolved"

    client.get_queue.return_value = [queued_item]
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch(patch_target, return_value=client), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({**job, "absent_since": "2020-01-01T00:00:00+00:00", "unresolved": False, "step": "watching"})
        result = await resume_pending_job()
    assert result["reason"] == "replacement_downloading"
    assert load_pending_job(temp_config_dir, media, item_id)["step"] == "watching"


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_successful_unconfirmed_post_does_not_grab_another_release(temp_config_dir, app):
    client = _radarr() if app == "radarr" else _sonarr()
    title = "Alt.ENG.PT-BR" if app == "radarr" else "Alt.Episode.ENG.PT-BR"
    client.get_releases.return_value = [{
        "title": "Other.ENG.PT-BR",
        "guid": "other-guid",
        "indexerId": 8,
        "approved": True,
        "rejections": [],
    }]
    grabs = []

    async def grab(guid, indexer_id):
        grabs.append(guid)
        return {}

    client.grab_release.side_effect = grab
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("asyncio.sleep", new_callable=AsyncMock):
        if app == "radarr":
            result = await _reject_radarr_release(client, 123, 456, "old-dl", "Current", _alt(title))
            client.delete_movie_file.assert_not_called()
        else:
            result = await _reject_sonarr_release(
                client, 200, 300, "old-dl", "Current", [200], _alt(title, "ep-guid", 4)
            )
            client.delete_episode_file.assert_not_called()
    assert result["kept"] is True
    assert "other-guid" not in grabs
    assert grabs
    assert load_pending_jobs(temp_config_dir) == {}


@pytest.mark.asyncio
async def test_grab_confirmation_wait_stops_on_sigterm(temp_config_dir):
    from src.processor import event_queue

    client = _radarr()
    client.grab_release.return_value = {}
    event_queue._stop_event = asyncio.Event()

    async def stop_soon(*args, **kwargs):
        event_queue._stop_event.set()

    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch("src.processor._sleep_or_stop", side_effect=stop_soon):
        result = await _reject_radarr_release(client, 123, 456, "old-dl", "Current", _alt())
    event_queue._stop_event = None
    assert result["kept"] is True
    client.delete_movie_file.assert_not_called()
    assert client.grab_release.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("app", ["radarr", "sonarr"])
async def test_watching_without_original_file_id_clears_after_import(temp_config_dir, app):
    title = "Alt.ENG.PT-BR" if app == "radarr" else "Alt.Episode.ENG.PT-BR"
    if app == "radarr":
        client = _radarr()
        client.get_movie.return_value = {"id": 123, "monitored": True, "hasFile": True, "movieFileId": 999}
        media, item_id = "movie", 123
        patch_target = "src.processor.RadarrClient"
    else:
        client = _sonarr()
        client.get_episode.return_value = {"id": 200, "monitored": True, "hasFile": True, "episodeFileId": 999}
        media, item_id = "episode", 200
        patch_target = "src.processor.SonarrClient"
    client.get_queue.return_value = []
    client.get_history.return_value = [{
        "id": 12,
        "eventType": "downloadFolderImported",
        "sourceTitle": title,
        "downloadId": "new-dl",
    }]
    with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}), \
         patch(patch_target, return_value=client), \
         patch("src.processor.log_decision", new_callable=AsyncMock):
        save_pending_job({
            "media_type": media,
            "item_id": item_id,
            "step": "watching",
            "file_id": None,
            "known_history_ids": [1],
            "replacement_download_id": "new-dl",
            "alternative": _alt(title),
        })
        result = await resume_pending_job()
    assert result["reason"] == "file_present"
    assert load_pending_job(temp_config_dir, media, item_id) is None

