"""Season pack grouping and replacement."""

import os
from unittest.mock import AsyncMock, patch

import pytest

from src.journal import load_pending_jobs, save_pending_job
from src.processor import process_sonarr_event, resume_pending_job
from src.season_pack import advance_season_packs, pack_item_id


PACK_TITLE = "Test.Series.S01.1080p.WEB.x264-KARIA"
ALT_TITLE = "Test.Series.S01.1080p.WEB.x264-CAMO"


def _env(temp_config_dir, **extra):
    env = {
        "CONFIG_PATH": temp_config_dir,
        "DRY_RUN": "false",
        "BAZARR_SYNC_WAIT_SECONDS": "0",
        "BAZARR_SEARCH_INTERVAL_SECONDS": "0",
        "PACK_QUIET_SECONDS": "0",
        "PACK_MAX_WAIT_SECONDS": "600",
        "MAX_RETRIES": "2",
        "REQUIRED_LANGUAGES": "en,pt-BR",
        "REQUIRE_ALL_LANGUAGES": "true",
    }
    env.update(extra)
    return env


def _event(episode_id, episode_number, file_id, download_id="pack-dl", title=PACK_TITLE, series_type="standard"):
    return {
        "eventType": "Download",
        "source": "sonarr",
        "series": {"id": 100, "title": "Test Series", "seriesType": series_type, "tags": []},
        "episodes": [{
            "id": episode_id,
            "seasonNumber": 1,
            "episodeNumber": episode_number,
            "title": f"Episode {episode_number}",
        }],
        "episodeFile": {
            "id": file_id,
            "path": f"/tv/Test Series/Season 01/ep{episode_number}.mkv",
            "sceneName": title,
            "mediaInfo": {"audioLanguages": "English", "subtitles": ""},
        },
        "release": {"releaseTitle": title},
        "downloadId": download_id,
    }


def _provider_rows(language, release):
    return [{
        "provider": "opensubtitles",
        "language": language,
        "score": 40,
        "forced": "False",
        "release_info": [release],
    }]


class FakeSonarr:
    def __init__(self):
        self.episodes = {}
        self.files = {}
        self.history = []
        self.queue = []
        self.season_releases = []
        self.episode_releases = []
        self.manual = []
        self.deleted = []
        self.grabs = []
        self.commands = []
        self.monitored = []
        self.blocklist = []

    def add_episode(self, episode_id, file_id, episode_number):
        self.episodes[episode_id] = {
            "id": episode_id,
            "monitored": True,
            "hasFile": True,
            "episodeFileId": file_id,
            "seasonNumber": 1,
            "episodeNumber": episode_number,
        }
        self.files[file_id] = [episode_id]

    async def get_series(self, series_id):
        return {"id": series_id, "title": "Test Series", "seriesType": "standard", "tags": []}

    async def get_tag_labels(self, tag_ids):
        return []

    async def get_episode(self, episode_id):
        return dict(self.episodes[episode_id])

    async def get_episodes_by_file_id(self, file_id):
        return [{"id": episode_id, "episodeFileId": file_id} for episode_id in self.files.get(file_id, [])]

    async def get_history_by_download_id(self, download_id):
        return [row for row in self.history if row.get("downloadId") == download_id]

    async def get_history(self, episode_id, event_type="grabbed"):
        return []

    async def get_queue(self):
        return list(self.queue)

    async def get_season_releases(self, series_id, season_number):
        return list(self.season_releases)

    async def get_releases(self, episode_id):
        return list(self.episode_releases)

    async def get_blocklist(self):
        return list(self.blocklist)

    async def grab_release(self, guid, indexer_id):
        self.grabs.append((guid, indexer_id))
        return {}

    async def delete_episode_file(self, file_id):
        self.deleted.append(file_id)
        for episode_id in list(self.files.get(file_id, [])):
            self.episodes[episode_id]["hasFile"] = False
            self.episodes[episode_id]["episodeFileId"] = 0
            self.episodes[episode_id]["monitored"] = False
        self.files.pop(file_id, None)

    async def set_episodes_monitored(self, episode_ids, monitored=True):
        self.monitored.append((list(episode_ids), monitored))
        for episode_id in episode_ids:
            if episode_id in self.episodes:
                self.episodes[episode_id]["monitored"] = monitored

    async def get_manual_import(self, download_id):
        return list(self.manual)

    async def run_command(self, name, **payload):
        self.commands.append(name)
        return {}

    async def mark_failed(self, grab_history_id):
        raise AssertionError("pack replacement must not mark a download failed")

    async def close(self):
        return None


def _bazarr(rows_by_episode):
    bazarr = AsyncMock()
    bazarr.sync_series = AsyncMock()
    bazarr.close = AsyncMock()

    async def find(sonarr_episode_id, sonarr_series_id=None):
        return {"id": sonarr_episode_id, "sonarrEpisodeId": sonarr_episode_id}

    async def providers(internal_id):
        return list(rows_by_episode.get(internal_id, []))

    bazarr.get_episode_by_sonarr_id.side_effect = find
    bazarr.get_episode_providers.side_effect = providers
    return bazarr


def _patches(sonarr, bazarr):
    return (
        patch("src.processor.SonarrClient", return_value=sonarr),
        patch("src.season_pack.SonarrClient", return_value=sonarr),
        patch("src.processor.BazarrClient", return_value=bazarr),
        patch("src.season_pack.BazarrClient", return_value=bazarr),
        patch("asyncio.sleep", new_callable=AsyncMock),
        patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])),
        patch("src.season_pack.config", wraps=__import__("src.config", fromlist=["config"]).config),
    )


async def _import_pack(sonarr, episodes):
    for episode_id, number, file_id in episodes:
        sonarr.add_episode(episode_id, file_id, number)
        sonarr.history.append({
            "episodeId": episode_id,
            "downloadId": "pack-dl",
            "eventType": "grabbed",
            "sourceTitle": PACK_TITLE,
        })
    for episode_id, number, file_id in episodes:
        await process_sonarr_event(_event(episode_id, number, file_id))


def _camo_release():
    return {
        "guid": "camo-guid",
        "indexerId": 7,
        "title": ALT_TITLE,
        "fullSeason": True,
        "approved": True,
        "episodeNumbers": [],
        "rejections": [],
    }


@pytest.mark.asyncio
async def test_pack_swap_grabs_once_and_deletes_after_download(temp_config_dir):
    sonarr = FakeSonarr()
    rows = {}
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    for episode_id, _, _ in episodes:
        rows[episode_id] = _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        )
    sonarr.season_releases = [_camo_release()]
    bazarr = _bazarr(rows)

    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])), \
         patch("src.season_pack._inspect_media", create=True):
        await _import_pack(sonarr, episodes)
        assert sonarr.deleted == []
        assert sonarr.grabs == []
        job = load_pending_jobs(temp_config_dir)[f"season_pack:{pack_item_id(100, 1)}"]
        assert job["step"] == "collecting"
        assert len(job["episodes"]) == 3

        await advance_season_packs()
        assert sonarr.grabs == [("camo-guid", 7)]
        assert sonarr.deleted == []

        sonarr.queue = [{
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "status": "downloading",
            "trackedDownloadState": "downloading",
            "sizeleft": 100,
        }]
        await advance_season_packs()
        assert sonarr.deleted == []

        sonarr.queue = [{
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "status": "completed",
            "trackedDownloadState": "importPending",
            "sizeleft": 0,
        }]
        sonarr.manual = [
            {
                "path": f"/downloads/ep{number}.mkv",
                "episodes": [{"id": episode_id}],
                "quality": {"quality": {"id": 3}},
                "languages": [{"id": 1, "name": "English"}],
                "series": {"id": 100},
            }
            for episode_id, number, _ in episodes
        ]
        await advance_season_packs()
        assert sorted(sonarr.deleted) == [301, 302, 303]
        assert "RefreshMonitoredDownloads" in sonarr.commands
        assert "ProcessMonitoredDownloads" in sonarr.commands
        sonarr.mark_failed  # attribute exists; grab path must not call it

        for episode_id, number, file_id in episodes:
            sonarr.episodes[episode_id]["hasFile"] = True
            sonarr.episodes[episode_id]["episodeFileId"] = file_id + 100
            sonarr.episodes[episode_id]["monitored"] = True
        await advance_season_packs()
        jobs = load_pending_jobs(temp_config_dir)
        assert f"season_pack:{pack_item_id(100, 1)}" not in jobs or jobs[f"season_pack:{pack_item_id(100, 1)}"]["step"] == "collecting"


@pytest.mark.asyncio
async def test_pack_with_few_missing_episodes_uses_single_episode_search(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    rows = {
        201: _provider_rows("en", "x-CAMO") + _provider_rows("pb", "x-CAMO"),
        202: _provider_rows("en", "x-CAMO") + _provider_rows("pb", "x-CAMO"),
        203: [],
    }
    bazarr = _bazarr(rows)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        # Two episodes already covered by Bazarr scores, one missing.
        async def inspect(path, media_info):
            if path.endswith("ep3.mkv"):
                return False, False, []
            return False, True, [
                {"language": "eng", "classified": "en"},
                {"language": "por", "classified": "pt-BR"},
            ]
        with patch("src.processor._inspect_media", side_effect=inspect):
            await advance_season_packs()
        assert sonarr.grabs == []
        assert sonarr.deleted == []


@pytest.mark.asyncio
async def test_no_better_pack_falls_back_without_grabbing(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    rows = {episode_id: [] for episode_id, _, _ in episodes}
    sonarr.season_releases = [{
        "guid": "other",
        "indexerId": 3,
        "title": "Test.Series.S01.1080p.WEB.x264-OTHER",
        "fullSeason": True,
        "approved": True,
        "rejections": [],
    }]
    bazarr = _bazarr(rows)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        await advance_season_packs()
    assert sonarr.grabs == []
    assert sonarr.deleted == []


@pytest.mark.asyncio
async def test_failed_pack_download_keeps_old_files(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    rows = {
        episode_id: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        )
        for episode_id, _, _ in episodes
    }
    sonarr.season_releases = [_camo_release()]
    bazarr = _bazarr(rows)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        await advance_season_packs()
        assert sonarr.grabs
        sonarr.queue = [{
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "status": "failed",
            "trackedDownloadState": "failed",
            "sizeleft": 10,
        }]
        await advance_season_packs()
    assert sonarr.deleted == []
    assert all(sonarr.episodes[episode_id]["hasFile"] for episode_id, _, _ in episodes)


@pytest.mark.asyncio
async def test_partial_pack_deletes_only_episodes_it_contains(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    rows = {
        episode_id: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        )
        for episode_id, _, _ in episodes
    }
    sonarr.season_releases = [_camo_release()]
    bazarr = _bazarr(rows)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        await advance_season_packs()
        sonarr.queue = [{
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "status": "completed",
            "trackedDownloadState": "importBlocked",
            "sizeleft": 0,
        }]
        sonarr.manual = [
            {"path": "/downloads/ep1.mkv", "episodes": [{"id": 201}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}},
            {"path": "/downloads/ep2.mkv", "episodes": [{"id": 202}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}},
        ]
        await advance_season_packs()
    assert sorted(sonarr.deleted) == [301, 302]
    assert sonarr.episodes[203]["hasFile"] is True


@pytest.mark.asyncio
async def test_pack_rejected_when_covered_episode_would_lose_language(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    rows = {
        201: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        ),
        202: _provider_rows("en", "Test.Series.S01E02.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E02.1080p.WEB.x264-CAMO"
        ),
        203: [],
    }
    sonarr.season_releases = [_camo_release()]
    bazarr = _bazarr(rows)

    async def inspect(path, media_info):
        if path.endswith("ep3.mkv"):
            return False, True, [
                {"language": "eng", "classified": "en"},
                {"language": "por", "classified": "pt-BR"},
            ]
        return False, False, []

    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", side_effect=inspect):
        await _import_pack(sonarr, episodes)
        await advance_season_packs()
    assert sonarr.grabs == []
    assert sonarr.deleted == []


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["collecting", "before_grab", "downloading", "deleted", "importing"])
async def test_restart_resumes_pack_step_without_second_grab(temp_config_dir, step):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    for episode_id, number, file_id in episodes:
        sonarr.add_episode(episode_id, file_id, number)
    job = {
        "media_type": "season_pack",
        "item_id": pack_item_id(100, 1),
        "series_id": 100,
        "season_number": 1,
        "series_title": "Test Series",
        "download_id": "pack-dl",
        "release_title": PACK_TITLE,
        "step": step,
        "episodes": {
            str(episode_id): {
                "episode_id": episode_id,
                "season_number": 1,
                "episode_number": number,
                "episode_file_id": file_id,
                "path": f"/tv/ep{number}.mkv",
                "media_info": {},
            }
            for episode_id, number, file_id in episodes
        },
        "alternative": {"guid": "camo-guid", "indexerId": 7, "title": ALT_TITLE},
        "replace_episode_ids": [201, 202],
        "replacement_download_id": "new-dl",
        "deleted_episode_ids": [201, 202] if step in {"deleted", "importing"} else [],
        "download_episode_ids": [201, 202],
        "first_seen_at": "2020-01-01T00:00:00+00:00",
        "last_import_at": "2020-01-01T00:00:00+00:00",
        "grabbed_at": "2020-01-01T00:00:00+00:00",
    }
    if step in {"deleted", "importing"}:
        for episode_id, _, file_id in episodes:
            sonarr.episodes[episode_id]["hasFile"] = False
            sonarr.episodes[episode_id]["episodeFileId"] = 0
    save_pending_job(job, temp_config_dir)
    rows = {
        episode_id: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        )
        for episode_id, _, _ in episodes
    }
    sonarr.season_releases = [_camo_release()]
    sonarr.queue = [{
        "downloadId": "new-dl",
        "title": ALT_TITLE,
        "status": "completed",
        "trackedDownloadState": "importPending",
        "sizeleft": 0,
    }]
    sonarr.manual = [
        {"path": "/downloads/ep1.mkv", "episodes": [{"id": 201}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}},
        {"path": "/downloads/ep2.mkv", "episodes": [{"id": 202}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}},
    ]
    bazarr = _bazarr(rows)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await resume_pending_job()
        await resume_pending_job()
    if step in {"collecting", "before_grab"}:
        assert sonarr.grabs == [("camo-guid", 7)]
    else:
        assert sonarr.grabs == []


@pytest.mark.asyncio
async def test_pack_retry_limit_stops_swap_loop(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    rows = {
        episode_id: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        )
        for episode_id, _, _ in episodes
    }
    sonarr.season_releases = [_camo_release()]
    bazarr = _bazarr(rows)
    with patch.dict(os.environ, _env(temp_config_dir, MAX_RETRIES="1")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        await advance_season_packs()
        assert len(sonarr.grabs) == 1
        # Pretend the replacement imported but still has no subtitles.
        job = load_pending_jobs(temp_config_dir)[f"season_pack:{pack_item_id(100, 1)}"]
        job["step"] = "importing"
        job["replacement_download_id"] = "new-dl"
        job["replace_episode_ids"] = [201, 202]
        job["replacement_imports"] = {
            "201": {"episode_id": 201, "episode_number": 1, "path": "/tv/ep1.mkv", "media_info": {}},
            "202": {"episode_id": 202, "episode_number": 2, "path": "/tv/ep2.mkv", "media_info": {}},
        }
        job["last_replacement_import_at"] = "2020-01-01T00:00:00+00:00"
        for episode_id, _, file_id in episodes:
            sonarr.episodes[episode_id]["hasFile"] = True
            sonarr.episodes[episode_id]["episodeFileId"] = file_id + 50
        save_pending_job(job, temp_config_dir)
        sonarr.season_releases = [{
            "guid": "karia-guid",
            "indexerId": 7,
            "title": PACK_TITLE,
            "fullSeason": True,
            "approved": True,
            "rejections": [],
        }]
        await advance_season_packs()
        await advance_season_packs()
    assert len(sonarr.grabs) == 1


@pytest.mark.asyncio
async def test_anime_pack_is_skipped(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    bazarr = _bazarr({})
    event = _event(201, 1, 301, series_type="anime")
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
        await process_sonarr_event(event)
    assert mock_log.call_args[0][0]["reason"] == "anime_or_excluded_tag"
    assert load_pending_jobs(temp_config_dir) == {}
    assert sonarr.grabs == []
