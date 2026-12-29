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
        self.command_state = {}
        self.next_command_id = 1
        self.import_hold = False
        self.fail_episodes = set()
        self.monitored = []
        self.blocklist = []
        self.history_error = False
        self.manual_calls = 0
        self.command_lookup_error = False
        self.ignored = []
        self.removed = []
        self.next_queue_id = 1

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
        if self.history_error:
            raise RuntimeError("history unavailable")
        return [row for row in self.history if row.get("downloadId") == download_id]

    async def get_history(self, episode_id, event_type="grabbed"):
        rows = [row for row in self.history if row.get("episodeId") == episode_id]
        if event_type:
            rows = [row for row in rows if str(row.get("eventType") or "").lower() == str(event_type).lower()]
        rows = list(reversed(rows))
        rows.sort(key=lambda row: str(row.get("date") or ""), reverse=True)
        return rows

    async def get_queue(self):
        return list(self.queue)

    async def get_season_releases(self, series_id, season_number):
        return list(self.season_releases)

    async def get_releases(self, episode_id):
        return list(self.episode_releases)

    async def search_episode(self, episode_ids):
        raise AssertionError("pack fallback must not start an unrestricted episode search")

    async def get_blocklist(self):
        return list(self.blocklist)

    async def grab_release(self, guid, indexer_id):
        self.grabs.append((guid, indexer_id))
        self.queue.append({
            "id": self.next_queue_id,
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "seriesId": 100,
            "seasonNumber": 1,
            "status": "downloading",
            "trackedDownloadState": "downloading",
            "sizeleft": 100,
            "outputPath": "/downloads/pack",
        })
        self.next_queue_id += 1
        for episode_id in self.episodes:
            self.history.append({
                "id": 1000 + len(self.history),
                "episodeId": episode_id,
                "downloadId": "new-dl",
                "eventType": "grabbed",
                "sourceTitle": ALT_TITLE,
            })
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

    async def get_manual_import(self, download_id, folder=""):
        self.manual_calls += 1
        return list(self.manual)

    async def get_command(self, command_id):
        if self.command_lookup_error:
            raise RuntimeError("command lookup failed")
        return self.command_state.get(int(command_id))

    async def ignore_queue_item(self, queue_id):
        self.ignored.append(queue_id)
        download_ids = {
            row.get("downloadId") for row in self.queue if row.get("id") == queue_id
        }
        self.queue = [
            row for row in self.queue
            if row.get("id") != queue_id and row.get("downloadId") not in download_ids
        ]

    async def remove_queue_item(self, queue_id, blocklist=True, skip_redownload=True, remove_from_client=True):
        self.removed.append({
            "id": queue_id,
            "blocklist": blocklist,
            "skip_redownload": skip_redownload,
            "remove_from_client": remove_from_client,
        })
        download_ids = {
            row.get("downloadId") for row in self.queue if row.get("id") == queue_id
        }
        self.queue = [
            row for row in self.queue
            if row.get("id") != queue_id and row.get("downloadId") not in download_ids
        ]

    async def get_commands(self):
        return [
            command for command in self.command_state.values()
            if str(command.get("status") or "").lower() in {"queued", "started"}
        ]

    async def run_command(self, name, **payload):
        self.commands.append({"name": name, **payload})
        command_id = self.next_command_id
        self.next_command_id += 1
        status = "started" if self.import_hold else "completed"
        command = {"id": command_id, "name": name, "status": status}
        self.command_state[command_id] = command
        if name == "ManualImport" and not self.import_hold:
            for item in payload.get("files") or []:
                for episode_id in item.get("episodeIds") or []:
                    if episode_id in self.fail_episodes:
                        continue
                    episode = self.episodes.get(episode_id)
                    if not episode:
                        continue
                    new_id = int(episode.get("episodeFileId") or 0) + 1000
                    episode["episodeFileId"] = new_id
                    episode["hasFile"] = True
                    self.files[new_id] = [episode_id]
                    self.history.append({
                        "id": 5000 + len(self.history),
                        "episodeId": episode_id,
                        "downloadId": item.get("downloadId") or "new-dl",
                        "eventType": "downloadFolderImported",
                        "sourceTitle": ALT_TITLE,
                    })
        return command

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
            "id": episode_id,
            "episodeId": episode_id,
            "downloadId": "pack-dl",
            "eventType": "grabbed",
            "sourceTitle": PACK_TITLE,
        })
        sonarr.history.append({
            "id": episode_id + 500,
            "episodeId": episode_id,
            "downloadId": "pack-dl",
            "eventType": "downloadFolderImported",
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
        job = load_pending_jobs(temp_config_dir)[f"season_pack:{pack_item_id(100, 1, 'pack-dl')}"]
        assert job["step"] == "collecting"
        assert len(job["episodes"]) == 3

        await advance_season_packs()
        assert sonarr.grabs == [("camo-guid", 7)]
        assert sonarr.deleted == []

        sonarr.queue = [{
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "seriesId": 100,
            "seasonNumber": 1,
            "status": "completed",
            "trackedDownloadState": "downloading",
            "sizeleft": 0,
        }]
        await advance_season_packs()
        assert sonarr.deleted == []
        assert not any(command["name"] == "ManualImport" for command in sonarr.commands)

        sonarr.queue = [{
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "seriesId": 100,
            "seasonNumber": 1,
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
                "seasonNumber": 1,
                "rejections": [],
            }
            for episode_id, number, _ in episodes
        ]
        await advance_season_packs()
        assert sonarr.deleted == []
        manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
        assert len(manual) == 1
        assert sorted(episode_id for item in manual[0]["files"] for episode_id in item["episodeIds"]) == [201, 202, 203]
        await advance_season_packs()
        jobs = load_pending_jobs(temp_config_dir)
        key = f"season_pack:{pack_item_id(100, 1, 'new-dl')}"
        assert key not in jobs or jobs[key]["step"] == "collecting"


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
            "seriesId": 100,
            "seasonNumber": 1,
            "status": "failed",
            "trackedDownloadState": "failed",
            "sizeleft": 10,
        }]
        await advance_season_packs()
    assert sonarr.deleted == []
    assert all(sonarr.episodes[episode_id]["hasFile"] for episode_id, _, _ in episodes)


@pytest.mark.asyncio
async def test_incomplete_pack_listing_keeps_the_old_pack(temp_config_dir):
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
            "seriesId": 100,
            "seasonNumber": 1,
            "status": "completed",
            "trackedDownloadState": "importBlocked",
            "sizeleft": 0,
        }]
        sonarr.manual = [
            {"path": "/downloads/ep1.mkv", "episodes": [{"id": 201}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []},
            {"path": "/downloads/ep2.mkv", "episodes": [{"id": 202}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []},
        ]
        await advance_season_packs()
    assert sonarr.deleted == []
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
    assert sonarr.episodes[201]["episodeFileId"] == 301
    assert sonarr.episodes[202]["episodeFileId"] == 302
    assert sonarr.episodes[203]["episodeFileId"] == 303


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
@pytest.mark.parametrize("step", ["collecting", "before_grab", "grabbed", "downloading", "downloaded", "importing"])
async def test_restart_resumes_pack_step_without_second_grab(temp_config_dir, step):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    for episode_id, number, file_id in episodes:
        sonarr.add_episode(episode_id, file_id, number)
    job = {
        "media_type": "season_pack",
        "item_id": pack_item_id(100, 1, "pack-dl"),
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
        "download_episode_ids": [201, 202],
        "known_queue_download_ids": [],
        "known_history_ids": [],
        "import_requested_at": "2020-01-01T00:00:00+00:00",
        "first_seen_at": "2020-01-01T00:00:00+00:00",
        "last_import_at": "2020-01-01T00:00:00+00:00",
        "grabbed_at": "2020-01-01T00:00:00+00:00",
    }
    if step == "importing":
        for episode_id, _, file_id in episodes:
            sonarr.episodes[episode_id]["episodeFileId"] = file_id + 1000
    save_pending_job(job, temp_config_dir)
    rows = {
        episode_id: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        )
        for episode_id, _, _ in episodes
    }
    sonarr.season_releases = [_camo_release()]
    if step != "collecting":
        sonarr.queue = [{
            "downloadId": "new-dl",
            "title": ALT_TITLE,
            "seriesId": 100,
            "seasonNumber": 1,
            "status": "completed",
            "trackedDownloadState": "importPending",
            "sizeleft": 0,
        }]
    sonarr.manual = [
        {"path": "/downloads/ep1.mkv", "episodes": [{"id": 201}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []},
        {"path": "/downloads/ep2.mkv", "episodes": [{"id": 202}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []},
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
    if step == "collecting":
        assert sonarr.grabs == [("camo-guid", 7)]
    else:
        assert sonarr.grabs == []
    assert sonarr.deleted == []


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
        job = load_pending_jobs(temp_config_dir)[f"season_pack:{pack_item_id(100, 1, 'pack-dl')}"]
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
            sonarr.history.append({
                "episodeId": episode_id,
                "downloadId": "new-dl",
                "eventType": "downloadFolderImported",
            })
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


def _active_job(temp_config_dir, step, **extra):
    job = {
        "media_type": "season_pack",
        "item_id": pack_item_id(100, 1, "pack-dl"),
        "series_id": 100,
        "season_number": 1,
        "series_title": "Test Series",
        "download_id": "pack-dl",
        "release_title": PACK_TITLE,
        "step": step,
        "episodes": {
            "201": {"episode_id": 201, "season_number": 1, "episode_number": 1, "episode_file_id": 301, "path": "/tv/ep1.mkv", "media_info": {}},
        },
        "alternative": {"guid": "camo-guid", "indexerId": 7, "title": ALT_TITLE},
        "replace_episode_ids": [201],
        "replacement_download_id": extra.pop("replacement_download_id", "new-dl"),
        "first_seen_at": "2020-01-01T00:00:00+00:00",
        "last_import_at": "2020-01-01T00:00:00+00:00",
        "grabbed_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
    }
    job.update(extra)
    save_pending_job(job, temp_config_dir)
    return job


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["downloading", "importing"])
async def test_late_original_webhook_does_not_reset_active_job(temp_config_dir, step):
    sonarr = FakeSonarr()
    sonarr.add_episode(202, 302, 2)
    _active_job(temp_config_dir, step)
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await process_sonarr_event(_event(202, 2, 302))
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == step
    assert job["replacement_download_id"] == "new-dl"
    assert "202" in job["episodes"]


@pytest.mark.asyncio
async def test_replacement_webhook_before_download_id_is_known(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    _active_job(temp_config_dir, "grabbed", replacement_download_id="")
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await process_sonarr_event(_event(201, 1, 901, download_id="new-dl", title=ALT_TITLE))
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "importing"
    assert job["replacement_download_id"] == "new-dl"
    assert job["download_id"] == "pack-dl"


@pytest.mark.asyncio
async def test_second_pack_download_does_not_drop_collected_episodes(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.add_episode(202, 302, 2)
    sonarr.history.append({"episodeId": 201, "downloadId": "pack-dl", "eventType": "grabbed"})
    sonarr.history.append({"episodeId": 202, "downloadId": "other-dl", "eventType": "grabbed"})
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await process_sonarr_event(_event(201, 1, 301, download_id="pack-dl"))
        await process_sonarr_event(_event(202, 2, 302, download_id="other-dl"))
    jobs = load_pending_jobs(temp_config_dir)
    assert "201" in jobs["season_pack:100:1:pack-dl"]["episodes"]
    assert "202" in jobs["season_pack:100:1:other-dl"]["episodes"]


@pytest.mark.asyncio
async def test_quiet_time_does_not_evaluate_while_pack_is_importing(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        for episode_id, number, file_id in episodes:
            sonarr.add_episode(episode_id, file_id, number)
            sonarr.history.append({"episodeId": episode_id, "downloadId": "pack-dl", "eventType": "grabbed"})
            await process_sonarr_event(_event(episode_id, number, file_id))
        sonarr.queue = [{
            "downloadId": "pack-dl",
            "title": PACK_TITLE,
            "seriesId": 100,
            "seasonNumber": 1,
            "status": "completed",
            "trackedDownloadState": "importing",
        }]
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "collecting"
    assert sonarr.grabs == []


@pytest.mark.asyncio
async def test_sample_rejection_keeps_the_whole_pack(temp_config_dir):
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
            "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importBlocked",
        }]
        sonarr.manual = [
            {"path": "/downloads/sample.mkv", "episodes": [{"id": 201}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": ["Sample"]},
            {"path": "/downloads/ep2.mkv", "episodes": [{"id": 202}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []},
            {"path": "/downloads/ep3.mkv", "episodes": [{"id": 203}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []},
        ]
        await advance_season_packs()
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
    assert sonarr.episodes[201]["episodeFileId"] == 301
    assert sonarr.episodes[202]["episodeFileId"] == 302
    assert sonarr.episodes[203]["episodeFileId"] == 303
    assert sonarr.deleted == []


@pytest.mark.asyncio
async def test_empty_listing_keeps_files_then_accepts_existing_upgrade(temp_config_dir):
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
    with patch.dict(os.environ, _env(temp_config_dir, PACK_LISTING_WAIT_SECONDS="600")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        await advance_season_packs()
        sonarr.queue = [{
            "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importPending",
        }]
        sonarr.manual = []
        await advance_season_packs()
        assert sonarr.episodes[201]["episodeFileId"] == 301
        assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
        for episode_id, _, file_id in episodes:
            sonarr.episodes[episode_id]["episodeFileId"] = file_id + 40
        await advance_season_packs()
        assert sonarr.episodes[201]["episodeFileId"] == 341
        assert load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]["step"] == "downloaded"
        for episode_id, _, _ in episodes:
            sonarr.history.append({
                "episodeId": episode_id,
                "downloadId": "new-dl",
                "eventType": "downloadFolderImported",
            })
        await advance_season_packs()
    assert sonarr.deleted == []
    assert sonarr.episodes[201]["episodeFileId"] == 341


@pytest.mark.asyncio
async def test_import_timeout_marks_unresolved(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    _active_job(
        temp_config_dir,
        "importing",
        import_requested_at="2020-01-01T00:00:00+00:00",
        import_attempts=5,
    )
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir, PACK_IMPORT_WAIT_SECONDS="1")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.log_decision", new_callable=AsyncMock) as mock_log:
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "unresolved"
    assert job["unresolved"] is True
    assert any(call.args[0]["action"] == "unresolved" for call in mock_log.call_args_list)
    assert sonarr.episodes[201]["episodeFileId"] == 301


@pytest.mark.asyncio
async def test_queue_title_match_requires_series_and_season(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    _active_job(temp_config_dir, "grabbed", replacement_download_id="")
    sonarr.queue = [{
        "downloadId": "wrong-dl",
        "title": ALT_TITLE,
        "seriesId": 999,
        "seasonNumber": 1,
        "status": "completed",
        "trackedDownloadState": "importPending",
    }]
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job.get("replacement_download_id") in {"", None}
    assert job["step"] == "downloading"


@pytest.mark.asyncio
async def test_restart_before_grab_does_not_grab_twice(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    _active_job(
        temp_config_dir,
        "before_grab",
        replacement_download_id="",
        known_queue_download_ids=[],
        known_history_ids=[],
    )
    sonarr.queue = [{
        "downloadId": "new-dl",
        "title": ALT_TITLE,
        "seriesId": 100,
        "seasonNumber": 1,
        "status": "downloading",
        "trackedDownloadState": "downloading",
    }]
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await resume_pending_job()
        await resume_pending_job()
    assert sonarr.grabs == []
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["replacement_download_id"] == "new-dl"


@pytest.mark.asyncio
async def test_fallback_keeps_episode_number(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    rows = {201: [], 202: _provider_rows("en", "x") , 203: []}
    bazarr = _bazarr(rows)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])), \
         patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
        await _import_pack(sonarr, episodes)
        async def inspect(path, media_info):
            if path.endswith("ep1.mkv"):
                return False, False, []
            return False, True, [
                {"language": "eng", "classified": "en"},
                {"language": "por", "classified": "pt-BR"},
            ]
        with patch("src.processor._inspect_media", side_effect=inspect):
            await advance_season_packs()
    titles = [call.args[0].get("title", "") for call in mock_log.call_args_list]
    assert any("S01E01" in title for title in titles)
    assert not any(title.endswith("S01E00") for title in titles)


@pytest.mark.asyncio
async def test_incomplete_history_does_not_evaluate_on_quiet_time(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir, PACK_COMPLETE_WAIT_SECONDS="1800")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        for episode_id, number, file_id in episodes:
            sonarr.add_episode(episode_id, file_id, number)
            sonarr.history.append({"episodeId": episode_id, "downloadId": "pack-dl", "eventType": "grabbed"})
            await process_sonarr_event(_event(episode_id, number, file_id))
        sonarr.history.append({"episodeId": 201, "downloadId": "pack-dl", "eventType": "downloadFolderImported"})
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "collecting"
    assert sonarr.grabs == []


@pytest.mark.asyncio
async def test_other_download_during_replacement_does_not_reset_job(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(202, 302, 2)
    _active_job(temp_config_dir, "downloading")
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await process_sonarr_event(_event(202, 2, 302, download_id="other-dl", title=PACK_TITLE))
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "downloading"
    assert job["replacement_download_id"] == "new-dl"
    other = load_pending_jobs(temp_config_dir)["season_pack:100:1:other-dl"]
    assert other["step"] == "collecting"
    assert "202" in other["episodes"]


@pytest.mark.asyncio
async def test_covered_episode_is_replaced_with_the_pack(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    rows = {
        201: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows("pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"),
        202: _provider_rows("en", "Test.Series.S01E02.1080p.WEB.x264-CAMO") + _provider_rows("pb", "Test.Series.S01E02.1080p.WEB.x264-CAMO"),
        203: _provider_rows("en", "Test.Series.S01E03.1080p.WEB.x264-CAMO") + _provider_rows("pb", "Test.Series.S01E03.1080p.WEB.x264-CAMO"),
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
        sonarr.queue = [{
            "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importPending",
        }]
        sonarr.manual = [
            {"path": f"/downloads/ep{number}.mkv", "episodes": [{"id": episode_id}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []}
            for episode_id, number, _ in episodes
        ]
        await advance_season_packs()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    imported = sorted(episode_id for item in manual[0]["files"] for episode_id in item["episodeIds"])
    assert imported == [201, 202, 203]
    assert sonarr.deleted == []


@pytest.mark.asyncio
async def test_import_retries_before_timeout(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    _active_job(
        temp_config_dir,
        "importing",
        import_requested_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        import_attempts=5,
    )
    sonarr.manual = [
        {"path": "/downloads/ep1.mkv", "episodes": [{"id": 201}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 1, "rejections": []},
    ]
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir, PACK_IMPORT_WAIT_SECONDS="1800")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "importing"
    assert any(command["name"] == "ManualImport" for command in sonarr.commands)


@pytest.mark.asyncio
async def test_import_timeout_without_file_uses_evidence_fallback(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.episodes[201]["hasFile"] = False
    sonarr.episodes[201]["episodeFileId"] = 0
    _active_job(
        temp_config_dir,
        "importing",
        import_requested_at="2020-01-01T00:00:00+00:00",
        episode_reports=[{"episode_id": 201, "episode_number": 1, "lacking": True, "skipped": False}],
    )
    bazarr = _bazarr({201: []})
    with patch.dict(os.environ, _env(temp_config_dir, PACK_IMPORT_WAIT_SECONDS="1")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])), \
         patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "unresolved"
    titles = [call.args[0].get("title", "") for call in mock_log.call_args_list]
    assert any("S01E01" in title for title in titles)
    assert sonarr.grabs == []


@pytest.mark.asyncio
async def test_queue_title_match_requires_season(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    _active_job(temp_config_dir, "grabbed", replacement_download_id="")
    sonarr.queue = [{
        "downloadId": "wrong-season",
        "title": ALT_TITLE,
        "seriesId": 100,
        "seasonNumber": 2,
        "status": "completed",
        "trackedDownloadState": "importPending",
    }]
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job.get("replacement_download_id") in {"", None}
    assert job["step"] == "downloading"


@pytest.mark.asyncio
async def test_listing_ignores_other_series_and_season(temp_config_dir):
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
            "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importBlocked",
        }]
        sonarr.manual = [
            {"path": "/downloads/other.mkv", "episodes": [{"id": 201}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 999}, "seasonNumber": 1, "rejections": []},
            {"path": "/downloads/s2.mkv", "episodes": [{"id": 202}], "quality": {"quality": {"id": 3}}, "languages": [{"id": 1}], "series": {"id": 100}, "seasonNumber": 2, "rejections": []},
        ]
        await advance_season_packs()
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
    assert sonarr.episodes[201]["episodeFileId"] == 301
    assert sonarr.episodes[202]["episodeFileId"] == 302


def _manual_rows(episodes):
    return [
        {
            "path": f"/downloads/ep{number}.mkv",
            "episodes": [{"id": episode_id}],
            "quality": {"quality": {"id": 3}},
            "languages": [{"id": 1}],
            "series": {"id": 100},
            "seasonNumber": 1,
            "rejections": [],
        }
        for episode_id, number, _ in episodes
    ]


def _camo_rows(episodes):
    return {
        episode_id: _provider_rows("en", "Test.Series.S01E01.1080p.WEB.x264-CAMO") + _provider_rows(
            "pb", "Test.Series.S01E01.1080p.WEB.x264-CAMO"
        )
        for episode_id, _, _ in episodes
    }


async def _grab_ready_pack(sonarr, episodes):
    sonarr.season_releases = [_camo_release()]
    await _import_pack(sonarr, episodes)
    await advance_season_packs()
    sonarr.queue = [{
        "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
        "status": "completed", "trackedDownloadState": "importPending",
    }]
    sonarr.manual = _manual_rows(episodes)


@pytest.mark.asyncio
async def test_running_import_command_is_not_posted_again(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.import_hold = True
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _grab_ready_pack(sonarr, episodes)
        await advance_season_packs()
        await advance_season_packs()
        await advance_season_packs()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    assert len(manual) == 1
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "importing"
    assert job["import_command_id"] == 1


@pytest.mark.asyncio
async def test_failed_file_is_the_only_one_resubmitted(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.fail_episodes = {202}
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _grab_ready_pack(sonarr, episodes)
        await advance_season_packs()
        job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
        job["import_last_submitted_at"] = "2020-01-01T00:00:00+00:00"
        save_pending_job(job, temp_config_dir)
        sonarr.fail_episodes = set()
        await advance_season_packs()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    assert len(manual) == 2
    assert [episode_id for item in manual[1]["files"] for episode_id in item["episodeIds"]] == [202]
    assert sonarr.episodes[201]["episodeFileId"] == 1301


@pytest.mark.asyncio
async def test_import_submission_limit_marks_unresolved(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.manual = _manual_rows([(201, 1, 301)])
    _active_job(
        temp_config_dir,
        "importing",
        import_requested_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        import_submissions=3,
        import_last_submitted_at="2020-01-01T00:00:00+00:00",
        import_command_id=None,
    )
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "unresolved"
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)


@pytest.mark.asyncio
async def test_restart_while_import_command_runs(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.command_state[7] = {"id": 7, "name": "ManualImport", "status": "started"}
    sonarr.manual = _manual_rows([(201, 1, 301)])
    _active_job(
        temp_config_dir,
        "importing",
        import_requested_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        import_submissions=1,
        import_command_id=7,
        import_last_submitted_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
    )
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await resume_pending_job()
        await resume_pending_job()
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "importing"
    assert job["import_command_id"] == 7


@pytest.mark.asyncio
async def test_lost_import_command_id_checks_files_before_resubmit(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.add_episode(202, 302, 2)
    sonarr.episodes[201]["episodeFileId"] = 1301
    sonarr.history.append({
        "episodeId": 201,
        "downloadId": "new-dl",
        "eventType": "downloadFolderImported",
    })
    sonarr.manual = _manual_rows([(201, 1, 301), (202, 2, 302)])
    _active_job(
        temp_config_dir,
        "importing",
        replace_episode_ids=[201, 202],
        episodes={
            "201": {"episode_id": 201, "season_number": 1, "episode_number": 1, "episode_file_id": 301, "path": "/tv/ep1.mkv", "media_info": {}},
            "202": {"episode_id": 202, "season_number": 1, "episode_number": 2, "episode_file_id": 302, "path": "/tv/ep2.mkv", "media_info": {}},
        },
        import_requested_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        import_submissions=1,
        import_command_id=99,
        import_last_submitted_at="2020-01-01T00:00:00+00:00",
    )
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await resume_pending_job()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    assert len(manual) == 1
    assert [episode_id for item in manual[0]["files"] for episode_id in item["episodeIds"]] == [202]
    assert sonarr.episodes[201]["episodeFileId"] == 1301


@pytest.mark.asyncio
async def test_empty_listing_fills_after_a_minute(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir, PACK_LISTING_WAIT_SECONDS="600")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _grab_ready_pack(sonarr, episodes)
        sonarr.manual = []
        await advance_season_packs()
        await advance_season_packs()
        job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
        assert job["step"] == "downloaded"
        assert job.get("listing_wait_started_at")
        job["listing_wait_started_at"] = (
            __import__("datetime").datetime.now(__import__("datetime").timezone.utc)
            - __import__("datetime").timedelta(seconds=61)
        ).isoformat()
        job["listing_next_check_at"] = "2020-01-01T00:00:00+00:00"
        save_pending_job(job, temp_config_dir)
        sonarr.manual = _manual_rows(episodes)
        await advance_season_packs()
    assert any(command["name"] == "ManualImport" for command in sonarr.commands)
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "importing"


@pytest.mark.asyncio
async def test_collecting_history_failure_keeps_files_after_wait(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.history_error = True
    job = {
        "media_type": "season_pack",
        "item_id": pack_item_id(100, 1, "pack-dl"),
        "series_id": 100,
        "season_number": 1,
        "series_title": "Test Series",
        "download_id": "pack-dl",
        "release_title": PACK_TITLE,
        "step": "collecting",
        "episodes": {
            "201": {"episode_id": 201, "season_number": 1, "episode_number": 1, "episode_file_id": 301, "path": "/tv/ep1.mkv", "media_info": {}},
        },
        "first_seen_at": "2020-01-01T00:00:00+00:00",
        "last_import_at": "2020-01-01T00:00:00+00:00",
    }
    save_pending_job(job, temp_config_dir)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await advance_season_packs()
    assert load_pending_jobs(temp_config_dir) == {}
    assert sonarr.episodes[201]["episodeFileId"] == 301
    assert sonarr.grabs == []


@pytest.mark.asyncio
async def test_unmonitored_pack_episode_is_replaced_and_stays_unmonitored(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        sonarr.episodes[203]["monitored"] = False
        job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
        job["episodes"]["203"]["monitored"] = False
        save_pending_job(job, temp_config_dir)
        await _grab_ready_pack_after_import(sonarr, episodes)
        await advance_season_packs()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    imported = sorted(episode_id for item in manual[0]["files"] for episode_id in item["episodeIds"])
    assert imported == [201, 202, 203]
    assert sonarr.episodes[203]["monitored"] is False
    assert sonarr.monitored == []


async def _grab_ready_pack_after_import(sonarr, episodes):
    sonarr.season_releases = [_camo_release()]
    await advance_season_packs()
    sonarr.queue = [{
        "id": 9,
        "downloadId": "new-dl",
        "title": ALT_TITLE,
        "seriesId": 100,
        "seasonNumber": 1,
        "status": "completed",
        "trackedDownloadState": "importPending",
        "outputPath": "/downloads/pack",
    }]
    sonarr.manual = _manual_rows(episodes)


@pytest.mark.asyncio
async def test_file_from_another_download_is_not_replaced(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        sonarr.episodes[203]["episodeFileId"] = 903
        sonarr.files[903] = [203]
        sonarr.history.append({
            "episodeId": 203,
            "downloadId": "other-dl",
            "eventType": "downloadFolderImported",
        })
        sonarr.season_releases = [_camo_release()]
        await advance_season_packs()
        sonarr.queue = [{
            "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importPending",
        }]
        sonarr.manual = _manual_rows(episodes)
        await advance_season_packs()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    imported = sorted(episode_id for item in manual[0]["files"] for episode_id in item["episodeIds"])
    assert imported == [201, 202]
    assert sonarr.episodes[203]["episodeFileId"] == 903


@pytest.mark.asyncio
async def test_mapped_episode_numbers_must_cover_the_pack(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    release = _camo_release()
    release["episodeNumbers"] = [1, 2]
    release["mappedEpisodeNumbers"] = [1, 2]
    sonarr.season_releases = [release]
    bazarr = _bazarr(_camo_rows(episodes))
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
    assert sonarr.episodes[201]["episodeFileId"] == 301


@pytest.mark.asyncio
async def test_incomplete_listing_removes_only_the_replacement_download(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])), \
         patch("src.season_pack.log_decision", new_callable=AsyncMock) as mock_log:
        await _import_pack(sonarr, episodes)
        sonarr.season_releases = [_camo_release()]
        await advance_season_packs()
        sonarr.queue = [
            {
                "id": 4, "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
                "status": "completed", "trackedDownloadState": "importPending", "protocol": "usenet",
                "outputPath": "/downloads/pack",
            },
            {
                "id": 8, "downloadId": "other-dl", "title": "Other.Download", "seriesId": 100, "seasonNumber": 1,
                "status": "completed", "trackedDownloadState": "importPending",
            },
        ]
        sonarr.manual = _manual_rows([(201, 1, 301)])
        await advance_season_packs()
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
    assert sonarr.episodes[201]["episodeFileId"] == 301
    assert sonarr.episodes[202]["episodeFileId"] == 302
    assert sonarr.removed == [{
        "id": 4, "blocklist": True, "skip_redownload": True, "remove_from_client": True,
    }]
    assert any(row.get("downloadId") == "other-dl" for row in sonarr.queue)
    assert any(call.args[0]["reason"] == "keep_incomplete_pack" for call in mock_log.call_args_list)
    from src.state import state_manager
    rejected = await state_manager.get_rejected_titles("season_pack", "100:1")
    assert ALT_TITLE in rejected


@pytest.mark.asyncio
async def test_multi_episode_file_needs_every_episode_in_the_listing(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 301), (203, 3, 303)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        sonarr.files[301] = [201, 202]
        sonarr.season_releases = [_camo_release()]
        await advance_season_packs()
        sonarr.queue = [{
            "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importPending",
        }]
        sonarr.manual = _manual_rows([(201, 1, 301), (203, 3, 303)])
        await advance_season_packs()
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
    assert sonarr.episodes[201]["episodeFileId"] == 301
    assert sonarr.episodes[202]["episodeFileId"] == 301


@pytest.mark.asyncio
async def test_multi_episode_file_is_replaced_when_listing_covers_it(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 301), (203, 3, 303)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        sonarr.files[301] = [201, 202]
        sonarr.season_releases = [_camo_release()]
        await advance_season_packs()
        sonarr.queue = [{
            "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importPending",
        }]
        sonarr.manual = _manual_rows(episodes)
        await advance_season_packs()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    imported = sorted(episode_id for item in manual[0]["files"] for episode_id in item["episodeIds"])
    assert imported == [201, 202, 203]


@pytest.mark.asyncio
async def test_new_file_id_without_replacement_history_is_not_success(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.episodes[201]["episodeFileId"] = 1301
    _active_job(
        temp_config_dir,
        "importing",
        import_requested_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        import_submissions=1,
        import_last_submitted_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
    )
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "importing"


@pytest.mark.asyncio
async def test_partial_replacement_is_unresolved_with_old_pack_episodes(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 1301, 1)
    sonarr.add_episode(202, 302, 2)
    sonarr.history.append({
        "episodeId": 201, "downloadId": "new-dl", "eventType": "downloadFolderImported",
    })
    _active_job(
        temp_config_dir,
        "importing",
        replace_episode_ids=[201, 202],
        episodes={
            "201": {"episode_id": 201, "season_number": 1, "episode_number": 1, "episode_file_id": 301, "path": "/tv/ep1.mkv", "media_info": {}},
            "202": {"episode_id": 202, "season_number": 1, "episode_number": 2, "episode_file_id": 302, "path": "/tv/ep2.mkv", "media_info": {}},
        },
        import_requested_at="2020-01-01T00:00:00+00:00",
        import_submissions=3,
        import_last_submitted_at="2020-01-01T00:00:00+00:00",
    )
    with patch.dict(os.environ, _env(temp_config_dir, PACK_IMPORT_WAIT_SECONDS="1")), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.log_decision", new_callable=AsyncMock) as mock_log:
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "unresolved"
    assert job["unresolved_old_pack"] == [202]
    assert any(call.args[0].get("old_pack_episode_ids") == [202] for call in mock_log.call_args_list)


@pytest.mark.asyncio
async def test_command_lookup_error_waits_instead_of_resubmitting(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.command_lookup_error = True
    sonarr.manual = _manual_rows([(201, 1, 301)])
    _active_job(
        temp_config_dir,
        "importing",
        import_requested_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        import_submissions=1,
        import_command_id=7,
        import_last_submitted_at="2020-01-01T00:00:00+00:00",
    )
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await advance_season_packs()
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "importing"
    assert job["import_command_id"] == 7


@pytest.mark.asyncio
async def test_listing_backoff_skips_the_fetch(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    future = (
        __import__("datetime").datetime.now(__import__("datetime").timezone.utc)
        + __import__("datetime").timedelta(minutes=5)
    ).isoformat()
    _active_job(
        temp_config_dir,
        "downloaded",
        listing_next_check_at=future,
        listing_wait_started_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
    )
    sonarr.queue = [{
        "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
        "status": "completed", "trackedDownloadState": "importPending",
    }]
    sonarr.manual = _manual_rows([(201, 1, 301)])
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await advance_season_packs()
    assert sonarr.manual_calls == 0
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)


@pytest.mark.asyncio
async def test_replacement_download_stays_tracked_while_downloading(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        sonarr.season_releases = [_camo_release()]
        await advance_season_packs()
        sonarr.queue = [
            {
                "id": 3, "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
                "status": "downloading", "trackedDownloadState": "downloading", "outputPath": "/downloads/pack",
            },
            {
                "id": 6, "downloadId": "other-dl", "title": "Other.Download", "seriesId": 100, "seasonNumber": 2,
                "status": "downloading", "trackedDownloadState": "downloading",
            },
        ]
        await advance_season_packs()
    assert sonarr.ignored == []
    assert any(row.get("downloadId") == "other-dl" for row in sonarr.queue)
    assert any(row.get("downloadId") == "new-dl" for row in sonarr.queue)
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "downloading"
    assert job["replacement_output_path"] == "/downloads/pack"
    assert not any(command["name"] == "ManualImport" for command in sonarr.commands)


@pytest.mark.asyncio
async def test_newest_import_history_excludes_a_replaced_episode(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302), (203, 3, 303)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        sonarr.history.append({
            "episodeId": 203,
            "downloadId": "other-dl",
            "eventType": "downloadFolderImported",
            "date": "2026-12-02T00:00:00Z",
        })
        for row in sonarr.history:
            if row.get("episodeId") == 203 and row.get("downloadId") == "pack-dl" and row.get("eventType") == "downloadFolderImported":
                row["date"] = "2026-12-01T00:00:00Z"
        sonarr.episodes[203]["episodeFileId"] = 903
        sonarr.season_releases = [_camo_release()]
        await advance_season_packs()
        job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
        assert 203 not in job["replace_episode_ids"]
        assert 201 in job["replace_episode_ids"]


@pytest.mark.asyncio
async def test_late_original_pack_file_is_added_to_the_swap(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 301, 1)
    sonarr.add_episode(202, 302, 2)
    sonarr.history.append({
        "episodeId": 202, "downloadId": "pack-dl", "eventType": "downloadFolderImported",
        "date": "2026-12-01T00:00:00Z",
    })
    _active_job(temp_config_dir, "downloaded", replace_episode_ids=[201])
    bazarr = _bazarr({})
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr):
        await process_sonarr_event(_event(202, 2, 302))
        job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert 202 in job["replace_episode_ids"]
    assert job["step"] == "downloaded"


@pytest.mark.asyncio
async def test_saved_lacking_only_job_is_recomputed_for_the_whole_pack(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    for episode_id, number, file_id in episodes:
        sonarr.add_episode(episode_id, file_id, number)
        sonarr.history.append({
            "episodeId": episode_id,
            "downloadId": "pack-dl",
            "eventType": "downloadFolderImported",
            "date": "2026-12-01T00:00:00Z",
        })
    _active_job(
        temp_config_dir,
        "downloaded",
        replace_episode_ids=[201],
        episodes={
            "201": {"episode_id": 201, "season_number": 1, "episode_number": 1, "episode_file_id": 301, "path": "/tv/ep1.mkv", "media_info": {}},
            "202": {"episode_id": 202, "season_number": 1, "episode_number": 2, "episode_file_id": 302, "path": "/tv/ep2.mkv", "media_info": {}},
        },
    )
    sonarr.queue = [{
        "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
        "status": "completed", "trackedDownloadState": "importPending",
    }]
    sonarr.manual = _manual_rows(episodes)
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await advance_season_packs()
    manual = [command for command in sonarr.commands if command["name"] == "ManualImport"]
    imported = sorted(episode_id for item in manual[0]["files"] for episode_id in item["episodeIds"])
    assert imported == [201, 202]


@pytest.mark.asyncio
async def test_empty_listing_after_partial_auto_import_lists_episodes(temp_config_dir):
    sonarr = FakeSonarr()
    sonarr.add_episode(201, 1301, 1)
    sonarr.add_episode(202, 302, 2)
    sonarr.history.append({
        "episodeId": 201, "downloadId": "new-dl", "eventType": "downloadFolderImported",
    })
    _active_job(
        temp_config_dir,
        "downloaded",
        replace_episode_ids=[201, 202],
        episodes={
            "201": {"episode_id": 201, "season_number": 1, "episode_number": 1, "episode_file_id": 301, "path": "/tv/ep1.mkv", "media_info": {}},
            "202": {"episode_id": 202, "season_number": 1, "episode_number": 2, "episode_file_id": 302, "path": "/tv/ep2.mkv", "media_info": {}},
        },
        replacement_output_path="/downloads/pack",
    )
    sonarr.queue = [{
        "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
        "status": "completed", "trackedDownloadState": "importBlocked",
    }]
    sonarr.manual = []
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=_bazarr({})), \
         patch("src.season_pack.BazarrClient", return_value=_bazarr({})):
        await advance_season_packs()
    job = load_pending_jobs(temp_config_dir)["season_pack:100:1:pack-dl"]
    assert job["step"] == "unresolved"
    assert 202 in (job.get("unresolved_old_pack") or []) or 202 in (job.get("unresolved_no_file") or [])
    assert job["leftover_replacement"]["download_id"] == "new-dl"
    assert job["leftover_replacement"]["path"] == "/downloads/pack"


@pytest.mark.asyncio
async def test_torrent_replacement_is_left_seeding(temp_config_dir):
    sonarr = FakeSonarr()
    episodes = [(201, 1, 301), (202, 2, 302)]
    bazarr = _bazarr(_camo_rows(episodes))
    with patch.dict(os.environ, _env(temp_config_dir)), \
         patch("src.processor.SonarrClient", return_value=sonarr), \
         patch("src.season_pack.SonarrClient", return_value=sonarr), \
         patch("src.processor.BazarrClient", return_value=bazarr), \
         patch("src.season_pack.BazarrClient", return_value=bazarr), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("src.processor._inspect_media", new_callable=AsyncMock, return_value=(False, False, [])):
        await _import_pack(sonarr, episodes)
        sonarr.season_releases = [_camo_release()]
        await advance_season_packs()
        sonarr.queue = [{
            "id": 4, "downloadId": "new-dl", "title": ALT_TITLE, "seriesId": 100, "seasonNumber": 1,
            "status": "completed", "trackedDownloadState": "importPending", "protocol": "torrent",
            "outputPath": "/downloads/pack",
        }]
        sonarr.manual = _manual_rows([(201, 1, 301)])
        await advance_season_packs()
    assert sonarr.removed == [{
        "id": 4, "blocklist": True, "skip_redownload": True, "remove_from_client": False,
    }]
    assert sonarr.episodes[202]["episodeFileId"] == 302
