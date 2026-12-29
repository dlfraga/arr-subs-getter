"""Tests for event processing logic."""

import asyncio
import json
import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.processor import find_best_provider_match
from src.state import StateManager


class TestFindBestProviderMatch:
    def test_finds_high_score_match(self, bazarr_movie_provider_response):
        result = find_best_provider_match(bazarr_movie_provider_response, min_score=80)
        assert result is not None
        assert result["score"] == 85
        assert result["provider"] == "opensubtitles"

    def test_excludes_whisperai_provider(self, bazarr_whisperai_only_response):
        result = find_best_provider_match(bazarr_whisperai_only_response, min_score=80)
        assert result is None

    def test_excludes_low_score(self, bazarr_low_score_response):
        result = find_best_provider_match(bazarr_low_score_response, min_score=80)
        assert result is None

    def test_excludes_forced_subtitles(self):
        providers = [
            {
                "provider": "opensubtitles",
                "matches": [
                    {
                        "language": "English",
                        "code2": "en",
                        "score": 90,
                        "release": "Test",
                        "forced": True
                    }
                ]
            }
        ]
        result = find_best_provider_match(providers, min_score=80)
        assert result is None

    def test_excludes_forced_in_title(self):
        providers = [
            {
                "provider": "opensubtitles",
                "matches": [
                    {
                        "language": "English",
                        "code2": "en",
                        "score": 90,
                        "release": "Test.Forced.Subs",
                        "forced": False
                    }
                ]
            }
        ]
        result = find_best_provider_match(providers, min_score=80)
        assert result is None

    def test_accepts_flat_bazarr_provider_payload(self):
        providers = [
            {
                "provider": "opensubtitlescom",
                "language": "en",
                "score": 86,
                "forced": "False",
                "release_info": ["Test.Movie.2024.1080p"],
                "matches": ["title", "year"]
            }
        ]
        result = find_best_provider_match(providers, min_score=80)
        assert result is not None
        assert result["score"] == 86
        assert result["provider"] == "opensubtitlescom"

    def test_does_not_treat_forced_false_string_as_forced(self):
        providers = [
            {
                "provider": "opensubtitles",
                "language": "pb",
                "score": 91,
                "forced": "False"
            }
        ]
        result = find_best_provider_match(providers, min_score=90, is_movie=False)
        assert result is not None

    def test_accepts_portuguese_subtitles(self):
        providers = [
            {
                "provider": "legendasdivx",
                "matches": [
                    {
                        "language": "Portuguese",
                        "code2": "pt",
                        "score": 85,
                        "release": "Test.Movie.PT-BR",
                        "forced": False
                    }
                ]
            }
        ]
        result = find_best_provider_match(providers, min_score=80)
        assert result is not None
        assert "portuguese" in result["language"].lower() or result["language"] == "pt"


class TestRadarrProcessing:
    @pytest.mark.asyncio
    async def test_skips_anime_tagged_movie(self, temp_config_dir, radarr_anime_event):
        from src.processor import process_radarr_event
        from src.state import state_manager, log_decision
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "EXCLUDED_TAGS": "anime",
            "BAZARR_SYNC_WAIT_SECONDS": "0"
        }):
            radarr_anime_event["source"] = "radarr"
            
            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 789,
                "title": "Anime Movie",
                "monitored": True,
                "tags": [2]
            }
            mock_radarr.get_tag_labels.return_value = ["anime"]
            mock_radarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.close = AsyncMock()
            
            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
                await process_radarr_event(radarr_anime_event)
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "skip"
                assert call_args["reason"] == "excluded_tag"
            
            mock_radarr.mark_failed.assert_not_called()
            mock_radarr.delete_movie_file.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_unmonitored_movie(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0"
        }):
            radarr_download_event["source"] = "radarr"
            
            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 123,
                "title": "Test Movie",
                "monitored": False,
                "tags": []
            }
            mock_radarr.get_tag_labels.return_value = []
            mock_radarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.close = AsyncMock()
            
            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
                await process_radarr_event(radarr_download_event)
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "skip"
                assert call_args["reason"] == "unmonitored"
            
            mock_radarr.mark_failed.assert_not_called()

    @pytest.mark.asyncio
    async def test_keeps_movie_with_portuguese_audio(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0"
        }):
            radarr_download_event["source"] = "radarr"
            radarr_download_event["movieFile"]["mediaInfo"]["audioLanguages"] = "Portuguese"
            
            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 123,
                "title": "Test Movie",
                "monitored": True,
                "tags": []
            }
            mock_radarr.get_tag_labels.return_value = []
            mock_radarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.close = AsyncMock()
            
            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.has_portuguese_audio", return_value=False), \
                 patch("src.processor.check_webhook_mediainfo_audio", return_value=True), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
                await process_radarr_event(radarr_download_event)
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "keep"
                assert call_args["reason"] == "portuguese_audio"
            
            mock_radarr.mark_failed.assert_not_called()

    @pytest.mark.asyncio
    async def test_keeps_movie_with_embedded_subtitles(
        self, temp_config_dir, radarr_download_event, ffprobe_english_subs_output
    ):
        from src.processor import process_radarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0"
        }):
            radarr_download_event["source"] = "radarr"
            radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng / por"
            
            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 123,
                "title": "Test Movie",
                "monitored": True,
                "tags": []
            }
            mock_radarr.get_tag_labels.return_value = []
            mock_radarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.close = AsyncMock()
            
            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.has_portuguese_audio", return_value=False), \
                 patch("src.processor.check_webhook_mediainfo_subtitles", return_value=(True, ["eng", "por"])), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
                await process_radarr_event(radarr_download_event)
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "keep"
                assert call_args["reason"] == "embedded_subtitles"
                assert call_args["languages"]["en"]["source"] == "embedded"
                assert call_args["languages"]["pt-BR"]["source"] == "embedded"
            
            mock_radarr.mark_failed.assert_not_called()
            mock_bazarr.get_movie_providers.assert_not_called()

    @pytest.mark.asyncio
    async def test_keeps_movie_with_bazarr_provider_match(
        self, temp_config_dir, radarr_download_event, bazarr_movie_provider_response
    ):
        from src.processor import process_radarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0"
        }):
            radarr_download_event["source"] = "radarr"
            providers = list(bazarr_movie_provider_response) + [
                {
                    "provider": "legendasdivx",
                    "matches": [
                        {
                            "language": "Portuguese",
                            "code2": "pt",
                            "score": 88,
                            "release": "Test.Movie.PT-BR",
                            "forced": False
                        }
                    ]
                }
            ]
            
            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 123,
                "title": "Test Movie",
                "monitored": True,
                "tags": []
            }
            mock_radarr.get_tag_labels.return_value = []
            mock_radarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.sync_movies = AsyncMock()
            mock_bazarr.get_movie_by_radarr_id.return_value = {"id": 1, "radarrId": 123}
            mock_bazarr.get_movie_providers.return_value = providers
            mock_bazarr.close = AsyncMock()
            
            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.has_portuguese_audio", return_value=False), \
                 patch("src.processor.has_acceptable_embedded_subtitles", return_value=(False, [])), \
                 patch("asyncio.sleep", new_callable=AsyncMock), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
                await process_radarr_event(radarr_download_event)
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "keep"
                assert call_args["reason"] == "bazarr_provider_available"
                assert call_args["languages"]["en"]["source"] == "bazarr"
                assert call_args["languages"]["pt-BR"]["source"] == "bazarr"
                mock_bazarr.get_movie_providers.assert_awaited_with(1)
            
            mock_radarr.mark_failed.assert_not_called()

    @pytest.mark.asyncio
    async def test_dry_run_does_not_mutate(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "MAX_RETRIES": "2"
        }):
            radarr_download_event["source"] = "radarr"
            
            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 123,
                "title": "Test Movie",
                "monitored": True,
                "tags": []
            }
            mock_radarr.get_tag_labels.return_value = []
            mock_radarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.sync_movies = AsyncMock()
            mock_bazarr.get_movie_by_radarr_id.return_value = {"id": 1, "radarrId": 123}
            mock_bazarr.get_movie_providers.return_value = []
            mock_bazarr.close = AsyncMock()
            mock_radarr.get_releases.return_value = [_approved_alternative()]
            mock_radarr.get_blocklist.return_value = []
            
            mock_state = AsyncMock()
            mock_state.get_retry_count.return_value = 0
            mock_state.get_rejected_titles.return_value = []
            
            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.has_portuguese_audio", return_value=False), \
                 patch("src.processor.check_webhook_mediainfo_subtitles", return_value=(False, [])), \
                 patch("asyncio.sleep", new_callable=AsyncMock), \
                 patch("src.processor.state_manager", mock_state), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
                await process_radarr_event(radarr_download_event)
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "reject_dry_run"
            
            mock_radarr.mark_failed.assert_not_called()
            mock_radarr.delete_movie_file.assert_not_called()
            mock_radarr.search_movie.assert_not_called()


class TestSonarrProcessing:
    @pytest.mark.asyncio
    async def test_skips_anime_series(self, temp_config_dir, sonarr_anime_event):
        from src.processor import process_sonarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0"
        }):
            sonarr_anime_event["source"] = "sonarr"
            
            mock_sonarr = AsyncMock()
            mock_sonarr.get_series.return_value = {
                "id": 150,
                "title": "Anime Series",
                "seriesType": "anime",
                "monitored": True,
                "tags": []
            }
            mock_sonarr.get_tag_labels.return_value = []
            mock_sonarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.close = AsyncMock()
            
            with patch("src.processor.SonarrClient", return_value=mock_sonarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
                await process_sonarr_event(sonarr_anime_event)
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "skip"
                assert call_args["reason"] == "anime_or_excluded_tag"
            
            mock_sonarr.mark_failed.assert_not_called()

    @pytest.mark.asyncio
    async def test_handles_multi_episode_webhook(self, temp_config_dir, sonarr_multi_episode_event):
        from src.processor import process_sonarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0"
        }):
            sonarr_multi_episode_event["source"] = "sonarr"
            
            mock_sonarr = AsyncMock()
            mock_sonarr.get_series.return_value = {
                "id": 100,
                "title": "Test Series",
                "seriesType": "standard",
                "monitored": True,
                "tags": []
            }
            mock_sonarr.get_tag_labels.return_value = []
            mock_sonarr.get_episode.return_value = {"id": 201, "monitored": True}
            mock_sonarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.sync_series = AsyncMock()
            mock_bazarr.get_episode_by_sonarr_id.return_value = {"id": 1, "sonarrEpisodeId": 201}
            mock_bazarr.get_episode_providers.return_value = [
                {
                    "provider": "opensubtitles",
                    "matches": [
                        {"language": "English", "code2": "en", "score": 95, "forced": False}
                    ]
                }
            ]
            mock_bazarr.close = AsyncMock()
            
            with patch("src.processor.SonarrClient", return_value=mock_sonarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.has_portuguese_audio", return_value=False), \
                 patch("src.processor.has_acceptable_embedded_subtitles", return_value=(False, [])), \
                 patch("asyncio.sleep", new_callable=AsyncMock), \
                 patch("src.processor.log_decision", new_callable=AsyncMock):
                await process_sonarr_event(sonarr_multi_episode_event)
            
            assert mock_sonarr.get_episode.call_count == 3


class TestWhisperFallback:
    @pytest.mark.asyncio
    async def test_max_retries_triggers_whisper_fallback(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event
        
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "MAX_RETRIES": "2"
        }):
            radarr_download_event["source"] = "radarr"
            
            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 123,
                "title": "Test Movie",
                "monitored": True,
                "tags": []
            }
            mock_radarr.get_tag_labels.return_value = []
            mock_radarr.close = AsyncMock()
            
            mock_bazarr = AsyncMock()
            mock_bazarr.sync_movies = AsyncMock()
            mock_bazarr.get_movie_by_radarr_id.return_value = {"id": 1, "radarrId": 123}
            mock_bazarr.get_movie_providers.return_value = []
            mock_bazarr.close = AsyncMock()
            
            mock_state = AsyncMock()
            mock_state.get_retry_count.return_value = 2
            
            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("src.processor.has_portuguese_audio", return_value=False), \
                 patch("src.processor.has_acceptable_embedded_subtitles", return_value=(False, [])), \
                 patch("asyncio.sleep", new_callable=AsyncMock), \
                 patch("src.processor.state_manager", mock_state), \
                 patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log, \
                 patch("src.processor.add_to_whisper_queue", new_callable=AsyncMock) as mock_whisper:
                await process_radarr_event(radarr_download_event)
                
                mock_state.mark_whisper_fallback.assert_called_once()
                mock_whisper.assert_called_once()
                
                mock_log.assert_called()
                call_args = mock_log.call_args[0][0]
                assert call_args["action"] == "whisper_fallback"
            
            mock_radarr.mark_failed.assert_not_called()
            mock_radarr.delete_movie_file.assert_not_called()


class TestLiveRejectFlow:
    @pytest.mark.asyncio
    async def test_reject_blocklist_delete_and_research(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "MAX_RETRIES": "2"
        }):
            radarr_download_event["source"] = "radarr"

            mock_radarr = AsyncMock()
            mock_radarr.get_movie.return_value = {
                "id": 123,
                "title": "Test Movie",
                "monitored": True,
                "tags": []
            }
            mock_radarr.get_tag_labels.return_value = []
            mock_radarr.find_grab_history_id.return_value = 999
            mock_radarr.get_releases.return_value = [_approved_alternative()]
            mock_radarr.get_blocklist.return_value = []
            queued = {"on": False}

            async def grab_and_queue(*args, **kwargs):
                queued["on"] = True
                return {}

            async def queue():
                if not queued["on"]:
                    return []
                return [{
                    "movieId": 123,
                    "title": "Test.Movie.2024.1080p.WEB.x264.ENG.PT-BR",
                    "downloadId": "alt-dl",
                }]

            mock_radarr.grab_release.side_effect = grab_and_queue
            mock_radarr.get_queue.side_effect = queue
            mock_radarr.get_history.return_value = []
            mock_radarr.close = AsyncMock()

            mock_bazarr = AsyncMock()
            mock_bazarr.sync_movies = AsyncMock()
            mock_bazarr.get_movie_by_radarr_id.return_value = {"id": 7, "radarrId": 123}
            mock_bazarr.get_movie_providers.return_value = []
            mock_bazarr.close = AsyncMock()

            with patch("src.processor.RadarrClient", return_value=mock_radarr), \
                 patch("src.processor.BazarrClient", return_value=mock_bazarr), \
                 patch("asyncio.sleep", new_callable=AsyncMock):
                await process_radarr_event(radarr_download_event)

            mock_bazarr.get_movie_providers.assert_awaited_with(7)
            mock_radarr.mark_failed.assert_not_called()
            mock_radarr.grab_release.assert_awaited_with("alt-guid", 3)
            mock_radarr.delete_movie_file.assert_awaited_with(456)
            mock_radarr.set_movie_monitored.assert_awaited_with(123, True)
            mock_radarr.search_movie.assert_not_called()

            state_file = os.path.join(temp_config_dir, "state.json")
            assert os.path.exists(state_file)
            with open(state_file) as f:
                state = json.load(f)
            assert state["movie:123"]["attempts"] == 1


class TestSonarrWebhookType:
    @pytest.mark.asyncio
    async def test_skips_anime_series_type_field(self, temp_config_dir, sonarr_anime_event):
        from src.processor import process_sonarr_event

        sonarr_anime_event["series"].pop("seriesType", None)
        sonarr_anime_event["series"]["type"] = "anime"
        sonarr_anime_event["source"] = "sonarr"

        mock_sonarr = AsyncMock()
        mock_sonarr.get_series.return_value = {
            "id": 150,
            "title": "Anime Series",
            "seriesType": "anime",
            "monitored": True,
            "tags": []
        }
        mock_sonarr.get_tag_labels.return_value = []
        mock_sonarr.close = AsyncMock()

        mock_bazarr = AsyncMock()
        mock_bazarr.close = AsyncMock()

        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir, "BAZARR_SYNC_WAIT_SECONDS": "0"}), \
             patch("src.processor.SonarrClient", return_value=mock_sonarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_sonarr_event(sonarr_anime_event)

            mock_log.assert_called()
            assert mock_log.call_args[0][0]["reason"] == "anime_or_excluded_tag"
            mock_sonarr.mark_failed.assert_not_called()


def _approved_alternative(title="Test.Movie.2024.1080p.WEB.x264.ENG.PT-BR", guid="alt-guid", indexer_id=3):
    return {
        "title": title,
        "guid": guid,
        "indexerId": indexer_id,
        "approved": True,
        "rejected": False,
        "customFormatScore": 100,
        "qualityWeight": 50,
        "rejections": [],
    }


def _movie_mocks():
    mock_radarr = AsyncMock()
    mock_radarr.get_movie.return_value = {
        "id": 123,
        "title": "Test Movie",
        "monitored": True,
        "tags": []
    }
    mock_radarr.get_tag_labels.return_value = []
    mock_radarr.find_grab_history_id.return_value = 999
    mock_radarr.get_releases.return_value = [_approved_alternative()]
    mock_radarr.get_blocklist.return_value = []
    queued = {"n": 0}

    async def grab_and_queue(*args, **kwargs):
        queued["n"] += 1
        return {}

    async def queue():
        if not queued["n"]:
            return []
        return [{
            "movieId": 123,
            "title": "Test.Movie.2024.1080p.WEB.x264.ENG.PT-BR",
            "downloadId": f"alt-dl-{queued['n']}",
        }]

    mock_radarr.grab_release.side_effect = grab_and_queue
    mock_radarr.get_queue.side_effect = queue
    mock_radarr.get_history.return_value = []
    mock_radarr.set_movie_monitored.return_value = {"id": 123, "monitored": True}
    mock_radarr.close = AsyncMock()
    mock_bazarr = AsyncMock()
    mock_bazarr.sync_movies = AsyncMock()
    mock_bazarr.get_movie_by_radarr_id.return_value = {"id": 1, "radarrId": 123}
    mock_bazarr.get_movie_providers.return_value = []
    mock_bazarr.close = AsyncMock()
    return mock_radarr, mock_bazarr


class TestRequiredLanguages:
    @pytest.mark.asyncio
    async def test_keeps_when_both_languages_embedded(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng / pob"
        mock_radarr, mock_bazarr = _movie_mocks()

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "REQUIRED_LANGUAGES": "en,pt-BR",
            "REQUIRE_ALL_LANGUAGES": "true",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "keep"
        assert decision["reason"] == "embedded_subtitles"
        assert decision["languages"]["en"]["source"] == "embedded"
        assert decision["languages"]["pt-BR"]["source"] == "embedded"
        mock_bazarr.get_movie_providers.assert_not_called()

    @pytest.mark.asyncio
    async def test_keeps_en_embedded_and_pt_br_from_bazarr(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng"
        mock_radarr, mock_bazarr = _movie_mocks()
        mock_bazarr.get_movie_providers.return_value = [
            {
                "provider": "opensubtitles",
                "language": "en",
                "score": 95,
                "forced": "False",
            },
            {
                "provider": "legendasdivx",
                "language": "pb",
                "score": 91,
                "forced": "False",
            },
        ]

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "keep"
        assert decision["reason"] == "languages_covered"
        assert decision["languages"]["en"]["source"] == "embedded"
        assert decision["languages"]["pt-BR"]["source"] == "bazarr"
        assert decision["languages"]["pt-BR"]["provider"] == "legendasdivx"
        assert decision["languages"]["pt-BR"]["score"] == 91
        mock_bazarr.get_movie_providers.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_en_embedded_pt_br_missing_retries_then_keeps_for_translation(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng"
        mock_radarr, mock_bazarr = _movie_mocks()

        env = {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "MAX_RETRIES": "2",
        }
        with patch.dict(os.environ, env), \
             patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.add_to_whisper_queue", new_callable=AsyncMock) as mock_whisper, \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)
            first = mock_log.call_args[0][0]
            assert first["action"] == "reject"
            assert first["reason"] == "missing_pt_br"
            assert first["languages"]["en"]["source"] == "embedded"
            assert first["languages"]["pt-BR"] == "missing"
            mock_radarr.grab_release.assert_awaited()
            mock_radarr.mark_failed.assert_not_called()
            mock_whisper.assert_not_called()

            mock_radarr.mark_failed.reset_mock()
            mock_radarr.delete_movie_file.reset_mock()
            mock_radarr.search_movie.reset_mock()
            await process_radarr_event(radarr_download_event)
            second = mock_log.call_args[0][0]
            assert second["action"] == "reject"
            assert second["attempt"] == 2

            mock_radarr.mark_failed.reset_mock()
            mock_radarr.delete_movie_file.reset_mock()
            mock_radarr.search_movie.reset_mock()
            await process_radarr_event(radarr_download_event)
            third = mock_log.call_args[0][0]
            assert third["action"] == "keep"
            assert third["reason"] == "keep_pt_br_via_translation"
            assert third["languages"]["en"]["source"] == "embedded"
            assert third["languages"]["pt-BR"] == "missing"
            mock_whisper.assert_not_called()
            mock_radarr.mark_failed.assert_not_called()
            mock_radarr.delete_movie_file.assert_not_called()

        with open(os.path.join(temp_config_dir, "state.json")) as f:
            state = json.load(f)
        assert state["movie:123"]["attempts"] == 2
        assert state["movie:123"].get("whisper_fallback") is not True

    @pytest.mark.asyncio
    async def test_nothing_anywhere_follows_existing_reject_path(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        mock_radarr, mock_bazarr = _movie_mocks()

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "MAX_RETRIES": "2",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "reject"
        assert decision["reason"] == "no_subtitles"
        assert decision["languages"]["en"] == "missing"
        assert decision["languages"]["pt-BR"] == "missing"
        mock_radarr.mark_failed.assert_not_called()
        mock_radarr.delete_movie_file.assert_awaited_with(456)
        mock_radarr.grab_release.assert_awaited_with("alt-guid", 3)
        mock_radarr.search_movie.assert_not_called()

    @pytest.mark.asyncio
    async def test_pt_only_embedded_and_en_from_bazarr(self, temp_config_dir, radarr_download_event):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "pt-PT"
        mock_radarr, mock_bazarr = _movie_mocks()
        mock_bazarr.get_movie_providers.return_value = [
            {
                "provider": "opensubtitles",
                "language": "en",
                "score": 90,
                "forced": "False",
            }
        ]

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "keep"
        assert decision["reason"] == "languages_covered"
        assert decision["languages"]["pt-BR"]["source"] == "embedded"
        assert decision["languages"]["en"]["source"] == "bazarr"
        assert decision["languages"]["en"]["provider"] == "opensubtitles"
        mock_bazarr.get_movie_providers.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_anime_skip_unchanged(self, temp_config_dir, sonarr_anime_event):
        from src.processor import process_sonarr_event

        sonarr_anime_event["source"] = "sonarr"
        mock_sonarr = AsyncMock()
        mock_sonarr.get_series.return_value = {
            "id": 150,
            "title": "Anime Series",
            "seriesType": "anime",
            "monitored": True,
            "tags": []
        }
        mock_sonarr.get_tag_labels.return_value = []
        mock_sonarr.close = AsyncMock()
        mock_bazarr = AsyncMock()
        mock_bazarr.close = AsyncMock()

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "REQUIRED_LANGUAGES": "en,pt-BR",
            "REQUIRE_ALL_LANGUAGES": "true",
        }), patch("src.processor.SonarrClient", return_value=mock_sonarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_sonarr_event(sonarr_anime_event)

        assert mock_log.call_args[0][0]["reason"] == "anime_or_excluded_tag"
        mock_sonarr.mark_failed.assert_not_called()
        mock_bazarr.get_episode_providers.assert_not_called()

    @pytest.mark.asyncio
    async def test_require_all_false_keeps_english_only_embedded(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng"
        mock_radarr, mock_bazarr = _movie_mocks()

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "true",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
            "REQUIRE_ALL_LANGUAGES": "false",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "keep"
        assert decision["reason"] == "embedded_subtitles"
        mock_bazarr.get_movie_providers.assert_not_called()

    @pytest.mark.asyncio
    async def test_sonarr_retry_state_uses_episode_id(self, temp_config_dir, sonarr_download_event):
        from src.processor import process_sonarr_event

        sonarr_download_event["source"] = "sonarr"
        mock_sonarr = AsyncMock()
        mock_sonarr.get_series.return_value = {
            "id": 100,
            "title": "Test Series",
            "seriesType": "standard",
            "monitored": True,
            "tags": []
        }
        mock_sonarr.get_tag_labels.return_value = []
        mock_sonarr.get_episode.return_value = {"id": 200, "monitored": True}
        mock_sonarr.get_episodes_by_file_id.return_value = [{"id": 200, "episodeFileId": 300}]
        mock_sonarr.find_grab_history_id.return_value = 55
        mock_sonarr.get_releases.return_value = [
            _approved_alternative("Test.Series.S01E05.1080p.BluRay.x264.ENG.PT-BR", "ep-guid", 4)
        ]
        mock_sonarr.get_blocklist.return_value = []
        mock_sonarr.get_history.return_value = []
        queued = {"on": False}

        async def grab_and_queue(*args, **kwargs):
            queued["on"] = True
            return {}

        async def queue():
            if not queued["on"]:
                return []
            return [{
                "episodeId": 200,
                "title": "Test.Series.S01E05.1080p.BluRay.x264.ENG.PT-BR",
                "downloadId": "ep-dl",
            }]

        mock_sonarr.grab_release.side_effect = grab_and_queue
        mock_sonarr.get_queue.side_effect = queue
        mock_sonarr.close = AsyncMock()
        mock_bazarr = AsyncMock()
        mock_bazarr.sync_series = AsyncMock()
        mock_bazarr.get_episode_by_sonarr_id.return_value = {"id": 9, "sonarrEpisodeId": 200}
        mock_bazarr.get_episode_providers.return_value = []
        mock_bazarr.close = AsyncMock()

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.SonarrClient", return_value=mock_sonarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock):
            await process_sonarr_event(sonarr_download_event)

        mock_sonarr.delete_episode_file.assert_awaited()
        with open(os.path.join(temp_config_dir, "state.json")) as f:
            state = json.load(f)
        assert "episode:200" in state
        assert state["episode:200"]["attempts"] == 1
        assert "episodefile:300" not in state


class TestSafeRejectPath:
    @pytest.mark.asyncio
    async def test_no_alternative_keeps_file_without_delete(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng"
        mock_radarr, mock_bazarr = _movie_mocks()
        mock_radarr.get_releases.return_value = [
            {
                "title": "Test.Movie.2024.1080p.BluRay.x264",
                "guid": "current-guid",
                "indexerId": 1,
                "approved": True,
            }
        ]

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.add_to_whisper_queue", new_callable=AsyncMock) as mock_whisper, \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "keep"
        assert decision["reason"] == "keep_no_alternative"
        assert decision["note"] == "keep_pt_br_via_translation"
        mock_radarr.mark_failed.assert_not_called()
        mock_radarr.delete_movie_file.assert_not_called()
        mock_radarr.grab_release.assert_not_called()
        mock_whisper.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_alternative_missing_english_queues_whisper(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        mock_radarr, mock_bazarr = _movie_mocks()
        mock_radarr.get_releases.return_value = []

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.add_to_whisper_queue", new_callable=AsyncMock) as mock_whisper, \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["reason"] == "keep_no_alternative"
        mock_radarr.delete_movie_file.assert_not_called()
        mock_whisper.assert_called_once()

    @pytest.mark.asyncio
    async def test_alternative_path_delete_remonitor_then_direct_grab(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        mock_radarr, mock_bazarr = _movie_mocks()
        call_order = []

        def track(name):
            def _inner(*args, **kwargs):
                call_order.append(name)
                return {"id": 123, "monitored": True} if name == "remonitor" else {}
            return _inner

        mock_radarr.mark_failed.side_effect = track("mark_failed")
        mock_radarr.delete_movie_file.side_effect = track("delete")
        mock_radarr.set_movie_monitored.side_effect = track("remonitor")
        queued = {"on": False}

        async def grab_and_track(*args, **kwargs):
            call_order.append("grab")
            queued["on"] = True
            return {}

        async def queue():
            if not queued["on"]:
                return []
            return [{
                "movieId": 123,
                "title": "Test.Movie.2024.1080p.WEB.x264.ENG.PT-BR",
                "downloadId": "alt-dl",
            }]

        mock_radarr.grab_release.side_effect = grab_and_track
        mock_radarr.get_queue.side_effect = queue
        mock_radarr.get_movie.return_value = {
            "id": 123, "title": "Test Movie", "monitored": True, "tags": [], "hasFile": True, "movieFileId": 456,
        }
        mock_radarr.get_history.return_value = []

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        assert call_order == ["grab", "delete", "remonitor"]
        mock_radarr.search_movie.assert_not_called()
        decision = mock_log.call_args[0][0]
        assert decision["action"] == "reject"
        assert decision["grabbed"] is True

    @pytest.mark.asyncio
    async def test_grab_failure_falls_back_and_logs_grab_failed(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        mock_radarr, mock_bazarr = _movie_mocks()
        mock_radarr.grab_release.side_effect = RuntimeError("indexer refused")
        mock_radarr.get_queue.return_value = []

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        mock_radarr.delete_movie_file.assert_not_called()
        mock_radarr.search_movie.assert_not_called()
        reasons = [call.args[0]["reason"] for call in mock_log.call_args_list]
        assert "grab_unconfirmed" in reasons
        from src.journal import load_pending_jobs
        assert load_pending_jobs(temp_config_dir) == {}

    @pytest.mark.asyncio
    async def test_sonarr_no_alternative_and_direct_grab(
        self, temp_config_dir, sonarr_download_event
    ):
        from src.processor import process_sonarr_event

        sonarr_download_event["source"] = "sonarr"
        mock_sonarr = AsyncMock()
        mock_sonarr.get_series.return_value = {
            "id": 100,
            "title": "Test Series",
            "seriesType": "standard",
            "monitored": True,
            "tags": []
        }
        mock_sonarr.get_tag_labels.return_value = []
        mock_sonarr.get_episode.return_value = {"id": 200, "monitored": True}
        mock_sonarr.get_episodes_by_file_id.return_value = [{"id": 200, "episodeFileId": 300}]
        mock_sonarr.find_grab_history_id.return_value = 55
        mock_sonarr.get_releases.return_value = []
        mock_sonarr.get_blocklist.return_value = []
        mock_sonarr.close = AsyncMock()
        mock_bazarr = AsyncMock()
        mock_bazarr.sync_series = AsyncMock()
        mock_bazarr.get_episode_by_sonarr_id.return_value = {"id": 9, "sonarrEpisodeId": 200}
        mock_bazarr.get_episode_providers.return_value = []
        mock_bazarr.close = AsyncMock()

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.SonarrClient", return_value=mock_sonarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_sonarr_event(sonarr_download_event)

        assert mock_log.call_args[0][0]["reason"] == "keep_no_alternative"
        mock_sonarr.delete_episode_file.assert_not_called()

        mock_sonarr.get_releases.return_value = [
            _approved_alternative("Test.Series.S01E05.1080p.BluRay.x264.ENG.PT-BR", "ep-guid", 4)
        ]
        mock_sonarr.get_history.return_value = []
        call_order = []
        queued = {"on": False}

        async def queue():
            if not queued["on"]:
                return []
            return [{
                "episodeId": 200,
                "title": "Test.Series.S01E05.1080p.BluRay.x264.ENG.PT-BR",
                "downloadId": "ep-dl",
            }]

        mock_sonarr.get_queue.side_effect = queue

        def track(name):
            def _inner(*args, **kwargs):
                call_order.append(name)
                return [] if name == "remonitor" else {}
            return _inner

        mock_sonarr.mark_failed.side_effect = track("mark_failed")
        mock_sonarr.delete_episode_file.side_effect = track("delete")
        mock_sonarr.set_episodes_monitored.side_effect = track("remonitor")
        async def grab_and_track(*args, **kwargs):
            call_order.append("grab")
            queued["on"] = True
            return {}

        mock_sonarr.grab_release.side_effect = grab_and_track

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.SonarrClient", return_value=mock_sonarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock):
            await process_sonarr_event(sonarr_download_event)

        assert call_order == ["grab", "delete", "remonitor"]
        mock_sonarr.set_episodes_monitored.assert_awaited_with([200], True)
        mock_sonarr.grab_release.assert_awaited_with("ep-guid", 4)
        mock_sonarr.search_episode.assert_not_called()


def _cutoff_release(
    title="Other.Movie.2024.1080p.WEB.x264",
    guid="cutoff-guid",
    indexer_id=7,
    indexer="NinjaCentral",
    rejections=None,
):
    return {
        "title": title,
        "guid": guid,
        "indexerId": indexer_id,
        "indexer": indexer,
        "approved": False,
        "rejected": True,
        "customFormatScore": 50,
        "qualityWeight": 40,
        "rejections": rejections if rejections is not None else [
            "Existing file meets cutoff: WEB 1080p [EN]"
        ],
    }


class TestUsableAlternatives:
    def test_cutoff_only_rejection_counts_as_usable(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [_cutoff_release()],
            "Broken.Lance.2024.1080p.WEB.H264-Altansar",
        )
        assert chosen is not None
        assert chosen["guid"] == "cutoff-guid"

    def test_cutoff_rejection_object_counts_as_usable(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [_cutoff_release(rejections=[{"reason": "Existing file meets cutoff: WEB 1080p [EN]"}])],
            "Broken.Lance.2024.1080p.WEB.H264-Altansar",
        )
        assert chosen is not None

    def test_cutoff_plus_another_rejection_does_not_count(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [_cutoff_release(rejections=[
                "Existing file meets cutoff: WEB 1080p [EN]",
                "Release is blocklisted",
            ])],
            "Broken.Lance.2024.1080p.WEB.H264-Altansar",
        )
        assert chosen is None

    def test_av1_custom_format_minimum_rejection_does_not_count(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [_cutoff_release(rejections=[
                "Custom Formats AV1 have score -10000 below Movie's profile minimum 0"
            ])],
            "Broken.Lance.2024.1080p.WEB.H264-Altansar",
        )
        assert chosen is None

    def test_same_title_from_different_indexer_is_excluded(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [
                _cutoff_release(
                    title="Broken.Lance.2024.1080p.WEB.H264-Altansar",
                    guid="ninja-guid",
                    indexer="NinjaCentral",
                    rejections=["Existing file meets cutoff: WEB 1080p [EN]"],
                ),
                _cutoff_release(
                    title="Broken.Lance.2024.1080p.WEB.H264-GROUP",
                    guid="other-guid",
                    indexer="DrunkenSlug",
                ),
            ],
            "Broken.Lance.2024.1080p.WEB.H264-Altansar",
        )
        assert chosen is not None
        assert chosen["guid"] == "other-guid"

    def test_previously_rejected_title_is_excluded(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [
                _cutoff_release(
                    title="Broken.Lance.2024.1080p.WEB.H264-Altansar",
                    guid="ninja-guid",
                    indexer="NinjaCentral",
                )
            ],
            "Some.Other.Current.Release",
            rejected_titles=["broken.lance.2024.1080p.web.h264-altansar"],
        )
        assert chosen is None

    def test_sonarr_cutoff_only_rejection_counts_as_usable(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [_cutoff_release(
                title="Test.Series.S01E05.1080p.BluRay.x264",
                guid="sonarr-guid",
                rejections=["Existing file meets cutoff: WEB 1080p"],
            )],
            "Test.Series.S01E05.1080p.WEB.x264",
        )
        assert chosen is not None
        assert chosen["guid"] == "sonarr-guid"

    def test_sonarr_custom_format_minimum_rejection_does_not_count(self):
        from src.processor import pick_best_alternative

        chosen = pick_best_alternative(
            [_cutoff_release(
                title="Test.Series.S01E05.1080p.AV1",
                rejections=["Custom Formats AV1 have score -10000 below Series profile minimum 0"],
            )],
            "Test.Series.S01E05.1080p.WEB.x264",
        )
        assert chosen is None


class TestSubtitleEvidenceAlternatives:
    def test_broken_lance_altansar_kept_over_lama_without_evidence(self):
        from src.processor import pick_better_alternative

        coverage = {"en": {"source": "embedded"}, "pt-BR": None}
        lama = _approved_alternative(
            "Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA", "lama-guid", 8
        )
        lama["customFormatScore"] = 500
        chosen, passed_over = pick_better_alternative([lama], coverage, [])
        assert chosen is None
        assert passed_over[0]["title"].endswith("LAMA")
        assert passed_over[0]["reason"] == "loses_covered_language:en"

    @pytest.mark.asyncio
    async def test_broken_lance_import_keeps_altansar(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movie"]["title"] = "Broken Lance"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng"
        radarr_download_event["movieFile"]["sceneName"] = "Broken.Lance.2024.1080p.WEB.H264-Altansar"
        radarr_download_event["release"]["releaseTitle"] = "Broken.Lance.2024.1080p.WEB.H264-Altansar"
        mock_radarr, mock_bazarr = _movie_mocks()
        lama = _approved_alternative(
            "Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA", "lama-guid", 8
        )
        lama["customFormatScore"] = 500
        mock_radarr.get_releases.return_value = [lama]

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "keep"
        assert decision["reason"] == "keep_no_better_alternative"
        assert decision["passed_over"][0]["title"].endswith("LAMA")
        mock_radarr.delete_movie_file.assert_not_called()
        mock_radarr.grab_release.assert_not_called()

    def test_matching_release_evidence_qualifies_without_reusing_score(self):
        from src.processor import pick_better_alternative

        coverage = {"en": None, "pt-BR": None}
        alternative = _approved_alternative(
            "Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA", "lama-guid", 8
        )
        providers = [{
            "provider": "opensubtitles",
            "language": "pb",
            "score": 12,
            "forced": "False",
            "matches": ["hash"],
            "release_info": ["Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA"],
        }]
        chosen, _passed = pick_better_alternative([alternative], coverage, providers)
        assert chosen is not None
        assert chosen["evidence"]["pt-BR"] == "bazarr_release_match"

    def test_explicit_language_in_title_qualifies(self):
        from src.processor import pick_better_alternative

        coverage = {"en": {"source": "embedded"}, "pt-BR": None}
        alternative = _approved_alternative(
            "Broken.Lance.2024.1080p.WEB.H264.ENG.PT-BR-GROUP", "lang-guid", 2
        )
        chosen, _passed = pick_better_alternative([alternative], coverage, [])
        assert chosen is not None
        assert "en" in chosen["languages"]
        assert "pt-BR" in chosen["languages"]

    def test_loss_of_already_covered_language_does_not_qualify(self):
        from src.processor import pick_better_alternative

        coverage = {"en": {"source": "embedded"}, "pt-BR": None}
        alternative = _approved_alternative(
            "Broken.Lance.2024.1080p.WEBRip.PT-BR-LAMA", "pt-guid", 8
        )
        chosen, passed_over = pick_better_alternative([alternative], coverage, [])
        assert chosen is None
        assert passed_over[0]["reason"] == "loses_covered_language:en"

    def test_generic_webdl_custom_format_is_not_evidence(self):
        from src.processor import alternative_subtitle_evidence

        evidence = alternative_subtitle_evidence(
            "Broken.Lance.2024.1080p.AMZN.WEB-DL.DDP5.1-GROUP",
            [],
        )
        assert evidence == {}

    @pytest.mark.asyncio
    async def test_bazarr_error_keeps_file(
        self, temp_config_dir, radarr_download_event
    ):
        from src.processor import process_radarr_event

        radarr_download_event["source"] = "radarr"
        radarr_download_event["movieFile"]["mediaInfo"]["subtitles"] = "eng"
        radarr_download_event["release"]["releaseTitle"] = "Broken.Lance.2024.1080p.WEB.H264-Altansar"
        mock_radarr, mock_bazarr = _movie_mocks()
        mock_bazarr.get_movie_providers.side_effect = RuntimeError("Bazarr unreachable")
        mock_radarr.get_releases.return_value = [
            _approved_alternative("Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA.ENG.PT-BR", "lama-guid", 8)
        ]

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.RadarrClient", return_value=mock_radarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_radarr_event(radarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["action"] == "keep"
        assert decision["reason"] == "keep_bazarr_error"
        mock_radarr.delete_movie_file.assert_not_called()
        mock_radarr.mark_failed.assert_not_called()

    @pytest.mark.asyncio
    async def test_sonarr_variant_keeps_english_release_without_evidence(
        self, temp_config_dir, sonarr_download_event
    ):
        from src.processor import process_sonarr_event

        sonarr_download_event["source"] = "sonarr"
        sonarr_download_event["episodeFile"]["mediaInfo"]["subtitles"] = "eng"
        sonarr_download_event["release"]["releaseTitle"] = "Test.Series.S01E05.1080p.WEB.H264-Altansar"
        mock_sonarr = AsyncMock()
        mock_sonarr.get_series.return_value = {
            "id": 100,
            "title": "Test Series",
            "seriesType": "standard",
            "monitored": True,
            "tags": [],
        }
        mock_sonarr.get_tag_labels.return_value = []
        mock_sonarr.get_episode.return_value = {"id": 200, "monitored": True}
        mock_sonarr.get_episodes_by_file_id.return_value = [{"id": 200, "episodeFileId": 300}]
        mock_sonarr.get_releases.return_value = [
            _approved_alternative("Test.Series.S01E05.1080p.WEBRip.X264-LAMA", "lama-guid", 8)
        ]
        mock_sonarr.get_blocklist.return_value = []
        mock_sonarr.close = AsyncMock()
        mock_bazarr = AsyncMock()
        mock_bazarr.sync_series = AsyncMock()
        mock_bazarr.get_episode_by_sonarr_id.return_value = {"id": 9, "sonarrEpisodeId": 200}
        mock_bazarr.get_episode_providers.return_value = []
        mock_bazarr.close = AsyncMock()

        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "DRY_RUN": "false",
            "BAZARR_SYNC_WAIT_SECONDS": "0",
        }), patch("src.processor.SonarrClient", return_value=mock_sonarr), \
             patch("src.processor.BazarrClient", return_value=mock_bazarr), \
             patch("asyncio.sleep", new_callable=AsyncMock), \
             patch("src.processor.log_decision", new_callable=AsyncMock) as mock_log:
            await process_sonarr_event(sonarr_download_event)

        decision = mock_log.call_args[0][0]
        assert decision["reason"] == "keep_no_better_alternative"
        assert decision["passed_over"]
        mock_sonarr.delete_episode_file.assert_not_called()

    def test_paper_tiger_multi_is_not_subtitle_evidence(self):
        from src.processor import alternative_subtitle_evidence, pick_better_alternative

        title = "Paper.Tiger.2026.MULTi.CA.1080p.WEB.H264-SUPPLY"
        assert alternative_subtitle_evidence(title, []) == {}
        coverage = {"en": {"source": "embedded"}, "pt-BR": None}
        chosen, passed_over = pick_better_alternative(
            [_approved_alternative(title, "supply-guid", 5)],
            coverage,
            [],
        )
        assert chosen is None
        assert passed_over[0]["reason"] == "loses_covered_language:en"

    def test_multisub_marker_does_not_name_languages(self):
        from src.processor import alternative_subtitle_evidence

        assert alternative_subtitle_evidence(
            "Paper.Tiger.2026.1080p.WEB.H264.MultiSub-SUPPLY", []
        ) == {}
        assert alternative_subtitle_evidence(
            "Paper.Tiger.2026.1080p.WEB.H264.MULTI-SUBS-SUPPLY", []
        ) == {}

    def test_audio_language_words_are_not_subtitle_evidence(self):
        from src.processor import alternative_subtitle_evidence

        assert alternative_subtitle_evidence(
            "Paper.Tiger.2026.1080p.WEB.H264.DUAL.AUDIO.ENG.PT-BR-SUPPLY", []
        ) == {}
        assert alternative_subtitle_evidence(
            "Paper.Tiger.2026.1080p.WEB.H264.DUBBED.ENG-SUPPLY", []
        ) == {}
        evidence = alternative_subtitle_evidence(
            "Paper.Tiger.2026.MULTi.1080p.WEB.H264.ENG.SUBS-SUPPLY", []
        )
        assert evidence == {"en": "title"}

    def test_release_group_requires_whole_token_and_strips_extension(self):
        from src.processor import subtitle_release_matches_alternative

        assert subtitle_release_matches_alternative(
            "Movie.2026.1080p.WEB.H264-ADHD.srt",
            "Movie.2026.1080p.WEB.H264-DH",
        ) is False
        assert subtitle_release_matches_alternative(
            "Movie.2026.1080p.WEB.H264-DH.srt",
            "Movie.2026.1080p.WEB.H264-DH.mkv",
        ) is True

    def test_bazarr_match_does_not_require_score_against_current_file(self):
        from src.processor import alternative_subtitle_evidence

        evidence = alternative_subtitle_evidence(
            "Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA",
            [{
                "provider": "opensubtitles",
                "language": "pb",
                "score": 12,
                "forced": "False",
                "release_info": ["Broken.Lance.2024.1080p.WEBRip.X264.AAC-LAMA.srt"],
            }],
        )
        assert evidence["pt-BR"] == "bazarr_release_match"
