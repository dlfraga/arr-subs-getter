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
            
            mock_state = AsyncMock()
            mock_state.get_retry_count.return_value = 0
            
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
            mock_radarr.mark_failed.assert_awaited_with(999)
            mock_radarr.delete_movie_file.assert_awaited_with(456)
            mock_radarr.search_movie.assert_awaited_with(123)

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
            mock_radarr.mark_failed.assert_awaited()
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
        mock_radarr.mark_failed.assert_awaited_with(999)
        mock_radarr.delete_movie_file.assert_awaited_with(456)
        mock_radarr.search_movie.assert_awaited_with(123)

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
        mock_sonarr.find_grab_history_id.return_value = 55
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

        with open(os.path.join(temp_config_dir, "state.json")) as f:
            state = json.load(f)
        assert "episode:200" in state
        assert "episodefile:300" not in state
