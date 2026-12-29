"""Pytest configuration and fixtures."""

import asyncio
import json
import os
import tempfile
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from src.state import StateManager


@pytest.fixture
def temp_config_dir():
    """Create a temporary config directory."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield tmpdir


@pytest.fixture(autouse=True)
def reset_global_state():
    from src.state import state_manager
    state_manager._loaded = False
    state_manager._state = {}
    from src.processor import event_queue
    event_queue._accepting = True
    event_queue._processing = False
    event_queue._restored = False
    event_queue._queue = None
    event_queue._stop_event = None
    event_queue._lock = None
    yield
    state_manager._loaded = False
    state_manager._state = {}
    event_queue._accepting = True
    event_queue._processing = False
    event_queue._restored = False
    event_queue._queue = None
    event_queue._stop_event = None
    event_queue._lock = None


@pytest.fixture
def test_config(temp_config_dir):
    """Create a test configuration."""
    with patch.dict(os.environ, {
        "CONFIG_PATH": temp_config_dir,
        "DATA_PATH": temp_config_dir,
        "DRY_RUN": "true",
        "RADARR_URL": "http://localhost:7878",
        "RADARR_API_KEY": "test-radarr-key",
        "SONARR_URL": "http://localhost:8989",
        "SONARR_API_KEY": "test-sonarr-key",
        "BAZARR_URL": "http://localhost:6767",
        "BAZARR_API_KEY": "test-bazarr-key",
        "MAX_RETRIES": "2",
        "MIN_SCORE_MOVIE": "80",
        "MIN_SCORE_EPISODE": "90",
        "BAZARR_SYNC_WAIT_SECONDS": "0",
        "EXCLUDED_TAGS": "anime",
    }):
        from src.config import Config
        yield Config()


@pytest.fixture
def state_manager(temp_config_dir):
    """Create a fresh state manager with temp config."""
    return StateManager(config_path=temp_config_dir)


@pytest.fixture
def radarr_download_event():
    """Sample Radarr download event."""
    return {
        "eventType": "Download",
        "movie": {
            "id": 123,
            "title": "Test Movie",
            "year": 2024,
            "folderPath": "/movies/Test Movie (2024)",
            "tags": [1]
        },
        "movieFile": {
            "id": 456,
            "path": "/movies/Test Movie (2024)/Test.Movie.2024.1080p.BluRay.x264.mkv",
            "sceneName": "Test.Movie.2024.1080p.BluRay.x264",
            "mediaInfo": {
                "audioLanguages": "English",
                "subtitles": ""
            }
        },
        "release": {
            "releaseTitle": "Test.Movie.2024.1080p.BluRay.x264"
        },
        "downloadId": "abc123"
    }


@pytest.fixture
def sonarr_download_event():
    """Sample Sonarr download event."""
    return {
        "eventType": "Download",
        "series": {
            "id": 100,
            "title": "Test Series",
            "seriesType": "standard",
            "tags": []
        },
        "episodes": [
            {
                "id": 200,
                "seasonNumber": 1,
                "episodeNumber": 5,
                "title": "Test Episode"
            }
        ],
        "episodeFile": {
            "id": 300,
            "path": "/tv/Test Series/Season 01/Test.Series.S01E05.1080p.WEB.x264.mkv",
            "sceneName": "Test.Series.S01E05.1080p.WEB.x264",
            "mediaInfo": {
                "audioLanguages": "English",
                "subtitles": ""
            }
        },
        "release": {
            "releaseTitle": "Test.Series.S01E05.1080p.WEB.x264"
        },
        "downloadId": "xyz789"
    }


@pytest.fixture
def sonarr_multi_episode_event():
    """Sample Sonarr multi-episode download event."""
    return {
        "eventType": "Download",
        "series": {
            "id": 100,
            "title": "Test Series",
            "seriesType": "standard",
            "tags": []
        },
        "episodes": [
            {
                "id": 201,
                "seasonNumber": 1,
                "episodeNumber": 1,
                "title": "Episode One"
            },
            {
                "id": 202,
                "seasonNumber": 1,
                "episodeNumber": 2,
                "title": "Episode Two"
            },
            {
                "id": 203,
                "seasonNumber": 1,
                "episodeNumber": 3,
                "title": "Episode Three"
            }
        ],
        "episodeFile": {
            "id": 300,
            "path": "/tv/Test Series/Season 01/Test.Series.S01E01-E03.1080p.WEB.x264.mkv",
            "sceneName": "Test.Series.S01E01-E03.1080p.WEB.x264",
            "mediaInfo": {
                "audioLanguages": "English",
                "subtitles": ""
            }
        },
        "release": {
            "releaseTitle": "Test.Series.S01E01-E03.1080p.WEB.x264"
        },
        "downloadId": "multi123"
    }


@pytest.fixture
def test_webhook_event():
    """Sample test webhook event."""
    return {
        "eventType": "Test"
    }


@pytest.fixture
def radarr_anime_event():
    """Sample Radarr event with anime tag."""
    return {
        "eventType": "Download",
        "movie": {
            "id": 789,
            "title": "Anime Movie",
            "year": 2024,
            "folderPath": "/movies/Anime Movie (2024)",
            "tags": [2]
        },
        "movieFile": {
            "id": 999,
            "path": "/movies/Anime Movie (2024)/Anime.Movie.2024.1080p.BluRay.x264.mkv",
            "mediaInfo": {
                "audioLanguages": "Japanese",
                "subtitles": ""
            }
        },
        "downloadId": "anime123"
    }


@pytest.fixture
def sonarr_anime_event():
    """Sample Sonarr anime event."""
    return {
        "eventType": "Download",
        "series": {
            "id": 150,
            "title": "Anime Series",
            "seriesType": "anime",
            "tags": []
        },
        "episodes": [
            {
                "id": 250,
                "seasonNumber": 1,
                "episodeNumber": 1,
                "title": "First Episode"
            }
        ],
        "episodeFile": {
            "id": 350,
            "path": "/tv/Anime Series/Season 01/Anime.Series.S01E01.1080p.mkv",
            "mediaInfo": {
                "audioLanguages": "Japanese",
                "subtitles": ""
            }
        },
        "downloadId": "anime456"
    }


@pytest.fixture
def ffprobe_english_subs_output():
    """FFprobe output with English subtitles."""
    return {
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "h264"
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "aac",
                "tags": {
                    "language": "eng"
                }
            },
            {
                "index": 2,
                "codec_type": "subtitle",
                "codec_name": "subrip",
                "disposition": {
                    "forced": 0
                },
                "tags": {
                    "language": "eng",
                    "title": "English"
                }
            }
        ]
    }


@pytest.fixture
def ffprobe_no_subs_output():
    """FFprobe output without subtitles."""
    return {
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "h264"
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "aac",
                "tags": {
                    "language": "eng"
                }
            }
        ]
    }


@pytest.fixture
def ffprobe_portuguese_audio_output():
    """FFprobe output with Portuguese audio."""
    return {
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "h264"
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "aac",
                "tags": {
                    "language": "por"
                }
            }
        ]
    }


@pytest.fixture
def ffprobe_forced_subs_only_output():
    """FFprobe output with only forced subtitles."""
    return {
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "h264"
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "aac",
                "tags": {
                    "language": "eng"
                }
            },
            {
                "index": 2,
                "codec_type": "subtitle",
                "codec_name": "subrip",
                "disposition": {
                    "forced": 1
                },
                "tags": {
                    "language": "eng",
                    "title": "English Forced"
                }
            }
        ]
    }


@pytest.fixture
def bazarr_movie_provider_response():
    """Bazarr provider search response with good match."""
    return [
        {
            "provider": "opensubtitles",
            "matches": [
                {
                    "language": "English",
                    "code2": "en",
                    "score": 85,
                    "release": "Test.Movie.2024.1080p.BluRay.x264",
                    "forced": False
                }
            ]
        }
    ]


@pytest.fixture
def bazarr_episode_provider_response():
    """Bazarr provider search response for episode."""
    return [
        {
            "provider": "opensubtitles",
            "matches": [
                {
                    "language": "English",
                    "code2": "en",
                    "score": 92,
                    "release": "Test.Series.S01E05.1080p.WEB.x264",
                    "forced": False
                }
            ]
        }
    ]


@pytest.fixture
def bazarr_whisperai_only_response():
    """Bazarr provider search response with only WhisperAI."""
    return [
        {
            "provider": "whisperai",
            "matches": [
                {
                    "language": "English",
                    "code2": "en",
                    "score": 100,
                    "release": "whisper-generated",
                    "forced": False
                }
            ]
        }
    ]


@pytest.fixture
def bazarr_low_score_response():
    """Bazarr provider search response with low score."""
    return [
        {
            "provider": "opensubtitles",
            "matches": [
                {
                    "language": "English",
                    "code2": "en",
                    "score": 50,
                    "release": "Some.Other.Release",
                    "forced": False
                }
            ]
        }
    ]
