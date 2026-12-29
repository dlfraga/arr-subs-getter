"""Tests for ffprobe utilities."""

import json
from unittest.mock import AsyncMock, patch, MagicMock

import pytest

from src.ffprobe import (
    is_acceptable_language,
    is_portuguese_audio,
    has_portuguese_audio,
    has_acceptable_embedded_subtitles,
    check_webhook_mediainfo_audio,
    check_webhook_mediainfo_subtitles,
    normalize_language,
    classify_subtitle_language,
)


class TestLanguageDetection:
    def test_english_codes_acceptable(self):
        assert is_acceptable_language("en")
        assert is_acceptable_language("eng")
        assert is_acceptable_language("english")
        assert is_acceptable_language("EN")
        assert is_acceptable_language("ENG")

    def test_portuguese_codes_acceptable(self):
        assert is_acceptable_language("pt")
        assert is_acceptable_language("por")
        assert is_acceptable_language("pt-br")
        assert is_acceptable_language("pb")
        assert is_acceptable_language("pob")
        assert is_acceptable_language("portuguese")
        assert is_acceptable_language("pt-pt")
        assert is_acceptable_language("pt-PT")

    def test_other_languages_not_acceptable(self):
        assert not is_acceptable_language("es")
        assert not is_acceptable_language("fr")
        assert not is_acceptable_language("de")
        assert not is_acceptable_language("ja")

    def test_portuguese_audio_detection(self):
        assert is_portuguese_audio("por")
        assert is_portuguese_audio("pt")
        assert is_portuguese_audio("pt-br")
        assert is_portuguese_audio("pb")
        assert not is_portuguese_audio("en")
        assert not is_portuguese_audio("eng")

    def test_classifies_required_languages(self):
        assert classify_subtitle_language("eng") == "en"
        assert classify_subtitle_language("en") == "en"
        assert classify_subtitle_language("por") == "pt-BR"
        assert classify_subtitle_language("pob") == "pt-BR"
        assert classify_subtitle_language("pt-BR") == "pt-BR"
        assert classify_subtitle_language("pt-PT") == "pt-BR"
        assert classify_subtitle_language("spa") == ""


class TestFFprobePortugueseAudio:
    @pytest.mark.asyncio
    async def test_detects_portuguese_audio(self, ffprobe_portuguese_audio_output):
        with patch("src.ffprobe.run_ffprobe", return_value=ffprobe_portuguese_audio_output):
            result = await has_portuguese_audio("/test/file.mkv")
            assert result is True

    @pytest.mark.asyncio
    async def test_no_portuguese_audio(self, ffprobe_english_subs_output):
        with patch("src.ffprobe.run_ffprobe", return_value=ffprobe_english_subs_output):
            result = await has_portuguese_audio("/test/file.mkv")
            assert result is False


class TestFFprobeEmbeddedSubtitles:
    @pytest.mark.asyncio
    async def test_detects_english_subtitles(self, ffprobe_english_subs_output):
        with patch("src.ffprobe.run_ffprobe", return_value=ffprobe_english_subs_output):
            has_subs, subs = await has_acceptable_embedded_subtitles("/test/file.mkv")
            assert has_subs is True
            assert len(subs) == 1
            assert subs[0]["language"] == "eng"

    @pytest.mark.asyncio
    async def test_no_subtitles(self, ffprobe_no_subs_output):
        with patch("src.ffprobe.run_ffprobe", return_value=ffprobe_no_subs_output):
            has_subs, subs = await has_acceptable_embedded_subtitles("/test/file.mkv")
            assert has_subs is False
            assert len(subs) == 0

    @pytest.mark.asyncio
    async def test_excludes_forced_subtitles(self, ffprobe_forced_subs_only_output):
        with patch("src.ffprobe.run_ffprobe", return_value=ffprobe_forced_subs_only_output):
            has_subs, subs = await has_acceptable_embedded_subtitles("/test/file.mkv")
            assert has_subs is False

    @pytest.mark.asyncio
    async def test_excludes_commentary_and_keeps_hearing_impaired(self):
        probe_output = {
            "streams": [
                {
                    "index": 2,
                    "codec_type": "subtitle",
                    "codec_name": "subrip",
                    "disposition": {"forced": 0, "comment": 0},
                    "tags": {"language": "eng", "title": "Director Commentary"},
                },
                {
                    "index": 3,
                    "codec_type": "subtitle",
                    "codec_name": "subrip",
                    "disposition": {"forced": 0, "comment": 1},
                    "tags": {"language": "eng", "title": "English"},
                },
                {
                    "index": 4,
                    "codec_type": "subtitle",
                    "codec_name": "subrip",
                    "disposition": {"forced": 0, "comment": 0},
                    "tags": {"language": "por", "title": "Comentário"},
                },
                {
                    "index": 5,
                    "codec_type": "subtitle",
                    "codec_name": "subrip",
                    "disposition": {"forced": 0, "hearing_impaired": 1},
                    "tags": {"language": "eng", "title": "English SDH"},
                },
            ]
        }
        with patch("src.ffprobe.run_ffprobe", return_value=probe_output):
            has_subs, subs = await has_acceptable_embedded_subtitles("/test/file.mkv")
            assert has_subs is True
            assert len(subs) == 1
            assert subs[0]["index"] == 5
            assert subs[0]["language"] == "eng"

    @pytest.mark.asyncio
    async def test_detects_portuguese_subtitles(self):
        probe_output = {
            "streams": [
                {
                    "index": 0,
                    "codec_type": "video"
                },
                {
                    "index": 1,
                    "codec_type": "subtitle",
                    "disposition": {"forced": 0},
                    "tags": {"language": "por", "title": "Portuguese"}
                }
            ]
        }
        with patch("src.ffprobe.run_ffprobe", return_value=probe_output):
            has_subs, subs = await has_acceptable_embedded_subtitles("/test/file.mkv")
            assert has_subs is True
            assert subs[0]["language"] == "por"


class TestWebhookMediaInfo:
    def test_webhook_portuguese_audio(self):
        media_info = {"audioLanguages": "Portuguese / English"}
        assert check_webhook_mediainfo_audio(media_info) is True

    def test_webhook_no_portuguese_audio(self):
        media_info = {"audioLanguages": "English"}
        assert check_webhook_mediainfo_audio(media_info) is False

    def test_webhook_pt_br_audio(self):
        media_info = {"audioLanguages": "pt-br"}
        assert check_webhook_mediainfo_audio(media_info) is True

    def test_webhook_english_subtitles(self):
        media_info = {"subtitles": "English / Spanish"}
        has_subs, langs = check_webhook_mediainfo_subtitles(media_info)
        assert has_subs is True
        assert "english" in langs

    def test_webhook_no_acceptable_subtitles(self):
        media_info = {"subtitles": "Spanish / French"}
        has_subs, langs = check_webhook_mediainfo_subtitles(media_info)
        assert has_subs is False

    def test_webhook_portuguese_subtitles(self):
        media_info = {"subtitles": "por / eng"}
        has_subs, langs = check_webhook_mediainfo_subtitles(media_info)
        assert has_subs is True
        assert "por" in langs or "eng" in langs
