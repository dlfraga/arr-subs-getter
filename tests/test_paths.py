"""Tests for media path resolution."""

import os
from unittest.mock import patch

from src.paths import resolve_media_path


def test_keeps_existing_absolute_path(tmp_path):
    media = tmp_path / "movie.mkv"
    media.write_text("x")
    assert resolve_media_path(str(media)) == str(media)


def test_maps_data_prefix_onto_mount(tmp_path):
    data_root = tmp_path / "data"
    movie_dir = data_root / "movies"
    movie_dir.mkdir(parents=True)
    media = movie_dir / "film.mkv"
    media.write_text("x")

    with patch.dict(os.environ, {"DATA_PATH": str(data_root)}):
        resolved = resolve_media_path("/data/movies/film.mkv")
    assert resolved == str(media)


def test_maps_unraid_host_path(tmp_path):
    data_root = tmp_path / "data"
    movie_dir = data_root / "movies"
    movie_dir.mkdir(parents=True)
    media = movie_dir / "film.mkv"
    media.write_text("x")

    with patch.dict(os.environ, {"DATA_PATH": str(data_root)}):
        resolved = resolve_media_path("/mnt/user/data/movies/film.mkv")
    assert resolved == str(media)
