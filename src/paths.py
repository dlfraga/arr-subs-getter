"""Resolve webhook media paths onto the container's /data mount."""

import os

from .config import config


def resolve_media_path(file_path: str) -> str:
    """Map a Radarr/Sonarr file path to a path visible inside this container."""
    if not file_path:
        return ""

    data_path = config.data_path.rstrip("/") or "/data"
    candidates: list[str] = []

    def add(path: str) -> None:
        if path and path not in candidates:
            candidates.append(path)

    add(file_path)

    if file_path.startswith("/mnt/user/data"):
        add(data_path + file_path[len("/mnt/user/data"):])

    if file_path.startswith("/data/") or file_path == "/data":
        suffix = file_path[len("/data"):]
        add(data_path + suffix)

    if file_path.startswith("/") and not file_path.startswith(data_path + "/") and file_path != data_path:
        add(data_path + file_path)

    if not os.path.isabs(file_path):
        add(os.path.join(data_path, file_path))

    for candidate in candidates:
        if os.path.exists(candidate):
            return candidate

    return candidates[-1] if candidates else file_path
