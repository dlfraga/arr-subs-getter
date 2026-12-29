"""Durable webhook queue and pending replacement jobs stored under CONFIG_PATH."""

import json
import os
import tempfile
import uuid
from typing import Any, Optional

from .config import config


def _atomic_write(path: str, payload: Any) -> None:
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix="journal.", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w") as tmp:
            tmp.write(json.dumps(payload, indent=2))
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp_path, path)
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def _read_json(path: str, default: Any) -> Any:
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r") as handle:
            content = handle.read()
        if not content.strip():
            return default
        return json.loads(content)
    except (json.JSONDecodeError, OSError):
        return default


def webhook_queue_path(config_path: Optional[str] = None) -> str:
    return f"{config_path or config.config_path}/webhook_queue.json"


def pending_job_path(config_path: Optional[str] = None) -> str:
    return f"{config_path or config.config_path}/pending_job.json"


def load_webhook_queue(config_path: Optional[str] = None) -> list[dict[str, Any]]:
    data = _read_json(webhook_queue_path(config_path), [])
    if not isinstance(data, list):
        return []
    return [item for item in data if isinstance(item, dict)]


def save_webhook_queue(events: list[dict[str, Any]], config_path: Optional[str] = None) -> None:
    _atomic_write(webhook_queue_path(config_path), events)


def append_webhook(event: dict[str, Any], config_path: Optional[str] = None) -> dict[str, Any]:
    stored = dict(event)
    stored.setdefault("_queue_id", uuid.uuid4().hex)
    events = load_webhook_queue(config_path)
    events.append(stored)
    save_webhook_queue(events, config_path)
    return stored


def remove_webhook(queue_id: str, config_path: Optional[str] = None) -> None:
    events = [
        item for item in load_webhook_queue(config_path)
        if item.get("_queue_id") != queue_id
    ]
    save_webhook_queue(events, config_path)


def load_pending_job(config_path: Optional[str] = None) -> Optional[dict[str, Any]]:
    data = _read_json(pending_job_path(config_path), None)
    return data if isinstance(data, dict) and data else None


def save_pending_job(job: dict[str, Any], config_path: Optional[str] = None) -> None:
    _atomic_write(pending_job_path(config_path), job)


def clear_pending_job(config_path: Optional[str] = None) -> None:
    path = pending_job_path(config_path)
    if os.path.exists(path):
        os.unlink(path)
