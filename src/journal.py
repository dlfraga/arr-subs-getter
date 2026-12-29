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


def pending_jobs_path(config_path: Optional[str] = None) -> str:
    return f"{config_path or config.config_path}/pending_jobs.json"


def pending_job_key(media_type: str, item_id: Any) -> str:
    return f"{media_type}:{item_id}"


def _is_single_job(data: Any) -> bool:
    return (
        isinstance(data, dict)
        and bool(data.get("media_type"))
        and data.get("item_id") is not None
        and "step" in data
    )


def _jobs_from_payload(data: Any) -> dict[str, dict[str, Any]]:
    if _is_single_job(data):
        return {pending_job_key(data["media_type"], data["item_id"]): data}
    if not isinstance(data, dict):
        return {}
    jobs = {}
    for key, value in data.items():
        if isinstance(value, dict) and value.get("media_type") and value.get("item_id") is not None:
            jobs[str(key)] = value
    return jobs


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


def load_pending_jobs(config_path: Optional[str] = None) -> dict[str, dict[str, Any]]:
    """Load every pending replacement, migrating the old single-job file."""
    jobs = _jobs_from_payload(_read_json(pending_jobs_path(config_path), {}))
    legacy_path = pending_job_path(config_path)
    legacy = _read_json(legacy_path, None)
    migrated = False
    if _is_single_job(legacy):
        key = pending_job_key(legacy["media_type"], legacy["item_id"])
        jobs.setdefault(key, legacy)
        migrated = True
    elif _is_single_job(_read_json(pending_jobs_path(config_path), None)):
        migrated = True
    if migrated:
        _atomic_write(pending_jobs_path(config_path), jobs)
        if os.path.exists(legacy_path):
            os.unlink(legacy_path)
    return jobs


def load_pending_job(
    config_path: Optional[str] = None,
    media_type: Optional[str] = None,
    item_id: Any = None,
) -> Optional[dict[str, Any]]:
    jobs = load_pending_jobs(config_path)
    if media_type and item_id is not None:
        return jobs.get(pending_job_key(media_type, item_id))
    if len(jobs) == 1:
        return next(iter(jobs.values()))
    return None


def save_pending_job(job: dict[str, Any], config_path: Optional[str] = None) -> None:
    jobs = load_pending_jobs(config_path)
    jobs[pending_job_key(job["media_type"], job["item_id"])] = job
    _atomic_write(pending_jobs_path(config_path), jobs)
    legacy_path = pending_job_path(config_path)
    if os.path.exists(legacy_path):
        os.unlink(legacy_path)


def clear_pending_job(
    media_type: Optional[str] = None,
    item_id: Any = None,
    config_path: Optional[str] = None,
) -> None:
    if media_type is None or item_id is None:
        raise ValueError("clear_pending_job requires media_type and item_id")
    jobs = load_pending_jobs(config_path)
    jobs.pop(pending_job_key(media_type, item_id), None)
    path = pending_jobs_path(config_path)
    if jobs:
        _atomic_write(path, jobs)
    elif os.path.exists(path):
        os.unlink(path)
