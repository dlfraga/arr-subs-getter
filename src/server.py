"""HTTP webhook server."""

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

from aiohttp import web

from .config import config
from .processor import event_queue
from .state import state_manager

logger = logging.getLogger(__name__)

routes = web.RouteTableDef()


def verify_token(request: web.Request) -> bool:
    """Verify webhook token if configured."""
    if not config.webhook_token:
        return True
    
    header_token = request.headers.get("X-Webhook-Token", "")
    query_token = request.query.get("token", "")
    
    return header_token == config.webhook_token or query_token == config.webhook_token


@routes.get("/health")
async def health_check(request: web.Request) -> web.Response:
    """Health check endpoint."""
    return web.json_response({
        "status": "healthy",
        "dry_run": config.dry_run,
        "queue_depth": event_queue.depth,
        "timestamp": datetime.now(timezone.utc).isoformat()
    })


@routes.get("/status")
async def status(request: web.Request) -> web.Response:
    """Status endpoint with recent decisions and retry counts."""
    states = await state_manager.get_all_states()
    whisper_items = await state_manager.get_whisper_fallback_items()
    
    recent_decisions = []
    decisions_file = config.decisions_log
    
    if os.path.exists(decisions_file):
        try:
            with open(decisions_file, "r") as f:
                lines = f.readlines()
                for line in lines[-50:]:
                    try:
                        recent_decisions.append(json.loads(line.strip()))
                    except json.JSONDecodeError:
                        pass
        except IOError:
            pass
    
    return web.json_response({
        "dry_run": config.dry_run,
        "queue_depth": event_queue.depth,
        "retry_states": states,
        "whisper_fallback_items": whisper_items,
        "recent_decisions": recent_decisions,
        "timestamp": datetime.now(timezone.utc).isoformat()
    })


async def handle_webhook(request: web.Request) -> web.Response:
    """Handle webhook from Radarr or Sonarr."""
    if not verify_token(request):
        logger.warning("Webhook token verification failed")
        return web.json_response({"error": "unauthorized"}, status=401)
    
    try:
        payload = await request.json()
    except json.JSONDecodeError:
        logger.warning("Invalid JSON in webhook payload")
        return web.json_response({"error": "invalid JSON"}, status=400)
    
    event_type = payload.get("eventType", "")
    
    if event_type == "Test":
        logger.info("Received test webhook")
        return web.json_response({"status": "ok", "message": "Test received"})
    
    source = detect_source(payload, request)
    payload["source"] = source
    
    if event_type != "Download":
        logger.info(f"Skipping non-download event: {event_type}")
        if event_type:
            from .state import log_decision
            await log_decision({
                "action": "skip",
                "reason": "non_download_event",
                "event_type": event_type,
                "source": source
            })
        return web.json_response({
            "status": "ok",
            "message": f"Event type '{event_type}' ignored"
        })
    
    await event_queue.enqueue(payload)
    logger.info(f"Enqueued {source} {event_type} event for processing")
    
    return web.json_response({
        "status": "ok",
        "message": "Event enqueued for processing",
        "queue_depth": event_queue.depth
    })


def detect_source(payload: dict[str, Any], request: web.Request) -> str:
    """Detect whether webhook is from Radarr or Sonarr."""
    path = request.path.lower()
    if "radarr" in path:
        return "radarr"
    if "sonarr" in path:
        return "sonarr"
    
    if "movie" in payload or "movieFile" in payload:
        return "radarr"
    if "series" in payload or "episodes" in payload:
        return "sonarr"
    
    return "unknown"


@routes.post("/")
async def webhook_root(request: web.Request) -> web.Response:
    return await handle_webhook(request)


@routes.post("/webhook")
async def webhook_generic(request: web.Request) -> web.Response:
    return await handle_webhook(request)


@routes.post("/webhook/radarr")
async def webhook_radarr(request: web.Request) -> web.Response:
    return await handle_webhook(request)


@routes.post("/webhook/sonarr")
async def webhook_sonarr(request: web.Request) -> web.Response:
    return await handle_webhook(request)


async def start_background_tasks(app: web.Application) -> None:
    """Start background processing task."""
    app["processor_task"] = asyncio.create_task(event_queue.process_loop())


async def cleanup_background_tasks(app: web.Application) -> None:
    """Stop background processing task."""
    await event_queue.stop()
    task = app.get("processor_task")
    if task:
        try:
            await asyncio.wait_for(task, timeout=5)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


def create_app() -> web.Application:
    """Create and configure the web application."""
    app = web.Application()
    app.add_routes(routes)
    app.on_startup.append(start_background_tasks)
    app.on_cleanup.append(cleanup_background_tasks)
    return app


def run_server() -> None:
    """Run the HTTP server."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    
    logger.info(f"Starting arr-subs-getter server on {config.host}:{config.port}")
    logger.info(f"Dry run mode: {config.dry_run}")
    logger.info(f"Max retries: {config.max_retries}")
    logger.info(f"Excluded tags: {config.excluded_tags}")
    
    app = create_app()
    web.run_app(app, host=config.host, port=config.port)
