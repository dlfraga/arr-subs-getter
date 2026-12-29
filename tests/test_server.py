"""Tests for the HTTP server."""

import json
import os
from unittest.mock import AsyncMock, patch, MagicMock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.server import create_app, verify_token
from src.config import Config


@pytest.fixture(autouse=True)
def _isolate_processor():
    with patch("src.processor.process_event", new_callable=AsyncMock):
        yield


class TestHealthEndpoint:
    @pytest.mark.asyncio
    async def test_health_returns_ok(self, temp_config_dir):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir, "DRY_RUN": "false"}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.get("/health")
                assert resp.status == 200
                
                data = await resp.json()
                assert data["status"] == "healthy"
                assert "dry_run" in data
                assert "queue_depth" in data
                assert "timestamp" in data


class TestStatusEndpoint:
    @pytest.mark.asyncio
    async def test_status_returns_state(self, temp_config_dir):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir, "DRY_RUN": "true"}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.get("/status")
                assert resp.status == 200
                
                data = await resp.json()
                assert "dry_run" in data
                assert "queue_depth" in data
                assert "retry_states" in data
                assert "whisper_fallback_items" in data
                assert "recent_decisions" in data
                assert "pending_replacement" in data


class TestWebhookEndpoints:
    @pytest.mark.asyncio
    async def test_test_event_returns_ok(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post("/webhook", json=test_webhook_event)
                assert resp.status == 200
                
                data = await resp.json()
                assert data["status"] == "ok"
                assert "Test" in data["message"]

    @pytest.mark.asyncio
    async def test_root_webhook_accepts_post(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post("/", json=test_webhook_event)
                assert resp.status == 200

    @pytest.mark.asyncio
    async def test_radarr_webhook_path(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post("/webhook/radarr", json=test_webhook_event)
                assert resp.status == 200

    @pytest.mark.asyncio
    async def test_sonarr_webhook_path(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post("/webhook/sonarr", json=test_webhook_event)
                assert resp.status == 200

    @pytest.mark.asyncio
    async def test_download_event_enqueued(self, temp_config_dir, radarr_download_event):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post("/webhook", json=radarr_download_event)
                assert resp.status == 200
                
                data = await resp.json()
                assert data["status"] == "ok"
                assert "enqueued" in data["message"].lower()

    @pytest.mark.asyncio
    async def test_invalid_json_returns_400(self, temp_config_dir):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post(
                    "/webhook",
                    data=b"not json",
                    headers={"Content-Type": "application/json"}
                )
                assert resp.status == 400

    @pytest.mark.asyncio
    async def test_non_download_event_ignored(self, temp_config_dir):
        with patch.dict(os.environ, {"CONFIG_PATH": temp_config_dir}):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post("/webhook", json={"eventType": "Rename"})
                assert resp.status == 200
                
                data = await resp.json()
                assert "ignored" in data["message"].lower()


class TestWebhookToken:
    @pytest.mark.asyncio
    async def test_token_required_when_configured(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "WEBHOOK_TOKEN": "secret123"
        }):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post("/webhook", json=test_webhook_event)
                assert resp.status == 401

    @pytest.mark.asyncio
    async def test_token_in_header_accepted(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "WEBHOOK_TOKEN": "secret123"
        }):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post(
                    "/webhook",
                    json=test_webhook_event,
                    headers={"X-Webhook-Token": "secret123"}
                )
                assert resp.status == 200

    @pytest.mark.asyncio
    async def test_token_in_query_accepted(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "WEBHOOK_TOKEN": "secret123"
        }):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post(
                    "/webhook?token=secret123",
                    json=test_webhook_event
                )
                assert resp.status == 200

    @pytest.mark.asyncio
    async def test_wrong_token_rejected(self, temp_config_dir, test_webhook_event):
        with patch.dict(os.environ, {
            "CONFIG_PATH": temp_config_dir,
            "WEBHOOK_TOKEN": "secret123"
        }):
            app = create_app()
            async with TestClient(TestServer(app)) as client:
                resp = await client.post(
                    "/webhook",
                    json=test_webhook_event,
                    headers={"X-Webhook-Token": "wrong"}
                )
                assert resp.status == 401
