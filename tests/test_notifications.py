"""Контракты HTTP API Gotify и команды запуска Prefect."""
import asyncio
import json
import httpx
import pytest

from pipeline import observe


@pytest.mark.parametrize("mode", ["create", "reuse", "recover"])
def test_gotify_initialization_preserves_channel(monkeypatch, tmp_path, mode):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("GOTIFY_URL", "http://gotify")
    monkeypatch.setenv("GOTIFY_PASSWORD", "test-password")
    target = tmp_path / "gotify-token"
    if mode == "reuse":
        target.write_text("saved-token")
    requests = []

    def handle(request):
        requests.append((request.method, request.url.path))
        if request.method == "GET":
            return httpx.Response(200, json=[] if mode == "create" else [{"id": 7, "name": "Музыкальная витрина"}])
        if request.method == "POST":
            return httpx.Response(200, json={"id": 7, "token": "new-token"})
        if request.method == "PUT":
            return httpx.Response(200, json={"regenerateToken": {"token": "recovered-token"}})
        raise AssertionError(request.method)

    real_client = httpx.Client
    monkeypatch.setattr(observe.httpx, "Client", lambda **kw: real_client(transport=httpx.MockTransport(handle), **kw))
    observe.setup_gotify()
    assert target.read_text() == {"create": "new-token", "reuse": "saved-token", "recover": "recovered-token"}[mode]
    assert requests == {
        "create": [("GET", "/application"), ("POST", "/application")],
        "reuse": [("GET", "/application")],
        "recover": [("GET", "/application"), ("PUT", "/application/7/security")],
    }[mode]


@pytest.mark.parametrize("terminal,success", [("COMPLETED", True), ("FAILED", False)])
def test_trigger_waits_for_confirmed_terminal_state(monkeypatch, terminal, success):
    from pipeline import run
    monkeypatch.setenv("PREFECT_API_URL", "http://prefect/api")
    polls, submitted = [], []

    def handle(request):
        if request.url.path.endswith("/deployments/name/music-daily/daily"):
            return httpx.Response(200, json={"id": "deployment-id"})
        if request.method == "POST":
            submitted.append(json.loads(request.content))
            return httpx.Response(201, json={"id": "run-id"})
        assert request.url.path == "/api/flow_runs/run-id"
        polls.append(request.url.path)
        return httpx.Response(200, json={"state_type": "RUNNING" if len(polls) == 1 else terminal})

    async def no_wait(_):
        pass

    real_client = httpx.AsyncClient
    monkeypatch.setattr(run.httpx, "AsyncClient", lambda **kw: real_client(transport=httpx.MockTransport(handle), **kw))
    monkeypatch.setattr(run.asyncio, "sleep", no_wait)
    assert asyncio.run(run.trigger({"environment": "test"}, idempotency_key="request-key")) == ("run-id", success)
    assert len(polls) == 2
    assert submitted == [{"parameters": {"environment": "test"}, "state": {"type": "SCHEDULED", "name": "Scheduled"},
                          "idempotency_key": "request-key"}]
