import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest
import uvicorn

from app import entrypoint, replay
from app.model.replay_store import ReplayRefused
from app.payment_events import PaymentCreated


@pytest.fixture
def command_env(monkeypatch, tmp_path, settings):
    monkeypatch.chdir(tmp_path)
    for key in ("api_key", "webhook_secret", "database_url", "rabbitmq_url"):
        monkeypatch.setenv(key.upper(), getattr(settings, key))


@pytest.mark.parametrize(
    ("role", "port", "code"),
    [
        ("check-api", "API_PORT", 200),
        ("check-consumer", "WORKER_PORT", 503),
        ("check-api", "API_PORT", 302),
    ],
)
def test_local_probe_never_follows_redirects_or_proxies(monkeypatch, settings, role, port, code):
    requests = []

    class Probe(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append((self.path, self.headers.get("X-API-Key")))
            self.send_response(code)
            self.send_header("Location", "/private")
            self.end_headers()

    monkeypatch.setattr(sys, "argv", ["app.entrypoint", role])
    monkeypatch.setenv("API_KEY", settings.api_key)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    with HTTPServer(("127.0.0.1", 0), Probe) as server:
        monkeypatch.setenv(port, str(server.server_port))
        server.timeout = 5
        thread = Thread(target=server.handle_request, daemon=True)
        thread.start()
        if code == 200:
            entrypoint.main()
        else:
            with pytest.raises(SystemExit) as error:
                entrypoint.main()
            assert error.value.code == 1
        thread.join(5)
        assert requests == [("/ready", settings.api_key)]


@pytest.mark.parametrize(("role", "port"), [("api", 29101), ("consumer", 29102)])
def test_serve_roles_do_not_run_migrations(monkeypatch, command_env, role, port):
    monkeypatch.setenv("API_PORT", "29101")
    monkeypatch.setenv("WORKER_PORT", "29102")
    monkeypatch.setattr(sys, "argv", ["app.entrypoint", role])
    started = []
    monkeypatch.setattr(uvicorn, "run", lambda app, **options: started.append((app, options)))
    entrypoint.main()
    [(app, options)] = started
    assert options["port"] == port
    assert ("/api/v1/payments" in app.openapi()["paths"]) == (role == "api")


@pytest.mark.parametrize(
    "arguments",
    [
        ["dlq", "--apply"],
        ["outbox"],
        ["dlq", "--event-id", str(uuid4())],
        ["outbox", "--payment-id", "invalid", "--event-id", str(uuid4())],
    ],
)
def test_replay_cli_refuses_ambiguous_operator_input(monkeypatch, arguments):
    monkeypatch.setattr(sys, "argv", ["app.replay", *arguments])
    with pytest.raises(SystemExit) as exit_info:
        replay.main()
    assert exit_info.value.code == 2


@pytest.mark.parametrize("source", ["dlq", "outbox"])
def test_replay_default_only_previews_the_selected_pair(monkeypatch, command_env, capsys, source):
    pid, original = uuid4(), uuid4()

    async def inspect_queue(sessions, settings, expected, *, apply):
        assert not apply and expected == (pid, original)
        return pid, original, None

    async def inspect_store(sessions, origin, payment_id, event_id, *, apply):
        assert not apply and (payment_id, event_id) == (pid, original) and origin == source

    monkeypatch.setattr(replay, "replay_head", inspect_queue)
    monkeypatch.setattr(replay, "schedule_replay", inspect_store)
    monkeypatch.setattr(sys, "argv", ["app.replay", source, "--payment-id", str(pid), "--event-id", str(original)])
    replay.main()
    assert f"source_event_id={original} scheduled_event_id=preview" in capsys.readouterr().out


def test_replay_never_leaks_connection_details(command_env, monkeypatch, settings):
    async def lost_connection(*args, **kwargs):
        raise ConnectionError(settings.rabbitmq_url)

    monkeypatch.setattr(replay, "replay_head", lost_connection)
    monkeypatch.setattr(sys, "argv", ["app.replay", "dlq"])
    with pytest.raises(SystemExit, match="ConnectionError") as failure:
        replay.main()
    assert settings.rabbitmq_url not in str(failure.value)


def test_only_identifiable_dead_letters_are_eligible(settings):
    event = PaymentCreated(payment_id=uuid4(), event_type="payment.created")
    source_id = uuid4()
    message = SimpleNamespace(body=event.model_dump_json().encode(), correlation_id=str(source_id), headers={})
    for records in (None, "invalid", [{"queue": "unrelated"}]):
        message.headers["x-death"] = records
        with pytest.raises(ReplayRefused):
            replay.identify(message, settings)
    message.headers["x-death"] = [{"queue": settings.payments_new_queue}]
    assert replay.identify(message, settings) == (event.payment_id, source_id)
    message.correlation_id = None
    with pytest.raises(ReplayRefused):
        replay.identify(message, settings)
