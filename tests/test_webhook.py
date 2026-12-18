import asyncio
import hashlib
import hmac
import json
import socket
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from app.failures import PermanentError, RetryableError
from app.presenter.integrations.webhook import WebhookClient
from app.webhook_policy import validate_webhook_url

URL = "https://client.example:8443/path%20to/hook?k=a%2Fb"
PUBLIC = "93.184.216.34"
SECRET = "test-webhook-signing-key"


@pytest.mark.parametrize(
    "url",
    [
        URL,
        "https://client.example",
        "https://8.8.8.8:443/path",
        "https://[2001:4860:4860::8888]/path",
        "https://xn--bcher-kva.example/",
    ],
)
def test_accepts_https_without_dns(url):
    assert validate_webhook_url(url) == url


@pytest.mark.parametrize(
    "destination",
    [
        "",
        "localhost",
        "a.localhost",
        "db",
        "api.lan",
        "svc.cluster.local",
        "metadata.google.internal",
        "127.0.0.1",
        "127.1",
        "127.0.0.1.",
        "0x7f.0.0.1",
        "2130706433",
        "0177.0.0.1",
        "10.0.0.1",
        "192.168.0.1",
        "172.16.0.1",
        "0.0.0.0",
        "224.0.0.1",
        "100.64.0.1",
        "169.254.169.254",
        "168.63.129.16",
        "[::1]",
        "[::]",
        "[ff02::1]",
        "[fe80::1%25eth0]",
        "[fc00::1]",
        "[::ffff:127.0.0.1]",
        "[64:ff9b::7f00:1]",
        "[2002:7f00:1::]",
        "[2001:4860::1]foo",
        "user:pass@client.example",
        "@client.example",
        "client.example#frag",
        "client.example\\@other.org",
        "client.example:",
        "client.example:0",
        "client.example:65536",
        "%31%32%37.0.0.1",
        "-client.example",
        "client..example",
        "client.example\r\n",
        "client.example bad",
        "K.example",
        "client.example/%",
        "client.example/%2g",
        "client.example/path?bad=%zz",
        "a." + "x" * 64,
    ],
)
def test_rejects_non_public_and_malformed_destinations(destination):
    with pytest.raises(ValueError):
        validate_webhook_url(f"https://{destination}/hook")


@pytest.mark.parametrize("url", ["http://client.example", "ftp://client.example", "/hook", None])
def test_requires_absolute_https(url):
    with pytest.raises(ValueError):
        validate_webhook_url(url)


def _answer(ip):
    family = socket.AF_INET6 if ":" in ip else socket.AF_INET
    return family, socket.SOCK_STREAM, 6, "", (ip, 8443)


@pytest.fixture
async def dns(monkeypatch):
    resolver = AsyncMock(return_value=[_answer(PUBLIC)])
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolver)
    return resolver


@pytest.fixture
def post(monkeypatch):
    send = AsyncMock(return_value=httpx.Response(204))

    def transport(*, trust_env):
        assert not trust_env
        return httpx.MockTransport(send)

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", transport)
    return send


@pytest.mark.parametrize("ip", [PUBLIC, "2001:4860:4860::8888"])
async def test_dns_pinning_tls_and_signature_on_exact_body(ip, dns, post):
    dns.side_effect = [[_answer(ip)], [_answer("127.0.0.1")]]
    client = WebhookClient(SECRET, 1)
    payment_id = uuid4()
    body = {"payment_id": str(payment_id), "amount": "10.00"}
    await client.deliver(URL, payment_id, body)
    dns.assert_awaited_once_with("client.example", 8443, type=socket.SOCK_STREAM)
    (request,) = post.await_args.args
    assert request.method == "POST"
    assert request.url.host == ip
    assert request.url.port == 8443
    assert request.url.raw_path == b"/path%20to/hook?k=a%2Fb"
    assert request.headers["Host"] == "client.example:8443"
    assert request.extensions["sni_hostname"] == "client.example"
    assert request.headers["Idempotency-Key"] == str(payment_id)
    assert request.headers["Content-Type"] == "application/json"
    assert json.loads(request.content) == body
    timestamp = request.headers["X-Webhook-Timestamp"]
    assert timestamp.isdecimal()
    signed = timestamp.encode() + b"." + request.content
    expected = hmac.new(SECRET.encode(), signed, hashlib.sha256).hexdigest()
    assert request.headers["X-Webhook-Signature"] == f"sha256={expected}"

    # A later delivery must do its own lookup and reject the rebound hostname.
    with pytest.raises(PermanentError):
        await client.deliver(URL, payment_id, body)
    post.assert_awaited_once()


async def test_unsafe_address_in_any_answer_blocks_delivery(dns, post):
    dns.return_value = [_answer(PUBLIC), _answer("::ffff:169.254.169.254")]
    client = WebhookClient(SECRET, 1)
    with pytest.raises(PermanentError):
        await client.deliver(URL, uuid4(), {})
    with pytest.raises(PermanentError):
        await client.deliver("https://localhost", uuid4(), {})
    dns.assert_awaited_once()
    post.assert_not_awaited()


async def test_unreachable_first_ip_falls_back_to_a_checked_address(dns, post):
    ipv6 = "2001:4860:4860::8888"
    dns.return_value = [_answer(ipv6), _answer(ipv6), _answer(PUBLIC)]
    post.side_effect = [httpx.ConnectError("no IPv6 route"), httpx.Response(204)]
    await WebhookClient(SECRET, 1).deliver(URL, uuid4(), {})
    dns.assert_awaited_once()
    requests = [call.args[0] for call in post.await_args_list]
    assert [request.url.host for request in requests] == [ipv6, PUBLIC]
    assert all(request.extensions["sni_hostname"] == "client.example" for request in requests)
    assert all(request.headers["Host"] == "client.example:8443" for request in requests)


@pytest.mark.parametrize("error", [httpx.ReadError("lost response"), httpx.WriteError("partial write")])
async def test_no_fallback_after_possible_post(dns, post, error):
    dns.return_value = [_answer(PUBLIC), _answer("2001:4860:4860::8888")]
    post.side_effect = error
    with pytest.raises(RetryableError):
        await WebhookClient(SECRET, 1).deliver(URL, uuid4(), {})
    post.assert_awaited_once()


@pytest.mark.parametrize(
    ("status", "error"),
    [
        (301, PermanentError),
        (307, PermanentError),
        (400, PermanentError),
        (401, PermanentError),
        (404, PermanentError),
        (408, RetryableError),
        (425, RetryableError),
        (429, RetryableError),
        (500, RetryableError),
        (503, RetryableError),
    ],
)
async def test_http_failure_classification_and_no_redirects(status, error, dns, post):
    post.return_value = httpx.Response(status, headers={"Location": "https://127.0.0.1/"})
    with pytest.raises(error, match=str(status)):
        await WebhookClient(SECRET, 1).deliver(URL, uuid4(), {})
    post.assert_awaited_once()


async def test_network_failures_are_retryable(dns, post):
    client = WebhookClient(SECRET, 1)
    post.side_effect = httpx.ConnectError("unavailable")
    with pytest.raises(RetryableError):
        await client.deliver(URL, uuid4(), {})
    dns.side_effect = [[], socket.gaierror("DNS error")]
    for _ in range(2):
        with pytest.raises(RetryableError):
            await client.deliver(URL, uuid4(), {})
    post.assert_awaited_once()


async def test_total_deadline_includes_dns(dns, post):
    async def hanging_lookup(*args, **kwargs):
        await asyncio.Event().wait()

    dns.side_effect = hanging_lookup
    with pytest.raises(RetryableError):
        await WebhookClient(SECRET, 0.01).deliver(URL, uuid4(), {})
    post.assert_not_awaited()


async def test_response_body_is_never_buffered(dns, post):
    class UnboundedBody(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            pytest.fail("response body read")
            yield b""

        async def aclose(self):
            self.closed = True

    stream = UnboundedBody()
    post.return_value = httpx.Response(200, stream=stream)
    await WebhookClient(SECRET, 1).deliver(URL, uuid4(), {})
    assert stream.closed
