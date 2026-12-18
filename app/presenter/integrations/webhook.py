import asyncio
import hmac
import json
import socket
import time
from uuid import UUID

import httpx

from app.failures import PermanentError, RetryableError
from app.webhook_policy import public_ip, validate_webhook_url


async def _resolve(host: str, port: int) -> list[str]:
    answers = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    if not answers:
        raise RetryableError("webhook DNS returned no addresses")
    # Reject mixed public/private DNS answers. Only a checked numeric IP reaches the socket.
    return list(dict.fromkeys(public_ip(str(answer[4][0])) for answer in answers))


class WebhookClient:
    def __init__(self, secret: str, timeout_seconds: float) -> None:
        self._key = secret.encode()
        self._timeout = timeout_seconds

    async def deliver(self, url: str, payment_id: UUID, body: dict[str, str]) -> None:
        try:
            async with asyncio.timeout(self._timeout):
                target = httpx.URL(validate_webhook_url(url))
                host = target.raw_host.decode("ascii")
                addresses = await _resolve(host, target.port or 443)
                for address in addresses:
                    try:
                        status = await self._post(target, address, payment_id, body)
                        break
                    except httpx.ConnectError:
                        # Only connection setup is safe to repeat within this delivery.
                        # Write/read errors may mean the merchant already processed the POST.
                        continue
                else:
                    raise RetryableError("webhook connection failed")
        except (ValueError, httpx.InvalidURL) as exc:
            raise PermanentError("unsafe or invalid webhook destination") from exc
        except (OSError, httpx.TransportError) as exc:
            raise RetryableError("webhook transport failed") from exc
        if 200 <= status < 300:
            return
        if status in (408, 425, 429) or 500 <= status < 600:
            raise RetryableError(f"webhook HTTP {status}")
        raise PermanentError(f"webhook HTTP {status}")

    async def _post(self, target: httpx.URL, address: str, payment_id: UUID, body: dict[str, str]) -> int:
        payload = json.dumps(body, separators=(",", ":")).encode()
        timestamp = str(int(time.time()))
        signature = hmac.digest(self._key, timestamp.encode() + b"." + payload, "sha256")
        request = httpx.Request(
            "POST",
            target.copy_with(host=address),
            content=payload,
            headers={
                "Host": target.netloc.decode("ascii"),
                "Content-Type": "application/json",
                "Idempotency-Key": str(payment_id),
                "X-Webhook-Timestamp": timestamp,
                "X-Webhook-Signature": f"sha256={signature.hex()}",
            },
            extensions={"sni_hostname": target.raw_host.decode("ascii")},
        )
        # One transport per destination: no redirects, proxy lookup, shared cookies or
        # TLS connection reuse between domains on the same IP. Ignore the response body.
        async with httpx.AsyncHTTPTransport(trust_env=False) as transport:
            response = await transport.handle_async_request(request)
            await response.aclose()
            return response.status_code
