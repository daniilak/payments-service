"""URL checks shared by payment creation and webhook delivery. No DNS on the API path."""

import re
from ipaddress import IPv6Address, ip_address, ip_network
from urllib.parse import urlsplit

_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_BAD_ESCAPE = re.compile(r"%(?![0-9a-fA-F]{2})")
_LOCAL_SUFFIXES = (".localhost", ".local", ".localdomain", ".internal", ".lan", ".home.arpa")
_GLOBAL_V6 = ip_network("2000::/3")
_AZURE_PLATFORM = ip_address("168.63.129.16")


def public_ip(value: str) -> str:
    """Return a canonical public unicast address or reject the entire destination."""
    address = ip_address(value)
    if not address.is_global or address.is_multicast or address == _AZURE_PLATFORM:
        raise ValueError("webhook address is not public")
    # Exclude scoped addresses and tunnels that could embed an internal IPv4 address.
    if isinstance(address, IPv6Address) and (
        address.scope_id or address not in _GLOBAL_V6 or address.sixtofour or address.teredo
    ):
        raise ValueError("unsupported webhook address")
    return str(address)


def validate_webhook_url(url: str) -> str:
    if not isinstance(url, str) or len(url) > 65536 or not url.isprintable() or any(c in url for c in ("\\", " ", "#")):
        raise ValueError("invalid webhook URL")
    parsed = urlsplit(url)
    host = parsed.hostname
    if parsed.scheme != "https" or not host or not parsed.netloc.isascii() or parsed.port == 0 or "%" in host:
        raise ValueError("expected an absolute HTTPS webhook URL without credentials")
    if _BAD_ESCAPE.search(parsed.path) or _BAD_ESCAPE.search(parsed.query):
        raise ValueError("invalid percent escape in webhook URL")
    authority = f"[{host}]" if ":" in host else host
    if parsed.port:
        authority += f":{parsed.port}"
    if parsed.netloc.lower() != authority:
        raise ValueError("unexpected webhook authority")

    if ":" in host or host.replace(".", "").isdigit():
        public_ip(host)
    else:
        labels = host.split(".")
        if (
            len(host) > 253
            or len(labels) < 2
            or not all(_LABEL.fullmatch(label) for label in labels)
            or not labels[-1][0].isalpha()
            or host.endswith(_LOCAL_SUFFIXES)
        ):
            raise ValueError("invalid webhook domain")
    return url
