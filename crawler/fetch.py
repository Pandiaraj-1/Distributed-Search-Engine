"""Validate crawl jobs and every redirect before making an outbound request."""
import ipaddress
import socket
from urllib.parse import urljoin, urlsplit

import requests

MAX_BYTES = 5 * 1024 * 1024


def is_valid_url(url: str) -> bool:
    if not isinstance(url, str) or not url or len(url) > 2048:
        return False
    try:
        parsed = urlsplit(url)
        return bool(parsed.hostname and parsed.scheme in ("http", "https")
                    and parsed.port in (None, 80, 443)
                    and parsed.username is None and parsed.password is None
                    and "\\" not in url and all(ord(c) >= 32 for c in url))
    except ValueError:
        return False


def fetch_html(url: str, *, expansion: bool = False, robots: bool = False) -> str | None:
    with requests.Session() as client:
        client.trust_env = False
        client.headers["User-Agent"] = "SearchEngineBot/1.0 (Educational Project)"
        if expansion:
            client.headers.update({"User-Agent": "SearchXBot/1.0 (+https://github.com/Pandiaraj-1/Distributed-Search-Engine)",
                                   "Accept-Encoding": "gzip"})
        for _ in range(5):
            if not is_valid_url(url):
                return None
            target = urlsplit(requests.Request("GET", url).prepare().url)
            addresses = socket.getaddrinfo(target.hostname, target.port or 443, type=socket.SOCK_STREAM)
            for info in addresses:
                ip = ipaddress.ip_address(info[4][0])
                if not ip.is_global or ip.is_multicast:
                    return None
            if not addresses:
                return None
            with client.get(url, timeout=5, stream=True, allow_redirects=False) as response:
                if expansion:
                    if response.is_redirect:
                        return None
                    if response.status_code in (401, 403, 429, 503):
                        raise PermissionError("Source blocked or throttled. Pause and review before resuming.")
                    if response.status_code >= 500:
                        response.raise_for_status()
                if response.is_redirect:
                    url = urljoin(url, response.headers["Location"])
                    continue
                if response.status_code != 200 or ("text/plain" if robots else "text/html") not in response.headers.get("content-type", ""):
                    return None
                body = bytearray()
                for part in response.iter_content(65536):
                    if len(body) + len(part) > MAX_BYTES:
                        return None
                    body.extend(part)
                try:
                    return body.decode(response.encoding or "utf-8", errors="replace")
                except LookupError:
                    return body.decode("utf-8", errors="replace")
    return None
