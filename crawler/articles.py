"""Opt-in expansion. Only canonical English Wikipedia article paths are eligible."""
import fnmatch
import re
import threading
import time
from urllib.parse import unquote, urljoin, urlsplit
from urllib.robotparser import RobotFileParser

import requests
from bs4 import BeautifulSoup

if __package__:
    from .fetch import fetch_html, is_valid_url
else:
    from fetch import fetch_html, is_valid_url

SITE = "https://en.wikipedia.org"
ROOT = SITE + "/wiki/"


def normalize(url: str) -> str | None:
    if not is_valid_url(url):
        return None
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.netloc.lower() != "en.wikipedia.org" or parsed.query:
        return None
    path = unquote(parsed.path).replace(" ", "_")
    if not path.startswith("/wiki/"):
        return None
    name = path[6:]
    if not re.fullmatch(r"[A-Z0-9][A-Za-z0-9_(),'-]{0,149}", name):
        return None
    if name.startswith(("List_of_", "Lists_of_", "Index_of_", "Outline_of_", "Timeline_of_")):
        return None
    if name.endswith("_(disambiguation)") or name.isdigit() or name == "Main_Page":
        return None
    return ROOT + name


def extract(url: str, html: str) -> tuple[str, str, list[str]] | None:
    soup = BeautifulSoup(html, "html.parser")
    canonical = soup.select_one('link[rel="canonical"]')
    if canonical and normalize(urljoin(url, canonical.get("href", ""))) != url:
        return None
    if soup.select_one("#disambigbox, .disambig, .redirectMsg"):
        return None
    for tag in soup.select('meta[name="robots" i]'):
        if re.search("noindex|nofollow|none", tag.get("content", ""), re.I):
            return None
    body = soup.select_one("#mw-content-text, main, body.mw-parser-output")
    if not body or not soup.title:
        return None
    for node in body.select("script,style,nav,table,aside,sup,footer,.navbox,.reflist,.mw-editsection"):
        node.decompose()
    paragraphs = body.select("p")
    text = " ".join(p.get_text(" ", strip=True) for p in paragraphs).strip()
    title = soup.title.get_text(strip=True)
    if len(text) < 500 or not title or "\x00" in text + title:
        return None
    links = {}
    for para in paragraphs:
        for tag in para.select("a[href]"):
            href = tag["href"]
            if not href.startswith(("/wiki/", "./", ROOT)):
                continue
            dest = normalize(urljoin(url, href))
            if dest and dest != url:
                links[dest] = None
            if len(links) == 32:
                break
        if len(links) == 32:
            break
    return title[:500], text[:10000], list(links)


class Policy:
    """Serialize this origin and fail closed on unavailable policy or throttling."""

    def __init__(self, delay: float):
        self.lock = threading.Lock()
        self.delay = max(1.0, delay)
        self.next = self.expires = 0.0
        self.stopped = False

    def load(self) -> None:
        text = fetch_html(SITE + "/robots.txt", expansion=True, robots=True)
        if not text or "user-agent:" not in text.lower():
            raise PermissionError("Missing robot policy")
        lines = text.lstrip("\ufeff").splitlines()
        self.rules = RobotFileParser()
        self.rules.parse(lines)
        # RobotFileParser lacks wildcard support. Conservatively honor every
        # applicable disallow prefix, even when there is a narrower allow.
        self.denied = []
        agents = []
        directives = False
        for line in lines:
            key, _, value = line.partition("#")[0].partition(":")
            key, value = key.strip().lower(), value.strip()
            if key == "user-agent":
                if directives:
                    agents = []
                agents.append(value.lower().rstrip("*"))
                directives = False
            elif key:
                directives = True
                if not any(a in "searchxbot" for a in agents):
                    continue
                if key == "disallow" and value:
                    self.denied.append(unquote(value[:-1] if value.endswith("$") else value + "*"))
                if key == "crawl-delay":
                    self.delay = max(self.delay, float(value))
        self.expires = time.monotonic() + 3600
        self.next = time.monotonic() + self.delay

    def read(self, url: str) -> str | None:
        if normalize(url) != url:
            return None
        with self.lock:
            if self.stopped:
                raise PermissionError("Source paused")
            try:
                for attempt in range(3):
                    time.sleep(max(0, self.next - time.monotonic()))
                    if time.monotonic() >= self.expires:
                        self.load()
                        time.sleep(self.delay)
                    if (not self.rules.can_fetch("SearchXBot", url)
                            or any(fnmatch.fnmatchcase(urlsplit(url).path, rule) for rule in self.denied)):
                        return None
                    try:
                        return fetch_html(url, expansion=True)
                    except requests.RequestException:
                        if attempt == 2:
                            raise
                    finally:
                        self.next = time.monotonic() + self.delay * (2 ** attempt)
            except Exception:
                self.stopped = True
                raise
