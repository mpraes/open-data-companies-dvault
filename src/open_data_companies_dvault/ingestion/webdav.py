import base64
import http.client
import shutil
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from collections.abc import Callable
from pathlib import Path
from urllib.parse import quote, unquote

from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    DownloadFailed,
    MonthNotFound,
)

SHARE_TOKEN = "YggdBLfdninEJX9"
WEBDAV_BASE = "https://arquivos.receitafederal.gov.br/public.php/webdav/"
DEFAULT_MONTH = "2026-09"
DEFAULT_LANDING_ROOT = Path("storage/landing")

_NS = "{DAV:}"
_CHUNK = 1024 * 1024
_RETRYABLE = {429, 500, 502, 503, 504}
_SLEEPS = (1, 2)


class _TruncatedBody(Exception):
    """Fewer bytes were read than Content-Length advertises."""


class _ByteCountingReader:
    def __init__(self, response: object) -> None:
        self._response = response
        self.bytes_read = 0

    def read(self, amt: int = -1) -> bytes:
        chunk = self._response.read(amt)
        self.bytes_read += len(chunk)
        return chunk

    def __getattr__(self, name: str) -> object:
        return getattr(self._response, name)


def _authorization() -> str:
    token = base64.b64encode(f"{SHARE_TOKEN}:".encode("ascii")).decode("ascii")
    return f"Basic {token}"


def _content_length(response: object) -> int | None:
    headers = getattr(response, "headers", None)
    if headers is None:
        return None
    raw = headers.get("Content-Length")
    if raw is None:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def parse_zip_names(payload: bytes) -> list[str]:
    root = ET.fromstring(payload)
    names: list[str] = []
    for response in root.findall(f"{_NS}response"):
        if response.find(f".//{_NS}collection") is not None:
            continue
        href = response.find(f"{_NS}href")
        if href is None or not href.text:
            continue
        basename = unquote(href.text).rstrip("/").rsplit("/", 1)[-1]
        if basename.endswith(".zip"):
            names.append(basename)
    return names


class WebDavSource:
    def __init__(
        self,
        base_url: str = WEBDAV_BASE,
        sleep: Callable[[float], None] = time.sleep,
        opener: urllib.request.OpenerDirector | None = None,
    ) -> None:
        self._base_url = base_url if base_url.endswith("/") else f"{base_url}/"
        self._sleep = sleep
        self._opener = opener or urllib.request.build_opener()
        self._cache: dict[str, list[str]] = {}

    def list_zips(self, month: str) -> list[str]:
        cached = self._cache.get(month)
        if cached is not None:
            return list(cached)
        request = self._request(f"{quote(month)}/", "PROPFIND")
        request.add_header("Depth", "1")
        payload = self._read(request)
        try:
            names = parse_zip_names(payload)
        except ET.ParseError as exc:
            raise DownloadFailed(
                f"PROPFIND listing for {month} is not valid XML: {exc}"
            ) from exc
        self._cache[month] = names
        return list(names)

    def download(self, month: str, name: str, dest: Path) -> None:
        request = self._request(f"{quote(month)}/{quote(name)}", "GET")
        dest.parent.mkdir(parents=True, exist_ok=True)

        def write(response: object) -> None:
            with dest.open("wb") as handle:
                shutil.copyfileobj(response, handle, length=_CHUNK)

        self._call(request, write)

    def _request(self, path: str, method: str) -> urllib.request.Request:
        return urllib.request.Request(
            self._base_url + path,
            method=method,
            headers={"Authorization": _authorization()},
        )

    def _read(self, request: urllib.request.Request) -> bytes:
        chunks: list[bytes] = []

        def collect(response: object) -> None:
            chunks.append(response.read())

        self._call(request, collect)
        return b"".join(chunks)

    def _call(self, request: urllib.request.Request, consume: Callable[[object], None]) -> None:
        last_error: Exception | None = None
        for attempt in range(3):
            try:
                with self._opener.open(request, timeout=60) as response:
                    reader = _ByteCountingReader(response)
                    consume(reader)
                    expected = _content_length(response)
                    if expected is not None and reader.bytes_read != expected:
                        raise _TruncatedBody(
                            f"read {reader.bytes_read} bytes, "
                            f"Content-Length was {expected}"
                        )
                return
            except urllib.error.HTTPError as exc:
                exc.close()
                if exc.code in (401, 403):
                    raise AccessDenied(
                        f"access denied (HTTP {exc.code}) for {request.full_url}"
                    ) from exc
                if exc.code == 404:
                    if request.get_method() == "PROPFIND":
                        raise MonthNotFound(
                            f"month not found (HTTP 404) at {request.full_url}"
                        ) from exc
                    raise DownloadFailed(
                        f"download failed (HTTP 404) for {request.full_url}"
                    ) from exc
                last_error = exc
                if exc.code not in _RETRYABLE or attempt == 2:
                    raise DownloadFailed(
                        f"request failed (HTTP {exc.code}) for {request.full_url}"
                    ) from exc
                self._sleep(_SLEEPS[attempt])
            except (
                urllib.error.URLError,
                TimeoutError,
                ConnectionError,
                OSError,
                http.client.IncompleteRead,
                _TruncatedBody,
            ) as exc:
                last_error = exc
                if attempt == 2:
                    raise DownloadFailed(
                        f"request failed for {request.full_url}: {exc}"
                    ) from exc
                self._sleep(_SLEEPS[attempt])
        raise DownloadFailed(f"request failed for {request.full_url}") from last_error