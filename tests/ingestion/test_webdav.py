import base64
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    DownloadFailed,
    MonthNotFound,
)
from open_data_companies_dvault.ingestion.webdav import (
    DEFAULT_LANDING_ROOT,
    DEFAULT_MONTH,
    SHARE_TOKEN,
    WEBDAV_BASE,
    WebDavSource,
    parse_zip_names,
)

PROPFIND = """<?xml version="1.0"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/public.php/webdav/2026-09/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-09/Empresas0.zip</d:href>
    <d:propstat><d:prop><d:resourcetype/></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-09/Paises%24.zip</d:href>
    <d:propstat><d:prop><d:resourcetype/></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-09/readme.txt</d:href>
    <d:propstat><d:prop><d:resourcetype/></d:prop></d:propstat>
  </d:response>
</d:multistatus>
"""


def test_parse_zip_names_unquotes_and_ignores_the_collection_and_non_zips():
    assert parse_zip_names(PROPFIND.encode()) == ["Empresas0.zip", "Paises$.zip"]


def test_constants():
    assert SHARE_TOKEN == "YggdBLfdninEJX9"
    assert WEBDAV_BASE == "https://arquivos.receitafederal.gov.br/public.php/webdav/"
    assert DEFAULT_MONTH == "2026-09"
    assert DEFAULT_LANDING_ROOT == Path("storage/landing")


class _ExplodingOpener:
    def open(self, request, timeout=None):
        raise AssertionError("opened")


def test_constructor_does_not_open_a_connection():
    WebDavSource(opener=_ExplodingOpener())


class _App:
    def __init__(self) -> None:
        self.propfinds = 0
        self.gets = 0
        self.propfind_status = 200
        self.propfind_body: bytes | None = None
        self.get_statuses = [200]
        self.body = b"hello"
        self.lying_content_length: int | None = None
        self.depth: str | None = None
        self.authorization: str | None = None


def _handler(app: _App) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: object) -> None:
            return

        def do_PROPFIND(self) -> None:
            app.propfinds += 1
            app.depth = self.headers.get("Depth")
            app.authorization = self.headers.get("Authorization")
            if app.propfind_body is not None:
                body = app.propfind_body
            else:
                body = PROPFIND.encode() if app.propfind_status == 200 else b""
            self.send_response(app.propfind_status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            app.gets += 1
            app.authorization = self.headers.get("Authorization")
            status = app.get_statuses[min(app.gets - 1, len(app.get_statuses) - 1)]
            body = app.body if status == 200 else b""
            content_length = (
                app.lying_content_length
                if app.lying_content_length is not None and status == 200
                else len(body)
            )
            self.send_response(status)
            self.send_header("Content-Length", str(content_length))
            self.end_headers()
            self.wfile.write(body)

    return Handler


@pytest.fixture
def share():
    app = _App()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(app))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}/"
    try:
        yield app, base
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_list_zips_caches_one_propfind(share):
    app, base = share
    slept: list[float] = []
    source = WebDavSource(base_url=base, sleep=slept.append)

    assert source.list_zips("2026-09") == ["Empresas0.zip", "Paises$.zip"]
    assert source.list_zips("2026-09") == ["Empresas0.zip", "Paises$.zip"]
    assert app.propfinds == 1
    assert app.depth == "1"
    assert app.authorization == "Basic " + base64.b64encode(b"YggdBLfdninEJX9:").decode("ascii")
    assert slept == []


def test_missing_month_is_not_retried(share):
    app, base = share
    app.propfind_status = 404
    source = WebDavSource(base_url=base, sleep=lambda _seconds: None)

    with pytest.raises(MonthNotFound):
        source.list_zips("2026-09")

    assert app.propfinds == 1


def test_unauthorized_listing_is_access_denied(share):
    app, base = share
    app.propfind_status = 401
    source = WebDavSource(base_url=base, sleep=lambda _seconds: None)

    with pytest.raises(AccessDenied):
        source.list_zips("2026-09")

    assert app.propfinds == 1


def test_forbidden_listing_is_access_denied(share):
    app, base = share
    app.propfind_status = 403
    source = WebDavSource(base_url=base, sleep=lambda _seconds: None)

    with pytest.raises(AccessDenied):
        source.list_zips("2026-09")

    assert app.propfinds == 1


def test_503_then_200_downloads_on_the_second_attempt(share, tmp_path: Path):
    app, base = share
    app.get_statuses = [503, 200]
    app.body = b"hello"
    slept: list[float] = []
    source = WebDavSource(base_url=base, sleep=slept.append)
    dest = tmp_path / "Empresas0.zip.partial"

    source.download("2026-09", "Empresas0.zip", dest)

    assert dest.read_bytes() == b"hello"
    assert app.gets == 2
    assert slept == [1]


def test_404_get_fails_once(share, tmp_path: Path):
    app, base = share
    app.get_statuses = [404]
    slept: list[float] = []
    source = WebDavSource(base_url=base, sleep=slept.append)

    with pytest.raises(DownloadFailed, match="HTTP 404"):
        source.download("2026-09", "Empresas0.zip", tmp_path / "Empresas0.zip.partial")

    assert app.gets == 1
    assert slept == []


def test_truncated_get_retries_then_download_failed(share, tmp_path: Path):
    app, base = share
    app.body = b"short"
    app.lying_content_length = 100
    slept: list[float] = []
    source = WebDavSource(base_url=base, sleep=slept.append)

    with pytest.raises(DownloadFailed, match="Content-Length was 100"):
        source.download("2026-09", "Empresas0.zip", tmp_path / "Empresas0.zip.partial")

    assert app.gets == 3
    assert slept == [1, 2]


def test_malformed_propfind_xml_raises_download_failed(share):
    app, base = share
    app.propfind_body = b"<not-xml"
    slept: list[float] = []
    source = WebDavSource(base_url=base, sleep=slept.append)

    with pytest.raises(DownloadFailed, match="not valid XML"):
        source.list_zips("2026-09")

    assert app.propfinds == 1
    assert slept == []