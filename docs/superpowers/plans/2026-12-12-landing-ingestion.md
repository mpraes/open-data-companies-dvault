# Landing Ingestion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Download Receita Federal CNPJ zips for one month and land each one as a stable CSV under `storage/landing/<folder>/`.

**Architecture:** Nine thin pipeline modules declare a folder and zip prefix and call a shared `land()` helper. `land()` lists the month through a `Source`, streams each matching zip to a partial file, extracts the single member to a CSV, and skips a destination that already has bytes. `WebDavSource` is the production `Source`. The CLI runs one dataset or all of them.

**Tech Stack:** Python 3.12, standard library only at runtime (`urllib`, `zipfile`, `xml.etree`), pytest as a uv dev dependency group.

## Global Constraints

- Runtime dependencies stay in the standard library. `pytest` is a dev dependency group in `pyproject.toml`.
- WebDAV base: `https://arquivos.receitafederal.gov.br/public.php/webdav/`
- Share token: `YggdBLfdninEJX9`
- Auth: HTTP Basic, username = share token, password empty
- `DEFAULT_MONTH = "2026-09"`
- `DEFAULT_LANDING_ROOT = Path("storage/landing")`
- Socket timeout: 60 seconds. No total deadline.
- Copy with 1 MiB chunks (`1024 * 1024`).
- Retries: three attempts total. Sleep 1 second, then 2 seconds. Retry timeouts, connection errors, and HTTP 429, 500, 502, 503, and 504. Do not retry 401, 403, or 404.
- Do not ingest `Simples.zip`. Do not parse columns or load a database.
- Landed name is the zip stem lowercased plus `.csv`.
- Preserve member bytes. Do not decode text, add a header, normalize newlines, or use `extractall`.
- `main(argv: list[str] | None = None, source: Source | None = None) -> int` returns the exit code and does not call `sys.exit`.
- Stderr for a dataset failure is `{folder} failed: {error}`.
- Tests must not contact `arquivos.receitafederal.gov.br`.

---

### Task 1: Ingest errors and test tooling

**Files:**
- Create: `src/open_data_companies_dvault/ingestion/__init__.py`
- Create: `src/open_data_companies_dvault/ingestion/errors.py`
- Create: `tests/ingestion/test_errors.py`
- Modify: `pyproject.toml`
- Modify: `.gitignore`

**Interfaces:**
- Consumes: none
- Produces: `IngestError`, `MonthNotFound`, `AccessDenied`, `DatasetEmpty`, `ZipRejected`, `DownloadFailed` in `open_data_companies_dvault.ingestion.errors`. Each subclass extends `IngestError`.

- [ ] **Step 1: Write the failing test**

Create `tests/ingestion/test_errors.py`:

```python
from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    DatasetEmpty,
    DownloadFailed,
    IngestError,
    MonthNotFound,
    ZipRejected,
)


def test_error_types_extend_ingest_error():
    assert issubclass(MonthNotFound, IngestError)
    assert issubclass(AccessDenied, IngestError)
    assert issubclass(DatasetEmpty, IngestError)
    assert issubclass(ZipRejected, IngestError)
    assert issubclass(DownloadFailed, IngestError)
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv add --dev pytest && uv run pytest tests/ingestion/test_errors.py -v`

Expected: FAIL with `ModuleNotFoundError` for `open_data_companies_dvault.ingestion.errors`

- [ ] **Step 3: Write the minimal implementation**

Create `src/open_data_companies_dvault/ingestion/__init__.py` as an empty file.

Create `src/open_data_companies_dvault/ingestion/errors.py`:

```python
class IngestError(Exception):
    pass


class MonthNotFound(IngestError):
    pass


class AccessDenied(IngestError):
    pass


class DatasetEmpty(IngestError):
    pass


class ZipRejected(IngestError):
    pass


class DownloadFailed(IngestError):
    pass
```

Append these lines to `.gitignore`:

```
storage/landing/**/*.csv
storage/landing/**/*.partial
```

`uv add --dev pytest` already adds the `dev` dependency group. Leave that edit in place.

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_errors.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml uv.lock .gitignore \
  src/open_data_companies_dvault/ingestion/__init__.py \
  src/open_data_companies_dvault/ingestion/errors.py \
  tests/ingestion/test_errors.py
git commit -m "$(cat <<'EOF'
Add ingest error types so a run can stop one dataset or the whole month.

EOF
)"
```

---

### Task 2: Zip selection and CSV names

**Files:**
- Create: `src/open_data_companies_dvault/ingestion/land.py`
- Create: `tests/ingestion/test_names.py`

**Interfaces:**
- Consumes: none
- Produces:
  - `matches_dataset(name: str, zip_prefix: str) -> bool`
  - `zip_sort_key(name: str) -> tuple[str, int]`
  - `csv_destination(landing_root: Path, folder: str, zip_name: str) -> Path`

- [ ] **Step 1: Write the failing test**

Create `tests/ingestion/test_names.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import (
    csv_destination,
    matches_dataset,
    zip_sort_key,
)


def test_prefix_match_is_case_sensitive_and_requires_zip_suffix():
    assert matches_dataset("Empresas0.zip", "Empresas")
    assert matches_dataset("Cnaes.zip", "Cnaes")
    assert not matches_dataset("Estabelecimentos0.zip", "Empresas")
    assert not matches_dataset("empresas0.zip", "Empresas")
    assert not matches_dataset("Empresas0.ZIP", "Empresas")
    assert not matches_dataset("Empresas0.zip.bak", "Empresas")


def test_numeric_suffix_sorts_as_an_integer_and_missing_suffix_sorts_first():
    names = ["Empresas10.zip", "Empresas2.zip", "Cnaes.zip", "Empresas.zip", "Empresas0.zip"]
    assert sorted(names, key=zip_sort_key) == [
        "Cnaes.zip",
        "Empresas.zip",
        "Empresas0.zip",
        "Empresas2.zip",
        "Empresas10.zip",
    ]


def test_destination_uses_the_lowercased_zip_stem():
    root = Path("storage/landing")
    assert csv_destination(root, "empresas", "Empresas0.zip") == Path(
        "storage/landing/empresas/empresas0.csv"
    )
    assert csv_destination(root, "cnaes", "Cnaes.zip") == Path(
        "storage/landing/cnaes/cnaes.csv"
    )
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_names.py -v`

Expected: FAIL with `ImportError` because `matches_dataset` is not defined

- [ ] **Step 3: Write the minimal implementation**

Create `src/open_data_companies_dvault/ingestion/land.py`:

```python
import re
from pathlib import Path

_TRAILING_DIGITS = re.compile(r"^(.*?)(\d+)$")


def matches_dataset(name: str, zip_prefix: str) -> bool:
    return name.endswith(".zip") and name.startswith(zip_prefix)


def zip_sort_key(name: str) -> tuple[str, int]:
    stem = Path(name).stem
    match = _TRAILING_DIGITS.fullmatch(stem)
    if match is None:
        return (stem, -1)
    return (match.group(1), int(match.group(2)))


def csv_destination(landing_root: Path, folder: str, zip_name: str) -> Path:
    return landing_root / folder / f"{Path(zip_name).stem.lower()}.csv"
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_names.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/open_data_companies_dvault/ingestion/land.py tests/ingestion/test_names.py
git commit -m "$(cat <<'EOF'
Name landed CSVs from the zip stem so monthly Receita filenames stay stable.

EOF
)"
```

---

### Task 3: Extract the single zip member

**Files:**
- Create: `src/open_data_companies_dvault/ingestion/extract.py`
- Create: `tests/ingestion/__init__.py`
- Create: `tests/__init__.py`
- Create: `tests/ingestion/support.py`
- Create: `tests/ingestion/test_extract.py`

**Interfaces:**
- Consumes: `ZipRejected` from `open_data_companies_dvault.ingestion.errors`
- Produces: `extract_member(zip_path: Path, dest: Path) -> None`. It writes the one file member's bytes to `dest`. Directory entries do not count. Zero file members, two file members, a zero-byte member, and a zip that `zipfile` cannot open raise `ZipRejected` and leave `dest` absent.

- [ ] **Step 1: Write the failing test**

Create empty `tests/__init__.py` and `tests/ingestion/__init__.py`.

Create `tests/ingestion/support.py`:

```python
import zipfile
from pathlib import Path


def write_zip(path: Path, members: list[tuple[str, bytes]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as archive:
        for name, payload in members:
            archive.writestr(name, payload)
```

Create `tests/ingestion/test_extract.py`:

```python
import zipfile
from pathlib import Path

import pytest

from open_data_companies_dvault.ingestion.errors import ZipRejected
from open_data_companies_dvault.ingestion.extract import extract_member
from tests.ingestion.support import write_zip

MEMBER = "F.K03200$Z.D60912.CNAECSV"
PAYLOAD = b'"0111301";"Cultivo de arroz"\n'


def test_extracts_member_bytes_without_using_the_member_name(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    write_zip(archive, [(MEMBER, PAYLOAD)])
    dest = tmp_path / "nested" / "cnaes.csv.partial"

    extract_member(archive, dest)

    assert dest.read_bytes() == PAYLOAD
    assert not (tmp_path / MEMBER).exists()


def test_directory_entry_does_not_count_as_the_file_member(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr(zipfile.ZipInfo("folder/"), b"")
        zf.writestr(MEMBER, PAYLOAD)
    dest = tmp_path / "cnaes.csv.partial"

    extract_member(archive, dest)

    assert dest.read_bytes() == PAYLOAD


def test_zero_members_are_rejected(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    write_zip(archive, [])
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected):
        extract_member(archive, dest)

    assert not dest.exists()


def test_two_members_are_rejected(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    write_zip(archive, [("a.csv", b"a"), ("b.csv", b"b")])
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected):
        extract_member(archive, dest)

    assert not dest.exists()


def test_zero_byte_member_is_rejected(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    write_zip(archive, [(MEMBER, b"")])
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected):
        extract_member(archive, dest)

    assert not dest.exists()


def test_unreadable_zip_is_rejected(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    archive.write_bytes(b"not a zip")
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected):
        extract_member(archive, dest)

    assert not dest.exists()
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_extract.py -v`

Expected: FAIL with `ModuleNotFoundError` for `open_data_companies_dvault.ingestion.extract`

- [ ] **Step 3: Write the minimal implementation**

Create `src/open_data_companies_dvault/ingestion/extract.py`:

```python
import shutil
import zipfile
from pathlib import Path

from open_data_companies_dvault.ingestion.errors import ZipRejected

_CHUNK = 1024 * 1024


def extract_member(zip_path: Path, dest: Path) -> None:
    try:
        archive = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise ZipRejected(
            f"{zip_path.name} must contain exactly one non-empty file"
        ) from exc
    with archive:
        members = [info for info in archive.infolist() if not info.is_dir()]
        if len(members) != 1 or members[0].file_size <= 0:
            raise ZipRejected(
                f"{zip_path.name} must contain exactly one non-empty file"
            )
        dest.parent.mkdir(parents=True, exist_ok=True)
        with archive.open(members[0], "r") as source, dest.open("wb") as target:
            shutil.copyfileobj(source, target, length=_CHUNK)
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_extract.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/open_data_companies_dvault/ingestion/extract.py \
  tests/__init__.py tests/ingestion/__init__.py \
  tests/ingestion/support.py tests/ingestion/test_extract.py
git commit -m "$(cat <<'EOF'
Extract the single Receita zip member without using its internal filename.

EOF
)"
```

---

### Task 4: Land a dataset from a Source

**Files:**
- Modify: `src/open_data_companies_dvault/ingestion/land.py`
- Modify: `tests/ingestion/support.py`
- Create: `tests/ingestion/test_land.py`

**Interfaces:**
- Consumes: `matches_dataset`, `zip_sort_key`, `csv_destination`, `extract_member`, `DatasetEmpty`, `ZipRejected`, `DownloadFailed`, `AccessDenied`
- Produces:

```python
@dataclass(frozen=True)
class Dataset:
    folder: str
    zip_prefix: str

class Source(Protocol):
    def list_zips(self, month: str) -> list[str]: ...
    def download(self, month: str, name: str, dest: Path) -> None: ...

def land(dataset: Dataset, month: str, landing_root: Path, source: Source) -> list[Path]: ...
```

`land` prints `wrote <path>` or `skipped <path>` to stdout. It returns every destination, including skipped files. It raises `DatasetEmpty` when nothing matches. `ZipRejected`, `DownloadFailed`, and `AccessDenied` delete that zip's partials, leave earlier CSVs in place, and stop later zips in the same dataset.

- [ ] **Step 1: Write the failing test**

Replace `tests/ingestion/support.py` with:

```python
import zipfile
from pathlib import Path


def write_zip(path: Path, members: list[tuple[str, bytes]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as archive:
        for name, payload in members:
            archive.writestr(name, payload)


class FakeSource:
    def __init__(
        self,
        names: list[str],
        members: dict[str, list[tuple[str, bytes]]] | None = None,
        errors: dict[str, Exception] | None = None,
        list_error: Exception | None = None,
    ) -> None:
        self.names = names
        self.members = members or {}
        self.errors = errors or {}
        self.list_error = list_error
        self.downloaded: list[str] = []
        self.listed: list[str] = []

    def list_zips(self, month: str) -> list[str]:
        self.listed.append(month)
        if self.list_error is not None:
            raise self.list_error
        return list(self.names)

    def download(self, month: str, name: str, dest: Path) -> None:
        error = self.errors.get(name)
        if error is not None:
            raise error
        self.downloaded.append(name)
        payload = self.members.get(name, [("F.K03200$Z.D60912.CNAECSV", b"abc")])
        write_zip(dest, payload)
```

Create `tests/ingestion/test_land.py`:

```python
from pathlib import Path

import pytest

from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    DatasetEmpty,
    DownloadFailed,
    MonthNotFound,
    ZipRejected,
)
from open_data_companies_dvault.ingestion.land import Dataset, land
from tests.ingestion.support import FakeSource

EMPRESAS = Dataset(folder="empresas", zip_prefix="Empresas")
PAYLOAD = b'"0111301";"Cultivo de arroz"\n'
MEMBER = "F.K03200$Z.D60912.CNAECSV"


def test_lands_empresas0_and_preserves_member_bytes(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    source = FakeSource(
        ["Empresas0.zip"],
        members={"Empresas0.zip": [(MEMBER, PAYLOAD)]},
    )

    result = land(EMPRESAS, "2026-09", tmp_path, source)

    dest = tmp_path / "empresas" / "empresas0.csv"
    assert result == [dest]
    assert dest.read_bytes() == PAYLOAD
    assert source.downloaded == ["Empresas0.zip"]
    assert f"wrote {dest}" in capsys.readouterr().out
    assert not list(tmp_path.rglob("*.partial"))


def test_orders_empresas2_before_empresas10(tmp_path: Path):
    source = FakeSource(["Empresas10.zip", "Empresas2.zip"])

    result = land(EMPRESAS, "2026-09", tmp_path, source)

    assert source.downloaded == ["Empresas2.zip", "Empresas10.zip"]
    assert result == [
        tmp_path / "empresas" / "empresas2.csv",
        tmp_path / "empresas" / "empresas10.csv",
    ]


def test_skips_non_empty_csv_without_downloading(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    dest = tmp_path / "empresas" / "empresas0.csv"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"keep")
    leftover = tmp_path / "empresas" / "empresas0.zip.partial"
    leftover.write_bytes(b"stale")
    source = FakeSource(["Empresas0.zip"])

    result = land(EMPRESAS, "2026-09", tmp_path, source)

    assert result == [dest]
    assert dest.read_bytes() == b"keep"
    assert source.downloaded == []
    assert f"skipped {dest}" in capsys.readouterr().out
    assert not leftover.exists()


def test_replaces_an_empty_csv(tmp_path: Path):
    dest = tmp_path / "empresas" / "empresas0.csv"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"")
    source = FakeSource(["Empresas0.zip"], members={"Empresas0.zip": [(MEMBER, PAYLOAD)]})

    land(EMPRESAS, "2026-09", tmp_path, source)

    assert dest.read_bytes() == PAYLOAD


def test_no_matching_zip_raises_dataset_empty(tmp_path: Path):
    source = FakeSource(["Simples.zip"])

    with pytest.raises(DatasetEmpty):
        land(EMPRESAS, "2026-09", tmp_path, source)


def test_rejected_zip_removes_partials_and_stops_later_zips(tmp_path: Path):
    source = FakeSource(
        ["Empresas0.zip", "Empresas1.zip"],
        members={"Empresas0.zip": [("a.csv", b"a"), ("b.csv", b"b")]},
    )

    with pytest.raises(ZipRejected):
        land(EMPRESAS, "2026-09", tmp_path, source)

    assert source.downloaded == ["Empresas0.zip"]
    assert not (tmp_path / "empresas" / "empresas0.csv").exists()
    assert not (tmp_path / "empresas" / "empresas1.csv").exists()
    assert not list(tmp_path.rglob("*.partial"))


def test_published_csv_remains_when_a_later_zip_fails(tmp_path: Path):
    source = FakeSource(
        ["Empresas0.zip", "Empresas1.zip"],
        errors={"Empresas1.zip": DownloadFailed("boom")},
    )

    with pytest.raises(DownloadFailed):
        land(EMPRESAS, "2026-09", tmp_path, source)

    assert (tmp_path / "empresas" / "empresas0.csv").read_bytes() == b"abc"
    assert not (tmp_path / "empresas" / "empresas1.csv").exists()
    assert source.downloaded == ["Empresas0.zip"]


def test_access_denied_during_download_removes_partials(tmp_path: Path):
    source = FakeSource(
        ["Empresas0.zip"],
        errors={"Empresas0.zip": AccessDenied("denied")},
    )

    with pytest.raises(AccessDenied):
        land(EMPRESAS, "2026-09", tmp_path, source)

    assert not list(tmp_path.rglob("*.partial"))
    assert not (tmp_path / "empresas" / "empresas0.csv").exists()


def test_month_not_found_propagates(tmp_path: Path):
    source = FakeSource([], list_error=MonthNotFound("missing"))

    with pytest.raises(MonthNotFound):
        land(EMPRESAS, "2026-09", tmp_path, source)
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_land.py -v`

Expected: FAIL with `ImportError` because `Dataset` and `land` are not defined

- [ ] **Step 3: Write the minimal implementation**

Replace `src/open_data_companies_dvault/ingestion/land.py` with:

```python
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    DatasetEmpty,
    DownloadFailed,
    ZipRejected,
)
from open_data_companies_dvault.ingestion.extract import extract_member

_TRAILING_DIGITS = re.compile(r"^(.*?)(\d+)$")


def matches_dataset(name: str, zip_prefix: str) -> bool:
    return name.endswith(".zip") and name.startswith(zip_prefix)


def zip_sort_key(name: str) -> tuple[str, int]:
    stem = Path(name).stem
    match = _TRAILING_DIGITS.fullmatch(stem)
    if match is None:
        return (stem, -1)
    return (match.group(1), int(match.group(2)))


def csv_destination(landing_root: Path, folder: str, zip_name: str) -> Path:
    return landing_root / folder / f"{Path(zip_name).stem.lower()}.csv"


def _partials(dest: Path) -> tuple[Path, Path]:
    stem = dest.name.removesuffix(".csv")
    return (
        dest.with_name(f"{stem}.zip.partial"),
        dest.with_name(f"{stem}.csv.partial"),
    )


@dataclass(frozen=True)
class Dataset:
    folder: str
    zip_prefix: str


class Source(Protocol):
    def list_zips(self, month: str) -> list[str]: ...

    def download(self, month: str, name: str, dest: Path) -> None: ...


def land(
    dataset: Dataset,
    month: str,
    landing_root: Path,
    source: Source,
) -> list[Path]:
    selected = sorted(
        (
            name
            for name in source.list_zips(month)
            if matches_dataset(name, dataset.zip_prefix)
        ),
        key=zip_sort_key,
    )
    if not selected:
        raise DatasetEmpty(f"no zips matched {dataset.zip_prefix} for {month}")

    destinations: list[Path] = []
    for name in selected:
        dest = csv_destination(landing_root, dataset.folder, name)
        zip_partial, csv_partial = _partials(dest)
        zip_partial.unlink(missing_ok=True)
        csv_partial.unlink(missing_ok=True)
        if dest.is_file() and dest.stat().st_size > 0:
            print(f"skipped {dest}")
            destinations.append(dest)
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            source.download(month, name, zip_partial)
            extract_member(zip_partial, csv_partial)
            csv_partial.replace(dest)
        except (ZipRejected, DownloadFailed, AccessDenied):
            zip_partial.unlink(missing_ok=True)
            csv_partial.unlink(missing_ok=True)
            raise
        zip_partial.unlink(missing_ok=True)
        print(f"wrote {dest}")
        destinations.append(dest)
    return destinations
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_names.py tests/ingestion/test_land.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/open_data_companies_dvault/ingestion/land.py \
  tests/ingestion/support.py tests/ingestion/test_land.py
git commit -m "$(cat <<'EOF'
Land each matching zip as one CSV and skip files that already have bytes.

EOF
)"
```

---

### Task 5: WebDAV source

**Files:**
- Create: `src/open_data_companies_dvault/ingestion/webdav.py`
- Create: `tests/ingestion/test_webdav.py`

**Interfaces:**
- Consumes: `MonthNotFound`, `AccessDenied`, `DownloadFailed`
- Produces:

```python
SHARE_TOKEN = "YggdBLfdninEJX9"
WEBDAV_BASE = "https://arquivos.receitafederal.gov.br/public.php/webdav/"
DEFAULT_MONTH = "2026-09"
DEFAULT_LANDING_ROOT = Path("storage/landing")

def parse_zip_names(payload: bytes) -> list[str]: ...

class WebDavSource:
    def __init__(
        self,
        base_url: str = WEBDAV_BASE,
        sleep: Callable[[float], None] = time.sleep,
        opener: urllib.request.OpenerDirector | None = None,
    ) -> None: ...
    def list_zips(self, month: str) -> list[str]: ...
    def download(self, month: str, name: str, dest: Path) -> None: ...
```

`WebDavSource()` performs no I/O. `list_zips` caches names per month on the instance. `parse_zip_names` returns basenames of `.zip` hrefs after URL-unquoting and ignores collection hrefs.

- [ ] **Step 1: Write the failing test**

Create `tests/ingestion/test_webdav.py`:

```python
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
        self.get_statuses = [200]
        self.body = b"hello"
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
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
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

    with pytest.raises(DownloadFailed):
        source.download("2026-09", "Empresas0.zip", tmp_path / "Empresas0.zip.partial")

    assert app.gets == 1
    assert slept == []
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_webdav.py -v`

Expected: FAIL with `ModuleNotFoundError` for `open_data_companies_dvault.ingestion.webdav`

- [ ] **Step 3: Write the minimal implementation**

Create `src/open_data_companies_dvault/ingestion/webdav.py`:

```python
import base64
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


def _authorization() -> str:
    token = base64.b64encode(f"{SHARE_TOKEN}:".encode("ascii")).decode("ascii")
    return f"Basic {token}"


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
        names = parse_zip_names(payload)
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
                    consume(response)
                return
            except urllib.error.HTTPError as exc:
                exc.close()
                if exc.code in (401, 403):
                    raise AccessDenied(f"access denied for {request.full_url}") from exc
                if exc.code == 404:
                    if request.get_method() == "PROPFIND":
                        raise MonthNotFound(f"month not found at {request.full_url}") from exc
                    raise DownloadFailed(f"download failed for {request.full_url}") from exc
                last_error = exc
                if exc.code not in _RETRYABLE or attempt == 2:
                    raise DownloadFailed(f"request failed for {request.full_url}") from exc
                self._sleep(_SLEEPS[attempt])
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
                last_error = exc
                if attempt == 2:
                    raise DownloadFailed(f"request failed for {request.full_url}") from exc
                self._sleep(_SLEEPS[attempt])
        raise DownloadFailed(f"request failed for {request.full_url}") from last_error
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_webdav.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/open_data_companies_dvault/ingestion/webdav.py tests/ingestion/test_webdav.py
git commit -m "$(cat <<'EOF'
List and download a Receita month over the public WebDAV share.

EOF
)"
```

---

### Task 6: Dataset pipeline modules

**Files:**
- Create: `src/open_data_companies_dvault/ingestion/pipelines/run.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/__init__.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/cnaes.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/empresas.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/estabelecimentos.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/motivos.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/municipios.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/naturezas.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/paises.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/qualificacoes.py`
- Create: `src/open_data_companies_dvault/ingestion/pipelines/socios.py`
- Create: `tests/ingestion/test_pipelines.py`

**Interfaces:**
- Consumes: `Dataset`, `Source`, `land`, `DEFAULT_MONTH`, `DEFAULT_LANDING_ROOT`, `WebDavSource`
- Produces: `run_dataset(dataset: Dataset, month: str = DEFAULT_MONTH, landing_root: Path | None = None, source: Source | None = None) -> list[Path]` in `pipelines/run.py`. It is the only place that chooses `DEFAULT_LANDING_ROOT` and constructs `WebDavSource`. `PIPELINES` is a tuple of the nine modules in this order: cnaes, empresas, estabelecimentos, motivos, municipios, naturezas, paises, qualificacoes, socios. Each module has `DATASET: Dataset` and `run(...)` with the same signature, and `run` only calls `run_dataset(DATASET, month, landing_root, source)`.

- [ ] **Step 1: Write the failing test**

Create `tests/ingestion/test_pipelines.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion import pipelines
from open_data_companies_dvault.ingestion.pipelines.cnaes import run as run_cnaes
from tests.ingestion.support import FakeSource

EXPECTED = [
    ("cnaes", "Cnaes"),
    ("empresas", "Empresas"),
    ("estabelecimentos", "Estabelecimentos"),
    ("motivos", "Motivos"),
    ("municipios", "Municipios"),
    ("naturezas", "Naturezas"),
    ("paises", "Paises"),
    ("qualificacoes", "Qualificacoes"),
    ("socios", "Socios"),
]


def test_pipelines_match_the_dataset_table_and_omit_simples():
    assert [
        (module.DATASET.folder, module.DATASET.zip_prefix) for module in pipelines.PIPELINES
    ] == EXPECTED
    assert not hasattr(pipelines, "simples")


def test_run_defaults_to_storage_landing_and_passes_the_source(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    source = FakeSource(["Cnaes.zip"], members={"Cnaes.zip": [("F.K03200$Z.D60912.CNAECSV", b"ok")]})

    result = run_cnaes(source=source)

    dest = tmp_path / "storage" / "landing" / "cnaes" / "cnaes.csv"
    assert result == [dest]
    assert dest.read_bytes() == b"ok"
    assert source.listed == ["2026-09"]
    assert isinstance(dest, Path)
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_pipelines.py -v`

Expected: FAIL with `ModuleNotFoundError` for `open_data_companies_dvault.ingestion.pipelines`

- [ ] **Step 3: Write the minimal implementation**

Create `src/open_data_companies_dvault/ingestion/pipelines/run.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source, land
from open_data_companies_dvault.ingestion.webdav import (
    DEFAULT_LANDING_ROOT,
    DEFAULT_MONTH,
    WebDavSource,
)


def run_dataset(
    dataset: Dataset,
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    root = DEFAULT_LANDING_ROOT if landing_root is None else landing_root
    client = WebDavSource() if source is None else source
    return land(dataset, month, root, client)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/cnaes.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="cnaes", zip_prefix="Cnaes")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/empresas.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="empresas", zip_prefix="Empresas")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/estabelecimentos.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="estabelecimentos", zip_prefix="Estabelecimentos")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/motivos.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="motivos", zip_prefix="Motivos")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/municipios.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="municipios", zip_prefix="Municipios")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/naturezas.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="naturezas", zip_prefix="Naturezas")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/paises.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="paises", zip_prefix="Paises")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/qualificacoes.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="qualificacoes", zip_prefix="Qualificacoes")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/socios.py`:

```python
from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source
from open_data_companies_dvault.ingestion.pipelines.run import run_dataset
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

DATASET = Dataset(folder="socios", zip_prefix="Socios")


def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    return run_dataset(DATASET, month, landing_root, source)
```

Create `src/open_data_companies_dvault/ingestion/pipelines/__init__.py`:

```python
from open_data_companies_dvault.ingestion.pipelines import (
    cnaes,
    empresas,
    estabelecimentos,
    motivos,
    municipios,
    naturezas,
    paises,
    qualificacoes,
    socios,
)

PIPELINES = (
    cnaes,
    empresas,
    estabelecimentos,
    motivos,
    municipios,
    naturezas,
    paises,
    qualificacoes,
    socios,
)
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_pipelines.py -v`

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/open_data_companies_dvault/ingestion/pipelines tests/ingestion/test_pipelines.py
git commit -m "$(cat <<'EOF'
Add one landing pipeline per Receita folder, excluding Simples.

EOF
)"
```

---

### Task 7: Ingest CLI

**Files:**
- Modify: `src/open_data_companies_dvault/__init__.py`
- Create: `tests/ingestion/test_cli.py`

**Interfaces:**
- Consumes: `PIPELINES`, `IngestError`, `MonthNotFound`, `AccessDenied`, `WebDavSource`, `DEFAULT_MONTH`, `FakeSource`
- Produces: `main(argv: list[str] | None = None, source: Source | None = None) -> int`

- [ ] **Step 1: Write the failing test**

Create `tests/ingestion/test_cli.py`:

```python
from pathlib import Path

import pytest

from open_data_companies_dvault import main
from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    DownloadFailed,
    MonthNotFound,
)
from tests.ingestion.support import FakeSource

ALL_ZIPS = [
    "Cnaes.zip",
    "Empresas0.zip",
    "Estabelecimentos0.zip",
    "Motivos.zip",
    "Municipios.zip",
    "Naturezas.zip",
    "Paises.zip",
    "Qualificacoes.zip",
    "Socios0.zip",
]


def test_dataset_empresas_runs_only_that_pipeline(tmp_path: Path):
    source = FakeSource(ALL_ZIPS)

    code = main(
        ["ingest", "--dataset", "empresas", "--landing-root", str(tmp_path)],
        source=source,
    )

    assert code == 0
    assert source.downloaded == ["Empresas0.zip"]
    assert source.listed == ["2026-09"]


def test_ingest_without_dataset_runs_all_nine_in_order(tmp_path: Path):
    source = FakeSource(ALL_ZIPS)

    code = main(["ingest", "--landing-root", str(tmp_path)], source=source)

    assert code == 0
    assert source.downloaded == ALL_ZIPS


def test_download_failed_exits_1_and_continues(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    source = FakeSource(ALL_ZIPS, errors={"Empresas0.zip": DownloadFailed("boom")})

    code = main(["ingest", "--landing-root", str(tmp_path)], source=source)

    assert code == 1
    assert "empresas failed: boom" in capsys.readouterr().err
    assert "Estabelecimentos0.zip" in source.downloaded
    assert "Socios0.zip" in source.downloaded


def test_dataset_empty_exits_1_and_later_datasets_still_list(tmp_path: Path):
    source = FakeSource(["Cnaes.zip"])

    code = main(["ingest", "--landing-root", str(tmp_path)], source=source)

    assert code == 1
    assert source.listed == ["2026-09"] * 9
    assert source.downloaded == ["Cnaes.zip"]


def test_month_not_found_stops_the_ingest(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    source = FakeSource([], list_error=MonthNotFound("missing"))

    code = main(["ingest", "--landing-root", str(tmp_path)], source=source)

    assert code == 1
    assert source.listed == ["2026-09"]
    assert "cnaes failed: missing" in capsys.readouterr().err


def test_access_denied_stops_the_ingest(tmp_path: Path):
    source = FakeSource([], list_error=AccessDenied("denied"))

    code = main(["ingest", "--landing-root", str(tmp_path)], source=source)

    assert code == 1
    assert source.listed == ["2026-09"]


def test_unknown_dataset_and_bad_month_exit_2_without_listing():
    source = FakeSource(ALL_ZIPS)

    assert main(["ingest", "--dataset", "simples"], source=source) == 2
    assert main(["ingest", "--month", "2026-9"], source=source) == 2
    assert source.listed == []


def test_missing_subcommand_exits_2(capsys: pytest.CaptureFixture[str]):
    code = main([])

    assert code == 2
    assert "ingest" in capsys.readouterr().out


def test_invalid_args_do_not_construct_webdav(monkeypatch):
    def explode(*args, **kwargs):
        raise AssertionError("constructed")

    monkeypatch.setattr(
        "open_data_companies_dvault.ingestion.webdav.WebDavSource",
        explode,
    )

    assert main(["ingest", "--month", "September"]) == 2


def test_zip_rejected_exits_1_and_continues(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    source = FakeSource(
        ALL_ZIPS,
        members={"Empresas0.zip": [("a.csv", b"a"), ("b.csv", b"b")]},
    )

    code = main(["ingest", "--landing-root", str(tmp_path)], source=source)

    assert code == 1
    assert "empresas failed:" in capsys.readouterr().err
    assert "Estabelecimentos0.zip" in source.downloaded
    assert not (tmp_path / "empresas" / "empresas0.csv").exists()
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_cli.py -v`

Expected: FAIL because `main` still prints the hello message and returns `None`, so the exit code is not `0` or `2`

- [ ] **Step 3: Write the minimal implementation**

Replace `src/open_data_companies_dvault/__init__.py` with:

```python
import argparse
import re
import sys
from pathlib import Path

from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    IngestError,
    MonthNotFound,
)
from open_data_companies_dvault.ingestion.land import Source
from open_data_companies_dvault.ingestion.pipelines import PIPELINES
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

_MONTH = re.compile(r"^\d{4}-\d{2}$")


def main(argv: list[str] | None = None, source: Source | None = None) -> int:
    parser = argparse.ArgumentParser(prog="open-data-companies-dvault")
    subparsers = parser.add_subparsers(dest="command")
    ingest = subparsers.add_parser("ingest")
    ingest.add_argument("--month", default=DEFAULT_MONTH)
    ingest.add_argument("--dataset")
    ingest.add_argument("--landing-root")
    args = parser.parse_args(argv)
    if args.command != "ingest":
        parser.print_help()
        return 2
    if _MONTH.fullmatch(args.month) is None:
        print("month must match YYYY-MM", file=sys.stderr)
        return 2
    selected = list(PIPELINES)
    if args.dataset is not None:
        selected = [item for item in PIPELINES if item.DATASET.folder == args.dataset]
        if len(selected) != 1:
            print(f"unknown dataset {args.dataset}", file=sys.stderr)
            return 2
    if source is None:
        from open_data_companies_dvault.ingestion.webdav import WebDavSource

        source = WebDavSource()
    landing_root = Path(args.landing_root) if args.landing_root is not None else None
    failed = False
    for pipeline in selected:
        try:
            pipeline.run(month=args.month, landing_root=landing_root, source=source)
        except (MonthNotFound, AccessDenied) as exc:
            print(f"{pipeline.DATASET.folder} failed: {exc}", file=sys.stderr)
            return 1
        except IngestError as exc:
            print(f"{pipeline.DATASET.folder} failed: {exc}", file=sys.stderr)
            failed = True
    return 1 if failed else 0
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `uv run pytest tests/ingestion -v`

Expected: PASS for every test in `tests/ingestion`

- [ ] **Step 5: Commit**

```bash
git add src/open_data_companies_dvault/__init__.py tests/ingestion/test_cli.py
git commit -m "$(cat <<'EOF'
Add an ingest command that lands one Receita dataset or the whole month.

EOF
)"
```
