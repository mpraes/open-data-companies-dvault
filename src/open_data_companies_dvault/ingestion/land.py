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