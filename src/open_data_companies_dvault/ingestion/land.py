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