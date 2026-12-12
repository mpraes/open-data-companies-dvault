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