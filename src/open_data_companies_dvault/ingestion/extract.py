import shutil
import zipfile
import zlib
from pathlib import Path

from open_data_companies_dvault.ingestion.errors import ZipRejected

_CHUNK = 1024 * 1024


def extract_member(zip_path: Path, dest: Path) -> None:
    name = zip_path.name
    try:
        archive = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise ZipRejected(f"{name}: zip is unreadable or corrupt ({exc})") from exc
    with archive:
        members = [info for info in archive.infolist() if not info.is_dir()]
        if len(members) == 0:
            raise ZipRejected(f"{name}: zip has no file members")
        if len(members) > 1:
            raise ZipRejected(
                f"{name}: zip has {len(members)} file members, expected exactly one"
            )
        if members[0].file_size <= 0:
            raise ZipRejected(f"{name}: sole file member is empty (0 bytes)")
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            with archive.open(members[0], "r") as source, dest.open("wb") as target:
                shutil.copyfileobj(source, target, length=_CHUNK)
        except Exception as exc:
            if dest.exists():
                dest.unlink()
            if isinstance(exc, (zipfile.BadZipFile, zlib.error, EOFError)):
                raise ZipRejected(
                    f"{name}: failed to read zip member ({exc})"
                ) from exc
            raise ZipRejected(f"{name}: failed to extract zip member ({exc})") from exc