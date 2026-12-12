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

    with pytest.raises(ZipRejected, match="no file members"):
        extract_member(archive, dest)

    assert not dest.exists()


def test_two_members_are_rejected(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    write_zip(archive, [("a.csv", b"a"), ("b.csv", b"b")])
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected, match="2 file members"):
        extract_member(archive, dest)

    assert not dest.exists()


def test_zero_byte_member_is_rejected(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    write_zip(archive, [(MEMBER, b"")])
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected, match="empty \\(0 bytes\\)"):
        extract_member(archive, dest)

    assert not dest.exists()


def test_unreadable_zip_is_rejected(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    archive.write_bytes(b"not a zip")
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected, match="unreadable or corrupt"):
        extract_member(archive, dest)

    assert not dest.exists()


def test_corrupt_member_crc_raises_zip_rejected_without_partial_dest(tmp_path: Path):
    archive = tmp_path / "Cnaes.zip"
    write_zip(archive, [(MEMBER, PAYLOAD)])
    data = bytearray(archive.read_bytes())
    data[min(50, len(data) - 1)] ^= 0xFF
    archive.write_bytes(data)
    dest = tmp_path / "cnaes.csv.partial"

    with pytest.raises(ZipRejected, match="failed to read zip member|unreadable or corrupt"):
        extract_member(archive, dest)

    assert not dest.exists()