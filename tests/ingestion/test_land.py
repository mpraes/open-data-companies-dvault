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