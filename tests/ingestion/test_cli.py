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