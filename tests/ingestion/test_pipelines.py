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