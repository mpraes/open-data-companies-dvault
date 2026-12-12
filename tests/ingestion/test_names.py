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