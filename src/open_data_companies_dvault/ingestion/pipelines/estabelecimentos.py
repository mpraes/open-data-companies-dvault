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