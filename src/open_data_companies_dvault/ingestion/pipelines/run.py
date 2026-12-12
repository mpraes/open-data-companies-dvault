from pathlib import Path

from open_data_companies_dvault.ingestion.land import Dataset, Source, land
from open_data_companies_dvault.ingestion.webdav import (
    DEFAULT_LANDING_ROOT,
    DEFAULT_MONTH,
    WebDavSource,
)


def run_dataset(
    dataset: Dataset,
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    root = DEFAULT_LANDING_ROOT if landing_root is None else landing_root
    client = WebDavSource() if source is None else source
    return land(dataset, month, root.resolve(), client)