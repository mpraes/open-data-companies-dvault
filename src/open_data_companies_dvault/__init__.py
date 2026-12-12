import argparse
import re
import sys
from pathlib import Path

from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    IngestError,
    MonthNotFound,
)
from open_data_companies_dvault.ingestion.land import Source
from open_data_companies_dvault.ingestion.pipelines import PIPELINES
from open_data_companies_dvault.ingestion.webdav import DEFAULT_MONTH

_MONTH = re.compile(r"^\d{4}-\d{2}$")


def main(argv: list[str] | None = None, source: Source | None = None) -> int:
    parser = argparse.ArgumentParser(prog="open-data-companies-dvault")
    subparsers = parser.add_subparsers(dest="command")
    ingest = subparsers.add_parser("ingest")
    ingest.add_argument("--month", default=DEFAULT_MONTH)
    ingest.add_argument("--dataset")
    ingest.add_argument("--landing-root")
    args = parser.parse_args(argv)
    if args.command != "ingest":
        parser.print_help()
        return 2
    if _MONTH.fullmatch(args.month) is None:
        print("month must match YYYY-MM", file=sys.stderr)
        return 2
    selected = list(PIPELINES)
    if args.dataset is not None:
        selected = [item for item in PIPELINES if item.DATASET.folder == args.dataset]
        if len(selected) != 1:
            print(f"unknown dataset {args.dataset}", file=sys.stderr)
            return 2
    if source is None:
        from open_data_companies_dvault.ingestion.webdav import WebDavSource

        source = WebDavSource()
    landing_root = Path(args.landing_root) if args.landing_root is not None else None
    failed = False
    for pipeline in selected:
        try:
            pipeline.run(month=args.month, landing_root=landing_root, source=source)
        except (MonthNotFound, AccessDenied) as exc:
            print(f"{pipeline.DATASET.folder} failed: {exc}", file=sys.stderr)
            return 1
        except IngestError as exc:
            print(f"{pipeline.DATASET.folder} failed: {exc}", file=sys.stderr)
            failed = True
    return 1 if failed else 0