# open-data-companies-dvault

Ingests Brazilian Receita Federal open company data from the public WebDAV share into a local landing area: each dataset zip is downloaded, validated, and extracted to CSV under `storage/landing/`.

Non-empty CSVs already present in the landing folders are **skipped**, so ingesting a later month into the same root does not overwrite existing files.

## Tests

```bash
uv sync --group dev
uv run pytest
```

## Ingest

```bash
uv run open-data-companies-dvault ingest [--month 2026-09] [--dataset NAME]
```

Omit `--dataset` to land all nine datasets for the month. Use `--landing-root` to choose a different landing directory (default: `storage/landing`).