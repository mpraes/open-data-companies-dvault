# Landing ingestion

Land Receita Federal CNPJ zip files from the public September 2026 share into `storage/landing`. Each zip becomes one CSV named from the zip stem. This spec does not parse columns, load a database, or ingest `Simples.zip`.

## Source

- WebDAV base: `https://arquivos.receitafederal.gov.br/public.php/webdav/`
- Share token: `YggdBLfdninEJX9`
- Auth: HTTP Basic, username = share token, password empty
- Month path: `/{month}/`, default `2026-09`
- Listing: `PROPFIND` with `Depth: 1`
- Socket timeout: 60 seconds on each blocking read or write. There is no total deadline, because a single zip is up to about 2.2 GB.
- Constants live in `src/open_data_companies_dvault/ingestion/webdav.py`:
  - `SHARE_TOKEN`
  - `WEBDAV_BASE`
  - `DEFAULT_MONTH = "2026-09"`
  - `DEFAULT_LANDING_ROOT = Path("storage/landing")`

## Datasets

Nine pipeline modules. Each one only declares its folder and zip prefix, then calls the shared `land()` helper. There is no `simples` module.

| Module | Folder | Zip prefix | Example zip | Landed file |
| --- | --- | --- | --- | --- |
| `cnaes` | `cnaes` | `Cnaes` | `Cnaes.zip` | `cnaes/cnaes.csv` |
| `empresas` | `empresas` | `Empresas` | `Empresas0.zip` | `empresas/empresas0.csv` |
| `estabelecimentos` | `estabelecimentos` | `Estabelecimentos` | `Estabelecimentos0.zip` | `estabelecimentos/estabelecimentos0.csv` |
| `motivos` | `motivos` | `Motivos` | `Motivos.zip` | `motivos/motivos.csv` |
| `municipios` | `municipios` | `Municipios` | `Municipios.zip` | `municipios/municipios.csv` |
| `naturezas` | `naturezas` | `Naturezas` | `Naturezas.zip` | `naturezas/naturezas.csv` |
| `paises` | `paises` | `Paises` | `Paises.zip` | `paises/paises.csv` |
| `qualificacoes` | `qualificacoes` | `Qualificacoes` | `Qualificacoes.zip` | `qualificacoes/qualificacoes.csv` |
| `socios` | `socios` | `Socios` | `Socios0.zip` | `socios/socios0.csv` |

A published name matches a dataset when it ends with `.zip` and starts with that prefix. Matching is case-sensitive. `Empresas` does not match `Estabelecimentos`.

The landed file name is the zip stem lowercased, plus `.csv`. `Empresas0.zip` becomes `empresas0.csv`.

## Layout

```
src/open_data_companies_dvault/ingestion/errors.py
src/open_data_companies_dvault/ingestion/webdav.py
src/open_data_companies_dvault/ingestion/extract.py
src/open_data_companies_dvault/ingestion/land.py
src/open_data_companies_dvault/ingestion/pipelines/__init__.py
src/open_data_companies_dvault/ingestion/pipelines/cnaes.py
src/open_data_companies_dvault/ingestion/pipelines/empresas.py
src/open_data_companies_dvault/ingestion/pipelines/estabelecimentos.py
src/open_data_companies_dvault/ingestion/pipelines/motivos.py
src/open_data_companies_dvault/ingestion/pipelines/municipios.py
src/open_data_companies_dvault/ingestion/pipelines/naturezas.py
src/open_data_companies_dvault/ingestion/pipelines/paises.py
src/open_data_companies_dvault/ingestion/pipelines/qualificacoes.py
src/open_data_companies_dvault/ingestion/pipelines/socios.py
tests/ingestion/
```

Runtime dependencies stay in the standard library. `pytest` is a dev dependency group in `pyproject.toml`.

`.gitignore` gains `storage/landing/**/*.csv` and `storage/landing/**/*.partial`.

## Pipeline interface

```python
@dataclass(frozen=True)
class Dataset:
    folder: str
    zip_prefix: str

class Source(Protocol):
    def list_zips(self, month: str) -> list[str]: ...
    def download(self, month: str, name: str, dest: Path) -> None: ...

def land(dataset: Dataset, month: str, landing_root: Path, source: Source) -> list[Path]: ...
```

Each module looks like this:

```python
DATASET = Dataset(folder="empresas", zip_prefix="Empresas")

def run(
    month: str = DEFAULT_MONTH,
    landing_root: Path | None = None,
    source: Source | None = None,
) -> list[Path]:
    ...
```

`run()` uses `DEFAULT_LANDING_ROOT` and a new `WebDavSource` when those arguments are omitted. `pipelines/__init__.py` exports `PIPELINES` in alphabetical folder order: cnaes, empresas, estabelecimentos, motivos, municipios, naturezas, paises, qualificacoes, socios. Each entry exposes `DATASET` and `run`.

`land()` returns every destination path for the matched zips, including files that were already present and skipped.

## Data flow

Work is sequential: one dataset at a time, one zip at a time.

1. `list_zips(month)` returns the basename of every `.zip` href in that month folder, after URL-unquoting. `WebDavSource` caches that list on the instance for the month, so a full ingest performs one `PROPFIND`. The parser ignores the collection href and any href that does not end in `.zip`.
2. Keep names that match the dataset prefix. Sort the filtered names by `(stem without a trailing integer, that integer or -1)`. `Empresas2.zip` comes before `Empresas10.zip`. A name with no trailing integer uses `-1` and sorts first.
3. For each zip, the destination is `landing_root / dataset.folder / f"{stem.lower()}.csv"`.
4. Delete leftover `{stem.lower()}.zip.partial` and `{stem.lower()}.csv.partial` for that stem. If the csv exists and its size is greater than 0, skip it. Do not download.
5. Otherwise create the folder and stream the zip to `{stem.lower()}.zip.partial` in the destination folder.
6. Open the zip. It must contain exactly one file member (directory entries do not count) and that member's size must be greater than 0.
7. Stream the member's bytes, unchanged, to `{stem.lower()}.csv.partial`. Do not decode text, add a header, or normalize newlines. Do not use the member name as a filesystem path, and do not use `extractall`.
8. `os.replace` the csv partial onto the destination, then delete the zip partial.

Copy with 1 MiB chunks. Both partials sit in the destination folder so the final rename stays on one filesystem.

`land()` prints one stdout line per zip: `wrote <path>` or `skipped <path>`. It does not print failures. It raises, and the CLI prints them.

## Errors

`ingestion/errors.py` defines `IngestError` and five subclasses:

- `MonthNotFound` — `PROPFIND` of `/{month}/` returns 404. Not retried.
- `AccessDenied` — `PROPFIND` or `GET` returns 401 or 403. Not retried.
- `DatasetEmpty` — the listing succeeded and no zip matched the prefix.
- `ZipRejected` — the zip does not contain exactly one non-empty file member.
- `DownloadFailed` — the listing or the download still failed after retries, or a `GET` returns 404. A 404 on `GET` is not retried.

Retries apply to timeouts, connection errors, and HTTP 429, 500, 502, 503, and 504. Three attempts total: try, sleep 1 second, try, sleep 2 seconds, try.

On `ZipRejected`, `DownloadFailed`, or `AccessDenied` while handling a zip, delete that zip's `.zip.partial` and `.csv.partial` if they exist. Leave any csv that was already published.

`ZipRejected`, `DownloadFailed`, and `DatasetEmpty` stop the rest of that dataset. A later dataset still runs.

`MonthNotFound` and `AccessDenied` stop the whole ingest. No later dataset runs.

A dataset that raises `DatasetEmpty` is a failed dataset. Later datasets still run.

## CLI

The console script stays `open-data-companies-dvault`, pointing at `open_data_companies_dvault:main`.

```
open-data-companies-dvault ingest [--month 2026-09] [--dataset NAME] [--landing-root PATH]
```

`main(argv: list[str] | None = None, source: Source | None = None) -> int` returns the exit code and does not call `sys.exit`. Tests pass a fake `Source`. `WebDavSource()` does no I/O until `list_zips` or `download`. `main` builds that client only after arguments validate, and only when `source` is omitted.

- `--month` defaults to `2026-09` and must match `YYYY-MM`. A bad value exits 2 and does not touch the network.
- `--dataset` selects one module by folder name. An unknown name exits 2 and does not touch the network.
- Omitting `--dataset` runs every entry in `PIPELINES`.
- `--landing-root` defaults to `storage/landing` relative to the current working directory.
- No subcommand prints help and exits 2.

The ingest command passes one `Source` into each `run()`. Exit 0 only when every selected dataset returns. Exit 1 when any dataset fails. Stderr for a dataset failure is `{folder} failed: {error}`. On `MonthNotFound` or `AccessDenied`, print that line and exit 1 before any later dataset runs.

## Tests

Tests live in `tests/ingestion/` and do not contact the share. `land()` tests pass a fake `Source`. WebDAV tests parse a saved `PROPFIND` body and download from a local HTTP handler. Zip fixtures are built in the test with one member named like `F.K03200$Z.D60912.CNAECSV`.

Required cases:

- `Empresas0.zip` lands at `empresas/empresas0.csv`.
- `Empresas2.zip` is ordered before `Empresas10.zip`.
- Destination bytes equal the zip member bytes.
- A non-empty csv is skipped, and `download` is not called.
- A missing csv is written. An empty csv is replaced.
- A zip with zero file members, two file members, or a zero-byte member raises `ZipRejected` and publishes no csv.
- A listing with no matching zip raises `DatasetEmpty`.
- After a failed extract, `.zip.partial` and `.csv.partial` are gone.
- After success, both partials are gone and the csv remains.
- The nine modules expose the folder and prefix in the table above. Importing the pipelines package does not expose a simples pipeline.
- `--dataset empresas` runs only that pipeline.
- Ingest with no `--dataset` runs all nine, in `PIPELINES` order.
- `ZipRejected`, `DownloadFailed`, or `DatasetEmpty` exits 1 and later datasets still run.
- `MonthNotFound` or `AccessDenied` exits 1 and later datasets do not run.
- Retry sleeps are patched in tests. A 503 followed by 200 downloads on the second attempt. A 404 on `GET` raises `DownloadFailed` after one attempt.
- The `PROPFIND` parser returns zip names, unquotes hrefs, and ignores the collection href.
- The default month passed to a pipeline is `2026-09`.
- An unknown `--dataset` or a malformed `--month` exits 2 and does not call `list_zips`.
