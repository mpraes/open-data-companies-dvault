from open_data_companies_dvault.ingestion.errors import (
    AccessDenied,
    DatasetEmpty,
    DownloadFailed,
    IngestError,
    MonthNotFound,
    ZipRejected,
)


def test_error_types_extend_ingest_error():
    assert issubclass(MonthNotFound, IngestError)
    assert issubclass(AccessDenied, IngestError)
    assert issubclass(DatasetEmpty, IngestError)
    assert issubclass(ZipRejected, IngestError)
    assert issubclass(DownloadFailed, IngestError)