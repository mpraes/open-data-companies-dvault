class IngestError(Exception):
    pass


class MonthNotFound(IngestError):
    pass


class AccessDenied(IngestError):
    pass


class DatasetEmpty(IngestError):
    pass


class ZipRejected(IngestError):
    pass


class DownloadFailed(IngestError):
    pass