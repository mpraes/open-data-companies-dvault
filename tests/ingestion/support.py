import zipfile
from pathlib import Path


def write_zip(path: Path, members: list[tuple[str, bytes]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as archive:
        for name, payload in members:
            archive.writestr(name, payload)


class FakeSource:
    def __init__(
        self,
        names: list[str],
        members: dict[str, list[tuple[str, bytes]]] | None = None,
        errors: dict[str, Exception] | None = None,
        list_error: Exception | None = None,
    ) -> None:
        self.names = names
        self.members = members or {}
        self.errors = errors or {}
        self.list_error = list_error
        self.downloaded: list[str] = []
        self.listed: list[str] = []

    def list_zips(self, month: str) -> list[str]:
        self.listed.append(month)
        if self.list_error is not None:
            raise self.list_error
        return list(self.names)

    def download(self, month: str, name: str, dest: Path) -> None:
        error = self.errors.get(name)
        if error is not None:
            raise error
        self.downloaded.append(name)
        payload = self.members.get(name, [("F.K03200$Z.D60912.CNAECSV", b"abc")])
        write_zip(dest, payload)