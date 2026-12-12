"""Where landing files go: an object store, or memory for tests."""

from contextlib import suppress
from typing import TYPE_CHECKING, Protocol

from pyarrow import fs

if TYPE_CHECKING:
    from telemetry.environment import Environment


class Writer(Protocol):
    def write(self, path: str, data: bytes) -> None: ...
    def delete(self, path: str) -> None: ...
    def read(self, path: str) -> bytes | None: ...
    def is_empty(self) -> bool: ...


class MemoryWriter:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def write(self, path: str, data: bytes) -> None:
        self.files[path] = data

    def delete(self, path: str) -> None:
        self.files.pop(path, None)

    def read(self, path: str) -> bytes | None:
        return self.files.get(path)

    def is_empty(self) -> bool:
        return not self.files


class FileSystemWriter:
    """Writes under `root` (for S3: "<bucket>/<prefix>") of a pyarrow object-store filesystem."""

    def __init__(self, filesystem: fs.FileSystem, root: str) -> None:
        self.filesystem, self.root = filesystem, root.rstrip("/")

    def write(self, path: str, data: bytes) -> None:
        with self.filesystem.open_output_stream(f"{self.root}/{path}") as stream:
            stream.write(data)

    def delete(self, path: str) -> None:
        with suppress(FileNotFoundError):
            self.filesystem.delete_file(f"{self.root}/{path}")

    def read(self, path: str) -> bytes | None:
        try:
            with self.filesystem.open_input_stream(f"{self.root}/{path}") as stream:
                data: bytes = stream.read()
        except FileNotFoundError:
            return None
        return data

    def is_empty(self) -> bool:
        """Nothing under the root: one listing level is enough (no recursion over ~33k files)."""
        selector = fs.FileSelector(self.root, allow_not_found=True)
        return not self.filesystem.get_file_info(selector)


def landing_writer(envt: "Environment") -> FileSystemWriter:
    """The environment's landing: `<lake_uri without scheme>/landing` on its object store."""
    from telemetry.environment import s3_filesystem

    return FileSystemWriter(s3_filesystem(envt), f"{envt.lake_uri.partition('://')[2]}/landing")
