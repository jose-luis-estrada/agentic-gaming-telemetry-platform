"""Where landing files go: an object store, or memory for tests."""

from contextlib import suppress
from typing import Protocol

from pyarrow import fs


class Writer(Protocol):
    def write(self, path: str, data: bytes) -> None: ...
    def delete(self, path: str) -> None: ...


class MemoryWriter:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def write(self, path: str, data: bytes) -> None:
        self.files[path] = data

    def delete(self, path: str) -> None:
        self.files.pop(path, None)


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
