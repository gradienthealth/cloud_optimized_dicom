from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Iterator, Optional


@dataclass(frozen=True)
class BlobInfo:
    """Metadata of one stored object.

    `crc32c` is the base64-encoded, big-endian CRC32C of the stored bytes.
    `generation` changes on every write to the object. `updated` is
    timezone-aware.
    """

    generation: int
    size: int
    crc32c: str
    storage_class: str
    updated: datetime


class BlobStore(ABC):
    """Object storage addressed by URI (e.g. `gs://bucket/path/to/object`).

    The `NotFound` and `PreconditionFailed` that methods raise are the classes in
    `google.api_core.exceptions`, whatever the backend.
    """

    @abstractmethod
    def stat(self, uri: str) -> Optional[BlobInfo]:
        """Returns the metadata of the object at `uri`, or `None` if there is none."""

    def exists(self, uri: str) -> bool:
        return self.stat(uri) is not None

    @abstractmethod
    def read_bytes(self, uri: str) -> bytes:
        """Returns the contents of the object at `uri`.

        An object written with `content_encoding="gzip"` comes back decompressed.

        Raises:
            NotFound: if there is no object at `uri`.
        """

    @abstractmethod
    def download_to_file(
        self,
        uri: str,
        path: str,
        *,
        start: Optional[int] = None,
        end: Optional[int] = None,
    ) -> str:
        """Writes the contents of the object at `uri` to the local file `path`.

        With neither `start` nor `end`, a gzip-encoded object is written
        decompressed. A range always selects from the stored bytes.

        Args:
            end: Offset of the last byte to write, inclusive.

        Returns:
            The storage class of the object.

        Raises:
            NotFound: if there is no object at `uri`.
        """

    @abstractmethod
    def upload_bytes(
        self,
        uri: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        content_encoding: Optional[str] = None,
        if_generation_match: Optional[int] = None,
    ) -> BlobInfo:
        """Writes `data` to `uri`, replacing any object already there.

        Args:
            if_generation_match: Write only if the current object has this
                generation, or, for `0`, only if no object exists.

        Raises:
            PreconditionFailed: if `if_generation_match` does not match.
        """

    @abstractmethod
    def upload_file(
        self, uri: str, path: str, *, storage_class: Optional[str] = None
    ) -> BlobInfo:
        """Writes the local file `path` to `uri`, replacing any object already there.

        Args:
            storage_class: `None` leaves the choice to the store.
        """

    @abstractmethod
    def delete(self, uri: str, *, if_generation_match: Optional[int] = None) -> None:
        """Deletes the object at `uri`.

        Args:
            if_generation_match: Delete only if the object has this generation.

        Raises:
            NotFound: if there is no object at `uri`.
            PreconditionFailed: if `if_generation_match` does not match.
        """

    @abstractmethod
    def list_uris(self, prefix: str) -> Iterator[str]:
        """Yields the URI of every object whose URI starts with `prefix`.

        Args:
            prefix: Must include the full bucket name.
        """
