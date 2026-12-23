"""Converts a DICOM header to JSON and lists each value the JSON does not hold.

The header follows the DICOM JSON Model. A value that breaks its VR's rules is
kept, and a large binary value becomes a pointer into the file. Both are listed
as header exceptions; the README's "Header exceptions" section specifies them.
"""

import base64
import hashlib
import json
import math
from contextlib import contextmanager
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import BinaryIO, Iterator, Optional

import pydicom
import pydicom.config
from pydicom.datadict import dictionary_VR
from pydicom.dataelem import DataElement, RawDataElement
from pydicom.tag import BaseTag
from pydicom.valuerep import VR, validate_value

from cloud_optimized_dicom.config import logger

PIXEL_DATA_TAGS = frozenset({0x7FE00008, 0x7FE00009, 0x7FE00010})

# pydicom measures the inline limit on the base64 text; 1024 characters hold
# 768 bytes.
_BASE64_INLINE_LIMIT = 1024
_PIXEL_DATA_HEAD_SIZE = 512


@dataclass
class HeaderJson:
    """A header as DICOM JSON, with its exceptions.

    Attributes:
        elements: DICOM JSON Model dict, keyed by tag.
        exceptions: One record per value that `elements` does not hold as a
            whole, valid value, in file order.
    """

    elements: dict = field(default_factory=dict)
    exceptions: list[dict] = field(default_factory=list)


def extract_header_json(
    ds: pydicom.FileDataset, file: BinaryIO, uri: str
) -> HeaderJson:
    """Converts `ds` and its File Meta Information to JSON.

    Call this before anything reads an element of `ds`: pydicom checks a value
    only the first time it converts it.

    Args:
        ds: Dataset read from `file` without deferred values.
        file: The open file, used to check each pointer.
        uri: URI of the file, written into the pointers.
    """
    writer = _HeaderWriter(file, uri)
    elements = writer.write_dataset(ds)
    elements.update(writer.write_dataset(ds.file_meta))
    return HeaderJson(elements=elements, exceptions=writer.exceptions)


class _HeaderWriter:
    """Converts datasets of one file, collecting exceptions as it goes."""

    def __init__(self, file: BinaryIO, uri: str):
        self._file = file
        self._uri = uri
        self.exceptions: list[dict] = []

    def write_dataset(
        self, ds: pydicom.Dataset, *, origin: int = 0, parent_path: str = ""
    ) -> dict:
        """Returns `ds` as a DICOM JSON dict.

        Args:
            ds: Dataset to convert.
            origin: File position that the positions in `ds` count from.
            parent_path: Path of the sequence item, with a trailing slash.
        """
        raw_elements = {tag: ds.get_item(tag) for tag in ds.keys()}
        # Every element is read strictly before any is read leniently: a
        # private element's VR depends on its creator element, so a creator
        # already read leniently would hide that the private element failed.
        rejected = _read_strictly(ds)
        elements = {}
        for tag, raw in raw_elements.items():
            element_json = self._write_element(
                ds, raw, origin, f"{parent_path}{tag:08X}", tag in rejected
            )
            if element_json is not None:
                elements[f"{tag:08X}"] = element_json
        return elements

    def _write_element(
        self,
        ds: pydicom.Dataset,
        raw: RawDataElement | DataElement,
        origin: int,
        path: str,
        is_invalid: bool,
    ) -> Optional[dict]:
        """Returns the element's JSON, or `None` if it has no faithful one."""
        is_raw = isinstance(raw, RawDataElement)
        position = origin + (raw.value_tell if is_raw else raw.file_tell)
        element = _read_leniently(ds, raw.tag)
        exception = {
            "path": path,
            "vr": str(_declared_vr(raw) if element is None else element.VR),
            "reason": "invalid",
        }
        if is_invalid:
            # Listed before the elements nested in it, to keep file order.
            self.exceptions.append(exception)

        if element is not None and element.VR == VR.SQ:
            # pydicom parses a defined-length sequence from a copy of its
            # value, so positions inside it count from the value's start.
            item_origin = position if is_raw else origin
            element_json = {
                "vr": "SQ",
                "Value": [
                    self.write_dataset(
                        item, origin=item_origin, parent_path=f"{path}/{index}/"
                    )
                    for index, item in enumerate(element.value)
                ],
            }
        elif element is not None and _is_large_binary(element):
            element_json = self._write_pointer(element, position)
            if not is_invalid and element.tag not in PIXEL_DATA_TAGS:
                self.exceptions.append(
                    {**exception, "reason": "large", "length": len(element.value)}
                )
        else:
            element_json = _to_faithful_json(element, raw, is_invalid)
            if element_json is None and not is_invalid:
                is_invalid = True
                self.exceptions.append(exception)

        if is_invalid:
            original = _original_bytes(raw)
            exception["length"] = len(original)
            pointer = (element_json or {}).get("BulkDataURI", {})
            if "offset" not in pointer:
                exception["raw"] = base64.b64encode(original).decode("ascii")
        return element_json

    def _write_pointer(self, element: DataElement, position: int) -> dict:
        value = element.value
        if element.tag in PIXEL_DATA_TAGS:
            head = value[:_PIXEL_DATA_HEAD_SIZE].decode("utf-8", errors="replace")
            pointer = {"uri": self._uri, "head": head}
        else:
            pointer = {"uri": self._uri}
            if self._is_at(position, value):
                pointer["offset"] = position
            else:
                # Expected in a deflated file, where positions count through
                # the inflated data set.
                logger.warning(
                    f"No file position for {element.tag} in {self._uri}: "
                    "its bytes are not stored as is"
                )
            pointer["length"] = len(value)
            pointer["sha256"] = hashlib.sha256(value).hexdigest()
        return {"vr": str(element.VR), "BulkDataURI": pointer}

    def _is_at(self, position: int, value: bytes) -> bool:
        self._file.seek(position)
        return self._file.read(len(value)) == value


def _read_strictly(ds: pydicom.Dataset) -> set[BaseTag]:
    """Converts each element of `ds`, returning the tags pydicom rejects.

    A rejected element stays raw in `ds`.
    """
    rejected = set()
    with pydicom.config.strict_reading():
        for tag in list(ds.keys()):
            if isinstance(element := ds.get_item(tag), DataElement):
                # dcmread already converted it, checking nothing.
                if not _is_valid_uid_element(element):
                    rejected.add(tag)
                continue
            try:
                ds[tag]
            except Exception:
                # pydicom raises many unrelated types for a value it rejects.
                rejected.add(tag)
    return rejected


def _is_valid_uid_element(element: DataElement) -> bool:
    if element.VR != VR.UI:
        return True
    uids = element.value if element.VM > 1 else [element.value]
    try:
        for uid in uids:
            validate_value("UI", uid, pydicom.config.RAISE)
    except ValueError:
        return False
    return True


def _read_leniently(ds: pydicom.Dataset, tag: BaseTag) -> Optional[DataElement]:
    """Returns the converted element, or `None` if it cannot be converted."""
    with _unvalidated_reading():
        try:
            return ds[tag]
        except Exception:
            return None


@contextmanager
def _unvalidated_reading() -> Iterator[None]:
    settings = pydicom.config.settings
    original_mode = settings.reading_validation_mode
    settings.reading_validation_mode = pydicom.config.IGNORE
    try:
        yield
    finally:
        settings.reading_validation_mode = original_mode


def _is_large_binary(element: DataElement) -> bool:
    return (
        isinstance(element.value, bytes)
        and len(element.value) > _BASE64_INLINE_LIMIT // 4 * 3
    )


def _to_faithful_json(
    element: Optional[DataElement],
    raw: RawDataElement | DataElement,
    is_invalid: bool,
) -> Optional[dict]:
    """Returns the element's JSON, or `None` if it fails or alters a number."""
    if element is None:
        return None
    try:
        element_json = element.to_json_dict(None, _BASE64_INLINE_LIMIT)
        if is_invalid:
            json.dumps(element_json, allow_nan=False)
            if element.VR in (VR.DS, VR.IS) and not _holds_numbers(
                element_json.get("Value", []), _original_bytes(raw)
            ):
                return None
        return element_json
    except Exception:
        # The converters raise many unrelated types on a malformed value.
        return None


def _holds_numbers(values: list, original: bytes) -> bool:
    """Whether `values` are the numbers written in a DS or IS value."""
    texts = [text.strip(" \0") for text in original.decode("latin-1").split("\\")]
    if len(texts) != len(values):
        return not any(texts) and not values
    try:
        return all(
            (
                value in (None, "")
                if not text
                else math.isclose(Decimal(text), value, rel_tol=1e-15)
            )
            for text, value in zip(texts, values)
        )
    except (InvalidOperation, TypeError):
        return False


def _original_bytes(raw: RawDataElement | DataElement) -> bytes:
    if isinstance(raw, RawDataElement):
        return raw.value or b""
    # Only a UID that dcmread converted gets here, and UIDs are ASCII.
    uids = raw.value if raw.VM > 1 else [raw.value]
    return "\\".join(uids).encode("latin-1", errors="replace")


def _declared_vr(raw: RawDataElement | DataElement) -> str:
    if raw.VR is not None:
        return raw.VR
    try:
        return dictionary_VR(raw.tag)
    except KeyError:
        return VR.UN
