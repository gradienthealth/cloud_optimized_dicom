"""Converts a DICOM header to JSON and lists each value the JSON does not hold.

The README's "Header exceptions" section specifies the list.
"""

import base64
import hashlib
import json
import threading
from dataclasses import dataclass, field
from decimal import Decimal
from typing import BinaryIO, Optional

import pydicom
import pydicom.config
from pydicom.dataelem import DataElement, RawDataElement
from pydicom.hooks import raw_element_vr
from pydicom.multival import MultiValue
from pydicom.tag import BaseTag
from pydicom.valuerep import AMBIGUOUS_VR, BYTES_VR, VR, validate_value

from cloud_optimized_dicom.config import logger

PIXEL_DATA_TAGS = frozenset({0x7FE00008, 0x7FE00009, 0x7FE00010})

# pydicom applies this limit to the base64 text, so it allows 768 bytes.
_BASE64_INLINE_LIMIT = 1024
_PIXEL_DATA_HEAD_SIZE = 512
_COMPARE_CHUNK_SIZE = 2**20

_BINARY_VRS = (BYTES_VR | AMBIGUOUS_VR) - {VR.US_SS}

_NUMBER_SIZES = {
    VR.US: 2,
    VR.SS: 2,
    VR.AT: 4,
    VR.FL: 4,
    VR.SL: 4,
    VR.UL: 4,
    VR.FD: 8,
    VR.SV: 8,
    VR.UV: 8,
}

# pydicom's validation mode is process-global, so hold this to change it or to
# read elements.
validation_mode_lock = threading.Lock()


@dataclass
class HeaderJson:
    """A DICOM header as JSON, with its exceptions.

    Attributes:
        elements: DICOM JSON Model dict, keyed by tag.
        exceptions: One record per value, other than pixel data, that
            `elements` does not hold whole and valid. The data set's come
            first, in file order, then the File Meta Information's.
    """

    elements: dict = field(default_factory=dict)
    exceptions: list[dict] = field(default_factory=list)


def extract_header_json(
    ds: pydicom.FileDataset, file: BinaryIO, uri: str
) -> HeaderJson:
    """Converts `ds` and its File Meta Information to JSON.

    Hold `validation_mode_lock` during the call, and call this before anything
    reads an element of `ds`: pydicom validates a value only when it first
    converts it.

    Args:
        ds: Dataset read from `file` without deferred values.
        uri: Written into the pointers as the file's location.
    """
    writer = _HeaderWriter(file, uri)
    elements = writer.write_dataset(ds)
    elements.update(writer.write_dataset(ds.file_meta))
    return HeaderJson(elements=elements, exceptions=writer.exceptions)


class _HeaderWriter:
    def __init__(self, file: BinaryIO, uri: str):
        self._file = file
        self._uri = uri
        self.exceptions: list[dict] = []

    def write_dataset(
        self, ds: pydicom.Dataset, *, origin: int = 0, parent_path: str = ""
    ) -> dict:
        """Returns `ds` as a DICOM JSON dict, adding to `exceptions`.

        Args:
            origin: File position that the positions in `ds` count from.
            parent_path: Path of the sequence item, with a trailing slash.
        """
        raw_elements = {tag: _get_unconverted(ds, tag) for tag in ds.keys()}
        # Read all strictly before any leniently: pydicom needs a private
        # element's creator for its VR, and a creator already read leniently
        # would hide the failure.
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
        vr = _declared_vr(ds, raw, element)
        if (
            is_raw
            and raw.tag not in PIXEL_DATA_TAGS
            and len(raw.value or b"") % _NUMBER_SIZES.get(vr, 1)
        ):
            # pydicom accepts a number of the wrong length under another VR.
            is_invalid = True
            if element is not None and not _is_large_binary(element):
                element = None
        exception = {"path": path, "vr": _to_dicom_vr(vr), "reason": "invalid"}
        if is_invalid:
            # Before the elements nested in it, to keep file order.
            self._list(raw.tag, exception)

        if element is not None and isinstance(element.value, pydicom.Sequence):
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
            pointer = self._write_pointer(element, position)
            element_json = {"vr": _to_dicom_vr(element.VR), "BulkDataURI": pointer}
            if not is_invalid:
                exception["reason"] = "large"
                exception["length"] = len(element.value)
                self._list(raw.tag, exception)
        else:
            element_json = _to_faithful_json(element, raw, is_invalid)
            if element_json is None and not is_invalid:
                is_invalid = True
                self._list(raw.tag, exception)

        if is_invalid:
            original = _original_bytes(raw)
            exception["length"] = len(original)
            pointer = (element_json or {}).get("BulkDataURI", {})
            if "offset" not in pointer:
                exception["raw"] = base64.b64encode(original).decode("ascii")
        return element_json

    def _list(self, tag: BaseTag, exception: dict) -> None:
        if tag not in PIXEL_DATA_TAGS:
            self.exceptions.append(exception)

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
                logger.warning(
                    f"No file position for {element.tag} in {self._uri}: "
                    "its bytes are not stored as is"
                )
            pointer["length"] = len(value)
            pointer["sha256"] = hashlib.sha256(value).hexdigest()
        return pointer

    def _is_at(self, position: int, value: bytes) -> bool:
        self._file.seek(position)
        view = memoryview(value)
        return all(
            self._file.read(len(chunk)) == chunk
            for chunk in (
                view[start : start + _COMPARE_CHUNK_SIZE]
                for start in range(0, len(view), _COMPARE_CHUNK_SIZE)
            )
        )


def _get_unconverted(ds: pydicom.Dataset, tag: BaseTag) -> RawDataElement | DataElement:
    # Without keep_deferred, pydicom converts an empty value.
    return ds.get_item(tag, keep_deferred=True)


def _read_strictly(ds: pydicom.Dataset) -> set[BaseTag]:
    """Converts each element of `ds`, returning the tags pydicom rejects.

    An element that fails to convert stays raw in `ds`.
    """
    rejected = set()
    with pydicom.config.strict_reading():
        for tag in list(ds.keys()):
            element = _get_unconverted(ds, tag)
            if isinstance(element, DataElement):
                # dcmread converted it without validating it.
                if not _is_valid_uid_element(element):
                    rejected.add(tag)
                continue
            try:
                ds[tag]
            except Exception:
                # pydicom raises many unrelated types on a malformed value.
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
    with pydicom.config.disable_value_validation():
        try:
            return ds[tag]
        except Exception:
            return None


def _is_large_binary(element: DataElement) -> bool:
    return (
        element.VR in _BINARY_VRS
        and element.value is not None
        and len(element.value) > _BASE64_INLINE_LIMIT // 4 * 3
    )


def _to_faithful_json(
    element: Optional[DataElement],
    raw: RawDataElement | DataElement,
    is_invalid: bool,
) -> Optional[dict]:
    """Returns the element's JSON, or `None` if that would misstate the value."""
    if element is None:
        return None
    if isinstance(element.value, bytes) and element.VR not in _BINARY_VRS:
        # pydicom's JSON conversion would parse unconverted bytes as text.
        return None
    try:
        element_json = element.to_json_dict(None, _BASE64_INLINE_LIMIT)
        if element.VR in (VR.DS, VR.FD, VR.FL):
            # Raises on NaN and infinity, which JSON has no number for.
            json.dumps(element_json, allow_nan=False)
        if (
            is_invalid
            and element.VR in (VR.DS, VR.IS)
            and not _holds_numbers(
                element.VR, element_json.get("Value", []), _original_bytes(raw)
            )
        ):
            return None
    except Exception:
        # pydicom raises many unrelated types on a malformed value.
        return None
    element_json["vr"] = _to_dicom_vr(element.VR)
    return element_json


def _holds_numbers(vr: str, values: list, original: bytes) -> bool:
    """Whether `values` are the numbers written in a DS or IS value."""
    texts = [text.strip(" \0") for text in original.decode("latin-1").split("\\")]
    if len(texts) != len(values):
        return not any(texts) and not values
    parse = Decimal if vr == VR.IS else float
    return all(
        parse(text) == value if text else value in (None, "")
        for text, value in zip(texts, values)
    )


def _original_bytes(raw: RawDataElement | DataElement) -> bytes:
    if isinstance(raw, RawDataElement):
        return raw.value or b""
    # dcmread already converted this one, so text is rebuilt without its padding.
    if isinstance(raw.value, bytes):
        return raw.value
    values = raw.value if isinstance(raw.value, MultiValue) else [raw.value]
    texts = ("" if value is None else str(value) for value in values)
    return "\\".join(texts).encode("latin-1", errors="replace")


def _declared_vr(
    ds: pydicom.Dataset,
    raw: RawDataElement | DataElement,
    element: Optional[DataElement],
) -> str:
    """Returns the file's VR, or the one looked up if that is missing or `UN`."""
    # The file's VR comes first because pydicom changes the VR of a number of
    # the wrong length.
    if raw.VR not in (None, VR.UN):
        return raw.VR
    if element is not None and element.VR != VR.UN:
        return element.VR
    found = {}
    try:
        raw_element_vr(raw, found, ds=ds)
    except Exception:
        # The lookup reads the private creator, which may be malformed.
        return VR.UN
    return found["VR"]


def _to_dicom_vr(vr: str) -> str:
    """Returns `vr`, or `UN` for an undecided one, such as `US or OW`."""
    return "UN" if vr in AMBIGUOUS_VR else str(vr)
