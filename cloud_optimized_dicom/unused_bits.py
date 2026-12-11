"""Clears pixel data bits above `BitsStored`.

Those bits fall outside every pixel value, so decoders and viewers ignore
them, but older images use them to carry overlays, which can hold burned-in
text.
"""

import enum
from itertools import islice

import numpy as np
import pydicom
from pydicom.pixels import iter_pixels

from cloud_optimized_dicom.transcode import (
    _GDCM_DECODED_SYNTAXES,
    _may_hide_high_bits,
    _without_unused_bits,
)

_SUPPORTED_BITS_ALLOCATED = frozenset({8, 16, 32, 64})


class UnusedBits(enum.StrEnum):
    """What `append` does with pixel data bits above `BitsStored`."""

    # Stored as received.
    KEEP = "keep"
    # Cleared before the instance joins the tar; see `clear_unused_bits`.
    CLEAR = "clear"


def clear_unused_bits(ds: pydicom.Dataset) -> bool:
    """Clears the bits above `BitsStored` in `ds`'s pixel data, in place.

    Unsigned samples get those bits zeroed and signed samples get them
    sign-extended from `BitsStored`, the values pydicom reads either way.
    Uncompressed pixel data keeps its layout and transfer syntax. Compressed
    pixel data that sets those bits, or JPEG Lossless coded with more precision
    than `BitsStored`, whose decoder masks them unseen, is decoded and
    rewritten uncompressed as Explicit VR Little Endian. The SOP Instance UID
    never changes.

    Returns:
        Whether `ds` changed.

    Raises:
        ValueError: If compressed multi-sample pixel data needs rewriting,
            which would change its colour encoding, or `BitsAllocated` is not
            a whole number of bytes.
    """
    bits_allocated = int(ds.BitsAllocated)
    bits_stored = int(ds.BitsStored)
    if bits_stored >= bits_allocated:
        return False
    if bits_allocated not in _SUPPORTED_BITS_ALLOCATED:
        raise ValueError(
            f"Cannot clear unused bits with BitsAllocated {bits_allocated}"
        )
    is_signed = int(ds.get("PixelRepresentation", 0)) == 1
    if ds.file_meta.TransferSyntaxUID.is_compressed:
        return _clear_encapsulated(ds, bits_stored, is_signed)
    return _clear_native(ds, bits_allocated, bits_stored, is_signed)


def _clear_encapsulated(ds: pydicom.Dataset, bits_stored: int, is_signed: bool) -> bool:
    """Rewrites compressed pixel data uncompressed when it holds unused bits."""
    if not _may_hide_high_bits(ds) and not any(
        _without_unused_bits(frame, bits_stored, is_signed) is None
        for frame in _stored_frames(ds)
    ):
        return False
    if int(ds.get("SamplesPerPixel", 1)) > 1:
        raise ValueError(
            "Cannot clear unused bits in compressed multi-sample pixel data"
        )
    frames = [_cleared(frame, bits_stored) for frame in _stored_frames(ds)]
    pixels = np.stack(frames) if "NumberOfFrames" in ds else frames[0]
    for keyword in ("ExtendedOffsetTable", "ExtendedOffsetTableLengths"):
        if keyword in ds:
            del ds[keyword]
    ds.set_pixel_data(
        pixels, ds.PhotometricInterpretation, bits_stored, generate_instance_uid=False
    )
    return True


def _clear_native(
    ds: pydicom.Dataset, bits_allocated: int, bits_stored: int, is_signed: bool
) -> bool:
    """Clears unused bits sample by sample, keeping the uncompressed layout."""
    byte_order = "<" if ds.file_meta.TransferSyntaxUID.is_little_endian else ">"
    kind = "i" if is_signed else "u"
    stored_dtype = np.dtype(f"{byte_order}{kind}{bits_allocated // 8}")
    samples = np.frombuffer(ds.PixelData, dtype=stored_dtype)
    cleared = _cleared(samples, bits_stored)
    if np.array_equal(cleared, samples):
        return False
    ds.PixelData = cleared.astype(stored_dtype).tobytes()
    return True


def _cleared(samples: np.ndarray, bits_stored: int) -> np.ndarray:
    """Returns `samples` with the bits above `bits_stored` cleared.

    The shifts zero those bits in an unsigned type and copy the sign bit into
    them in a signed one.
    """
    native = samples.astype(samples.dtype.newbyteorder("="), copy=False)
    unused = native.dtype.itemsize * 8 - bits_stored
    return (native << unused) >> unused


def _stored_frames(ds: pydicom.Dataset):
    """Yields each frame as stored, unused bits included."""
    decoding_plugin = (
        "gdcm" if ds.file_meta.TransferSyntaxUID in _GDCM_DECODED_SYNTAXES else ""
    )
    frames = iter_pixels(
        ds, raw=True, decoding_plugin=decoding_plugin, correct_unused_bits=False
    )
    return islice(frames, int(ds.get("NumberOfFrames", 1) or 1))
