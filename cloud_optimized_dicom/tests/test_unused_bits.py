"""Offline tests for clearing pixel data bits above `BitsStored`."""

import numpy as np
import pydicom
import pytest
from pydicom.pixels import pixel_array
from pydicom.uid import (
    ExplicitVRBigEndian,
    ExplicitVRLittleEndian,
    JPEG2000Lossless,
    JPEGLosslessSV1,
    RLELossless,
)

from cloud_optimized_dicom.instance import Instance
from cloud_optimized_dicom.tests.conftest import synthetic_image, write_encoded_image
from cloud_optimized_dicom.unused_bits import clear_unused_bits

# 12 bits stored in 16 allocated; bit 15 is where an overlay would sit.
_MONO16 = {"photometric": "MONOCHROME2", "bits_allocated": 16, "bits_stored": 12}
_OVERLAY_BIT = 0x8000


class TestClearUnusedBits:
    @pytest.mark.parametrize(
        "syntax", [ExplicitVRLittleEndian, ExplicitVRBigEndian], ids=["le", "be"]
    )
    def test_uncompressed_overlay_bits_are_zeroed_in_place(self, tmp_path, syntax):
        ds = _mono16(tmp_path, syntax, overlay=True)
        expected = pixel_array(ds)

        changed = clear_unused_bits(ds)

        assert changed
        assert ds.file_meta.TransferSyntaxUID == syntax
        assert not (_stored_words(ds) >> 12).any()
        np.testing.assert_array_equal(pixel_array(ds), expected)

    def test_uncompressed_data_without_overlay_bits_is_unchanged(self, tmp_path):
        ds = _mono16(tmp_path, ExplicitVRLittleEndian, overlay=False)
        before = bytes(ds.PixelData)

        changed = clear_unused_bits(ds)

        assert not changed
        assert bytes(ds.PixelData) == before

    def test_signed_samples_keep_their_sign_extension(self, tmp_path):
        ds = _mono16(tmp_path, ExplicitVRLittleEndian, overlay=False, is_signed=True)
        before = bytes(ds.PixelData)

        changed = clear_unused_bits(ds)

        assert not changed
        assert bytes(ds.PixelData) == before

    def test_signed_overlay_bits_become_the_sign_extension(self, tmp_path):
        ds = _mono16(tmp_path, ExplicitVRLittleEndian, overlay=False, is_signed=True)
        words = np.frombuffer(ds.PixelData, "<u2") & 0x0FFF
        words[::5] |= 0x4000
        ds.PixelData = words.tobytes()
        expected = pixel_array(ds)

        changed = clear_unused_bits(ds)

        assert changed
        np.testing.assert_array_equal(
            np.frombuffer(ds.PixelData, "<i2").reshape(expected.shape), expected
        )

    def test_rle_overlay_bits_are_cleared_and_stored_uncompressed(self, tmp_path):
        ds = _mono16(tmp_path, RLELossless, overlay=True)
        sop_instance_uid = ds.SOPInstanceUID
        expected = pixel_array(ds)

        changed = clear_unused_bits(ds)

        assert changed
        assert ds.file_meta.TransferSyntaxUID == ExplicitVRLittleEndian
        assert ds.SOPInstanceUID == sop_instance_uid
        assert not (_stored_words(ds) >> 12).any()
        np.testing.assert_array_equal(pixel_array(ds), expected)

    def test_jpeg_lossless_coded_beyond_bits_stored_is_rewritten(self, tmp_path):
        """GDCM codes 16 bits of precision for these 12-bit samples."""
        ds = _mono16(tmp_path, JPEGLosslessSV1, overlay=False, number_of_frames=2)

        changed = clear_unused_bits(ds)

        assert changed
        assert ds.file_meta.TransferSyntaxUID == ExplicitVRLittleEndian
        assert int(ds.NumberOfFrames) == 2
        assert not (_stored_words(ds) >> 12).any()

    def test_compressed_data_without_overlay_bits_is_unchanged(self, tmp_path):
        ds = _mono16(tmp_path, JPEG2000Lossless, overlay=False)
        before = bytes(ds.PixelData)

        changed = clear_unused_bits(ds)

        assert not changed
        assert ds.file_meta.TransferSyntaxUID == JPEG2000Lossless
        assert bytes(ds.PixelData) == before

    def test_fully_stored_samples_are_unchanged(self, tmp_path):
        image = synthetic_image(**{**_MONO16, "bits_stored": 16})
        ds = pydicom.dcmread(
            write_encoded_image(tmp_path / "full.dcm", ExplicitVRLittleEndian, image)
        )

        assert not clear_unused_bits(ds)

    def test_compressed_multi_sample_overlay_bits_are_refused(self, tmp_path):
        image = synthetic_image(photometric="RGB", bits_allocated=16, bits_stored=12)
        words = np.frombuffer(image.PixelData, "<u2").copy()
        words[::7] |= _OVERLAY_BIT
        image.PixelData = words.tobytes()
        ds = pydicom.dcmread(
            write_encoded_image(tmp_path / "rgb.dcm", RLELossless, image)
        )

        with pytest.raises(ValueError, match="multi-sample"):
            clear_unused_bits(ds)

    def test_compressed_8_bit_data_with_unused_bits_is_refused(self, tmp_path):
        image = synthetic_image(
            photometric="MONOCHROME2", bits_allocated=8, bits_stored=7
        )
        ds = pydicom.dcmread(
            write_encoded_image(tmp_path / "mono8.dcm", RLELossless, image)
        )

        with pytest.raises(ValueError, match="8-bit"):
            clear_unused_bits(ds)


class TestInstanceClearUnusedBits:
    def test_cleared_instance_moves_to_a_new_file(self, tmp_path):
        path = write_encoded_image(
            tmp_path / "source.dcm",
            ExplicitVRLittleEndian,
            _overlay_image(),
        )
        instance = Instance(dicom_uri=path)

        changed = instance.clear_unused_bits()

        assert changed
        assert instance.dicom_uri != path
        with instance.open() as f:
            assert not (_stored_words(pydicom.dcmread(f)) >> 12).any()

    def test_unchanged_instance_keeps_its_file(self, tmp_path):
        path = write_encoded_image(
            tmp_path / "source.dcm", ExplicitVRLittleEndian, synthetic_image(**_MONO16)
        )
        instance = Instance(dicom_uri=path)

        assert not instance.clear_unused_bits()
        assert instance.dicom_uri == path


def _mono16(
    tmp_path,
    syntax,
    *,
    overlay: bool,
    is_signed: bool = False,
    number_of_frames: int = 1,
) -> pydicom.Dataset:
    image = (
        _overlay_image(number_of_frames=number_of_frames)
        if overlay
        else synthetic_image(
            **_MONO16, is_signed=is_signed, number_of_frames=number_of_frames
        )
    )
    if syntax == ExplicitVRBigEndian:
        return _as_big_endian(image)
    return pydicom.dcmread(write_encoded_image(tmp_path / "source.dcm", syntax, image))


def _as_big_endian(image: pydicom.Dataset) -> pydicom.Dataset:
    """Re-labels `image` as big endian in memory, since pydicom will not save
    a little-endian dataset as big endian."""
    words = np.frombuffer(image.PixelData, "<u2")
    image.PixelData = words.astype(">u2").tobytes()
    image.file_meta.TransferSyntaxUID = ExplicitVRBigEndian
    return image


def _overlay_image(number_of_frames: int = 1) -> pydicom.Dataset:
    image = synthetic_image(**_MONO16, number_of_frames=number_of_frames)
    words = np.frombuffer(image.PixelData, "<u2").copy()
    words[::7] |= _OVERLAY_BIT
    image.PixelData = words.tobytes()
    return image


def _stored_words(ds: pydicom.Dataset) -> np.ndarray:
    """Returns the uncompressed pixel data as stored, unused bits included."""
    byte_order = "<" if ds.file_meta.TransferSyntaxUID.is_little_endian else ">"
    return np.frombuffer(ds.PixelData, f"{byte_order}u2")
