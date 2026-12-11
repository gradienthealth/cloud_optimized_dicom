"""Offline tests for turning one decoded frame into thumbnail frames."""

import os
from types import SimpleNamespace

import numpy as np
import pydicom
import pytest
from pydicom.uid import ExplicitVRLittleEndian

from cloud_optimized_dicom.instance import Instance
from cloud_optimized_dicom.tests.conftest import synthetic_image, write_encoded_image
from cloud_optimized_dicom.thumbnail import (
    _convert_frames_to_mp4,
    _generate_thumbnail_frame_and_anchors,
    _generate_thumbnail_frames,
    _normalize_and_convert,
    _resize,
)


class TestGenerateThumbnailFrame:
    def test_full_range_frame_with_rescale_becomes_bgr_thumbnail(self):
        # The modality LUT turns a full-range 8-bit frame into float64 that
        # still spans exactly 0-255; solid halves keep both extremes through
        # the resize.
        frame = np.zeros((512, 512), dtype=np.uint8)
        frame[:, 256:] = 255
        dataset = _dataset("MONOCHROME2", RescaleSlope=1, RescaleIntercept=0)

        thumbnail, _ = _generate_thumbnail_frame_and_anchors(frame, dataset, 100)

        assert thumbnail.shape == (100, 100, 3)
        assert thumbnail.dtype == np.uint8

    def test_blank_frame_is_skipped(self):
        frame = np.full((64, 64), 700, dtype=np.uint16)

        result = _generate_thumbnail_frame_and_anchors(
            frame, _dataset("MONOCHROME2"), 100
        )

        assert result is None

    def test_solid_color_frame_is_skipped(self):
        frame = np.zeros((64, 64, 3), dtype=np.uint8)
        frame[..., 0] = 255

        result = _generate_thumbnail_frame_and_anchors(frame, _dataset("RGB"), 100)

        assert result is None

    def test_two_color_frame_is_kept(self):
        frame = np.zeros((64, 64, 3), dtype=np.uint8)
        frame[:, :32, 0] = 255
        frame[:, 32:, 2] = 255

        result = _generate_thumbnail_frame_and_anchors(frame, _dataset("RGB"), 100)

        assert result is not None


class TestGenerateThumbnailFrames:
    def test_frames_keep_their_instance_frame_index_past_a_blank_frame(self, tmp_path):
        image = synthetic_image(number_of_frames=3)
        pixels = np.frombuffer(image.PixelData, "<u2").reshape(3, 64, 64).copy()
        pixels[0] = 0
        image.PixelData = pixels.tobytes()
        path = write_encoded_image(
            tmp_path / "multiframe.dcm", ExplicitVRLittleEndian, image
        )
        cod_obj = SimpleNamespace(datastore_series_uri="gs://bucket/series")

        _, metadata = _generate_thumbnail_frames(
            cod_obj, {"uid": Instance(dicom_uri=path)}, thumbnail_size=64
        )

        frames = metadata["instances"]["uid"]["frames"]
        assert [(f["thumbnail_index"], f["frame_index"]) for f in frames] == [
            (0, 1),
            (1, 2),
        ]
        assert metadata["thumbnail_index_to_instance_frame"] == [["uid", 1], ["uid", 2]]


class TestNormalizeAndConvert:
    def test_full_range_monochrome1_frame_is_inverted(self):
        frame = _full_range_frame(4, 64)

        normalized = _normalize_and_convert(frame, _dataset("MONOCHROME1"))

        np.testing.assert_array_equal(normalized, 255 - frame)


class TestResize:
    @pytest.mark.parametrize(
        ("height", "width", "max_dim", "expected_shape"),
        [
            (109, 109, 100, (100, 100)),
            (512, 300, 100, (100, 59)),
            (300, 512, 100, (59, 100)),
            (3, 1000, 128, (1, 128)),
        ],
    )
    def test_long_side_is_exactly_max_dim(self, height, width, max_dim, expected_shape):
        frame = np.zeros((height, width), dtype=np.uint8)

        assert _resize(frame, max_dim=max_dim).shape == expected_shape


class TestConvertFramesToMp4:
    def test_writes_a_nonempty_video(self, tmp_path):
        output_path = str(tmp_path / "thumbnail.mp4")
        frames = [np.full((16, 16, 3), value, np.uint8) for value in (0, 255)]

        _convert_frames_to_mp4(frames, output_path)

        assert os.path.getsize(output_path) > 0

    def test_encoder_failure_raises(self, tmp_path):
        # libx264 cannot encode yuv420p video with odd dimensions.
        frames = [np.zeros((99, 99, 3), np.uint8) for _ in range(2)]

        with pytest.raises(RuntimeError, match="ffmpeg"):
            _convert_frames_to_mp4(frames, str(tmp_path / "thumbnail.mp4"))

    def test_encoder_failure_keeps_the_existing_video(self, tmp_path):
        output_path = tmp_path / "thumbnail.mp4"
        output_path.write_bytes(b"existing thumbnail")
        frames = [np.zeros((99, 99, 3), np.uint8) for _ in range(2)]

        with pytest.raises(RuntimeError):
            _convert_frames_to_mp4(frames, str(output_path))

        assert output_path.read_bytes() == b"existing thumbnail"
        assert os.listdir(tmp_path) == ["thumbnail.mp4"]


def _dataset(photometric_interpretation: str, **elements) -> pydicom.Dataset:
    dataset = pydicom.Dataset()
    dataset.PhotometricInterpretation = photometric_interpretation
    for keyword, value in elements.items():
        setattr(dataset, keyword, value)
    return dataset


def _full_range_frame(height: int, width: int) -> np.ndarray:
    return np.linspace(0, 255, height * width).astype(np.uint8).reshape(height, width)
