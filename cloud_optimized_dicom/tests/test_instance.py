import functools
import gzip
import http.server
import os
import shutil
import tarfile
import tempfile
import threading
from typing import Iterator

import numpy as np
import pydicom
import pytest
from google.api_core.exceptions import NotFound, PreconditionFailed
from pydicom.pixels import pixel_array

import cloud_optimized_dicom.instance
from cloud_optimized_dicom.append import _compress_instances, append
from cloud_optimized_dicom.blob_store import BlobStore
from cloud_optimized_dicom.instance import Instance
from cloud_optimized_dicom.tests.conftest import synthetic_image, write_encoded_image
from cloud_optimized_dicom.transcode import (
    CodecParameters,
    TranscodeOutcome,
    Verification,
    VerificationDecision,
    VerificationTracker,
)
from cloud_optimized_dicom.utils import is_remote

REMOTE_DICOM_URI = "https://code.oak-tree.tech/oak-tree/medical-imaging/dcmjs/-/raw/master/test/sample-dicom.dcm?ref_type=heads&inline=false"


def test_remote_detection(local_instance_path: str):
    assert is_remote("s3://bucket/path/to/file.dcm")
    assert is_remote("gs://bucket/path/to/file.dcm")
    assert is_remote(REMOTE_DICOM_URI)
    assert not is_remote(local_instance_path)


def test_local_open(local_instance_path: str, test_instance_uid: str):
    instance = Instance(local_instance_path)
    with instance.open() as f:
        ds = pydicom.dcmread(f)
        assert ds.SOPInstanceUID == test_instance_uid


def test_remote_open(test_instance_uid: str):
    instance = Instance(REMOTE_DICOM_URI)
    with instance.open() as f:
        ds = pydicom.dcmread(f)
        assert ds.SOPInstanceUID == test_instance_uid


def test_remote_tar_open_raises_error():
    instance = Instance(dicom_uri="gs://some_series.tar://instances/some_instance.dcm")
    with pytest.raises(ValueError):
        instance.open()


def test_validate(local_instance_path: str, test_instance_uid: str):
    instance = Instance(local_instance_path)
    assert instance._instance_uid is None
    assert instance._series_uid is None
    assert instance._study_uid is None
    instance.validate()
    # after validation, the internal fields should be populated
    assert instance._instance_uid == test_instance_uid
    assert instance._series_uid == "1.2.276.0.50.192168001092.11156604.14547392.303"
    assert instance._study_uid == "1.2.276.0.50.192168001092.11156604.14547392.4"
    # getter methods should return the same values
    assert instance.instance_uid() == instance._instance_uid
    assert instance.series_uid() == instance._series_uid
    assert instance.study_uid() == instance._study_uid


def test_append_to_series_tar(local_instance_path: str, test_instance_uid: str):
    instance = Instance(local_instance_path)
    with tempfile.TemporaryDirectory() as temp_dir:
        tar_file = os.path.join(temp_dir, "series.tar")
        with tarfile.open(tar_file, "w") as tar:
            pass
        with tarfile.open(tar_file, "a") as tar:
            instance.append_to_series_tar(tar)
        with tarfile.open(tar_file) as tar:
            assert len(tar.getnames()) == 1
            assert tar.getnames()[0] == f"instances/{test_instance_uid}.dcm"
            assert (
                tar.getmember(f"instances/{test_instance_uid}.dcm").size
                == instance.size()
            )


def test_extract_metadata(local_instance_path: str, test_instance_uid: str):
    instance = Instance(local_instance_path)
    assert instance._dicom_metadata is None
    assert instance._custom_offset_tables is None
    instance.extract_metadata(
        output_uri="gs://some_series.tar://instances/some_instance.dcm"
    )
    assert instance.metadata["00080018"]["Value"][0] == test_instance_uid
    assert instance._custom_offset_tables == {}


def test_extract_metadata_backfills_invalid_uid(local_instance_path: str):
    """Non-conformant UIDs (e.g. leading-zero components, >64 chars) are
    dropped by pydicom when `to_json_dict(suppress_invalid_tags=True)`
    serializes under strict_reading. _backfill_missing_uids must reinsert
    them from the cached Instance fields populated by validate()."""
    bad_study_uid = "1.2.840.01.2.3"  # leading zero component
    bad_series_uid = "1.2.840.10008.5.1.4.1.2.A"  # non-digit component
    bad_sop_uid = "1." + "2" * 70  # >64 chars

    with tempfile.NamedTemporaryFile(suffix=".dcm") as tmp:
        ds = pydicom.dcmread(local_instance_path)
        ds.StudyInstanceUID = bad_study_uid
        ds.SeriesInstanceUID = bad_series_uid
        ds.SOPInstanceUID = bad_sop_uid
        ds.file_meta.MediaStorageSOPInstanceUID = bad_sop_uid
        ds.save_as(tmp.name, write_like_original=False)

        instance = Instance(tmp.name)
        instance.validate()
        assert instance._study_uid == bad_study_uid
        assert instance._series_uid == bad_series_uid
        assert instance._instance_uid == bad_sop_uid

        instance.extract_metadata(
            output_uri="gs://some_series.tar://instances/some_instance.dcm"
        )

        # Without the backfill, these tags would be missing from the JSON
        # dict because to_json_dict(suppress_invalid_tags=True) drops them.
        assert instance.metadata["0020000D"]["Value"][0] == bad_study_uid
        assert instance.metadata["0020000E"]["Value"][0] == bad_series_uid
        assert instance.metadata["00080018"]["Value"][0] == bad_sop_uid


def test_delete_local_dependencies(local_instance_path: str):
    temp_file = tempfile.NamedTemporaryFile(delete=False)
    assert os.path.exists(temp_file.name)
    instance = Instance(dicom_uri=local_instance_path, dependencies=[temp_file.name])
    instance.delete_dependencies()
    assert not os.path.exists(temp_file.name)


def test_open_invalid_file():
    """Test that we raise an error if the file is not a dicom file"""
    instance = Instance(dicom_uri=f"{os.path.dirname(__file__)}/test_appender.py")
    with pytest.raises(AssertionError):
        instance.open()


def test_has_pixeldata_property(local_instance_path: str):
    """Test that we can determine if a local dicom file has pixel data"""
    instance = Instance(dicom_uri=local_instance_path)
    assert instance._has_pixeldata is None  # Verify it's None before fetch
    assert instance.has_pixeldata


def test_compress(local_instance_path: str):
    """Test that we can compress an instance to the given syntax"""
    instance = Instance(dicom_uri=local_instance_path)
    with instance.open() as f:
        ds = pydicom.dcmread(f)
        assert ds.file_meta.TransferSyntaxUID == pydicom.uid.ImplicitVRLittleEndian
    uncompressed_size = instance.size()
    instance.compress()
    assert instance.size() < uncompressed_size
    with instance.open() as f:
        ds = pydicom.dcmread(f)
        assert ds.file_meta.TransferSyntaxUID == pydicom.uid.JPEG2000Lossless
    # Should be pointing to the new temp file
    assert instance._temp_file_path == instance.dicom_uri
    assert instance.dicom_uri != local_instance_path


def test_temp_file_cleanup(test_data_dir: str, test_instance_uid: str):
    """Test that the temp file is cleaned up when the instance is deleted"""
    # make a temp file with valid dicom data
    temp_file = tempfile.NamedTemporaryFile(suffix="_TEST.dcm", delete=False)
    with open(temp_file.name, "wb") as out:
        with open(os.path.join(test_data_dir, "monochrome2.dcm"), "rb") as in_file:
            out.write(in_file.read())
    # make an instance with the temp file
    instance = Instance(dicom_uri=temp_file.name, _temp_file_path=temp_file.name)
    assert instance._temp_file_path is not None
    # make sure we can read the instance
    with instance.open() as f:
        ds = pydicom.dcmread(f)
        assert ds.SOPInstanceUID == test_instance_uid
    # delete the instance - this should clean up the temp file
    del instance
    assert not os.path.exists(temp_file.name)


def test_compress_recompresses_jpeg_lossless(jpeg_lossless_path: str):
    instance = Instance(dicom_uri=jpeg_lossless_path)
    source_size = instance.size()
    source_uid = instance.instance_uid()

    instance.compress()

    assert instance.size() < source_size
    assert instance.instance_uid() == source_uid
    with instance.open() as f:
        ds = pydicom.dcmread(f)
        assert ds.file_meta.TransferSyntaxUID == pydicom.uid.JPEG2000Lossless
    assert instance._temp_file_path == instance.dicom_uri
    assert instance.dicom_uri != jpeg_lossless_path


def test_compress_keeps_lossy_source(ybr_full_422_path: str):
    instance = Instance(dicom_uri=ybr_full_422_path)
    source_size = instance.size()

    instance.compress()

    assert instance.dicom_uri == ybr_full_422_path
    assert instance._temp_file_path is None
    assert instance.size() == source_size
    with instance.open() as f:
        ds = pydicom.dcmread(f)
        assert ds.file_meta.TransferSyntaxUID == pydicom.uid.JPEGBaseline8Bit


@pytest.mark.parametrize(
    ("planar_configuration", "number_of_frames"),
    [(0, 1), (1, 3)],
    ids=["planar0", "planar1_multiframe"],
)
def test_compress_stores_uncompressed_rgb_as_ybr_rct(
    tmp_path, planar_configuration, number_of_frames
):
    source = _rgb_image(planar_configuration, number_of_frames)
    source_pixels = pixel_array(source, raw=True)
    path = str(tmp_path / "rgb.dcm")
    source.save_as(path, enforce_file_format=True)
    instance = Instance(dicom_uri=path)

    instance.compress()

    with instance.open() as f:
        ds = pydicom.dcmread(f)
    assert ds.file_meta.TransferSyntaxUID == pydicom.uid.JPEG2000Lossless
    assert ds.PhotometricInterpretation == "YBR_RCT"
    assert ds.PlanarConfiguration == 0
    assert (pixel_array(ds) == source_pixels).all()
    assert ds.SOPInstanceUID == source.SOPInstanceUID
    assert int(ds.get("NumberOfFrames", 1)) == number_of_frames


def test_compress_applies_the_colour_transform_to_uncompressed_rgb(tmp_path):
    """Guards the byte win: an RGB-declared encode leaves the transform off."""
    path = str(tmp_path / "rgb.dcm")
    _rgb_image(planar_configuration=0, number_of_frames=1).save_as(
        path, enforce_file_format=True
    )
    rgb_declared = pydicom.dcmread(path)
    rgb_declared.compress(pydicom.uid.JPEG2000Lossless, generate_instance_uid=False)
    instance = Instance(dicom_uri=path)

    instance.compress()

    with instance.open() as f:
        ds = pydicom.dcmread(f)
    assert len(ds.PixelData) < len(rgb_declared.PixelData)


@pytest.mark.parametrize(
    "image",
    [
        {"photometric": "MONOCHROME2", "bits_allocated": 16, "bits_stored": 12},
        {"photometric": "MONOCHROME2", "bits_allocated": 16, "bits_stored": 16},
        {
            "photometric": "MONOCHROME2",
            "bits_allocated": 16,
            "bits_stored": 12,
            "is_signed": True,
        },
        {
            "photometric": "MONOCHROME2",
            "bits_allocated": 16,
            "bits_stored": 16,
            "is_signed": True,
        },
        {"photometric": "MONOCHROME1", "bits_allocated": 8, "bits_stored": 8},
        {
            "photometric": "MONOCHROME2",
            "bits_allocated": 8,
            "bits_stored": 8,
            "rows": 63,
            "columns": 61,
            "number_of_frames": 3,
        },
        {"photometric": "MONOCHROME2", "number_of_frames": 5},
        {"photometric": "PALETTE COLOR", "bits_allocated": 8, "bits_stored": 8},
        {"photometric": "PALETTE COLOR", "bits_allocated": 16, "bits_stored": 12},
        {"photometric": "YBR_FULL", "bits_allocated": 8, "bits_stored": 8},
        {
            "photometric": "YBR_FULL",
            "bits_allocated": 8,
            "bits_stored": 8,
            "planar_configuration": 1,
            "number_of_frames": 2,
        },
    ],
    ids=[
        "mono2_16_12",
        "mono2_16_16",
        "mono2_signed_12",
        "mono2_signed_16",
        "mono1_8",
        "mono2_8_odd_multiframe",
        "mono2_multiframe",
        "palette_8",
        "palette_16",
        "ybr_full",
        "ybr_full_planar1_multiframe",
    ],
)
def test_compress_keeps_other_uncompressed_photometric_interpretations(tmp_path, image):
    source = synthetic_image(**image)
    source_pixels = pixel_array(source, raw=True)
    path = str(tmp_path / "source.dcm")
    source.save_as(path, enforce_file_format=True)
    instance = Instance(dicom_uri=path)

    instance.compress()

    with instance.open() as f:
        ds = pydicom.dcmread(f)
    assert ds.file_meta.TransferSyntaxUID == pydicom.uid.JPEG2000Lossless
    assert ds.PhotometricInterpretation == image["photometric"]
    assert ds.get("PlanarConfiguration", 0) == 0
    assert int(ds.NumberOfFrames) == image.get("number_of_frames", 1)
    assert (pixel_array(ds, raw=True) == source_pixels).all()
    assert ds.SOPInstanceUID == source.SOPInstanceUID


def test_compress_keeps_uncompressed_pixels_the_re_encode_cannot_shrink(tmp_path):
    source = synthetic_image(bits_allocated=8, bits_stored=8, rows=128, columns=128)
    noise = np.random.default_rng(seed=7).integers(0, 256, 128 * 128, dtype=np.uint8)
    source.PixelData = noise.tobytes()
    path = str(tmp_path / "noise.dcm")
    source.save_as(path, enforce_file_format=True)
    instance = Instance(dicom_uri=path)

    instance.compress()

    assert instance.dicom_uri == path


def test_compress_keeps_uncompressed_ybr_full_422(tmp_path):
    source = synthetic_image(photometric="YBR_FULL", bits_allocated=8, bits_stored=8)
    source.PhotometricInterpretation = "YBR_FULL_422"
    source.PixelData = source.PixelData[: 64 * 64 * 2]
    path = str(tmp_path / "ybr_full_422.dcm")
    source.save_as(path, enforce_file_format=True)
    instance = Instance(dicom_uri=path)

    instance.compress()

    assert instance.dicom_uri == path


def test_compress_recompresses_deflated_pixels_bit_exact(tmp_path):
    source = synthetic_image(number_of_frames=3)
    source_pixels = pixel_array(source, raw=True)
    path = write_encoded_image(
        tmp_path / "deflated.dcm", pydicom.uid.DeflatedExplicitVRLittleEndian, source
    )
    instance = Instance(dicom_uri=path)

    instance.compress()

    with instance.open() as f:
        ds = pydicom.dcmread(f)
    assert ds.file_meta.TransferSyntaxUID == pydicom.uid.JPEG2000Lossless
    assert (pixel_array(ds, raw=True) == source_pixels).all()


def test_compress_keeps_uncompressed_pixels_the_encoder_rejects(tmp_path):
    """JPEG 2000 cannot encode 1-bit pixels; the instance keeps its bytes."""
    source = synthetic_image(bits_allocated=8, bits_stored=8)
    source.BitsAllocated = source.BitsStored = 1
    source.HighBit = 0
    bits = np.random.default_rng(seed=7).integers(0, 2, 64 * 64, dtype=np.uint8)
    source.PixelData = np.packbits(bits, bitorder="little").tobytes()
    path = str(tmp_path / "one_bit.dcm")
    source.save_as(path, enforce_file_format=True)
    instance = Instance(dicom_uri=path)

    instance.compress()

    assert instance.dicom_uri == path


def test_compress_keeps_raw_rgb_when_the_re_encode_passes_through(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "rgb.dcm")
    _rgb_image(planar_configuration=0, number_of_frames=1).save_as(
        path, enforce_file_format=True
    )
    monkeypatch.setattr(
        cloud_optimized_dicom.instance,
        "recompress_to_jpeg2000_lossless",
        lambda ds, should_verify=True: TranscodeOutcome.PASSTHROUGH_FAILED,
    )
    instance = Instance(dicom_uri=path)

    instance.compress()

    assert instance.dicom_uri == path
    assert instance._temp_file_path is None
    with instance.open() as f:
        ds = pydicom.dcmread(f)
    assert ds.file_meta.TransferSyntaxUID == pydicom.uid.ExplicitVRLittleEndian


def _rgb_image(planar_configuration: int, number_of_frames: int) -> pydicom.Dataset:
    """Builds an uncompressed 8-bit RGB image the colour transform can shrink.

    The reversible colour transform stores two channels as differences from the
    third, so the noise shared by all three channels here drops out of those
    planes. The independent per-channel noise `synthetic_image` adds does not.
    """
    rows = columns = 256
    ds = synthetic_image(
        photometric="RGB",
        bits_allocated=8,
        bits_stored=8,
        planar_configuration=planar_configuration,
        number_of_frames=number_of_frames,
        rows=rows,
        columns=columns,
    )
    red = np.linspace(0, 255, rows)[:, None]
    green = np.linspace(0, 255, columns)[None, :]
    frame = np.stack(np.broadcast_arrays(red, green, (red + green) / 2), axis=-1)
    pixels = np.broadcast_to(frame, (number_of_frames, rows, columns, 3)).copy()
    rng = np.random.default_rng(seed=7)
    pixels += rng.integers(0, 4, size=(number_of_frames, rows, columns, 1))
    pixels = np.clip(pixels, 0, 255).astype(np.uint8)
    patch = rows // 4
    for index, colour in enumerate(
        [(255, 0, 0), (0, 255, 0), (0, 0, 255), (255, 255, 0)]
    ):
        span = slice(index * patch, (index + 1) * patch)
        pixels[:, span, span] = colour
    if planar_configuration == 1:
        pixels = np.ascontiguousarray(np.moveaxis(pixels, -1, 1))
    ds.PixelData = pixels.tobytes()
    return ds


def test_fetch_copies_the_remote_file_byte_for_byte(
    local_instance_path: str, tmp_path, tmp_path_url: str
):
    shutil.copy(local_instance_path, tmp_path / "remote.dcm")
    instance = Instance(dicom_uri=f"{tmp_path_url}/remote.dcm")

    instance.fetch()

    assert not is_remote(instance.dicom_uri)
    with (
        open(instance.dicom_uri, "rb") as fetched,
        open(local_instance_path, "rb") as original,
    ):
        assert fetched.read() == original.read()


def test_extract_from_local_tar_copies_the_instance_byte_for_byte(
    local_instance_path: str, tmp_path
):
    instance = _tar_nested_instance(local_instance_path, tmp_path)

    instance._extract_from_local_tar()

    with (
        open(instance.dicom_uri, "rb") as extracted,
        open(local_instance_path, "rb") as original,
    ):
        assert extracted.read() == original.read()


@pytest.fixture
def tmp_path_url(tmp_path) -> Iterator[str]:
    """Serves `tmp_path` over HTTP on localhost and yields its base URL."""
    handler = functools.partial(
        http.server.SimpleHTTPRequestHandler, directory=str(tmp_path)
    )
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    host, port = server.server_address[:2]
    yield f"http://{host}:{port}"
    server.shutdown()
    server.server_close()


def test_compress_keeps_overlay_bits_above_bits_stored_byte_identical(tmp_path):
    source = synthetic_image(bits_allocated=16, bits_stored=12)
    words = np.frombuffer(source.PixelData, dtype="<u2").copy()
    words[::7] |= 0x8000
    source.PixelData = words.tobytes()
    path = str(tmp_path / "overlay.dcm")
    source.save_as(path, enforce_file_format=True)
    with open(path, "rb") as f:
        original = f.read()
    instance = Instance(dicom_uri=path)

    outcome = instance.compress(
        verification_tracker=VerificationTracker(Verification.OFF)
    )

    assert outcome is TranscodeOutcome.PASSTHROUGH_HIGH_BITS
    assert instance.dicom_uri == path
    with open(instance.dicom_uri, "rb") as f:
        assert f.read() == original


def test_compress_keeps_bytes_when_its_parameters_failed_verification(tmp_path):
    path = write_encoded_image(
        tmp_path / "source.dcm", pydicom.uid.ExplicitVRLittleEndian, synthetic_image()
    )
    verification_tracker = VerificationTracker(Verification.PER_SERIES)
    verification_tracker.record(
        CodecParameters.from_dataset(pydicom.dcmread(path)),
        TranscodeOutcome.PASSTHROUGH_VERIFY_MISMATCH,
    )
    instance = Instance(dicom_uri=path)

    outcome = instance.compress(verification_tracker=verification_tracker)

    assert outcome is TranscodeOutcome.PASSTHROUGH_SERIES_VERIFY_MISMATCH
    assert instance.dicom_uri == path


def test_compress_tells_the_tracker_its_parameters_were_verified(tmp_path):
    path = write_encoded_image(
        tmp_path / "source.dcm", pydicom.uid.ExplicitVRLittleEndian, synthetic_image()
    )
    parameters = CodecParameters.from_dataset(pydicom.dcmread(path))
    verification_tracker = VerificationTracker(Verification.PER_SERIES)

    outcome = Instance(dicom_uri=path).compress(
        verification_tracker=verification_tracker
    )

    assert outcome is TranscodeOutcome.RECOMPRESSED
    assert verification_tracker.decide(parameters) is VerificationDecision.TRUST


def test_compress_instances_appends_an_instance_without_pixel_data(tmp_path):
    """An SR-like file without a transfer syntax is still kept."""
    path = str(tmp_path / "report.dcm")
    _report_without_transfer_syntax().save_as(
        path, implicit_vr=False, little_endian=True
    )
    instance = Instance(dicom_uri=path)

    compressed, errors = _compress_instances([instance], Verification.PER_SERIES)

    assert errors == []
    assert compressed == [instance]


def test_append_rejects_an_unknown_verification_level():
    with pytest.raises(ValueError):
        append(cod_object=None, instances=[], verification="sometimes")


def _report_without_transfer_syntax() -> pydicom.Dataset:
    file_meta = pydicom.dataset.FileMetaDataset()
    file_meta.MediaStorageSOPClassUID = pydicom.uid.BasicTextSRStorage
    file_meta.MediaStorageSOPInstanceUID = pydicom.uid.generate_uid()
    ds = pydicom.dataset.FileDataset(
        None, {}, file_meta=file_meta, preamble=b"\0" * 128
    )
    ds.SOPClassUID = file_meta.MediaStorageSOPClassUID
    ds.SOPInstanceUID = file_meta.MediaStorageSOPInstanceUID
    ds.StudyInstanceUID = pydicom.uid.generate_uid()
    ds.SeriesInstanceUID = pydicom.uid.generate_uid()
    ds.Modality = "SR"
    return ds


def _tar_nested_instance(path: str, tmp_path) -> Instance:
    tar_path = tmp_path / "series.tar"
    with tarfile.open(tar_path, "w") as tar:
        tar.add(path, arcname="instances/nested.dcm")
    return Instance(dicom_uri=f"{tmp_path / 'series'}.tar://instances/nested.dcm")


def test_delete_dependencies_keeps_a_dependency_whose_crc32c_differs(
    blob_store: BlobStore, datastore_path: str, local_instance_path: str
):
    """A lone dependency is taken to be the instance's own P10 file, so one whose
    bytes no longer match the instance is left in place."""
    dependency_uri = f"{datastore_path}/source/changed.dcm"
    blob_store.upload_bytes(dependency_uri, b"not the instance's bytes")
    instance = Instance(
        dicom_uri=local_instance_path,
        dependencies=[dependency_uri],
        blob_store=blob_store,
    )

    instance.delete_dependencies(validate_blob_hash=True)

    assert blob_store.exists(dependency_uri)


def test_delete_dependencies_deletes_a_dependency_whose_crc32c_matches(
    blob_store: BlobStore, datastore_path: str, local_instance_path: str
):
    dependency_uri = f"{datastore_path}/source/original.dcm"
    blob_store.upload_file(dependency_uri, local_instance_path)
    instance = Instance(
        dicom_uri=local_instance_path,
        dependencies=[dependency_uri],
        blob_store=blob_store,
    )

    instance.delete_dependencies(validate_blob_hash=True)

    assert not blob_store.exists(dependency_uri)


def test_delete_dependencies_keeps_a_file_replaced_after_its_hash_was_checked(
    blob_store: BlobStore,
    datastore_path: str,
    local_instance_path: str,
    monkeypatch: pytest.MonkeyPatch,
):
    dependency_uri = f"{datastore_path}/source/replaced.dcm"
    blob_store.upload_file(dependency_uri, local_instance_path)
    instance = Instance(
        dicom_uri=local_instance_path,
        dependencies=[dependency_uri],
        blob_store=blob_store,
    )
    stat = blob_store.stat

    def stat_then_replace(uri):
        checked = stat(uri)
        blob_store.upload_bytes(uri, b"new file")
        return checked

    monkeypatch.setattr(blob_store, "stat", stat_then_replace)

    with pytest.raises(PreconditionFailed):
        instance.delete_dependencies(validate_blob_hash=True)

    assert blob_store.read_bytes(dependency_uri) == b"new file"


def test_fetch_through_a_store_decompresses_by_extension(
    blob_store: BlobStore, datastore_path: str, local_instance_path: str
):
    uri = f"{datastore_path}/source/compressed.dcm.gz"
    with open(local_instance_path, "rb") as original:
        data = original.read()
    blob_store.upload_bytes(uri, gzip.compress(data))
    instance = Instance(dicom_uri=uri, blob_store=blob_store)

    instance.fetch()

    with open(instance.dicom_uri, "rb") as fetched:
        assert fetched.read() == data


@pytest.mark.parametrize("name", ["missing.dcm", "missing.dcm.gz"])
def test_fetch_through_a_store_raises_not_found(
    blob_store: BlobStore, datastore_path: str, name: str
):
    instance = Instance(
        dicom_uri=f"{datastore_path}/source/{name}",
        blob_store=blob_store,
    )
    with pytest.raises(NotFound):
        instance.fetch()
