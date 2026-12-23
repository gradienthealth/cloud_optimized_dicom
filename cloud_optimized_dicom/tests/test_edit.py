"""Integration tests for CODObject mode='e'.

Each test seeds a fresh series via mode='w', reopens in mode='e' to edit,
then reopens in mode='r' to verify the edits round-tripped correctly.
"""

import os
from pathlib import Path

import pydicom
import pytest
from google.cloud import storage

from cloud_optimized_dicom import __version__
from cloud_optimized_dicom.errors import (
    CODObjectNotFoundError,
    EditSetChangedError,
    LockAcquisitionError,
)
from cloud_optimized_dicom.instance import Instance
from cloud_optimized_dicom.tests.conftest import SeriesHandle


def test_edit_mode_happy_path(seeded_series: SeriesHandle):
    """Modify a tag in one instance; verify it persists and the other is untouched."""
    new_patient_name = "REDACTED^EDIT^TEST"

    with seeded_series.open(mode="e") as cod:
        instances = list(cod._get_instances(strict_sorting=False).values())
        assert len(instances) == 2
        target = instances[0]
        target_uid_before = target.instance_uid()
        target_crc_before = target.crc32c()
        ds = pydicom.dcmread(target.dicom_uri)
        ds.PatientName = new_patient_name
        ds.save_as(target.dicom_uri)

    with seeded_series.open(mode="r") as cod:
        cod.extract_locally()
        after = cod._get_instances(strict_sorting=False)
        assert len(after) == 2
        assert target_uid_before in after
        # crc32c of the edited instance differs from before
        assert after[target_uid_before].crc32c() != target_crc_before
        edited_ds = pydicom.dcmread(after[target_uid_before].dicom_uri)
        assert str(edited_ds.PatientName) == new_patient_name


def test_edit_mode_missing_series_raises(fresh_series: SeriesHandle):
    """Opening mode='e' against a never-written series raises CODObjectNotFoundError at init."""
    with pytest.raises(CODObjectNotFoundError):
        fresh_series.open(mode="e")


def test_edit_mode_append_rejected(seeded_series: SeriesHandle, series_dir: str):
    """append() is blocked inside a mode='e' context."""
    with seeded_series.open(mode="e") as cod:
        new_instance = Instance(
            dicom_uri=os.path.join(
                series_dir,
                "1.2.826.0.1.3680043.8.498.33347096455284694650050230139909637623.dcm",
            )
        )
        with pytest.raises(ValueError):
            cod.append([new_instance])


def test_edit_mode_deleted_file_raises(seeded_series: SeriesHandle):
    """Deleting a local instance file mid-edit raises EditSetChangedError on exit."""
    with pytest.raises(EditSetChangedError):
        with seeded_series.open(mode="e") as cod:
            first = next(iter(cod._get_instances(strict_sorting=False).values()))
            os.remove(first.dicom_uri)


def test_edit_mode_corrupted_uid_raises(seeded_series: SeriesHandle):
    """Mutating an instance's SOPInstanceUID raises EditSetChangedError on exit."""
    with pytest.raises(EditSetChangedError):
        with seeded_series.open(mode="e") as cod:
            first = next(iter(cod._get_instances(strict_sorting=False).values()))
            ds = pydicom.dcmread(first.dicom_uri)
            ds.SOPInstanceUID = "1.2.3.4.5.6.7.8.9.1234567890"
            ds.save_as(first.dicom_uri)


def test_edit_mode_concurrent_lock(seeded_series: SeriesHandle):
    """Opening mode='e' twice concurrently: the second call raises LockAcquisitionError."""
    with seeded_series.open(mode="e"):
        with pytest.raises(LockAcquisitionError):
            seeded_series.open(mode="e")


def _generate_thumbnail(handle: SeriesHandle) -> tuple[str, int]:
    """Generate a thumbnail and return (uri, blob generation) for change detection."""
    with handle.open(mode="a") as cod:
        cod.get_thumbnail(generate_if_missing=True)
        thumb_uri = cod._get_metadata_field("thumbnail")["uri"]
    thumb_blob = storage.Blob.from_string(thumb_uri, client=handle.client)
    thumb_blob.reload()
    return thumb_uri, thumb_blob.generation


def test_edit_mode_thumbnail_regen_on_pd_change(seeded_series: SeriesHandle):
    """Editing an instance with pixeldata regenerates the thumbnail.

    Detection is via file-level crc32c on instances with has_pixeldata=True, so any
    edit (even a tag-only edit) to such an instance triggers regen.
    """
    thumb_uri, thumb_gen_before = _generate_thumbnail(seeded_series)

    with seeded_series.open(mode="e") as cod:
        target = next(iter(cod._get_instances(strict_sorting=False).values()))
        ds = pydicom.dcmread(target.dicom_uri)
        ds.PatientName = "REDACTED^REGEN^TEST"
        ds.save_as(target.dicom_uri)

    thumb_blob = storage.Blob.from_string(thumb_uri, client=seeded_series.client)
    thumb_blob.reload()
    assert (
        thumb_blob.generation != thumb_gen_before
    ), "thumbnail blob should have been rewritten (new GCS generation)"

    with seeded_series.open(mode="r") as cod:
        assert cod._get_metadata_field("thumbnail") is not None


def test_header_exceptions_follow_an_append_and_an_edit(
    fresh_series: SeriesHandle, series_files: list[str], tmp_path: Path
):
    """An append keeps an existing entry's list, and an edit rewrites it."""
    invalid_path = tmp_path / "invalid.dcm"
    with pydicom.config.disable_value_validation():
        ds = pydicom.dcmread(series_files[0])
        ds.StudyDescription = "x" * 66
        ds.save_as(invalid_path)
    uid = ds.SOPInstanceUID

    with fresh_series.open(mode="w") as cod:
        cod.append([Instance(dicom_uri=str(invalid_path))])
    with fresh_series.open(mode="a") as cod:
        cod.append([Instance(dicom_uri=series_files[1])])
    entries = fresh_series.open(mode="r").get_metadata().to_dict()["cod"]["instances"]
    assert len(entries) == 2
    assert {entry["version"] for entry in entries.values()} == {__version__}
    assert [r["path"] for r in entries[uid]["header_exceptions"]] == ["00081030"]

    with fresh_series.open(mode="e") as cod:
        path = cod.get_instance(uid).dicom_uri
        ds = pydicom.dcmread(path)
        ds.StudyDescription = "short"
        ds.save_as(path)
    edited = fresh_series.open(mode="r").get_instance(uid)
    assert edited.to_cod_dict()["header_exceptions"] == []
