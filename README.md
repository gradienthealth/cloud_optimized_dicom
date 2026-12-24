# Cloud Optimized DICOM

[![PyPI version](https://img.shields.io/pypi/v/cloud-optimized-dicom)](https://pypi.org/project/cloud-optimized-dicom/)
[![Python versions](https://img.shields.io/pypi/pyversions/cloud-optimized-dicom)](https://pypi.org/project/cloud-optimized-dicom/)
[![License](https://img.shields.io/pypi/l/cloud-optimized-dicom)](https://pypi.org/project/cloud-optimized-dicom/)
[![Tests](https://github.com/gradienthealth/cloud_optimized_dicom/actions/workflows/test.yml/badge.svg)](https://github.com/gradienthealth/cloud_optimized_dicom/actions/workflows/test.yml)

A library for efficiently storing and interacting with DICOM files in the cloud.

# Development Setup

## Prerequisites

- Python 3.11 or higher (Note: Python 3.14 is not yet supported due to build system compatibility issues)
- pip

## Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd cloud_optimized_dicom
```

2. Create and activate a virtual environment:
```bash
python3.11 -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
```

3. Install the package in editable mode:
```bash
pip install -e .
```

4. To install with development dependencies (includes pre-commit and test dependencies):
```bash
pip install -e ".[dev]"
```

5. Set up pre-commit hooks (required for development):
```bash
pre-commit install
```

Alternatively, to install only test dependencies without pre-commit:
```bash
pip install -e ".[test]"
```

## Running Tests

The suite runs offline by default, against an in-memory `FakeBlobStore`:
```bash
python -m pytest -n auto cloud_optimized_dicom/tests
```

To run it against the real GCS test buckets instead (needs GCP credentials):
```bash
SISKIN_ENV_ENABLED=1 python -m pytest -n auto cloud_optimized_dicom/tests
```

### Testing code that uses COD without GCS

Anywhere COD takes a GCS `client`, it also takes a `BlobStore`. `FakeBlobStore` keeps objects in memory, so code built on COD can be tested with no network or credentials:
```python
from cloud_optimized_dicom.blob_store import FakeBlobStore

store = FakeBlobStore()
with CODObject(client=store, datastore_path="gs://any-bucket/datastore", study_uid=..., series_uid=..., mode="w") as cod:
    cod.append([Instance(dicom_uri="local/file.dcm")])
assert store.exists(cod.metadata_uri)
```
`append()` fetches `gs://` instances from that store unless they have their own store or client. To fetch one on its own, pass it the store: `Instance(dicom_uri="gs://...", blob_store=store)`.

## Project Structure

The project uses `pyproject.toml` for package configuration and dependency management. Key dependencies include:
- `pydicom`: DICOM parser/writer (upstream pydicom 3)
- `pylibjpeg-openjpeg`, `python-gdcm`: JPEG 2000 encoding and JPEG Lossless decoding for pixel data re-encoding on ingest
- `google-cloud-storage`: For cloud storage operations
- `zstandard`: For metadata compression (v2.0)
- `apache-beam[gcp]` (optional): For data processing pipelines — install with `pip install cloud-optimized-dicom[beam]`

## Contributing

PR titles must follow the format `<type>(PROC-XXXX): subject` (e.g. `feat(PROC-1502): backfill dropped UID tags`). Use `NO-ISSUE` instead of the Linear ID when no ticket exists.

Allowed types and their effect on the next release:
- `feat` → minor version bump
- `fix` → patch bump
- `feat!` (or a `BREAKING CHANGE:` footer) → major bump
- `chore`, `docs`, `refactor`, `test`, `ci`, `build`, `perf`, `revert` → no release

Releases are fully automated by [release-please](https://github.com/googleapis/release-please): merging PRs to `main` updates a "chore(main): release X.Y.Z" PR; merging that bumps the version, tags `vX.Y.Z`, and publishes to PyPI. **Do not edit the `version` field in `pyproject.toml` directly.**

# Concepts & Design Philosophy

## Hashed vs. regular study/series/instance UIDs
Depending on your use case, you may notice that instances have 2 getter methods for each UID: 
1. standard: `{study/series/instance}_uid()`
2. hashed: `hashed_{study/series/instance}_uid()`.

If your use case is purely storage related (say you're a hospital using COD to store your data), you can just use the standard getters and not worry about hashing functionality at all.

If, however, your use case is de-identification related, you will likely be interested in COD's hashing functionality (outlined below).

### `CODObject` UIDs are used directly
For simplicity, only the `Instance` class deals with hashing. 
The `CODObject` class itself has no notion of hashed versus standard UIDs. 
The study/series UIDs provided to a `CODObject` on instantiation are the ones it uses directly, no querstions asked.

So, **if CODObject study/series UIDs are supposed to be hashed or otherwise modified, it is the responsibility of the user to supply the modified UIDs on instantiation**

### `Instance.uid_hash_func`
The Instance class has an argument called `uid_hash_func: Callable[[str], str] = None`.

This is expected to be a user-provided hash function that takes a string (the raw uid) and returns a string (the hashed uid).

By default (if unspecified), this function is `None`.

The existence of `uid_hash_func` (or lack thereof) is used in various key scenarios to decide whether hashed or standard UIDs will be used, including:
- determining whether an instance "belongs" to a cod object (has same study/series UIDs)
- choosing keys for UID related data in CODObject metadata dict (`deid_study_uid` vs. `study_uid`)

As a safety feature, if `instance.hashed_{study/series/instance}_uid()` is called but `instance.uid_hash_func` was not provided, a `ValueError` is raised.

## "Locking" as a race-case solution
### Motivation
Say there are multiple processes interacting with a COD datastore simultaneously.
These could be entirely separate processes, or one job with multiple workers.

In either case, what happens if they both attempt to modify the same `CODObject` at the same time?

To avoid the "first process gets overwritten by second process" outcome, we introduce the concept of "locking".

### Terminology & Concepts
A **lock** is just a file with a specific name (`.gradient.lock`).

**Acquiring a lock** means that the `CODObject` will upload a lock blob to the datastore and store its generation number. If the lock already exists, the `CODObject` will raise a `LockAcquisitionError`.

### Access Modes
`CODObject`s take a `mode` argument that controls locking and sync behavior:

- `mode="r"` -> Read-only. No lock is acquired. Write operations will raise a `WriteOperationInReadModeError`.
- `mode="w"` -> Write (overwrite). A lock is acquired automatically. Starts fresh with empty metadata/tar locally. Overwrites remote tar/metadata on sync.
- `mode="a"` -> Append. A lock is acquired automatically. Fetches remote tar if it exists. Appends to existing tar/metadata on sync.
- `mode="e"` -> Edit. A lock is acquired automatically. Requires the series to already exist (raises `CODObjectNotFoundError` otherwise). On context enter, fetches and extracts the tar so each `instance.dicom_uri` points at a local `.dcm` the caller can rewrite in place. On context exit, validates the instance UID set is unchanged, repacks the tar, rebuilds the sqlite index + series metadata, regenerates the thumbnail if pixel data changed, and uploads. Cannot add or remove instances (use `mode="a"` or `mode="w"` for that).

Because `mode="w"`, `mode="a"`, and `mode="e"` raise an error if the lock cannot be acquired (already exists), it is guaranteed that no other writing-enabled `CODObject` will be created on the same series while one already exists, thus avoiding the race condition where two workers attempt to create CODObjects with the same study/series UIDs.

### When is a lock necessary?
When the operation you are attempting involves actually modifying the COD datastore itself (example: ingesting new files), use `mode="w"` or `mode="a"`. To modify the bytes of existing instances in place (example: applying PHI redactions), use `mode="e"`.

For read-only operations like exporting or reading data from COD, use `mode="r"` so your operation is not blocked if another process is writing to the datastore.

### Lock Release & Management
`CODObject` is designed to be used as a context manager.
When you enter a `with` statement, the lock will persist for the duration of the statement. On successful exit, changes are automatically synced and the lock is released.
```python
with CODObject(client=..., datastore_path=..., mode="w") as cod:
    cod.append(instances)
# sync() called automatically, lock released
```
If an exception occurs in user code (before sync), the lock is **released** — only local state was affected, so the remote datastore is not corrupt:
```python
with CODObject(client=..., datastore_path=..., mode="w") as cod:
    raise ValueError("test")
# lock is released; sync was skipped since no work reached the remote datastore
```

However, if the sync itself fails (meaning remote state may be partially written), the lock is deliberately left **hanging** to signal that the series may be corrupt and needs attention.

Locks are NOT automatically released when a `CODObject` goes out of scope. Always use a context manager (`with` statement) to ensure proper cleanup:
```python
# Incorrect: Lock persists indefinitely
cod = CODObject(client=..., datastore_path=..., mode="w")
del cod  # Lock still exists remotely!
```
**It is YOUR responsibility as the user of this class to make sure your locks are released.**

## Instance URI management: `dicom_uri` vs `_original_path` vs `dependencies`
Two main principles govern how the `Instance` class manages URIs:
1. It should be as simple and straightforward as possible to instantiate an `Instance`
2. There should be a single source of truth for where dicom data is actually located at all times

In keeping with these, there are three different class variables designed to manage URIs:
- `dicom_uri`: where the actual dcm data is located at any given moment. This is the only argument required to instantiate an `Instance`, 
and may change from what the user provided in order to accurately reflect the location of the dicom data (see example below)
- `_original_path`: private field automatically set to the same value as `dicom_uri` during `Instance` initialization.
- `dependencies`: (OPTIONAL) a user-defined list of URI strings that are related to this `Instance`, which theoretically could be deleted safely if the instance was synced to a COD Datastore

Because the actual location of dicom data changes throughout the ingestion process, `dicom_uri` changes to reflect this. Consider the following example:
1. User creates `instance = Instance(dicom_uri="gs://some-bucket/example.dcm")`.
At this point, `dicom_uri=_original_path="gs://some-bucket/example.dcm"`
2. User calls `instance.open()` to view the data. This causes the file to be fetched from its remote URI, and at this point `dicom_uri=path/to/a/local/temp/file/that/got/generated`. 
However, `_original_path` will never change and still points to  `gs://some-bucket/example.dcm`
3. User appends `instance` to a `CODObject`. After a successful append the instance will be located in the `CODObject`'s series-level tar on disk, so `dicom_uri=local/path/to/cod/series.tar://instances/{instance_uid}.dcm`.
4. User `sync`s the `CODObject` to the datastore. Because the instance still exists on disk in the local series tar, `instance.dicom_uri` does not change. However, in the remote COD datastore, the instance is recorded as having `dicom_uri="gs://cod/datastore/series.tar://instances/{instance_uid}.dcm"`

## `Hints`
Metadata about the DICOM file that can be used to validate the file.

Say for example you have run some sort of inventory report on a set of DICOM files, and you now know their `instance_uid` and `crc32c` hash.

When ingesting these files using COD, you can provide this information via the `Hints` argument.

COD can then use the `instance_uid` and hash to determine whether this new instance is a duplicate without ever having to actually fetch the file, 
thus avoiding unncessary costs associated with "no-op" ingestions (if ingestion job were to be mistakenly run twice, for example).

To avoid corrupting the COD datastore in the case of incorrect `Hint` values, 
information provided in `Hints` is validated when the instance is fetched (i.e. during ingestion if the instance is NOT a duplicate), 
so that if user-provided hints are incorrect the COD datastore is not corupted.

## The need for `Instance.dependencies`
In most cases, `dicom_uri` will be the only dependency - the DICOM file is self-contained.

However, there are more complex cases to consider. Intelerad data, for example, may have `.dcm` and `.j2c` files that needed to be combined in order to create the true dicom P10 file.
In this case, `dicom_uri` is not meaningful in the context of deletion (it's likely a temp path on disk), and `dependencies` would be the `.dcm` and `.j2c` files.

After ingestion, one can conveniently delete these files by calling `Instance.delete_dependencies()`.

## Pixel data on ingest

`CODObject.append` re-encodes pixel data as JPEG 2000 Lossless through `Instance.compress`. JPEG 2000 Lossless stores the same pixels in fewer bytes than the encodings most hospitals send, as measured in the [PROC-2531](https://linear.app/gradienthealth/issue/PROC-2531) compression study:

- JPEG Lossless (`1.2.840.10008.1.2.4.57`, `.4.70`), RLE Lossless and uncompressed pixel data are re-encoded frame by frame. The result is kept only when it comes out smaller and passes the verification below; otherwise the instance keeps its original bytes. Incompressible data, and 1-bit or 32-bit pixels the codec cannot encode, keep their original bytes.
- Lossy encodings (JPEG Baseline and Extended, lossy JPEG 2000, JPEG-LS near-lossless) are never re-encoded. JPEG 2000 (`.4.90`, `.4.91`) and JPEG-LS Lossless pass through because re-encoding them does not shrink them.

The colour rules keep the decoded samples exact. `YBR_FULL` sources are decoded raw, without pydicom's YBR to RGB conversion, and stored as `YBR_FULL`. RGB sources are stored as `YBR_RCT`, the one interpretation the codec applies its reversible colour transform to. `YBR_FULL_422` cannot be reproduced exactly, so it passes through. Multi-sample output is always colour-by-pixel (`PlanarConfiguration` 0). The SOP Instance UID and the `LossyImageCompression` tags are never changed.

`append(..., verification=...)` sets how much of the re-encode is decoded back and compared with the decoded source frames:

- `"per-series"` (default) checks every frame of the first instance in each append whose re-encode completes, separately for each combination of transfer syntax, photometric interpretation, samples per pixel, planar configuration, bits allocated, bits stored and pixel representation. If it does not round-trip, the later instances with those parameters keep their original bytes; once it passes, they are encoded without the check.
- `"full"` checks every frame of every instance, at the cost of one extra JPEG 2000 decode per frame.
- `"off"` checks nothing.

The check compares against the decoded source, so it cannot detect a decoder misreading the source.

Decoding discards the bits above `BitsStored`, which some older images use for overlays, and no decode-back check can see that loss. At every verification level, an uncompressed or RLE instance that sets any of those bits keeps its original bytes (`transcode_passthrough_high_bits`). Signed samples whose high bits only extend the sign are re-encoded as usual. JPEG Lossless decodes with those bits already masked, so the check reads the sample precision each frame is coded with instead: a JPEG Lossless instance with any frame coded with more precision than `BitsStored`, or whose precision cannot be read, keeps its original bytes unchecked (`transcode_passthrough_high_bits_unchecked`).

Ingest works on one instance at a time. The re-encode holds the instance's pixel data plus its compressed frames, so peak memory follows `max_instance_size`.

JPEG Lossless is decoded with GDCM rather than pylibjpeg, whose libjpeg clamps out-of-range predictor reconstructions instead of wrapping them, saturating ultrasound from some vendors ([pylibjpeg-libjpeg#90](https://github.com/pydicom/pylibjpeg-libjpeg/issues/90)).

A codec failure in the re-encode never drops an instance: the original bytes are appended and the outcome is counted under the `cloud_optimized_dicom:append` metrics namespace (`transcode_recompressed`, `transcode_passthrough_*`, `transcode_bytes_saved`). `append(..., compress=False)` keeps every source encoding.

# Metadata format

Each instance entry has a `version`. From release 3.0.0 on, it is the COD release that extracted the instance's header, such as `"3.0.0"`. Entries written before that carry the format number `"2.0"` or `"1.0"`, or no version at all, which reads as `"1.0"`.

An entry keeps its version until its header is extracted again, so a series can hold entries from several releases. A release loads entries up to its own major version and refuses a newer one, so any change that an older release would misread or drop needs a major version bump. Compare versions by number, not as text or by equality: every patch release writes a new one.

## Metadata from release 3.0.0 (Current)

An entry accounts for every header element. It has the v2.0 fields below, plus `header_exceptions`:
```json
{
  /* all v2.0 fields */
  "version": "3.0.0",
  "header_exceptions": [
    {"path": "00180050", "vr": "DS", "reason": "invalid", "length": 4, "raw": "YWJjIA=="},
    {"path": "00400275/0/00111012", "vr": "OB", "reason": "large", "length": 1500}
  ]
}
```

### Header exceptions

`header_exceptions` lists each value that `metadata` does not hold as a whole, valid value. It is empty when there are none.

- `path`: the element's tag. Inside a sequence, the path alternates tags and item positions, counted from 0.
- `vr`: the VR the file gives, or the one looked up for the tag if the file gives none or `UN`.
- `length`: the value's length in bytes.
- `reason`:
  - `invalid`: pydicom's strict reading rejects the value, or accepts it but would write it wrongly, such as a number of the wrong length. `raw` holds its original bytes, base64-encoded, unless `metadata` has a pointer with an `offset` for it. A File Meta value can lack its padding byte in `raw` and `length`. `metadata` also holds the value if it can be written as its VR without changing a number. Text in a `DS` or `IS`, for example, is only in `raw`, and so is an `FD` or `FL` holding NaN or infinity, which JSON cannot express.
  - `large`: a binary value over 768 bytes. `metadata` holds a pointer to it.

`PixelData`, `FloatPixelData` and `DoubleFloatPixelData` are never listed.

Releases before 3.0.0 omitted the top-level element of every `invalid` path, except in group `0002`, the study, series and SOP instance UIDs, and `NumberOfFrames` on an instance with pixel data. In rare cases they wrote a wrong value instead of omitting it: an `AT` or binary number of the wrong length, a `DS` too large for a float, or an `FD` or `FL` holding NaN or infinity, which made the entry's JSON invalid. For a binary number of the wrong length on a private tag, or on one whose dictionary VR is binary, the bytes they wrote are right and only the VR is lost.

Bytes that pydicom's parser skips are not accounted for in any release: all but the last copy of a repeated tag, whatever follows a misplaced delimiter, and fewer than 8 stray bytes at the end of an item or of the file.

### Pointers to large values

```json
"00111012": {"vr": "OB", "BulkDataURI": {"uri": "gs://.../series.tar://instances/{instance_uid}.dcm", "offset": 5120, "length": 1500, "sha256": "<hex digest>"}}
```

`offset` counts from the instance's first byte. To fetch the value from the tar, read `length` bytes from `headers.start_byte + offset` and check them against `sha256`. A file in the deflated transfer syntax has no `offset`, because the value's bytes are compressed in the tar.

The three pixel data elements have `uri` and `head` instead, where `head` is the first 512 bytes decoded as UTF-8.

## Metadata v2.0 (Legacy)

Version 2.0 introduced several optimizations:
- **Compressed metadata**: DICOM metadata is zstandard-compressed and base64-encoded to reduce storage size (typically achieves 5-10x compression on JSON)
- **Explicit UID indexing**: Study, Series, and Instance UIDs are stored as top-level fields for faster querying without decompression
- **Explicit pixeldata flag**: `has_pixeldata` boolean stored at top level
- **Lazy decompression**: Metadata is only decompressed when accessed via `instance.metadata`
- **Smart caching**: Small metadata (compressed size < 1KB) is cached after first decompression

Instance metadata structure (within `cod.instances`):
```json
{
  "instance_uid": "1.2.3.4.5",
  "series_uid": "1.2.3.4",
  "study_uid": "1.2.3",
  "has_pixeldata": true,
  "metadata": "<base64-encoded zstandard-compressed DICOM JSON dict>",
  "uri": "gs://.../series.tar://instances/{instance_uid}.dcm",
  "headers": {"start_byte": 123, "end_byte": 456},
  "offset_tables": {"CustomOffsetTable": [...], "CustomOffsetTableLengths": [...]},
  "crc32c": "the_blob_hash",
  "size": 123,
  "original_path": "path/where/this/file/was/originally/located",
  "dependencies": ["path/to/a/dependency", ...],
  "diff_hash_dupe_paths": ["path/to/a/duplicate", ...],
  "version": "2.0",
  "modified_datetime": "2024-01-01T00:00:00"
}
```

## Metadata v1.0 (Legacy)

Version 1.0 stores metadata uncompressed:
- **Uncompressed metadata**: Full DICOM JSON dict stored inline
- **UIDs parsed from metadata**: UIDs must be extracted from the metadata dict when needed
- **Pixeldata detection**: Presence of tag `7FE00010` in metadata indicates pixeldata

Instance metadata structure (within `cod.instances`):
```json
{
  "metadata": {
    "00080018": {"vr": "UI", "Value": ["1.2.3.4.5"]},
    "0020000D": {"vr": "UI", "Value": ["1.2.3"]},
    "0020000E": {"vr": "UI", "Value": ["1.2.3.4"]},
    ...
  },
  "uri": "gs://.../series.tar://instances/{instance_uid}.dcm",
  "headers": {"start_byte": 123, "end_byte": 456},
  "offset_tables": {"CustomOffsetTable": [...], "CustomOffsetTableLengths": [...]},
  "crc32c": "the_blob_hash",
  "size": 123,
  "original_path": "path/where/this/file/was/originally/located",
  "dependencies": ["path/to/a/dependency", ...],
  "diff_hash_dupe_paths": ["path/to/a/duplicate", ...],
  "version": "1.0",
  "modified_datetime": "2024-01-01T00:00:00"
}
```

## Complete COD Object Structure

All versions use the same overall structure:
```json
{
  "deid_study_uid": "deid(StudyInstanceUID)",
  "deid_series_uid": "deid(SeriesInstanceUID)",
  "cod": {
    "instances": {
      "deid(SOPInstanceUID)": { /* instance metadata */ }
    }
  },
  "thumbnail": {
    "version": "1.0",
    "uri": "studies/{deid(StudyInstanceUID)}/series/{deid(SeriesInstanceUID)}.(mp4|jpg)",
    "thumbnail_index_to_instance_frame": [["deid(SOPInstanceUID)", frame_index], ...],
    "instances": {
      "deid(SOPInstanceUID)": {
        "frames": [
          {
            "thumbnail_index": 0,
            "frame_index": 0,
            "anchors": {
              "original_size": {"width": 100, "height": 200},
              "thumbnail_upper_left": {"row": 0, "col": 10},
              "thumbnail_bottom_right": {"row": 127, "col": 117}
            }
          }
        ]
      }
    }
  },
  "other": {}
}
```

### Thumbnail frames

A blank frame, one whose pixels all share a value or a colour, is left out of the thumbnail. An instance's `frames` list can therefore hold fewer entries than the instance has frames, and an instance whose frames were all blank keeps an empty list. Each entry's `frame_index` is the frame's position within its instance and `thumbnail_index` its position in the thumbnail, so find a frame's entry by matching one of them rather than by its position in the list. `thumbnail_index_to_instance_frame` maps each thumbnail frame to its instance and `frame_index`.

Thumbnails from before version 2.3.0 never left frames out, so in those an entry's position in `frames` is its frame index. Version 2.3.0 leaves blank frames out without recording `frame_index`; in its thumbnails, an entry's frame index is the second value of the `thumbnail_index_to_instance_frame` pair at the entry's `thumbnail_index`.
