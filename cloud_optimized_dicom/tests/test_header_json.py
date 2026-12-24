"""Tests the header JSON and its exceptions on generated files, without GCS."""

import base64
import hashlib
import io
import json
import struct
import sys
import tarfile
import zlib
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path

import pydicom
import pydicom.filewriter
import pytest
from pydicom.dataset import FileMetaDataset
from pydicom.uid import (
    DeflatedExplicitVRLittleEndian,
    ExplicitVRBigEndian,
    ExplicitVRLittleEndian,
    ImplicitVRLittleEndian,
)

import cloud_optimized_dicom.instance as instance_module
from cloud_optimized_dicom import header_json
from cloud_optimized_dicom.instance import Instance
from cloud_optimized_dicom.series_metadata import SeriesMetadata

URI = "gs://bucket/series.tar://instances/1.2.3.dcm"
STUDY_UID, SERIES_UID, INSTANCE_UID = "1.2.1", "1.2.2", "1.2.3"
UNDEFINED_LENGTH = 0xFFFFFFFF
LONG_LENGTH_VRS = {"OB", "OW", "SQ", "UN", "UT"}

FAITHFUL_CASES = {
    "LO over 64 characters": ("00081030", "LO", b"x" * 66, ["x" * 66]),
    "SH over 16 characters": ("00080050", "SH", b"y" * 18, ["y" * 18]),
    "PN component over 64": ("00100010", "PN", b"n" * 80, [{"Alphabetic": "n" * 80}]),
    "UI with a leading zero": ("00080016", "UI", b"1.2.01", ["1.2.01"]),
    "DS over 16 characters": ("00181152", "DS", b"1.2345678901234567", None),
    "IS written as a decimal": ("00200013", "IS", b"2.0 ", [2]),
    "IS over 32 bits": ("00200013", "IS", b"99999999999 ", [99999999999]),
}
UNFAITHFUL_CASES = {
    "DS text": ("00180050", "DS", b"abc "),
    "DS with one text value": ("00280030", "DS", b"0.5\\abc "),
    "DS not a number": ("00180050", "DS", b"NaN "),
    "IS text": ("00200013", "IS", b"abc "),
    "IS that pydicom truncates": ("00200013", "IS", b"1.5 "),
    "FD of a wrong length": ("00189073", "FD", b"abcdef"),
    "FD of a wrong length, over 768 bytes": ("00189073", "FD", b"\1" * 1004),
    "FD of a wrong length that reads as text": ("00189073", "FD", b"1.50"),
    "FD of a wrong length, on a tag the dictionary calls US": (
        "00186024",
        "FD",
        b"12",
    ),
    "FD of a wrong length, on a tag the dictionary calls OW": (
        "00281222",
        "FD",
        b"\1" * 12,
    ),
    "FD of a wrong length, on a tag the dictionary calls SQ": (
        "00400275",
        "FD",
        b"\1\2\3\4",
    ),
    "AT of a wrong length": ("00280009", "AT", b"\1\2\3\4\5\6"),
    "AT with half a tag left over": ("00280009", "AT", b"\1\2\3\4\5\6\7\10\11\12"),
    "FD holding NaN": ("00189073", "FD", struct.pack("<2d", 1.5, float("nan"))),
    "FL holding infinity": ("00089459", "FL", struct.pack("<f", float("inf"))),
    "DS too large for a float": ("00180050", "DS", b"1e400 "),
    "IS that a float comparison would pass": (
        "00200013",
        "IS",
        b"9007199254740993.0",
    ),
}

MISSTATED_BY_2_3_1 = {
    "FD of a wrong length that reads as text",
    "FD of a wrong length, on a tag the dictionary calls US",
    "FD of a wrong length, on a tag the dictionary calls OW",
    "AT with half a tag left over",
    "FD holding NaN",
    "FL holding infinity",
    "DS too large for a float",
}


@pytest.mark.parametrize("case", FAITHFUL_CASES)
def test_invalid_value_is_kept_and_listed(tmp_path: Path, case: str):
    tag, vr, value, expected = FAITHFUL_CASES[case]
    instance = _extract(tmp_path, _element(tag, vr, value))

    assert instance.metadata[tag]["vr"] == vr
    if expected is not None:
        assert instance.metadata[tag]["Value"] == expected
    assert instance._header_exceptions == [_invalid_record(tag, vr, value)]


@pytest.mark.parametrize("case", UNFAITHFUL_CASES)
def test_unrepresentable_value_is_only_in_its_record(tmp_path: Path, case: str):
    tag, vr, value = UNFAITHFUL_CASES[case]
    instance = _extract(tmp_path, _element(tag, vr, value))

    assert tag not in instance.metadata
    assert instance._header_exceptions == [_invalid_record(tag, vr, value)]
    json.dumps(instance.metadata, allow_nan=False)


def test_valid_header_has_an_empty_list(tmp_path: Path):
    instance = _extract(tmp_path, _element("00081030", "LO", b"fine"))
    assert instance._header_exceptions == []


def test_undecodable_text_keeps_its_bytes(tmp_path: Path):
    value = b"caf\xe9 ok "
    instance = _extract(
        tmp_path,
        _element("00080005", "CS", b"ISO_IR 192") + _element("00081030", "LO", value),
    )
    assert instance._header_exceptions == [_invalid_record("00081030", "LO", value)]


def test_invalid_file_meta_value_is_listed(tmp_path: Path):
    instance = _extract(tmp_path, meta={"ImplementationVersionName": "v" * 18})
    assert instance.metadata["00020013"]["Value"] == ["v" * 18]
    assert instance._header_exceptions == [_invalid_record("00020013", "SH", b"v" * 18)]


def test_large_invalid_value_keeps_its_bytes(tmp_path: Path):
    value = b"\\".join([b"1.25"] * 400 + [b"text"])
    instance = _extract(tmp_path, _element("00280030", "DS", value))
    assert instance._header_exceptions == [_invalid_record("00280030", "DS", value)]


def test_nested_invalid_value_costs_only_itself(tmp_path: Path):
    item = _element("00400007", "LO", b"fine") + _element("00400009", "IS", b"abc ")
    instance = _extract(tmp_path, _sequence("00400275", [b"", item]))

    assert instance.metadata["00400275"]["Value"] == [
        {},
        {"00400007": {"vr": "LO", "Value": ["fine"]}},
    ]
    assert instance._header_exceptions == [
        _invalid_record("00400275/1/00400009", "IS", b"abc ")
    ]


def test_invalid_private_creator_lists_its_elements_too(tmp_path: Path):
    """pydicom needs the creator for a private element's VR."""
    instance = _extract(
        tmp_path,
        _element("00190010", "LO", b"S" * 70, implicit=True)
        + _element("0019100C", "UN", b"1000", implicit=True),
        syntax=ImplicitVRLittleEndian,
    )
    assert [r["path"] for r in instance._header_exceptions] == ["00190010", "0019100C"]
    assert {"00190010", "0019100C"} <= set(instance.metadata)


def test_invalid_sequence_is_listed_before_its_elements(tmp_path: Path):
    """The invalid creator makes the sequence invalid too."""
    nested = _element("00400009", "SH", b"q" * 18)
    instance = _extract(
        tmp_path,
        _element("00190010", "LO", b"S" * 70) + _sequence("00191010", [nested]),
    )
    assert [r["path"] for r in instance._header_exceptions] == [
        "00190010",
        "00191010",
        "00191010/0/00400009",
    ]


def test_invalid_number_of_frames_is_listed_with_pixel_data(tmp_path: Path):
    """The offset tables read NumberOfFrames too, which must not hide it."""
    instance = _extract(
        tmp_path,
        _element("00280008", "IS", b"1.0 ") + _element("7FE00010", "OW", b"ab" * 8),
    )
    assert instance._header_exceptions == [_invalid_record("00280008", "IS", b"1.0 ")]


def test_invalid_creator_of_an_empty_element_is_listed(tmp_path: Path):
    """pydicom looks the creator up even to convert an empty element."""
    instance = _extract(
        tmp_path,
        _element("00190010", "LO", b"S" * 70, implicit=True)
        + _element("0019100C", "UN", b"", implicit=True),
        syntax=ImplicitVRLittleEndian,
    )
    assert [r["path"] for r in instance._header_exceptions] == ["00190010", "0019100C"]


@pytest.mark.parametrize("is_nested", [False, True])
def test_empty_element_of_an_unknown_vr_is_listed(tmp_path: Path, is_nested: bool):
    body = _element("00091001", "XX", b"")
    path = "00091001"
    if is_nested:
        body, path = _sequence("00400275", [body]), "00400275/0/00091001"
    instance = _extract(tmp_path, body)
    assert instance._header_exceptions == [_invalid_record(path, "XX", b"")]


def test_undecided_vr_is_written_as_un(tmp_path: Path):
    """LUTData is US or OW, which only its missing descriptor could settle."""
    instance = _extract(
        tmp_path,
        _element("00283006", "OW", b"\1\2\3\4", implicit=True),
        syntax=ImplicitVRLittleEndian,
    )
    assert instance.metadata["00283006"] == {"vr": "UN", "InlineBinary": "AQIDBA=="}
    assert instance._header_exceptions == [
        _invalid_record("00283006", "UN", b"\1\2\3\4")
    ]


def test_threads_do_not_share_a_validation_mode(tmp_path: Path):
    body = b"".join(
        _element(f"0040{number:04X}", "SH", b"q" * 18) for number in range(0x9, 0x40)
    )
    path = _write_file(tmp_path, body)
    settings = pydicom.config.settings
    mode_before = settings._reading_validation_mode
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        with ThreadPoolExecutor(8) as pool:
            counts = list(pool.map(lambda _: _count_exceptions(path), range(80)))
    finally:
        sys.setswitchinterval(interval)
    assert set(counts) == {0x40 - 0x9}
    assert settings._reading_validation_mode == mode_before


@pytest.mark.parametrize("is_inner_undefined", [False, True])
@pytest.mark.parametrize("is_outer_undefined", [False, True])
@pytest.mark.parametrize(
    "syntax", [ExplicitVRLittleEndian, ImplicitVRLittleEndian, ExplicitVRBigEndian]
)
def test_pointers_find_the_value_in_the_tar(
    tmp_path: Path, syntax: str, is_outer_undefined: bool, is_inner_undefined: bool
):
    form = {
        "implicit": syntax == ImplicitVRLittleEndian,
        "order": ">" if syntax == ExplicitVRBigEndian else "<",
    }
    values = {
        "00111010": b"\1" * 2000,
        "00400275/1/00111013": b"\4" * 900,
        "00400275/1/00400008/0/00111012": b"\3" * 1500,
    }
    top, outer, inner = values.values()
    inner_item = _element("00111012", "OB", inner, **form)
    outer_item = _element("00111013", "OB", outer, **form) + _sequence(
        "00400008", [inner_item], is_undefined=is_inner_undefined, **form
    )
    body = _element("00111010", "OB", top, **form) + _sequence(
        "00400275", [b"", outer_item], is_undefined=is_outer_undefined, **form
    )
    instance = _instance(_write_file(tmp_path, body, syntax=syntax))
    padding = tmp_path / "padding"
    padding.write_bytes(b"p" * 700)
    tar_path = tmp_path / "series.tar"
    with tarfile.open(tar_path, "w") as tar:
        tar.add(padding, arcname="padding")
    with tarfile.open(tar_path, "a") as tar:
        instance.append_to_series_tar(tar)
    instance.extract_metadata(URI)

    entry = instance.to_cod_dict()
    tar_bytes = tar_path.read_bytes()
    assert {r["path"]: r["length"] for r in entry["header_exceptions"]} == {
        path: len(value) for path, value in values.items()
    }
    assert {r["reason"] for r in entry["header_exceptions"]} == {"large"}
    for path, value in values.items():
        pointer = _at_path(instance.metadata, path)["BulkDataURI"]
        start = entry["headers"]["start_byte"] + pointer["offset"]
        found = tar_bytes[start : start + pointer["length"]]
        assert found == value
        assert pointer["sha256"] == hashlib.sha256(found).hexdigest()
        assert pointer["uri"] == URI


def test_deflated_file_has_no_offset(tmp_path: Path):
    value = bytes(range(256)) * 8
    instance = _extract(
        tmp_path,
        _element("00111010", "OB", value),
        syntax=DeflatedExplicitVRLittleEndian,
    )
    assert instance.metadata["00111010"]["BulkDataURI"] == {
        "uri": URI,
        "length": len(value),
        "sha256": hashlib.sha256(value).hexdigest(),
    }


def test_binary_of_768_bytes_stays_inline(tmp_path: Path):
    instance = _extract(tmp_path, _element("00111010", "OB", b"\1" * 768))
    assert "InlineBinary" in instance.metadata["00111010"]
    assert instance._header_exceptions == []


def test_pixel_data_keeps_its_pointer_and_is_not_listed(tmp_path: Path):
    instance = _extract(tmp_path, _element("7FE00010", "OW", b"ab" * 1000))
    assert instance.metadata["7FE00010"]["BulkDataURI"] == {
        "uri": URI,
        "head": "ab" * 256,
    }
    assert instance._header_exceptions == []


def test_large_private_number_of_a_wrong_length_keeps_a_pointer(tmp_path: Path):
    value = b"\1" * 100_002
    instance = _extract(
        tmp_path,
        _element("00710010", "LO", b"AGFA-AG_HPState ")
        + _element("00711020", "UN", value),
    )
    pointer = instance.metadata["00711020"]["BulkDataURI"]
    assert pointer["sha256"] == hashlib.sha256(value).hexdigest()
    assert instance._header_exceptions == [
        {"path": "00711020", "vr": "FL", "reason": "invalid", "length": len(value)}
    ]


def test_private_number_of_a_wrong_length_is_listed(tmp_path: Path):
    value = b"\1" * 6
    instance = _extract(
        tmp_path,
        _element("00090010", "LO", b"ACME") + _element("00091001", "FL", value),
    )
    assert "00091001" not in instance.metadata
    assert instance._header_exceptions == [_invalid_record("00091001", "FL", value)]


@pytest.mark.parametrize("is_implicit", [False, True])
def test_private_number_is_listed_under_the_looked_up_vr(
    tmp_path: Path, is_implicit: bool
):
    """pydicom's private dictionary calls this creator's tag FL."""
    value = b"\1" * 6
    instance = _extract(
        tmp_path,
        _element("00710010", "LO", b"AGFA-AG_HPState ", implicit=is_implicit)
        + _element("00711020", "UN", value, implicit=is_implicit),
        syntax=ImplicitVRLittleEndian if is_implicit else ExplicitVRLittleEndian,
    )
    assert instance._header_exceptions == [_invalid_record("00711020", "FL", value)]


@pytest.mark.parametrize(
    "vr, value",
    [("UL", b"\1\2"), ("UL", b"\1\2\3\4\5\6"), ("DS", b"1e400 ")],
)
def test_malformed_file_meta_group_length_is_listed(
    tmp_path: Path, vr: str, value: bytes
):
    path = _write_file(tmp_path, b"")
    content = path.read_bytes()
    # The group length is the first element: 8 bytes of header, 4 of value.
    element = _element("00020000", vr, value)
    path.write_bytes(content[:132] + element + content[144:])
    instance = _instance(path)
    instance.extract_metadata(URI)
    assert "00020000" not in instance.metadata
    assert [record["path"] for record in instance._header_exceptions] == ["00020000"]
    assert base64.b64decode(instance._header_exceptions[0]["raw"]) == value.strip()


def test_unreadable_sequence_is_listed_under_the_dictionary_vr(tmp_path: Path):
    instance = _extract(tmp_path, _element("00400275", "UN", b"\1" * 6))
    assert instance._header_exceptions == [_invalid_record("00400275", "SQ", b"\1" * 6)]


@pytest.mark.parametrize("method", ["validate", "extract_metadata"])
def test_reading_waits_for_another_threads_validation_mode(tmp_path: Path, method: str):
    """Strict validation would reject this file's UID and character set."""
    path = _write_file(
        tmp_path, _element("00080005", "CS", b"ISO_IR 999"), study_uid="1.2.01"
    )
    instance = Instance(dicom_uri=str(path))
    with ThreadPoolExecutor(1) as pool:
        with header_json.validation_mode_lock, pydicom.config.strict_reading():
            future = pool.submit(getattr(instance, method))
            assert not wait([future], timeout=0.2).done
        future.result(timeout=10)


def test_unreadable_pixel_data_is_not_listed(tmp_path: Path):
    instance = _extract(tmp_path, _element("7FE00010", "XX", b"ab" * 1000))
    assert instance._header_exceptions == []


def test_pixel_data_under_a_number_vr_keeps_its_pointer(tmp_path: Path):
    instance = _extract(tmp_path, _element("7FE00010", "FL", b"ab" * 501))
    assert "BulkDataURI" in instance.metadata["7FE00010"]
    assert instance._header_exceptions == []


def test_list_shows_what_2_3_1_omitted(tmp_path: Path):
    """Checks the README's rule for what older releases omitted."""
    body = _element("00080005", "CS", b"ISO_IR 192")
    cases = [case[:3] for case in FAITHFUL_CASES.values()]
    cases += [
        case
        for name, case in UNFAITHFUL_CASES.items()
        if name not in MISSTATED_BY_2_3_1
    ]
    by_tag = {tag: (tag, vr, value) for tag, vr, value in cases}
    by_tag["00280008"] = ("00280008", "IS", b"1.0 ")
    by_tag["00111010"] = ("00111010", "OB", b"\1" * 2000)
    by_tag["7FE00010"] = ("7FE00010", "OW", b"ab" * 1000)
    sequence = _sequence("00400275", [_element("00400009", "SH", b"q" * 18)])
    pixel_data = by_tag.pop("7FE00010")
    body += b"".join(_element(*by_tag[tag]) for tag in sorted(by_tag))
    body += sequence + _element(*pixel_data)
    path = _write_file(
        tmp_path,
        body,
        study_uid="1.2.01",
        meta={"ImplementationVersionName": "v" * 18},
    )
    instance = _instance(path)
    instance.extract_metadata(URI)

    kept_by_2_3_1 = {"0020000D", "0020000E", "00080018", "00280008"}
    omitted = {
        record["path"].split("/")[0]
        for record in instance._header_exceptions
        if record["reason"] == "invalid"
    }
    omitted = {tag for tag in omitted if tag[:4] != "0002"} - kept_by_2_3_1

    in_file = {f"{tag:08X}" for tag in pydicom.dcmread(path).keys()}
    assert omitted == in_file - set(_write_as_2_3_1(path))
    assert {"00400275", "00180050"} <= omitted


def test_entry_keeps_its_release_through_a_load_and_save(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(instance_module, "__version__", "3.0.0")
    entry = _entry(_extract(tmp_path, _element("00180050", "DS", b"abc ")))
    assert entry["version"] == "3.0.0"

    monkeypatch.setattr(instance_module, "__version__", "3.0.1")
    old_entry = {**entry, "version": "2.0"}
    del old_entry["header_exceptions"]
    saved = _save_and_load({"new": entry, "old": old_entry})

    assert saved == {"new": entry, "old": old_entry}


@pytest.mark.parametrize("version", ["4.0.0", "2.1", "three"])
def test_unknown_version_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, version: str
):
    monkeypatch.setattr(instance_module, "__version__", "3.0.0")
    entry = {**_entry(_extract(tmp_path)), "version": version}
    with pytest.raises(ValueError, match="Unexpected COD metadata version"):
        _save_and_load({"new": entry})


def test_series_with_a_text_instance_number_still_sorts(tmp_path: Path):
    entries = {}
    for name, number in {"a": b"abc ", "b": b"2 "}.items():
        directory = tmp_path / name
        directory.mkdir()
        body = _element("00200013", "IS", number)
        entries[name] = _entry(_extract(directory, body))
    metadata = SeriesMetadata.from_dict(_series_dict(entries))
    metadata.sort_instances()
    assert list(metadata.instances) == ["a", "b"]


def _extract(tmp_path: Path, body: bytes = b"", **file_options) -> Instance:
    instance = _instance(_write_file(tmp_path, body, **file_options))
    instance.extract_metadata(URI)
    return instance


def _instance(path: Path) -> Instance:
    instance = Instance(dicom_uri=str(path))
    instance.validate()
    return instance


def _count_exceptions(path: Path) -> int:
    instance = Instance(dicom_uri=str(path))
    instance.extract_metadata(URI)
    return len(instance._header_exceptions)


def _entry(instance: Instance) -> dict:
    return json.loads(json.dumps(instance.to_cod_dict()))


def _series_dict(entries: dict[str, dict]) -> dict:
    return {
        "study_uid": STUDY_UID,
        "series_uid": SERIES_UID,
        "cod": {"instances": entries},
    }


def _save_and_load(entries: dict[str, dict]) -> dict:
    metadata = SeriesMetadata.from_dict(_series_dict(entries))
    return json.loads(metadata.to_bytes())["cod"]["instances"]


def _invalid_record(path: str, vr: str, value: bytes) -> dict:
    return {
        "path": path,
        "vr": vr,
        "reason": "invalid",
        "length": len(value),
        "raw": base64.b64encode(value).decode(),
    }


def _at_path(header: dict, path: str) -> dict:
    first, *rest = path.split("/")
    element = header[first]
    for index, tag in zip(rest[::2], rest[1::2]):
        element = element["Value"][int(index)][tag]
    return element


def _write_as_2_3_1(path: Path) -> dict:
    with pydicom.dcmread(path) as ds:
        uids = {tag: ds[tag].value for tag in ("0020000D", "0020000E", "00080018")}
    with pydicom.dcmread(path, defer_size=1024) as ds:
        # 2.3.1 read this element before converting the header.
        ds.NumberOfFrames
        header = ds.to_json_dict(
            bulk_data_element_handler=lambda element: {"uri": URI},
            suppress_invalid_tags=True,
        )
    for tag, uid in uids.items():
        header.setdefault(tag, {"vr": "UI", "Value": [uid]})
    return header


def _write_file(
    tmp_path: Path,
    body: bytes,
    *,
    syntax: str = ExplicitVRLittleEndian,
    study_uid: str = STUDY_UID,
    meta: dict | None = None,
) -> Path:
    """Writes a file whose dataset is the three UIDs followed by `body`."""
    file_meta = FileMetaDataset()
    file_meta.TransferSyntaxUID = syntax
    file_meta.MediaStorageSOPClassUID = "1.2.840.10008.5.1.4.1.1.2"
    file_meta.MediaStorageSOPInstanceUID = INSTANCE_UID
    for keyword, value in (meta or {}).items():
        with pydicom.config.disable_value_validation():
            setattr(file_meta, keyword, value)
    head = io.BytesIO()
    head.write(b"\0" * 128 + b"DICM")
    with pydicom.config.disable_value_validation():
        pydicom.filewriter.write_file_meta_info(head, file_meta)
    form = {
        "implicit": syntax == ImplicitVRLittleEndian,
        "order": ">" if syntax == ExplicitVRBigEndian else "<",
    }
    data_set = b"".join(
        _element(tag, "UI", uid.encode(), **form)
        for tag, uid in (
            ("00080018", INSTANCE_UID),
            ("0020000D", study_uid),
            ("0020000E", SERIES_UID),
        )
    )
    data_set += body
    if syntax == DeflatedExplicitVRLittleEndian:
        compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)
        data_set = compressor.compress(data_set) + compressor.flush()
    path = tmp_path / "instance.dcm"
    path.write_bytes(head.getvalue() + data_set)
    return path


def _element(
    tag: str,
    vr: str,
    value: bytes,
    *,
    implicit: bool = False,
    order: str = "<",
    length: int | None = None,
) -> bytes:
    if len(value) % 2:
        value += b"\0" if vr == "UI" else b" "
    length = len(value) if length is None else length
    head = struct.pack(f"{order}HH", int(tag[:4], 16), int(tag[4:], 16))
    if implicit:
        return head + struct.pack(f"{order}L", length) + value
    if vr in LONG_LENGTH_VRS:
        return head + vr.encode() + struct.pack(f"{order}HL", 0, length) + value
    return head + vr.encode() + struct.pack(f"{order}H", length) + value


def _sequence(
    tag: str,
    items: list[bytes],
    *,
    is_undefined: bool = False,
    order: str = "<",
    implicit: bool = False,
) -> bytes:
    def delimiter(element: int, length: int) -> bytes:
        return struct.pack(f"{order}HHL", 0xFFFE, element, length)

    if is_undefined:
        value = b"".join(
            delimiter(0xE000, UNDEFINED_LENGTH) + item + delimiter(0xE00D, 0)
            for item in items
        ) + delimiter(0xE0DD, 0)
    else:
        value = b"".join(delimiter(0xE000, len(item)) + item for item in items)
    length = UNDEFINED_LENGTH if is_undefined else None
    return _element(tag, "SQ", value, order=order, implicit=implicit, length=length)
