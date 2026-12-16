import io

import pytest
from conftest import AT, FakeStorageClient, make_jpeg
from google.api_core.exceptions import NotFound
from PIL import Image

from errors import StorageError
from evidence import GcsEvidence, safe_name, safe_prefix
from photos import DEFAULT_MAX_BYTES, PhotoError, inspect_photo, thumbnail


def test_jpeg_with_exif_gps_and_time():
    info = inspect_photo(make_jpeg(gps=(-6.2, 106.816666), taken="2026:12:16 10:15:00"))
    assert info.content_type == "image/jpeg" and info.extension == ".jpg"
    assert (info.width, info.height) == (320, 200)
    assert info.taken_at == "2026-12-16 10:15:00" and info.gps == "-6.200000, 106.816666"


def test_jpeg_without_exif():
    info = inspect_photo(make_jpeg())
    assert info.taken_at == "" and info.gps == ""


def test_png_accepted():
    info = inspect_photo(make_jpeg(fmt="PNG"))
    assert info.content_type == "image/png" and info.extension == ".png"


def test_gif_rejected():
    buf = io.BytesIO()
    Image.new("RGB", (10, 10)).save(buf, format="GIF")
    with pytest.raises(PhotoError, match="GIF"):
        inspect_photo(buf.getvalue())


@pytest.mark.parametrize("data,message", [(b"", "kosong"), (b"bukan gambar", "bukan foto")])
def test_invalid_bytes(data, message):
    with pytest.raises(PhotoError, match=message):
        inspect_photo(data)


def test_truncated_jpeg_rejected():
    data = make_jpeg(size=(800, 600))
    with pytest.raises(PhotoError):
        inspect_photo(data[: len(data) // 2])


def test_size_limit_is_configurable():
    with pytest.raises(PhotoError, match="maksimal 10 MB"):
        inspect_photo(b"\xff" * (DEFAULT_MAX_BYTES + 1))
    with pytest.raises(PhotoError, match="maksimal 1 MB"):
        inspect_photo(b"\xff" * (1024 * 1024 + 1), 1024 * 1024)


def test_thumbnail_is_small_jpeg():
    out = thumbnail(make_jpeg(size=(3000, 2000)), max_side=900)
    with Image.open(io.BytesIO(out)) as img:
        assert img.format == "JPEG" and max(img.size) == 900


def test_names_cannot_escape_the_prefix():
    assert safe_name("../../etc") == ".._.._etc" and safe_name("..") == "_" and safe_name("a#b?c[1]*") == "a_b_c_1__"
    assert safe_prefix("/a/../b//c/") == "a/b/c" and safe_prefix("") == ""


def upload(evidence, **kw):
    args = {
        "content_type": "image/jpeg",
        "extension": ".jpg",
        "folder": "Asep/..",
        "stem": "ST001 - Toko",
        "metadata": {"asm": "Asep"},
        "submitted_at": AT,
        "submission_id": "abcdef123456",
    }
    args.update(kw)
    return evidence.upload(b"data", **args)


def test_upload_never_overwrites():
    client = FakeStorageClient()
    evidence = GcsEvidence(client, "bkt", "uploads")
    stored = upload(evidence)
    assert stored.object_name == "uploads/Asep_../ST001 - Toko - 20261216_100509_abcdef12.jpg"
    assert stored.gs_uri == f"gs://bkt/{stored.object_name}" and "%20" in stored.url
    with pytest.raises(StorageError, match="bentrok"):
        upload(evidence)
    assert len(client.bucket("bkt").objects) == 1


@pytest.mark.parametrize("error,message", [(NotFound("x"), "tidak ditemukan"), (OSError("x"), "Upload foto gagal")])
def test_storage_errors(error, message):
    client = FakeStorageClient()
    client.bucket("bkt").fail = error
    with pytest.raises(StorageError, match=message):
        upload(GcsEvidence(client, "bkt", "uploads"))
