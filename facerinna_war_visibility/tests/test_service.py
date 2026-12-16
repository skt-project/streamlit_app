import re

import pytest
import requests
from conftest import AT, FakeSpreadsheet, FakeWorksheet, make_jpeg, make_secrets, make_world
from google.api_core.exceptions import Forbidden

import fields
from errors import ConfigError, StoreNotAllowed, SubmitFailed, SubmitRejected
from service import content_digest

TAB = "INPUT_LOG"
HEADERS = ["Timestamp", "Nama ASM", "KODE ST TOKO", "NAMA TOKO", "NAMA SPV", "GCS Path"]
T = 19  # indeks kolom T


def submit(world, **kw):
    args = {"asm": "Asep Contoh", "store_code": "ST001", "inputs": {"spv": "  Sari   Spv "}, "photo": make_jpeg()}
    args.update(kw)
    return world.backends.submitter.submit(**args)


def rows(world):
    ws = world.out.sheets.get(TAB)
    if ws is None or not ws.values:
        return []
    return [dict(zip(ws.values[0], values, strict=False)) for values in ws.values[1:]]


def master_row(world, code):
    return next(r for r in world.master_ws.values if len(r) > T and str(r[2]).upper() == code)


def nothing_written(world):
    return world.out.sheets == {} and world.bucket.objects == {}


def test_output_has_exactly_the_six_columns_in_order(world):
    result = submit(world)
    ws = world.out.sheets[TAB]
    assert ws.values[0] == HEADERS and len(ws.values) == 2
    (row,) = rows(world)
    ((name, _),) = world.bucket.objects.items()
    assert [row[h] for h in HEADERS[:5]] == ["2026-12-16 10:05:09", "Asep Contoh", "ST001", "Toko Satu", "Sari Spv"]
    assert row["GCS Path"].startswith('=HYPERLINK("https://storage.cloud.google.com/bkt/')
    assert row["GCS Path"].endswith(f',"gs://bkt/{name}")')  # menunjuk objek yang benar-benar diunggah
    assert result.file_name == name.rsplit("/", 1)[-1] and not result.already_recorded


def test_uploaded_photo(world):
    photo = make_jpeg(gps=(-6.2, 106.8), taken="2026:12:16 09:59:00")
    submit(world, photo=photo)
    ((name, obj),) = world.bucket.objects.items()
    assert name.startswith("uploads/Asep Contoh/ST001 - Toko Satu - 20261216_100509_") and name.endswith(".jpg")
    assert obj["data"] == photo and obj["content_type"] == "image/jpeg" and obj["if_generation_match"] == 0
    assert obj["metadata"]["store_code"] == "ST001" and obj["metadata"]["input_spv"] == "Sari Spv"


def test_every_submit_adds_a_row_and_a_new_object(world):
    photo = make_jpeg()
    first = submit(world, photo=photo)
    before = list(world.out.sheets[TAB].values[1])
    second = submit(world, photo=photo)
    assert re.fullmatch(r"[0-9a-f]{32}", first.submission_id) and first.submission_id != second.submission_id
    assert len(rows(world)) == 2 and len(world.bucket.objects) == 2
    assert world.out.sheets[TAB].values[1] == before  # baris lama tidak diubah


# ---------- kelayakan toko (kolom T) ----------


@pytest.mark.parametrize("code", ["ST001", "ST002", "ST003"])  # 0, 0.0, "0"
def test_zero_in_column_t_is_accepted(world, code):
    submit(world, store_code=code, inputs={"spv": "A"})
    assert rows(world)[0]["KODE ST TOKO"] == code


@pytest.mark.parametrize("code", ["ST007", "ST008", "ST009", "ST010", "ST011"])  # 5000, kosong, "-", FALSE, 0.4
def test_non_zero_column_t_is_rejected_on_submit(world, code):
    with pytest.raises(StoreNotAllowed, match="tidak memenuhi syarat"):
        submit(world, store_code=code)
    assert nothing_written(world)


def test_eligibility_is_rechecked_against_the_current_sheet(world):
    """Kolom T berubah sesudah daftar toko tampil di layar."""
    screen = world.backends.load_master()
    assert screen.get("ST001").eligible
    master_row(world, "ST001")[T] = 250
    with pytest.raises(StoreNotAllowed, match="Sisa Target Dec = 0"):
        submit(world)
    assert nothing_written(world)


@pytest.mark.parametrize("problem", ["column", "tab", "network"])
def test_master_unreadable_at_submit_stops_everything(world, problem):
    if problem == "column":
        world.master_ws.values = [r[:T] for r in world.master_ws.values]
    elif problem == "tab":
        world.master_ws.id = 1
    else:
        world.master_ws.fail_read = requests.ConnectionError("down")
    with pytest.raises(SubmitFailed, match="Data belum dikirim"):
        submit(world)
    assert nothing_written(world)


# ---------- validasi ----------


@pytest.mark.parametrize(
    "kw,message",
    [
        ({"asm": ""}, "Pilih nama ASM"),
        ({"store_code": "  "}, "Pilih toko"),
        ({"store_code": "NOPE"}, "tidak ada di data master"),
        ({"store_code": "ST004"}, "bukan toko ASM"),
        ({"asm": "Budi Contoh", "store_code": "ST006"}, "Nama Toko kosong"),
        ({"inputs": {}}, "Nama SPV wajib"),
        ({"inputs": {"spv": "   "}}, "Nama SPV wajib"),
        ({"inputs": {"spv": "x" * 81}}, "maksimal 80"),
        ({"photo": b"xx"}, "bukan foto"),
        ({"photo": None}, "Foto wajib"),
        ({"photo": b""}, "Foto wajib"),
    ],
)
def test_rejections_write_nothing(world, kw, message):
    with pytest.raises(SubmitRejected, match=message):
        submit(world, **kw)
    assert nothing_written(world)


def test_photo_too_large():
    world = make_world(make_secrets(max_photo_mb=1))
    with pytest.raises(SubmitRejected, match="1 MB"):
        submit(world, photo=make_jpeg() + b"0" * (1024 * 1024))
    assert nothing_written(world)


def test_master_values_win_over_typed_values(world):
    submit(world, asm="ASEP CONTOH", store_code="st003", inputs={"spv": "A", "store_name": "Palsu"})
    (row,) = rows(world)
    assert (row["Nama ASM"], row["KODE ST TOKO"], row["NAMA TOKO"]) == ("asep contoh", "ST003", "Toko Tiga")


def test_formula_like_input_is_stored_as_text(world):
    submit(world, inputs={"spv": "=1+1"})
    assert rows(world)[0]["NAMA SPV"] == "=1+1"
    assert ("append", "RAW", "INSERT_ROWS", "A1:F1") in world.out.sheets[TAB].calls


# ---------- kegagalan ----------


def test_storage_not_configured():
    world = make_world(make_secrets(storage=False))
    with pytest.raises(ConfigError, match="storage"):
        submit(world)
    assert world.out.sheets == {}


def test_storage_failure_writes_no_row(world):
    world.bucket.fail = Forbidden("detail-internal")
    with pytest.raises(SubmitFailed, match="ditolak") as caught:
        submit(world)
    assert caught.value.photo_saved is False and rows(world) == []
    assert "detail-internal" not in str(caught.value)


def test_wrong_output_header_stops_before_photo_upload(world):
    world.out.sheets[TAB] = FakeWorksheet(TAB, [["Waktu"]])
    with pytest.raises(SubmitFailed, match="Data belum dikirim"):
        submit(world)
    assert world.bucket.objects == {} and len(world.out.sheets[TAB].values) == 1


def test_sheet_failure_after_upload_keeps_photo_and_says_so(world):
    ws = world.out.sheets[TAB] = FakeWorksheet(TAB, [HEADERS])
    ws.fail_append = RuntimeError("quota")
    with pytest.raises(SubmitFailed, match="Foto sudah tersimpan") as caught:
        submit(world, submission_id="abc123")
    assert caught.value.photo_saved and "abc123" in str(caught.value) and len(world.bucket.objects) == 1
    assert len(ws.values) == 1


def test_retry_after_lost_response_does_not_duplicate(world):
    ws = world.out.sheets[TAB] = FakeWorksheet(TAB, [HEADERS])
    ws.fail_after_append = requests.Timeout("lost")  # baris masuk, respons tidak sampai
    submission_id = "a1b2c3d4" + "0" * 24
    with pytest.raises(SubmitFailed, match="Koneksi"):
        submit(world, submission_id=submission_id)
    ws.fail_after_append = None
    again = submit(world, submission_id=submission_id)
    assert again.already_recorded and again.submitted_at == "2026-12-16 10:05:09"
    assert again.file_name.endswith("_a1b2c3d4.jpg")
    assert len(rows(world)) == 1 and len(world.bucket.objects) == 1


def test_retry_after_failed_write_appends_once(world):
    ws = world.out.sheets[TAB] = FakeWorksheet(TAB, [HEADERS])
    ws.fail_append = RuntimeError("quota")
    with pytest.raises(SubmitFailed):
        submit(world, submission_id="f" * 32)
    ws.fail_append = None
    world.backends.submitter.clock = lambda: AT.replace(minute=6)  # foto percobaan kedua = objek baru
    result = submit(world, submission_id="f" * 32)
    assert not result.already_recorded and len(rows(world)) == 1 and len(world.bucket.objects) == 2
    assert "20261216_100609_" in rows(world)[0]["GCS Path"]


def test_output_spreadsheet_unreachable(world):
    world.gc.books["out"] = FakeSpreadsheet()
    real_open = world.gc.open_by_key

    def open_by_key(key):
        if key == "out":
            raise requests.ConnectionError("down")
        return real_open(key)

    world.gc.open_by_key = open_by_key
    with pytest.raises(SubmitFailed, match="Koneksi"):
        submit(world)
    assert world.bucket.objects == {}


def test_content_digest():
    base = content_digest("Asep", "st001", {"spv": "A  B"}, b"foto")
    assert base == content_digest(" asep ", "ST001", {"spv": "A B"}, b"foto")
    assert base != content_digest("Asep", "ST001", {"spv": "A B"}, b"foto2")
    assert base != content_digest("Asep", "ST002", {"spv": "A B"}, b"foto")


def test_new_field_needs_only_fields_py(monkeypatch):
    monkeypatch.setattr(
        fields,
        "INPUT_FIELDS",
        (
            *fields.INPUT_FIELDS,
            fields.InputField("jumlah", "Jumlah Display", kind="number"),
            fields.InputField("kondisi", "Kondisi", kind="select", options=("Baik", "Rusak")),
            fields.InputField("catatan", "Catatan", kind="textarea", max_len=300),
        ),
    )
    monkeypatch.setattr(
        fields,
        "OUTPUT_FIELDS",
        (
            *fields.OUTPUT_FIELDS,
            fields.OutputColumn("jumlah", "Jumlah Display", "input.jumlah"),
            fields.OutputColumn("kondisi", "Kondisi", "input.kondisi"),
            fields.OutputColumn("catatan", "Catatan", "input.catatan"),
        ),
    )
    world = make_world()
    values = {"spv": "A", "jumlah": "3", "kondisi": "Baik", "catatan": " rak  depan \n\n =SUM(1) "}
    submit(world, inputs=values)
    (row,) = rows(world)
    assert (row["Jumlah Display"], row["Kondisi"], row["Catatan"]) == ("3", "Baik", "rak depan\n=SUM(1)")
    for bad, message in (({"jumlah": "tiga"}, "angka"), ({"kondisi": "Hilang"}, "pilih dari daftar")):
        with pytest.raises(SubmitRejected, match=message):
            submit(world, inputs={**values, **bad})
    assert len(rows(world)) == 1
