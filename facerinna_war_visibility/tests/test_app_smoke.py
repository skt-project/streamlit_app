"""Smoke test UI dengan Streamlit AppTest + Google palsu (tanpa jaringan)."""

import threading
import time
from pathlib import Path

import pytest
import streamlit as st
from conftest import AT, FakeWorksheet, make_jpeg, make_secrets, make_world, master_row
from google.api_core.exceptions import Forbidden
from streamlit.testing.v1 import AppTest

import clients
import fields

APP = Path(__file__).resolve().parent.parent / "app.py"
JPEG = ("foto.jpg", make_jpeg(), "image/jpeg")
TAB = "INPUT_LOG"


@pytest.fixture(autouse=True)
def fresh_caches():
    st.cache_resource.clear()
    st.cache_data.clear()


@pytest.fixture
def install(monkeypatch):
    """Pasang dunia palsu sebagai backend aplikasi."""

    def _install(secrets=None):
        world = make_world(secrets)
        monkeypatch.setattr(clients, "build_backends", lambda _secrets: world.backends)
        return world

    return _install


def run(query=None):
    at = AppTest.from_file(str(APP), default_timeout=30)
    at.secrets["app"] = {}  # backend palsu dipasang lewat monkeypatch
    if query:
        at.query_params.update(query)
    return at.run()


def store_box(at):
    return next(sb for sb in at.selectbox if (sb.key or "").startswith("store_"))


def pick(at, asm="Asep Contoh", store=None):
    at.selectbox(key="asm").set_value(asm).run()
    if store:
        store_box(at).set_value(store).run()
    return at


def submit_button(at):
    return at.button(key="submit")


def send(at):
    """Pasang foto lalu tekan Submit."""
    at.file_uploader[0].set_value(JPEG).run()
    return submit_button(at).click().run()


def texts(at):
    collections = (at.info, at.warning, at.error, at.success, at.caption, at.markdown)
    return " ".join(str(e.value) for coll in collections for e in coll)


def data_rows(world):
    ws = world.out.sheets.get(TAB)
    return ws.values[1:] if ws else []


def test_first_screen(install):
    install()
    at = run()
    assert not at.exception
    assert at.title[0].value == "Form Submission Visibility Facerinna War Q4"
    assert at.selectbox(key="asm").options == ["Asep Contoh", "Budi Contoh", "Cici Contoh"]
    assert len(at.button) == 1 and not at.text_input


def test_only_eligible_stores_of_the_asm_are_listed(install):
    install()
    at = pick(run(), store="ST001")
    assert sorted(store_box(at).options) == ["ST001 · Toko Satu", "ST002 · Toko Dua", "ST003 · Toko Tiga"]
    screen = texts(at)
    assert "Hanya toko dengan Sisa Target Dec = 0" in screen
    assert "Toko Satu" in screen and "Kode Toko: <b>ST001</b>" in screen and "Region: <b>Region Satu</b>" in screen
    assert at.text_input[0].value == "Sari Spv" and at.text_input[0].label == "Nama SPV *"
    assert at.file_uploader[0].label == "Foto *"
    assert "0 dari 3 toko sudah submit" in str(at.get("progress")[0].proto.text)


def test_asm_without_eligible_store(install):
    install()
    at = pick(run(), asm="Cici Contoh")
    assert not at.exception and "Tidak ada toko yang memenuhi syarat" in at.warning[0].value
    assert not [sb for sb in at.selectbox if (sb.key or "").startswith("store_")] and not at.file_uploader


def test_query_param_preselects_asm(install):
    install()
    at = run({"asm": "budi contoh"})
    assert at.selectbox(key="asm").value == "Budi Contoh"
    assert "ST004 · Toko Empat" in store_box(at).options


def test_submit_writes_one_row_and_resets_form(install):
    world = install()
    at = pick(run(), store="ST001")
    at.text_input[0].set_value("Spv Baru").run()
    send(at)
    assert not at.exception and not at.error
    (row,) = data_rows(world)
    assert row[1:5] == ["Asep Contoh", "ST001", "Toko Satu", "Spv Baru"] and len(row) == 6
    (name,) = world.bucket.objects
    assert f"gs://bkt/{name}" in row[5]
    assert store_box(at).value is None and not at.text_input and not at.file_uploader
    assert "Tersimpan" in at.success[0].value and "Submission ID" in texts(at)
    assert "1 dari 3 toko sudah submit" in str(at.get("progress")[0].proto.text)
    assert store_box(at).options[-1] == "✅ ST001 · Toko Satu"
    store_box(at).set_value("ST001").run()
    assert "sudah submit 1x" in texts(at) and at.text_input[0].value == "Sari Spv"
    assert not at.file_uploader[0].value  # uploader direset


def test_camera_source_replaces_uploader_and_is_remembered(install):
    world = install()
    at = pick(run(), store="ST001")
    assert at.radio[0].value == "Upload file" and not at.get("camera_input")
    at.radio[0].set_value("Kamera langsung").run()
    assert not at.exception and at.get("camera_input") and not at.file_uploader
    submit_button(at).click().run()  # belum menjepret
    assert "Foto wajib" in at.error[0].value and world.bucket.objects == {}
    store_box(at).set_value("ST002").run()
    assert at.radio[0].value == "Kamera langsung" and at.get("camera_input")
    at.radio[0].set_value("Upload file").run()
    assert at.file_uploader and not at.get("camera_input")


def test_submit_without_photo_is_refused(install):
    world = install()
    at = pick(run(), store="ST001")
    submit_button(at).click().run()
    assert "Foto wajib" in at.error[0].value
    assert world.out.sheets == {} and world.bucket.objects == {}


def test_same_data_twice_is_blocked(install):
    world = install()
    at = pick(run(), store="ST001")
    send(at)
    store_box(at).set_value("ST001").run()
    send(at)
    assert "tidak dikirim dua kali" in at.warning[0].value
    assert len(data_rows(world)) == 1 and len(world.bucket.objects) == 1


def test_resubmit_after_window_appends(install):
    world = install(make_secrets(duplicate_window_seconds=0))
    at = pick(run(), store="ST001")
    send(at)
    store_box(at).set_value("ST001").run()
    send(at)
    assert len(data_rows(world)) == 2 and len(world.bucket.objects) == 2


def test_required_field_empty(install):
    world = install()
    at = pick(run(), store="ST002")  # SPV kosong di master
    send(at)
    assert "Nama SPV wajib diisi" in at.error[0].value and world.out.sheets == {}


def test_invalid_photo(install):
    world = install()
    at = pick(run(), store="ST001")
    at.file_uploader[0].set_value(("x.jpg", b"bukan gambar", "image/jpeg")).run()
    assert "bukan foto" in at.error[0].value
    submit_button(at).click().run()
    assert world.out.sheets == {} and world.bucket.objects == {}


def test_sheet_failure_shows_safe_message_and_allows_retry(install):
    world = install()
    header = [c.header for c in world.config.columns]
    ws = world.out.sheets[TAB] = FakeWorksheet(TAB, [header])
    ws.fail_append = RuntimeError("detail-internal")
    at = pick(run(), store="ST001")
    send(at)
    assert not at.exception and "Gagal menulis" in at.error[0].value and not at.success
    assert "detail-internal" not in texts(at) and "Traceback" not in texts(at)
    assert store_box(at).value == "ST001"  # isian tidak hilang
    ws.fail_append = None
    world.backends.submitter.clock = lambda: AT.replace(second=30)  # percobaan ulang = beberapa detik kemudian
    submit_button(at).click().run()
    assert len(world.bucket.objects) == 2  # foto lama tidak ditimpa
    assert not at.error and len(data_rows(world)) == 1


def test_bucket_refuses_upload(install):
    world = install()
    world.bucket.fail = Forbidden("detail-internal")
    at = pick(run(), store="ST001")
    send(at)
    assert "Upload foto ditolak" in at.error[0].value and not at.success
    assert data_rows(world) == []


def test_store_stops_being_eligible_before_submit(install):
    world = install()
    at = pick(run(), store="ST001")
    at.file_uploader[0].set_value(JPEG).run()
    world.master_ws.values[2][19] = 900  # kolom T toko ST001 berubah di spreadsheet
    submit_button(at).click().run()
    assert not at.exception and "tidak memenuhi syarat" in at.error[0].value
    assert world.out.sheets == {} and world.bucket.objects == {}
    assert store_box(at).value is None
    assert "ST001 · Toko Satu" not in store_box(at).options  # daftar dimuat ulang


def test_column_t_missing_stops_the_app(install):
    world = install()
    world.master_ws.values = [r[:19] for r in world.master_ws.values]
    at = run()
    assert not at.exception and "Kolom T tidak ada" in at.error[0].value and not at.selectbox


def test_master_not_configured_shows_message():
    """Memakai build_backends asli: berhenti di validasi konfigurasi, sebelum butuh kredensial."""
    at = AppTest.from_file(str(APP), default_timeout=30)
    at.secrets["app"] = {"output_sheet_id": "out"}
    at.run()
    assert not at.exception
    assert "master_sheet_id belum dikonfigurasi" in at.error[0].value


def test_master_unreadable(install):
    world = install()
    world.gc.books.pop("master")
    at = run()
    assert not at.exception and "di-share" in at.error[0].value


def test_refresh_reloads_master(install):
    world = install()
    at = run()
    world.master_ws.values.append(master_row("ST100", "Toko Baru", "Dedi Contoh", "Tono", 0))
    at.run()
    assert "Dedi Contoh" not in at.selectbox(key="asm").options  # masih dari cache
    at.button(key="refresh").click().run()
    assert "Dedi Contoh" in at.selectbox(key="asm").options


def test_storage_not_configured_shows_message(install):
    install(make_secrets(storage=False))
    at = run()
    assert not at.exception and "penyimpanan foto" in at.error[0].value
    assert "[storage] enabled = false" in at.error[0].value
    assert not at.selectbox and not at.success


def test_wrong_output_header(install):
    world = install()
    world.out.sheets[TAB] = FakeWorksheet(TAB, [["Salah"]])
    at = pick(run(), store="ST001")
    assert "Status submit belum bisa dibaca" in texts(at)
    send(at)
    assert "Data belum dikirim" in at.error[0].value and world.out.sheets[TAB].values == [["Salah"]]
    assert world.bucket.objects == {}


def test_new_field_appears_in_form(install, monkeypatch):
    monkeypatch.setattr(
        fields,
        "INPUT_FIELDS",
        (
            *fields.INPUT_FIELDS,
            fields.InputField("jumlah", "Jumlah", kind="number"),
            fields.InputField("kondisi", "Kondisi", kind="select", options=("Baik", "Rusak")),
            fields.InputField("catatan", "Catatan", kind="textarea"),
        ),
    )
    monkeypatch.setattr(
        fields,
        "OUTPUT_FIELDS",
        (
            *fields.OUTPUT_FIELDS,
            fields.OutputColumn("jumlah", "Jumlah", "input.jumlah"),
            fields.OutputColumn("kondisi", "Kondisi", "input.kondisi"),
            fields.OutputColumn("catatan", "Catatan", "input.catatan"),
        ),
    )
    world = install()
    at = pick(run(), store="ST001")
    at.number_input[0].set_value(2).run()
    next(sb for sb in at.selectbox if sb.label == "Kondisi").set_value("Rusak").run()
    at.text_area[0].set_value("rak depan").run()
    send(at)
    assert not at.exception and not at.error
    assert data_rows(world)[0][-3:] == ["2", "Rusak", "rak depan"]


@pytest.mark.parametrize("gone", ["toko", "asm"])
def test_master_changes_while_user_is_filling(install, gone):
    """Toko / ASM yang sedang dipilih dihapus dari master, lalu master dimuat ulang."""
    world = install()
    at = pick(run(), store="ST001")
    rows = world.master_ws.values
    if gone == "toko":
        world.master_ws.values = [r for r in rows if "Toko Satu" not in r and "Toko Satu Dobel" not in r]
    else:
        world.master_ws.values = [r for r in rows if not any("asep" in str(c).casefold() for c in r)]
    at.button(key="refresh").click().run()
    assert not at.exception
    if gone == "toko":
        assert store_box(at).value is None
    else:
        assert at.selectbox(key="asm").value != "Asep Contoh"
    assert data_rows(world) == []


def test_rerun_while_sending_waits_and_shows_the_result(install):
    """Tap dua kali: run baru dimulai selagi run lama masih mengirim."""
    install()
    at = pick(run(), store="ST001")
    box = at.session_state["box"]
    box["busy"] = True

    def finish():  # yang dilakukan run lama ketika kirimannya selesai
        box["last_result"] = {
            "code": "ST001",
            "name": "Toko Satu",
            "at": "2026-12-16 10:05:09",
            "id": "abc",
            "file": "foto.jpg",
            "already_recorded": False,
        }
        box["gen"] += 1
        box["busy"] = False

    timer = threading.Timer(0.6, finish)
    timer.start()
    at.run()
    timer.join()
    assert not at.exception and "Tersimpan" in at.success[0].value
    assert store_box(at).value is None


def test_send_that_never_finishes_blocks_resubmission(install, monkeypatch):
    install()
    at = pick(run(), store="ST001")
    at.session_state["box"]["busy"] = True
    clock = iter(range(0, 10_000, 100))
    monkeypatch.setattr(time, "monotonic", lambda: next(clock))
    at.run()
    assert not at.exception and "belum selesai" in at.warning[0].value
    assert not [b for b in at.button if b.key == "submit"]
