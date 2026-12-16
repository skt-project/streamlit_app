"""Entry point: `streamlit run app.py`. Menghubungkan komponen UI (ui.py) dengan service layer (service.py).

Alur: pilih ASM -> pilih toko ASM itu yang memenuhi syarat (kolom T master = 0) -> nama toko & SPV terisi
dari master -> foto -> Submit (foto ke GCS, lalu 1 baris baru di spreadsheet hasil).
"""

from __future__ import annotations

import logging
import re
import time

import streamlit as st
from streamlit.errors import StreamlitSecretNotFoundError

import clients
import ui
from config import DEFAULT_TITLE
from errors import AppError, ConfigError, MasterDataError, SheetError, StoreNotAllowed
from mobile import apply_mobile_layout
from responses import SubmitIndex
from service import content_digest, new_submission_id

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("facerinna_war.app")

SENDING = "Mengirim data... jangan tutup halaman ini."
SEND_WAIT_SECONDS = 180

st.set_page_config(page_title=DEFAULT_TITLE, page_icon="📝", layout="centered", initial_sidebar_state="collapsed")
apply_mobile_layout()


def _plain(obj):
    """Salin st.secrets (AttrDict) menjadi dict biasa."""
    if hasattr(obj, "items"):
        return {k: _plain(v) for k, v in obj.items()}
    return obj


def _read_secrets() -> dict:
    try:
        return _plain(st.secrets)
    except StreamlitSecretNotFoundError as exc:
        if exc.__cause__ is None:  # belum ada file secrets -> pesan "belum dikonfigurasi"
            return {}
        where = re.search(r"\(at [^)]*\)", str(exc.__cause__))
        raise ConfigError(
            "File secrets tidak bisa dibaca: format TOML salah. Cek tanda kutip dan susunan "
            f"baris {where.group(0) if where else ''}".rstrip()
            + "."
        ) from None


@st.cache_resource(show_spinner="Menghubungkan ke Google...")
def get_backends():
    return clients.build_backends(_read_secrets())


def _fetch_master(sheet_id: str, gid: int | None, worksheet: str, eligibility_column: str):
    # argumen hanya menjadi kunci cache; nilainya sama dengan konfigurasi
    return get_backends().load_master()


def _fetch_index(sheet_id: str, worksheet: str):
    # layar hanya butuh status per toko; isi baris tidak ikut disimpan di cache
    return SubmitIndex(get_backends().responses.submit_index().stores)


def _master_cache(cfg):
    return st.cache_data(ttl=cfg.master_cache_ttl, show_spinner="Memuat data master...")(_fetch_master)


def _index_cache(cfg):
    return st.cache_data(ttl=cfg.status_cache_ttl, show_spinner=False)(_fetch_index)


def _state() -> dict:
    """Status kirim per sesi browser, disimpan sebagai SATU dict biasa.

    Tap dua kali membuat run baru selagi run lama masih mengirim. Run lama terputus begitu menyentuh
    `st.session_state`, jadi hasil kiriman ditulis ke dict ini (diambil sebelum mengirim), bukan langsung
    ke session_state.
    """
    return st.session_state.setdefault(
        "box",
        {
            "gen": 0,  # naik setelah submit sukses -> form direset
            "sent": {},  # sidik isi -> waktu kirim (cegah kirim dobel)
            "pending_ids": {},  # sidik isi -> Submission ID percobaan yang gagal (dipakai ulang)
            "last_result": None,
            "flash": None,
            "busy": False,  # sedang mengirim
        },
    )


def _wait_for_send(box: dict) -> None:
    """Run ini dimulai selagi run sebelumnya masih mengirim: tunggu, lalu tampilkan hasilnya."""
    with st.spinner(SENDING):
        deadline = time.monotonic() + SEND_WAIT_SECONDS
        while box["busy"] and time.monotonic() < deadline:
            time.sleep(0.2)
    if box["busy"]:
        st.warning(
            "Pengiriman sebelumnya belum selesai. Tunggu sebentar lalu muat ulang halaman, dan cek status "
            "toko sebelum submit lagi."
        )
        st.stop()


def _backends_or_stop():
    try:
        return get_backends()
    except ConfigError as exc:
        st.error(f"Konfigurasi aplikasi belum lengkap: {exc}")
    except AppError as exc:
        st.error(str(exc))
    except Exception as exc:
        log.error("Gagal menyiapkan aplikasi: %s", exc.__class__.__name__)  # tanpa isi: bisa memuat secret
        st.error("Aplikasi gagal disiapkan. Hubungi admin.")
    st.stop()


def _master_or_stop(cfg):
    try:
        return _master_cache(cfg)(
            cfg.master_sheet_id, cfg.master_worksheet_gid, cfg.master_worksheet, cfg.eligibility_column
        )
    except MasterDataError as exc:
        st.error(str(exc))
        st.stop()


def _request_submit(ticket: tuple) -> None:
    """Callback tombol Submit: jalan sebelum rerun, sehingga tombol tampil nonaktif selama pengiriman."""
    st.session_state.requested = ticket


def _submit(be, box: dict, asm: str, code: str, values: dict, photo: bytes | None) -> None:
    cfg = be.config
    digest = content_digest(asm, code, values, photo)
    sent_at = box["sent"].get(digest)
    if sent_at is not None and time.monotonic() - sent_at < cfg.duplicate_window_seconds:
        box["flash"] = ("warning", "Data yang sama sudah terkirim beberapa saat lalu, jadi tidak dikirim dua kali.")
        return
    submission_id = box["pending_ids"].setdefault(digest, new_submission_id())
    with st.spinner(SENDING):
        # Di dalam blok ini hanya tulis ke `box`, jangan ke st.session_state (lihat _state).
        box["busy"] = True
        try:
            result = be.submitter.submit(
                asm=asm, store_code=code, inputs=values, photo=photo, submission_id=submission_id
            )
            box["sent"][digest] = time.monotonic()
            box["pending_ids"].pop(digest, None)
            box["last_result"] = {
                "code": result.store.code,
                "name": result.store.name,
                "at": result.submitted_at,
                "id": result.submission_id,
                "file": result.file_name,
                "already_recorded": result.already_recorded,
            }
            box["gen"] += 1
            _index_cache(cfg).clear()  # status segar juga untuk sesi user lain
        except StoreNotAllowed as exc:  # daftar di layar sudah basi -> muat ulang dan kosongkan pilihan
            box["flash"] = ("error", str(exc))
            box["gen"] += 1
            _master_cache(cfg).clear()
        except AppError as exc:
            box["flash"] = ("error", str(exc))
        except Exception:
            log.exception("Submit gagal tak terduga")
            box["flash"] = ("error", "Terjadi kesalahan tak terduga. Cek status toko sebelum mencoba lagi.")
        finally:
            box["busy"] = False


def main() -> None:
    box = _state()
    requested_ticket = st.session_state.pop("requested", None)  # diisi callback tombol Submit
    if box["busy"]:
        _wait_for_send(box)
    flash, box["flash"] = box["flash"], None

    be = _backends_or_stop()
    cfg = be.config
    st.set_page_config(page_title=cfg.title)
    st.title(cfg.title)
    if not be.photo_available:
        fix = (
            "Admin: isi [storage] bucket dan enabled = true di Secrets, lalu beri service account role "
            "Storage Object Creator pada bucket itu."
            if cfg.storage.problem()
            else "Isian [storage] sudah benar. Admin: periksa blok key service account di Secrets, lalu Reboot app."
        )
        st.error(
            f"Foto wajib, tetapi penyimpanan foto (Google Cloud Storage) belum bisa dipakai: {be.storage_problem}. "
            f"{fix} Belum ada data yang bisa dikirim."
        )
        st.stop()

    if st.button("🔄 Muat ulang data master", key="refresh"):
        _master_cache(cfg).clear()
        _index_cache(cfg).clear()
        st.rerun()

    master = _master_or_stop(cfg)
    ui.sidebar_info(master.diagnostics)

    # 1. User utama (bisa dibuka langsung lewat link ?asm=Nama)
    asm_label = cfg.label("asm")
    names = master.asm_names()
    if not names:
        st.error(f"Data master tidak berisi {asm_label}.")
        st.stop()
    wanted = master.match_asm(st.query_params.get("asm", ""))
    asm = st.selectbox(
        f"{asm_label} *",
        names,
        index=names.index(wanted) if wanted else None,
        placeholder=f"Pilih {asm_label}",
        key="asm",
    )
    if not asm:
        st.info(f"Pilih {asm_label} untuk melihat daftar toko.")
        st.stop()
    if st.query_params.get("asm") != asm:
        st.query_params["asm"] = asm
    stores = master.eligible_for(asm)
    if not stores:
        ui.show_flash(flash)
        st.warning(
            f"Tidak ada toko yang memenuhi syarat ({master.eligibility_rule}) untuk {ui.md(asm)}. "
            f"Total toko {ui.md(asm)} di master: {len(master.stores_for(asm))}."
        )
        st.stop()

    index, status_ok = SubmitIndex(), True
    try:
        index = _index_cache(cfg)(cfg.output_sheet_id, cfg.output_worksheet)
    except SheetError as exc:
        status_ok = False
        st.warning(f"Status submit belum bisa dibaca. {exc}")
    if status_ok:
        done = sum(1 for s in stores if s.code in index.stores)
        st.progress(done / len(stores), text=f"{done} dari {len(stores)} toko sudah submit")
    with st.expander("Lihat daftar toko"):
        st.dataframe(ui.status_table(stores, index, status_ok), hide_index=True, width="stretch")

    if box["last_result"]:
        ui.show_success(box["last_result"])
        box["last_result"] = None

    # 2. Toko (yang belum submit di atas). Key memuat `gen` -> kosong lagi setelah submit sukses.
    by_code = {s.code: s for s in stores}
    options = sorted(by_code, key=lambda c: (c in index.stores, by_code[c].name.casefold(), c))
    st.caption(f"Hanya toko dengan {ui.md(master.eligibility_rule)} yang bisa dipilih.")
    code = st.selectbox(
        "Toko *",
        options,
        index=None,
        placeholder="Ketik kode / nama toko",
        format_func=lambda c: ("✅ " if c in index.stores else "") + by_code[c].label,
        key=f"store_{asm}_{box['gen']}",
    )
    store = by_code.get(code) if code else None
    if store is None:
        ui.show_flash(flash)
        st.caption(f"{len(stores)} toko untuk {ui.md(asm)}. Ketik kode atau nama toko untuk mencari.")
        st.stop()
    ui.store_card(store, cfg.master_fields, cfg.input_fields)
    prior = index.stores.get(code)
    if prior:
        st.info(
            f"Toko ini sudah submit {prior.count}x (terakhir {prior.last_at} WIB). Submit lagi akan menambah "
            "baris baru; data lama tetap ada."
        )

    # 3. Isian tambahan + foto. Key memuat kode toko -> tidak terbawa ke toko lain.
    values = {
        f.key: ui.input_widget(f, store.get(f.prefill) if f.prefill else "", key=f"in_{f.key}_{code}_{box['gen']}")
        for f in cfg.input_fields
    }
    photo = ui.photo_input(key=f"photo_{code}_{box['gen']}", max_mb=cfg.max_photo_mb)

    ticket = (box["gen"], asm, code)
    requested = requested_ticket == ticket
    st.button(
        "Submit",
        type="primary",
        width="stretch",
        key="submit",
        disabled=requested,
        on_click=_request_submit,
        args=(ticket,),
    )
    ui.show_flash(flash)
    if requested:
        _submit(be, box, asm, code, values, photo)
        st.rerun()


main()
