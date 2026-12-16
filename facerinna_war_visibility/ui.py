"""Komponen UI reusable. Tidak ada aturan bisnis di sini (lihat service.py)."""

from __future__ import annotations

import html
import re

import pandas as pd
import streamlit as st

import fields
from photos import ACCEPTED_TYPES, PhotoError, human_size, inspect_photo, thumbnail

_MARKDOWN = re.compile(r"([\\`*_\[\]<>#~$|])")
PHOTO_UPLOAD, PHOTO_CAMERA = "Upload file", "Kamera langsung"
_LAST_SOURCE = "photo_source"


def md(text: str) -> str:
    """Escape nilai dari spreadsheet supaya tidak dibaca sebagai markdown."""
    return _MARKDOWN.sub(r"\\\1", str(text or ""))


def required_mark(label: str, required: bool) -> str:
    return f"{label} *" if required else label


def store_card(store, master_fields, input_fields) -> None:
    """Data toko yang terisi otomatis dari master (hanya baca). Field yang bisa diedit tampil sebagai input."""
    editable = {f.prefill for f in input_fields}
    meta = [
        f"{html.escape(f.label)}: <b>{html.escape(store.get(f.key) or '-')}</b>"
        for f in master_fields
        if f.key not in editable | {fields.ASM, "store_name"}
    ]
    st.markdown(
        f'<div class="si-card"><div class="si-name">{html.escape(store.name or store.code)}</div>'
        f'<div class="si-meta">{"<br>".join(meta)}</div></div>',
        unsafe_allow_html=True,
    )


def input_widget(field: fields.InputField, default: str, key: str) -> str:
    """Satu isian form sesuai `field.kind`; selalu mengembalikan teks."""
    label = required_mark(field.label, field.required)
    if field.kind == "textarea":
        return st.text_area(label, value=default, max_chars=field.max_len, placeholder=field.placeholder, key=key) or ""
    if field.kind == "number":
        try:
            start = float(default.replace(",", ".")) if default else None
        except ValueError:
            start = None
        value = st.number_input(
            label, value=start, step=1.0, format="%g", key=key, placeholder=field.placeholder or None
        )
        return "" if value is None else format(value, ".15g")
    if field.kind == "select":
        options = list(field.options)
        index = options.index(default) if default in options else None
        return st.selectbox(label, options, index=index, placeholder=field.placeholder or "Pilih", key=key) or ""
    return st.text_input(label, value=default, max_chars=field.max_len, placeholder=field.placeholder, key=key) or ""


@st.cache_data(show_spinner=False, max_entries=8)
def _preview(data: bytes, max_bytes: int):
    """(info, thumbnail_bytes, error). Di-cache agar rerun tidak memproses ulang foto yang sama."""
    try:
        info = inspect_photo(data, max_bytes)
    except PhotoError as exc:
        return None, None, str(exc)
    try:
        return info, thumbnail(data), None
    except Exception:
        return info, None, None


def photo_input(*, key: str, max_mb: int) -> bytes | None:
    """Foto (wajib): upload file atau jepret dari kamera. Hanya sumber yang sedang tampil yang dipakai."""
    label = required_mark("Foto", True)
    source_key = f"{key}_source"
    if source_key not in st.session_state:  # key berganti tiap toko -> bawa pilihan terakhir user
        st.session_state[source_key] = st.session_state.get(_LAST_SOURCE, PHOTO_UPLOAD)
    source = st.radio(label, [PHOTO_UPLOAD, PHOTO_CAMERA], horizontal=True, key=source_key)
    st.session_state[_LAST_SOURCE] = source
    if source == PHOTO_CAMERA:
        taken = st.camera_input(label, resolution="1080p", label_visibility="collapsed", key=f"{key}_camera")
        st.caption("Izinkan akses kamera. Di HP, tap ikon putar kamera untuk memakai kamera belakang.")
    else:
        taken = st.file_uploader(
            label, type=ACCEPTED_TYPES, max_upload_size=max_mb, label_visibility="collapsed", key=key
        )
        st.caption(f"Wajib: 1 foto JPG/PNG, maks {max_mb} MB.")
    if taken is None:
        return None
    data = taken.getvalue()
    info, thumb, error = _preview(data, max_mb * 1024 * 1024)
    if error:
        st.error(error)
    else:
        if thumb and source == PHOTO_UPLOAD:  # kamera sudah menampilkan hasil jepretannya sendiri
            st.image(thumb, width="stretch")
        parts = [f"{info.width}×{info.height}", human_size(info.size)]
        if info.taken_at:
            parts.append(f"diambil {info.taken_at}")
        if info.gps:
            parts.append(f"GPS {info.gps}")
        st.caption(" · ".join(parts))
    return data


def status_table(stores, index, status_ok: bool) -> pd.DataFrame:
    def status(code: str) -> str:
        if not status_ok:
            return "?"
        found = index.stores.get(code)
        return f"✅ {found.count}x · {found.last_at}" if found else "Belum"

    return pd.DataFrame([{"Status": status(s.code), "Kode": s.code, "Nama Toko": s.name} for s in stores])


def show_success(result: dict) -> None:
    """Konfirmasi submit terakhir (tampil sekali, sesudah form di-reset)."""
    st.toast(f"Tersimpan: {result['code']}", icon="✅")
    verb = "Sudah tercatat sebelumnya" if result["already_recorded"] else "Tersimpan"
    st.success(
        f"{verb}: **{md(result['code'])}** · {md(result['name'])} — {result['at']} WIB. Silakan pilih toko berikutnya."
    )
    photo = f" · Foto: {md(result['file'])}" if result["file"] else ""
    st.caption(f"Submission ID: `{result['id']}`{photo}")


def show_flash(flash: tuple[str, str] | None) -> None:
    if not flash:
        return
    kind, message = flash
    (st.error if kind == "error" else st.warning)(message)


def sidebar_info(lines) -> None:
    with st.sidebar:
        st.subheader("Info data")
        for line in lines:
            st.caption(md(line))
