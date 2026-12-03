"""Tab "Store Basis" (Store Validation): toko berstatus DMS Done di INPUT_NOO yang BELUM ada di master store basis (BigQuery).

Siap dipakai langsung di GitHub / Streamlit Cloud:
  - province.xlsx dibaca lewat path relatif ke file ini (os.path.dirname(__file__)), bukan path lokal.
  - Supabase & BigQuery memakai koneksi yang sama dengan shared.py (st.secrets).
"""
import datetime
import io
import os
import re

import pandas as pd
import requests
import streamlit as st

import shared as _shared

FILE_PROVINCE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "province.xlsx")
STATUS_FILTER = ("DMS Done", "Generate ID", "Existing")
STATUS_LABEL = " / ".join(STATUS_FILTER)

# Kolom output (urutan tabel) -> kemungkinan nama kolom di INPUT_NOO (dibandingkan tanpa spasi/_/huruf besar).
SUMBER = {
    "Date":                ["generated_at", "Generated At"],
    "Store ID":            ["Store ID", "store_id", "cust_id", "Cust ID"],
    "Store Name":          ["Store Name", "store_name"],
    "Channel":             ["Customer Category", "customer_category"],
    "Store Type":          ["Customer Classification", "customer_classification"],
    "Customer Type":       ["Customer Type", "customer_type"],
    "Province":            None,   # lookup dari City
    "City":                ["City", "city"],
    "Store Address":       ["Store Address", "store_address", "Address"],
    "SPV":                 ["SPV G2G", "spv_g2g", "SPV"],
    "SE":                  ["SE G2G", "se_g2g", "SE"],
    "Customer Store Code": ["Reference ID", "reference_id", "Customer Store Code", "customer_store_code"],
}
KOLOM_OUTPUT = list(SUMBER)


def _norm(s) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s).lower())


def _kota_key(s) -> str:
    """'Kota Bandung' / 'Kab. Bandung' / 'BANDUNG' -> 'bandung' (supaya lookup tidak gagal karena awalan)."""
    k = re.sub(r"^(kota administrasi|kota adm\.?|kabupaten|kab\.?|kota)\s+", "", str(s).strip().lower())
    return re.sub(r"[^a-z0-9]", "", k)


@st.cache_data(show_spinner=False)
def _peta_province() -> dict:
    df = pd.read_excel(FILE_PROVINCE, sheet_name=0, dtype=str)
    df.columns = [str(c).strip() for c in df.columns]
    peta = {}
    for kota, prov in zip(df["City"].fillna(""), df["Province"].fillna("")):
        peta.setdefault(_kota_key(kota), prov.strip())
        peta.setdefault(_norm(kota), prov.strip())
    return peta


def _cari_province(kota) -> str:
    peta = _peta_province()
    return peta.get(_norm(kota)) or peta.get(_kota_key(kota)) or ""


@st.cache_data(ttl=120, show_spinner=False)
def _ambil_dms_done() -> pd.DataFrame:
    """Semua baris INPUT_NOO dengan tagging = DMS Done (dipaginasi 1000 baris per request)."""
    hasil, start, step = [], 0, 1000
    while True:
        r = requests.get(
            f"{_shared.SUPABASE_URL}/rest/v1/{_shared.TABLE_SUBMIT_NOO}",
            headers={**_shared._SB_HEADERS, "Prefer": "", "Range-Unit": "items", "Range": f"{start}-{start + step - 1}"},
            params={"select": "*", "tagging": "in.(" + ",".join(f'"{s}"' for s in STATUS_FILTER) + ")", "order": "created_at.desc"}, timeout=30)
        if r.status_code == 416:
            break
        r.raise_for_status()
        batch = r.json()
        hasil += batch
        if len(batch) < step:
            break
        start += step
    return pd.DataFrame(hasil)


def _kolom(df: pd.DataFrame, kandidat: list):
    """Cari kolom df yang namanya cocok dengan salah satu kandidat."""
    peta = {_norm(c): c for c in df.columns}
    for k in kandidat:
        if _norm(k) in peta:
            return peta[_norm(k)]
    return None


def _siapkan(df_raw: pd.DataFrame):
    """Ubah baris INPUT_NOO -> tabel Store Basis. Mengembalikan (df, daftar kolom sumber yang tidak ditemukan)."""
    out, hilang = pd.DataFrame(index=df_raw.index), []
    for tujuan, kandidat in SUMBER.items():
        if kandidat is None:
            continue
        c = _kolom(df_raw, kandidat)
        if c is None:
            out[tujuan] = ""
            hilang.append(tujuan)
        else:
            out[tujuan] = df_raw[c].fillna("").astype(str).str.strip()
    tgl = pd.to_datetime(out["Date"], errors="coerce", utc=True)
    try:
        tgl = tgl.dt.tz_convert(_shared.ZONA_WAKTU)
    except Exception:
        pass
    out["Date"] = tgl.dt.strftime("%Y-%m-%d").fillna("")
    out["Province"] = out["City"].map(_cari_province)
    return out[KOLOM_OUTPUT], hilang


@st.cache_data(ttl=300, show_spinner=False)
def _cek_master(ids: tuple, kode: tuple):
    """Return (set Store ID di master, set Customer Store Code di master, gagal?)."""
    ada_id = set()
    try:
        ada_id = {x for x in _shared.get_id() if x in set(ids)}
    except Exception:
        return set(), set(), True
    ada_kode, gagal = _shared.bq_cari_duplikat_kode(list(kode))
    return ada_id, set(ada_kode), bool(gagal)


def tab_store_basis():
    ss = st.session_state
    c1, _ = st.columns([1.2, 8])
    if c1.button(":material/refresh: Refresh", type="primary", key="sb_refresh", width="stretch"):
        _ambil_dms_done.clear(); _cek_master.clear()

    try:
        raw = _ambil_dms_done()
    except Exception as e:
        st.error(f"Failed to load INPUT_NOO from Supabase: {e}"); return
    if raw.empty:
        st.info(f"No rows with tagging = {STATUS_LABEL}."); return

    df, hilang = _siapkan(raw)
    if hilang:
        st.warning("Column(s) not found in INPUT_NOO, left blank: " + ", ".join(hilang))

    ids  = tuple(sorted({x.upper() for x in df["Store ID"] if x and x != "-"}))
    kode = tuple(sorted({x.upper() for x in df["Customer Store Code"] if x}))
    ada_id, ada_kode, gagal = _cek_master(ids, kode)
    if gagal:
        st.error("Could not read master store basis from BigQuery — showing nothing to avoid false results."); return

    di_master = df["Store ID"].str.upper().isin(ada_id) | df["Customer Store Code"].str.upper().isin(ada_kode)
    df = df[~di_master].sort_values("Date", ascending=False).reset_index(drop=True)

    st.markdown(f'<div class="teks-showing">{len(df):,} store(s) with status {STATUS_LABEL} not yet in master store basis '
                f'(of {len(raw):,} rows)</div>', unsafe_allow_html=True)
    if df.empty:
        st.success("All these stores already exist in master store basis."); return

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as w:
        df.to_excel(w, index=False, sheet_name="Store Basis")
    st.download_button(":material/download: Download", buf.getvalue(),
                       f"store_basis_{datetime.datetime.now():%Y%m%d_%H%M%S}.xlsx", key="sb_dl",
                       type="primary", mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    st.dataframe(df, hide_index=True, width="stretch")
