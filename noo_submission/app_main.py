import contextlib
import datetime
import io
import time
import json
import math
import re
import os
import numpy as np
import pandas as pd
import bcrypt
import requests
import shared as _shared
import html as _html_notif
import streamlit as st
import komponen
from noo_grid import noo_grid
from chat_feedback import dialog_chat_bd, hitung_balasan, PERAN_BALAS, dialog_inbox_bd, jumlah_chat_baru
from feedback import TABLE_FEEDBACK, KOLOM_USER as KOLOM_FB_USER
from shared import (
    # Constants
    KOLOM, KOLOM_EDIT, KOLOM_TAMPIL, WAJIB_ISI, MAPPING_SUPABASE_KE_VALIDASI,
    KOLOM_VALIDASI, STATUS_VALID, STATUS_REVIEW, WARNA_VALIDASI, warnai_validasi,
    TABLE_SUBMIT_NOO, TABLE_RIWAYAT, ZONA_WAKTU, PENGGUNA, SUPABASE_URL, _SB_HEADERS,
    PANJANG_PREFIX, PANJANG_ANGKA, JENIS_TOKO_DEFAULT, CITY,
    KOLOM_NOO_OUTPUT,
    # Supabase
    sb_insert, sb_select, sb_patch_by_kode_nama, ambil_raw_noo, sb_delete,
    # GSheets
    daftar_distributor, muat_distributor_dari_sheet, muat_prefix_per_distributor, muat_distri_code_map,
    max_angka_per_prefix, resolve_distributor, sb_max_angka_store_id,
    # Utils
    ke_wib_naive, waktu_sekarang, hitung_validasi, hasil_ke_excel, catat_riwayat, swr_cache,
)

KOLOM_ORDER_EDITOR =["#","Pilih","Validasi","Store ID"] + list(KOLOM[2:])

NAVIGASI = [
    ("Dashboard",          ":material/trending_up:", "dashboard"),
    ("Store Validation",   ":material/description:", "validasi"),
    ("BD & RSA NOO Check",     ":material/verified_user:", "bdrsa"),
    ("Submission History", ":material/history:",     "riwayat"),
    ("Settings",           ":material/settings:",    "pengaturan"),
   # ("Input NOO", "noo"),
]

#------------------USERNAME SETTINGS-------------------------------------------
def nama_pengguna() -> str:
    user = st.session_state.get("user") or {}
    uname = str(user.get("username", "")).strip()
    if user.get("tagging") in ("RSA", "BD_SUPPORT", "BD SUPPORT"):
        return uname
    # username distributor = company code
    return f"Admin - {uname.upper()}" if uname else "Admin"
def nama_jejak() -> str:
    """Nama untuk jejak perubahan (kolom Remark_by / Generate_by / Status_history). RSA: 'RSA - <nama yang dipilih saat Welcome>',
    belum memilih nama -> username. BD Support: username. Admin distributor: 'Admin - KODE'."""
    ss = st.session_state
    user = ss.get("user") or {}
    if str(user.get("tagging") or "").strip().upper() == "RSA" and ss.get("rsa_nama"):
        return f"RSA - {ss.rsa_nama}"
    return nama_pengguna()

# GENERATOR ID
def resequence_prefix(df: pd.DataFrame, prefix: str) -> list:
    if not prefix or _shared.PAKAI_COUNTER_PUSAT:
        # Dengan counter pusat nomor TIDAK boleh digeser/dirapatkan: nomor di antaranya bisa sudah diambil Apps Script.
        return []
    floor = max(
        max_angka_per_prefix().get(prefix, 0),
        sb_max_angka_store_id().get(prefix, 0),
        _shared.max_angka_data_merge().get(prefix, 0),     # ID yang sudah dipakai di sheet (data merge)
    )
    mask = (
        df["Validasi"].eq(STATUS_VALID) &
        df.index.isin(list(st.session_state.get("baris_perlu_push", ()))) &      # hanya yang belum di-save
        df["Store ID"].fillna("").astype(str).str.strip().str.startswith(prefix) &
        ~df["Store ID"].fillna("").astype(str).str.strip().isin(["", "-"])
    )
    aktif = df[mask].copy()
    if aktif.empty:
        return []
    # Urutan nomor = urutan BARIS di tabel (bukan waktu generate), supaya bolak-balik Generate ID <-> Need Review
    # selalu kembali ke nomor yang sama: baris yang lebih atas selalu dapat nomor lebih kecil.
    aktif = aktif.sort_index(kind="stable")

    berubah = []
    for n, idx in enumerate(aktif.index, start=1):
        id_baru = f"{prefix}{floor+n:0{PANJANG_ANGKA}d}"
        if str(df.loc[idx, "Store ID"]).strip() != id_baru:
            df.loc[idx, "Store ID"] = id_baru
            berubah.append(idx)
    return berubah

def generate_store_ids(df: pd.DataFrame, semua: pd.DataFrame = None, kolom_target: str = "Store ID") -> pd.Series:
    # TIMER loading (sementara): waktu tiap langkah dicatat -> ditampilkan di tab NOO (ss.waktu_generate)
    wkt, t_awal = {}, time.perf_counter()
    @contextlib.contextmanager
    def ukur(nama):
        t0 = time.perf_counter()
        try:
            yield
        finally:
            wkt[nama] = wkt.get(nama, 0) + time.perf_counter() - t0
    with ukur("Distributor mapping (Sheets)"):
        prefix_per_distri = muat_prefix_per_distributor()
    with ukur("BigQuery max/prefix"):
        counter = dict(max_angka_per_prefix())
    with ukur("Supabase max/prefix"):
        for p, a in sb_max_angka_store_id().items():
            counter[p] = max(counter.get(p, 0), a)
    # DATA MERGE: ID yang sudah dipakai di sheet (DATA GENERATOR, id dms) tapi mungkin belum masuk BigQuery.
    # Max efektif per prefix = MAX(BigQuery, Supabase, data merge) -- selalu dipakai, bukan hanya saat bentrok.
    _shared.muat_id_data_merge.clear()      # baca ulang sheet tanpa cache: ID terbaru dari Apps Script harus terlihat
    _shared.muat_max_pivot.clear()
    with ukur("Sheet id dms + NEW Generator"):
        id_merge, err_merge = _shared.muat_id_data_merge()
    if err_merge:
        st.session_state.id_merge_err = err_merge
    with ukur("Sheet pivot DATA GENERATOR"):
        pivot_max = _shared.muat_max_pivot()
    for p, a in _shared.max_angka_data_merge().items():
        counter[p] = max(counter.get(p, 0), a)
    # Basis check (jaring pengaman): semua ID yang sudah pernah ada. ID hasil generate yang ternyata ada di sini dilompati.
    with ukur("BigQuery get_id (basis)"):
        basis = set(id_merge) | {str(s).strip().upper() for s in _shared.get_id()}
    if semua is not None:
        for sid in semua[kolom_target].fillna("").astype(str).str.strip():
            p, a = sid[:PANJANG_PREFIX], sid[PANJANG_PREFIX:]
            if a.isdigit():
                counter[p] = max(counter.get(p, 0), int(a))
            if sid and sid != "-":
                basis.add(sid.upper())
    hasil = []
    sisa = {}                       # sisa baris yang butuh ID per prefix (untuk minta jatah ke counter pusat)
    for _, row in df.iterrows():
        p_ = prefix_per_distri.get(str(row.get("Distributor","")).strip(), "")
        if p_:
            sisa[p_] = sisa.get(p_, 0) + 1
    antrian, pusat_gagal = {}, set()
    st.session_state.kunci_err = ""

    def nomor_berikut(prefix):
        while True:
            if antrian.get(prefix):
                n = antrian[prefix].pop(0)
            else:
                with ukur("Supabase counter pusat (sb_ambil_nomor)"):
                    rentang = None if prefix in pusat_gagal else _shared.sb_ambil_nomor(prefix, sisa.get(prefix, 1), counter.get(prefix, 0))
                if rentang is not None:
                    antrian[prefix] = list(range(rentang[0], rentang[1] + 1))
                    counter[prefix] = max(counter.get(prefix, 0), rentang[1])
                    continue
                pusat_gagal.add(prefix)
                n = counter.get(prefix, 0) + 1
                counter[prefix] = n
            if f"{prefix}{n:0{PANJANG_ANGKA}d}".upper() not in basis:       # sudah ada di basis -> lompat
                return n

    for _, row in df.iterrows():
        distri = str(row.get("Distributor","")).strip()
        prefix = prefix_per_distri.get(distri,"")
        if not prefix:
            hasil.append("-"); continue
        angka_baru = nomor_berikut(prefix)
        sisa[prefix] = max(sisa.get(prefix, 1) - 1, 1)
        id_baru = f"{prefix}{angka_baru:0{PANJANG_ANGKA}d}"
        basis.add(id_baru.upper())                  # ID dalam satu batch tidak boleh kembar
        hasil.append(id_baru)
    if pusat_gagal:
        st.session_state.kunci_err = "Central ID counter unavailable, used local count"
    if pusat_gagal and any(h != "-" for h in hasil):
        # Counter pusat tidak terjangkau -> pakai kunci sheet (cadangan). Beritahu Apps Script: ada ID yang belum tersimpan -> script menunggu sampai Save changes / Refresh
        ok_kunci, err_kunci = _shared.kunci_generate_pasang(nama_pengguna())
        if not ok_kunci:
            st.session_state.kunci_err += f" | Sheet lock not set: {err_kunci[:100]}"
    wkt["TOTAL generate_store_ids"] = time.perf_counter() - t_awal
    st.session_state.waktu_generate = wkt
    _lama = max((k for k in wkt if not k.startswith("TOTAL")), key=wkt.get, default="-")
    st.toast(f"⏱ Generate ID {wkt['TOTAL generate_store_ids']:.1f}s — slowest: {_lama} ({wkt.get(_lama, 0):.1f}s)")
    return pd.Series(hasil, index=df.index)

def periksa_ulang_id(df: pd.DataFrame) -> list:
    ss = st.session_state
    idx_baru = [i for i in ss.baris_perlu_push if i in df.index and df.loc[i, "Validasi"] == STATUS_VALID
                and not _id_kosong(df.loc[i, "Store ID"])]
    if not idx_baru:
        return []
    _shared.muat_id_data_merge.clear()
    _shared.muat_max_pivot.clear()
    id_sheet =_shared.muat_id_data_merge()[0]
    id_sb = _shared.sb_id_terpakai() or {}          # gagal baca Supabase: cek sheet saja, jangan menggagalkan Save
    bentrok = []
    for i in idx_baru:
        sid = str(df.loc[i, "Store ID"]).strip().upper()
        kunci = (str(df.loc[i, "Customer Store Code"]).strip(), str(df.loc[i, "Customer Store Name"]).strip())
        pemilik = id_sb.get(sid)
        if sid in id_sheet or (pemilik is not None and pemilik != kunci):
            bentrok.append(i)
    if not bentrok:
        return []
    lama = {i: str(df.loc[i, "Store ID"]).strip() for i in bentrok}
    df.loc[bentrok, "Store ID"] = "-"
    df.loc[bentrok, "Store ID"] = generate_store_ids(df.loc[bentrok], df)
    df.loc[bentrok, "Generated At"] = datetime.datetime.now(ZONA_WAKTU).replace(tzinfo=None)
    for prefix in {str(df.loc[i, "Store ID"]).strip()[:PANJANG_PREFIX] for i in bentrok}:
        ss.baris_kotor.update(resequence_prefix(df, prefix))
    ss.baris_kotor.update(bentrok); ss.baris_perlu_push.update(bentrok)
    return [(lama[i], str(df.loc[i, "Store ID"]).strip()) for i in bentrok]

# ═════════════════════════════════════════════════════════════════════════════
# LOAD DATA DARI SUPABASE → df_toko
# ═════════════════════════════════════════════════════════════════════════════

def muat_data_noo_dari_supabase() -> pd.DataFrame:
    rows = ambil_raw_noo()
    if not rows:
        return pd.DataFrame(columns=KOLOM_TAMPIL)
    df_raw = pd.DataFrame(rows)
    norm   = lambda s: re.sub(r"[^a-z0-9]","",str(s).lower())
    peta   = {norm(c):c for c in df_raw.columns}
    df     = pd.DataFrame(index=df_raw.index)
    for sb_col, val_col in MAPPING_SUPABASE_KE_VALIDASI.items():
        asli = peta.get(norm(sb_col))
        df[val_col] = df_raw[asli] if asli else ""
    df["Longitude"]  = pd.to_numeric(df["Longitude"],  errors="coerce")
    df["Latitude"]   = pd.to_numeric(df["Latitude"],   errors="coerce")
    asli_remark = peta.get("remark")
    df["Remark"]     = (df_raw[asli_remark] if asli_remark else pd.Series("", index=df_raw.index)) \
                         .fillna("").astype(str).str.strip()
    df["Created At"] = ke_wib_naive(df["Created At"])
    df["Generated At"] = ke_wib_naive(df["Generated At"])
    df["_sb_id"]     = ""
    df = df.reset_index(drop=True)
    df.insert(0,"#", np.arange(1, len(df)+1))

    kolom_tagging_asli = peta.get("tagging")
    tagging_raw = (df_raw[kolom_tagging_asli].astype(str).str.strip()
                   if kolom_tagging_asli else pd.Series("",index=df_raw.index)).reset_index(drop=True)
    tagging_raw = tagging_raw.replace(_shared.ALIAS_STATUS)      # nama status lama -> nama sekarang
    valid_tagging = tagging_raw.isin(KOLOM_VALIDASI)
    # tagging kosong/tidak dikenal -> Need Review (Generate ID hanya lewat aksi user, tidak otomatis)
    df["Validasi"] = np.where(valid_tagging, tagging_raw, STATUS_REVIEW)
    # distributor = Group Name (Customer Branch Name); baris lama tanpa Group Name memakai Customer Store Name
    kolom_grup = peta.get(norm("Group Name"))
    grup = (df_raw[kolom_grup].fillna("").astype(str).str.strip().tolist()
            if kolom_grup else [""] * len(df))
    kode_distri = muat_distri_code_map()      # 6 karakter awal Customer Store Code -> distributor (Distributor Mapping kol. H)
    def _cari_distri(g, csn, kota, kode):
        # 1) Kode DST = 6 karakter awal Customer Store Code -> Distributor Mapping kol. H (utama, kode toko tetap)
        info = kode_distri.get(str(kode).strip()[:6].upper())
        if info and info["distributor"].strip():
            return info["distributor"].strip()
        # 2) Group Name, 3) Customer Store Name (data lama) -- dicocokkan ke nama distributor di sheet
        for kandidat in (g, csn):
            hasil = resolve_distributor(kandidat, kota) if str(kandidat).strip() else ""
            if hasil:
                return hasil
        # 4) Terakhir: Group Name apa adanya (sama seperti History) supaya kolom tidak kosong
        return str(g or "").strip()
    df["Distributor"] = [_cari_distri(g, csn, kota, kode)
                         for g, csn, kota, kode in zip(grup, df["Customer Store Name"], df["City"],
                                                       df["Customer Store Code"])]
    df = df[KOLOM_TAMPIL]
    df.index = pd.Index(df["#"].to_numpy(), name="_id")
    return df

def bangun_download_noo(df_view: pd.DataFrame) -> pd.DataFrame:
    rows = ambil_raw_noo()
    if not rows or df_view.empty:
        return pd.DataFrame(columns=KOLOM_NOO_OUTPUT)
    norm   = lambda s: re.sub(r"[^a-z0-9]","",str(s).lower())
    bersih = lambda v: str(v).strip()
    raw    = pd.DataFrame(rows)
    peta   = {norm(c):c for c in raw.columns}
    kolom_kode = peta.get(norm("Customer Store Code"))
    kolom_nama = peta.get(norm("Customer Store Name"))
    if not kolom_kode or not kolom_nama:
        return pd.DataFrame(columns=KOLOM_NOO_OUTPUT)
    # Kunci = Store Code + Store Name + Customer Code (brand). Tanpa Customer Code, toko yang sama di dua brand
    # (mis. 12SUA G2G dan 17SUA NXP) ikut terunduh walau salah satunya difilter dari tabel.
    kolom_cc = peta.get(norm("Customer Code"))
    cc_raw   = raw[kolom_cc].map(lambda v: bersih(v).upper()) if kolom_cc else ""
    raw["_kunci"] = raw[kolom_kode].map(bersih) + "||" + raw[kolom_nama].map(bersih) + "||" + cc_raw
    store_id_app = {
        bersih(r["Customer Store Code"]) + "||" + bersih(r["Customer Store Name"]) + "||"
        + (bersih(r["Customer Code"]).upper() if "Customer Code" in df_view.columns and kolom_cc else ""): bersih(r["Store ID"])
        for _, r in df_view.iterrows()
        if bersih(r["Customer Store Code"]) and bersih(r["Customer Store Name"])
    }
    raw  = raw[raw["_kunci"].isin(store_id_app)]
    out  = pd.DataFrame(index=raw.index)
    for k in KOLOM_NOO_OUTPUT:
        asli = peta.get(norm(k))
        out[k] = raw[asli] if asli else ""
    # Store ID di file download = yang SUDAH TERSIMPAN di Supabase (hasil Save changes), bukan yang baru di layar.
    kolom_id = peta.get(norm("Store ID"))
    out["Store ID"] = (raw[kolom_id].map(lambda v: "" if v is None or pd.isna(v) else bersih(v)).replace("-","")
                       if kolom_id else "")
    return out.fillna("").reset_index(drop=True)

# ═════════════════════════════════════════════════════════════════════════════
# STATE MANAGEMENT
# ═════════════════════════════════════════════════════════════════════════════

def tuju_halaman(nama):
    st.session_state.halaman_aktif = nama

def atur_halaman_data(n):
    st.session_state.halaman_data = n

def reset_halaman_data():
    st.session_state.halaman_data = 1

def inisialisasi_state():
    ss = st.session_state
    ss.setdefault("baris_perlu_push", set())
    ss.setdefault("tab_validasi", "noo")
    ss.setdefault("sku_df", None)
    ss.setdefault("sku_pending", {})      # {row_key: "Done"}
    ss.setdefault("sku_ver", 0)
    ss.setdefault("sku_pilih", set())     # key baris yang dicentang
    ss.setdefault("baris_kotor", set())
    ss.setdefault("riwayat", [])
    ss.setdefault("versi_impor", 0)
    if "df_toko" not in ss or list(ss.df_toko.columns) != KOLOM_TAMPIL:
        ss.df_toko          = muat_data_noo_dari_supabase()
        ss.halaman_data     = 1
        ss.ukuran_halaman   = 15
        ss.baris_kotor      = set()
        ss.baris_perlu_push = set()
        ss.riwayat          = []
        ss.kunci_editor     = 0
        ss.versi_impor      = 0
        ss.halaman_aktif    = "validasi"
        ss.terakhir_update  = waktu_sekarang()
        ss.tanda_tangan     = None
        ss.snapshot         = None

def segarkan_sheet_distributor():
    """Baca ulang sheet Distributor Mapping (Region kolom J, daftar distributor, kode). Datanya disimpan sementara 10 menit,
    jadi perubahan di sheet baru terlihat setelah ini (dipanggil oleh tombol Refresh)."""
    for fn in (_shared.muat_region_map, muat_distributor_dari_sheet, muat_distri_code_map):
        try:
            fn.clear()
        except Exception:
            pass


def refresh_data_toko():
    segarkan_sheet_distributor()
    ss = st.session_state
    ambil_raw_noo.clear()
    ss.df_toko          = muat_data_noo_dari_supabase()
    ss.halaman_data     = 1
    ss.baris_kotor      = set()
    ss.baris_perlu_push = set()
    _shared.kunci_generate_lepas()        # ID belum tersimpan dibuang saat Refresh -> lepas kunci Apps Script
    ss.versi_impor     += 1
    ss.tanda_tangan     = None
    ss.snapshot         = None
    ss.terakhir_update  = waktu_sekarang()
    ss.pesan_toast = "Data successfully refreshed from Supabase"

# Kolom grid yang boleh diedit user dan harus ikut tersimpan ke INPUT_NOO.
# (Customer Store Code/Name tidak dimasukkan: dipakai sebagai kunci pencarian baris.)
KOLOM_EDIT_KE_SUPABASE = ["Store Name", "City", "Store Address", "Longitude", "Latitude", "Store Type", "Remark"]

def _patch_kolom_edit(baris: pd.Series) -> dict:
    norm = lambda s: re.sub(r"[^a-z0-9]","",str(s).lower())
    rows = ambil_raw_noo()
    asli = {norm(k): k for k in rows[0]} if rows else {}
    patch = {}
    for kol in KOLOM_EDIT_KE_SUPABASE:
        nama_sb = asli.get(norm(kol))
        if not nama_sb or kol not in baris.index:
            continue
        v = baris[kol]
        if pd.isna(v) or (isinstance(v, str) and not v.strip()):
            if kol == "Remark":
                continue          # Remark kosong di layar TIDAK boleh menimpa (menghapus) Remark yang sudah tersimpan di Supabase
            v = None
        elif kol in ("Longitude", "Latitude"):
            v = float(v)
        else:
            v = str(v).strip()
        patch[nama_sb] = v
    return patch

def _cap_waktu_status(patch: dict, tagging_baru: str, status_lama) -> dict:
    """Catat kapan sebuah toko menjadi DMS Done / DMS & Basis Done (untuk SLA). Hanya dipakai bila kolom dms_done_at /
    basis_done_at sudah dibuat di Supabase (sql_sla_timestamps.sql); kalau belum, tidak ada yang ditambahkan."""
    baru, lama = _status_normal(tagging_baru), _status_normal(status_lama) if status_lama else ""
    if baru == lama:
        return patch
    try:
        rows = ambil_raw_noo()
        kolom = {re.sub(r"[^a-z0-9]", "", k.lower()): k for k in (rows[0] if rows else {})}
    except Exception:
        return patch
    nama_kolom = {_shared.STATUS_DMS: "dmsdoneat", _shared.STATUS_BASIS: "basisdoneat"}.get(baru)
    if nama_kolom and nama_kolom in kolom:
        patch[kolom[nama_kolom]] = datetime.datetime.now(ZONA_WAKTU).isoformat(timespec="seconds")
    return patch

# Kolom jejak di INPUT_NOO (opsional, dibuat lewat SQL): generated_by, last_change_by, last_change_at, status_history.
# Kalau kolom belum ada, tidak ada yang ditambahkan ke patch (Save tetap jalan, jejak tetap ke Google Sheet).
_JEJAK_NORM = ("generatedby", "lastchangeby", "lastchangeat", "statushistory")

def _kolom_jejak() -> dict:
    try:
        rows = ambil_raw_noo()
        kolom = {re.sub(r"[^a-z0-9]", "", k.lower()): k for k in (rows[0] if rows else {})}
    except Exception:
        return {}
    return {n: kolom[n] for n in _JEJAK_NORM if n in kolom}

def _cap_jejak(patch: dict, remark: dict, kol: dict, riwayat_lama: str = "") -> dict:
    """Tambahkan siapa / kapan / riwayat perubahan (dari _remark_perubahan) ke patch Supabase. kol = hasil _kolom_jejak()."""
    if not remark or not kol:
        return patch
    if "lastchangeby" in kol:
        patch[kol["lastchangeby"]] = remark.get("Remark_by")
    if "lastchangeat" in kol:
        patch[kol["lastchangeat"]] = _iso_wib(remark["Remark_at"])
    if "generatedby" in kol and remark.get("Generate_by"):
        patch[kol["generatedby"]] = remark["Generate_by"]
    if "statushistory" in kol:
        entri = remark.get("Status_history", "")
        patch[kol["statushistory"]] = f"{riwayat_lama} ; {entri}" if str(riwayat_lama).strip() else entri
    return patch


def _distri_pertama(df, idx_list) -> str:
    if "Distributor" not in df.columns:
        return ""
    for i in idx_list:
        if i in df.index:
            v = str(df.loc[i, "Distributor"]).strip()
            if v and v.lower() != "nan":
                return v
    return ""

def _id_kosong(v) -> bool:
    return str(v).strip() in ("", "-", "nan", "None", "NaT")

def _iso_wib(ts) -> str:
    wt = pd.Timestamp(ts)
    if wt.tzinfo is None:
        wt = wt.tz_localize(ZONA_WAKTU)
    return wt.isoformat()

def _status_normal(v) -> str:
    v = _shared.ALIAS_STATUS.get(str(v or "").strip(), str(v or "").strip())
    return v if v in KOLOM_VALIDASI else STATUS_REVIEW

def _remark_perubahan(status_lama, id_lama, status_baru, id_baru) -> dict:
    sl, sb = _status_normal(status_lama), _status_normal(status_baru)
    il = "" if _id_kosong(id_lama) else str(id_lama).strip()
    ib = "" if _id_kosong(id_baru) else str(id_baru).strip()
    hasil = {}
    if sl != sb:
        hasil["Remark_status"] = f"{sl} > {sb}"
    if il != ib:
        hasil["Remark_ID"] = f"{il or 'null'} > {ib or 'null'}"
    if hasil:
        waktu = datetime.datetime.now(ZONA_WAKTU).strftime("%Y-%m-%d %H:%M:%S")
        siapa = nama_jejak()
        hasil["Remark_at"] = waktu
        hasil["Remark_by"] = siapa
        entri = f"[{waktu}] {siapa}: " + (f"{sl} > {sb}" if sl != sb else f"{sb} (status tetap)")
        if il != ib:
            entri += f" (ID {il or 'null'} > {ib or 'null'})"
        hasil["Status_history"] = entri
        if sb == STATUS_VALID and ib and il != ib:       # Store ID baru di-generate / dibuat ulang
            hasil["Generate_by"] = siapa
    return hasil

def _item_sheet(df, idx, kode, nama, remark=None) -> dict:
    r = df.loc[idx]
    dibuat = r.get("Created At")
    kolom_sheet = {                       # kolom yang bisa diedit di Store Validation -> ikut disinkronkan ke sheet
        "Store Name": r.get("Store Name", ""), "City": r.get("City", ""), "Store Address": r.get("Store Address", ""),
        "Longitude": "" if pd.isna(r.get("Longitude")) else r.get("Longitude"),
        "Latitude": "" if pd.isna(r.get("Latitude")) else r.get("Latitude"),
        "Store Type": r.get("Store Type", ""),
    }
    kolom_sheet.update(remark or {})
    # Kalau barisnya belum ada di sheet, ditambahkan LENGKAP dari data Supabase (bukan cuma kolom yang bisa diedit)
    lengkap = {}
    try:
        for b in _shared.ambil_raw_noo():
            if str(b.get("Customer Store Code") or "").strip() == kode and str(b.get("Customer Store Name") or "").strip() == nama:
                lengkap = {k: ("" if v is None else v) for k, v in b.items() if k in _shared.NOO_SHEET_KOLOM}
                lengkap["Submitted At"] = str(b.get("created_at") or "")[:19].replace("T", " ")
                lengkap["Source"] = "NOO Submission"
                lengkap.pop("Store ID", None)
                break
    except Exception:
        pass
    return {
        "kode": kode, "nama": nama, "store_id": "" if _id_kosong(r["Store ID"]) else str(r["Store ID"]).strip(),
        "nilai": kolom_sheet,
        "generated_at": pd.Timestamp(r["Generated At"]).strftime("%Y-%m-%d %H:%M:%S") if pd.notna(r["Generated At"]) else "",
        # data untuk baris baru di sheet kalau barisnya belum ada (kunci = nama kolom di NOO_SHEET_KOLOM)
        "data": {
            **lengkap,
            "Submitted At": lengkap.get("Submitted At") or (pd.Timestamp(dibuat).strftime("%Y-%m-%d %H:%M:%S") if pd.notna(dibuat) else ""),
            "Source": lengkap.get("Source", "Store Validation"), "Submitted By": r.get("Distributor", ""),
            "Store Name": r.get("Store Name", ""), "Customer Code": r.get("Customer Code", ""),
            "City": r.get("City", ""), "Store Address": r.get("Store Address", ""),
            "Longitude": "" if pd.isna(r.get("Longitude")) else r.get("Longitude"),
            "Latitude": "" if pd.isna(r.get("Latitude")) else r.get("Latitude"),
            "Store Type": r.get("Store Type", ""),
        }}

def ubah_status_dan_simpan(df, idx_list, status_lama) -> list:
    masalah, item_sheet = [], []
    kol_jejak = _kolom_jejak()
    riwayat = (_shared.sb_baca_riwayat([(str(df.loc[i, "Customer Store Code"]).strip(), str(df.loc[i, "Customer Store Name"]).strip())
                                        for i in idx_list]) if "statushistory" in kol_jejak else {})
    for i in idx_list:
        kode = str(df.loc[i, "Customer Store Code"]).strip()
        nama = str(df.loc[i, "Customer Store Name"]).strip()
        remark = _remark_perubahan(status_lama.get(i), df.loc[i, "Store ID"], df.loc[i, "Validasi"], df.loc[i, "Store ID"])
        patch = _cap_jejak(_cap_waktu_status({"tagging": df.loc[i, "Validasi"]}, df.loc[i, "Validasi"], status_lama.get(i)),
                           remark, kol_jejak, riwayat.get((kode, nama), ""))
        if kode and nama and sb_patch_by_kode_nama(TABLE_SUBMIT_NOO, kode, nama, patch):
            item_sheet.append(_item_sheet(df, i, kode, nama, remark))
            continue
        df.loc[i, "Validasi"] = status_lama.get(i, STATUS_REVIEW)
        masalah.append(f"{kode or '(empty code)'}: {st.session_state.get('err_tagging', 'save failed')}")
    ok_sheet, err_sheet = _shared.update_generate_id_di_sheet(item_sheet)
    return masalah, ("" if ok_sheet else f"Google Sheet not updated: {err_sheet[:100]}")

@contextlib.contextmanager
def _ukur_ke(kamus, nama):
    t0 = time.perf_counter()
    try:
        yield
    finally:
        kamus[nama] = kamus.get(nama, 0) + time.perf_counter() - t0

def simpan_perubahan():
    ss = st.session_state
    df = ss.df_toko
    wsave, t_save = {}, time.perf_counter()
    kosong  = df["Store ID"].fillna("").astype(str).str.strip().isin(["","-"])
    butuh   = df["Validasi"].eq(STATUS_VALID) & kosong
    if butuh.any():
        with _ukur_ke(wsave, "Generate ID (saat Save)"):
            df.loc[butuh,"Store ID"]      = generate_store_ids(df[butuh], df)
        baru_tergenerate              = [i for i in df.index[butuh] if df.loc[i,"Store ID"] != "-"]
        df.loc[baru_tergenerate,"Generated At"] = datetime.datetime.now(ZONA_WAKTU).replace(tzinfo=None)
        ss.baris_perlu_push.update(baru_tergenerate)
    with _ukur_ke(wsave, "periksa_ulang_id (baca ulang sheet + Supabase)"):
        ganti_id = periksa_ulang_id(df)       # ID yang ternyata sudah dipakai di sheet / Supabase -> dibuat ulang

    # Toko G2G (12) sudah punya Store ID -> baris NXP/BB (17) Existing dengan Customer Store Code sama & Store ID kosong
    # (menunggu generate G2G) langsung diisi Store ID yang sama, lalu ikut tersimpan.
    if "Customer Code" in df.columns:
        _cc   = df["Customer Code"].astype(str).str.strip().str[:2]
        _kode = df["Customer Store Code"].astype(str).str.strip().str.upper()
        _sid  = df["Store ID"].astype(str).str.strip()
        _g2g  = df.index[(_cc == "12") & (df["Validasi"] == STATUS_VALID) & ~_sid.isin(["", "-", "nan", "None"]) & (_kode != "")]
        _peta = {}
        for i in _g2g:
            _peta.setdefault(_kode[i], _sid[i])
        for i in df.index[(_cc == "17") & (df["Validasi"] == "Existing") & _sid.isin(["", "-", "nan", "None"])]:
            if _kode[i] in _peta:
                df.loc[i, "Store ID"] = _peta[_kode[i]]
                ss.baris_kotor.add(i)

    baris_target = set(ss.baris_kotor) | set(ss.baris_perlu_push)
    gagal_kunci  = []
    untuk_sheet  = []     # baris yang Store ID-nya di-generate -> disalin ke Google Sheet (kolom Generate ID + generated_at)
    # Kondisi SEBELUM Save (dibaca dari Supabase, bukan layar) -> dasar jejak perubahan Remark_status / Remark_ID / Remark_at.
    # Bolak-balik sebelum Save tidak dianggap perubahan. Kalau gagal membaca, jejak dilewati (data tetap tersimpan).
    with _ukur_ke(wsave, "Supabase baca status sebelum (sb_baca_status_id)"):
        sebelum = _shared.sb_baca_status_id([(str(df.loc[i,"Customer Store Code"]).strip(), str(df.loc[i,"Customer Store Name"]).strip())
                                             for i in baris_target]) or {}
    kol_jejak = _kolom_jejak()       # kolom jejak (siapa / kapan / riwayat) di Supabase, bila sudah dibuat
    riwayat = (_shared.sb_baca_riwayat([(str(df.loc[i,"Customer Store Code"]).strip(), str(df.loc[i,"Customer Store Name"]).strip())
                                        for i in baris_target]) if "statushistory" in kol_jejak else {})
    t_loop = time.perf_counter()
    for idx in baris_target:
        kode  = str(df.loc[idx,"Customer Store Code"]).strip()
        nama  = str(df.loc[idx,"Customer Store Name"]).strip()
        if not kode or not nama:
            continue
        tagging = str(df.loc[idx,"Validasi"]).strip()
        patch   = {"tagging": tagging}
        patch.update(_patch_kolom_edit(df.loc[idx]))     # City, Address, Long/Lat, Store Type, Store Name
        _lama_sb = sebelum.get((kode, nama))
        if _lama_sb is not None:
            _cap_waktu_status(patch, tagging, _lama_sb[0])   # waktu DMS Done / Basis Done (SLA), bila kolomnya ada
        if tagging == "Existing" and pd.isna(df.loc[idx,"Generated At"]):
            # Existing dari SPV Confirmation / diketik manual: Store ID diisi user -> simpan apa adanya, jangan dikosongkan
            sid_ada = str(df.loc[idx,"Store ID"]).strip()
            if not _id_kosong(sid_ada):
                patch["Store ID"] = sid_ada
            patch["generated_at"] = None
        elif tagging != STATUS_VALID and tagging not in _shared.STATUS_TERKUNCI:
            # Need Review / Existing hasil generate: tidak punya ID -> dikosongkan
            patch["generated_at"] = None; patch["Store ID"] = ""
            df.loc[idx,"Store ID"] = "-"; df.loc[idx,"Generated At"] = pd.NaT
        else:
            # Generate ID, DMS Done, Basis Done: ID dikirim apa adanya (kalau kosong, kolom Store ID tidak disentuh)
            gid = str(df.loc[idx,"Store ID"]).strip()
            if not _id_kosong(gid):
                patch["Store ID"] = gid
                if pd.notna(df.loc[idx,"Generated At"]):
                    patch["generated_at"] = _iso_wib(df.loc[idx,"Generated At"])

        lama = sebelum.get((kode, nama))
        remark = (_remark_perubahan(lama[0], lama[1], df.loc[idx,"Validasi"], df.loc[idx,"Store ID"])
                  if lama is not None else {})
        _cap_jejak(patch, remark, kol_jejak, riwayat.get((kode, nama), ""))     # siapa yang ubah / generate + riwayat

        if sb_patch_by_kode_nama(TABLE_SUBMIT_NOO, kode, nama, patch):
            ss.baris_kotor.discard(idx)
            ss.baris_perlu_push.discard(idx)
            untuk_sheet.append(_item_sheet(df, idx, kode, nama, remark))   # semua yang di-Save ikut ke sheet (edit + Generate ID + jejak)
        else:
            gagal_kunci.append(f"{kode}/{nama}")

    wsave["Supabase patch per baris"] = time.perf_counter() - t_loop
    with _ukur_ke(wsave, "Tulis ke Google Sheet (update_generate_id_di_sheet)"):
        ok_sheet, err_sheet = _shared.update_generate_id_di_sheet(untuk_sheet)   # gagal sheet tidak membatalkan simpan Supabase
    ambil_raw_noo.clear()     # download NOO membaca Store ID tersimpan dari Supabase -> segarkan setelah Save
    if not ss.baris_perlu_push:
        _shared.kunci_generate_lepas()     # semua ID sudah tersimpan -> Apps Script boleh jalan lagi

    jumlah = len(baris_target) - len(gagal_kunci)
    with _ukur_ke(wsave, "Catat riwayat (Supabase)"):
        catat_riwayat("Save changes", f"{jumlah} rows updated",
                      distributor=_distri_pertama(df, sorted(baris_target)))
    wsave["TOTAL Save changes"] = time.perf_counter() - t_save
    ss.waktu_save = wsave
    ss.tanda_tangan    = None
    ss.terakhir_update = waktu_sekarang()
    if gagal_kunci:
        detail = ss.get("err_tagging","-")
        ss.pesan_toast = f"Saved {jumlah} rows. FAILED {len(gagal_kunci)}: {', '.join(gagal_kunci)} — {detail}"
    else:
        ss.pesan_toast = f"Saved — {jumlah} rows updated" if jumlah else "No changes to save"
    if ganti_id:
        ss.pesan_toast += " | ID already used, regenerated: " + ", ".join(f"{a} → {b}" for a, b in ganti_id[:5])
    if not ok_sheet:
        ss.pesan_toast += f" | Google Sheet not updated: {err_sheet[:120]}"
        ss["sheet_err_penuh"] = err_sheet      # error lengkap, ditampilkan menetap (toast cepat hilang & terpotong)
    else:
        ss.pop("sheet_err_penuh", None)
        # toast cepat hilang: catat juga ke riwayat (Supabase) supaya kegagalan sinkron sheet bisa ditelusuri belakangan
        catat_riwayat("Sheet sync FAILED", f"{len(untuk_sheet)} rows: {err_sheet[:200]}",
                      distributor=_distri_pertama(df, sorted(baris_target)))

def selesai_impor(df, nama_file):
    ss = st.session_state
    ss.df_toko         = df
    ss.baris_kotor     = set()
    ss.halaman_data    = 1
    ss.versi_impor    += 1
    ss.tanda_tangan    = None
    ss.reset_filter    = True
    ss.halaman_aktif   = "validasi"
    ss.terakhir_update = waktu_sekarang()
    catat_riwayat("Import file", f"{nama_file} ({len(df):,} rows)",
                  distributor=_distri_pertama(df, df.index[:1]))
    ss.pesan_toast = f"Successfully imported {len(df):,} rows from {nama_file}"

def normalisasi_impor(mentah: pd.DataFrame) -> pd.DataFrame:
    df = mentah[WAJIB_ISI].copy()
    for c in ["Store Name","Customer Store Code","Customer Store Name","City","Store Address","Store Type"]:
        df[c] = df[c].fillna("").astype(str).str.strip()
    df["Longitude"] = pd.to_numeric(df["Longitude"], errors="coerce")
    df["Latitude"]  = pd.to_numeric(df["Latitude"],  errors="coerce")
    df.insert(0,"#", np.arange(1,len(df)+1))
    df["Validasi"] = STATUS_REVIEW        # Generate ID hanya lewat aksi user
    df["Remark"]   = ""
    df["_sb_id"]   = ""
    df = df[KOLOM_TAMPIL]
    df.index = pd.Index(df["#"].to_numpy(), name="_id")
    return df

def template_csv() -> bytes:
    return pd.DataFrame(columns=WAJIB_ISI).to_csv(index=False).encode("utf-8")

def terapkan_filter(df, status, distributor="All distributors", rentang=None, brand="All brands", region="All regions", ekstra=None, area="All areas"):
    m = pd.Series(True, index=df.index)
    if area != "All areas" and "Distributor" in df.columns:            # Area = kolom F sheet Distributor Mapping (lookup via nama distributor, kolom B)
        _a = {v: _shared.area_grup(v) for v in df["Distributor"].astype(str).unique()}
        m &= df["Distributor"].astype(str).map(_a) == area
    for kol, nilai in (ekstra or {}).items():        # filter tambahan (Customer Code, City, Store Type): cocok persis; None = tidak dipakai
        if not nilai:
            continue
        if kol.startswith("~"):                      # awalan "~" = pencarian teks (mengandung, tanpa peduli huruf besar/kecil)
            kol = kol[1:]
            if kol in df.columns:
                m &= df[kol].fillna("").astype(str).str.contains(str(nilai).strip(), case=False, regex=False)
        elif kol in df.columns:
            m &= df[kol].fillna("").astype(str).str.strip() == nilai
    if region != "All regions" and "Distributor" in df.columns:        # Region = kolom J sheet Distributor Mapping
        _r = {v: _shared.region_grup(v) for v in df["Distributor"].astype(str).unique()}
        m &= df["Distributor"].astype(str).map(_r) == region
    if brand != "All brands":
        if "Customer Code" in df.columns:
            awal = df["Customer Code"].astype(str).str.strip().str[:2]
        elif "Customer Store Code" in df.columns:
            awal = df["Customer Store Code"].astype(str).str.strip().str[:2]
        else:
            awal = pd.Series("", index=df.index)
        m &= awal == ("17" if brand == "NXP" else "12")
    if rentang and "Created At" in df.columns:
        tgl = ke_wib_naive(df["Created At"]).dt.normalize()
        m  &= tgl >= pd.Timestamp(rentang[0])
        if len(rentang) == 2:
            m &= tgl <= pd.Timestamp(rentang[1])
    if status != "All statuses":
        m &= df["Validasi"] == status
    if distributor != "All distributors" and "Distributor" in df.columns:
        m &= df["Distributor"].astype(str).str.strip().str.startswith(distributor.strip())
    return df[m]

def simpan_remark_tertunda(master: pd.DataFrame, hasil_edit: pd.DataFrame):
    """Remark yang baru diketik di grid (belum di-Save) dipindahkan ke master + ditandai belum tersimpan, SEBELUM tombol
    massal (DMS Done / DMS & Basis Done / Generate ID) membangun ulang grid. Tanpa ini, grid dibuat ulang dan ketikan hilang.
    Berlaku untuk semua status (Need Review, Existing, Generate ID, DMS Done, DMS & Basis Done)."""
    if "Remark" not in hasil_edit.columns:
        return
    idx = [i for i in hasil_edit.index if i in master.index]
    baru = hasil_edit.loc[idx, "Remark"].fillna("").astype(str)
    lama = master.loc[idx, "Remark"].fillna("").astype(str)
    beda = [i for i in idx if baru[i] != lama[i]]
    if beda:
        master.loc[beda, "Remark"] = baru[beda]
        st.session_state.baris_kotor.update(beda)

def terapkan_edit(master: pd.DataFrame, hasil_edit: pd.DataFrame):
    kolom_edit_valid = [c for c in KOLOM_EDIT if c in hasil_edit.columns]
    baru = hasil_edit[kolom_edit_valid]
    lama = master.loc[baru.index, kolom_edit_valid]
    beda = (baru.astype(object) != lama.astype(object)) & ~(baru.isna() & lama.isna())
    baris_berubah = beda.any(axis=1)
    id_berubah    = list(baris_berubah.index[baris_berubah])
    if not id_berubah:
        return []
    for c in kolom_edit_valid:
        master.loc[id_berubah, c] = baru.loc[id_berubah, c]
    return id_berubah

# ═════════════════════════════════════════════════════════════════════════════
# HALAMAN: STORE VALIDATION
# ═════════════════════════════════════════════════════════════════════════════

def tab_noo():
    ss = st.session_state
    tempat_kpi   = st.empty()

    # DEBUG SEMENTARA — hapus setelah ketemu sumbernya
#    st.write("DEBUG max BigQuery (IESM):", max_angka_per_prefix().get("IESK"))
#    st.write("DEBUG max Supabase (IESM):", sb_max_angka_store_id().get("IESK"))

    if ss.get("err_tagging"):
        st.error(ss.pop("err_tagging"))
    if ss.get("id_merge_err"):          # sumber ID tambahan (DATA GENERATOR / id dms) gagal dibaca
        st.warning(ss.pop("id_merge_err"))
    for _kunci, _judul, _tot in (("waktu_generate", "Generate ID", "TOTAL generate_store_ids"),
                                 ("waktu_save", "Save changes", "TOTAL Save changes")):
        if ss.get(_kunci):              # TIMER loading (sementara): rincian waktu langkah terakhir
            w = ss[_kunci]
            with st.expander(f"⏱ {_judul} timing — total {w.get(_tot, 0):.2f}s (from last run)"):
                st.table(pd.DataFrame({"Step": list(w), "Seconds": [round(v, 2) for v in w.values()]}).set_index("Step"))
    if ss.pop("reset_filter", False):
        ss.f_status = "All statuses"; ss.f_distri = "All distributors"; ss.f_brand = "All brands"; ss.f_region = "All regions"
        ss.f_cc = "All customer codes"; ss.f_city = "All cities"; ss.f_tipe = "All store types"
        ss.f_remark = "All remarks"; ss.f_sid = ss.f_sname = ss.f_ref = ss.f_addr = ""; ss.f_area = "All areas"
        ss.f_genby = "All generated by"; ss.f_confby = "All confirmed by"
        ss.pop("f_tgl_awal",None); ss.pop("f_tgl_akhir",None)

    opsi_jenis  = sorted((set(JENIS_TOKO_DEFAULT) | set(ss.df_toko["Store Type"].dropna().astype(str))) - {""})
    hari_ini = datetime.datetime.now(ZONA_WAKTU).date()
    tgl_min  = pd.to_datetime(ss.df_toko.get("Created At"), errors="coerce").min() \
        if "Created At" in ss.df_toko.columns else pd.NaT
    tgl_awal = hari_ini if pd.isna(tgl_min) else tgl_min.date()

    # Filter mana saja yang tampil diatur lewat "More Filters"; filter yang disembunyikan kembali ke nilai awalnya (tidak dipakai)
    muat_pref_filter()          # pilihan More Filters terakhir akun ini (sekali per login)
    vis = ss.setdefault("noo_filter_vis", {k: (k in NOO_FILTER_AWAL) for k, _ in NOO_FILTER_DAFTAR})
    for _k, _key, _nilai in (("region", "f_region", "All regions"), ("distri", "f_distri", "All distributors"),
                             ("brand", "f_brand", "All brands"), ("status", "f_status", "All statuses"),
                             ("cc", "f_cc", "All customer codes"), ("city", "f_city", "All cities"),
                             ("tipe", "f_tipe", "All store types"), ("remark", "f_remark", "All remarks"), ("sid", "f_sid", ""),
                             ("sname", "f_sname", ""), ("ref", "f_ref", ""), ("addr", "f_addr", ""), ("area", "f_area", "All areas"),
                             ("genby", "f_genby", "All generated by"), ("confby", "f_confby", "All confirmed by")):
        if not vis.get(_k):
            ss[_key] = _nilai
    if not vis.get("dari"):
        ss.pop("f_tgl_awal", None)
    if not vis.get("sampai"):
        ss.pop("f_tgl_akhir", None)
    _uniq = lambda kol: sorted({x for x in ss.df_toko[kol].fillna("").astype(str).str.strip() if x}) if kol in ss.df_toko.columns else []
    daftar_distri = ["All distributors"] + [d for d in daftar_distributor()      # hanya distributor Active
                                             if ss.get("f_region", "All regions") == "All regions"
                                             or _shared.region_grup(d) == ss.get("f_region")]
    if ss.get("f_area", "All areas") not in ["All areas"] + _shared.daftar_area():
        ss["f_area"] = "All areas"
    if ss.get("f_distri") not in daftar_distri:
        ss["f_distri"] = "All distributors"       # distributor terpilih tidak ada di Region ini
    opsi_cc, opsi_city, opsi_tipe = ["All customer codes"] + _uniq("Customer Code"), ["All cities"] + _uniq("City"), ["All store types"] + _uniq("Store Type")
    opsi_remark = ["All remarks"] + _uniq("Remark")
    # Generated By / Confirmed By: dibaca dari kolom jejak INPUT_NOO (generated_by / spv_confirmed_by), dicocokkan lewat
    # Customer Store Code + Customer Store Name (sama seperti kolom di grid).
    _jj = {}
    for _r in (ambil_raw_noo() or []):
        _pr = {re.sub(r"[^a-z0-9]", "", str(k).lower()): v for k, v in _r.items()}
        _jj[(str(_pr.get("customerstorecode", "")).strip().upper(), str(_pr.get("customerstorename", "")).strip())] = (
            str(_pr.get("generatedby") or "").strip(), str(_pr.get("spvconfirmedby") or "").strip())
    opsi_genby = ["All generated by"] + sorted({g for g, _ in _jj.values() if g})
    opsi_confby = ["All confirmed by"] + sorted({c for _, c in _jj.values() if c})
    for _key, _opsi, _nilai in (("f_cc", opsi_cc, "All customer codes"), ("f_city", opsi_city, "All cities"), ("f_tipe", opsi_tipe, "All store types"),
                                ("f_remark", opsi_remark, "All remarks"), ("f_genby", opsi_genby, "All generated by"),
                                ("f_confby", opsi_confby, "All confirmed by")):
        if ss.get(_key) not in _opsi:
            ss[_key] = _nilai
    _w = {
        "dari":   lambda c: c.date_input("Date from", value=tgl_awal, key="f_tgl_awal", format="YYYY-MM-DD", on_change=reset_halaman_data),
        "sampai": lambda c: c.date_input("Date to", value=hari_ini, key="f_tgl_akhir", format="YYYY-MM-DD", on_change=reset_halaman_data),
        # Region (Region 1..5) = kolom J sheet Distributor Mapping; menyaring tabel dan pilihan Distributor
        "region": lambda c: c.selectbox("Region", ["All regions"] + _shared.daftar_region(), key="f_region", on_change=reset_halaman_data),
        "area":   lambda c: c.selectbox("Area", ["All areas"] + _shared.daftar_area(), key="f_area", on_change=reset_halaman_data),
        "addr":   lambda c: c.text_input("Address", key="f_addr", placeholder="Search address...", on_change=reset_halaman_data),
        "distri": lambda c: c.selectbox("Distributor", daftar_distri, key="f_distri", on_change=reset_halaman_data),
        "brand":  lambda c: c.selectbox("Brand", ["All brands", "NXP", "G2G"], key="f_brand", on_change=reset_halaman_data),
        "status": lambda c: c.selectbox("Status", ["All statuses"] + KOLOM_VALIDASI, key="f_status", on_change=reset_halaman_data),
        "cc":     lambda c: c.selectbox("Customer Code", opsi_cc, key="f_cc", on_change=reset_halaman_data),
        "city":   lambda c: c.selectbox("City", opsi_city, key="f_city", on_change=reset_halaman_data),
        "tipe":   lambda c: c.selectbox("Store Type", opsi_tipe, key="f_tipe", on_change=reset_halaman_data),
        # filter teks (mengandung, tanpa peduli huruf besar/kecil); tekan Enter untuk menerapkan
        "remark": lambda c: c.selectbox("Remark", opsi_remark, key="f_remark", on_change=reset_halaman_data),
        "genby":  lambda c: c.selectbox("Generated By", opsi_genby, key="f_genby", on_change=reset_halaman_data),
        "confby": lambda c: c.selectbox("Confirmed By", opsi_confby, key="f_confby", on_change=reset_halaman_data),
        "sid":    lambda c: c.text_input("Store ID", key="f_sid", placeholder="Search Store ID...", on_change=reset_halaman_data),
        "sname":  lambda c: c.text_input("Store Name", key="f_sname", placeholder="Search store name...", on_change=reset_halaman_data),
        "ref":    lambda c: c.text_input("Reference ID", key="f_ref", placeholder="Customer Store Code...", on_change=reset_halaman_data),
    }
    _tampil = [k for k, _ in NOO_FILTER_DAFTAR if vis.get(k)]
    _per = 7        # 7 filter per baris (default: Date from/to, Region, Distributor, Brand, Status, Area -> satu baris)
    _baris = [_tampil[i:i + _per] for i in range(0, len(_tampil), _per)] or [[]]
    _lebar = {**LEBAR_FILTER, "distri": 1.9}      # Distributor sedikit lebih lebar, tapi tetap ringkas supaya Area muat satu baris
    for i, chunk in enumerate(_baris):
        terakhir = i == len(_baris) - 1
        cols = st.columns([_lebar.get(k, 1) for k in chunk] + [1] * (_per - len(chunk)) + [1.1], vertical_alignment="bottom")
        for c, k in zip(cols, chunk):
            _w[k](c)
        if terakhir:
            with cols[_per]:
                link_more_filters("noo_filter_vis", NOO_FILTER_DAFTAR, NOO_FILTER_AWAL, "noo_vis", "noo_more_btn")
    tgl_dari   = ss.get("f_tgl_awal", tgl_awal)
    tgl_sampai = ss.get("f_tgl_akhir", hari_ini)
    if tgl_dari > tgl_sampai:
        st.warning("Start date is later than end date, range reversed automatically.")
    rentang = (min(tgl_dari,tgl_sampai), max(tgl_dari,tgl_sampai))
    region_nilai, distributor, brand, status = (ss.get("f_region", "All regions"), ss.get("f_distri", "All distributors"),
                                                ss.get("f_brand", "All brands"), ss.get("f_status", "All statuses"))
    ekstra = {"Customer Code":  None if ss.get("f_cc", "All customer codes") == "All customer codes" else ss.f_cc,
              "City":           None if ss.get("f_city", "All cities") == "All cities" else ss.f_city,
              "Store Type":     None if ss.get("f_tipe", "All store types") == "All store types" else ss.f_tipe,
              "Remark":         None if ss.get("f_remark", "All remarks") == "All remarks" else ss.f_remark,
              "~Store ID":            (ss.get("f_sid") or "").strip() or None,
              "~Store Name":          (ss.get("f_sname") or "").strip() or None,
              "~Store Address":       (ss.get("f_addr") or "").strip() or None,
              "~Customer Store Code": (ss.get("f_ref") or "").strip() or None}      # Reference ID = Customer Store Code
    with st.container(key="noo_toolbar"):
        b1, b2, b3, b4, info = st.columns([1, 1.4, 1.3, 1.5, 4.8], gap="small", vertical_alignment="center")
        b1.button(":material/refresh: Refresh", width="stretch", key="tombol_refresh", on_click=refresh_data_toko,
                  help="Reload data from Supabase. Unsaved changes will be lost.")
        tempat_unduh = b2.empty()      # diisi setelah hasil filter dihitung
        b3.button("Save changes", type="primary", width="stretch", key="tombol_simpan",
                  on_click=simpan_perubahan)
        opsi_ukuran = [10, 15, 25, 50, 100, 200]
        b4.selectbox("Rows per page", opsi_ukuran,
                     index=opsi_ukuran.index(ss.ukuran_halaman) if ss.ukuran_halaman in opsi_ukuran else 1,
                     format_func=lambda v: f"{v} rows / page", key="atur_ukuran_halaman",
                     on_change=_callback_ukuran_halaman, label_visibility="collapsed")
        info.markdown(f'<div class="teks-showing">{len(ss.baris_kotor)} rows unsaved</div>'
                      if ss.baris_kotor else "", unsafe_allow_html=True)

    _f_gen, _f_conf = ss.get("f_genby", "All generated by"), ss.get("f_confby", "All confirmed by")
    _df_src = ss.df_toko
    if _f_gen != "All generated by" or _f_conf != "All confirmed by":
        _kk = [(str(c).strip().upper(), str(n).strip())
               for c, n in zip(_df_src["Customer Store Code"], _df_src["Customer Store Name"])]
        _df_src = _df_src.assign(**{"Generated By": [(_jj.get(k) or ("", ""))[0] for k in _kk],
                                    "Confirmed By": [(_jj.get(k) or ("", ""))[1] for k in _kk]})
        if _f_gen != "All generated by":
            ekstra["Generated By"] = _f_gen
        if _f_conf != "All confirmed by":
            ekstra["Confirmed By"] = _f_conf
    area_nilai = ss.get("f_area", "All areas")
    hasil_filter = terapkan_filter(_df_src, status, distributor, tuple(rentang), brand, region_nilai, ekstra, area_nilai)
    # Kartu KPI mengikuti filter Region / Distributor / Brand / Tanggal (kecuali filter Status, supaya angka per status tetap utuh)
    def _df_kpi():
        return terapkan_filter(_df_src, "All statuses", distributor, tuple(rentang), brand, region_nilai, ekstra, area_nilai)
    total_filter = len(hasil_filter)

    ukuran       = ss.ukuran_halaman
    total_halaman = max(1, math.ceil(total_filter / ukuran))
    ss.halaman_data = max(1, min(ss.halaman_data, total_halaman))
    mulai = (ss.halaman_data - 1) * ukuran
    akhir = min(mulai + ukuran, total_filter)

    tanda = (status, distributor, brand, region_nilai, area_nilai, tuple(rentang), tuple(ekstra.values()), ss.halaman_data, ukuran, ss.versi_impor)
    # Baris yang baru di-Generate ID / diubah statusnya tapi belum di-Save tidak lagi cocok filter (mis. Status = Need Review),
    # namun harus TETAP tampil sampai Save changes. Jadi jangan berhenti di "No stores match" selama snapshot masih hidup.
    snapshot_hidup = (ss.snapshot is not None and ss.tanda_tangan == tanda and len(ss.snapshot) > 0
                      and ss.snapshot.index.isin(ss.df_toko.index).all())
    if total_filter == 0 and not snapshot_hidup:
        with tempat_unduh.container():
            st.download_button(":material/download: Download NOO", b"", "hasil_noo.xlsx",
                               "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                               disabled=True, width="stretch", key="unduh_noo_validasi")
        tempat_kpi.markdown(komponen.html_kpi_validasi(_df_kpi()), unsafe_allow_html=True)
        st.info("No stores match the filter.")
        return

    # snapshot lama yang barisnya sudah tidak ada di df_toko (data dimuat ulang / baris dihapus di sesi lain) -> bangun ulang
    if ss.snapshot is not None and not ss.snapshot.index.isin(ss.df_toko.index).all():
        ss.snapshot = None
    if ss.tanda_tangan != tanda or ss.snapshot is None:
        ss.snapshot        = hasil_filter.iloc[mulai:akhir][KOLOM_TAMPIL].copy()
        ss.snapshot["Pilih"] = False
        ss.tanda_tangan    = tanda
        ss.kunci_editor   += 1

    c_select_all, c_generate, c_review, c_dms, c_basis, c_hapus, _ = st.columns([1.3,0.95,1.05,0.85,1.1,0.8,4.25], gap="small", vertical_alignment="center")
    with c_select_all:
        select_all = st.checkbox("Select All", key=f"select_all_{ss.kunci_editor}")
        ss.snapshot["Pilih"] = select_all
        ss.tampilan_kunci    = None
    with c_generate:
        tombol_generate = st.button("Generate ID", type="primary", key="tombol_generate_bulk", width="stretch")
    with c_review:
        tombol_review = st.button("Need Review", type="primary", key="tombol_review_bulk", width="stretch")
    # Tombol DMS Done / DMS & Basis Done: aktif/nonaktifnya bergantung pada baris yang dicentang (hasil grid, dihitung di bawah),
    # jadi tempatnya disiapkan dulu dan tombolnya digambar setelah grid.
    tempat_dms, tempat_basis = c_dms.empty(), c_basis.empty()
    with c_hapus:
        tombol_hapus = st.button(":material/delete: Delete", type="primary", key="tombol_hapus_noo", width="stretch")

    # Tabel = custom component (noo_grid.py): dropdown Validation berwarna + Store ID jelas bisa/tidak diedit
    # >>> EDIT LETAK KOLOM STORE VALIDATION DI SINI <<<
    # Urutan kolom di layar = urutan baris dict(...) di list ini (atas = paling kiri).
    # Mau pindah kolom (mis. Remark): potong barisnya, tempel di posisi lain.
    kolom_grid = [
        dict(name="#",                   label="#",                   kind="index",   width=50),
        dict(name="Pilih",               label="Select",              kind="check",   width=60),
        dict(name="Remark",              label="Remark",              kind="text",    width=220, free=True),   # tetap bisa diedit walau DMS Done / DMS & Basis Done
        dict(name="Validasi",            label="Validation",          kind="status",  width=150, options=KOLOM_VALIDASI,
             help="Click to change status"),
        dict(name="SPV Confirmation",    label="SPV Confirmation",    kind="ro",      width=150,
             warna={"Confirmed": "background-color:#d3f9d8;color:#1b5e20;font-weight:600",
                    "Not yet":   "background-color:#fee2e2;color:#b91c1c;font-weight:600"},
             help="Confirmed = SPV / RSA / BD Support sudah mengonfirmasi outlet ini di SPV Confirmation (NOO / Existing)."),
        dict(name="Store ID",            label="Store ID (Existing: Editable)", kind="storeid", width=210,
             help="Type the Store ID here only when Validation = Existing. Otherwise it is generated automatically."),
        dict(name="Distributor",         label="Distributor",         kind="ro",      width=230),
        dict(name="Store Name",          label="Store Name",          kind="text",    width=180),
        dict(name="Customer Code",       label="Customer Code",       kind="ro",      width=150),
        dict(name="Customer Store Code", label="Customer Store Code", kind="text",    width=190),
        dict(name="Customer Store Name", label="Customer Store Name", kind="ro",      width=180),
        dict(name="City",                label="City",                kind="select",  width=150, options=[""] + CITY),
        dict(name="Store Address",       label="Store Address",       kind="text",    width=200, free=True),   # tetap bisa diedit di semua status (termasuk DMS Done / DMS & Basis Done)
        dict(name="Longitude",           label="Longitude",           kind="number",  width=110),
        dict(name="Latitude",            label="Latitude",            kind="number",  width=110),
        dict(name="Store Type",          label="Store Type",          kind="select",  width=140, options=opsi_jenis),
        dict(name="Created At",          label="Created At",          kind="ro",      width=150),
        dict(name="Generated At",        label="Generated At",        kind="ro",      width=150),
    ]
    tempat_hapus = st.empty()      # pernyataan konfirmasi hapus ditaruh DI ATAS tabel (sama seperti SKU Mapping)
    warna_css = {k: v for k, v in WARNA_VALIDASI.items()}
    # Customer Store Name ditampilkan = Store Name (bukan nama distributor). Hanya tampilan: nilai asli di df_toko
    # tetap dipakai sbg kunci Supabase (Customer Store Code + Customer Store Name), jadi dikembalikan setelah render.
    tampil_grid = ss.snapshot.copy()
    # Kolom SPV Confirmation (hanya tampilan, tidak disimpan): dari kolom spv_confirmed di INPUT_NOO, dicocokkan lewat
    # Customer Store Code + Customer Store Name asli. "-" = kolom spv_confirmed belum ada di tabel.
    _spv_ada, _spv_peta = False, {}
    _jejak_ada, _jejak_peta = set(), {}      # kolom jejak yang sudah ada di Supabase (generated_by, last_change_by/at, spv_confirmed_by)
    for _r in (ambil_raw_noo() or []):
        _pr = {re.sub(r"[^a-z0-9]", "", str(k).lower()): v for k, v in _r.items()}
        _spv_ada = _spv_ada or ("spvconfirmed" in _pr)
        _jejak_ada |= {n for n in ("generatedby", "lastchangeby", "lastchangeat", "spvconfirmedby") if n in _pr}
        _jejak_peta[(str(_pr.get("customerstorecode", "")).strip().upper(), str(_pr.get("customerstorename", "")).strip())] = (
            str(_pr.get("generatedby") or "").strip(), str(_pr.get("lastchangeby") or "").strip(),
            str(_pr.get("lastchangeat") or "")[:16].replace("T", " "), str(_pr.get("spvconfirmedby") or "").strip())
        _spv_peta[(str(_pr.get("customerstorecode", "")).strip().upper(), str(_pr.get("customerstorename", "")).strip())] =             str(_pr.get("spvconfirmed", "")).strip().lower() in ("true", "t", "1", "yes")
    # Validation selain Need Review / Existing (Generate ID, DMS Done, DMS & Basis Done) = outlet sudah lewat tahap konfirmasi
    # -> otomatis tampil Confirmed, walau spv_confirmed di INPUT_NOO belum True. Existing / Need Review tetap ikut spv_confirmed.
    _tahap_konfirmasi = (STATUS_REVIEW, "Existing")
    tampil_grid["SPV Confirmation"] = [
        ("-" if not _spv_ada
         else "Confirmed" if (str(v).strip() not in _tahap_konfirmasi
                              or _spv_peta.get((str(c).strip().upper(), str(n).strip())))
         else "Not yet")
        for c, n, v in zip(ss.snapshot["Customer Store Code"], ss.snapshot["Customer Store Name"], ss.snapshot["Validasi"])]
    if _jejak_ada:       # siapa yang men-generate ID / mengonfirmasi / mengubah terakhir (hanya tampilan; sumber: kolom jejak di INPUT_NOO)
        _kj = [(str(c).strip().upper(), str(n).strip())
               for c, n in zip(ss.snapshot["Customer Store Code"], ss.snapshot["Customer Store Name"])]
        for _norm_kol, _nama_kol, _pos, _lebar in (("spvconfirmedby", "Confirmed By", 3, 160), ("generatedby", "Generated By", 0, 150),
                                                   ("lastchangeby", "Last Change By", 1, 170), ("lastchangeat", "Last Change At", 2, 150)):
            if _norm_kol not in _jejak_ada:
                continue
            tampil_grid[_nama_kol] = [(_jejak_peta.get(k) or ("", "", "", ""))[_pos] or "-" for k in _kj]
            _kol_baru = dict(name=_nama_kol, label=_nama_kol, kind="ro", width=_lebar)
            if _nama_kol == "Confirmed By":     # tepat di samping SPV Confirmation
                _pos_spv = next((n for n, c in enumerate(kolom_grid) if c["name"] == "SPV Confirmation"), len(kolom_grid) - 1)
                kolom_grid.insert(_pos_spv + 1, _kol_baru)
            else:
                kolom_grid.append(_kol_baru)
    tampil_grid["Customer Store Name"] = tampil_grid["Store Name"]
    hasil_edit = noo_grid(tampil_grid, kolom_grid, key=f"noo_grid_{ss.kunci_editor}",
                          select_all=select_all, warna=warna_css, terkunci=_shared.STATUS_TERKUNCI)
    hasil_edit["Customer Store Name"] = ss.snapshot["Customer Store Name"]

    # ── Tombol DMS Done / DMS & Basis Done ─────────────────────────────────────────────
    # NONAKTIF secara default. Aktif HANYA jika semua baris yang dicentang, menurut data yang DIBACA ULANG dari Supabase
    # (bukan session_state), sudah berstatus Generate ID DAN sudah punya Store ID. Artinya: sudah ter-generate + sudah tersimpan.
    # Klik -> hanya status yang berubah (Store ID tidak disentuh), langsung disimpan ke Supabase, lalu tabel di-refresh.
    pilih_idx = [i for i in hasil_edit.index[hasil_edit["Pilih"] == True].tolist() if i in ss.df_toko.index]
    pasangan_pilih = tuple((str(ss.df_toko.loc[i, "Customer Store Code"]).strip(),
                            str(ss.df_toko.loc[i, "Customer Store Name"]).strip()) for i in pilih_idx)
    # status asal yang boleh: DMS Done <- Generate ID / Existing; DMS & Basis Done <- Generate ID / Existing / DMS Done
    _BOLEH_DMS   = (STATUS_VALID, "Existing")
    _BOLEH_BASIS = (STATUS_VALID, "Existing", _shared.STATUS_DMS)
    aktif_dms, aktif_basis, tombol_info = False, False, "Tick rows that are already Generate ID / Existing and saved."
    if pasangan_pilih:
        status_sb = _shared.sb_baca_status_id_singkat(pasangan_pilih)
        if status_sb is None:
            tombol_info = "Could not read Supabase to verify. Try again."
        else:
            _ada_id = lambda p: not _id_kosong(status_sb.get(p, ("", ""))[1])
            aktif_dms   = all(status_sb.get(p, ("", ""))[0] in _BOLEH_DMS and _ada_id(p) for p in pasangan_pilih)
            # bulk: cukup ada SATU baris yang memenuhi syarat; baris lain dilewati saat klik (lihat siap_idx di bawah)
            aktif_basis = any(status_sb.get(p, ("", ""))[0] in _BOLEH_BASIS and _ada_id(p) for p in pasangan_pilih)
            tombol_info = "" if aktif_dms else "DMS Done: only rows saved as Generate ID / Existing with a Store ID can be marked."
    klik_dms   = tempat_dms.button("DMS Done", type="primary", key="tombol_dms_done", width="stretch",
                                   disabled=not aktif_dms, help=tombol_info or None)
    klik_basis = tempat_basis.button("DMS & Basis Done", type="primary", key="tombol_basis_done", width="stretch",
                                     disabled=not aktif_basis,
                                     help=None if aktif_basis else "Tick at least one row saved as Generate ID / Existing / DMS Done with a Store ID. Other ticked rows are skipped.")
    if klik_dms or klik_basis:
        simpan_remark_tertunda(ss.df_toko, hasil_edit)       # remark yang baru diketik jangan hilang saat grid dibangun ulang
        status_baru = _shared.STATUS_DMS if klik_dms else _shared.STATUS_BASIS
        _STATUS_BOLEH_DMS = _BOLEH_DMS if klik_dms else _BOLEH_BASIS
        segar = _shared.sb_baca_status_id(pasangan_pilih)         # verifikasi ULANG saat klik, tanpa cache
        if segar is None:
            ss.pesan_toast = "Could not verify with Supabase — status not changed."
            ss.pesan_toast_icon = ":material/warning:"
        else:
            df = ss.df_toko
            siap_idx = [i for i, p in zip(pilih_idx, pasangan_pilih)
                        if segar.get(p, ("", ""))[0] in _STATUS_BOLEH_DMS and not _id_kosong(segar.get(p, ("", ""))[1])]
            status_lama = {i: df.loc[i, "Validasi"] for i in siap_idx}
            for i in siap_idx:
                df.loc[i, "Validasi"] = status_baru
            masalah, _info_sheet = ubah_status_dan_simpan(df, siap_idx, status_lama)
            n_lewat = len(pilih_idx) - len(siap_idx)
            ss.pesan_toast = (f"{len(siap_idx) - len(masalah)} row(s) set to {status_baru}"
                              + (f" | {n_lewat} skipped (not Generate ID / Existing in Supabase)" if n_lewat else "")
                              + (f" | {len(masalah)} NOT saved, reverted: {'; '.join(masalah[:2])}" if masalah else ""))
            ss.pesan_toast_icon = ":material/warning:" if (n_lewat or masalah) else ":material/check_circle:"
            ambil_raw_noo.clear()
        ss.snapshot = ss.df_toko.loc[ss.snapshot.index, KOLOM_TAMPIL].copy(); ss.kunci_editor += 1
        st.rerun()

    # Download: baris yang dicentang (kolom Select) saja; kalau tidak ada yang dicentang -> semua hasil filter
    dipilih_unduh = hasil_edit.index[hasil_edit["Pilih"] == True]
    sumber_unduh  = (hasil_filter.loc[hasil_filter.index.intersection(dipilih_unduh)]
                     if len(dipilih_unduh) else hasil_filter)
    data_unduh = bangun_download_noo(sumber_unduh)
    n_pilih_unduh = len(dipilih_unduh)
    with tempat_unduh.container():
        st.download_button(f":material/download: Download NOO{f' ({n_pilih_unduh})' if n_pilih_unduh else ''}",
                           _excel_cache(data_unduh), nama_file_unduh("hasil_noo", [
                               None if brand == "All brands" else brand,
                               None if status == "All statuses" else status,
                               None if region_nilai == "All regions" else region_nilai,
                               None if distributor == "All distributors" else distributor,
                               "by_select" if n_pilih_unduh else None]),
                           "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                           disabled=data_unduh.empty, width="stretch", key="unduh_noo_validasi")

    # Hapus baris NOO terpilih (dengan konfirmasi)
    if tombol_hapus:
        dipilih_hapus = hasil_edit[hasil_edit["Pilih"] == True].index.tolist()
        if not dipilih_hapus:
            st.warning("No rows selected.")
        else:
            ss.noo_hapus_antri = dipilih_hapus
    with tempat_hapus.container():
        if pesan_err := ss.pop("noo_hapus_error", None):
            st.error(pesan_err)
        if ss.get("noo_hapus_antri"):
            antri = [i for i in ss.noo_hapus_antri if i in ss.df_toko.index]
            st.warning(f"Permanently delete {len(antri)} NOO row(s) from Supabase? This cannot be undone.")
            k_ya, k_batal, _ = st.columns([1.3, 1, 7], gap="xxsmall")
            if k_batal.button("Cancel", key="noo_hapus_batal", width="stretch"):
                ss.noo_hapus_antri = None
                st.rerun()
            if k_ya.button("Yes, delete", type="primary", key="noo_hapus_ya", width="stretch"):
                df = ss.df_toko
                terhapus, gagal, ditolak_policy, nol_baris = [], [], False, []
                for i in antri:
                    kode = str(df.loc[i, "Customer Store Code"]).strip()
                    nama = str(df.loc[i, "Customer Store Name"]).strip()
                    n, err = sb_delete(TABLE_SUBMIT_NOO, {"Customer Store Code": kode, "Customer Store Name": nama})
                    if n > 0:
                        terhapus.append(i)
                    else:
                        gagal.append(err or "denied")
                        if not err:
                            ditolak_policy = True
                            nol_baris.append((kode, nama))
                # 0 baris terhapus tanpa error HTTP: bisa karena policy RLS menolak, atau barisnya memang tidak ada
                # (kode/nama beda). Cek ulang (baca saja) supaya pesan error-nya menunjuk penyebab yang benar.
                detail_nol = ""
                if nol_baris:
                    ada = _shared.sb_baca_status_id(nol_baris)
                    if ada is None:
                        detail_nol = " (could not re-check the rows)"
                    else:
                        ketemu = {f"{k} [status: {ada[(k, n)][0] or '-'}]" for k, n in nol_baris if (k, n) in ada}
                        hilang = [k for k, n in nol_baris if (k, n) not in ada]
                        if ketemu:
                            detail_nol += " Rows exist but were NOT deleted (blocked by Supabase): " + ", ".join(sorted(ketemu)[:5]) + "."
                        if hilang:
                            detail_nol += " Not found in Supabase (code/name differ): " + ", ".join(hilang[:5]) + "."
                    ditolak_policy = bool(nol_baris) and (ada is None or any((k, n) in ada for k, n in nol_baris))
                err_sheet = ""
                if terhapus:
                    # ikut hapus baris yang sama di Google Sheet (gagal sheet tidak membatalkan delete Supabase)
                    ok_sheet, err_sheet = _shared.hapus_noo_di_sheet([
                        {"kode": str(df.loc[i, "Customer Store Code"]).strip(),
                         "nama": str(df.loc[i, "Customer Store Name"]).strip()} for i in terhapus])
                    distri_hapus = _distri_pertama(df, terhapus)     # ambil SEBELUM baris di-drop
                    ss.df_toko = df.drop(index=terhapus)
                    ss.baris_kotor -= set(terhapus)
                    ss.baris_perlu_push -= set(terhapus)
                    ambil_raw_noo.clear()
                    catat_riwayat("Delete NOO", f"{len(terhapus)} rows", distributor=distri_hapus)
                ss.noo_hapus_antri = None
                ss.tanda_tangan = None; ss.snapshot = None
                ss.terakhir_update = waktu_sekarang()
                ss.pesan_toast = (f"{len(terhapus)} row(s) deleted"
                                  + (f" | {len(gagal)} failed" if gagal else "")
                                  + (f" | Google Sheet not updated: {err_sheet[:400]}" if err_sheet else ""))
                if ditolak_policy:
                    ss.noo_hapus_error = ("Supabase accepted the request but deleted 0 rows: the DELETE policy (RLS) on INPUT_NOO "
                                          "does not allow deleting these rows with this API key." + detail_nol)
                elif nol_baris:
                    ss.noo_hapus_error = "Delete failed:" + detail_nol
                elif gagal:
                    ss.noo_hapus_error = "Delete failed: " + "; ".join(gagal[:3])
                st.rerun()

    # Bulk Generate ID
    if tombol_generate:
        simpan_remark_tertunda(ss.df_toko, hasil_edit)       # remark yang baru diketik jangan hilang saat grid dibangun ulang
        baris_dipilih = hasil_edit[hasil_edit["Pilih"] == True].index.tolist()
        # baris berstatus final (DMS Done / DMS & Basis Done) terkunci -> dilewati
        baris_final = [i for i in baris_dipilih if ss.df_toko.loc[i, "Validasi"] in _shared.STATUS_TERKUNCI]
        if baris_final:
            baris_dipilih = [i for i in baris_dipilih if i not in baris_final]
            st.warning(f"{len(baris_final)} locked row(s) skipped (status already DMS Done / DMS & Basis Done).")
        if not baris_dipilih:
            if not baris_final:
                st.warning("No rows selected.")
        else:
            df = ss.df_toko
            for idx in baris_dipilih:
                if df.loc[idx,"Validasi"] == "Existing":          # Existing -> Generate ID: buang Store ID lama
                    df.loc[idx,"Store ID"] = "-"; df.loc[idx,"Generated At"] = pd.NaT
                df.loc[idx,"Validasi"]      = STATUS_VALID
                hasil_edit.loc[idx,"Validasi"] = STATUS_VALID
            store_kosong = df.loc[baris_dipilih,"Store ID"].fillna("").astype(str).str.strip().isin(["","-"])
            perlu_generate = [i for i in baris_dipilih if store_kosong.loc[i]]
            baru_generate  = []
            for i in perlu_generate:
                kode  = str(df.loc[i,"Customer Store Code"]).strip()
                nama  = str(df.loc[i,"Customer Store Name"]).strip()
                cocok = df[
                    (df["Customer Store Code"].astype(str).str.strip() == kode) &
                    (df["Customer Store Name"].astype(str).str.strip() == nama) &
                    (~df["Store ID"].fillna("").astype(str).str.strip().isin(["","-"]))
                ]
                if not cocok.empty:
                    df.loc[i,"Store ID"]      = str(cocok.iloc[0]["Store ID"]).strip()
                    df.loc[i,"Generated At"]  = cocok.iloc[0]["Generated At"]
                else:
                    baru_generate.append(i)
            if baru_generate:
                df.loc[baru_generate,"Store ID"]     = generate_store_ids(df.loc[baru_generate], df, kolom_target="Store ID")
                df.loc[baru_generate,"Generated At"] = datetime.datetime.now(ZONA_WAKTU).replace(tzinfo=None)
            gagal_prefix = [i for i in baris_dipilih if df.loc[i,"Store ID"] in ("","-",None)]
            # Tidak langsung push ke Supabase: hanya ditandai belum tersimpan (ID sementara, berurutan).
            # Baru tersimpan lewat "Save changes"; kalau tidak, hilang saat Refresh / reload.
            berhasil_idx = [i for i in baris_dipilih if i not in gagal_prefix]
            ss.baris_kotor.update(berhasil_idx)
            ss.baris_perlu_push.update(berhasil_idx)
            # rapikan nomor ID sementara per prefix sesuai urutan baris di tabel
            for prefix in {str(df.loc[i,"Store ID"]).strip()[:PANJANG_PREFIX] for i in berhasil_idx}:
                id_geser = resequence_prefix(df, prefix)
                ss.baris_kotor.update(id_geser); ss.baris_perlu_push.update(id_geser)
            for i in gagal_prefix:                      # gagal generate -> kembalikan status semula
                df.loc[i,"Validasi"] = STATUS_REVIEW
                ss.baris_kotor.discard(i); ss.baris_perlu_push.discard(i)
            berhasil = len(berhasil_idx)
            pesan = f"{berhasil} rows generated — click Save changes to save to Supabase"
            if ss.get("kunci_err"):
                pesan += f" | {ss.kunci_err}"
            if gagal_prefix:
                distri_gagal = sorted({str(df.loc[i,"Distributor"]) or "(empty)" for i in gagal_prefix})
                pesan += f" | {len(gagal_prefix)} failed (prefix not found: {', '.join(distri_gagal)})"
            # Snapshot TIDAK dibuang: baris tetap tampil (walau tidak lagi cocok filter) sampai Save changes.
            ss.snapshot = ss.df_toko.loc[ss.snapshot.index, KOLOM_TAMPIL].copy()
            ss.snapshot["Pilih"] = False
            ss.kunci_editor += 1
            ss.terakhir_update = waktu_sekarang()
            ss.pesan_toast = pesan
            st.rerun()

    # Store ID hanya boleh diketik manual kalau Validation = Existing; selain itu edit dibatalkan
    manual_sid, ditolak_sid = set(), False
    if "Store ID" in hasil_edit.columns:
        _norm = lambda s: s.fillna("").astype(str).str.strip().replace("-", "")
        lama_sid = _norm(ss.df_toko.loc[hasil_edit.index, "Store ID"])
        baru_sid = _norm(hasil_edit["Store ID"])
        for i in hasil_edit.index[baru_sid != lama_sid]:
            if str(hasil_edit.loc[i, "Validasi"]).strip() == "Existing":
                manual_sid.add(i)
            else:
                hasil_edit.loc[i, "Store ID"] = ss.df_toko.loc[i, "Store ID"]
                ditolak_sid = True
    if ditolak_sid:
        st.toast("Store ID can only be edited when Validation = Existing.", icon=":material/warning:")

    validasi_lama = ss.df_toko["Validasi"].copy()      # sebelum edit diterapkan, untuk deteksi Existing -> Generate ID

    # Bulk Need Review: baris yang dicentang diubah ke Need Review lewat jalur edit biasa di bawah (Store ID dibuang +
    # nomor ID lain di-resequence). Baris terkunci (DMS Done / DMS & Basis Done) dilewati.
    if tombol_review:
        baris_dipilih = hasil_edit.index[hasil_edit["Pilih"] == True].tolist()
        baris_final = [i for i in baris_dipilih if validasi_lama.get(i) in _shared.STATUS_TERKUNCI]
        baris_ubah = [i for i in baris_dipilih if i not in baris_final]
        if baris_final:
            st.warning(f"{len(baris_final)} locked row(s) skipped (status already DMS Done / DMS & Basis Done).")
        if not baris_dipilih:
            st.warning("No rows selected.")
        elif baris_ubah:
            hasil_edit.loc[baris_ubah, "Validasi"] = STATUS_REVIEW

    # Baris berstatus final (DMS Done / DMS & Basis Done) DIKUNCI: semua kolom selain Validation dikembalikan ke nilai
    # semula (pengaman server, selain input yang sudah dinonaktifkan di grid).
    baris_kunci = [i for i in hasil_edit.index if validasi_lama.get(i) in _shared.STATUS_TERKUNCI]
    if baris_kunci:
        for c in [c for c in KOLOM_EDIT if c in hasil_edit.columns and c not in ("Validasi", "Remark", "Store Address")]:   # Remark & Store Address tetap bisa diedit
            hasil_edit.loc[baris_kunci, c] = ss.df_toko.loc[baris_kunci, c]
    # Baris yang sudah DMS Done / DMS & Basis Done BOLEH kembali ke Existing (Store ID dipertahankan), tapi tidak boleh
    # kembali ke Generate ID / Need Review (ID-nya sudah dipakai di DMS).
    ditolak_status = []
    for i in hasil_edit.index[hasil_edit["Validasi"] != validasi_lama.loc[hasil_edit.index]]:
        if validasi_lama.get(i) in _shared.STATUS_TERKUNCI and hasil_edit.loc[i, "Validasi"] in (STATUS_REVIEW, STATUS_VALID):
            hasil_edit.loc[i, "Validasi"] = validasi_lama.get(i)
            ditolak_status.append(f"#{ss.df_toko.loc[i, '#']}")
    id_berubah = terapkan_edit(ss.df_toko, hasil_edit)
    if id_berubah:
        ss.baris_kotor.update(id_berubah)
        df = ss.df_toko
        # DMS Done / DMS & Basis Done -> Existing: Store ID DIPERTAHANKAN (sudah dipakai di DMS). Generated At dikosongkan
        # supaya diperlakukan seperti Existing biasa (ID tidak ikut dibuang saat Save).
        for i in id_berubah:
            if validasi_lama.get(i) in _shared.STATUS_TERKUNCI and df.loc[i, "Validasi"] == "Existing":
                df.loc[i, "Generated At"] = pd.NaT
                ss.baris_perlu_push.discard(i)
        # Existing -> Generate ID: buang Store ID lama (milik Existing) supaya ID baru benar-benar di-generate
        dari_existing = [i for i in id_berubah
                         if validasi_lama.get(i) == "Existing" and df.loc[i, "Validasi"] == STATUS_VALID]
        for i in dari_existing:
            df.loc[i, "Store ID"] = "-"; df.loc[i, "Generated At"] = pd.NaT
            ss.baris_perlu_push.discard(i)
        for i in manual_sid & set(id_berubah):
            df.loc[i, "Generated At"] = pd.NaT       # Store ID manual: diperlakukan seperti Existing dari SPV
            ss.baris_perlu_push.discard(i)
        validasi_skrg = df.loc[id_berubah,"Validasi"]
        pilih = validasi_skrg.eq(STATUS_VALID)
        # Existing yang Store ID-nya dari SPV (tanpa Generated At) tidak boleh dikosongkan saat baris diedit
        existing_spv = validasi_skrg.eq("Existing") & df.loc[id_berubah,"Generated At"].isna()
        final_ = validasi_skrg.isin(_shared.STATUS_TERKUNCI)       # DMS Done / DMS & Basis Done: Store ID dipertahankan (tidak digenerate)
        batal = [i for i in id_berubah if not pilih.loc[i] and not existing_spv.loc[i] and not final_.loc[i]]
        # Baris yang salah satu prefix-nya diubah ke Need Review / Existing: ID-nya dibuang, lalu nomor ID lain dengan
        # prefix sama yang BELUM di-save dirapikan lagi supaya tetap berurutan (resequence_prefix).
        prefix_terdampak = set()
        for i in batal:
            sid_lama = str(df.loc[i,"Store ID"]).strip()
            if sid_lama and sid_lama != "-":
                prefix_terdampak.add(sid_lama[:PANJANG_PREFIX])
            df.loc[i,"Store ID"] = "-"; df.loc[i,"Generated At"] = pd.NaT
            ss.baris_perlu_push.discard(i)
        for prefix in prefix_terdampak:
            id_geser = resequence_prefix(df, prefix)
            if id_geser:
                ss.baris_kotor.update(id_geser)
                ss.baris_perlu_push.update(id_geser)
        store_kosong = df.loc[id_berubah,"Store ID"].fillna("").astype(str).str.strip().isin(["","-"])
        baru = list(pilih.index[pilih & store_kosong])
        if baru:
            perlu_generate = []
            for i in baru:
                kode = str(df.loc[i,"Customer Store Code"]).strip()
                nama = str(df.loc[i,"Customer Store Name"]).strip()
                cocok = df[
                    (df["Customer Store Code"].astype(str).str.strip() == kode) &
                    (df["Customer Store Name"].astype(str).str.strip() == nama) &
                    (~df["Store ID"].fillna("").astype(str).str.strip().isin(["","-"]))
                ]
                if not cocok.empty:
                    df.loc[i,"Store ID"]     = str(cocok.iloc[0]["Store ID"]).strip()
                    df.loc[i,"Generated At"] = cocok.iloc[0]["Generated At"]
                else:
                    perlu_generate.append(i)
            if perlu_generate:
                df.loc[perlu_generate,"Store ID"] = generate_store_ids(
                    df.loc[perlu_generate], df, kolom_target="Store ID")
                df.loc[perlu_generate,"Generated At"] = datetime.datetime.now(ZONA_WAKTU).replace(tzinfo=None)
            gagal_id  = [i for i in baru if df.loc[i,"Store ID"] == "-"]
            berhasil_id = [i for i in baru if df.loc[i,"Store ID"] != "-"]
            ss.baris_perlu_push.update(berhasil_id)
            # rapikan nomor ID sementara per prefix sesuai urutan baris di tabel
            for prefix in {str(df.loc[i,"Store ID"]).strip()[:PANJANG_PREFIX] for i in berhasil_id}:
                id_geser = resequence_prefix(df, prefix)
                ss.baris_kotor.update(id_geser); ss.baris_perlu_push.update(id_geser)
            if gagal_id:
                st.warning("Prefix not found: "
                           + ", ".join(sorted({str(df.loc[i,"Distributor"]) or "(empty)" for i in gagal_id})))
        snapshot_baru = ss.df_toko.loc[ss.snapshot.index, KOLOM_TAMPIL].copy()
        if not snapshot_baru["Validasi"].equals(ss.snapshot["Validasi"]):
            ss.snapshot = snapshot_baru; ss.kunci_editor += 1; st.rerun()
    if ditolak_status:          # turun dari DMS Done / DMS & Basis Done ditolak: gambar ulang grid + beri tahu user
        ss.pesan_toast = f"Status not changed for {', '.join(ditolak_status[:5])} — already DMS Done / DMS & Basis Done, it can only go back to Existing (not Generate ID / Need Review)."
        ss.pesan_toast_icon = ":material/warning:"
        ss.kunci_editor += 1
        st.rerun()

    tempat_kpi.markdown(komponen.html_kpi_validasi(_df_kpi()), unsafe_allow_html=True)
    awal_nomor    = max(1, min(ss.halaman_data-2, total_halaman-4))
    nomor_halaman = list(range(awal_nomor, min(total_halaman, awal_nomor+4)+1))
    kolom_footer  = st.columns([14]+[1]*(len(nomor_halaman)+2))
    teks_belum    = f'<span class="teks-belumsimpan">● {len(ss.baris_kotor)} rows unsaved</span>' if ss.baris_kotor else ""
    kolom_footer[0].markdown(
        (f'<div class="teks-showing">Showing {mulai+1:,} – {akhir:,} of {total_filter:,} stores{teks_belum}</div>'
         if total_filter else
         f'<div class="teks-showing">Showing {len(ss.snapshot):,} edited row(s) that no longer match the filter — '
         f'they disappear after Save changes{teks_belum}</div>'),
        unsafe_allow_html=True)
    kolom_footer[1].button("‹",key="hal_sebelum",disabled=ss.halaman_data<=1,
                            on_click=atur_halaman_data,args=(ss.halaman_data-1,),width="stretch")
    for i, n in enumerate(nomor_halaman):
        kunci = f"halaktif_{n}" if n == ss.halaman_data else f"hal_{n}"
        kolom_footer[2+i].button(str(n),key=kunci,on_click=atur_halaman_data,args=(n,),width="stretch")
    kolom_footer[-1].button("›",key="hal_lanjut",disabled=ss.halaman_data>=total_halaman,
                             on_click=atur_halaman_data,args=(ss.halaman_data+1,),width="stretch")
# ═════════════════════════════════════════════════════════════════════════════
# HALAMAN: STORE VALIDATION (wrapper) + SKU MAPPING
# ═════════════════════════════════════════════════════════════════════════════
SKU_TABLE    = "sku_mapping"
SKU_TAGGING  = ["Not Yet", "Done"]
KUNCI_NOO    = ("f_tgl_awal", "f_tgl_akhir", "f_region", "f_distri", "f_brand", "f_status", "f_cc", "f_city", "f_tipe",
             "f_remark", "f_sid", "f_sname", "f_ref", "f_addr", "f_area", "f_genby", "f_confby")
NOO_FILTER_DAFTAR = [("dari", "Date from"), ("sampai", "Date to"), ("region", "Region"), ("distri", "Distributor"),
                     ("brand", "Brand"), ("status", "Status"), ("cc", "Customer Code"), ("city", "City"), ("tipe", "Store Type"),
                     ("remark", "Remark"), ("sid", "Store ID"), ("sname", "Store Name"), ("ref", "Reference ID"),
                     ("addr", "Address"), ("area", "Area"), ("genby", "Generated By"), ("confby", "Confirmed By")]
NOO_FILTER_AWAL = {"dari", "sampai", "region", "area", "distri", "brand", "status"}       # tampil secara default
# bobot lebar kolom filter (default 1): nama distributor / customer panjang, popup dropdown selebar kotaknya
LEBAR_FILTER = {"distri": 2.4, "nama": 2.4, "cc": 1.3, "prod": 1.6}
KUNCI_SKU    = ("sku_f_region", "sku_f_nama", "sku_f_brand", "sku_f_tagging", "sku_f_dari", "sku_f_sampai", "sku_select_all",
                "sku_f_cc", "sku_f_prod")

SKU_DL_HEADERS = ["Customer Code", "Customer Name", "Product", "Product Chinese Short Name",
                  "Product English Name", "Customer Product Code", "Customer Product Name",
                  "Specification", "Barcode", "Description"]
SKU_HIDE_VIEW  = {"productchineseshortname", "productenglishname",
                  "specification", "barcode", "description"}

def _bangun_download_sku(df_f):
    peta = {_norm(c): c for c in df_f.columns}
    out = pd.DataFrame(index=df_f.index)
    for h in SKU_DL_HEADERS:
        asli = peta.get(_norm(h))          
        out[h] = df_f[asli] if asli else ""
    return out.reset_index(drop=True)
_norm        = lambda s: re.sub(r"[^a-z0-9]", "", str(s).lower())

SKU_LABEL = {
    "customercode": "Customer Code", "customername": "Customer Name",
    "product": "Product", "customerproductcode": "Customer Product Code",
    "customerproductname": "Customer Product Name",
    "createdat": "Created At", "tagging": "Tagging",
}

def label_kolom(c):
    return SKU_LABEL.get(_norm(c), str(c).replace("_", " ").title())

def _kolom(df, *names):
    peta = {_norm(c): c for c in df.columns}
    for n in names:
        if _norm(n) in peta:
            return peta[_norm(n)]
    return None

def _pertahankan(kunci):
    # widget yang tidak dirender di run ini akan kehilangan state -> re-assign
    for k in kunci:
        if k in st.session_state:
            st.session_state[k] = st.session_state[k]
def _pilih_tab(nama):
    ss = st.session_state
    ss.tab_validasi = nama
    ss.snapshot = None          # bangun ulang dari df_toko (sudah berisi edit)
    ss.tanda_tangan = None

@st.cache_data(ttl=300, show_spinner=False)
def ambil_sku_mapping() -> pd.DataFrame:
    rows, start, step = [], 0, 1000
    while True:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/{SKU_TABLE}",
            headers={**_SB_HEADERS, "Prefer": "", "Range-Unit": "items",
                     "Range": f"{start}-{start+step-1}"},
            params={"select": "*", "order": "created_at.desc"}, timeout=15)
        if r.status_code == 416:      # offset melewati total baris = selesai
            break
        r.raise_for_status()
        batch = r.json()
        rows += batch
        if len(batch) < step:
            break
        start += step
    return pd.DataFrame(rows)          # urutan kolom = urutan dari Supabase

def _kolom_kunci(df):
    pk = _kolom(df, "id")
    if pk:
        return [pk]
    # tanpa kolom id: pakai customer_code + product + customer_product_code. `product` wajib ikut, karena satu
    # Customer Product Code (mis. "test") bisa dipakai beberapa product berbeda di customer code yang sama
    return [c for c in (_kolom(df, "customer_code"), _kolom(df, "product"), _kolom(df, "customer_product_code")) if c]

def _kunci_baris(df, cols):
    return df[cols].astype(str).agg("||".join, axis=1)

def _sku_on_change():
    ss = st.session_state
    ed = ss.get(f"editor_sku_{ss.sku_ver}", {}).get("edited_rows", {})
    tag = ss.sku_tag_col
    for pos, ch in ed.items():
        k = ss.sku_view_keys[int(pos)]
        if "Pilih" in ch:
            (ss.sku_pilih.add if ch["Pilih"] else ss.sku_pilih.discard)(k)
        if tag in ch:
            if ch[tag] == ss.sku_asli.get(k):
                ss.sku_pending.pop(k, None)
            else:
                ss.sku_pending[k] = ch[tag]
    ss.sku_select_all = bool(ss.sku_view_keys) and all(k in ss.sku_pilih for k in ss.sku_view_keys)
    ss.sku_ver += 1      # remount editor supaya menampilkan overlay pending

def _sku_sinkron_grid():
    """Ambil hasil edit dari grid SKU (centang Select + dropdown Tagging) ke session_state.
    Dipanggil di AWAL render supaya tombol (Mark as Done, Delete, Save) sudah memakai state terbaru."""
    ss = st.session_state
    if ss.get("sku_grid_ver") != ss.get("sku_ver") or "sku_asli" not in ss:
        return                                   # grid sudah diganti (remount) -> edit lama dibuang
    try:
        edits = ss[ss.sku_grid_key]["edits"] or {}
    except Exception:
        return
    tag = ss.sku_tag_col
    for pos, ch in edits.items():
        try:
            k = ss.sku_view_keys[int(pos)]
        except (ValueError, IndexError, TypeError):
            continue
        if "Pilih" in ch:
            (ss.sku_pilih.add if ch["Pilih"] else ss.sku_pilih.discard)(k)
        if tag in ch:
            if ch[tag] == ss.sku_asli.get(k):
                ss.sku_pending.pop(k, None)
            else:
                ss.sku_pending[k] = ch[tag]

def _sku_pilih_semua():
    ss = st.session_state
    # .get: kalau halaman lama masih terbuka setelah app di-restart / di-deploy ulang, state sesi baru belum punya
    # sku_view_keys (baru terisi saat tabel digambar) -> jangan KeyError, cukup tidak memilih apa pun
    ss.sku_pilih = set(ss.get("sku_view_keys") or ()) if ss.get("sku_select_all") else set()
    ss["sku_ver"] = ss.get("sku_ver", 0) + 1

def _sku_mark_done():
    ss = st.session_state
    for k in ss.get("sku_pilih", set()) & set(ss.get("sku_view_keys") or ()):
        if ss.sku_asli.get(k) == "Done":
            ss.sku_pending.pop(k, None)
        else:
            ss.sku_pending[k] = "Done"
    ss.sku_pilih = set()
    ss.sku_select_all = False
    ss.sku_ver += 1

def reset_filter_sku(tgl_min, tgl_max):
    ss = st.session_state
    ss.sku_f_nama, ss.sku_f_brand = "All customers", "All brands"
    ss.sku_f_tagging = "All tagging"
    ss.sku_f_region = "All regions"
    ss.sku_f_cc, ss.sku_f_prod = "All customer codes", "All products"
    ss.sku_f_dari, ss.sku_f_sampai = tgl_min, tgl_max

def _refresh_sku():
    ss = st.session_state
    segarkan_sheet_distributor()
    with st.spinner("Refreshing SKU Mapping..."):
        try:
            ambil_sku_mapping.clear()
            ss.sku_df = ambil_sku_mapping()
            ss.sku_pending = {}
            ss.sku_ver += 1
            ss.sku_konfirmasi = False
            ss.sku_pesan = ("ok", "SKU Mapping refreshed from Supabase")
        except Exception as e:
            ss.sku_pesan = ("error", f"Refresh failed: {e}")

def _klik_refresh_sku():
    ss = st.session_state
    if ss.get("sku_pending"):
        ss.sku_konfirmasi = True
    else:
        _refresh_sku()

def _aksi_simpan_sku(df, kc_pk, tag, rk):
    ss = st.session_state
    with st.spinner("Saving changes..."):
        ok, gagal = _simpan_sku(df, kc_pk, tag, rk)
        if not gagal:
            ss.sku_df = ambil_sku_mapping()   # tarik ulang dari Supabase
    ss.sku_pesan = (("ok", f"{ok} record(s) saved") if not gagal else
                    ("error", f"{ok} saved, {len(gagal)} failed (kept as pending): " + "; ".join(gagal[:5])))

def _simpan_sku(df, kc_pk, tag, rk):
    ss, ok, gagal = st.session_state, 0, []
    for k, val in list(ss.sku_pending.items()):
        if (rk == k).sum() != 1:                       # key tidak unik -> jangan update
            gagal.append(f"{k} (key not unique)"); continue
        row = df.loc[rk == k].iloc[0]
        try:
            r = requests.patch(
                f"{SUPABASE_URL}/rest/v1/{SKU_TABLE}",
                headers={**_SB_HEADERS, "Prefer": "return=representation"},
                params={c: f"eq.{row[c]}" for c in kc_pk},
                json={tag: val}, timeout=10)
            if r.ok and len(r.json()) == 1:            # harus tepat 1 baris
                df.loc[rk == k, tag] = val
                ss.sku_pending.pop(k)
                ok += 1
            else:
                gagal.append(f"{k} (HTTP {r.status_code}: {r.text[:200]})")
        except Exception as e:
            gagal.append(f"{k} ({e})")
    ambil_sku_mapping.clear()
    ss.sku_ver += 1
    return ok, gagal

def warna_tagging(v):
    return ("background-color:#dcfce7;color:#166534" if v == "Done"
            else "background-color:#fee2e2;color:#b91c1c")

SKU_FILTER_DAFTAR = [("region", "Region"), ("nama", "Customer Store Name"), ("brand", "Brand"), ("tagging", "Tagging"),
                     ("dari", "Date From"), ("sampai", "Date To"), ("cc", "Customer Code"), ("prod", "Product")]
SKU_FILTER_AWAL = {"region", "nama", "brand", "tagging", "dari", "sampai"}       # tampil secara default
SKU_FILTER_KUNCI = {"region": "sku_f_region", "nama": "sku_f_nama", "brand": "sku_f_brand", "tagging": "sku_f_tagging",
                    "dari": "sku_f_dari", "sampai": "sku_f_sampai", "cc": "sku_f_cc", "prod": "sku_f_prod"}

def _vis_default(daftar, awal):
    return {k: (k in awal) for k, _ in daftar}

def muat_pref_filter():
    """Ambil pilihan "More Filters" milik akun ini dari Supabase (kolom users.filter_prefs), SEKALI per sesi login.
    Kalau kolom / data tidak ada atau gagal dibaca, diam saja dan memakai filter default (tidak mengganggu halaman)."""
    ss = st.session_state
    if ss.get("_pref_filter_dimuat"):
        return
    ss["_pref_filter_dimuat"] = True
    u = ss.get("user") or {}
    uname, email = str(u.get("username") or ""), str(u.get("email") or "")
    if not uname:
        return
    try:
        r = requests.get(f"{SUPABASE_URL}/rest/v1/{TABLE_USER}", headers={**_SB_HEADERS, "Prefer": ""},
                         params={"select": "filter_prefs", "username": f"eq.{uname}", "email": f"eq.{email}", "limit": 1}, timeout=4)
        data = r.json() if r.ok else []
        prefs = (data[0].get("filter_prefs") if data else None) or {}
    except Exception:
        return
    for state_key, daftar, awal in (("noo_filter_vis", NOO_FILTER_DAFTAR, NOO_FILTER_AWAL),
                                    ("sku_filter_vis", SKU_FILTER_DAFTAR, SKU_FILTER_AWAL)):
        tersimpan = prefs.get(state_key)
        if isinstance(tersimpan, dict):
            vis = _vis_default(daftar, awal)
            vis.update({k: bool(v) for k, v in tersimpan.items() if k in vis})
            ss[state_key] = vis

def simpan_pref_filter():
    """Simpan pilihan "More Filters" ke Supabase di latar belakang (thread), jadi tombol Apply tidak menunggu jaringan."""
    import threading
    ss = st.session_state
    u = ss.get("user") or {}
    uname, email = str(u.get("username") or ""), str(u.get("email") or "")
    if not uname:
        return
    payload = {"filter_prefs": {"noo_filter_vis": dict(ss.get("noo_filter_vis") or {}),
                                "sku_filter_vis": dict(ss.get("sku_filter_vis") or {})}}
    def _kirim():
        try:
            requests.patch(f"{SUPABASE_URL}/rest/v1/{TABLE_USER}", headers=_SB_HEADERS,
                           params={"username": f"eq.{uname}", "email": f"eq.{email}"}, json=payload, timeout=8)
        except Exception:
            pass
    threading.Thread(target=_kirim, daemon=True).start()

@st.fragment
def link_more_filters(state_key: str, daftar: list, awal: set, prefix: str, key: str):
    """Link "More Filters" / "Hide Filters". Dibuat sebagai fragment: klik "More Filters" hanya me-render ulang link ini
    lalu membuka pop-up, TANPA menjalankan ulang seluruh halaman (tidak ada loading). Halaman baru dimuat ulang
    sekali saat Apply / Hide Filters, karena saat itulah susunan filter berubah."""
    vis = st.session_state[state_key]
    if all(vis.get(k) for k, _ in daftar):                 # semua filter sudah tampil -> link berubah jadi "lipat"
        if st.button("▴ Hide Filters", key=key, type="tertiary"):
            for k, _ in daftar:
                vis[k] = k in awal                         # kembali ke set filter default
            simpan_pref_filter()
            st.rerun()
    elif st.button("▾ More Filters", key=key, type="tertiary"):
        dialog_filter_config(state_key, daftar, prefix)

@st.dialog("Filters Configuration")
def dialog_filter_config(state_key: str, daftar: list, prefix: str):
    """Pilih filter mana yang ditampilkan (dipakai tab NOO & SKU Mapping). Filter yang dimatikan kembali ke nilai awal (tidak dipakai)."""
    ss = st.session_state
    vis = ss[state_key]
    _, c1, c2 = st.columns([2, 1, 1])
    # Show All / Hide All langsung diterapkan (tanpa perlu klik Apply); filter yang disembunyikan kembali ke nilai awalnya
    for tombol, nilai, kunci in ((c1, True, "show"), (c2, False, "hide")):
        if tombol.button("Show All" if nilai else "Hide All", type="tertiary", key=f"{prefix}_{kunci}"):
            for k, _ in daftar:
                vis[k] = nilai
                ss.pop(f"{prefix}_t_{k}", None)
            simpan_pref_filter()
            st.rerun()
    for k, label in daftar:
        ss.setdefault(f"{prefix}_t_{k}", bool(vis.get(k)))
        st.toggle(label, key=f"{prefix}_t_{k}")
    if st.button("Apply", type="primary", width="stretch", key=f"{prefix}_apply"):
        for k, _ in daftar:
            vis[k] = bool(ss.get(f"{prefix}_t_{k}"))
        simpan_pref_filter()
        st.rerun()

def _tab_sku():
    ss = st.session_state
    _sku_sinkron_grid()
    if ss.sku_df is None:
        try:
            ss.sku_df = ambil_sku_mapping()
            if ss.sku_df.empty:
                ambil_sku_mapping.clear()      # jangan cache hasil kosong
        except Exception as e:
            st.error(f"Failed to load SKU Mapping: {e}"); return
    df = ss.sku_df
    if df.empty:
        with st.container(key="sku_filters"):
            f1, f2, f3, f4, f5 = st.columns([2.2, 1.2, 1.2, 1.2, 0.8], vertical_alignment="bottom")
            f1.selectbox("Customer Store Name", ["All customers"], disabled=True, key="sku_f_nama_x")
            f2.selectbox("Brand", ["All brands"], disabled=True, key="sku_f_brand_x")
            f3.date_input("Date From", disabled=True, key="sku_f_dari_x", format="YYYY-MM-DD")
            f4.date_input("Date To", disabled=True, key="sku_f_sampai_x", format="YYYY-MM-DD")
            f5.button("Reset", disabled=True, key="sku_reset_x", width="stretch")
        if msg := ss.pop("sku_pesan", None):
            (st.success if msg[0] == "ok" else st.error)(msg[1])
        with st.container(key="sku_toolbar"):
            b1, b2, b3, b4, info = st.columns([1, 1.2, 1.5, 1.1, 5], vertical_alignment="center")
            b1.button(":material/refresh: Refresh", type="primary", key="sku_refresh_empty", width="stretch",
                      on_click=_refresh_sku)
            b2.button(":material/download: Download", type="primary", disabled=True, key="sku_dl_x", width="stretch")
            b3.button(":material/save: Save changes", type="primary", disabled=True, key="sku_save_x", width="stretch")
            b4.button(":material/delete: Delete", type="primary", disabled=True, key="sku_hapus_x", width="stretch")
            info.markdown('<div class="teks-showing">Showing 0 of 0 records</div>', unsafe_allow_html=True)
        st.info("No SKU Mapping data returned from Supabase.")
        return

    tag     = _kolom(df, "tagging")
    if not tag:
        st.error("Column `tagging` not found in `sku_mapping`. Run the SQL migration in Supabase first.")
        return
    kc_nama = _kolom(df, "customer_store_name", "customer_name")
    kc_cc   = _kolom(df, "customer_code")
    kc_tgl  = _kolom(df, "created_at")
    kc_pk   = _kolom_kunci(df)
    if not kc_pk:
        st.error("Cannot determine a safe row key (need `id` or customer_code + customer_product_code)."); return
    rk = _kunci_baris(df, kc_pk)
    ss.sku_tag_col = tag
    ss.sku_asli    = dict(zip(rk, df[tag].fillna("Not Yet")))

    hari_ini = datetime.datetime.now(ZONA_WAKTU).date()
    tgl = ke_wib_naive(df[kc_tgl]).dt.normalize() if kc_tgl else None
    tgl_min = tgl.min().date() if tgl is not None and tgl.notna().any() else hari_ini
    muat_pref_filter()          # pilihan More Filters terakhir akun ini (sekali per login)
    _vis0 = ss.setdefault("sku_filter_vis", {k: (k in SKU_FILTER_AWAL) for k, _ in SKU_FILTER_DAFTAR})
    _awal = {"region": "All regions", "nama": "All customers", "brand": "All brands", "tagging": "All tagging",
             "dari": tgl_min, "sampai": hari_ini, "cc": "All customer codes", "prod": "All products"}
    for _k, _nilai in _awal.items():
        if not _vis0.get(_k):
            ss[SKU_FILTER_KUNCI[_k]] = _nilai          # filter disembunyikan = tidak dipakai
    cc2 = df[kc_cc].astype(str).str.strip().str[:2] if kc_cc else pd.Series("", index=df.index)

    try:
        _sh = muat_distributor_dari_sheet()
        _sh = _sh[_sh["Status"].str.strip().str.lower() == "active"]       # hanya distributor Active
        daftar_sheet = (_sh.iloc[:, 0].astype(str).str.strip()
                        .replace("", np.nan).dropna().unique().tolist())
    except Exception:
        daftar_sheet = []
    ss.setdefault("sku_f_region", "All regions")
    region_opts = ["All regions"] + _shared.daftar_region()
    if ss.sku_f_region not in region_opts: ss.sku_f_region = "All regions"
    if ss.sku_f_region != "All regions":          # pilihan customer ikut menyempit sesuai Region (kolom J Distributor Mapping)
        daftar_sheet = [d for d in daftar_sheet if _shared.region_grup(d) == ss.sku_f_region]
    nama_opts  = ["All customers"] + sorted(daftar_sheet)
    brand_opts = ["All brands", "NXP", "G2G"]
    tagging_opts = ["All tagging"] + SKU_TAGGING
    ss.setdefault("sku_f_nama", "All customers"); ss.setdefault("sku_f_brand", "All brands")
    ss.setdefault("sku_f_tagging", "All tagging")
    ss.setdefault("sku_f_dari", tgl_min);         ss.setdefault("sku_f_sampai", hari_ini)
    if ss.sku_f_nama  not in nama_opts:  ss.sku_f_nama  = "All customers"
    if ss.sku_f_brand not in brand_opts: ss.sku_f_brand = "All brands"
    if ss.sku_f_tagging not in tagging_opts: ss.sku_f_tagging = "All tagging"
    # Filter Customer Code & Product (kolom product di sku_mapping); pilihan Product menyempit sesuai Customer Code terpilih
    kc_prod = _kolom(df, "product")
    ss.setdefault("sku_f_cc", "All customer codes"); ss.setdefault("sku_f_prod", "All products")
    cc_opts = ["All customer codes"] + (sorted({x for x in df[kc_cc].fillna("").astype(str).str.strip() if x}) if kc_cc else [])
    if ss.sku_f_cc not in cc_opts: ss.sku_f_cc = "All customer codes"
    if kc_prod:
        _dp = df if (not kc_cc or ss.sku_f_cc == "All customer codes") else df[df[kc_cc].fillna("").astype(str).str.strip() == ss.sku_f_cc]
        prod_opts = ["All products"] + sorted({x for x in _dp[kc_prod].fillna("").astype(str).str.strip() if x})
    else:
        prod_opts = ["All products"]
    if ss.sku_f_prod not in prod_opts: ss.sku_f_prod = "All products"

    # ── Filters ──
    # Filter mana saja yang tampil diatur lewat "More Filters" (Filters Configuration); filter yang disembunyikan kembali ke nilai awalnya
    vis = ss.setdefault("sku_filter_vis", {k: (k in SKU_FILTER_AWAL) for k, _ in SKU_FILTER_DAFTAR})
    _w = {
        "region":  lambda c: c.selectbox("Region", region_opts, key="sku_f_region"),
        "nama":    lambda c: c.selectbox("Customer Store Name", nama_opts, key="sku_f_nama"),
        "brand":   lambda c: c.selectbox("Brand", brand_opts, key="sku_f_brand"),
        "tagging": lambda c: c.selectbox("Tagging", tagging_opts, key="sku_f_tagging"),
        "dari":    lambda c: c.date_input("Date From", key="sku_f_dari", format="YYYY-MM-DD"),
        "sampai":  lambda c: c.date_input("Date To", key="sku_f_sampai", format="YYYY-MM-DD"),
        "cc":      lambda c: c.selectbox("Customer Code", cc_opts, key="sku_f_cc"),
        "prod":    lambda c: c.selectbox("Product", prod_opts, key="sku_f_prod"),
    }
    _tampil = [k for k, _ in SKU_FILTER_DAFTAR if vis.get(k)]
    _baris = [_tampil[i:i + 6] for i in range(0, len(_tampil), 6)] or [[]]
    with st.container(key="sku_filters"):
        for i, chunk in enumerate(_baris):
            terakhir = i == len(_baris) - 1
            # Letak sama seperti tab NOO: link More/Hide Filters di kolom paling kanan baris terakhir (setelah 6 slot filter).
            # Reset menempati slot tepat setelah filter terakhir; kalau baris penuh (6 filter), Reset diberi kolom sendiri sebelum link.
            penuh = len(chunk) == 6
            _lb = [LEBAR_FILTER.get(k, 1) for k in chunk] + [1] * (6 - len(chunk))     # Customer Store Name lebih lebar
            if terakhir:
                cols = st.columns(_lb + ([0.7, 1.1] if penuh else [1.1]), vertical_alignment="bottom")
            else:
                cols = st.columns(_lb + [1.1], vertical_alignment="bottom")
            for c, k in zip(cols, chunk):
                _w[k](c)
            if terakhir:
                cols[len(chunk)].button("Reset", key="sku_reset", on_click=reset_filter_sku,
                                        args=(tgl_min, hari_ini), width="stretch")
                with cols[-1]:
                    link_more_filters("sku_filter_vis", SKU_FILTER_DAFTAR, SKU_FILTER_AWAL, "sku_vis", "sku_more_btn")

    m = pd.Series(True, index=df.index)
    if kc_cc and ss.sku_f_cc != "All customer codes":
        m &= df[kc_cc].fillna("").astype(str).str.strip() == ss.sku_f_cc
    if kc_prod and ss.sku_f_prod != "All products":
        m &= df[kc_prod].fillna("").astype(str).str.strip() == ss.sku_f_prod
    if ss.sku_f_region != "All regions":
        if kc_nama:
            _r = {v: _shared.region_grup(v) for v in df[kc_nama].astype(str).unique()}
            m &= df[kc_nama].astype(str).map(_r) == ss.sku_f_region
        else:
            m &= False
    if kc_nama and ss.sku_f_nama != "All customers":
        # contains, bukan exact: nama di data bisa "<distributor> - <cabang>" (mis. "... SEJAHTERA - KENDARI")
        _nk = lambda s: re.sub(r"[^a-z0-9]", "", str(s).lower())
        _kunci_f = _nk(ss.sku_f_nama)
        m &= df[kc_nama].map(lambda v: _kunci_f in _nk(v))
    if ss.sku_f_brand == "NXP":
        m &= cc2 == "17"
    elif ss.sku_f_brand == "G2G":
        m &= cc2 == "12"
    if ss.sku_f_tagging != "All tagging":
        m &= df[tag].fillna("Not Yet").astype(str).str.strip() == ss.sku_f_tagging
    if tgl is not None:
        d1, d2 = sorted([ss.sku_f_dari, ss.sku_f_sampai])
        m &= (tgl >= pd.Timestamp(d1)) & (tgl <= pd.Timestamp(d2))
    df_f = df[m]

    # ── Toolbar ──
    if msg := ss.pop("sku_pesan", None):
        (st.success if msg[0] == "ok" else st.error)(msg[1])
    # Download: baris yang dicentang (Select) saja; kalau tidak ada yang dicentang -> semua hasil filter
    _keys_f   = rk[m].tolist()
    _terpilih = [k in ss.sku_pilih for k in _keys_f]
    df_unduh  = df_f[_terpilih] if any(_terpilih) else df_f
    n_pilih_sku = sum(_terpilih)
    data_dl = _bangun_download_sku(df_unduh)
    with st.container(key="sku_toolbar"):
        b1, b2, b3, info = st.columns([1, 1.2, 1.5, 6], vertical_alignment="center")
        b1.button(":material/refresh: Refresh", type="primary", key="sku_refresh", width="stretch",
                  on_click=_klik_refresh_sku)
        b2.download_button(
            f":material/download: Download{f' ({n_pilih_sku})' if n_pilih_sku else ''}",
            _excel_cache(data_dl, startrow=0) if not df_f.empty else b"",   # header di baris 1
            nama_file_unduh("hasil_sku_mapping", [
                None if ss.sku_f_brand == "All brands" else ss.sku_f_brand,
                None if ss.sku_f_tagging == "All tagging" else ss.sku_f_tagging,
                None if ss.sku_f_region == "All regions" else ss.sku_f_region,
                None if ss.sku_f_nama == "All customers" else ss.sku_f_nama,
                None if ss.sku_f_cc == "All customer codes" else ss.sku_f_cc,
                None if ss.sku_f_prod == "All products" else ss.sku_f_prod,
                "by_select" if n_pilih_sku else None]),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            disabled=df_f.empty,
            type="primary",
            key="unduh_sku",
            width="stretch",
)
        b3.button(":material/save: Save changes", type="primary", key="sku_simpan",
                  disabled=not ss.sku_pending, width="stretch",
                  on_click=_aksi_simpan_sku, args=(df, kc_pk, tag, rk))
        belum = (f' <span class="teks-belumsimpan">● {len(ss.sku_pending)} unsaved</span>'
                 if ss.sku_pending else "")
        info.markdown(f'<div class="teks-showing">Showing {len(df_f):,} of {len(df):,} records{belum}</div>',
                      unsafe_allow_html=True)

    if ss.get("sku_konfirmasi"):
        st.warning(f"{len(ss.sku_pending)} unsaved change(s) will be lost if you refresh.")
        a, b, _ = st.columns([1.6, 1, 6])
        a.button("Discard & refresh", key="sku_discard", on_click=_refresh_sku)
        b.button("Cancel", key="sku_cancel", on_click=lambda: ss.update(sku_konfirmasi=False))

    # ── Table ──
    if df_f.empty:
        st.info("No SKU Mapping records match the filters."); return
    keys = rk[m].tolist()
    ss.sku_view_keys = keys
    view = df_f.reset_index(drop=True).copy()
    view[tag] = [ss.sku_pending.get(k, v) for k, v in zip(keys, view[tag].fillna("Not Yet"))]
    pend_pos = {i for i, k in enumerate(keys) if k in ss.sku_pending}
    view.insert(0, "Pilih", [k in ss.sku_pilih for k in keys])

    tampil = [c for c in view.columns if _norm(c) not in SKU_HIDE_VIEW]
    if kc_cc in tampil:
        tampil.remove(kc_cc); tampil.insert(0, kc_cc)      
    if "Pilih" in tampil:
        tampil.remove("Pilih")
    tampil.insert(0, "Pilih")
    # >>> EDIT LETAK KOLOM SKU MAPPING DI SINI <<<
    # Urutan tampilan = isi list `tampil`. Index 0 = Select, index 1 = Tagging (Not Yet / Done), dst.
    # Mau pindah Tagging: ubah angka di insert(1, tag) (0 = paling kiri, 2 = kolom ke-3, dst).
    if tag in tampil:
        tampil.remove(tag)
        tampil.insert(1, tag)
    s1, s2, s3, _ = st.columns([1.3, 1.4, 1.0, 6.3], gap="small", vertical_alignment="center")
    if ss.pop("_reset_sku_select_all", False):          # reset harus SEBELUM widget dibuat (tidak boleh sesudahnya)
        ss.sku_select_all = False
    s1.checkbox("Select All", key="sku_select_all", on_change=_sku_pilih_semua)
    s2.button(":material/check_circle: Mark as Done", type="primary", key="sku_mark_done", on_click=_sku_mark_done,
              disabled=not (ss.sku_pilih & set(keys)), width="stretch")
    if s3.button(":material/delete: Delete", type="primary", key="sku_hapus", disabled=not (ss.sku_pilih & set(keys)),
                 width="stretch"):
        ss.sku_hapus_antri = sorted(ss.sku_pilih & set(keys))
    if ss.get("sku_hapus_antri"):
        st.warning(f"Permanently delete {len(ss.sku_hapus_antri)} SKU Mapping record(s) from Supabase? This cannot be undone.")
        h_ya, h_batal, _ = st.columns([1.3, 1, 7], gap="xxsmall")
        if h_batal.button("Cancel", key="sku_hapus_batal", width="stretch"):
            ss.sku_hapus_antri = None
            st.rerun()
        if h_ya.button("Yes, delete", type="primary", key="sku_hapus_ya", width="stretch"):
            terhapus, gagal = set(), []
            for k in ss.sku_hapus_antri:
                if (rk == k).sum() != 1:                      # key tidak unik -> jangan hapus
                    gagal.append(f"{k} (key not unique)"); continue
                row = df.loc[rk == k].iloc[0]
                n, err = sb_delete(SKU_TABLE, {c: row[c] for c in kc_pk})
                if n == 1:
                    terhapus.add(k)
                else:
                    gagal.append(err or "Supabase deleted 0 rows: no DELETE policy for this API key (RLS) on sku_mapping")
            if terhapus:
                distri_hapus = (next((str(v).strip() for v in df.loc[rk.isin(terhapus), kc_nama]
                                      if str(v).strip() and str(v).lower() != "nan"), "")
                                if kc_nama else "")           # ambil SEBELUM baris di-drop
                ss.sku_df = df[~rk.isin(terhapus)].reset_index(drop=True)
                ss.sku_pilih -= terhapus
                for k in terhapus:
                    ss.sku_pending.pop(k, None)
                ambil_sku_mapping.clear()
                ss["_reset_sku_select_all"] = True             # dieksekusi di run berikutnya, sebelum checkbox dibuat
                ss.sku_ver += 1
                catat_riwayat("Delete SKU Mapping", f"{len(terhapus)} rows", distributor=distri_hapus)
            ss.sku_hapus_antri = None
            ss.sku_pesan = (("ok", f"{len(terhapus)} record(s) deleted") if not gagal else
                            ("error", f"{len(terhapus)} deleted, {len(gagal)} failed: " + "; ".join(gagal[:3])))
            st.rerun()
    # Tabel = custom component noo_grid (sama seperti Store Validation) supaya dropdown Tagging bisa berwarna.
    kolom_grid_sku = []
    for c in tampil:
        if c == "Pilih":
            kolom_grid_sku.append(dict(name=c, label="Select", kind="check", width=60))
        elif c == tag:
            kolom_grid_sku.append(dict(name=c, label=label_kolom(c), kind="status", width=130, options=SKU_TAGGING))
        else:
            kolom_grid_sku.append(dict(name=c, label=label_kolom(c), kind="ro", width=170))
    ss.sku_grid_key = f"sku_grid_{ss.sku_ver}_{abs(hash(tuple(keys)))}"
    ss.sku_grid_ver = ss.sku_ver
    noo_grid(view[tampil], kolom_grid_sku, key=ss.sku_grid_key, select_all=bool(ss.get("sku_select_all")),
             warna={"Done": "background-color:#dcfce7;color:#166534",
                    "Not Yet": "background-color:#fee2e2;color:#b91c1c"})

# ═══════════════════════════════════════
# TAB: HELPER STORE BASIS (Store Validation)
# Toko berstatus DMS Done / Generate ID / Existing di INPUT_NOO yang BELUM ada di master store basis (BigQuery).
# province.xlsx dibaca lewat path relatif ke file ini, jadi aman dipakai langsung di GitHub / Streamlit Cloud.
# ═══════════════════════════════════════
_SBH_FILE_PROVINCE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "province.xlsx")
_SBH_STATUS = ("DMS Done", "Generate ID", "Existing")
_SBH_STATUS_LABEL = " / ".join(_SBH_STATUS)
# Kolom output (urutan tabel) -> kemungkinan nama kolom di INPUT_NOO (dibandingkan tanpa spasi/_/huruf besar).
_SBH_SUMBER = {
    "Date":                ["generated_at", "Generated At"],
    "Store ID":            ["Store ID", "store_id", "cust_id", "Cust ID"],
    "Store Name":          ["Store Name", "store_name"],
    "Channel":             ["Customer Category", "Channel"],
    "Store Type":          ["Customer Classification", "Store Type"],
    "Customer Type":       ["Customer Type", "Store Type"],
    "Province":            None,   # lookup dari City
    "City":                ["City", "city"],
    "Store Address":       ["Store Address", "store_address", "Address"],
    "SPV":                 ["SPV G2G", "spv_g2g", "SPV"],
    "SE":                  ["SE G2G", "SE/KAE", "SE"],
    "Customer Store Code": ["Reference ID", "reference_id", "Customer Store Code", "customer_store_code"],
}
_SBH_KOLOM = list(_SBH_SUMBER)

def _sbh_norm(s) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s).lower())

def _sbh_kota_key(s) -> str:
    """'Kota Bandung' / 'Kab. Bandung' / 'BANDUNG' -> 'bandung' (supaya lookup tidak gagal karena awalan)."""
    k = re.sub(r"^(kota administrasi|kota adm\.?|kabupaten|kab\.?|kota)\s+", "", str(s).strip().lower())
    return re.sub(r"[^a-z0-9]", "", k)

@st.cache_data(show_spinner=False)
def _sbh_peta_province() -> dict:
    df = pd.read_excel(_SBH_FILE_PROVINCE, sheet_name=0, dtype=str)
    df.columns = [str(c).strip() for c in df.columns]
    peta = {}
    for kota, prov in zip(df["City"].fillna(""), df["Province"].fillna("")):
        peta.setdefault(_sbh_kota_key(kota), prov.strip())
        peta.setdefault(_sbh_norm(kota), prov.strip())
    return peta

def _sbh_cari_province(kota) -> str:
    peta = _sbh_peta_province()
    return peta.get(_sbh_norm(kota)) or peta.get(_sbh_kota_key(kota)) or ""

@st.cache_data(ttl=120, show_spinner=False)
def _sbh_ambil_data() -> pd.DataFrame:
    """Semua baris INPUT_NOO dengan tagging DMS Done / Generate ID / Existing (dipaginasi 1000 baris per request)."""
    hasil, start, step = [], 0, 1000
    while True:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/{TABLE_SUBMIT_NOO}",
            headers={**_SB_HEADERS, "Prefer": "", "Range-Unit": "items", "Range": f"{start}-{start + step - 1}"},
            params={"select": "*", "tagging": "in.(" + ",".join(f'"{s}"' for s in _SBH_STATUS) + ")",
                    "order": "created_at.desc"}, timeout=30)
        if r.status_code == 416:
            break
        r.raise_for_status()
        batch = r.json()
        hasil += batch
        if len(batch) < step:
            break
        start += step
    return pd.DataFrame(hasil)

def _sbh_cari_kolom(df: pd.DataFrame, kandidat: list):
    peta = {_sbh_norm(c): c for c in df.columns}
    for k in kandidat:
        if _sbh_norm(k) in peta:
            return peta[_sbh_norm(k)]
    return None

def _sbh_siapkan(df_raw: pd.DataFrame):
    """Ubah baris INPUT_NOO -> tabel Helper Store Basis. Return (df, daftar kolom sumber yang tidak ditemukan)."""
    out, hilang = pd.DataFrame(index=df_raw.index), []
    for tujuan, kandidat in _SBH_SUMBER.items():
        if kandidat is None:
            continue
        c = _sbh_cari_kolom(df_raw, kandidat)
        if c is None:
            out[tujuan] = ""
            hilang.append(tujuan)
        else:
            out[tujuan] = df_raw[c].fillna("").astype(str).str.strip()
    tgl = pd.to_datetime(out["Date"], errors="coerce", utc=True)
    try:
        tgl = tgl.dt.tz_convert(ZONA_WAKTU)
    except Exception:
        pass
    out["Date"] = tgl.dt.strftime("%Y-%m-%d").fillna("")
    out["Province"] = out["City"].map(_sbh_cari_province)
    # Area / Region = lookup dari distributor (sama seperti Store Validation): 6 karakter awal Customer Store Code
    # -> Distributor Mapping kol. H -> nama distributor -> Area (kol. F) & Region (kol. J).
    try:
        kode_distri = muat_distri_code_map()
    except Exception:
        kode_distri = {}
    def _distri(kode):
        info = kode_distri.get(str(kode).strip()[:6].upper())
        return str(info.get("distributor", "")).strip() if isinstance(info, dict) else ""
    distri = out["Customer Store Code"].map(_distri)
    out["Distributor"] = distri
    out["Area"] = distri.map(_shared.area_grup)
    out["Region"] = distri.map(_shared.region_grup)
    return out[_SBH_KOLOM + ["Distributor", "Area", "Region"]], hilang

@st.cache_data(ttl=300, show_spinner=False)
def _sbh_cek_master(ids: tuple, kode: tuple):
    """Return (Store ID yang sudah di master, Customer Store Code yang sudah di master, gagal?)."""
    try:
        ada_id = {x for x in _shared.get_id() if x in set(ids)}
    except Exception:
        return set(), set(), True
    ada_kode, gagal = _shared.bq_cari_duplikat_kode(list(kode))
    return ada_id, set(ada_kode), bool(gagal)

def _tab_helper_store_basis():
    c1, _ = st.columns([1.2, 8])
    if c1.button(":material/refresh: Refresh", type="primary", key="sbh_refresh", width="stretch"):
        _sbh_ambil_data.clear(); _sbh_cek_master.clear()

    try:
        raw = _sbh_ambil_data()
    except Exception as e:
        st.error(f"Failed to load INPUT_NOO from Supabase: {e}"); return
    if raw.empty:
        st.info(f"No rows with tagging = {_SBH_STATUS_LABEL}."); return

    df, hilang = _sbh_siapkan(raw)
    if hilang:
        st.warning("Column(s) not found in INPUT_NOO, left blank: " + ", ".join(hilang))

    ids  = tuple(sorted({x.upper() for x in df["Store ID"] if x and x != "-"}))
    kode = tuple(sorted({x.upper() for x in df["Customer Store Code"] if x}))
    ada_id, ada_kode, gagal = _sbh_cek_master(ids, kode)
    if gagal:
        st.error("Could not read master store basis from BigQuery — showing nothing to avoid false results."); return

    di_master = df["Store ID"].str.upper().isin(ada_id) | df["Customer Store Code"].str.upper().isin(ada_kode)
    df = df[~di_master].sort_values("Date", ascending=False).reset_index(drop=True)

    st.markdown(f'<div class="teks-showing">{len(df):,} store(s) with status {_SBH_STATUS_LABEL} not yet in master '
                f'store basis (of {len(raw):,} rows)</div>', unsafe_allow_html=True)
    if df.empty:
        st.success("All these stores already exist in master store basis."); return

    f1, f2, f3, _ = st.columns([1.5, 1.5, 2.5, 4])
    f_region = f1.selectbox("Region", ["All regions"] + _shared.daftar_region(), key="sbh_f_region")
    f_area   = f2.selectbox("Area", ["All areas"] + _shared.daftar_area(), key="sbh_f_area")
    if f_region != "All regions":
        df = df[df["Region"] == f_region]
    if f_area != "All areas":
        df = df[df["Area"] == f_area]
    # pilihan distributor menyempit mengikuti Region / Area yang dipilih (hanya distributor yang punya toko di tabel)
    opsi = sorted({d for d in df["Distributor"] if d})
    if st.session_state.get("sbh_f_distri", "All distributors") not in ["All distributors"] + opsi:
        st.session_state["sbh_f_distri"] = "All distributors"
    f_distri = f3.selectbox("Distributor", ["All distributors"] + opsi, key="sbh_f_distri")
    if f_distri != "All distributors":
        df = df[df["Distributor"] == f_distri]
    df = df.reset_index(drop=True)
    st.caption(f"Showing {len(df):,} record(s)")

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as w:
        df.to_excel(w, index=False, sheet_name="Helper Store Basis")
        from openpyxl.styles import Font, Border, Alignment
        ws = w.sheets["Helper Store Basis"]
        for c in ws[1]:          # header polos: tanpa bold & garis (default pandas = bold + border)
            c.font, c.border, c.alignment = Font(bold=False), Border(), Alignment(horizontal="left")
    st.download_button(":material/download: Download", buf.getvalue(),
                       f"helper_store_basis_{datetime.datetime.now():%Y%m%d_%H%M%S}.xlsx", key="sbh_dl",
                       type="primary", mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    st.dataframe(df, hide_index=True, width="stretch")

def halaman_validasi_toko():
    ss = st.session_state
    st.markdown(komponen.html_header("Store Validation", "Review and update store details before submission."),
                unsafe_allow_html=True)
    _pertahankan(KUNCI_SKU if ss.tab_validasi == "noo" else KUNCI_NOO if ss.tab_validasi == "sku" else KUNCI_SKU + KUNCI_NOO)

    n = len(ss.sku_pending)
    c1, c2, c3, _ = st.columns([0.8, 1.8, 2.2, 6.5])
    c1.button("NOO", key="pill_noo", width="stretch", on_click=_pilih_tab, args=("noo",),
              type="primary" if ss.tab_validasi == "noo" else "secondary")
    c2.button("SKU Mapping" + (f"  ● {n}" if n else ""), key="pill_sku", width="stretch",
              on_click=_pilih_tab, args=("sku",),
              type="primary" if ss.tab_validasi == "sku" else "secondary")
    c3.button("Helper Store Basis", key="pill_basis", width="stretch", on_click=_pilih_tab, args=("basis",),
              type="primary" if ss.tab_validasi == "basis" else "secondary")

    if ss.tab_validasi == "noo":
        tab_noo()
    elif ss.tab_validasi == "basis":
        _tab_helper_store_basis()
    else:
        _tab_sku()
# ═══════════════════════════════════════
# HALAMAN: BD & RSA CHECK (fitur sama dengan SPV Confirmation di app_submission)
# ═══════════════════════════════════════
def halaman_bd_rsa_check():
    import app_submission as _sub      # import lazy: hanya dimuat saat halaman ini dibuka
    ss = st.session_state
    for k, v in (("spv_tampil_error", False), ("baris_spv", []), ("sim_tanda", None), ("sim_hasil", {})):
        ss.setdefault(k, v)
    _sub.halaman_konfirmasi_spv(judul="BD & RSA NOO Check", kembali_ke="validasi")
    # Setelah submit, status tagging di Supabase berubah -> segarkan tabel Store Validation (kecuali ada perubahan belum disimpan)
    n_selesai = len(ss.get("spv_selesai", ()))
    if n_selesai != ss.get("_bdrsa_n_selesai", 0):
        ss["_bdrsa_n_selesai"] = n_selesai
        if not ss.baris_kotor and not ss.baris_perlu_push:
            ss.df_toko = muat_data_noo_dari_supabase()
            ss.tanda_tangan = None; ss.snapshot = None; ss.versi_impor += 1

# ═══════════════════════════════════════
# HALAMAN: DASHBOARD
# ═══════════════════════════════════════
@swr_cache(ttl=60)
def ambil_data_dashboard() -> dict:
    rows_noo = _shared.sb_select_semua(TABLE_SUBMIT_NOO, order="created_at.desc")
    df_noo   = pd.DataFrame(rows_noo) if rows_noo else pd.DataFrame()
    try:
        r      = requests.get(f"{SUPABASE_URL}/rest/v1/sku_mapping",
                               headers={**_SB_HEADERS,"Prefer":""},
                               params={"select":"*","limit":2000,"order":"created_at.desc"},timeout=10)
        rows_sku = r.json() if r.ok else []
    except Exception:
        rows_sku = []
    df_sku = pd.DataFrame(rows_sku) if rows_sku else pd.DataFrame()
    return {"noo":df_noo,"sku":df_sku}



def _brand_dari_cc(cc: str) -> str:
    s = str(cc).strip()
    if s.startswith("12"): return "G2G"
    if s.startswith("17"): return "NXP"
    return "Other"


# ═══════════════════════════════════════
# FEEDBACK (tiket Help & Support dari app submission)
# ═══════════════════════════════════════
TABLE_HELP = "help_support"
FB_PER_HALAMAN = 5
FB_FILTER = ["All", "In Progress", "Solved"]

@st.cache_data(ttl=30, show_spinner=False)
def ambil_semua_tiket_help() -> pd.DataFrame:
    r = requests.get(f"{SUPABASE_URL}/rest/v1/{TABLE_HELP}",
                     headers={**_SB_HEADERS, "Prefer": ""},
                     params={"select": "*", "order": "generated_at.desc", "limit": 1000}, timeout=20)
    r.raise_for_status()
    return pd.DataFrame(r.json())

def _status_fb(v) -> str:
    return "Solved" if str(v).strip().lower() in ("solved", "closed", "done", "resolved") else "In Progress"

def _tandai_solved(id_tiket) -> str:
    try:
        r = requests.patch(f"{SUPABASE_URL}/rest/v1/{TABLE_HELP}",
                           params={"id": f"eq.{id_tiket}"}, json={"status": "Solved"},
                           headers={**_SB_HEADERS, "Prefer": "return=representation"}, timeout=15)
        if not r.ok:
            return f"HTTP {r.status_code}: {r.text[:200]}"
        if r.json() == []:
            return "No ticket was updated."
        ambil_semua_tiket_help.clear()
        return ""
    except Exception as e:
        return str(e)

def _fb_reset_halaman():
    st.session_state.fb_halaman = 1

def _fb_ke_halaman(n):
    st.session_state.fb_halaman = n

def _baca_bukti(nilai) -> list:
    from help_support import baca_bukti
    return baca_bukti(nilai)

def tab_feedback():
    import html as _html
    ss = st.session_state
    ss.setdefault("fb_halaman", 1)
    ss.setdefault("fb_filter", "All")

    st.markdown('<div class="fb-judul">Help &amp; Support</div>'
                '<div class="fb-sub">Tickets submitted from Help &amp; Support </div>',
                unsafe_allow_html=True)
    try:
        df = ambil_semua_tiket_help()
    except Exception as e:
        st.error(f"Failed to load feedback: {e}")
        return

    # susun data
    if df.empty:
        items = []
    else:
        waktu = pd.to_datetime(df.get("generated_at"), errors="coerce", utc=True, format="ISO8601").dt.tz_convert(ZONA_WAKTU)
        items = []
        try:
            peta_distri = muat_distri_code_map()          # kode (username) -> {"distributor": nama, ...} dari sheet Distributor Mapping
        except Exception:
            peta_distri = {}
        for i, (_, r) in enumerate(df.iterrows()):
            no = r.get("id")
            kode_user = str(r.get("username", "") or "").strip().upper()      # selalu tampil sebagai kode user (huruf besar)
            items.append({
                "id":     (no.item() if hasattr(no, "item") else no) if pd.notna(no) else None,
                "no":     str(no) if pd.notna(no) else str(len(df) - i),
                "title":  str(r.get("title", "") or "").strip(),
                "issue":  str(r.get("issue", "")).strip(),
                "user":   kode_user,
                "distri": (peta_distri.get(kode_user) or {}).get("distributor", ""),
                "wa":     re.sub(r"\D", "", str(r.get("nomor_wa", "") or "")),   # hanya angka
                "bukti":  _baca_bukti(r.get("attachments")),
                "prio":   str(r.get("priority", "")),
                "status": _status_fb(r.get("status")),
                "waktu":  waktu.iloc[i],
            })

    with st.container(key="fb_kartu"):
        c_filter, c_reg, c_cari = st.columns([2, 0.9, 1], vertical_alignment="center")
        c_filter.segmented_control("Status", FB_FILTER, key="fb_filter", label_visibility="collapsed",
                                   on_change=_fb_reset_halaman)
        f_region_fb = c_reg.selectbox("Region", ["All Region"] + _shared.daftar_region(), key="fb_region",
                                      label_visibility="collapsed", on_change=_fb_reset_halaman)
        kata = c_cari.text_input("Search", key="fb_cari", placeholder="Search feedback...",
                                 label_visibility="collapsed", on_change=_fb_reset_halaman)

        pilih = ss.get("fb_filter") or "All"
        tampil = [x for x in items
                  if (pilih == "All" or x["status"] == pilih)
                  and (f_region_fb == "All Region" or _shared.region_grup(x["distri"]) == f_region_fb)
                  and (not kata or kata.lower() in f'{x["title"]} {x["issue"]} {x["user"]} {x["distri"]} {x["wa"]} #{x["no"]}'.lower())]

        total = len(tampil)
        n_hal = max(1, math.ceil(total / FB_PER_HALAMAN))
        ss.fb_halaman = min(max(1, ss.fb_halaman), n_hal)
        awal = (ss.fb_halaman - 1) * FB_PER_HALAMAN
        potong = tampil[awal:awal + FB_PER_HALAMAN]

        if not potong:
            st.markdown('<div class="fb-kosong">No feedback found.</div>', unsafe_allow_html=True)
        else:
            baris = []
            for x in potong:
                isi1  = x["issue"].splitlines()[0] if x["issue"] else "(no description)"
                judul = x["title"] or isi1
                if len(judul) > 90:
                    judul = judul[:87] + "…"
                tgl = "" if pd.isna(x["waktu"]) else f'{x["waktu"].strftime("%b")} {x["waktu"].day}, {x["waktu"].year} • {x["waktu"].strftime("%H:%M")}'
                kelas = "solved" if x["status"] == "Solved" else "progress"
                baris.append(
                    f'<div class="fb-baris"><div class="fb-ikon"><span class="mi">chat_bubble_outline</span></div>'
                    f'<div class="fb-isi"><div class="fb-teks">{_html.escape(judul)}</div>'
                    f'<div class="fb-meta"><span class="fb-no">#{_html.escape(x["no"])}</span>'
                    f'<span>{_html.escape(x["user"])}'
                    + (f' · {_html.escape(x["distri"])}' if x["distri"] else '') +
                    f'</span><span>{_html.escape(x["prio"])}</span>'
                    + (f'<span>WA: <a href="https://wa.me/{x["wa"]}" target="_blank" rel="noopener" '
                       f'style="color:inherit">{x["wa"]}</a></span>' if x["wa"] else '<span>WA: -</span>')
                    + '</div>'
                    # penjelasan LENGKAP (semua baris, tanpa dipotong) di baris tersendiri di bawah meta
                    + (f'<div class="fb-detail">{_html.escape(x["issue"])}</div>'
                       if x["issue"] and x["issue"] != judul else '') +
                    '</div>'
                    f'<div class="fb-kanan"><span class="fb-badge {kelas}">● {x["status"]}</span>'
                    f'<div class="fb-tgl">{tgl}</div></div></div>')
            st.markdown("".join(baris), unsafe_allow_html=True)
            for x in potong:                                  # bukti gambar dari user (kalau ada)
                if x["bukti"]:
                    with st.expander(f":material/image: Evidence for #{x['no']} ({len(x['bukti'])} image(s))"):
                        st.image(x["bukti"], width="stretch")

            # ubah In Progress -> Solved (tiket di halaman ini yang punya id)
            is_bd = (ss.get("user") or {}).get("tagging") in ("RSA", "BD SUPPORT", "BD_SUPPORT")
            bisa = [x for x in potong if is_bd and x["status"] == "In Progress" and x["id"] is not None]
            if bisa:
                st.markdown('<div style="height:14px"></div>', unsafe_allow_html=True)
                c_pilih, c_btn = st.columns([3, 1], vertical_alignment="bottom")
                pilih_t = c_pilih.selectbox(
                    "Mark ticket as solved", bisa, key="fb_pilih_tiket",
                    format_func=lambda x: f'#{x["no"]} — {x["title"] or (x["issue"].splitlines()[0][:60] if x["issue"] else "")}')
                if c_btn.button(":material/check: Mark as Solved", key="fb_btn_solved", width="stretch"):
                    err = _tandai_solved(pilih_t["id"])
                    if err:
                        st.error(f"Failed to update: {err}")
                    else:
                        ss.pesan_toast = f'Ticket #{pilih_t["no"]} marked as Solved.'
                        st.rerun()

        akhir = min(awal + FB_PER_HALAMAN, total)
        with st.container(key="fb_footer"):          # satu baris: info di kiri, pagination kecil di kanan (tidak boleh turun baris)
            c_info, b1, b2, b3 = st.columns([10, 1, 1, 1], gap="xxsmall", vertical_alignment="center")
            c_info.markdown(f'<div class="fb-info">Showing {awal + 1 if total else 0}-{akhir} of {total} feedback</div>',
                            unsafe_allow_html=True)
            b1.button("‹", key="fb_prev", on_click=_fb_ke_halaman, args=(ss.fb_halaman - 1,),
                      disabled=ss.fb_halaman <= 1, width="stretch")
            b2.button(str(ss.fb_halaman), key="fb_cur", disabled=True, width="stretch")   # nomor halaman: tombol seukuran ‹ ›
            b3.button("›", key="fb_next", on_click=_fb_ke_halaman, args=(ss.fb_halaman + 1,),
                      disabled=ss.fb_halaman >= n_hal, width="stretch")


_HASIL_FB_CSS = """<style>
.rf-hero, .rf-hero *, .rf-item, .rf-item *, .rf-kosong {
  font-family: "Source Sans", "Source Sans Pro", ui-sans-serif, system-ui, sans-serif; }
.rf-hero{display:grid;grid-template-columns:260px 1.2fr 0.9fr;gap:12px;margin:4px 0 12px}
@media (max-width:900px){.rf-hero{grid-template-columns:1fr}}
.rf-card{background:#fff;border:1px solid #f3dfe8;border-radius:14px;padding:10px 14px;
  box-shadow:0 6px 18px rgba(255,79,139,.07)}
.rf-skor{background:linear-gradient(135deg,#ff4f8b,#ff8a5c);color:#fff;border:none;display:flex;flex-direction:column}
.rf-skor .n{font-size:42px;font-weight:800;line-height:1}
.rf-skor .n small{font-size:16px;font-weight:600;opacity:.85}
.rf-skor .s{font-size:18px;letter-spacing:2px;margin:3px 0 1px}
.rf-skor .t:first-child{font-size:13.5px;font-weight:700;opacity:1}
.rf-skor .t{font-size:11.5px;opacity:.9}
.rf-dist{flex:1;display:flex;flex-direction:column;justify-content:center;margin-top:8px;padding-top:8px;border-top:1px solid rgba(255,255,255,.35)}
.rf-dist .b{display:flex;align-items:center;gap:7px;font-size:11px;color:#fff;margin:3px 0}
.rf-dist .b span.l{width:24px;font-weight:700}
.rf-dist .tr{flex:1;height:7px;background:rgba(255,255,255,.3);border-radius:9px;overflow:hidden}
.rf-dist .tr i{display:block;height:100%;border-radius:9px;background:#fff}
.rf-dist .c{width:24px;text-align:right}
.rf-ct{font-size:13.5px;font-weight:700;color:#1c1633;padding-bottom:6px;border-bottom:1px solid #f1e9ee;margin-bottom:6px}
.rf-ct span{font-weight:500;color:#b0a9c0;font-size:11px;margin-left:6px}
.rf-s3{display:grid;grid-template-columns:repeat(3,1fr);align-items:center;height:calc(100% - 32px);min-height:100px}
.rf-si{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:8px;padding:0 4px}
.rf-si + .rf-si{border-left:1px solid #f1e9ee}
.rf-sn{font-size:20px;font-weight:300;color:#3a3550;display:flex;align-items:baseline;gap:10px;line-height:1}
.rf-sn span{font-size:12px;font-weight:500}
.rf-sn .pos{color:#2fae78}.rf-sn .net{color:#d99a00}.rf-sn .neg{color:#e8202a}
.rf-cap{font-size:10.5px;color:#7d7690;text-align:center}
.rf-tot{display:flex;flex-direction:column}
.rf-grafik{margin-top:auto;padding-top:6px}
.rf-gt{font-size:10.5px;color:#7d7690;font-weight:600;margin-bottom:4px}
.rf-gx{display:flex;justify-content:space-between;font-size:9.5px;color:#b0a9c0}
.rf-bigrow{display:flex;align-items:center;justify-content:space-between;gap:10px}
.rf-ikon{flex:0 0 auto;display:flex;align-items:center;justify-content:center}
.rf-gauge{text-align:center;line-height:1}
.rf-gl{font-size:12px;font-weight:800;margin-top:-2px}
.rf-gp{font-size:11.5px;font-weight:700;margin-top:4px}
.rf-gp span{font-size:10px;font-weight:500;opacity:.8}
.rf-big{font-size:32px;font-weight:300;color:#1c1633;line-height:1.1;margin-top:0}
.rf-naik{color:#17a34a;font-weight:600;font-size:11.5px;margin-top:2px}
.rf-naik span{display:block;color:#7d7690;font-weight:400;font-size:10.5px;margin-top:2px}
.rf-item{display:flex;gap:12px;padding:12px 14px;border:1px solid #f3dfe8;border-radius:16px;margin-bottom:12px;
  background:#fff;transition:box-shadow .2s,transform .2s}
.rf-item:hover{box-shadow:0 8px 22px rgba(255,79,139,.12);transform:translateY(-1px)}
.rf-av{flex:0 0 44px;height:44px;border-radius:50%;display:flex;align-items:center;justify-content:center;
  font-size:24px;line-height:1;border:3px solid #fff;box-shadow:0 3px 10px rgba(0,0,0,.15)}
.rf-body{flex:1;min-width:0}
.rf-top{display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;align-items:center}
.rf-nama{font-weight:700;color:#1c1633;font-size:13px}
.rf-nama span{font-weight:500;color:#7d7690;font-size:11.5px}
.rf-tgl{font-size:10.5px;color:#9a93ad}
.rf-bintang{font-size:15px;letter-spacing:2px;margin:3px 0}
.rf-label{display:inline-block;font-size:10.5px;font-weight:700;padding:2px 10px;border-radius:20px;margin-left:8px;
  letter-spacing:0;vertical-align:middle}
.rf-chip{display:inline-block;font-size:10.5px;padding:2px 9px;border-radius:20px;background:#fff0f5;
  color:#d6336c;border:1px solid #ffd3e2;margin:4px 6px 0 0}
.rf-quote{margin-top:6px;padding:8px 12px;background:#faf8fc;border-left:3px solid #ff4f8b;border-radius:0 10px 10px 0;
  font-size:12px;line-height:1.45;color:#4a4560;white-space:pre-wrap;overflow-wrap:anywhere}
[class*="st-key-hf_row_"]{position:relative}
[class*="st-key-hf_chat_"]{position:absolute;bottom:26px;right:62px;width:auto !important;z-index:2}
[class*="st-key-hf_chat_"] button{min-height:30px;padding:2px 12px;border:1px solid #f3dfe8;background:#fff;color:#c2556f;font-size:12px}
[class*="st-key-hf_chat_"] button:hover{background:#fff0f5;border-color:#ff4f8b;color:#e8202a}
[class*="st-key-hf_del_"]{position:absolute;bottom:26px;right:14px;width:auto !important;z-index:2}
[class*="st-key-hf_del_"] button{min-height:30px;padding:2px 8px;border:1px solid #f3dfe8;background:#fff;color:#c2556f}
[class*="st-key-hf_del_"] button:hover{background:#fff0f5;border-color:#ff4f8b;color:#e8202a}
.rf-tut{display:flex;align-items:center;gap:16px;background:#fff;border:1px solid #f3dfe8;border-radius:14px;padding:10px 16px;
  margin:0 0 12px;box-shadow:0 6px 18px rgba(255,79,139,.07)}
.rf-tut .ik{flex:0 0 46px;height:46px;border-radius:50%;background:#fff0f5;display:flex;align-items:center;justify-content:center}
.rf-tut .bd{flex:1;min-width:0}
.rf-tut .tt{font-size:13px;font-weight:700;color:#1c1633}
.rf-tut .tt span{font-weight:500;color:#b0a9c0;font-size:11px;margin-left:6px}
.rf-tut .tr{height:7px;background:#f4eef2;border-radius:7px;overflow:hidden;margin:6px 0 4px}
.rf-tut .tr i{display:block;height:100%;background:linear-gradient(90deg,#ff7aa2,#ff9f6b);border-radius:7px}
.rf-tut .ct{font-size:11px;color:#7d7690}
.rf-tut .pc{font-size:26px;font-weight:300;color:#e8508a;white-space:nowrap}
.rf-tut .pc small{font-size:11px;color:#9a93ad;margin-left:4px}
.rf-tut2{background:#fff;border:1px solid #f3dfe8;border-radius:14px;padding:14px 18px;margin:0 0 12px;box-shadow:0 6px 18px rgba(255,79,139,.07)}
.rf-tut2 .tt{font-size:14px;font-weight:700;color:#1c1633;margin-bottom:10px}
.rf-tut2 .tt span{font-weight:500;color:#9a93ad;font-size:11px;margin-left:6px}
.rf-tut2 .tiles{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:6px}
.rf-tut2 .tile{border-radius:12px;padding:10px 14px;display:flex;align-items:center;gap:12px}
.rf-tut2 .tile.ya{background:#eefaf4}.rf-tut2 .tile.bl{background:#fff4ea}
.rf-tut2 .tile .em{line-height:0;display:flex}
.rf-tut2 .tp .nb span{display:inline-flex;align-items:center;gap:4px}
.rf-tut2 .tile .no{font-size:30px;font-weight:700;line-height:1}
.rf-tut2 .tile.ya .no{color:#2fae78}.rf-tut2 .tile.bl .no{color:#d9822b}
.rf-tut2 .tile .lb{font-size:11px;color:#7d7690}
.rf-tut2 .tp{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:7px 2px;border-top:1px solid #f7eef2}
.rf-tut2 .tp .nm{font-size:12.5px;color:#1c1633;font-weight:600}
.rf-tut2 .tp .nb{display:flex;gap:14px;font-size:13px;font-weight:700;white-space:nowrap}
.rf-tut2 .tp .ya{color:#2fae78}.rf-tut2 .tp .bl{color:#d9822b}
.rf-tc{border-left:3px solid #ffb3c9;background:#fffafb;border-radius:0 8px 8px 0;padding:6px 10px;margin-bottom:6px;font-size:12px;color:#4a4560}
.rf-tc b{color:#1c1633}.rf-tc .ya{color:#2fae78;font-weight:700}.rf-tc .bl{color:#d9822b;font-weight:700}.rf-tc .tg{color:#9a93ad;font-size:10.5px;margin-left:6px}
.rf-kosong{text-align:center;color:#9a93ad;padding:34px 0}
</style>"""

_WARNA_RATING = {1: "#e5484d", 2: "#f76b15", 3: "#f5b400", 4: "#46a758", 5: "#12a594"}
_HASIL_FB_PER_HAL = 6


# Avatar hewan kawaii dipindah ke avatar_hewan.py (dipakai juga oleh pop-up Welcome)
from avatar_hewan import _HEWAN_SVG, _HEWAN_URUT, _hewan_avatar


def _smiley_svg(persen, jenis):
    # lingkaran wajah terisi dari bawah sesuai persen: "pos" hijau senyum, "net" kuning datar, "neg" merah cemberut
    warna, muda, gelap, mulut = {
        "pos": ("#5fcf9a", "#d6f5e6", "#1f6b4a", "M13 28q7 8 14 0"),
        "net": ("#f5b400", "#fbe3a0", "#7a5500", "M14 29h12"),
        "neg": ("#e8202a", "#f9b9bd", "#8f1018", "M13 31q7 -7 14 0"),
    }[jenis]
    return (f'<svg width="56" height="56" viewBox="0 0 40 40"><defs><linearGradient id="sm{jenis}" x1="0" y1="0" x2="0" y2="1">'
            f'<stop offset="{100 - persen:.1f}%" stop-color="{muda}"/><stop offset="{100 - persen:.1f}%" stop-color="{warna}"/></linearGradient></defs>'
            f'<circle cx="20" cy="20" r="19.4" fill="url(#sm{jenis})" stroke="{warna}" stroke-width="1.2"/>'
            f'<circle cx="13" cy="15" r="2.2" fill="{gelap}"/><circle cx="27" cy="15" r="2.2" fill="{gelap}"/>'
            f'<path d="{mulut}" stroke="{gelap}" stroke-width="2.4" fill="none" stroke-linecap="round"/></svg>')


def _garis_harian_svg(nilai, labels=None):
    # line chart kecil (area + garis + titik) jumlah feedback per hari
    w, h, pad = 220, 62, 6
    mx = max(max(nilai), 1)
    n = len(nilai)
    xs = [pad + i * (w - 2 * pad) / (n - 1) for i in range(n)]
    ys = [h - pad - (v / mx) * (h - 2 * pad) for v in nilai]
    # kurva halus (bezier dengan tangen horizontal di tiap titik): tidak ada lonjakan / overshoot di bawah garis dasar
    d = f"M{xs[0]:.1f} {ys[0]:.1f}"
    for i in range(1, n):
        mx_ = (xs[i - 1] + xs[i]) / 2
        d += f" C{mx_:.1f} {ys[i - 1]:.1f} {mx_:.1f} {ys[i]:.1f} {xs[i]:.1f} {ys[i]:.1f}"
    area = f"{d} L{xs[-1]:.1f} {h - pad} L{xs[0]:.1f} {h - pad} Z"
    # titik dibuat dari garis pendek ber-ujung bulat dengan vector-effect non-scaling-stroke: tetap BULAT walau svg diregangkan
    titik = "".join(f'<path d="M{x:.1f} {y:.1f}h0" stroke="#ff4f8b" stroke-width="9" stroke-linecap="round" vector-effect="non-scaling-stroke"/>'
                    f'<path d="M{x:.1f} {y:.1f}h0" stroke="#fff" stroke-width="4.5" stroke-linecap="round" vector-effect="non-scaling-stroke"/>'
                    for x, y, v in zip(xs, ys, nilai) if v > 0)
    # area hover transparan per hari -> tooltip bawaan browser (tanggal + jumlah feedback)
    lebar = (w - 2 * pad) / (n - 1)
    hover = "".join(
        f'<rect x="{x - lebar / 2:.1f}" y="0" width="{lebar:.1f}" height="{h}" fill="#ff4f8b" fill-opacity="0" '
        f'onmouseover="this.setAttribute(\'fill-opacity\',\'.08\')" onmouseout="this.setAttribute(\'fill-opacity\',\'0\')">'
        f'<title>{(labels[i] + ": ") if labels else ""}{v} feedback</title></rect>'
        for i, (x, v) in enumerate(zip(xs, nilai)))
    return (f'<svg viewBox="0 0 {w} {h}" width="100%" height="{h}" preserveAspectRatio="none">'
            '<defs><linearGradient id="gh" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#ff4f8b" stop-opacity=".30"/>'
            '<stop offset="1" stop-color="#ff4f8b" stop-opacity="0"/></linearGradient></defs>'
            f'<line x1="{pad}" y1="{h - pad}" x2="{w - pad}" y2="{h - pad}" stroke="#f1e9ee"/>'
            f'<path d="{area}" fill="url(#gh)"/>'
            f'<path d="{d}" fill="none" stroke="#ff4f8b" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round" vector-effect="non-scaling-stroke"/>'
            f'{titik}{hover}</svg>')


def _gauge_rating_html(rata):
    # gauge busur (terisi sesuai rata-rata rating / 5) + wajah di tengah + label di bawah
    import math as _m
    if rata >= 4.5:   warna, label, mood = "#17c98f", "Superb!", "senang"
    elif rata >= 3.5: warna, label, mood = "#46a758", "Great", "senang"
    elif rata >= 2.5: warna, label, mood = "#f5b400", "Okay", "datar"
    elif rata >= 1.5: warna, label, mood = "#f76b15", "Poor", "sedih"
    else:             warna, label, mood = "#e5484d", "Bad", "sedih"
    cx, cy, r, sapuan = 60, 54, 46, 240
    frac = max(0.0, min(1.0, rata / 5))

    def titik(f):
        t = _m.radians(210 - sapuan * f)
        return cx + r * _m.cos(t), cy - r * _m.sin(t)
    x0, y0 = titik(0); x1, y1 = titik(1); kx, ky = titik(frac)
    busur = f"M{x0:.1f} {y0:.1f} A{r} {r} 0 1 1 {x1:.1f} {y1:.1f}"
    mulut = {"senang": "M50 56q10 11 20 0Z", "datar": "M52 60h16", "sedih": "M52 63q8-8 16 0"}[mood]
    mulut_el = (f'<path d="{mulut}" fill="#fff"/>' if mood == "senang"
                else f'<path d="{mulut}" stroke="#fff" stroke-width="2.6" fill="none" stroke-linecap="round"/>')
    mata = ('<path d="M48 47q4-5 8 0M64 47q4-5 8 0" stroke="#fff" stroke-width="2.6" fill="none" stroke-linecap="round"/>'
            if mood == "senang" else '<circle cx="52" cy="48" r="2.6" fill="#fff"/><circle cx="68" cy="48" r="2.6" fill="#fff"/>')
    kilau = "".join(f'<path d="M{x} {y-3}v6M{x-3} {y}h6" stroke="{warna}" stroke-width="1.3" stroke-linecap="round"/>'
                    for x, y in ((38, 30), (84, 34), (88, 66)))
    return (f'<div class="rf-gauge"><svg viewBox="0 0 120 100" width="66" height="55">'
            f'<path d="{busur}" fill="none" stroke="#e7e3ea" stroke-width="5" stroke-linecap="round"/>'
            f'<path d="{busur}" fill="none" stroke="{warna}" stroke-width="5" stroke-linecap="round" pathLength="100" '
            f'stroke-dasharray="{frac * 100:.1f} 100"/>'
            f'<circle cx="{kx:.1f}" cy="{ky:.1f}" r="5" fill="#fff" stroke="{warna}" stroke-width="2.5"/>'
            f'<circle cx="{cx}" cy="{cy}" r="21" fill="{warna}"/>{mata}{mulut_el}{kilau}</svg>'
            f'<div class="rf-gl" style="color:{warna}">{label}</div>'
            f'<div class="rf-gp" style="color:{warna}">{frac * 100:.0f}% <span>of max score</span></div></div>')


def _bintang_html(n):
    n = int(n or 0)
    return (f'<span style="color:{_WARNA_RATING.get(n, "#ccc")}">' + "★" * n + "</span>"
            f'<span style="color:#e3dde8">' + "★" * (5 - n) + "</span>")


@st.cache_data(ttl=30, show_spinner=False)
def _ambil_hasil_feedback():
    r = requests.get(f"{SUPABASE_URL}/rest/v1/{TABLE_FEEDBACK}",
                     headers={**_SB_HEADERS, "Prefer": ""},
                     params={"select": "*", "order": "created_at.desc", "limit": 2000}, timeout=20)
    r.raise_for_status()
    return r.json()


@st.cache_data(ttl=30, show_spinner=False)
def _ambil_tutorial_feedback():
    r = requests.get(f"{SUPABASE_URL}/rest/v1/tutorial_feedback",
                     headers={**_SB_HEADERS, "Prefer": ""},
                     params={"select": "*", "order": "created_at.desc", "limit": 2000}, timeout=20)
    r.raise_for_status()
    return r.json()


@st.dialog("Delete tutorial feedback", width="small")
def _konfirmasi_hapus_tutorial_fb(tid, nama):
    st.markdown(f"Are you sure you want to delete the tutorial feedback from **{nama}**?")
    st.warning("This feedback will be permanently removed. This cannot be undone.")
    c_ya, c_batal = st.columns(2)
    if c_batal.button("Cancel", key="dlg_tf_batal", width="stretch"):
        st.rerun()
    if c_ya.button("Yes, delete", type="primary", key="dlg_tf_ya", width="stretch"):
        n, err = _sb_tabel_hapus("tutorial_feedback", {"id": f"eq.{tid}"})
        if err:
            st.error(f"Delete failed: {err}")
            return
        if n == 0:
            st.error("Supabase accepted the request but deleted 0 rows: tutorial_feedback has no DELETE policy for this API key (RLS).")
            return
        _ambil_tutorial_feedback.clear()
        st.session_state.pesan_toast = "Tutorial feedback deleted."
        st.rerun()


def _kartu_tutorial():
    # feedback tutorial (tabel tutorial_feedback) ditampilkan terpisah dari penilaian aplikasi
    import html as _h
    try:
        rows = _ambil_tutorial_feedback()
    except Exception as e:
        st.caption(f"Tutorial feedback belum bisa dimuat: {e}")
        return
    if not rows:
        st.markdown('<div class="rf-tut2"><div class="tt">Tutorial feedback <span>0 jawaban</span></div>'
                    '<div class="ct">Belum ada jawaban. Muncul setelah user menyelesaikan tutorial dan mengirim feedback.</div></div>',
                    unsafe_allow_html=True)
        return
    n = len(rows)
    ya = sum(1 for x in rows if x.get("membantu"))
    bl = n - ya
    from tutorial import _wajah_kawaii      # wajah kawaii yang sama dengan pilihan di popup feedback tutorial
    f_ya, f_bl = _wajah_kawaii("ya", 44), _wajah_kawaii("belum", 44)
    k_ya, k_bl = _wajah_kawaii("ya", 22), _wajah_kawaii("belum", 22)

    # ringkasan per tutorial (judul diambil dari baris terbaru supaya ikut kalau judulnya diganti)
    per = {}
    for x in rows:
        k = str(x.get("tutorial_key") or "-")
        d = per.setdefault(k, {"judul": x.get("tutorial_judul") or k, "ya": 0, "bl": 0})
        d["ya" if x.get("membantu") else "bl"] += 1
    baris_html = ""
    for k, d in sorted(per.items(), key=lambda kv: -(kv[1]["ya"] + kv[1]["bl"])):
        baris_html += (f'<div class="tp"><div class="nm">{_h.escape(str(d["judul"]))}</div>'
                       f'<div class="nb"><span class="ya">{k_ya}{d["ya"]}</span><span class="bl">{k_bl}{d["bl"]}</span></div></div>')
    st.markdown(
        f'<div class="rf-tut2"><div class="tt">Tutorial feedback <span>{n} jawaban</span></div>'
        f'<div class="tiles"><div class="tile ya"><div class="em">{f_ya}</div><div class="no">{ya}</div><div class="lb">Membantu</div></div>'
        f'<div class="tile bl"><div class="em">{f_bl}</div><div class="no">{bl}</div><div class="lb">Belum membantu</div></div></div>'
        f'{baris_html}</div>', unsafe_allow_html=True)

    komentar = rows   # semua jawaban (termasuk yang tanpa komentar) supaya bisa dihapus
    if komentar:
        with st.expander(f"Tutorial answers ({len(komentar)})", expanded=False):
            hanya_bl = st.toggle("Belum membantu saja", key="tf_hanya_bl")
            tampil = [x for x in komentar if not (hanya_bl and x.get("membantu"))]
            bisa_hapus = (st.session_state.get("user") or {}).get("tagging") in ("RSA", "BD SUPPORT", "BD_SUPPORT")   # sama dengan hapus feedback aplikasi
            for x in tampil[:30]:
                ok = bool(x.get("membantu"))
                kartu = (f'<div class="rf-tc"><b>{_h.escape(str(x.get("user") or "-"))}</b> '
                         f'<span class="{"ya" if ok else "bl"}">{"Membantu" if ok else "Belum membantu"}</span>'
                         f'<span class="tg">{_h.escape(str(x.get("tutorial_judul") or x.get("tutorial_key") or ""))}</span>'
                         f'<div>{_h.escape(str(x.get("komentar") or "").strip()) or "<i>(tanpa komentar)</i>"}</div></div>')
                tid = x.get("id")
                if bisa_hapus and tid is not None:
                    c_k, c_h = st.columns([20, 1], vertical_alignment="center", gap="small")
                    c_k.markdown(kartu, unsafe_allow_html=True)
                    if c_h.button(":material/delete:", key=f"tf_del_{tid}", help="Delete this comment"):
                        _konfirmasi_hapus_tutorial_fb(tid, str(x.get("user") or "-"))
                else:
                    st.markdown(kartu, unsafe_allow_html=True)
            if not tampil:
                st.caption("Tidak ada komentar.")


def tab_hasil_feedback():
    import html as _html
    ss = st.session_state
    ss.setdefault("hf_halaman", 1)
    st.markdown(_HASIL_FB_CSS, unsafe_allow_html=True)
    st.markdown('<div class="fb-judul">Feedback</div>'
                '<div class="fb-sub">What users say about the NOO &amp; SKU Mapping submission app</div>',
                unsafe_allow_html=True)
    try:
        data = _ambil_hasil_feedback()
    except Exception as e:
        st.error(f"Failed to load feedback: {e}")
        return
    # baris lama kategori "Tutorial" (sebelum ada tabel tutorial_feedback) tidak ikut statistik/rating aplikasi,
    # tapi tetap ditampilkan di daftar di bawah supaya bisa dihapus dari sini.
    lama_tutorial = [x for x in data if str(x.get("kategori") or "").strip() == "Tutorial"]
    data = [x for x in data if str(x.get("kategori") or "").strip() != "Tutorial"]
    if not data:
        _kartu_tutorial()
        st.markdown('<div class="rf-kosong">No app feedback yet.</div>', unsafe_allow_html=True)
        return
    try:
        peta = muat_distri_code_map()
    except Exception:
        peta = {}

    def _rating(x):
        try:
            return int(x.get("rating") or 0)
        except Exception:
            return 0

    total = len(data)
    rata = sum(_rating(x) for x in data) / total
    puas = sum(1 for x in data if _rating(x) >= 4) / total * 100
    jml = {n: sum(1 for x in data if _rating(x) == n) for n in range(1, 6)}
    bulat = int(round(rata))
    n_pos = jml[4] + jml[5]
    n_neg = jml[1] + jml[2]
    n_net = jml[3]
    pos_p, neg_p, net_p = n_pos / total * 100, n_neg / total * 100, n_net / total * 100
    harian, tgl_awal, tgl_akhir, label_hari = [0] * 14, "", "", None
    try:
        waktu_fb = pd.to_datetime(pd.Series([x.get("created_at") for x in data]), utc=True, errors="coerce").dt.tz_convert(ZONA_WAKTU)
        hari_ini = pd.Timestamp.now(tz=ZONA_WAKTU).normalize()
        selisih = (hari_ini - waktu_fb.dt.normalize()).dt.days
        harian = [int((selisih == 13 - k).sum()) for k in range(14)]      # 14 hari terakhir, lama -> baru
        tgl_awal = (hari_ini - pd.Timedelta(days=13)).strftime("%d %b")
        tgl_akhir = hari_ini.strftime("%d %b")
        label_hari = [(hari_ini - pd.Timedelta(days=13 - k)).strftime("%d %b") for k in range(14)]
    except Exception:
        pass
    try:
        sekarang = pd.Timestamp.now(tz="UTC")
        minggu = int((pd.to_datetime(pd.Series([x.get("created_at") for x in data]), utc=True, errors="coerce")
                      >= sekarang - pd.Timedelta(days=7)).sum())
    except Exception:
        minggu = 0
    dist = "".join(
        f'<div class="b"><span class="l">{n}★</span><div class="tr"><i style="width:{jml[n] / total * 100:.0f}%"></i></div>'
        f'<span class="c">{jml[n]}</span></div>' for n in (5, 4, 3, 2, 1))

    def _s_item(n, p, jenis, cap):
        return (f'<div class="rf-si">{_smiley_svg(p, jenis)}<div class="rf-sn">{n}<span class="{jenis}">{p:.0f}%</span></div>'
                f'<div class="rf-cap">{cap}</div></div>')
    st.markdown(
        '<div class="rf-hero">'
        f'<div class="rf-card rf-skor"><div class="t">Average rating</div><div class="n">{rata:.1f}<small> / 5</small></div>'
        f'<div class="s">{"★" * bulat}{"☆" * (5 - bulat)}</div><div class="t">from {total} response(s)</div>'
        f'<div class="rf-dist">{dist}</div></div>'
        f'<div class="rf-card rf-sent"><div class="rf-ct">Sentiment <span>All time</span></div><div class="rf-s3">'
        + _s_item(n_pos, pos_p, "pos", "Positive (4–5★)") + _s_item(n_net, net_p, "net", "Neutral (3★)")
        + _s_item(n_neg, neg_p, "neg", "Negative (1–2★)") +
        '</div></div>'
        f'<div class="rf-card rf-tot"><div class="rf-ct">Feedback <span>All time</span></div>'
        f'<div class="rf-bigrow"><div class="rf-big">{total}</div><div class="rf-ikon">{_gauge_rating_html(rata)}</div></div>'
        f'<div class="rf-naik">▲ +{minggu} <span>received in the last 7 days</span></div>'
        f'<div class="rf-grafik"><div class="rf-gt">Last 14 days</div>{_garis_harian_svg(harian, label_hari)}'
        f'<div class="rf-gx"><span>{tgl_awal}</span><span>{tgl_akhir}</span></div></div></div></div>', unsafe_allow_html=True)

    _kartu_tutorial()
    opsi = ["All", "5★", "4★", "3★", "2★", "1★"]
    c_f, c_reg, c_c = st.columns([3, 1, 2], vertical_alignment="center")
    pilih = c_f.segmented_control("Rating", opsi, key="hf_filter", label_visibility="collapsed",
                                  on_change=lambda: ss.update(hf_halaman=1)) or "All"
    f_region_hf = c_reg.selectbox("Region", ["All Region"] + _shared.daftar_region(), key="hf_region",
                                  label_visibility="collapsed", on_change=lambda: ss.update(hf_halaman=1))
    kata = c_c.text_input("Search", key="hf_cari", placeholder="Search user, category, comment...",
                          label_visibility="collapsed", on_change=lambda: ss.update(hf_halaman=1))

    def _cocok(x):
        if pilih != "All" and _rating(x) != int(pilih[0]):
            return False
        if f_region_hf != "All Region" and _shared.region_dari_kode(x.get(KOLOM_FB_USER)) != f_region_hf:
            return False
        if kata:
            u = str(x.get(KOLOM_FB_USER) or "").upper()
            gab = f'{u} {(peta.get(u) or {}).get("distributor", "")} {x.get("kategori") or ""} ' \
                  f'{x.get("keterangan") or ""} {x.get("other_feedback") or ""}'
            return kata.lower() in gab.lower()
        return True

    semua_daftar = sorted(data + lama_tutorial, key=lambda x: str(x.get("created_at") or ""), reverse=True)
    tampil = [x for x in semua_daftar if _cocok(x)]
    bisa_hapus = (ss.get("user") or {}).get("tagging") in ("RSA", "BD SUPPORT", "BD_SUPPORT")
    bisa_balas = (ss.get("user") or {}).get("tagging") in PERAN_BALAS
    _chat_counts = hitung_balasan() if bisa_balas else {}
    n_hal = max(1, math.ceil(len(tampil) / _HASIL_FB_PER_HAL))
    ss.hf_halaman = min(max(1, ss.hf_halaman), n_hal)
    awal = (ss.hf_halaman - 1) * _HASIL_FB_PER_HAL
    if not tampil:
        st.markdown('<div class="rf-kosong">No feedback matches.</div>', unsafe_allow_html=True)
    for x in tampil[awal:awal + _HASIL_FB_PER_HAL]:
        r = _rating(x)
        kode = str(x.get(KOLOM_FB_USER) or "-").strip()
        kode = kode if kode.upper().startswith("RSA - ") else kode.upper()
        distri = (peta.get(kode) or {}).get("distributor", "")
        warna = _WARNA_RATING.get(r, "#999")
        tgl = ""
        try:
            w = pd.to_datetime(x.get("created_at"), utc=True).tz_convert(ZONA_WAKTU)
            tgl = f'{w.strftime("%b")} {w.day}, {w.year} • {w.strftime("%H:%M")}'
        except Exception:
            pass
        chips = "".join(f'<span class="rf-chip">{_html.escape(k.strip())}</span>'
                        for k in str(x.get("kategori") or "").split(",") if k.strip())
        if x.get("other_feedback"):
            chips += f'<span class="rf-chip">Other: {_html.escape(str(x["other_feedback"]))}</span>'
        fid = x.get("id")
        n_chat = _chat_counts.get(fid, 0)
        if n_chat:
            chips += f'<span class="rf-chip" style="background:#e8f7ee;color:#16803c">💬 {n_chat} message{"s" if n_chat > 1 else ""}</span>'
        with st.container(key=f"hf_row_{fid}" if fid is not None else None):
          st.markdown(
            f'<div class="rf-item"><div class="rf-av" style="background:{warna}">{_hewan_avatar(kode)}</div>'
            f'<div class="rf-body"><div class="rf-top"><div class="rf-nama">{_html.escape(kode)}'
            + (f' <span>· {_html.escape(distri)}</span>' if distri else '') +
            f'</div><div class="rf-tgl">{tgl}</div></div>'
            f'<div class="rf-bintang">{_bintang_html(r)}<span class="rf-label" style="background:{warna}22;color:{warna}">'
            f'{_html.escape(str(x.get("interpretasi") or ""))}</span></div>'
            f'{chips}'
            + (f'<div class="rf-quote">{_html.escape(str(x["keterangan"]))}</div>' if x.get("keterangan") else '') +
            '</div></div>', unsafe_allow_html=True)
          if fid is not None and bisa_hapus:
            if st.button(":material/delete:", key=f"hf_del_{fid}", help="Delete this feedback"):
                _konfirmasi_hapus_feedback(fid, kode)
          if fid is not None and bisa_balas:
            if st.button(":material/chat: Reply", key=f"hf_chat_{fid}", help="Reply to this feedback"):
                dialog_chat_bd(fid, str(x.get(KOLOM_FB_USER) or "").strip(), str(x.get("keterangan") or ""), r)

    with st.container(key="fb_footer"):              # CSS yang sama dengan pagination Help & Support (1 baris, tombol kecil)
        b0, b1, b2, b3 = st.columns([10, 1, 1, 1], gap="xxsmall", vertical_alignment="center")
        b0.markdown(f'<div class="fb-info">Showing {awal + 1 if tampil else 0}-'
                    f'{min(awal + _HASIL_FB_PER_HAL, len(tampil))} of {len(tampil)} feedback</div>',
                    unsafe_allow_html=True)
        b1.button("‹", key="fb_prev", on_click=lambda: ss.update(hf_halaman=ss.hf_halaman - 1),
                  disabled=ss.hf_halaman <= 1, width="stretch")
        b2.button(str(ss.hf_halaman), key="fb_cur", disabled=True, width="stretch")
        b3.button("›", key="fb_next", on_click=lambda: ss.update(hf_halaman=ss.hf_halaman + 1),
                  disabled=ss.hf_halaman >= n_hal, width="stretch")


# ── Grafik native (Vega/Altair, tanpa unduh library dari CDN & tanpa iframe) ──
@st.cache_data(max_entries=6, show_spinner=False)
def nama_file_unduh(awal: str, filter_aktif: list) -> str:
    """Nama file unduhan mengikuti filter aktif, mis. hasil_sku_mapping_G2G_NotYet_20261201_145230.xlsx.
    filter_aktif = nilai filter yang BUKAN default (yang kosong / 'All ...' dilewati). Stempel waktu WIB (tanpa ':' karena
    tidak boleh ada di nama file). Dihitung saat halaman dirender, jadi menunjukkan waktu data terakhir ditampilkan."""
    bagian = []
    for v in filter_aktif:
        v = re.sub(r"[^A-Za-z0-9_]+", "", str(v or ""))[:24]       # buang spasi/simbol, batasi panjang
        if v:
            bagian.append(v)
    stempel = datetime.datetime.now(ZONA_WAKTU).strftime("%Y%m%d_%H%M%S")
    return "_".join([awal] + bagian + [stempel]) + ".xlsx"

def _excel_cache(df, startrow=1):
    return hasil_ke_excel(df, startrow=startrow)


# ═══════════════════════════════════════
# SLA PERFORMANCE (waktu proses NOO)
# ═══════════════════════════════════════
def _fmt_durasi(jam) -> str:
    if jam is None or pd.isna(jam):
        return "-"
    if jam < 1:
        return f"{jam * 60:.0f} min"
    if jam < 48:
        return f"{jam:.1f} h"
    return f"{jam / 24:.1f} d"


_TPL_CHART = """
<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<canvas id="__ID__" style="max-height:__H__px"></canvas>
<script>
const plug = { id:'plug', afterDatasetsDraw(c){ const ctx=c.ctx; ctx.save(); ctx.font='700 11px "Source Sans 3",sans-serif'; ctx.fillStyle='#334155';
  const ds=c.data.datasets[0]; const tot=ds.data.reduce((a,b)=>a+b,0)||1; const donat=c.config.type==='doughnut'; const horiz=c.options.indexAxis==='y';
  c.getDatasetMeta(0).data.forEach((el,i)=>{ const v=ds.data[i]; if(v==null) return;
    if(donat){ if(!v) return; const a=(el.startAngle+el.endAngle)/2, r=el.outerRadius+13; ctx.textAlign='center'; ctx.textBaseline='middle';
      ctx.fillText(Math.round(v/tot*100)+'%', el.x+Math.cos(a)*r, el.y+Math.sin(a)*r); }
    else { const t=Number.isInteger(v)?v:v.toFixed(1); ctx.textBaseline='middle';
      if(horiz){ ctx.textAlign='left'; ctx.fillText(t, el.x+6, el.y); } else { ctx.textAlign='center'; ctx.fillText(t, el.x, el.y-9); } }
  }); ctx.restore(); } };
Chart.defaults.font.family='"Source Sans 3","Source Sans Pro",sans-serif';Chart.defaults.color='#475569';
const cfg = __CFG__;
cfg.plugins = [plug];
document.fonts.load('12px "Source Sans 3"').finally(()=>new Chart(document.getElementById('__ID__'), cfg));
</script>"""


_TPL_CHART_BAR = _TPL_CHART.replace('<canvas id="__ID__" style="max-height:__H__px"></canvas>',
                                    '<div style="position:relative;height:__H__px"><canvas id="__ID__"></canvas></div>')


def _html_chart(cid: str, jenis: str, labels: list, values: list, warna, tinggi: int = 150) -> str:
    """jenis: 'donut' (label di luar = persentase), 'bar' (horizontal) atau 'kolom' (vertikal): angka di ujung batang."""
    warna = warna if isinstance(warna, list) else [warna] * len(values)
    if jenis == "donut":
        cfg = {"type": "doughnut",
               "data": {"labels": labels, "datasets": [{"data": values, "backgroundColor": warna, "borderWidth": 1}]},
               "options": {"responsive": True, "layout": {"padding": 18},
                           "plugins": {"legend": {"position": "right", "labels": {"font": {"size": 10}, "boxWidth": 10, "padding": 6}}}}}
    else:
        horiz = jenis == "bar"
        cfg = {"type": "bar",
               "data": {"labels": labels, "datasets": [{"data": values, "backgroundColor": warna, "borderRadius": 4}]},
               "options": {"indexAxis": "y" if horiz else "x", "responsive": True,
                           "layout": {"padding": {"right": 30} if horiz else {"top": 16}},
                           "plugins": {"legend": {"display": False}},
                           "scales": {"x": {"grid": {"display": False}, "ticks": {"font": {"size": 10}}},
                                      "y": {"grid": {"display": False}, "ticks": {"font": {"size": 10}}, "beginAtZero": True}}}}
    if jenis == "bar":
        cfg["options"]["maintainAspectRatio"] = False
        cfg["options"]["scales"]["y"]["ticks"]["autoSkip"] = False
        cfg["options"]["layout"]["padding"]["bottom"] = 4
        return _TPL_CHART_BAR.replace("__ID__", cid).replace("__H__", str(tinggi_bar(len(labels)) - 10)).replace("__CFG__", json.dumps(cfg))
    return (_TPL_CHART.replace("__ID__", cid).replace("__H__", str(tinggi - 10)).replace("__CFG__", json.dumps(cfg)))


def tinggi_bar(n: int) -> int:
    """Tinggi grafik batang horizontal: 28 px per batang (min. 150) supaya batang tidak berdesakan."""
    return max(150, 28 * n + 50)


def _kartu_sla(judul, nilai, sub="", tema="abu") -> str:
    T = {"abu": ("#f8fafc", "#e2e8f0", "#64748b", "#0f172a"), "hijau": ("#f0fdf4", "#bbf7d0", "#15803d", "#166534"),
         "merah": ("#fff1f2", "#fecdd3", "#be123c", "#9f1239"), "biru": ("#eff6ff", "#bfdbfe", "#1d4ed8", "#1e3a8a"),
         "kuning": ("#fefce8", "#fde68a", "#a16207", "#854d0e"), "ungu": ("#f5f3ff", "#ddd6fe", "#6d28d9", "#4c1d95")}[tema]
    return (f'<div style="background:{T[0]};border:1px solid {T[1]};border-radius:10px;padding:9px 12px;min-height:84px;box-sizing:border-box">'
            f'<div style="font-size:0.75rem;color:{T[2]};font-weight:500;margin-bottom:3px">{judul}</div>'
            f'<div style="font-size:1.35rem;font-weight:800;color:{T[3]};line-height:1.1">{nilai}</div>'
            f'<div style="font-size:0.66rem;color:{T[2]};margin-top:3px">{sub}</div></div>')


def _judul_grafik(teks: str):
    st.markdown(f'<p style="font-size:0.85rem;font-weight:700;color:#334155;text-align:center;margin:0 0 6px 0">{teks}</p>',
                unsafe_allow_html=True)


def halaman_sla():
    """SLA / performa proses NOO: Submit -> Generate ID, antrean Need Review, menunggu DMS, dan (bila tercatat) DMS Done / Basis Done."""
    ss = st.session_state
    st.markdown(komponen.html_header("SLA Performance", "How fast NOO stores are processed: submission to Generate ID, review backlog and DMS.",
                                      ":material/timer:"), unsafe_allow_html=True)
    with st.spinner("Loading SLA data..."):
        df = ambil_data_dashboard()["noo"]
    if df.empty:
        st.info("No NOO data yet."); return
    norm = lambda x: re.sub(r"[^a-z0-9]", "", str(x).lower())
    peta = {norm(c): c for c in df.columns}
    c_created, c_gen, c_tag = peta.get("createdat"), peta.get("generatedat"), peta.get("tagging")
    c_distri = peta.get("groupname") or peta.get("customerstorename")
    c_code, c_name, c_cc = peta.get("customerstorecode"), peta.get("storename"), peta.get("customercode")
    c_dms, c_basis = peta.get("dmsdoneat"), peta.get("basisdoneat")       # kolom opsional (sql_sla_timestamps.sql)
    if not (c_created and c_tag):
        st.error("Columns created_at / tagging not found in INPUT_NOO."); return

    d = df.copy()
    d["_dibuat"] = ke_wib_naive(d[c_created])
    d["_gen"] = ke_wib_naive(d[c_gen]) if c_gen else pd.NaT
    d["_dms"] = ke_wib_naive(d[c_dms]) if c_dms else pd.NaT
    d["_basis"] = ke_wib_naive(d[c_basis]) if c_basis else pd.NaT
    d["_tag"] = d[c_tag].astype(str).str.strip().replace(_shared.ALIAS_STATUS)
    d["_distri"] = d[c_distri].fillna("").astype(str).str.strip() if c_distri else ""
    d["_brand"] = (d[c_cc].astype(str).str.strip().str[:2].map({"12": "G2G", "17": "NXP"}).fillna("Other") if c_cc else "Other")
    now = datetime.datetime.now(ZONA_WAKTU).replace(tzinfo=None)

    # ── Filter ──
    hari_ini = now.date()
    f0, f1, f2, f3, f4, f5, f6 = st.columns([1, 1, 1, 1, 1, 1, 0.7])
    f_region = f0.selectbox("Region", ["All Region"] + _shared.daftar_region(), key="sla_region")
    opsi_d = ["All Distributor"] + [x for x in daftar_distributor()
                                    if f_region == "All Region" or _shared.region_grup(x) == f_region]
    if ss.get("sla_distri") not in opsi_d:
        ss["sla_distri"] = "All Distributor"
    f_distri = f1.selectbox("Distributor", opsi_d, key="sla_distri")
    f_brand = f2.selectbox("Brand", ["All Brand", "G2G", "NXP"], key="sla_brand")
    t_dari = f3.date_input("Submitted from", value=hari_ini - datetime.timedelta(days=30), key="sla_dari", format="YYYY-MM-DD")
    t_sampai = f4.date_input("Submitted to", value=hari_ini, key="sla_sampai", format="YYYY-MM-DD")
    target_gen = f5.number_input("SLA target (hours)", min_value=1, max_value=720, value=24, step=1, key="sla_target",
                                 help="Generate ID counts as ON TIME when it is done within this many hours after submission.")
    with f6:
        st.markdown('<div style="height:1.7rem"></div>', unsafe_allow_html=True)
        if st.button(":material/refresh: Refresh", key="sla_refresh", width="stretch"):
            ambil_data_dashboard.clear(); segarkan_sheet_distributor(); st.rerun()

    m = (d["_dibuat"].dt.date >= t_dari) & (d["_dibuat"].dt.date <= t_sampai)
    if f_region != "All Region":
        _r = {v: _shared.region_grup(v) for v in d["_distri"].unique()}
        m &= d["_distri"].map(_r) == f_region
    if f_distri != "All Distributor":
        m &= d["_distri"].str.lower().str.startswith(f_distri.strip().lower())
    if f_brand != "All Brand":
        m &= d["_brand"] == f_brand
    d = d[m]
    if d.empty:
        st.info("No NOO data for these filters."); return

    # ── Hitung ──
    sudah_gen = d[d["_gen"].notna()].copy()
    sudah_gen["_jam"] = (sudah_gen["_gen"] - sudah_gen["_dibuat"]).dt.total_seconds() / 3600
    dipakai_ulang = int((sudah_gen["_jam"] < 0).sum())            # ID dipakai ulang dari toko yang sama (generated_at < created_at)
    sudah_gen = sudah_gen[sudah_gen["_jam"] >= 0]
    jam = sudah_gen["_jam"]
    tepat = int((jam <= target_gen).sum())
    pct_tepat = round(tepat / len(jam) * 100) if len(jam) else 0

    review = d[d["_tag"] == STATUS_REVIEW].copy()
    review["_umur"] = (now - review["_dibuat"]).dt.total_seconds() / 3600
    tunggu_dms = d[d["_tag"] == STATUS_VALID].copy()
    tunggu_dms["_umur"] = (now - tunggu_dms["_gen"].fillna(tunggu_dms["_dibuat"])).dt.total_seconds() / 3600

    st.markdown('<hr style="margin:8px 0 14px 0;border:none;border-top:1px solid #e2e8f0">', unsafe_allow_html=True)
    st.markdown('<p style="font-size:1.05rem;font-weight:700;color:#0f172a;margin-bottom:10px">Submission → Generate ID</p>',
                unsafe_allow_html=True)
    kartu = "".join([
        _kartu_sla("Stores submitted", f"{len(d):,}", f"{len(sudah_gen):,} already have a Store ID"),
        _kartu_sla("Average time", _fmt_durasi(jam.mean()) if len(jam) else "-", "submission → Generate ID", "biru"),
        _kartu_sla("Median", _fmt_durasi(jam.median()) if len(jam) else "-", "typical store", "biru"),
        _kartu_sla("P90 (slowest 10%)", _fmt_durasi(jam.quantile(0.9)) if len(jam) else "-", "90% done within this time", "ungu"),
        _kartu_sla(f"On time (≤ {target_gen} h)", f"{pct_tepat}%" if len(jam) else "-", f"{tepat:,} of {len(jam):,} stores",
                   "hijau" if pct_tepat >= 80 else ("kuning" if pct_tepat >= 50 else "merah")),
        _kartu_sla("Fastest / slowest", f"{_fmt_durasi(jam.min())} / {_fmt_durasi(jam.max())}" if len(jam) else "-", "", "abu"),
    ])
    st.markdown(f'<div style="display:grid;grid-template-columns:repeat(6,1fr);gap:8px;margin-bottom:10px">{kartu}</div>',
                unsafe_allow_html=True)
    if dipakai_ulang:
        st.caption(f"{dipakai_ulang} store(s) reused an existing Store ID (generated before submission) and are not counted.")

    g1, g2, g3 = st.columns(3)
    with g1:
        with st.container(key="g_sla1"):
            _judul_grafik("On time vs late")
            if len(jam):
                st.components.v1.html(_html_chart("sla_donut", "donut", ["On time", "Late"], [tepat, len(jam) - tepat],
                                                  ["#475569", "#cbd5e1"]), height=150)
            else:
                st.caption("No Generate ID data yet.")
    with g2:
        with st.container(key="g_sla2"):
            _judul_grafik("Time to Generate ID (number of stores)")
            if len(jam):
                batas = [(0, 1, "≤ 1 h"), (1, 4, "1–4 h"), (4, 24, "4–24 h"), (24, 72, "1–3 d"), (72, 168, "3–7 d"), (168, 1e9, "> 7 d")]
                nilai = [int(((jam > lo) & (jam <= hi)).sum()) for lo, hi, _ in batas]
                nilai[0] += int((jam == 0).sum())
                st.components.v1.html(_html_chart("sla_dist", "kolom", [x[2] for x in batas], nilai, "#94a3b8", 150), height=150)
            else:
                st.caption("No Generate ID data yet.")
    with g3:
        with st.container(key="g_sla3"):
            _judul_grafik("Slowest distributors (avg hours to Generate ID)")
            if len(jam):
                per = (sudah_gen[sudah_gen["_distri"] != ""].groupby("_distri")["_jam"].mean().sort_values(ascending=False).head(8))
                lab = [x if len(x) <= 26 else x[:25] + "…" for x in per.index]
                st.components.v1.html(_html_chart("sla_distri", "bar", lab, [round(v, 1) for v in per.values], "#64748b", 150),
                                      height=tinggi_bar(len(lab)))
            else:
                st.caption("No Generate ID data yet.")

    st.markdown('<hr style="margin:18px 0 14px 0;border:none;border-top:1px solid #e2e8f0">', unsafe_allow_html=True)
    st.markdown('<p style="font-size:1.05rem;font-weight:700;color:#0f172a;margin-bottom:10px">Waiting in the process (backlog)</p>',
                unsafe_allow_html=True)
    kartu2 = "".join([
        _kartu_sla("Need Review", f"{len(review):,}", f"avg waiting {_fmt_durasi(review['_umur'].mean())}" if len(review) else "none waiting", "merah"),
        _kartu_sla("Oldest Need Review", _fmt_durasi(review["_umur"].max()) if len(review) else "-", "since submission", "merah"),
        _kartu_sla("Generate ID, waiting DMS", f"{len(tunggu_dms):,}", f"avg waiting {_fmt_durasi(tunggu_dms['_umur'].mean())}" if len(tunggu_dms) else "none waiting", "hijau"),
        _kartu_sla("Oldest waiting DMS", _fmt_durasi(tunggu_dms["_umur"].max()) if len(tunggu_dms) else "-", "since Store ID was generated", "hijau"),
        _kartu_sla("DMS Done", f"{int((d['_tag'] == _shared.STATUS_DMS).sum()):,}", "", "biru"),
        _kartu_sla("DMS & Basis Done", f"{int((d['_tag'] == _shared.STATUS_BASIS).sum()):,}", "", "ungu"),
    ])
    st.markdown(f'<div style="display:grid;grid-template-columns:repeat(6,1fr);gap:8px;margin-bottom:10px">{kartu2}</div>',
                unsafe_allow_html=True)

    b1, b2 = st.columns(2)
    umur_bucket = [(0, 24, "< 1 d"), (24, 72, "1–3 d"), (72, 168, "3–7 d"), (168, 1e9, "> 7 d")]
    with b1:
        with st.container(key="g_sla4"):
            _judul_grafik("Need Review: how long they have waited")
            if len(review):
                st.components.v1.html(_html_chart("sla_rev", "kolom", [x[2] for x in umur_bucket],
                                                  [int(((review["_umur"] >= lo) & (review["_umur"] < hi)).sum()) for lo, hi, _ in umur_bucket],
                                                  "#64748b", 150), height=150)
            else:
                st.caption("No Need Review stores waiting.")
    with b2:
        with st.container(key="g_sla5"):
            _judul_grafik("Generate ID: how long they have waited for DMS")
            if len(tunggu_dms):
                st.components.v1.html(_html_chart("sla_dmswait", "kolom", [x[2] for x in umur_bucket],
                                                  [int(((tunggu_dms["_umur"] >= lo) & (tunggu_dms["_umur"] < hi)).sum()) for lo, hi, _ in umur_bucket],
                                                  "#94a3b8", 150), height=150)
            else:
                st.caption("No Generate ID stores waiting for DMS.")

    # ── DMS: butuh kolom dms_done_at / basis_done_at ──
    st.markdown('<hr style="margin:18px 0 14px 0;border:none;border-top:1px solid #e2e8f0">', unsafe_allow_html=True)
    st.markdown('<p style="font-size:1.05rem;font-weight:700;color:#0f172a;margin-bottom:10px">Generate ID → DMS</p>', unsafe_allow_html=True)
    if not (c_dms or c_basis):
        st.info("DMS timestamps are not recorded yet. Run sql_sla_timestamps.sql in Supabase: from then on the app records when each "
                "store becomes DMS Done / DMS & Basis Done, and this section fills in automatically.")
    else:
        kk = []
        for judul_k, kolom_k, tema in (("Generate ID → DMS Done", "_dms", "biru"), ("Generate ID → DMS & Basis Done", "_basis", "ungu")):
            x = d[d[kolom_k].notna() & d["_gen"].notna()]
            jam_k = ((x[kolom_k] - x["_gen"]).dt.total_seconds() / 3600).clip(lower=0)
            kk.append(_kartu_sla(judul_k, _fmt_durasi(jam_k.mean()) if len(jam_k) else "-",
                                 f"average · {len(jam_k):,} stores recorded" if len(jam_k) else "no data recorded yet", tema))
        st.markdown(f'<div style="display:grid;grid-template-columns:repeat(6,1fr);gap:8px;margin-bottom:10px">{"".join(kk)}</div>',
                    unsafe_allow_html=True)

    # ── Tabel antrean terlama ──
    with st.expander("Oldest stores still waiting (top 20)", expanded=False):
        gab = pd.concat([review.assign(_tahap="Need Review"), tunggu_dms.assign(_tahap="Generate ID, waiting DMS")])
        if gab.empty:
            st.info("Nothing waiting.")
        else:
            gab = gab.sort_values("_umur", ascending=False).head(20)
            tampil = pd.DataFrame({"Stage": gab["_tahap"], "Store Code": gab[c_code] if c_code else "", "Store Name": gab[c_name] if c_name else "",
                                   "Distributor": gab["_distri"], "Waiting": gab["_umur"].map(_fmt_durasi),
                                   "Submitted": gab["_dibuat"].dt.strftime("%d %b %Y %H:%M")})
            st.dataframe(tampil, hide_index=True, width="stretch")
    st.caption("Times are calendar hours (weekends and holidays included), counted from the submission time shown in the app (WIB).")


def halaman_dashboard_tabs():
    # st.tabs selalu kembali ke tab pertama (Dashboard) setiap halaman dirender ulang penuh (st.rerun, toast, dll.).
    # Pilihan tampilan disimpan di session_state, jadi Feedback tetap di Feedback.
    ss = st.session_state
    opsi = [":material/trending_up: Dashboard SKU & NOO", ":material/chat: Help & Support", ":material/star: Feedback",
            ":material/timer: SLA Performance"]
    # key widget HARUS beda dari key container "dash_view" (yang dipakai CSS), kalau sama -> DuplicateElementKey
    if ss.get("dash_view_pilih") not in opsi:
        ss["dash_view_pilih"] = ss.get("_dash_view_terakhir", opsi[0])      # klik ulang pilihan aktif = None -> pertahankan
    with st.container(key="dash"):
        with st.container(key="dash_view"):
            st.segmented_control("View", opsi, key="dash_view_pilih", label_visibility="collapsed")
        ss["_dash_view_terakhir"] = ss["dash_view_pilih"]
        idx = opsi.index(ss["dash_view_pilih"])
        # Anti "jejak" tampilan tab lain: st.empty() langsung mengosongkan isi tab sebelumnya (tidak menunggu skrip selesai),
        # dan container ber-key per tab membuat tiap tab punya elemen sendiri, jadi tidak ada elemen lama yang tercampur/pudar.
        slot = st.empty()
        with slot.container(key=f"dash_isi_{idx}"):
            if idx == 1:
                tab_feedback()
            elif idx == 2:
                tab_hasil_feedback()
            elif idx == 3:
                halaman_sla()
            else:
                halaman_dashboard()


@st.dialog("Registered users", width="large")
def dialog_daftar_user():
    """Daftar semua akun terdaftar (tabel users): username, email, peran, distributor. Password tidak dibaca."""
    try:
        users = _sb_users_list()
    except Exception as e:
        st.error(f"Failed to load users: {e}")
        return
    _lbl = {"SPV": "SPV", "Admin Distributor": "Admin", "RSA": "RSA", "BD SUPPORT": "BD Support", "BD_SUPPORT": "BD Support"}
    try:
        peta_distri = _shared.muat_distri_code_map()
    except Exception:
        peta_distri = {}
    baris = []
    for u in users:
        uname = str(u.get("username") or "").strip()
        tag = str(u.get("tagging") or "").strip()
        baris.append({"Username": uname.upper(), "Email": u.get("email") or "-",
                      "Role": _lbl.get(tag, tag or "-"),
                      "Distributor": (peta_distri.get(uname.upper()) or {}).get("distributor", "") or "-"})
    df = pd.DataFrame(baris, columns=["Username", "Email", "Role", "Distributor"])
    c1, c2 = st.columns([2, 1])
    cari = c1.text_input("Search", placeholder="Username, email or distributor...", key="du_cari")
    peran = c2.selectbox("Role", ["All roles"] + sorted(df["Role"].unique()), key="du_peran")
    if cari.strip():
        q = cari.strip().upper()
        df = df[df.apply(lambda r: q in " ".join(map(str, r.values)).upper(), axis=1)]
    if peran != "All roles":
        df = df[df["Role"] == peran]
    st.caption(f"{len(df):,} of {len(users):,} users")
    st.dataframe(df, hide_index=True, width="stretch", height=min(len(df) * 35 + 38, 460))

def halaman_dashboard():
    ss = st.session_state
    st.markdown(komponen.html_header("Dashboard","Monitor NOO submission & SKU Mapping coverage.",":material/trending_up:"),
                unsafe_allow_html=True)
    with st.spinner("Loading dashboard data..."):
        data = ambil_data_dashboard()
    df_noo = data["noo"]
    df_sku = data["sku"]

    norm = lambda s: re.sub(r"[^a-z0-9]","",str(s).lower())
    peta_noo = {norm(c):c for c in df_noo.columns} if not df_noo.empty else {}
    peta_sku = {norm(c):c for c in df_sku.columns} if not df_sku.empty else {}

    col_tagging     = peta_noo.get("tagging")
    col_distri      = peta_noo.get("groupname") or peta_noo.get("customerstorename") or peta_noo.get("distributor")
    col_city        = peta_noo.get("city")
    col_created_noo = peta_noo.get("createdat") or peta_noo.get("created_at")
    col_cc_sku      = peta_sku.get("customercode") or peta_sku.get("customer_code")
    col_prod_sku    = peta_sku.get("product")
    col_cpc_sku     = peta_sku.get("customerproductcode") or peta_sku.get("customer_product_code")
    col_cpn_sku     = peta_sku.get("customerproductname") or peta_sku.get("customer_product_name")
    col_created_sku = peta_sku.get("createdat") or peta_sku.get("created_at")
    col_tagging_sku = peta_sku.get("tagging")

    if not df_sku.empty and col_cc_sku:
        df_sku = df_sku.copy()
        df_sku["_brand"] = df_sku[col_cc_sku].astype(str).apply(_brand_dari_cc)

    st.markdown('<div style="height:4px"></div>', unsafe_allow_html=True)
    f0,f1,f2,f3,f4,f5 = st.columns([1,2,1,1,1,0.7])      # kolom Distributor lebih lebar (nama panjang)
    # Region = kolom J sheet Distributor Mapping (Region 1..5); memfilter NOO, SKU, dan pilihan Distributor
    f_region   = f0.selectbox("Region", ["All Region"] + _shared.daftar_region(), key="dash_region")
    distri_opts = ["All Distributor"] + [d for d in daftar_distributor()          # dari Distributor Mapping, Status = Active
                                         if f_region == "All Region" or _shared.region_grup(d) == f_region]
    if st.session_state.get("dash_distri") not in distri_opts:
        st.session_state["dash_distri"] = "All Distributor"      # distributor yang dipilih tidak ada di Region ini
    f_distri   = f1.selectbox("Distributor", distri_opts, key="dash_distri")
    brand_opts = ["All Brand", "G2G", "NXP"]
    if not df_sku.empty and "Other" in df_sku["_brand"].values:
        brand_opts.append("Other")
    f_brand    = f2.selectbox("Brand (SKU)", brand_opts, key="dash_brand")
    hari_ini   = datetime.datetime.now(ZONA_WAKTU).date()
    f_tgl_dari  = f3.date_input("Period from", value=hari_ini-datetime.timedelta(days=30),
                                 key="dash_dari", format="YYYY-MM-DD")
    f_tgl_sampai = f4.date_input("Period to", value=hari_ini, key="dash_sampai", format="YYYY-MM-DD")
    with f5:
        st.markdown('<div style="height:1.7rem"></div>', unsafe_allow_html=True)
        if st.button(":material/refresh: Refresh", key="dash_refresh", width="stretch"):
            ambil_data_dashboard.clear(); segarkan_sheet_distributor(); st.rerun()
    if st.button(":material/group: Users", key="dash_users", help="List of all registered users"):
        dialog_daftar_user()

    df_noo_f = df_noo.copy() if not df_noo.empty else df_noo
    df_sku_f = df_sku.copy() if not df_sku.empty else df_sku
    if not df_noo_f.empty and col_created_noo:
        tgl_noo  = ke_wib_naive(df_noo_f[col_created_noo]).dt.date
        df_noo_f = df_noo_f[(tgl_noo >= f_tgl_dari) & (tgl_noo <= f_tgl_sampai)]
    if not df_noo_f.empty and col_distri and f_distri != "All Distributor":
        df_noo_f = df_noo_f[df_noo_f[col_distri].astype(str).str.strip().str.lower()
                            .str.startswith(f_distri.strip().lower())]
    if f_region != "All Region":
        if not df_noo_f.empty and col_distri:
            _r = {v: _shared.region_grup(v) for v in df_noo_f[col_distri].astype(str).unique()}
            df_noo_f = df_noo_f[df_noo_f[col_distri].astype(str).map(_r) == f_region]
        _col_nama_sku = peta_sku.get("customername") or peta_sku.get("customer_name")
        if not df_sku_f.empty and _col_nama_sku:
            _r = {v: _shared.region_grup(v) for v in df_sku_f[_col_nama_sku].astype(str).unique()}
            df_sku_f = df_sku_f[df_sku_f[_col_nama_sku].astype(str).map(_r) == f_region]
        elif not df_sku_f.empty:
            df_sku_f = df_sku_f.iloc[0:0]
    if not df_sku_f.empty and col_created_sku:
        tgl_sku  = ke_wib_naive(df_sku_f[col_created_sku]).dt.date
        df_sku_f = df_sku_f[(tgl_sku >= f_tgl_dari) & (tgl_sku <= f_tgl_sampai)]
    if not df_sku_f.empty and f_brand != "All Brand":
        df_sku_f = df_sku_f[df_sku_f["_brand"] == f_brand]

    st.markdown('<hr style="margin:8px 0 16px 0;border:none;border-top:1px solid #e2e8f0">', unsafe_allow_html=True)

    # NOO 
    st.markdown('<p style="font-size:1.05rem;font-weight:700;color:#0f172a;margin-bottom:12px">NOO Submission</p>',
                unsafe_allow_html=True)
    if df_noo_f.empty:
        st.info("No NOO data in this period.")
    else:
        tagging    = df_noo_f[col_tagging].astype(str).str.strip() if col_tagging else pd.Series(dtype=str)
        tagging    = tagging.replace(_shared.ALIAS_STATUS)          # nama status lama -> nama sekarang
        total_noo  = len(df_noo_f)
        # warna kartu & grafik = warna status di tabel Store Validation (hijau / merah muda / kuning / biru / ungu)
        TEMA_STATUS = {
            "Generate ID":      dict(bg="#f0fdf4", bd="#bbf7d0", lb="#15803d", nl="#166534", pc="#16a34a", chart="#22c55e"),
            "Need Review":      dict(bg="#fff1f2", bd="#fecdd3", lb="#be123c", nl="#9f1239", pc="#e11d48", chart="#f43f5e"),
            "Existing":         dict(bg="#fefce8", bd="#fde68a", lb="#a16207", nl="#854d0e", pc="#ca8a04", chart="#eab308"),
            "DMS Done":         dict(bg="#eff6ff", bd="#bfdbfe", lb="#1d4ed8", nl="#1e3a8a", pc="#2563eb", chart="#3b82f6"),
            "DMS & Basis Done": dict(bg="#f5f3ff", bd="#ddd6fe", lb="#6d28d9", nl="#4c1d95", pc="#7c3aed", chart="#8b5cf6"),
        }
        kartu_html = (f'<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">'
                      f'<div style="font-size:0.75rem;color:#64748b;font-weight:500;margin-bottom:3px">Total Stores</div>'
                      f'<div style="font-size:1.35rem;font-weight:800;color:#0f172a;line-height:1">{total_noo:,}</div></div>')
        ABU_GRAFIK = {"Generate ID": "#334155", "Need Review": "#64748b", "Existing": "#94a3b8",
                      "DMS Done": "#b4bfcf", "DMS & Basis Done": "#d5dce6"}      # grafik donat: abu tua -> abu muda
        for nama_st in KOLOM_VALIDASI:
            t = TEMA_STATUS[nama_st]
            n_st = int((tagging == nama_st).sum())
            pct_st = round(n_st / total_noo * 100) if total_noo else 0
            kartu_html += (f'<div style="background:{t["bg"]};border:1px solid {t["bd"]};border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">'
                           f'<div style="font-size:0.75rem;color:{t["lb"]};font-weight:500;margin-bottom:3px">{nama_st}</div>'
                           f'<div style="font-size:1.35rem;font-weight:800;color:{t["nl"]};line-height:1">{n_st:,}</div>'
                           f'<div style="font-size:0.66rem;color:{t["pc"]};margin-top:2px">{pct_st}% dari total</div></div>')
        st.markdown(f'<div style="display:grid;grid-template-columns:repeat(6,1fr);gap:8px;margin-bottom:8px">{kartu_html}</div>',
                    unsafe_allow_html=True)
        if col_distri:
            per_distri = (df_noo_f[col_distri].replace("","(undetected)").fillna("(undetected)").value_counts().head(10))
            labels_d, values_d = per_distri.index.tolist(), per_distri.values.tolist()
        else:
            labels_d, values_d = [], []
        tinggi_bar = max(150, 28 * len(labels_d) + 50)      # tinggi grafik NOO = mengikuti jumlah batang distributor (kedua kartu sama tinggi)
        cn1,cn2 = st.columns(2)
        with cn1:
            with st.container(key="g_tag"):
                st.markdown('<p style="font-size:0.85rem;font-weight:700;color:#334155;text-align:center;margin:0 0 6px 0">NOO by Tagging Status</p>',
                            unsafe_allow_html=True)
                if col_tagging:
                    chart_tag = tagging.value_counts()
                    labels    = chart_tag.index.tolist()
                    values    = chart_tag.values.tolist()
                    colors    = [ABU_GRAFIK.get(l, "#94a3b8") for l in labels]
                    st.components.v1.html(f"""
<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<div style="position:relative;height:{tinggi_bar - 10}px"><canvas id="donut_noo"></canvas></div>
<script>
const nilaiDonat = {{ id:'nilaiDonat', afterDatasetsDraw(c){{ const ctx=c.ctx; ctx.save(); ctx.font='700 11px "Source Sans 3",sans-serif'; ctx.textAlign='center'; ctx.textBaseline='middle'; ctx.fillStyle='#334155'; const ds=c.data.datasets[0]; const tot=ds.data.reduce((a,b)=>a+b,0)||1; c.getDatasetMeta(0).data.forEach((arc,i)=>{{ const v=ds.data[i]; if(!v) return; const a=(arc.startAngle+arc.endAngle)/2, r=arc.outerRadius+13; ctx.fillText(Math.round(v/tot*100)+'%', arc.x+Math.cos(a)*r, arc.y+Math.sin(a)*r); }}); ctx.restore(); }} }};
Chart.defaults.font.family='\"Source Sans 3\",\"Source Sans Pro\",sans-serif';Chart.defaults.color='#475569';
document.fonts.load('12px \"Source Sans 3\"').finally(()=>new Chart(document.getElementById('donut_noo'),{{
  type:'doughnut',
  data:{{labels:{json.dumps(labels)},datasets:[{{data:{json.dumps(values)},backgroundColor:{json.dumps(colors)},borderWidth:1}}]}},
  options:{{responsive:true,maintainAspectRatio:false,layout:{{padding:18}},plugins:{{legend:{{position:'right',labels:{{font:{{size:10}},boxWidth:10,padding:6}}}}}}}}
,
  plugins:[nilaiDonat]
}}));
</script>""", height=tinggi_bar)
        with cn2:
            with st.container(key="g_distri"):
                st.markdown('<p style="font-size:0.85rem;font-weight:700;color:#334155;text-align:center;margin:0 0 6px 0">NOO by Distributor (Top 10)</p>',
                            unsafe_allow_html=True)
                if col_distri:
                    st.components.v1.html(f"""
<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<div style="position:relative;height:{tinggi_bar - 10}px"><canvas id="bar_distri"></canvas></div>
<script>
const angkaBatang = {{ id:'angkaBatang', afterDatasetsDraw(c){{ const ctx=c.ctx; ctx.save(); ctx.font='700 11px "Source Sans 3",sans-serif'; ctx.textAlign='left'; ctx.textBaseline='middle'; ctx.fillStyle='#334155'; c.getDatasetMeta(0).data.forEach((bar,i)=>{{ const v=c.data.datasets[0].data[i]; if(v==null) return; ctx.fillText(v, bar.x+6, bar.y); }}); ctx.restore(); }} }};
Chart.defaults.font.family='\"Source Sans 3\",\"Source Sans Pro\",sans-serif';Chart.defaults.color='#475569';
document.fonts.load('12px \"Source Sans 3\"').finally(()=>new Chart(document.getElementById('bar_distri'),{{
  type:'bar',
  data:{{labels:{json.dumps(labels_d)},datasets:[{{data:{json.dumps(values_d)},backgroundColor:'#94a3b8',borderRadius:4}}]}},
  options:{{indexAxis:'y',responsive:true,maintainAspectRatio:false,layout:{{padding:{{right:28}}}},plugins:{{legend:{{display:false}}}},scales:{{x:{{grid:{{display:false}},ticks:{{font:{{size:10}}}}}},y:{{grid:{{display:false}},ticks:{{font:{{size:10}},autoSkip:false}}}}}}}}
,
  plugins:[angkaBatang]
}}));
</script>""", height=tinggi_bar)
        with st.expander("Recent NOO Submissions (last 20)"):
            kolom_show = [c for c in [peta_noo.get("customerstorecode"),peta_noo.get("storename"),
                                       col_distri,col_city,col_tagging,col_created_noo] if c]
            if kolom_show:
                df_show = df_noo_f[kolom_show].head(20).copy()
                if col_created_noo in df_show.columns:
                    df_show[col_created_noo] = ke_wib_naive(df_show[col_created_noo]).dt.strftime("%d %b %Y %H:%M")
                st.dataframe(df_show, hide_index=True, width="stretch")

    st.markdown('<hr style="margin:20px 0;border:none;border-top:1px solid #e2e8f0">', unsafe_allow_html=True)

    # ── SKU
    st.markdown('<p style="font-size:1.05rem;font-weight:700;color:#0f172a;margin-bottom:12px">SKU Mapping</p>',
                unsafe_allow_html=True)
    if df_sku_f.empty:
        st.info("No SKU Mapping data in this period.")
    else:
        total_sku    = len(df_sku_f)
        n_distri_sku = df_sku_f[col_cc_sku].nunique() if col_cc_sku else 0
        sku_baru     = 0
        if col_created_sku:
            tgl_s  = ke_wib_naive(df_sku_f[col_created_sku]).dt.date
            cutoff7 = hari_ini - datetime.timedelta(days=7)
            sku_baru = int((tgl_s >= cutoff7).sum())
        brand_counts = df_sku_f["_brand"].value_counts() if "_brand" in df_sku_f.columns else pd.Series(dtype=int)
        brand_list   = brand_counts.index.tolist()
        # satu baris; lebar tiap kartu = 1/6 baris (sama dengan kartu NOO)
        n_kartu  = 3 + len(brand_list)
        kpi_cols = st.columns([1]*n_kartu + ([6 - n_kartu] if n_kartu < 6 else []), gap="small")
        kpi_cols[0].markdown(f"""
<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">
  <div style="font-size:0.75rem;color:#64748b;font-weight:500;margin-bottom:3px">Total SKU Mapped</div>
  <div style="font-size:1.35rem;font-weight:800;color:#0f172a;line-height:1">{total_sku:,}</div>
</div>""", unsafe_allow_html=True)
        kpi_cols[1].markdown(f"""
<div style="background:#f0f9ff;border:1px solid #bae6fd;border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">
  <div style="font-size:0.75rem;color:#0369a1;font-weight:500;margin-bottom:3px">SKU Baru (7 hari)</div>
  <div style="font-size:1.35rem;font-weight:800;color:#0c4a6e;line-height:1">{sku_baru:,}</div>
</div>""", unsafe_allow_html=True)
        kpi_cols[2].markdown(f"""
<div style="background:#faf5ff;border:1px solid #e9d5ff;border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">
  <div style="font-size:0.75rem;color:#7c3aed;font-weight:500;margin-bottom:3px">Distributor</div>
  <div style="font-size:1.35rem;font-weight:800;color:#4c1d95;line-height:1">{n_distri_sku:,}</div>
</div>""", unsafe_allow_html=True)
        BRAND_COLORS = {"G2G":"#6366f1","NXP":"#f59e0b","Other":"#94a3b8"}
        for idx, brand in enumerate(brand_list):
            cnt = int(brand_counts[brand])
            pct = round(cnt/total_sku*100) if total_sku else 0
            clr = BRAND_COLORS.get(brand,"#94a3b8")
            kpi_cols[3+idx].markdown(f"""
<div style="background:#fff;border:1px solid {clr}40;border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">
  <div style="font-size:0.75rem;color:{clr};font-weight:600;margin-bottom:3px">{brand}</div>
  <div style="font-size:1.35rem;font-weight:800;color:#0f172a;line-height:1">{cnt:,}</div>
  <div style="font-size:0.66rem;color:#64748b;margin-top:2px">{pct}% dari total</div>
</div>""", unsafe_allow_html=True)

        # Tagging SKU Mapping: hanya Not Yet dan Done (warna sama dengan kolom Tagging di tab SKU Mapping)
        if col_tagging_sku:
            tag_sku = (df_sku_f[col_tagging_sku].fillna("").astype(str).str.strip().replace("", "Not Yet"))
            n_done, n_notyet = int((tag_sku == "Done").sum()), int((tag_sku == "Not Yet").sum())
            pct_done = round(n_done / total_sku * 100) if total_sku else 0
            pct_notyet = round(n_notyet / total_sku * 100) if total_sku else 0
            st.markdown('<div style="height:8px"></div>', unsafe_allow_html=True)
            tg_cols = st.columns([1, 1, 4], gap="small")
            tg_cols[0].markdown(f"""
<div style="background:#fff1f2;border:1px solid #fecdd3;border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">
  <div style="font-size:0.75rem;color:#be123c;font-weight:500;margin-bottom:3px">Not Yet</div>
  <div style="font-size:1.35rem;font-weight:800;color:#9f1239;line-height:1">{n_notyet:,}</div>
  <div style="font-size:0.66rem;color:#e11d48;margin-top:2px">{pct_notyet}% dari total</div>
</div>""", unsafe_allow_html=True)
            tg_cols[1].markdown(f"""
<div style="background:#f0fdf4;border:1px solid #bbf7d0;border-radius:10px;padding:9px 12px;min-height:78px;box-sizing:border-box">
  <div style="font-size:0.75rem;color:#15803d;font-weight:500;margin-bottom:3px">Done</div>
  <div style="font-size:1.35rem;font-weight:800;color:#166534;line-height:1">{n_done:,}</div>
  <div style="font-size:0.66rem;color:#16a34a;margin-top:2px">{pct_done}% dari total</div>
</div>""", unsafe_allow_html=True)

        st.markdown('<div style="height:12px"></div>', unsafe_allow_html=True)
        cs1, cs_tag, cs2 = st.columns(3)
        with cs_tag:
            with st.container(key="g_tagsku"):
                st.markdown('<p style="font-size:0.85rem;font-weight:700;color:#334155;text-align:center;margin:0 0 6px 0">SKU by Tagging</p>',
                            unsafe_allow_html=True)
                if col_tagging_sku:
                    cnt_tag = tag_sku.value_counts()
                    lab_t, val_t = cnt_tag.index.tolist(), cnt_tag.values.tolist()
                    col_t = [{"Done": "#475569", "Not Yet": "#cbd5e1"}.get(l, "#94a3b8") for l in lab_t]      # abu tua / abu muda
                    _tot_t = sum(val_t) or 1
                    legenda_html = "".join(
                        f'<div style="display:flex;align-items:center;gap:6px;margin:3px 0;white-space:nowrap">'
                        f'<i style="width:10px;height:10px;border-radius:2px;background:{c};display:inline-block"></i>'
                        f'<span>{l}: <b style="color:#0f172a">{v:,}</b> ({round(v / _tot_t * 100)}%)</span></div>'
                        for l, v, c in zip(lab_t, val_t, col_t))
                    st.components.v1.html(f"""
<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<div style="display:flex;align-items:center;justify-content:center;gap:16px;font:12px 'Source Sans 3','Source Sans Pro',sans-serif;color:#475569">
  <div style="width:150px;flex:0 0 150px"><canvas id="donut_tagsku" style="max-height:140px"></canvas></div>
  <div>{legenda_html}</div>
</div>
<script>
const nilaiDonat = {{ id:'nilaiDonat', afterDatasetsDraw(c){{ const ctx=c.ctx; ctx.save(); ctx.font='700 11px "Source Sans 3",sans-serif'; ctx.textAlign='center'; ctx.textBaseline='middle'; ctx.fillStyle='#334155'; const ds=c.data.datasets[0]; const tot=ds.data.reduce((a,b)=>a+b,0)||1; c.getDatasetMeta(0).data.forEach((arc,i)=>{{ const v=ds.data[i]; if(!v) return; const a=(arc.startAngle+arc.endAngle)/2, r=arc.outerRadius+13; ctx.fillText(Math.round(v/tot*100)+'%', arc.x+Math.cos(a)*r, arc.y+Math.sin(a)*r); }}); ctx.restore(); }} }};
Chart.defaults.font.family='\"Source Sans 3\",\"Source Sans Pro\",sans-serif';Chart.defaults.color='#475569';
document.fonts.load('12px \"Source Sans 3\"').finally(()=>new Chart(document.getElementById('donut_tagsku'),{{
  type:'doughnut',
  data:{{labels:{json.dumps(lab_t)},datasets:[{{data:{json.dumps(val_t)},backgroundColor:{json.dumps(col_t)},borderWidth:1}}]}},
  options:{{responsive:true,layout:{{padding:18}},plugins:{{legend:{{display:false}}}}}}
,
  plugins:[nilaiDonat]
}}));
</script>""", height=150)
                else:
                    st.caption("No tagging column in SKU Mapping data.")
        with cs1:
            with st.container(key="g_brand"):
                st.markdown('<p style="font-size:0.85rem;font-weight:700;color:#334155;text-align:center;margin:0 0 6px 0">SKU per Brand</p>',
                            unsafe_allow_html=True)
                if "_brand" in df_sku_f.columns:
                    labels_b = brand_counts.index.tolist()
                    values_b = brand_counts.values.tolist()
                    colors_b = (["#475569", "#94a3b8", "#cbd5e1", "#64748b", "#e2e8f0"][i % 5] for i in range(len(labels_b)))
                    colors_b = list(colors_b)
                    st.components.v1.html(f"""
<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<canvas id="donut_brand" style="max-height:140px"></canvas>
<script>
const nilaiDonat = {{ id:'nilaiDonat', afterDatasetsDraw(c){{ const ctx=c.ctx; ctx.save(); ctx.font='700 11px "Source Sans 3",sans-serif'; ctx.textAlign='center'; ctx.textBaseline='middle'; ctx.fillStyle='#334155'; const ds=c.data.datasets[0]; const tot=ds.data.reduce((a,b)=>a+b,0)||1; c.getDatasetMeta(0).data.forEach((arc,i)=>{{ const v=ds.data[i]; if(!v) return; const a=(arc.startAngle+arc.endAngle)/2, r=arc.outerRadius+13; ctx.fillText(Math.round(v/tot*100)+'%', arc.x+Math.cos(a)*r, arc.y+Math.sin(a)*r); }}); ctx.restore(); }} }};
Chart.defaults.font.family='\"Source Sans 3\",\"Source Sans Pro\",sans-serif';Chart.defaults.color='#475569';
document.fonts.load('12px \"Source Sans 3\"').finally(()=>new Chart(document.getElementById('donut_brand'),{{
  type:'doughnut',
  data:{{labels:{json.dumps(labels_b)},datasets:[{{data:{json.dumps(values_b)},backgroundColor:{json.dumps(colors_b)},borderWidth:1}}]}},
  options:{{responsive:true,layout:{{padding:18}},plugins:{{legend:{{position:'right',labels:{{font:{{size:10}},boxWidth:10,padding:6}}}}}}}}
,
  plugins:[nilaiDonat]
}}));
</script>""", height=150)
        with cs2:
            with st.container(key="g_waktu"):
                st.markdown('<p style="font-size:0.85rem;font-weight:700;color:#334155;text-align:center;margin:0 0 6px 0">SKU Submitted Over Time</p>',
                            unsafe_allow_html=True)
                if col_created_sku:
                    per_tgl = ke_wib_naive(df_sku_f[col_created_sku]).dt.date.value_counts().sort_index()
                    if not per_tgl.empty:
                        labels_t = [str(d) for d in per_tgl.index.tolist()]
                        values_t = per_tgl.values.tolist()
                        st.components.v1.html(f"""
<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<canvas id="line_sku" style="max-height:140px"></canvas>
<script>
Chart.defaults.font.family='\"Source Sans 3\",\"Source Sans Pro\",sans-serif';Chart.defaults.color='#475569';
document.fonts.load('12px \"Source Sans 3\"').finally(()=>new Chart(document.getElementById('line_sku'),{{
  type:'line',
  data:{{labels:{json.dumps(labels_t)},datasets:[{{data:{json.dumps(values_t)},borderColor:'#64748b',backgroundColor:'#cbd5e155',borderWidth:2,pointRadius:3,fill:true,tension:0.3}}]}},
  options:{{responsive:true,plugins:{{legend:{{display:false}}}},scales:{{x:{{grid:{{display:false}},ticks:{{font:{{size:10}},maxRotation:0}}}},y:{{grid:{{display:false}},ticks:{{font:{{size:10}},stepSize:1}}}}}}}}
}}));
</script>""", height=150)

        with st.expander("All SKU Mapping (last 20)"):
            kolom_show_sku = [c for c in [col_cc_sku,peta_sku.get("customername") or peta_sku.get("customer_name"),
                                           col_prod_sku,col_cpc_sku,col_cpn_sku,col_created_sku] if c]
            if kolom_show_sku:
                df_show_sku = df_sku_f[kolom_show_sku].head(20).copy()
                if col_created_sku in df_show_sku.columns:
                    df_show_sku[col_created_sku] = ke_wib_naive(df_show_sku[col_created_sku]).dt.strftime("%d %b %Y %H:%M")
                st.dataframe(df_show_sku, hide_index=True, width="stretch")
        st.markdown(f'<div style="font-size:0.72rem;color:#94a3b8;margin-top:8px">Last updated: {ss.terakhir_update}</div>',
                    unsafe_allow_html=True)

# ═════════════════════════════════════════════════════════════════════════════
# HALAMAN: HISTORY
# ═════════════════════════════════════════════════════════════════════════════

@swr_cache(ttl=30)
def _riwayat_cache():
    return sb_select(TABLE_RIWAYAT, order="waktu.desc", limit=200)

def halaman_riwayat():
    st.markdown(komponen.html_header("Submission History","Log of all submission and validation activities.",":material/history:"),
                unsafe_allow_html=True)
    if st.button(":material/refresh: Refresh", key="refresh_riwayat"):
        _riwayat_cache.clear()
    rows = _riwayat_cache()
    if rows:
        df_riwayat = pd.DataFrame(rows)
        f_user, f_aksi, _ = st.columns([1, 1, 1.2])
        if "pengguna" in df_riwayat.columns:
            daftar_user = sorted({str(u).strip() for u in df_riwayat["pengguna"].dropna() if str(u).strip()}, key=str.lower)
            pilih_user = f_user.selectbox("User", ["All users"] + daftar_user, key="riw_f_user")
            if pilih_user != "All users":
                df_riwayat = df_riwayat[df_riwayat["pengguna"].astype(str).str.strip() == pilih_user]
        if "aksi" in df_riwayat.columns:
            # dropdown jenis aksi = nilai "aksi" yang tercatat (mis. "SPV - Submit Confirmation", "Update role", "Reject sign-up")
            daftar_aksi = sorted({str(a).strip() for a in df_riwayat["aksi"].dropna() if str(a).strip()}, key=str.lower)
            if st.session_state.get("riw_f_aksi") not in (["All actions"] + daftar_aksi):
                st.session_state["riw_f_aksi"] = "All actions"      # aksi terpilih tidak ada di data user ini
            pilih_aksi = f_aksi.selectbox("Action", ["All actions"] + daftar_aksi, key="riw_f_aksi")
            if pilih_aksi != "All actions":
                df_riwayat = df_riwayat[df_riwayat["aksi"].astype(str).str.strip() == pilih_aksi]
        kolom_tampil = {"waktu":"Waktu","pengguna":"Pengguna","email":"Email","aksi":"Aksi","detail":"Detail","total":"Total"}
        kolom_ada    = [k for k in kolom_tampil if k in df_riwayat.columns]
        df_riwayat   = df_riwayat[kolom_ada].rename(columns=kolom_tampil)
        if "Waktu" in df_riwayat.columns:
            df_riwayat["Waktu"] = ke_wib_naive(df_riwayat["Waktu"]).dt.strftime("%d %b %Y %H:%M")
        st.dataframe(df_riwayat, width="stretch", hide_index=True)
    else:
        st.info("No history yet.")

# ═════════════════════════════════════════════════════════════════════════════
# HALAMAN: SETTINGS
# ═════════════════════════════════════════════════════════════════════════════

def _callback_ukuran_halaman():
    st.session_state.ukuran_halaman = st.session_state.atur_ukuran_halaman
    st.session_state.halaman_data = 1          # ukuran halaman berubah -> kembali ke halaman 1
    st.session_state.halaman_data   = 1

TABLE_USER = "users"
TAGGING_BD = "BD SUPPORT"

@swr_cache(ttl=60)
def _sb_users_list() -> list:
    r = requests.get(
        f"{SUPABASE_URL}/rest/v1/{TABLE_USER}",
        headers={**_SB_HEADERS, "Prefer": ""},
        params={"select": "username,email,tagging", "order": "created_at.desc"},
        timeout=10)
    r.raise_for_status()
    return r.json()

def _sb_user_delete(username: str, email: str = "") -> bool:
    filt = {"username": f"eq.{username}"}
    if email:
        filt["email"] = f"eq.{email}"          # 1 kode bisa punya 2 akun: hapus hanya akun dengan email ini
    r = requests.delete(
        f"{SUPABASE_URL}/rest/v1/{TABLE_USER}",
        headers={**_SB_HEADERS, "Prefer": "return=representation"},
        params=filt, timeout=10)
    if r.ok and len(r.json()) >= 1:
        return True
    st.session_state["_err_del"] = f"HTTP {r.status_code}, rows={r.text[:150]}"
    return False

def _sb_user_ubah_role(username: str, email: str, tagging: str) -> bool:
    filt = {"username": f"eq.{username}"}
    if email:
        filt["email"] = f"eq.{email}"          # 1 kode bisa punya 2 akun: ubah hanya akun dengan email ini
    r = requests.patch(
        f"{SUPABASE_URL}/rest/v1/{TABLE_USER}",
        headers={**_SB_HEADERS, "Prefer": "return=representation"},
        params=filt, json={"tagging": tagging}, timeout=10)
    return r.ok and len(r.json()) >= 1

@st.dialog("Delete feedback", width="small")
def _konfirmasi_hapus_feedback(fid, nama):
    st.markdown(f"Are you sure you want to delete the feedback from **{nama}**?")
    st.warning("This feedback will be permanently removed. This cannot be undone.")
    c_ya, c_batal = st.columns(2)
    if c_batal.button("Cancel", key="dlg_fb_batal", width="stretch"):
        st.rerun()
    if c_ya.button("Yes, delete", type="primary", key="dlg_fb_ya", width="stretch"):
        n, err = _sb_tabel_hapus(TABLE_FEEDBACK, {"id": f"eq.{fid}"})
        if err:
            st.error(f"Delete failed: {err}")
            return
        if n == 0:
            st.error("Supabase accepted the request but deleted 0 rows: the table has no DELETE policy for this API key (RLS).")
            return
        _ambil_hasil_feedback.clear()
        st.session_state.pesan_toast = "Feedback deleted."
        st.rerun()


@st.dialog("Delete user", width="small")
def _konfirmasi_hapus_user(username: str, email: str = ""):
    ss = st.session_state
    st.markdown(f"Are you sure you want to delete **{username}**" + (f" ({email})" if email else "") + "?")
    st.warning("This user will permanently lose access. This cannot be undone.")
    c_ya, c_batal = st.columns(2)
    if c_batal.button("Cancel", key="dlg_del_batal", width="stretch"):
        st.rerun()
    if c_ya.button("Yes, delete", type="primary", key="dlg_del_ya", width="stretch"):
        if not _sb_user_delete(username, email):
            st.error(f"Delete failed: {ss.pop('_err_del', '-')}")
            return
        _sb_users_list.clear()
        catat_riwayat("Delete user", username)
        ss["_del_sukses"] = f"User '{username}' deleted."
        ss["_reset_del_user"] = True
        st.rerun()

@st.dialog("Reset password", width="small")
def _konfirmasi_reset_pw(username: str, pw_baru: str):
    ss = st.session_state
    st.markdown(f"Are you sure you want to reset the password of **{username}**?")
    st.warning("The current password will stop working immediately. Share the new password with the user.")
    c_ya, c_batal = st.columns(2)
    if c_batal.button("Cancel", key="dlg_pw_batal", width="stretch"):
        st.rerun()
    if c_ya.button("Yes, reset", type="primary", key="dlg_pw_ya", width="stretch"):
        if not _sb_user_reset_pw(username, pw_baru):
            st.error("Reset failed (check Supabase RLS policy for UPDATE).")
            return
        catat_riwayat("Reset password", username)
        ss["_pw_sukses"] = f"Password for '{username}' has been reset."
        st.rerun()

def _sb_user_reset_pw(username: str, pw_baru: str) -> bool:
    hashed = bcrypt.hashpw(pw_baru.encode(), bcrypt.gensalt()).decode()
    r = requests.patch(
        f"{SUPABASE_URL}/rest/v1/{TABLE_USER}",
        headers={**_SB_HEADERS, "Prefer": "return=representation"},
        params={"username": f"eq.{username}"},
        json={"password": hashed}, timeout=10)
    return r.ok and len(r.json()) == 1
@st.cache_data(ttl=20, show_spinner=False)
def _sb_riwayat_hitung() -> int:
    try:
        r = requests.get(f"{SUPABASE_URL}/rest/v1/{TABLE_RIWAYAT}",
                         headers={**_SB_HEADERS, "Prefer": "count=exact", "Range-Unit": "items", "Range": "0-0"},
                         params={"select": "waktu"}, timeout=15)
        if r.status_code not in (200, 206):
            return -1
        return int(r.headers.get("Content-Range", "*/-1").split("/")[-1])
    except Exception:
        return -1

def _sb_riwayat_hapus(lebih_lama_dari_hari=None):
    if lebih_lama_dari_hari is None:
        params = {"waktu": "not.is.null"}
    else:
        batas = datetime.datetime.now(ZONA_WAKTU) - datetime.timedelta(days=int(lebih_lama_dari_hari))
        params = {"waktu": f"lt.{batas.isoformat(timespec='seconds')}"}
    try:
        r = requests.delete(f"{SUPABASE_URL}/rest/v1/{TABLE_RIWAYAT}",
                            headers={**_SB_HEADERS, "Prefer": "return=representation"},
                            params=params, timeout=30)
        if not r.ok:
            return 0, f"HTTP {r.status_code}: {r.text[:200]}"
        return len(r.json()), ""
    except Exception as e:
        return 0, str(e)

@st.cache_data(ttl=20, show_spinner=False)
def _sb_tabel_hitung(tabel: str, kolom: str) -> int:
    try:
        r = requests.get(f"{SUPABASE_URL}/rest/v1/{tabel}",
                         headers={**_SB_HEADERS, "Prefer": "count=exact", "Range-Unit": "items", "Range": "0-0"},
                         params={"select": kolom}, timeout=15)
        if r.status_code not in (200, 206):
            return -1
        return int(r.headers.get("Content-Range", "*/-1").split("/")[-1])
    except Exception:
        return -1

def _sb_tabel_hapus(tabel: str, params: dict):
    try:
        r = requests.delete(f"{SUPABASE_URL}/rest/v1/{tabel}",
                            headers={**_SB_HEADERS, "Prefer": "return=representation"}, params=params, timeout=30)
        if not r.ok:
            return 0, f"HTTP {r.status_code}: {r.text[:200]}"
        return len(r.json()), ""
    except Exception as e:
        return 0, str(e)

def _sb_riwayat_reset_id() -> str:
    try:
        r = requests.post(f"{SUPABASE_URL}/rest/v1/rpc/reset_riwayat_noo_id", headers=_SB_HEADERS, json={}, timeout=15)
        if r.status_code == 404:
            return ("Function reset_riwayat_noo_id() not found in the Supabase API "
                    f"(project: {SUPABASE_URL}). Supabase says: {r.text[:300]}")
        if not r.ok:
            return f"HTTP {r.status_code}: {r.text[:200]}"
        return ""
    except Exception as e:
        return str(e)

def _sb_feedback_reset_id() -> str:
    try:
        r = requests.post(f"{SUPABASE_URL}/rest/v1/rpc/reset_feedback_id", headers=_SB_HEADERS, json={}, timeout=15)
        if r.status_code == 404:
            return ("Function reset_feedback_id() not found in the Supabase API. Run the one-time setup SQL "
                    f"below first. Supabase says: {r.text[:200]}")
        if not r.ok:
            return f"HTTP {r.status_code}: {r.text[:200]}"
        return ""
    except Exception as e:
        return str(e)

def _selesai_clear():
    # hitungan tabel di-cache 20 dtk: kosongkan supaya angka langsung benar, lalu render ulang HANYA bagian ini
    # (st.rerun() penuh membuat halaman Settings kembali ke tab/posisi awal)
    _sb_riwayat_hitung.clear(); _sb_tabel_hitung.clear()
    st.rerun(scope="fragment")


def _bagian_clear_riwayat():
    ss = st.session_state
    jumlah = _sb_riwayat_hitung()
    st.caption(f"Table `{TABLE_RIWAYAT}` currently has **{jumlah if jumlah >= 0 else '?'}** record(s).")

    st.markdown("**Delete old records**")
    c_hari, c_btn, _sp1 = st.columns([1.1, 1.9, 3], vertical_alignment="bottom")
    hari = c_hari.number_input("Older than (days)", min_value=1, max_value=3650, value=30, step=1, key="riw_hari")
    yakin_lama = st.checkbox(f"I understand records older than {int(hari)} days will be permanently deleted",
                             key="riw_yakin_lama")
    if c_btn.button(":material/delete_sweep: Delete old records", key="riw_btn_lama", disabled=not yakin_lama,
                    width="stretch"):
        n, err = _sb_riwayat_hapus(int(hari))
        if err:
            ss.riw_hasil = ("error", f"Delete failed: {err}")
        elif n == 0:
            ss.riw_hasil = ("success", "No records older than that. If you expected some, check the Supabase "
                                       "DELETE policy on riwayat_noo (RLS).")
        else:
            # (aksi Clear history sengaja TIDAK dicatat ke riwayat_noo, supaya tabel tetap kosong & id tetap ter-reset)
            ss.riw_hasil = ("success", f"{n} record(s) deleted.")
        _selesai_clear()

    st.divider()
    st.markdown("**Delete ALL history**")
    yakin_semua = st.checkbox("I understand ALL history records will be permanently deleted (cannot be undone)",
                              key="riw_yakin_semua")
    sekalian_reset = st.checkbox("Also reset the id counter to 1 after deleting", value=True, key="riw_sekalian_reset")
    if st.button(":material/delete_forever: Delete all history", type="primary", key="riw_btn_semua",
                 disabled=not yakin_semua):
        n, err = _sb_riwayat_hapus(None)
        if err:
            ss.riw_hasil = ("error", f"Delete failed: {err}")
        elif n == 0 and jumlah > 0:
            ss.riw_hasil = ("error", "Supabase accepted the request but deleted 0 rows: the table has no DELETE "
                                     "policy for this API key (RLS). Add a DELETE policy on riwayat_noo.")
        else:
            pesan = f"{n} record(s) deleted."
            if sekalian_reset:
                err_r = _sb_riwayat_reset_id()
                pesan += " Id counter reset." if not err_r else f" Id reset failed: {err_r}"
            # (aksi Clear history sengaja TIDAK dicatat ke riwayat_noo, supaya tabel tetap kosong & id tetap ter-reset)
            ss.riw_hasil = ("success" if not (sekalian_reset and err_r) else "error", pesan)
        _selesai_clear()

    st.divider()
    st.markdown("**Reset id counter**")
    st.caption("Next new history record gets the next free number: 1 if the table is empty, otherwise "
               "(highest existing id + 1). Existing records are not touched.")
    if st.button(":material/restart_alt: Reset id counter", key="riw_btn_reset_id"):
        err_r = _sb_riwayat_reset_id()
        ss.riw_hasil = ("error", f"Reset failed: {err_r}") if err_r else ("success", "Id counter reset.")
        _selesai_clear()
    with st.expander(":material/code: One-time setup (run once in Supabase SQL Editor)"):
        st.code("""create or replace function public.reset_riwayat_noo_id()
returns void language plpgsql security definer as $$
begin
  perform setval(
    pg_get_serial_sequence('public.riwayat_noo', 'id'),
    coalesce((select max(id) from public.riwayat_noo), 0) + 1,
    false
  );
end $$;

grant execute on function public.reset_riwayat_noo_id() to anon, authenticated;

-- wajib: minta Supabase API memuat ulang daftar fungsi, kalau tidak fungsi baru tidak terbaca (error 404)
notify pgrst, 'reload schema';""", language="sql")
        st.caption("Assumes the table has an auto-increment column named `id`. If your column has another name, "
                   "replace `'id'` and `max(id)` above.")

    with st.expander(":material/schedule: Fully automatic cleanup (runs even when nobody opens the app)"):
        st.markdown("Streamlit cannot run background jobs, so the buttons above are manual. To clean up on a "
                    "schedule, enable the `pg_cron` extension in Supabase and run this once in the SQL Editor "
                    "(deletes records older than 30 days, every day at 02:00):")
        st.code("""select cron.schedule(
  'clean-riwayat-noo', '0 2 * * *',
  $$ delete from public.riwayat_noo where waktu < now() - interval '30 days' $$
);""", language="sql")
        st.caption("Cancel it with: select cron.unschedule('clean-riwayat-noo');")


def _bagian_clear_help():
    ss = st.session_state
    # ── Tiket Help & Support (tabel help_support) ──
    st.markdown("#### Help & Support tickets")
    jml_hs = _sb_tabel_hitung(TABLE_HELP, "generated_at")
    st.caption(f"Table `{TABLE_HELP}` currently has **{jml_hs if jml_hs >= 0 else '?'}** ticket(s).")

    def _hs_selesai(n, err, kosong_ok=True):
        if err:
            ss.riw_hasil = ("error", f"Delete failed: {err}")
        elif n == 0 and not kosong_ok:
            ss.riw_hasil = ("error", "Supabase accepted the request but deleted 0 rows: the table has no DELETE "
                                     "policy for this API key (RLS). Add a DELETE policy on help_support.")
        elif n == 0:
            ss.riw_hasil = ("success", "No matching tickets to delete.")
        else:
            ambil_semua_tiket_help.clear()
            ss.riw_hasil = ("success", f"{n} ticket(s) deleted.")
        _selesai_clear()

    st.markdown("**Delete solved tickets**")
    ok_solved = st.checkbox("I understand all tickets with status Solved will be permanently deleted",
                            key="hs_yakin_solved")
    if st.button(":material/task_alt: Delete solved tickets", key="hs_btn_solved", disabled=not ok_solved):
        n, err = _sb_tabel_hapus(TABLE_HELP, {"status": "ilike.solved"})
        _hs_selesai(n, err)

    st.markdown("**Delete old tickets**")
    c_hs_hari, c_hs_btn, _sp2 = st.columns([1.1, 1.9, 3], vertical_alignment="bottom")
    hs_hari = c_hs_hari.number_input("Older than (days)", min_value=1, max_value=3650, value=90, step=1,
                                     key="hs_hari")
    ok_lama = st.checkbox(f"I understand tickets older than {int(hs_hari)} days will be permanently deleted",
                          key="hs_yakin_lama")
    if c_hs_btn.button(":material/delete_sweep: Delete old tickets", key="hs_btn_lama", disabled=not ok_lama,
                       width="stretch"):
        batas = datetime.datetime.now(ZONA_WAKTU) - datetime.timedelta(days=int(hs_hari))
        n, err = _sb_tabel_hapus(TABLE_HELP, {"generated_at": f"lt.{batas.isoformat(timespec='seconds')}"})
        _hs_selesai(n, err)

    st.markdown("**Delete ALL tickets**")
    ok_semua_hs = st.checkbox("I understand ALL tickets (including In Progress) will be permanently deleted "
                              "(cannot be undone)", key="hs_yakin_semua")
    if st.button(":material/delete_forever: Delete all tickets", type="primary", key="hs_btn_semua",
                 disabled=not ok_semua_hs):
        n, err = _sb_tabel_hapus(TABLE_HELP, {"generated_at": "not.is.null"})
        _hs_selesai(n, err, kosong_ok=not (jml_hs > 0))


def _bagian_clear_feedback():
    ss = st.session_state
    # ── Feedback bintang (tabel feedback) ──
    st.markdown("#### Feedback")
    jml_fb = _sb_tabel_hitung(TABLE_FEEDBACK, "created_at")
    st.caption(f"Table `{TABLE_FEEDBACK}` currently has **{jml_fb if jml_fb >= 0 else '?'}** feedback(s).")

    st.markdown("**Delete ALL feedback**")
    ok_fb_semua = st.checkbox("I understand ALL feedback will be permanently deleted (cannot be undone)",
                              key="fb_yakin_semua")
    fb_reset = st.checkbox("Also reset the id counter to 1 after deleting", value=True, key="fb_sekalian_reset")
    if st.button(":material/delete_forever: Delete all feedback", type="primary", key="fb_btn_semua",
                 disabled=not ok_fb_semua):
        n, err = _sb_tabel_hapus(TABLE_FEEDBACK, {"created_at": "not.is.null"})
        if err:
            ss.riw_hasil = ("error", f"Delete failed: {err}")
        elif n == 0 and jml_fb > 0:
            ss.riw_hasil = ("error", "Supabase accepted the request but deleted 0 rows: the table has no DELETE "
                                     "policy for this API key (RLS). Add a DELETE policy on feedback.")
        else:
            pesan, ada_err = f"{n} feedback(s) deleted.", False
            if fb_reset:
                err_r = _sb_feedback_reset_id()
                ada_err = bool(err_r)
                pesan += " Id counter reset." if not err_r else f" Id reset failed: {err_r}"
            ss.riw_hasil = ("error" if ada_err else "success", pesan)
        _selesai_clear()

    st.markdown("**Reset id counter**")
    st.caption("Next new feedback gets the next free number: 1 if the table is empty, otherwise "
               "(highest existing id + 1). Existing feedback is not touched.")
    if st.button(":material/restart_alt: Reset feedback id counter", key="fb_btn_reset_id"):
        err_r = _sb_feedback_reset_id()
        ss.riw_hasil = ("error", f"Reset failed: {err_r}") if err_r else ("success", "Feedback id counter reset.")
        _selesai_clear()
    with st.expander(":material/code: One-time setup for feedback (run once in Supabase SQL Editor)"):
        st.code("""create or replace function public.reset_feedback_id()
returns void language plpgsql security definer as $$
begin
  perform setval(
    pg_get_serial_sequence('public.feedback', 'id'),
    coalesce((select max(id) from public.feedback), 0) + 1,
    false
  );
end $$;

grant execute on function public.reset_feedback_id() to anon, authenticated;
notify pgrst, 'reload schema';

-- kalau RLS aktif, tambahkan policy ini supaya app bisa baca & hapus feedback:
-- create policy "feedback_select" on public.feedback for select using (true);
-- create policy "feedback_delete" on public.feedback for delete using (true);""", language="sql")


@st.fragment
def _tab_clear_history():
    ss = st.session_state
    # Streamlit membuang nilai widget yang tidak ditampilkan (mis. saat pindah halaman).
    # Simpan salinan nilainya dan pulihkan saat tab ini tampil lagi.
    _keep = ss.setdefault("_keep_clear", {})
    for _k in ("riw_hari", "riw_yakin_lama", "riw_yakin_semua", "riw_sekalian_reset",
               "hs_yakin_solved", "hs_hari", "hs_yakin_lama", "hs_yakin_semua", "clear_bagian",
               "fb_yakin_semua", "fb_sekalian_reset"):
        if _k in ss:
            _keep[_k] = ss[_k]
        elif _k in _keep:
            ss[_k] = _keep[_k]
    if hasil := ss.pop("riw_hasil", None):
        (st.error if hasil[0] == "error" else st.success)(hasil[1])
    # judul "Select what to clear" di-highlight (latar kuning seperti stabilo + tebal)
    st.markdown("""<style>
.st-key-clear_bagian [data-testid="stWidgetLabel"] p{
  display:inline-block; background:linear-gradient(transparent 12%,#fde68a 12%); color:#1f2937 !important;
  font-weight:700 !important; padding:1px 8px; border-radius:4px; }
</style>""", unsafe_allow_html=True)
    bagian = st.selectbox("Select what to clear",
                          ["History", "Help & Support tickets", "Feedback"], key="clear_bagian")
    {"History": _bagian_clear_riwayat, "Help & Support tickets": _bagian_clear_help,
     "Feedback": _bagian_clear_feedback}[bagian]()


def halaman_pengaturan():
    ss = st.session_state
    st.markdown(komponen.html_header("Settings","Preferences & user access management.",":material/settings:"),
                unsafe_allow_html=True)
    st.markdown("""
<style>
[data-testid="stForm"] [data-baseweb="input"],
[data-testid="stTabs"] [data-baseweb="input"]{
  background:#ffffff !important;
  border:1px solid #cbd5e1 !important;
  border-radius:10px !important;
}
[data-testid="stForm"] input,
[data-testid="stTabs"] input{
  background:#ffffff !important;
  color:#0f172a !important;
}
</style>
""", unsafe_allow_html=True)

    # ── Guard: hanya BD SUPPORT ──
    me = ss.get("user") or {}
    if me.get("tagging") not in (TAGGING_BD, "BD_SUPPORT"):
        st.error("Access denied. Settings is only for BD Support.")
        return

    st.subheader("User Access (Input NOO & SKU)")

    try:
        users = _sb_users_list()
    except Exception as e:
        st.error(f"Failed to load users: {e}")
        return

    #   akses_users = [u for u in users if u.get("tagging") == "user"]
    # 1 kode bisa punya 2 akun -> pilihan hapus ditampilkan "username · email"
    _ROLE_LBL = {"SPV": "SPV", "Admin Distributor": "Admin", "RSA": "RSA", "BD SUPPORT": "BD Support", "BD_SUPPORT": "BD Support"}
    _role = lambda u: _ROLE_LBL.get(str(u.get("tagging") or "").strip(), str(u.get("tagging") or "").strip() or "-")
    _peta_hapus = {f"{u['username']} · {u.get('email') or '-'} · {_role(u)}": (u["username"], u.get("email") or "")
                   for u in users if not (u["username"] == me.get("username") and (u.get("email") or "") == me.get("email", ""))}
    hapus_opts = list(_peta_hapus)
    semua_opts = [u["username"] for u in users]

    from login_page import (reset_daftar, reset_ubah_status, reset_password_user, RESET_APPROVED, RESET_REJECTED,
                            signup_daftar_pending, signup_putuskan)
    try:
        antrian_su, err_su = signup_daftar_pending(), ""      # akun ke-2 (SPV) yang menunggu persetujuan
    except Exception as e:
        antrian_su, err_su = [], str(e)
    try:
        antrian_reset = reset_daftar()                  # permintaan Forgot password yang menunggu keputusan admin
    except Exception as e:
        antrian_reset, err_reset = [], str(e)
    else:
        err_reset = ""
    def _bulatan(n: int) -> str:
        """Angka dalam bulatan merah (judul tab): 1-10 pakai lingkaran terisi, di atas itu teks biasa."""
        if not n:
            return ""
        lingkaran = "❶❷❸❹❺❻❼❽❾❿"
        return f" :red[{lingkaran[n - 1]}]" if n <= 10 else f" :red[({n})]"
    @st.dialog("Reject request")
    def _dialog_tolak(jenis: str, req_id, uname: str, email: str):
        """BD Support wajib memilih alasan; alasan ini muncul di layar user (Forgot password / login Sign Up)."""
        from login_page import ALASAN_TOLAK, gabung_alasan
        st.write(f"Reject **{str(uname).upper()}** ({email or '-'})?")
        pilih = st.radio("Reason", ALASAN_TOLAK, key=f"tolak_alasan_{jenis}_{req_id}")
        note = st.text_input("Note", placeholder="Write the reason...", key=f"tolak_note_{jenis}_{req_id}") if pilih == "Others" else ""
        if st.button("Confirm reject", type="primary", width="stretch", key=f"tolak_ok_{jenis}_{req_id}"):
            if pilih == "Others" and not note.strip():
                st.error("Please write a note for 'Others'.")
                return
            alasan = gabung_alasan(pilih, note)
            if jenis == "pw":
                ok, err = reset_ubah_status(req_id, RESET_REJECTED, me.get("username", ""), alasan), ""
            else:
                ok, err = signup_putuskan(req_id, False, me.get("username", ""), alasan)
            if ok:
                catat_riwayat("Reject reset password" if jenis == "pw" else "Reject sign-up", f"{uname} ({alasan})")
                ss["_pw_sukses" if jenis == "pw" else "_su_sukses"] = f"Rejected '{uname}'. Reason: {alasan}"
                st.rerun()
            st.error(f"Failed: {err or 'check Supabase RLS policy / reject_reason column (see sql_account_requests.sql)'}")

    label_pw = ":material/key: Reset password" + _bulatan(len(antrian_reset))
    label_su = ":material/how_to_reg: Sign-up approval" + _bulatan(len(antrian_su))
    tab_add, tab_del, tab_pw, tab_su, tab_em, tab_riw = st.tabs([":material/person_add: Add user", ":material/delete: Delete user",
                                                         label_pw, label_su, ":material/alternate_email: Shared emails",
                                                         ":material/history: Clear history"])

    # ── Tambah user ──
    with tab_add:
        from login_page import do_signup, TAGGING_USER         
        with st.form("form_add_user", clear_on_submit=True):
            n_user  = st.text_input("Username")
            n_email = st.text_input("Email")
            n_pw    = st.text_input("Temporary password (min. 8 characters)", type="password")
            ok_add  = st.form_submit_button("Add user", type="primary")
        if ok_add:
            if not all([n_user, n_email, n_pw]):
                st.error("All fields are required.")
            elif not re.fullmatch(r"[A-Za-z0-9_.]{3,20}", n_user):
                st.error("Username 3-20 characters: letters, numbers, _ or .")
            elif len(n_pw) < 8:
                st.error("Password must be at least 8 characters.")
            else:
                try:
                    do_signup(n_user, n_email, n_pw, tagging=TAGGING_USER)
                except Exception as e:
                    st.error(f"Failed to add user: {e}")
                else:
                    _sb_users_list.clear()
                    catat_riwayat("Add user", n_user.strip().lower())
                    st.success(f"User '{n_user.strip().lower()}' added.")

    # ── Hapus user ──
    with tab_del:
        pesan_del = ss.pop("_del_sukses", None)          # pesan sukses hapus, tampil sekali di bawah tombol
        if ss.pop("_reset_del_user", False):
            ss["set_del_user"] = ""                      # dropdown kembali kosong (harus diset sebelum widget dibuat)
        if not hapus_opts:
            st.info("No users available to delete.")
            if pesan_del:
                st.success(pesan_del)
        else:
            u_del = st.selectbox("Select username", [""] + list(hapus_opts), key="set_del_user",
                                 format_func=lambda x: x or "Select a user...")
            if st.button("Delete user", type="primary", disabled=not u_del, key="set_del_btn"):
                _konfirmasi_hapus_user(*_peta_hapus[u_del])      # popup konfirmasi dulu sebelum benar-benar dihapus
            if pesan_del:
                st.success(pesan_del)

        # ── Ubah role akun (SPV <-> Admin): hanya akun distributor; RSA / BD Support tidak bisa diubah ──
        st.divider()
        st.markdown("**Change role**")
        if pesan_role := ss.pop("_role_sukses", None):
            st.success(pesan_role)
        _ROLE_DB = {"Admin": "Admin Distributor", "SPV": "SPV"}
        _peta_role = {f"{u['username']} · {u.get('email') or '-'} · {_role(u)}": u
                      for u in users if str(u.get("tagging") or "").strip() in ("SPV", "Admin Distributor")}
        if not _peta_role:
            st.info("No SPV / Admin accounts available.")
        else:
            u_role = st.selectbox("Select user", [""] + list(_peta_role), key="set_role_user",
                                  format_func=lambda x: x or "Select a user...")
            role_baru = st.radio("New role", list(_ROLE_DB), horizontal=True, key="set_role_baru")
            ada_beda = bool(u_role) and _ROLE_DB[role_baru] != str(_peta_role[u_role].get("tagging") or "").strip()
            if st.button("Update role", type="primary", disabled=not ada_beda, key="set_role_btn"):
                u0 = _peta_role[u_role]
                if _sb_user_ubah_role(u0["username"], u0.get("email") or "", _ROLE_DB[role_baru]):
                    _sb_users_list.clear()
                    catat_riwayat("Change role", f"{u0['username']} ({u0.get('email') or '-'}): {_role(u0)} -> {role_baru}")
                    ss["_role_sukses"] = f"'{u0['username']}' ({u0.get('email') or '-'}) is now {role_baru}."
                    st.rerun()
                st.error("Update failed (check Supabase RLS policy for UPDATE on users).")

    # ── Reset password: permintaan Forgot password dari user, admin Approve / Reject ──
    with tab_pw:
        st.markdown("""<style>
.rq-head{display:flex;align-items:center;gap:10px;margin:2px 0 2px}
.rq-head h4{margin:0;font-size:22px;font-weight:750;color:#0f172a;letter-spacing:-.3px}
.rq-count{background:#fef3c7;color:#92400e;font-size:12px;font-weight:700;padding:2px 10px;border-radius:99px}
.rq-desc{color:#64748b;font-size:13px;margin:0 0 14px}
[class*="st-key-rqc_"]{background:#fff;border:1px solid #eef0f6 !important;border-left:4px solid #f59e0b !important;
  border-radius:16px !important;padding:16px 18px 18px !important;margin-bottom:14px;overflow:visible !important;
  box-shadow:0 6px 20px rgba(30,41,59,.07);transition:transform .15s ease,box-shadow .15s ease}
[class*="st-key-rqc_"]:hover{transform:translateY(-2px);box-shadow:0 12px 28px rgba(30,41,59,.12)}
[class*="st-key-rqc_"] [data-testid="stMarkdownContainer"], [class*="st-key-rqc_"] [data-testid="stElementContainer"]{overflow:visible !important}
.rq-card{display:flex;align-items:center;gap:14px;padding:2px 0 6px}
.rq-av{width:54px;height:54px;border-radius:16px;display:flex;align-items:center;justify-content:center;flex:0 0 auto;
  box-shadow:0 4px 10px rgba(30,41,59,.12)}
.rq-av svg{width:40px;height:40px}
.rq-name{font-weight:700;font-size:15.5px;color:#0f172a;line-height:1.25;display:flex;align-items:center;gap:8px}
.rq-chip{display:inline-flex;align-items:center;gap:5px;font-size:11px;font-weight:700;padding:2px 9px;border-radius:99px;
  background:#fef3c7;color:#92400e}
.rq-chip::before{content:"";width:6px;height:6px;border-radius:50%;background:#f59e0b;animation:rqBlink 1.4s ease-in-out infinite}
@keyframes rqBlink{50%{opacity:.25}}
.rq-sub{font-size:12.5px;color:#64748b;margin-top:3px;display:flex;flex-wrap:wrap;gap:4px 14px}
.rq-sub span{display:inline-flex;align-items:center;gap:5px}
.rq-sub svg{width:13px;height:13px;stroke:#94a3b8;fill:none;stroke-width:2;stroke-linecap:round;stroke-linejoin:round}
/* tombol Approve / Reject: ringkas (sesuai isi), bentuk pil */
div[class*="st-key-rq_ok_"] button[data-testid="stBaseButton-primary"],[class*="st-key-rq_ok_"] button{border:0 !important;border-radius:99px !important;padding:6px 18px !important;min-height:38px;
  color:#fff !important;font-weight:700;background:linear-gradient(110deg,#16a34a,#22c55e) !important;
  box-shadow:0 8px 18px rgba(34,197,94,.32);transition:transform .15s ease,box-shadow .15s ease}
div[class*="st-key-rq_ok_"] button[data-testid="stBaseButton-primary"]:hover,[class*="st-key-rq_ok_"] button:hover{transform:translateY(-2px);box-shadow:0 12px 22px rgba(34,197,94,.42)}
[class*="st-key-rq_no_"] button{border-radius:99px !important;padding:6px 18px !important;min-height:38px;font-weight:650;
  color:#dc2626 !important;background:#fff1f2 !important;border:1px solid #fecdd3 !important;transition:all .15s ease}
[class*="st-key-rq_no_"] button:hover{background:#ffe4e6 !important;border-color:#fda4af !important;transform:translateY(-2px)}
.rq-empty{text-align:center;padding:38px 10px;color:#64748b;background:#fff;border-radius:16px;
  box-shadow:0 6px 20px rgba(30,41,59,.06)}
.rq-empty b{display:block;color:#0f172a;font-size:16px;margin-top:8px}
</style>""", unsafe_allow_html=True)
        if pesan_pw := ss.pop("_pw_sukses", None):
            st.success(pesan_pw)
        _n_rq = f'<span class="rq-count">{len(antrian_reset)} waiting</span>' if antrian_reset else ""
        st.markdown(f'<div class="rq-head"><h4>Password reset requests</h4>{_n_rq}</div>'
                    '<p class="rq-desc">Users who tapped <b>Forgot password?</b> appear here. After you approve, '
                    'they can set a new password from the login page.</p>', unsafe_allow_html=True)
        # Data permintaan dibaca ulang dari Supabase setiap rerun; tombol ini memicu rerun supaya permintaan baru muncul
        st.button(":material/refresh: Refresh", key="rq_refresh_pw", width="content")
        if err_reset:
            st.error(f"Could not load requests (is the table created? see sql_account_requests.sql): {err_reset}")
        elif not antrian_reset:
            st.markdown('<div class="rq-empty"><svg width="64" height="64" viewBox="0 0 24 24" fill="none" '
                        'stroke="#6aa77f" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round">'
                        '<circle cx="12" cy="12" r="10"/><path d="M8 12.5l3 3 5-6"/></svg>'
                        '<b>No pending requests</b>All caught up.</div>', unsafe_allow_html=True)
        import zlib
        _PASTEL_AV = ["#ffe4ec", "#e0f2fe", "#fef3c7", "#dcfce7", "#ede9fe", "#ffedd5", "#fce7f3", "#e0e7ff"]
        _svg_mail = ('<svg viewBox="0 0 24 24"><rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/></svg>')
        _svg_clock = ('<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>')
        for q in antrian_reset:
            try:
                dibuat = pd.Timestamp(q["created_at"]).tz_convert(ZONA_WAKTU).strftime("%d %b %Y, %H:%M")
            except Exception:
                dibuat = str(q.get("created_at", ""))[:16]
            with st.container(key=f"rqc_{q['id']}"):
                c_info, c_btn = st.columns([5, 2.4], vertical_alignment="center")
                c_info.markdown(
                    f'<div class="rq-card"><div class="rq-av" style="background:{_PASTEL_AV[zlib.crc32(str(q["username"]).encode()) % len(_PASTEL_AV)]}">'
                    f'{_hewan_avatar(q["username"])}</div><div>'
                    f'<div class="rq-name">{str(q["username"]).upper()}<span class="rq-chip">Waiting</span></div>'
                    f'<div class="rq-sub"><span>{_svg_mail}{q.get("email") or "-"}</span>'
                    f'<span>{_svg_clock}{dibuat}</span></div></div></div>', unsafe_allow_html=True)
                with c_btn.container(horizontal=True, horizontal_alignment="right", gap="small"):
                    klik_ok = st.button(":material/check: Approve", type="primary", key=f"rq_ok_{q['id']}", width="content")
                    klik_no = st.button(":material/close: Reject", key=f"rq_no_{q['id']}", width="content")
                if klik_ok:
                    if reset_ubah_status(q["id"], RESET_APPROVED, me.get("username", "")):
                        catat_riwayat("Approve reset password", q["username"])
                        ss["_pw_sukses"] = f"Approved. '{q['username']}' can now create a new password on the login page."
                        st.rerun()
                    st.error("Approve failed (check Supabase RLS policy for UPDATE).")
                if klik_no:
                    _dialog_tolak("pw", q["id"], q["username"], q.get("email"))

    # ── Sign-up approval: akun ke-2 (SPV) untuk kode yang sudah terdaftar ──
    with tab_su:
        import zlib
        _n_su = f'<span class="rq-count">{len(antrian_su)} waiting</span>' if antrian_su else ""
        st.markdown(f'<div class="rq-head"><h4>Sign-up approval</h4>{_n_su}</div>'
                    '<p class="rq-desc">A distributor code can have up to 2 accounts. The 2nd account is registered by an '
                    '<b>SPV</b> and can only log in after you approve it here. Reject means the account is not created.</p>',
                    unsafe_allow_html=True)
        st.button(":material/refresh: Refresh", key="rq_refresh_su", width="content")   # baca ulang permintaan baru
        if pesan_su := ss.pop("_su_sukses", None):
            st.success(pesan_su)
        if err_su:
            st.error(f"Could not load pending accounts (is the account_requests table created? see sql_account_requests.sql): {err_su}")
        elif not antrian_su:
            st.markdown('<div class="rq-empty"><svg width="64" height="64" viewBox="0 0 24 24" fill="none" '
                        'stroke="#6aa77f" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round">'
                        '<circle cx="12" cy="12" r="10"/><path d="M8 12.5l3 3 5-6"/></svg>'
                        '<b>No pending accounts</b>All caught up.</div>', unsafe_allow_html=True)
        _pastel = ["#ffe4ec", "#e0f2fe", "#fef3c7", "#dcfce7", "#ede9fe", "#ffedd5", "#fce7f3", "#e0e7ff"]
        for i, q in enumerate(antrian_su):
            try:
                dibuat = pd.Timestamp(q["created_at"]).tz_convert(ZONA_WAKTU).strftime("%d %b %Y, %H:%M")
            except Exception:
                dibuat = str(q.get("created_at", ""))[:16]
            with st.container(key=f"rqc_su{i}"):
                c_info, c_btn = st.columns([5, 2.4], vertical_alignment="center")
                c_info.markdown(
                    f'<div class="rq-card"><div class="rq-av" style="background:{_pastel[zlib.crc32(str(q["username"]).encode()) % len(_pastel)]}">'
                    f'{_hewan_avatar(q["username"])}</div><div>'
                    f'<div class="rq-name">{str(q["username"]).upper()}<span class="rq-chip">2nd account (SPV)</span></div>'
                    f'<div class="rq-sub"><span>{q.get("email") or "-"}</span><span>{dibuat}</span></div></div></div>',
                    unsafe_allow_html=True)
                with c_btn.container(horizontal=True, horizontal_alignment="right", gap="small"):
                    ok_su = st.button(":material/check: Approve", type="primary", key=f"rq_ok_su{i}", width="content")
                    no_su = st.button(":material/close: Reject", key=f"rq_no_su{i}", width="content")
                if no_su:
                    _dialog_tolak("su", q["id"], q["username"], q.get("email"))
                if ok_su:
                    _ok_su, _err_su = signup_putuskan(q["id"], True, me.get("username", ""))
                    if _ok_su:
                        catat_riwayat("Approve sign-up", q["username"])
                        ss["_su_sukses"] = f"Approved. {q['username']} ({q.get('email')}) can now log in."
                        st.rerun()
                    st.error(f"Failed: {_err_su or 'check Supabase RLS policy on account_requests / users'}")

    # ── Email boleh dipakai lebih dari 1 akun, per kode distributor ──
    with tab_em:
        from login_page import email_ganda_daftar, email_ganda_izinkan, email_ganda_cabut
        st.markdown("**Allow an email to be used by more than one account**")
        st.caption("Normally an email can only be registered once. Add an email here and choose the distributor codes it may "
                   "also be used for. During sign-up the user sees a notice that the email is shared before the account is created.")
        try:
            _peta_kode = {k: f"{k} · {v.get('distributor', '')}" for k, v in sorted(_shared.muat_distri_code_map().items())}
        except Exception as e:
            _peta_kode = {}
            st.error(f"Failed to load distributor list: {e}")
        with st.form("form_email_ganda", clear_on_submit=True):
            em_baru = st.text_input("Email", placeholder="name@example.com")
            kode_baru = st.multiselect("Allowed for distributor", list(_peta_kode), format_func=lambda k: _peta_kode.get(k, k))
            ok_em = st.form_submit_button("Allow", type="primary")
        if ok_em:
            em_baru = (em_baru or "").strip().lower()
            if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", em_baru):
                st.error("Enter a valid email.")
            elif not kode_baru:
                st.error("Choose at least one distributor.")
            else:
                err_em = email_ganda_izinkan(em_baru, kode_baru, me.get("username", ""))
                if err_em:
                    st.error(f"Failed to save: {err_em}")
                else:
                    catat_riwayat("Allow shared email", f"{em_baru}: {', '.join(kode_baru)}")
                    st.success(f"{em_baru} can now also be used for {', '.join(kode_baru)}.")
        st.divider()
        try:
            izin = email_ganda_daftar()
        except Exception as e:
            izin = []
            st.error(f"Failed to load list: {e}")
        if not izin:
            st.info("No shared emails yet.")
        for x in izin:
            c1, c2 = st.columns([5, 1])
            c1.markdown(f"**{x.get('email')}** → `{str(x.get('username') or '').upper()}` "
                        f"<span style='color:#888;font-size:12px'>by {x.get('decided_by') or '-'}</span>", unsafe_allow_html=True)
            if c2.button("Revoke", key=f"em_cabut_{x['id']}"):
                if email_ganda_cabut(x["id"], me.get("username", "")):
                    catat_riwayat("Revoke shared email", f"{x.get('email')}: {x.get('username')}")
                    st.rerun()
                else:
                    st.error(ss.get("err_tagging", "Failed to revoke."))

    # ── Bersihkan riwayat (tabel riwayat_noo) ──
    with tab_riw:
        _tab_clear_history()

# ═════════════════════════════════════════════════════════════════════════════
# MAIN
# ═════════════════════════════════════════════════════════════════════════════

# ═══════════════════════════════════════
# NOTIFIKASI BD SUPPORT (ikon lonceng kanan atas)
# ═══════════════════════════════════════
@swr_cache(ttl=30)      # stale-while-revalidate: refresh di latar belakang, halaman tidak menunggu
def _data_notifikasi() -> dict:
    """Permintaan yang menunggu BD Support: signup approval (akun ke-2 SPV), reset password, tiket Help & Support (In Progress)."""
    from login_page import reset_daftar, signup_daftar_pending
    out = {"signup": [], "reset": [], "help": []}
    try:
        out["signup"] = [{"user": str(x.get("username") or ""), "info": str(x.get("email") or ""), "waktu": x.get("created_at")}
                         for x in signup_daftar_pending()]
    except Exception:
        pass
    try:
        out["reset"] = [{"user": str(x.get("username") or ""), "info": str(x.get("email") or ""), "waktu": x.get("created_at")}
                        for x in reset_daftar()]
    except Exception:
        pass
    try:
        df = ambil_semua_tiket_help()
        for _, r in df.iterrows():
            if _status_fb(r.get("status")) == "In Progress":
                out["help"].append({"user": str(r.get("username") or "").upper(), "info": str(r.get("title") or "").strip(),
                                    "waktu": r.get("generated_at")})
    except Exception:
        pass
    for v in out.values():
        v.sort(key=lambda x: str(x.get("waktu") or ""), reverse=True)
    return out


def _jumlah_notifikasi() -> int:
    return sum(len(v) for v in _data_notifikasi().values())


def _buka_help_support():
    ss = st.session_state
    ss.halaman_aktif = "dashboard"
    ss["dash_view_pilih"] = ":material/chat: Help & Support"
    ss["_dash_view_terakhir"] = ":material/chat: Help & Support"


@st.dialog("Notifications", width="medium")
def dialog_notifikasi():
    d = _data_notifikasi()
    if st.button(":material/refresh: Refresh", key="notif_refresh"):
        _data_notifikasi.clear()
        st.rerun(scope="fragment")

    def _wkt(ts):
        try:
            w = pd.to_datetime(ts, utc=True).tz_convert(ZONA_WAKTU)
            return f"{w.strftime('%b')} {w.day} • {w.strftime('%H:%M')}"
        except Exception:
            return ""

    bagian = (("signup", ":material/how_to_reg:", "Signup approval", "Open Settings", lambda: tuju_halaman("pengaturan")),
              ("reset",  ":material/lock_reset:", "Password reset",  "Open Settings", lambda: tuju_halaman("pengaturan")),
              ("help",   ":material/chat:",       "Help & Support",  "Open Help & Support", _buka_help_support))
    ada = False
    for kunci, ikon, judul, label_btn, aksi in bagian:
        daftar = d.get(kunci, [])
        if not daftar:
            continue
        ada = True
        st.markdown(f"**{ikon} {judul}** — {len(daftar)} waiting")
        for x in daftar[:6]:
            st.markdown(f'<div style="padding:6px 12px;margin:3px 0;background:#faf8fc;border-left:3px solid #ff4f8b;'
                        f'border-radius:0 10px 10px 0;font-size:13px"><b>{_html_notif.escape(x["user"] or "-")}</b>'
                        f' <span style="color:#8a8499">· {_wkt(x["waktu"])}</span>'
                        + (f'<br><span style="color:#4a4560">{_html_notif.escape(x["info"][:90])}</span>' if x["info"] else "")
                        + '</div>', unsafe_allow_html=True)
        if len(daftar) > 6:
            st.caption(f"+ {len(daftar) - 6} more")
        if st.button(label_btn, key=f"notif_go_{kunci}"):
            aksi()
            st.rerun()      # rerun seluruh app (bukan hanya dialog) supaya dialog tertutup dan halaman benar-benar pindah
    if not ada:
        st.info("Nothing waiting. All caught up!")


def main():
    st.set_page_config(page_title="Store Validation", page_icon=":material/storefront:", layout="wide")
    ss = st.session_state

    # Login gate
    from login_page import require_login, keluar
    # mulai memuat data berat di latar belakang selagi user masih di halaman login
    _shared.prewarm(ambil_raw_noo, ambil_data_dashboard, _riwayat_cache)
    # BD & RSA Check memakai master toko BigQuery (besar) + normalisasi untuk similarity: muat lebih dulu di latar belakang
    # selagi user di login / halaman lain, supaya halaman itu tidak menunggu saat pertama dibuka.
    import app_submission as _sub
    _shared.prewarm(_sub.ambil_master_toko, _sub._master_ternormalisasi, _sub._indeks_kode_master)
    user = require_login("validation")

    IZIN_MASUK = {"RSA", "BD SUPPORT", "BD_SUPPORT"}      # penulisan peran BD di tabel users bisa spasi atau garis bawah
    if user.get("tagging") not in IZIN_MASUK:
        st.error("Access denied. This app is only for RSA and BD Support.")
        if st.button("Back to login"):
            keluar()          # hapus juga cookie login, kalau tidak sesi dipulihkan lagi dari cookie -> tetap Access denied
            st.rerun()
        st.stop()

    _shared.PENGGUNA = nama_pengguna()

    inisialisasi_state()

    CSS_PATH = os.path.join(os.path.dirname(__file__), "style_app.css")
    try:
        with open(CSS_PATH, encoding="utf-8") as f:
            st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)
    except FileNotFoundError:
        st.error(f"CSS tidak ketemu di: {CSS_PATH}")
    _shared.pasang_dropdown_otomatis()      # lebar popup dropdown mengikuti opsi terpanjang (tidak terpotong)

    if ss.get("pesan_toast"):
        st.toast(ss.pop("pesan_toast"), icon=ss.pop("pesan_toast_icon",":material/check_circle:"))
    if ss.get("sheet_err_penuh"):
        st.error(f"Google Sheet not updated (full error):\n\n{ss['sheet_err_penuh']}")
        if st.button("Dismiss sheet error", key="btn_tutup_sheet_err"):
            ss.pop("sheet_err_penuh", None)
            st.rerun()

    user = ss.get("user", {})
    if user.get("tagging") in PERAN_BALAS:          # lonceng notifikasi: signup approval / reset password / Help & Support
        from chat_feedback import _semua as _data_chat
        _shared.prewarm(_data_notifikasi, _data_chat)   # fetch awal di latar belakang
        _n_notif = _jumlah_notifikasi()
        if _n_notif > ss.get("_notif_terakhir", _n_notif):
            st.toast(f"{_n_notif - ss['_notif_terakhir']} new request(s) waiting", icon=":material/notifications:")
        ss["_notif_terakhir"] = _n_notif
        with st.container(key="notif_kanan"):
            if st.button(":material/notifications: Alerts", key="notif_open", help="Signup approvals, password resets, Help & Support"):
                dialog_notifikasi()
            if _n_notif:
                st.markdown(f'<span class="chat-badge">{_n_notif if _n_notif < 100 else "99+"}</span>', unsafe_allow_html=True)
    if user.get("tagging") in PERAN_BALAS:          # ikon chat kanan atas (bulatan merah = chat baru dari user), hanya BD Support
        _n_baru = jumlah_chat_baru()
        with st.container(key="ib_kanan"):
            if st.button(":material/chat: Chat", key="ib_open", help="Chats with users"):
                dialog_inbox_bd()
            if _n_baru:
                st.markdown(f'<span class="chat-badge">{_n_baru if _n_baru < 100 else "99+"}</span>', unsafe_allow_html=True)
    try:
        from presence import render_presence      # avatar siapa saja yang sedang online (kanan atas)
        render_presence(user)
    except Exception:
        pass
    tampil_welcome = not ss.get("_welcome_done")           # pop-up Welcome: sekali per login (semua peran)
    if tampil_welcome:
        ss["_welcome_done"] = True

    with st.sidebar:
        st.markdown(
            '<div class="brand">'
            '  <div class="brand-icon"><span class="mi">storefront</span></div>'
            '  Store Validation'
            '</div>'
            '<div class="brand-sub">NOO & SKU Mapping Dashboard</div>',
            unsafe_allow_html=True
        )
        is_bd = user.get("tagging") in ("BD SUPPORT", "BD_SUPPORT")
        for label, ikon, kunci in NAVIGASI:
            if kunci == "pengaturan" and not is_bd:
                continue
            nama_tombol = f"navaktif_{kunci}" if ss.halaman_aktif == kunci else f"nav_{kunci}"
            st.button(label, icon=ikon, key=nama_tombol, on_click=tuju_halaman,
                      args=(kunci,), width="stretch")

        st.link_button("Input NOO & SKU", "https://noo-submission.streamlit.app/",
                icon=":material/link:", use_container_width=True, key="nav_noo")

        # st.markdown(
        #     f'<div class="status-sidebar"><span class="titik"></span> Ready</div>'
        #     f'<div class="status-update">🕐 {ss.terakhir_update}</div>',
        #     unsafe_allow_html=True
        # )

        # ── Logout (fixed bottom sidebar via CSS) ────────────────────────────
        with st.container(key="logout"):
            if st.button(":material/logout: Log Out", width="stretch"):
                keluar()
                st.rerun()

    # Anti "jejak" halaman sebelumnya: st.empty() langsung mengosongkan isi halaman lama saat pindah halaman (tanpa menunggu
    # skrip selesai, mis. Settings yang membaca Supabase dulu), dan tiap halaman punya container sendiri.
    _slot_halaman = st.empty()
    with _slot_halaman.container(key=f"halaman_{ss.halaman_aktif}"):
        {
            "dashboard":  halaman_dashboard_tabs,
            "validasi":   halaman_validasi_toko,
            "bdrsa":      halaman_bd_rsa_check,
            "riwayat":    halaman_riwayat,
            "pengaturan": halaman_pengaturan,
        }[ss.halaman_aktif]()

    # pop-up Welcome di app_main HANYA untuk akun RSA yang belum memilih nama (app_submission tidak meminta nama). Nama ini yang tampil di tooltip avatar online.
    if str(user.get("tagging") or "").strip().upper() == "RSA" and not ss.get("rsa_nama"):
        from welcome import dialog_welcome
        dialog_welcome(user, indo=False, pilih_rsa=True)

if __name__ == "__main__":
    main()  