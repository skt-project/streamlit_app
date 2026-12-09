
import os
import datetime
import math
import re
import time

import numpy as np
import pandas as pd
import streamlit as st
from rapidfuzz import fuzz, process
import komponen
import shared as _shared
from login_page import require_login, keluar
from help_support import dialog_help_support
from welcome import dialog_welcome
from chat_feedback import dialog_chat_user, jumlah_baru
from feedback import minta_feedback, tampilkan_feedback_jika_diminta
from tutorial import picu_tutorial_otomatis, buka_tutorial, tampilkan_tutorial_jika_aktif
from shared import (
    # Constants
    CITY, JENIS_TOKO_DEFAULT, CHANNEL_DARI_STORE_TYPE, KOLOM_NOO_OUTPUT, KOLOM_SKU_OUTPUT, KOLOM_SKU_STAGED,
    KOLOM_SKU_TAMPIL, KOLOM_SKU_OPSIONAL, SKU_KOLOM_DB, TABLE_SUBMIT_NOO,
    ZONA_WAKTU, PENGGUNA, STATUS_REVIEW, STATUS_VALID,
    # Supabase
    sb_insert, sb_select, sb_cari_duplikat_kode, sb_cari_duplikat_sku, sb_cari_duplikat_kode_sku, sb_select_batch, ambil_raw_noo,
    sb_patch_by_kode_nama, swr_cache,
    # BigQuery
    bq_cari_duplikat_kode,
    # GSheets
    daftar_distributor, muat_distri_code_map, muat_distri_customer_code_raw,
    muat_distri_customer_name, muat_produk_lookup, muat_spv_sales_lookup,
    muat_deskripsi_produk,
    region_distributor, muat_distributor_dari_sheet,
    # Pivot / helpers
    pivot_sku_mapping, pivot_noo, noo_row_ke_supabase,
    hasil_ke_excel, catat_riwayat, waktu_sekarang,
    set_keterangan_noo, tampilkan_keterangan_noo,
    bangun_customer_code, cari_nama_produk, _kunci_produk, _sku_str, _sku_kunci,
    input_spv_sales, peta_spv_sales, judul_opsi,
    ke_wib_naive,
    SHEET_PRODUCT,
)
from zoneinfo import ZoneInfo
from urllib.parse import quote
import requests

# ═════════════════════════════════════════════════════════════════════════════
# NAVIGASI
# ═════════════════════════════════════════════════════════════════════════════
NAVIGASI = [
    ("NOO & SKU Submission",    ":material/description:", "pengajuan"),
    ("SPV Confirmation",  ":material/verified_user:", "spv"),
    ("History",           ":material/history:", "history"),
]

# peran yang boleh melihat semua distributor; akun lain (Admin Distributor, username = kode distributor)
# hanya melihat distributornya sendiri
PERAN_SEMUA_DISTRIBUTOR = ("RSA", "BD_SUPPORT", "BD SUPPORT")

# SPV Confirmation: hanya akun bertagging SPV (akun ke-2 sebuah kode distributor, username = kode distributor sehingga
# selalu terlacak ke distributornya) + peran internal. Akun Admin Distributor TIDAK punya menu ini.
PERAN_SPV_CONFIRMATION = ("SPV", "RSA", "BD_SUPPORT", "BD SUPPORT")

def boleh_spv_confirmation(user: dict) -> bool:
    return (user or {}).get("tagging") in PERAN_SPV_CONFIRMATION

# Menu "SPV Confirmation" di sidebar app_submission: hanya SPV. RSA & BD Support memakai BD & RSA NOO Check di app_main.
# boleh_spv_confirmation() sengaja TIDAK diubah karena halaman yang sama dipakai app_main.
PERAN_MENU_SPV = ("SPV",)

def tampil_menu_spv(user: dict) -> bool:
    return (user or {}).get("tagging") in PERAN_MENU_SPV

def distributor_terkunci(user: dict):
    if (user or {}).get("tagging") in PERAN_SEMUA_DISTRIBUTOR:
        return None
    kode = str((user or {}).get("username", "")).strip().upper()
    try:
        info = _shared.muat_distri_code_map().get(kode)
    except Exception:
        info = None
    return info["distributor"] if info else ""

def cocok_company_code(seri: pd.Series, kandidat: set) -> pd.Series:
    """Baris yang Customer Code-nya = awalan brand (12 G2G / 17 NXP-BB) + salah satu company code di `kandidat`.
    Dicocokkan PERSIS setelah awalan dibuang (bukan 'mengandung'), supaya SP tidak ikut mengambil data SPL, SM data SMxx, dst."""
    sisa = seri.fillna("").astype(str).str.strip().str.upper().str.replace(r"^(12|17)\s*/?\s*", "", regex=True)
    return sisa.isin({k.strip().upper() for k in kandidat if k and k.strip()})

def _ingat_scroll_tabel():
    st.components.v1.html("""<script>
(function(){
  var W = window.parent; if (!W || W.__skpScrollInit) return; W.__skpScrollInit = true;
  var D = W.document, simpan = {}, KUNCI = ['tabel_spv_scroll','tabel_noo_scroll','tabel_manual_scroll'];
  function pasang(){
    KUNCI.forEach(function(k){
      var el = D.querySelector('.st-key-' + k); if (!el) return;
      if (!el.__skpBound) {
        el.__skpBound = true;
        el.__skpUser = 0;
        ['wheel','pointerdown','touchstart','keydown'].forEach(function(ev){
          el.addEventListener(ev, function(){ el.__skpUser = Date.now(); }, {passive:true}); });
        // nilai 0 hanya dicatat kalau user yang menggeser (bukan reset otomatis saat rerun)
        el.addEventListener('scroll', function(){
          if (el.scrollLeft > 0 || Date.now() - el.__skpUser < 1500) simpan[k] = el.scrollLeft; }, {passive:true});
      }
      {
        var x = simpan[k] || 0;
        if (x > 0 && el.scrollLeft === 0 && !el.__skpRestoring) {
          el.__skpRestoring = true; var n = 0;
          (function ulang(){ el.scrollLeft = x; if (++n < 12 && Math.abs(el.scrollLeft - x) > 2) setTimeout(ulang, 60);
                             else el.__skpRestoring = false; })();
        }
      }
    });
  }
  new W.MutationObserver(function(){ W.requestAnimationFrame(pasang); }).observe(D.body, {childList:true, subtree:true});
  pasang();
})();
</script>""", height=0)


def tuju_halaman(nama):
    ss = st.session_state
    if ss.get("halaman_aktif") == "pengajuan" and nama != "pengajuan":
        for k in ["bulk_data","bulk_kode_noo","bulk_nama_noo","noo_keterangan",
                  "noo_batch_terkirim","unggah_pengajuan","sku_last_batch","sku_last_n","sku_msg"]:
            ss.pop(k, None)
    ss.halaman_aktif = nama

def inisialisasi_state():
    ss = st.session_state
    ss.setdefault("halaman_aktif", "pengajuan")
    ss.setdefault("riwayat", [])
    ss.setdefault("terakhir_update", waktu_sekarang())
    ss.setdefault("pesan_toast", None)
    ss.setdefault("pesan_toast_icon", ":material/check_circle:")
    # SPV
    ss.setdefault("spv_tampil_error", False)
    ss.setdefault("baris_spv", [])
    ss.setdefault("sim_tanda", None)
    ss.setdefault("sim_hasil", {})

# ═════════════════════════════════════════════════════════════════════════════
# SIMILARITY (untuk SPV Confirmation)
# ═════════════════════════════════════════════════════════════════════════════
# MIFTAH EDIT: KOLOM_MASTER lama (Customer Store Code, Store Name, Store Address, City, Region) DIGANTI.
# Kolom kode sekarang "Cust ID" (dari cust_id BigQuery) + 3 kolom reference_id_* khusus similarity.
KOLOM_REF    = ["reference_id_skt", "reference_id_g2g", "reference_id_tph"]   # MIFTAH EDIT: baru
KOLOM_DIST   = ["distributor_skt", "distributor_g2g", "distributor_tph"]   # untuk lookup region distributor
KOLOM_MASTER = ["Cust ID", "Store Name", "Store Address", "City", "Region"] + KOLOM_REF + KOLOM_DIST   # MIFTAH EDIT: ganti
BOBOT_NAMA    = 0.4; BOBOT_ALAMAT = 0.4; BOBOT_KOTA = 0.1; BOBOT_REGION = 0.1
AMBANG_NAMA   = 80;  AMBANG_ALAMAT = 60; AMBANG_GABUNGAN = 75
AMBANG_NAMA_SAJA = 90; AMBANG_WILAYAH = 90
AMBANG_NAMA_MIN  = 70   # kandidat minimal: skor nama >= ini, lalu diurutkan by skor gabungan tertinggi
MIN_HURUF_ALAMAT = 4
SELISIH_NAMA_TERBAIK = 8  # kandidat harus punya skor nama dalam rentang ini dari skor nama tertinggi
AMBANG_NAMA_KUAT = 90   # hit di dalam Region dengan skor NAMA di bawah ini -> coba juga cari di luar Region
SELISIH_NAMA_LUAR = 3    # hasil luar Region dipakai kalau skor namanya minimal sekian poin lebih tinggi

def _skor_nama_hit(nama_noo, teks_hit) -> float:
    """Skor kemiripan NAMA saja antara nama NOO dan 'NAMA MASTER (xx%)' (persen gabungan di belakang dibuang)."""
    nama_mst = re.sub(r"\s*\(\d+(?:\.\d+)?%\)\s*$", "", str(teks_hit or ""))
    a, b = normalisasi_nama(nama_noo), normalisasi_nama(nama_mst)
    return _skor_token_nama(a, b) if a and b else 0.0
KATA_UMUM_NAMA   = {"TOKO","KIOS","KIOSK","UD","CV","PT","WARUNG","TK","SWALAYAN","MINIMARKET","SUPERMARKET",
                    "TOSERBA","GROSIR","AGEN","DEPO","DEPOT"}   # kata jenis usaha: tidak membedakan toko
SINGKATAN_ALAMAT = {"JL":"JALAN","JLN":"JALAN","GG":"GANG"}
KATA_BUANG_ALAMAT  = {"NO","NOMOR"}
KATA_BUANG_WILAYAH = {"KOTA","KAB","KABUPATEN"}

def _bersihkan(teks) -> str:
    s = re.sub(r"[\"'`´‘’“”]", "", str(teks or "").upper())      # tanda kutip dibuang dulu (D'LAUT -> DLAUT)
    s = re.sub(r"[^A-Z0-9 ]"," ", s)                             # simbol lain jadi spasi (TOKO-ABC -> TOKO ABC)
    return re.sub(r"\s+", " ", s).strip()

def normalisasi_nama(teks) -> str:
    bersih = _bersihkan(teks)
    token  = [t for t in bersih.split() if t not in KATA_UMUM_NAMA]
    return " ".join(token) if token else bersih

def normalisasi_alamat(teks, kota="") -> str:
    s = re.sub(r"\b(RT|RW)\.?\s*\d+\b"," ", str(teks or "").upper())
    kata_kota = set(_bersihkan(kota).split())
    token = []
    for t in _bersihkan(s).split():
        if t in KATA_BUANG_ALAMAT or t in kata_kota:
            continue
        token.append(SINGKATAN_ALAMAT.get(t, t))
    return " ".join(token)

def normalisasi_wilayah(teks) -> str:
    return " ".join(t for t in _bersihkan(teks).split() if t not in KATA_BUANG_WILAYAH)

# MIFTAH EDIT (DIHAPUS): REGION_DUMMY, master dummy (6 toko tetap + 300 acak + kode CSC-xxxxx), PAKAI_MASTER_DUMMY.
# MIFTAH EDIT (BARU): master toko sekarang diambil dari BigQuery (gt_schema.master_store_database_basis).
@swr_cache(ttl=600, salin=False)     # data besar, hanya dibaca
def ambil_master_toko() -> pd.DataFrame:
    client = _shared.get_bq_client()
    query = f"""
        SELECT
          CAST(cust_id AS STRING)          AS `Cust ID`,
          CAST(store_name AS STRING)       AS `Store Name`,
          CAST(address AS STRING)          AS `Store Address`,
          CAST(city AS STRING)             AS `City`,
          CAST(region AS STRING)           AS `Region`,
          CAST(reference_id_skt AS STRING) AS `reference_id_skt`,
          CAST(reference_id_g2g AS STRING) AS `reference_id_g2g`,
          CAST(reference_id_tph AS STRING) AS `reference_id_tph`,
          CAST(distributor_skt AS STRING)  AS `distributor_skt`,
          CAST(distributor_g2g AS STRING)  AS `distributor_g2g`,
          CAST(distributor_tph AS STRING)  AS `distributor_tph`
        FROM `{_shared.GCP_PROJECT_ID}.{_shared.BQ_MASTER_STORE}`
        WHERE cust_id IS NOT NULL AND TRIM(CAST(cust_id AS STRING)) != ''
    """
    rows = [dict(r) for r in client.query(query).result()]
    df = pd.DataFrame(rows, columns=KOLOM_MASTER).fillna("")
    return df.astype(str)

def _normalkan_master(m: pd.DataFrame) -> pd.DataFrame:
    m = m.copy()
    m["_nama"]   = m["Store Name"].map(normalisasi_nama)
    m["_alamat"] = [normalisasi_alamat(a,k) for a,k in zip(m["Store Address"], m["City"])]
    m["_kota"]   = m["City"].map(normalisasi_wilayah)
    m["_region"] = m["Region"].map(normalisasi_wilayah)
    m["_dist"]   = [{re.sub(r"[^A-Z0-9]", "", str(v).upper()) for v in vs} - {"", "-"}
                    for vs in zip(*(m[k] for k in KOLOM_DIST))]   # distributor skt/g2g/tph baris master
    return m

# MIFTAH EDIT (BARU): pencocokan kode pasti. Customer Store Code NOO dicek ke reference_id_skt/g2g/tph di master,
#   kalau ketemu -> tampilkan cust_id + store_name baris master itu.
def _teks_distributor(dists, brand: str = "") -> str:
    d_skt, d_g2g, d_tph = (list(dists) + ["", "", ""])[:3] if dists else ("", "", "")
    for d in (d_g2g, d_skt, d_tph):
        d = str(d or "").strip()
        if d and d not in ("-", "nan", "None"):
            return d
    return ""

def _kunci_kode(v) -> str:
    return str(v or "").strip().upper()

@swr_cache(ttl=600, salin=False)
def _indeks_kode_master() -> dict:
    m = ambil_master_toko()
    indeks = {}
    for kol in KOLOM_REF:
        for cid, nama, alamat, region, ref, d1, d2, d3, kota in zip(
                m["Cust ID"], m["Store Name"], m["Store Address"], m["Region"], m[kol],
                m["distributor_skt"], m["distributor_g2g"], m["distributor_tph"], m["City"]):
            k = _kunci_kode(ref)
            if k and k not in indeks:
                indeks[k] = (str(cid), str(nama), str(alamat), str(region), (str(d1), str(d2), str(d3)), str(kota))
    return indeks

@swr_cache(ttl=600, salin=False)
def _master_ternormalisasi() -> pd.DataFrame:
    return _normalkan_master(ambil_master_toko())

MAKS_GABUNG_TOKEN = 3   # maksimal berapa kata bersebelahan yang boleh digabung saat mencocokkan

def _skor_token_nama(a: str, b: str) -> float:
    ta, tb = a.split(), b.split()
    if not ta or not tb:
        return 0.0

    def rentang(t):
        for i in range(len(t)):
            for k in range(1, MAKS_GABUNG_TOKEN + 1):
                if i + k <= len(t):
                    yield i, k, "".join(t[i:i + k])

    pasangan = []
    for i, ka, x in rentang(ta):
        for j, kb, y in rentang(tb):
            if x == y:
                sk = 100.0
            elif any(c.isdigit() for c in x + y):
                sk = 0.0
            else:
                sk = float(fuzz.ratio(x, y))
                if sk < 60:
                    sk = 0.0
            if sk:
                pasangan.append((sk, -(ka + kb), i, ka, j, kb))   # skor sama -> utamakan kata tunggal, bukan gabungan
    pasangan.sort(reverse=True)
    pakai_a, pakai_b, total, n_pasang = set(), set(), 0.0, 0
    for sk, _, i, ka, j, kb in pasangan:
        ra, rb = set(range(i, i + ka)), set(range(j, j + kb))
        if ra & pakai_a or rb & pakai_b:
            continue
        pakai_a |= ra; pakai_b |= rb
        total += sk; n_pasang += 1
    # satu gabungan dihitung satu pasangan, jadi menggabungkan kata tidak menghukum skor
    la = n_pasang + (len(ta) - len(pakai_a))
    lb = n_pasang + (len(tb) - len(pakai_b))
    dasar = total / min(la, lb)
    skor = dasar * (min(la, lb) / max(la, lb)) ** 0.25
    # semua kata nama yang lebih pendek ada PERSIS di nama yang lebih panjang (AELLA -> AELLA COSMETIC / PASSO):
    # itu toko yang sama dengan tambahan kata, jauh lebih mirip daripada kata berbeda yang hanya mirip huruf (ABELL)
    # a = nama NOO, b = nama master. Master yang hanya 1 kata (mis. "TOP" dari "TOP TOKO") TIDAK boleh dianggap cocok
    # hanya karena kata itu ada di nama NOO yang lebih panjang; aturan ini untuk NOO yang lebih pendek, atau subset >= 2 kata.
    sa, sb = set(ta), set(tb)
    if (sa <= sb) or (sb <= sa and len(sb) >= 2):
        tambahan = abs(len(sa) - len(sb))
        skor = max(skor, max(80.0, 96.0 - 4.0 * tambahan))
    return skor

def _hitung_skor(nama, alamat, kota, master, region_noo=()):
    n = len(master)
    nama_n   = normalisasi_nama(nama)
    alamat_n = normalisasi_alamat(alamat, kota)
    kota_n   = normalisasi_wilayah(kota)
    # kata kota di nama NOO (mis. "TOP MODE MAKASSAR", kota Makassar) bukan bagian nama toko; kota sudah dinilai sendiri
    _kt = set(kota_n.split())
    _tanpa_kota = " ".join(t for t in nama_n.split() if t not in _kt)
    if _tanpa_kota:
        nama_n = _tanpa_kota
    region_n = [r for r in (normalisasi_wilayah(x) for x in region_noo) if r]
    skor_nama   = process.cdist([nama_n], master["_nama"].tolist(), scorer=fuzz.token_set_ratio, workers=1)[0]
    # pass 1 (token_set_ratio) hanya menyaring kandidat; skor akhir dari pass 2 (token per token, angka harus sama)
    top = np.argsort(-skor_nama)[:100]
    nama_master = master["_nama"].to_numpy()
    halus = np.zeros(n)
    for j in top:
        if skor_nama[j] >= AMBANG_NAMA_MIN:
            halus[j] = _skor_token_nama(nama_n, nama_master[j])
    skor_nama = halus
    ada_alamat  = (len(alamat_n) >= MIN_HURUF_ALAMAT) & master["_alamat"].ne("").to_numpy()
    skor_alamat = (process.cdist([alamat_n], master["_alamat"].tolist(), scorer=fuzz.token_set_ratio, workers=1)[0]
                   if ada_alamat.any() else np.zeros(n))
    ada_kota    = bool(kota_n) & master["_kota"].ne("").to_numpy()
    skor_kota   = (process.cdist([kota_n], master["_kota"].tolist(), scorer=fuzz.ratio,
                                  score_cutoff=AMBANG_WILAYAH, workers=1)[0]
                   if ada_kota.any() else np.zeros(n))
    ada_region  = bool(region_n) & master["_region"].ne("").to_numpy()
    skor_region = (np.max([process.cdist([r], master["_region"].tolist(), scorer=fuzz.ratio,
                                          score_cutoff=AMBANG_WILAYAH, workers=1)[0] for r in region_n], axis=0)
                   if ada_region.any() else np.zeros(n))
    bobot   = BOBOT_NAMA + BOBOT_ALAMAT*ada_alamat + BOBOT_KOTA*ada_kota + BOBOT_REGION*ada_region
    jumlah  = (BOBOT_NAMA*skor_nama + BOBOT_ALAMAT*skor_alamat*ada_alamat
               + BOBOT_KOTA*skor_kota*ada_kota + BOBOT_REGION*skor_region*ada_region)
    gabungan = jumlah / bobot
    lolos = np.where(
        ada_alamat,
        (skor_nama>=AMBANG_NAMA) & (skor_alamat>=AMBANG_ALAMAT) & (gabungan>=AMBANG_GABUNGAN),
        (skor_nama>=AMBANG_NAMA_SAJA) & (gabungan>=AMBANG_GABUNGAN),
    )
    return {"nama":skor_nama,"alamat":skor_alamat,"kota":skor_kota,"region":skor_region,
            "ada_alamat":ada_alamat,"ada_kota":ada_kota,"ada_region":ada_region,
            "gabungan":gabungan,"lolos":lolos}

JUMLAH_OPSI_SIM = 3      # berapa kandidat teratas yang muncul di dropdown Similarity (Name)

def cari_kemiripan_top(nama, alamat, kota, master, region_noo=(), nama_min=AMBANG_NAMA_MIN, n=JUMLAH_OPSI_SIM):
    """Daftar maksimal n kandidat, urut dari yang paling mirip. Tiap item: (cust_id, 'NAMA (xx%)', alamat, region, (dist...), kota).
    Item pertama = pilihan otomatis. Kosong kalau tidak ada kandidat."""
    if master is None or master.empty or not normalisasi_nama(nama):
        return []
    alamat_noo = alamat      # alamat NOO asli
    h = _hitung_skor(nama, alamat, kota, master, region_noo)
    semua = h["nama"] >= nama_min
    if not semua.any():
        return []
    # NAMA DULU: kelompok utama = kandidat dengan skor nama setara yang terbaik; alamat/kota/region baru menentukan di antara
    # nama-nama yang sama miripnya. Kandidat lain (nama >= nama_min) mengisi sisa slot dropdown.
    utama = semua & (h["nama"] >= float(h["nama"][semua].max()) - SELISIH_NAMA_TERBAIK)
    # GROUPING CITY: kalau ada kandidat utama di kota yang sama dengan NOO, utamakan itu saja.
    sekota = utama & h["ada_kota"] & (h["kota"] >= AMBANG_WILAYAH)
    if sekota.any():
        utama = sekota
    # master beralamat kosong tidak ikut dinilai di skor gabungan -> beri penalti supaya kalah dari master beralamat
    skor = h["gabungan"].astype(float).copy()
    if len(normalisasi_alamat(alamat_noo, kota)) >= MIN_HURUF_ALAMAT:
        skor = skor - 15.0 * master["_alamat"].eq("").to_numpy()
    urut = lambda mask: [int(i) for i in np.argsort(-np.where(mask, skor, -1000.0)) if mask[i]]
    urutan = urut(utama) + urut(semua & ~utama)

    def bentuk(i):
        baris  = master.iloc[i]
        almt   = str(baris["Store Address"])
        if almt.strip():
            a_noo, a_mst = normalisasi_alamat(alamat_noo, kota), str(baris["_alamat"])
            if a_noo and a_mst:
                skor_a = float(h["alamat"][i]) if h["ada_alamat"][i] else float(fuzz.token_set_ratio(a_noo, a_mst))
                almt = f"{almt} ({skor_a:.0f}%)"
        region = str(baris["Region"])
        if region.strip() and h["ada_region"][i]:
            region = f"{region} ({h['region'][i]:.0f}%)"
        kota_mst = str(baris["City"])
        if kota_mst.strip() and h["ada_kota"][i]:
            kota_mst = f"{kota_mst} ({h['kota'][i]:.0f}%)"
        return (str(baris["Cust ID"]), f'{baris["Store Name"]} ({h["gabungan"][i]:.0f}%)', almt, region,
                (str(baris["distributor_skt"]), str(baris["distributor_g2g"]), str(baris["distributor_tph"])), kota_mst)

    hasil, dipakai = [], set()
    for i in urutan:
        cid = str(master.iloc[i]["Cust ID"])
        if cid in dipakai:
            continue
        dipakai.add(cid); hasil.append(bentuk(i))
        if len(hasil) >= n:
            break
    return hasil

def cari_kemiripan(nama, alamat, kota, master, region_noo=(), nama_min=AMBANG_NAMA_MIN):
    hasil = cari_kemiripan_top(nama, alamat, kota, master, region_noo, nama_min, n=1)
    return hasil[0] if hasil else None

# {(kunci distributor, min_porsi, id master): hasil}; master baru (refresh) -> id beda -> hitung ulang.
# Disimpan di modul shared (bukan di file ini) supaya tidak ikut hilang kalau file ini dijalankan ulang tiap rerun.
_MEMO_REGION = _shared.__dict__.setdefault("_MEMO_REGION_SUB", {})

def region_dari_master(distributor: str, min_porsi: float = 0.05) -> tuple:
    kunci = re.sub(r"[^A-Z0-9]", "", str(distributor or "").upper())
    if not kunci:
        return ()
    try:
        m = ambil_master_toko()
    except Exception:
        return ()
    kunci_memo = (kunci, min_porsi, id(m))
    if kunci_memo not in _MEMO_REGION:
        if len(_MEMO_REGION) > 500:
            _MEMO_REGION.clear()
        _MEMO_REGION[kunci_memo] = _hitung_region_dari_master(m, kunci, min_porsi)
    return _MEMO_REGION[kunci_memo]

def _hitung_region_dari_master(m, kunci: str, min_porsi: float) -> tuple:
    """Berat (regex di seluruh master x 3 kolom) -> dipanggil lewat memo di atas, bukan di setiap rerun."""
    cocok = None
    for kol in KOLOM_DIST:
        mk = m[kol].str.upper().str.replace(r"[^A-Z0-9]", "", regex=True) == kunci
        cocok = mk if cocok is None else (cocok | mk)
    hitung = m.loc[cocok, "Region"].str.strip()
    hitung = hitung[hitung != ""].value_counts()
    if hitung.empty:
        return ()
    return tuple(sorted(r for r, n in hitung.items() if n / hitung.sum() >= min_porsi))

@st.cache_data(ttl=600, show_spinner=False)
def _wilayah_per_region_grup() -> dict:
    """{Region kolom J (mis. 'Region 2'): {wilayah kolom F (mis. 'Jabodetabek', 'West Java')}} dari sheet Distributor Mapping.
    Ditaruh di file ini (bukan shared.py) supaya tidak bergantung pada modul shared yang belum ter-reload."""
    df = pd.read_csv(_shared._url_distri_mapping(), dtype=str).fillna("")
    hasil = {}
    if df.shape[1] < 10:
        return hasil
    for _, r in df.iterrows():
        reg, wil, nama = r.iloc[9].strip(), r.iloc[5].strip(), r.iloc[1].strip()
        if not reg or not wil or not nama or nama in ("Distributor Name", df.columns[1]):
            continue
        hasil.setdefault(reg, set()).add(wil)
    return hasil

def _region_dalam_grup(distributor, regions) -> tuple:
    """Daftar wilayah distributor (dari master BigQuery) dibuang yang di luar REGION (kolom J) distributor ini, mis. distributor
    Region 2 yang di master juga tercatat di 'Southern Sumatera' (Region 1). Dipakai untuk tampilan "Region:" dan pencarian.
    Kalau Region tidak bisa ditentukan / semua wilayah terbuang, daftar aslinya dikembalikan."""
    regions = tuple(regions or ())
    if not regions:
        return regions
    try:
        grup = _shared.region_grup(distributor)
        wilayah = _wilayah_per_region_grup().get(grup) if grup else None
    except Exception:
        return regions
    if not wilayah:
        return regions
    dasar = lambda t: re.sub(r"\s*\d+$", "", t).strip()
    w_n = {normalisasi_wilayah(w) for w in wilayah}
    w_d = {dasar(w) for w in w_n}
    tetap = tuple(r for r in regions if normalisasi_wilayah(r) in w_n or dasar(normalisasi_wilayah(r)) in w_d)
    return tetap or regions

def _batasi_grup_region(master, distributor):
    """Batasi master ke toko di wilayah (kolom F) yang termasuk REGION (kolom J, mis. Region 2) distributor ini, supaya
    Similarity tidak mengambil toko dari Region lain (mis. distributor Region 2 tapi cocok ke Southern Sumatera = Region 1).
    Cocok persis / sama setelah angka di belakang dibuang (tanpa fuzzy, karena 'Sumatera' mirip 'Sulawesi'). None = tidak bisa
    ditentukan (Region distributor tidak ada di sheet / tidak ada wilayah master yang cocok) -> pakai aturan lama."""
    if master is None:
        return None
    try:
        grup = _shared.region_grup(distributor)
        wilayah = _wilayah_per_region_grup().get(grup) if grup else None
    except Exception as e:
        st.session_state["_grup_region_err"] = f"{type(e).__name__}: {str(e)[:150]}"    # ditampilkan di halaman, bukan diam-diam
        return None
    if not wilayah:
        return None
    dasar = lambda t: re.sub(r"\s*\d+$", "", t).strip()
    w_n = {normalisasi_wilayah(w) for w in wilayah}
    w_n.discard("")
    w_dasar = {dasar(w) for w in w_n}
    cocok = {mr for mr in master["_region"].unique() if mr and (mr in w_n or dasar(mr) in w_dasar)}
    if not cocok:
        return None
    return master[master["_region"].isin(cocok)]

def _batasi_region(master, region_noo, distributor=""):
    dibatasi = _batasi_grup_region(master, distributor)
    if dibatasi is not None:
        return dibatasi
    region_n = {r for r in (normalisasi_wilayah(x) for x in region_noo) if r}
    kunci_d  = re.sub(r"[^A-Z0-9]", "", str(distributor or "").upper())
    if master is None or not region_n:
        return master
    # sheet Distributor Mapping menulis region bernomor ("Sulawesi 1"), master BigQuery bisa tanpa nomor ("Sulawesi")
    dasar = lambda t: re.sub(r"\s*\d+$", "", t).strip()
    cocok = {mr for mr in master["_region"].unique()
             if mr and any(mr == r or dasar(mr) == dasar(r) or fuzz.ratio(mr, r) >= AMBANG_WILAYAH for r in region_n)}
    # toko master yang distributornya SAMA dengan distributor baris ini ikut jadi kandidat walau region-nya
    # tertulis beda di master (mis. "Southern Sulawesi" vs "Sulawesi 1")
    milik = master["_dist"].map(lambda d: kunci_d in d) if kunci_d else False
    return master[master["_region"].isin(cocok) | milik]

def kota_dari_alamat(alamat, kota_form, daftar_kota) -> str:
    tok = _bersihkan(alamat).split()
    form_n = normalisasi_wilayah(kota_form)
    if not tok:
        return kota_form
    teks = " " + " ".join(tok) + " "
    ketemu = []
    for kn in daftar_kota:
        if not kn or len(kn) < 3:
            continue
        pos = teks.rfind(f" {kn} ")
        if pos >= 0:
            ketemu.append((len(kn.split()), pos, kn))
    if not ketemu:
        return kota_form
    if form_n and any(kn == form_n for _, _, kn in ketemu):
        return kota_form
    return max(ketemu)[2].title()

def terapkan_similarity(baris_spv, region_noo=()):
    try:
        master = _master_ternormalisasi()
        indeks = _indeks_kode_master()
    except Exception as e:
        st.warning(f"Gagal memuat master toko: {e}")
        master, indeks = None, {}
    master_per_region = {}                            # cache master yang sudah dipersempit, per region
    daftar_kota = sorted(set(master["_kota"])) if master is not None else []
    for b in baris_spv:
        # kota efektif: kalau alamat menyebut kota lain dari form, ambil kota dari alamat
        b["kota_efektif"] = kota_dari_alamat(b.get("alamat", ""), b.get("kota", ""), daftar_kota)
        rg = tuple(b.get("region_noo") or region_noo)  # region distributor BARIS ini
        kk = (rg, b["distributor"])
        if master is not None and kk not in master_per_region:
            master_per_region[kk] = _batasi_region(master, rg, b["distributor"])
        master_b = master_per_region.get(kk)
        hit = indeks.get(_kunci_kode(b["store_code"]))            # 1) cocok kode
        if hit and str(hit[2]).strip():                            # cocok kode pun tetap tampilkan % kemiripan alamat
            a_noo, a_mst = normalisasi_alamat(b["alamat"], b["kota_efektif"]), normalisasi_alamat(hit[2], b["kota_efektif"])
            if a_noo and a_mst:
                hit = (hit[0], hit[1], f"{hit[2]} ({fuzz.token_set_ratio(a_noo, a_mst):.0f}%)") + tuple(hit[3:])
        if hit and len(hit) > 5 and str(hit[5]).strip() and "%)" not in str(hit[5]):   # jalur cocok-kode: tambah % kota
            k_noo, k_mst = normalisasi_wilayah(b["kota_efektif"]), normalisasi_wilayah(hit[5])
            if k_noo and k_mst:
                hit = tuple(hit[:5]) + (f"{hit[5]} ({fuzz.ratio(k_noo, k_mst):.0f}%)",)
        if hit and "%)" not in str(hit[1]):                        # jalur cocok-kode: nama master belum punya % -> tambahkan
            n_noo, n_mst = normalisasi_nama(b["nama"]), normalisasi_nama(hit[1])
            if n_noo and n_mst:
                hit = (hit[0], f"{hit[1]} ({fuzz.token_set_ratio(n_noo, n_mst):.0f}%)") + tuple(hit[2:])
        opsi = [hit] if hit else []                                 # kandidat untuk dropdown Similarity (Name); [0] = otomatis
        if not hit and master_b is not None:                       # 2) fuzzy (hanya di region distributor baris ini)
            opsi = cari_kemiripan_top(b["nama"], b["alamat"], b["kota_efektif"], master_b, rg)
            hit = opsi[0] if opsi else None
        # 3) di LUAR Region distributor. Jalan kalau (a) tidak ada hit di Region, atau (b) NAMA hit di Region lemah
        #    (mis. ABELL padahal AELLA COSMETIC ada di master Region lain).
        lewat_kode = bool(indeks.get(_kunci_kode(b["store_code"])))
        sk_nama_dalam = _skor_nama_hit(b["nama"], hit[1]) if (hit and not lewat_kode) else 100.0
        lemah = bool(hit) and not lewat_kode and sk_nama_dalam < AMBANG_NAMA_KUAT
        # Slot dropdown yang belum penuh (< 3) juga diisi dari seluruh master, di bawah kandidat dalam Region.
        if (not hit or lemah or len(opsi) < JUMLAH_OPSI_SIM) and master is not None and master_b is not master:
            luar = cari_kemiripan_top(b["nama"], b["alamat"], b["kota_efektif"], master, rg,
                                      nama_min=AMBANG_NAMA if hit else AMBANG_NAMA_SAJA)
            luar = [tuple(x[:3]) + (f"{str(x[3]).strip()} ⚠ outside Region".strip(),) + tuple(x[4:]) for x in luar]
            # hasil luar Region jadi pilihan utama hanya kalau tidak ada hit di Region / hit di Region lemah DAN NAMA luar jelas lebih mirip
            if luar and (not hit or (lemah and _skor_nama_hit(b["nama"], luar[0][1]) >= sk_nama_dalam + SELISIH_NAMA_LUAR)):
                opsi = luar + opsi
            elif luar:
                opsi = opsi + luar
            lihat, rapi = set(), []
            for x in opsi:                                          # buang kandidat kembar (Cust ID sama), maksimal 3
                if x[0] not in lihat:
                    lihat.add(x[0]); rapi.append(x)
            opsi = rapi[:JUMLAH_OPSI_SIM]
        b["sim_opsi"] = tuple(opsi)
        _set_sim_dari_hit(b, opsi[0] if opsi else None)

def _set_sim_dari_hit(b, hit):
    """Isi kolom-kolom Similarity baris b dari satu kandidat (kode, nama, alamat, region, dists, kota); None -> kosong."""
    if hit:
        b["similarity_kode"], b["similarity_nama"], b["similarity_alamat"], b["similarity_region"] = hit[:4]
        b["similarity_distri"] = _teks_distributor(hit[4] if len(hit) > 4 else (), b.get("brand", ""))
        b["similarity_kota"] = hit[5] if len(hit) > 5 else ""
    else:
        b["similarity_kode"] = b["similarity_nama"] = b["similarity_alamat"] = b["similarity_region"] = ""
        b["similarity_distri"] = b["similarity_kota"] = ""

def kunci_pilih_sim(b) -> str:
    return f"spv_simpilih_{re.sub(r'[^A-Za-z0-9_]', '', str(b['id']))}"

def terapkan_pilihan_sim(b):
    """Kolom Similarity lain mengikuti kandidat yang dipilih di dropdown Similarity (Name); belum dipilih -> kandidat pertama."""
    opsi = b.get("sim_opsi") or ()
    if not opsi:
        return
    idx = st.session_state.get(kunci_pilih_sim(b), 0)
    if not isinstance(idx, int) or not 0 <= idx < len(opsi):
        idx = 0
    _set_sim_dari_hit(b, opsi[idx])

VERSI_SIMILARITY = 11  # naikkan setiap logika Similarity berubah, supaya hasil lama di sesi tidak dipakai lagi tanpa harus klik Refresh

def isi_similarity_spv(baris, region_noo):
    ss    = st.session_state
    tanda = (VERSI_SIMILARITY, tuple((b["id"],b["store_code"],b["nama"],b["alamat"],b["kota"],tuple(b.get("region_noo") or ())) for b in baris), tuple(region_noo))
    if ss.get("sim_tanda") != tanda:
        terapkan_similarity(baris, region_noo)
        ss.sim_tanda = tanda
        ss.sim_hasil = {b["id"]: tuple(b.get("sim_opsi") or ()) for b in baris}
        for b in baris:                                     # kandidat berubah -> pilihan dropdown lama dibuang (kembali ke teratas)
            ss.pop(kunci_pilih_sim(b), None)
    else:
        for b in baris:
            hasil = ss.sim_hasil.get(b["id"], ())
            b["sim_opsi"] = tuple(hasil) if (isinstance(hasil, tuple) and all(isinstance(x, tuple) for x in hasil)) else ()
    for b in baris:
        terapkan_pilihan_sim(b)

def _teks(v) -> str:
    return "" if pd.isna(v) else str(v).strip()

def bangun_baris_spv(distributor: str = "") -> list:
    rows = ambil_raw_noo()
    if not rows:
        return []
    norm  = lambda s: re.sub(r"[^a-z0-9]","",str(s).lower())
    hasil, kemunculan = [], {}
    for i, row in enumerate(rows, 1):
        peta = {norm(k):v for k,v in row.items()}
        # id STABIL (bukan nomor urut): pilihan NOO/Existing & Store ID yang sudah diisi tetap menempel ke
        # baris yang sama walau data dimuat ulang (cache 15 dtk) dan ada baris baru yang masuk
        dasar_id = re.sub(r"[^A-Za-z0-9]", "", f"{peta.get('customerstorecode','')}_{peta.get('customerstorename','')}")[:60] or "baris"
        kemunculan[dasar_id] = kemunculan.get(dasar_id, 0) + 1
        id_stabil = dasar_id if kemunculan[dasar_id] == 1 else f"{dasar_id}_{kemunculan[dasar_id]}"
        hasil.append({
            "id":               id_stabil,
            "no":               i,
            "store_code":       peta.get("customerstorecode","") or "",
            # distributor = Group Name (Customer Branch Name); baris lama: Customer Store Name berisi distributor
            "distributor":      peta.get("groupname","") or peta.get("customerstorename","") or "",
            "csn":              peta.get("customerstorename","") or "",   # Customer Store Name asli (kunci update)
            "nama":             peta.get("storename","") or "",
            "alamat":           peta.get("storeaddress","") or "",
            "kota":             peta.get("city","") or "",
            "jenis_outlet":     None,
            "store_id_validasi":"",
            "keterangan":       "",
            "similarity_kode":  "",
            "similarity_nama":  "",
            "similarity_alamat":"",
            "similarity_region":"",
            "similarity_distri":"",
            "similarity_kota":"",
            "tagging":          peta.get("tagging","") or "",   # ← tambah ini
            # penanda "sudah dikonfirmasi SPV" (kolom opsional spv_confirmed di INPUT_NOO)
            "ada_kolom_spv":    "spvconfirmed" in peta,
            "spv_confirmed":    str(peta.get("spvconfirmed","")).strip().lower() in ("true","t","1","yes"),
            # Brand dari 2 digit awal Customer Code yang tercatat: 12 = G2G, 17 = NXP/BB
            "brand":            {"12": "G2G", "17": "NXP/BB"}.get(str(peta.get("customercode","") or "").strip()[:2], ""),
        })
    return hasil

# ═════════════════════════════════════════════════════════════════════════════
# MANUAL SKU MAPPING
# ═════════════════════════════════════════════════════════════════════════════

def _sku_peringatan(teks: str):
    ss = st.session_state
    ss.sku_msg        = ("warning", teks)
    ss.pesan_toast    = teks
    ss.pesan_toast_icon = ":material/warning:"

def _sku_tutup_hasil():
    st.session_state.sku_last_batch = None

def tampilkan_helper_apply_all(prefix: str, lebar: list, posisi: dict, peta_row: list):
    ss = st.session_state
    n  = len(peta_row)
    semua_spv   = sorted({s for p in peta_row for s in p})
    semua_sales = sorted({x for p in peta_row for lst in p.values() for x in lst})

    def _spv_baris(i):
        p = peta_row[i]
        return next(iter(p)) if len(p) == 1 else ss.get(f"{prefix}_{i}_spv", "")

    def _kunci_spv(i, v):
        p = peta_row[i]
        return f"{prefix}_{i}_spv" if (len(p) > 1 and v in p) else None

    def _kunci_sales(i, v):
        s   = _spv_baris(i)
        lst = peta_row[i].get(s, [])
        return f"{prefix}_{i}_sales_{s}" if (s and len(lst) > 1 and v in lst) else None

    def _terapkan(hk, fn):
        v = ss.get(hk)
        if v:
            for i in range(n):
                k = fn(i, v)
                if k:
                    ss[k] = v
        ss[hk] = None

    spesifikasi = {
        "prefix": (["NXP","G2G"],                lambda i, v: f"{prefix}_prefix_{i}"),
        "city":   (list(CITY),                   lambda i, v: f"{prefix}_city_{i}"),
        "spv":    (semua_spv,                    _kunci_spv),
        "sales":  (semua_sales,                  _kunci_sales),
        "tipe":   (list(JENIS_TOKO_DEFAULT),     lambda i, v: f"{prefix}_tipe_{i}"),
    }
    st.markdown('<div style="font-size:11px;font-weight:700;color:#ef4f58;margin-bottom:2px">*helper (Apply to all..)</div>',
                unsafe_allow_html=True)
    kolom = st.columns(lebar)
    for jenis, idx_kol in posisi.items():
        opsi, fn = spesifikasi[jenis]
        hk = f"{prefix}_all_{jenis}"
        kolom[idx_kol].selectbox("​", opsi, index=None, placeholder="Apply to all…",
                                 label_visibility="collapsed", key=hk,
                                 on_change=_terapkan, args=(hk, fn))

def _sku_tambah_baris(map_raw: dict, map_produk: dict):
    ss = st.session_state
    ss.sku_last_batch = None
    distri  = _sku_str(ss.get("sku_in_distri",""))
    produk  = _sku_str(ss.get("sku_in_produk",""))
    kode_sku = _sku_str(ss.get("sku_in_kode",""))
    if not kode_sku:
        ss.sku_msg = ("warning","Customer Product Code wajib diisi. Isi kodenya, atau centang 'Same as Product'.")
        return
    if not (distri and produk):
        ss.sku_msg = ("warning","Distributor dan Product wajib diisi.")
        return
    cc = bangun_customer_code(map_raw.get(distri,""), produk)
    if not cc:
        ss.sku_msg = ("error",f"Customer Code (kolom G) kosong untuk distributor: {distri}")
        return
    kunci_baru = _sku_kunci(cc, produk)
    if any(_sku_kunci(r["Customer Code"],r["Product"]) == kunci_baru for r in ss.sku_staged):
        _sku_peringatan(f"Duplikat: {cc} / {produk} sudah ada di baris yang disiapkan.")
        return
    dup_db, _ = sb_cari_duplikat_sku("sku_mapping", [(cc, produk)])
    if kunci_baru in dup_db:
        _sku_peringatan(f"Duplikat: {cc} / {produk} sudah ada di sku_mapping.")
        return
    # Customer Code + Customer Product Code juga tidak boleh kembar (di baris yang disiapkan maupun di sku_mapping)
    kk_baru = (cc.upper(), kode_sku.upper())
    if any((_sku_str(r["Customer Code"]).upper(), _sku_str(r["Customer Product Code"]).upper()) == kk_baru for r in ss.sku_staged):
        _sku_peringatan(f"Duplikat: Customer Code {cc} + Customer Product Code {kode_sku} sudah ada di baris yang disiapkan.")
        return
    dup_kode_db, gagal_kode = sb_cari_duplikat_kode_sku("sku_mapping", [(cc, kode_sku)])
    if gagal_kode:
        _sku_peringatan(f"Gagal memeriksa duplikat Customer Product Code untuk: {', '.join(sorted(gagal_kode))}")
        return
    if kk_baru in dup_kode_db:
        _sku_peringatan(f"Duplikat: Customer Code {cc} + Customer Product Code {kode_sku} sudah ada di sku_mapping.")
        return
    nama_cust = muat_distri_customer_name().get(distri,"")
    if not nama_cust:
        ss.sku_msg = ("error",f"Customer Name kosong untuk distributor: {distri}")
        return
    nama_produk = cari_nama_produk(produk, map_produk)
    if not nama_produk:
        contoh = ", ".join(list(map_produk)[:3])
        ss.sku_msg = ("error",f"Product '{produk}' tidak ditemukan di {SHEET_PRODUCT}. "
                              f"{len(map_produk)} product terbaca (mis. {contoh}).")
        return
    ss.sku_staged.append({
        "Pilih":False,"Distributor":distri,"Customer Code":cc,"Customer Name":nama_cust,
        "Product":produk,"Customer Product Code":kode_sku,"Customer Product Name":nama_produk,
        **{k:"" for k in KOLOM_SKU_OPSIONAL},
    })
    ss.sku_editor_key += 1
    ss.sku_in_kode = produk if ss.get("sku_same_kode") else ""
    ss.sku_msg     = None

@st.fragment   # interaksi di form ini hanya me-render ulang fragment ini, bukan seluruh halaman (halaman tidak memudar/lambat)
def render_manual_sku():
    ss = st.session_state
    if ss.get("pesan_toast"):      # toast dari callback (mis. duplikat) baru tampil lewat render penuh
        st.rerun()
    ss.setdefault("sku_staged",[])
    ss.setdefault("sku_editor_key",0)
    ss.setdefault("sku_last_batch",None)
    ss.setdefault("sku_last_n",0)
    try:
        map_raw = muat_distri_customer_code_raw()
    except Exception as e:
        st.error(f"Gagal membaca sheet Distributor Mapping: {e}"); return
    if not map_raw:
        st.warning("Sheet Distributor Mapping kosong atau kolom G tidak ada."); return
    map_nama = muat_distri_customer_name()
    try:
        map_produk = muat_produk_lookup(SHEET_PRODUCT)
    except Exception as e:
        st.error(f"Gagal membaca {SHEET_PRODUCT}: {e}"); return
    if not map_produk:
        st.warning(f"{SHEET_PRODUCT} kosong."); return

    with st.expander(":material/edit_note: Manual Input, 1 by 1 row",
                     expanded=bool(ss.sku_staged) or ss.sku_last_batch is not None):
        if ss.sku_last_batch is not None:
            st.success(f"{ss.sku_last_n} baris tersimpan ke sku_mapping")
            if ss.sku_last_batch:
                df_batch = pd.DataFrame(ss.sku_last_batch)
                if "created_at" in df_batch.columns:
                    df_batch["created_at"] = ke_wib_naive(df_batch["created_at"]).dt.strftime("%d %b %Y %H:%M:%S")
                kolom = [c for c in list(SKU_KOLOM_DB.values())+["created_at"] if c in df_batch.columns]
                st.dataframe(df_batch[kolom], hide_index=True, width="stretch")
            st.button("Dismiss", key="sku_tutup", on_click=_sku_tutup_hasil)
            st.markdown("---")

        produk_now = _sku_str(ss.get("sku_in_produk",""))
        c1,c2,c3  = st.columns([3,2.2,1.2])
        distri    = c1.selectbox("Distributor *",[""] + sorted(map_raw), key="sku_in_distri")
        c2.text_input("Customer Name", value=map_nama.get(distri,"") if distri else "", disabled=True)
        preview_cc = bangun_customer_code(map_raw.get(distri,""), produk_now) if distri else ""
        c3.text_input("Customer Code", value=preview_cc, disabled=True)

        c4,c5,c6,c7 = st.columns([2.0,1.4,2.2,0.9])
        def _sku_sinkron_kode():
            if st.session_state.get("sku_same_kode"):
                st.session_state["sku_in_kode"] = _sku_str(st.session_state.get("sku_in_produk",""))
        produk = c4.selectbox("Product *",[""] + sorted(map_produk), key="sku_in_produk", on_change=_sku_sinkron_kode)
        c5.text_input("Customer Product Code *", key="sku_in_kode", placeholder="Product code (required)...",
                      disabled=bool(ss.get("sku_same_kode")))
        c5.checkbox("Same as Product", key="sku_same_kode", on_change=_sku_sinkron_kode)
        c6.text_input("Customer Product Name", value=cari_nama_produk(produk,map_produk), disabled=True)
        with c7:
            st.markdown('<div style="height:1.7rem"></div>', unsafe_allow_html=True)
            st.button(":material/add: Add Row", key="sku_tambah", width="stretch",
                      on_click=_sku_tambah_baris, args=(map_raw,map_produk))

        pesan = ss.pop("sku_msg",None)
        if pesan:
            {"warning":st.warning,"error":st.error}.get(pesan[0],st.info)(pesan[1])

        if not ss.sku_staged:
            st.info("Belum ada baris yang disiapkan."); return

        st.caption(f"Step 2 — Review staged rows ({len(ss.sku_staged)}). Edit or tick to delete.")
        df_base = pd.DataFrame(ss.sku_staged, columns=KOLOM_SKU_STAGED)
        kolom_teks = [c for c in KOLOM_SKU_STAGED if c != "Pilih"]
        df_base[kolom_teks] = df_base[kolom_teks].fillna("").astype(str)
        df_base["Pilih"]    = df_base["Pilih"].fillna(False).astype(bool)
        hasil = st.data_editor(
            df_base, key=f"sku_editor_{ss.sku_editor_key}",
            column_order=KOLOM_SKU_TAMPIL,
            column_config={
                "Pilih":                      st.column_config.CheckboxColumn("Select",width=50,default=False),
                "Distributor":                st.column_config.SelectboxColumn("Distributor",options=sorted(map_raw),width=190),
                "Customer Code":              st.column_config.TextColumn("Customer Code",width=130,disabled=True),
                "Customer Name":              st.column_config.TextColumn("Customer Name",width=180,disabled=True),
                "Product":                    st.column_config.SelectboxColumn("Product",options=sorted(map_produk),width=200),
                "Customer Product Code":      st.column_config.TextColumn("Customer Product Code",width=200),
                "Customer Product Name":      st.column_config.TextColumn("Customer Product Name",width=240,disabled=True),
                "Product Chinese Short Name": st.column_config.TextColumn("Product Chinese Short Name",width=190),
                "Product English Name":       st.column_config.TextColumn("Product English Name",width=190),
                "Specification":              st.column_config.TextColumn("Specification",width=150),
                "Barcode":                    st.column_config.TextColumn("Barcode",width=150),
                "Description":                st.column_config.TextColumn("Description",width=200),
            },
            disabled=["Customer Code","Customer Name","Customer Product Name"],
            hide_index=True, num_rows="dynamic", width="stretch",
        )

        rows_now = []
        for _, r in hasil.iterrows():
            d = _sku_str(r["Distributor"])
            p = _sku_str(r["Product"])
            rows_now.append({
                "Pilih":                bool(r["Pilih"]) if pd.notna(r["Pilih"]) else False,
                "Distributor":          d,
                "Customer Code":        bangun_customer_code(map_raw.get(d,""),p),
                "Customer Name":        map_nama.get(d,""),
                "Product":              p,
                "Customer Product Code": _sku_str(r["Customer Product Code"]),
                "Customer Product Name": cari_nama_produk(p, map_produk),
                **{k: _sku_str(r[k]) for k in KOLOM_SKU_OPSIONAL},
            })
        if rows_now != ss.sku_staged:
            ss.sku_staged     = rows_now
            ss.sku_editor_key += 1
            st.rerun()

        c_hapus, c_kosongkan, _ = st.columns([1.6,1.6,5])
        if c_hapus.button(":material/delete: Delete Selected", key="sku_hapus", width="stretch"):
            if any(r["Pilih"] for r in rows_now):
                ss.sku_staged = [r for r in rows_now if not r["Pilih"]]
                ss.sku_editor_key += 1
                st.rerun()
            else:
                st.warning("Belum ada baris yang dipilih.")
        if c_kosongkan.button("Clear All", key="sku_kosongkan", width="stretch"):
            ss.sku_staged = []
            ss.sku_editor_key += 1
            st.rerun()

        masalah = []
        for n, r in enumerate(rows_now,1):
            kurang = [k for k in ("Distributor","Customer Code","Customer Name","Product",
                                  "Customer Product Code","Customer Product Name") if not r[k]]
            if kurang:
                masalah.append(f"Baris {n}: {', '.join(kurang)} belum diisi")
        posisi = {}
        for n, r in enumerate(rows_now,1):
            if r["Customer Code"] and r["Product"]:
                posisi.setdefault(_sku_kunci(r["Customer Code"],r["Product"]),[]).append(n)
        for (cc_k,pr_k), nomor in posisi.items():
            if len(nomor) > 1:
                masalah.append(f"Duplikat {cc_k}/{pr_k} di baris {', '.join(map(str,nomor))}")
        posisi_kode = {}
        for n, r in enumerate(rows_now,1):
            if r["Customer Code"] and r["Customer Product Code"]:
                posisi_kode.setdefault((_sku_str(r["Customer Code"]).upper(), _sku_str(r["Customer Product Code"]).upper()),[]).append(n)
        for (cc_k,kd_k), nomor in posisi_kode.items():
            if len(nomor) > 1:
                masalah.append(f"Duplikat Customer Code {cc_k} + Customer Product Code {kd_k} di baris {', '.join(map(str,nomor))}")
        if masalah:
            st.warning("Perbaiki dulu sebelum menyimpan: " + " | ".join(masalah))

        if st.button(":material/send: Save All to Supabase", type="primary", width="stretch",
                     key="sku_submit", disabled=bool(masalah)):
            with st.spinner("Memeriksa duplikat..."):
                dup_db, gagal_cek = sb_cari_duplikat_sku(
                    "sku_mapping", [(r["Customer Code"],r["Product"]) for r in rows_now])
                dup_kode_db, gagal_kode = sb_cari_duplikat_kode_sku(
                    "sku_mapping", [(r["Customer Code"],r["Customer Product Code"]) for r in rows_now])
            gagal_cek = set(gagal_cek) | set(gagal_kode)
            if gagal_cek:
                ss.sku_msg = ("error","Simpan dibatalkan — gagal memeriksa duplikat untuk: "
                                      + ", ".join(sorted(gagal_cek)))
                st.rerun()
            baris_dup = [r for r in rows_now
                         if _sku_kunci(r["Customer Code"],r["Product"]) in dup_db
                         or (_sku_str(r["Customer Code"]).upper(), _sku_str(r["Customer Product Code"]).upper()) in dup_kode_db]
            if baris_dup:
                daftar_dup = ", ".join(f"{r['Customer Code']}/{r['Product']} (kode {r['Customer Product Code']})" for r in baris_dup)
                ss.sku_msg = ("error",f"Simpan dibatalkan — sudah ada di sku_mapping: {daftar_dup}")
                ss.pesan_toast = "Ditemukan duplikat. Tidak ada yang tersimpan."; ss.pesan_toast_icon = ":material/warning:"
                st.rerun()
            ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
            payload = [{**{SKU_KOLOM_DB[k]:(r[k] or None) for k in SKU_KOLOM_DB},"created_at":ts}
                       for r in rows_now]
            with st.spinner("Menyimpan ke Supabase..."):
                result = sb_insert("sku_mapping", payload)
            if isinstance(result,dict) and "_error" in result:
                st.error(f"Gagal menyimpan: {result['_error']}")
            else:
                batch = sb_select_batch("sku_mapping", ts)
                if not batch and isinstance(result,list):
                    batch = result
                ss.sku_last_batch = batch
                ss.sku_last_n     = len(payload)
                ss.sku_staged     = []
                ss.sku_editor_key += 1
                catat_riwayat("Submit Manual SKU Mapping", f"{len(payload)} rows",
                              distributor=next((r["Distributor"] for r in rows_now if r["Distributor"]), None))
                ss.pesan_toast = f"Manual SKU Mapping tersimpan — {len(payload)} baris"
                minta_feedback()
                st.rerun()
def _distri_dari_noo(df) -> str:
    if df is None or "Group Name" not in df.columns:
        return ""
    for v in df["Group Name"]:
        if pd.notna(v) and str(v).strip():
            return str(v).strip()
    return ""

# Submit NOO TIDAK lagi menulis ke Google Sheet. Sheet hanya diisi lewat "Save changes" di Store Validation
# (app_main.simpan_perubahan), supaya yang masuk sheet hanya data yang sudah tersimpan di Supabase.
def _tampilkan_err_sheet():
    if st.session_state.get("noo_sheet_err"):
        st.error(st.session_state.noo_sheet_err)

def _set_produk_dari_deskripsi(produk_key: str, desc_key: str, desc_map: dict):
    deskripsi = st.session_state.get(desc_key, "")
    if deskripsi and deskripsi in desc_map:
        st.session_state[produk_key] = desc_map[deskripsi]
    elif not deskripsi:
        # deskripsi dikosongkan -> buang pilihan Product manual; dropdown Product kembali ke kode semula
        # (hasil auto-match dari file) saat dirender ulang
        st.session_state.pop(produk_key, None)

def _norm_deskripsi(t) -> str:
    # samakan format: huruf besar, G2G -> GLAD2GLOW, koma desimal -> titik, buang tanda baca, rapikan spasi
    import re
    s = _sku_str(t).upper()
    s = re.sub(r"\bG2G\b", "GLAD2GLOW", s)
    s = re.sub(r"(\d),(\d)", r"\1.\2", s)
    s = re.sub(r"[^A-Z0-9. ]+", " ", s)
    s = re.sub(r"(\d)([A-Z])", r"\1 \2", s)          # 01BUTTER -> 01 BUTTER, 30ML -> 30 ML
    s = re.sub(r"([A-Z])(\d)", r"\1 \2", s)
    s = s.replace("GLAD 2 GLOW", "GLAD2GLOW")         # jangan ikut terpecah
    return " ".join(s.split())

def _saran_deskripsi(nama_sku: str, daftar_desk: list) -> str:
    """Saran Product Description untuk Customer SKU Name: 1) contains (dua arah), 2) fuzzy dengan penjaga angka. '' = tidak ada."""
    import re
    q = _norm_deskripsi(nama_sku)
    if not q:
        return ""
    # abaikan entri sampah di master (angka saja / terlalu pendek, mis. "2") supaya tidak cocok ke mana-mana
    norm = [(d, n) for d, n in ((d, _norm_deskripsi(d)) for d in daftar_desk)
            if len(n) >= 8 and any(c.isalpha() for c in n)]
    contains = [d for d, n in norm if q in n or n in q]
    if contains:
        return max(contains, key=len)       # paling spesifik (terpanjang)
    # tahap 2: token demi token. Setiap kata di nama SKU harus ada di deskripsi, sama persis atau sebagai awalan
    # (POWD -> POWDER, FOUND -> FOUNDATION). Angka/shade (01, 4.5, 30) harus sama persis. Pilih deskripsi dengan kata sisa paling sedikit.
    tq = q.split()
    def _token_cocok(t, tokens_d):
        return any(d == t or (len(t) >= 3 and not t.replace(".", "").isdigit() and d.startswith(t)) for d in tokens_d)
    cocok_token = [(d, n) for d, n in norm if all(_token_cocok(t, n.split()) for t in tq)]
    if cocok_token:
        return min(cocok_token, key=lambda x: len(x[1].split()))[0]
    angka = lambda s: set(re.findall(r"\d+", s))
    # singkatan umum di nama SKU distributor diperluas supaya lebih mirip deskripsi master
    kamus = {"SRM": "SERUM", "MOIST": "MOISTURIZER"}
    q2 = " ".join(kamus.get(t, t) for t in tq)

    def _skor(pilihan):
        h = process.extractOne(q2, [n for _, n in pilihan], scorer=fuzz.WRatio, score_cutoff=68)
        return (pilihan[h[2]][0], h[1]) if h else None
    # 1) utamakan kandidat yang angka (shade/ukuran) nya ada semua di deskripsi, supaya 01 tidak ketukar dengan 02
    kandidat = [(d, n) for d, n in norm if angka(q2) <= angka(n)]
    if kandidat and (h := _skor(kandidat)):
        return h[0]
    # 2) kalau tidak ada, longgarkan angka tapi minta kemiripan lebih tinggi (>= 80); user tetap bisa ganti lewat dropdown
    h = _skor(norm) if norm else None
    return h[0] if h and h[1] >= 80 else ""

def _ambil_kode_depan(teks: str) -> str:
    t = _sku_str(teks)
    return t.split()[0] if t else ""

def _bulk_sku_cocokkan(teks: str, map_produk: dict) -> tuple:
    k = _kunci_produk(teks)
    if k in map_produk:
        return k, "Exact"
    hit = process.extractOne(k, list(map_produk), scorer=fuzz.WRatio, score_cutoff=60)
    if hit:
        return hit[0], "Suggested"
    return None, "Not found"

def render_bulk_sku():
    ss = st.session_state
    ss.setdefault("sku_bulk_rows", [])
    ss.setdefault("sku_bulk_ver", 0)
    ss.setdefault("sku_staged", [])
    ss.setdefault("sku_editor_key", 0)
    try:
        map_raw    = muat_distri_customer_code_raw()
        map_nama   = muat_distri_customer_name()
        map_produk = muat_produk_lookup(SHEET_PRODUCT)
    except Exception as e:
        st.error(f"Gagal memuat mapping untuk Bulk SKU Paste: {e}"); return
    if not map_raw or not map_produk:
        return
    opsi_produk = sorted(map_produk)

    # expander dibuka sejak user mulai mengisi (bukan hanya setelah Apply Paste) dan tetap terbuka:
    # nilai `expanded` yang berubah antar-rerun membuat Streamlit mereset (menutup) expander.
    if ss.sku_bulk_rows or ss.get("sku_bulk_produk") or ss.get("sku_bulk_kode") or ss.get("sku_bulk_distri"):
        ss["sku_bulk_buka"] = True
    with st.expander(":material/content_paste: Paste All SKU", expanded=bool(ss.get("sku_bulk_buka"))):
        st.caption("Step 1 — Select distributor, paste Product and Customer Product Code (one per line)")
        distri = st.selectbox("Distributor", [""] + sorted(map_raw), key="sku_bulk_distri")
        c_p, c_k = st.columns(2)
        t_produk = c_p.text_area("Product", height=120, key="sku_bulk_produk",
                                 placeholder="G2G-XXX\nNXP-YYY\n...")
        t_kode   = c_k.text_area("Customer Product Code", height=120, key="sku_bulk_kode",
                                 placeholder="SKU001\nSKU002\n...", disabled=bool(ss.get("sku_bulk_same")))
        sama_bulk = c_k.checkbox("Same as Product", key="sku_bulk_same")

        if st.button("Apply Paste", key="sku_bulk_apply"):
            l_produk = [x.strip() for x in t_produk.splitlines() if x.strip()]
            l_kode   = list(l_produk) if sama_bulk else [x.strip() for x in t_kode.splitlines() if x.strip()]
            if not l_produk:
                st.warning("Product wajib diisi.")
            elif len(l_produk) != len(l_kode):
                st.error(f"Jumlah tidak sama: {len(l_produk)} product dan {len(l_kode)} kode.")
            else:
                rows = []
                for p, kd in zip(l_produk, l_kode):
                    hasil_p, status = _bulk_sku_cocokkan(p, map_produk)
                    rows.append({"Pasted": p, "Match": status, "Product": hasil_p,
                                 "Customer Product Code": (_sku_str(hasil_p) or kd) if sama_bulk else kd})
                ss.sku_bulk_rows = rows
                ss.sku_bulk_ver += 1
                st.rerun()

        if not ss.sku_bulk_rows:
            return

        st.caption("Step 2 — Fix any wrong Product using the dropdown, then add to staged rows")
        hasil = st.data_editor(
            pd.DataFrame(ss.sku_bulk_rows), key=f"sku_bulk_editor_{ss.sku_bulk_ver}",
            column_order=["Pasted", "Match", "Product", "Customer Product Code"],
            column_config={
                "Pasted":  st.column_config.TextColumn("Pasted Product", width=200),
                "Match":   st.column_config.TextColumn("Match", width=100),
                "Product": st.column_config.SelectboxColumn("Product (fix here)", options=opsi_produk, width=240),
                "Customer Product Code": st.column_config.TextColumn("Customer Product Code", width=200),
            },
            disabled=["Pasted", "Match"], hide_index=True, num_rows="fixed", width="stretch",
        )

        belum = [n for n, (p, kd) in enumerate(zip(hasil["Product"], hasil["Customer Product Code"]), 1)
                 if _sku_str(p) not in map_produk or not _sku_str(kd)]
        if belum:
            st.warning("Perbaiki Product / Customer Product Code di baris: " + ", ".join(map(str, belum)))
        elif (hasil["Match"] == "Suggested").any():
            st.info("Baris bertanda Suggested dicocokkan otomatis. Mohon periksa kembali.")

        c_add, c_clear, _ = st.columns([1.8, 1.2, 5])
        tambah = c_add.button(":material/add: Add to Staged", type="primary", key="sku_bulk_add",
                              width="stretch", disabled=bool(belum) or not distri)
        if c_clear.button("Clear", key="sku_bulk_clear", width="stretch"):
            ss.sku_bulk_rows = []
            ss.sku_bulk_ver += 1
            st.rerun()
        if not distri:
            st.caption("Select a distributor first.")

        if tambah:
            nama_cust = map_nama.get(distri, "")
            if not nama_cust:
                st.error(f"Customer Name kosong untuk distributor: {distri}"); return
            baru, lewat = [], []
            ada = {_sku_kunci(r["Customer Code"], r["Product"]) for r in ss.sku_staged}
            kandidat = []
            for _, r in hasil.iterrows():
                p  = _sku_str(r["Product"])
                cc = bangun_customer_code(map_raw.get(distri, ""), p)
                if not cc:
                    st.error(f"Customer Code (kolom G) kosong untuk distributor: {distri}"); return
                kandidat.append((cc, p, _sku_str(r["Customer Product Code"])))
            dup_db, gagal_cek = sb_cari_duplikat_sku("sku_mapping", [(cc, p) for cc, p, _ in kandidat])
            dup_kode_db, gagal_kode = sb_cari_duplikat_kode_sku("sku_mapping", [(cc, kd) for cc, _, kd in kandidat])
            gagal_cek = set(gagal_cek) | set(gagal_kode)
            if gagal_cek:
                st.error("Gagal memeriksa duplikat untuk: " + ", ".join(sorted(gagal_cek))); return
            ada_kode = {(_sku_str(r["Customer Code"]).upper(), _sku_str(r["Customer Product Code"]).upper()) for r in ss.sku_staged}
            for cc, p, kd in kandidat:
                k = _sku_kunci(cc, p)
                kk = (cc.upper(), kd.upper())
                # duplikat = Customer Code+Product ATAU Customer Code+Customer Product Code (di daftar siap simpan / sku_mapping / baris lain di batch ini)
                if k in ada or k in dup_db or (kk[1] and (kk in ada_kode or kk in dup_kode_db)):
                    lewat.append(f"{cc}/{p}"); continue
                ada.add(k)
                if kk[1]:
                    ada_kode.add(kk)
                baru.append({
                    "Pilih": False, "Distributor": distri, "Customer Code": cc,
                    "Customer Name": nama_cust, "Product": p,
                    "Customer Product Code": kd,
                    "Customer Product Name": cari_nama_produk(p, map_produk),
                    **{k2: "" for k2 in KOLOM_SKU_OPSIONAL},
                })
            ss.sku_staged.extend(baru)
            ss.sku_editor_key += 1
            ss.sku_bulk_rows = []
            ss.sku_bulk_ver += 1
            ss.pesan_toast = (f"{len(baru)} baris ditambahkan ke daftar siap simpan"
                              + (f", {len(lewat)} duplikat dilewati: {', '.join(lewat[:5])}" if lewat else ""))
            ss.pesan_toast_icon = ":material/warning:" if lewat else ":material/check_circle:"
            st.rerun()
# HALAMAN: NOO SUBMISSION
# ═════════════════════════════════════════════════════════════════════════════
def cc_salah(df: pd.DataFrame) -> list:
    hasil = []
    if df.empty or not {"Product", "Customer Code"} <= set(df.columns):
        return hasil
    for i, r in df.iterrows():
        p  = _sku_str(r["Product"]).upper()
        cc = _sku_str(r["Customer Code"])
        if not p or not cc:
            continue
        benar = "12" if p.startswith("G2G-") else "17"
        if cc[:2] != benar:
            hasil.append((i, p, cc, benar))
    return hasil

def perbaiki_cc(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for i, p, cc, benar in cc_salah(df):
        df.at[i, "Customer Code"] = benar + cc[2:]
    return df

def _aktifkan_fix_cc():
    st.session_state.sku_fix_on = True

def halaman_pengajuan_noo():
    ss = st.session_state
    st.markdown(komponen.html_breadcrumb("NOO & SKU Submission"), unsafe_allow_html=True)
    _hl = "background:#fff3b0;padding:1px 6px;border-radius:4px;font-weight:700"
    st.markdown('<div style="font-size:16px;line-height:1.7;color:#33435c;margin:2px 0 6px;font-style:italic">'
                'Catatan: file yang diunggah adalah '
                f'<span style="{_hl}">ST Export</span> atau <span style="{_hl}">Data Penjualan - Export</span>, '
                'yang diunduh setelah data penjualan di-upload di DMS.</div>', unsafe_allow_html=True)
    st.markdown(komponen.html_header("NOO & SKU Submission","Upload Failure List file to process data.",":material/description:"),
                unsafe_allow_html=True)

    with st.container(key="kotak_unggah"):
        daftar_berkas = st.file_uploader(
            "Upload Failure List (.xlsx / .xls, max 10 MB per file)",
            type=["xlsx","xls"], key="unggah_pengajuan", accept_multiple_files=True)

    tanda_file = tuple((b.name, b.size) for b in (daftar_berkas or []))
    if ss.get("tanda_file_upload") != tanda_file:
        for k in ["sku_staged", "sku_last_batch", "sku_last_n", "sku_msg",
                  "sku_fix_on", "noo_batch_terkirim",
                  "_sku_upload_tanda", "_sku_upload_baris"]:
            ss.pop(k, None)
        ss.sku_editor_key        = ss.get("sku_editor_key", 0) + 1
        ss.sku_upload_editor_key = ss.get("sku_upload_editor_key", 0) + 1
        ss.tanda_file_upload = tanda_file

    file_siap  = False
    data_sku   = pd.DataFrame(columns=KOLOM_SKU_OUTPUT)
    data_noo   = pd.DataFrame(columns=KOLOM_NOO_OUTPUT)
    info_alamat = []             # ringkasan per file (untuk caption diagnosa)
    alamat_valid_kode = set()    # Customer Store Code dari file yang kolom alamatnya bervariasi (> 2 nilai unik)

    if daftar_berkas:
        kebesaran = [b for b in daftar_berkas if b.size > 10*1024*1024]
        if kebesaran:
            nama_k = ", ".join(b.name for b in kebesaran)
        
            st.markdown(komponen.html_error_unggah(f"Exceeds 10 MB: {nama_k}"), unsafe_allow_html=True)
        else:
            try:
                semua = []
                for berkas in daftar_berkas:
                    # dtype=str: pertahankan leading zero (mis. "01490" tidak boleh jadi 1490)
                    semua.append(pd.read_excel(berkas, dtype=str))
                    uk = (f"{berkas.size/1024/1024:.1f} MB" if berkas.size > 1024*1024
                          else f"{max(1,round(berkas.size/1024))} KB")
                    st.markdown(komponen.html_info_file(berkas.name, uk), unsafe_allow_html=True)
                df_gabungan = pd.concat(semua, ignore_index=True)
                data_sku  = pivot_sku_mapping(df_gabungan)
                if ss.get("sku_fix_on"):
                    data_sku = perbaiki_cc(data_sku)
                data_noo  = pivot_noo(df_gabungan)
                # aturan alamat dinilai PER FILE upload: file dengan > 2 alamat unik (baris NOO, tidak kosong)
                # boleh mengisi Store Address otomatis; file lain dikosongkan
                for berkas_f, df_f in zip(daftar_berkas, semua):
                    try:
                        noo_f = pivot_noo(df_f)
                        # hitung alamat unik dari SELURUH kolom alamat di file (bukan hanya baris NOO),
                        # lalu terapkan ke baris NOO dari file itu
                        _norm = lambda x: re.sub(r"[^a-z0-9]", "", str(x).lower())
                        kol_alamat = next((c for c in df_f.columns if _norm(c) in (
                            "customeraddress", "storeaddress", "customerstoreaddress", "address", "alamat", "alamattoko")), None)
                        if kol_alamat is None:
                            info_alamat.append(f"{berkas_f.name}: kolom alamat tidak ditemukan di file -> alamat dikosongkan")
                            continue
                        al = df_f[kol_alamat].map(
                            lambda v: "" if str(v).strip() in ("nan", "None", "NaN") else str(v).strip())
                        n_unik = int(al[al != ""].nunique())
                        if n_unik > 2:
                            alamat_valid_kode |= set(noo_f["Customer Store Code"].astype(str).str.strip())
                        # info_alamat.append(f"{berkas_f.name}: kolom '{kol_alamat}' punya {n_unik} alamat unik, "
                        #                    f"{len(noo_f)} baris NOO -> "
                        #                    + ("alamat diisi otomatis" if n_unik > 2 else "alamat dikosongkan"))
                    except Exception as e_f:
                        info_alamat.append(f"{berkas_f.name}: gagal membaca alamat ({type(e_f).__name__}: {e_f})")
                file_siap = True
            except Exception as e:
                st.markdown(komponen.html_error_unggah(f"Failed to read file: {e}"), unsafe_allow_html=True)
    if not daftar_berkas:
        ss.sku_fix_on = False
    salah_cc = cc_salah(data_sku)
    st.markdown('<hr class="pemisah-tipis">', unsafe_allow_html=True)

    # ── SKU MAPPING ──────────────────────────────────────────────────────────
    with st.container(key="kartu_sku"):
        st.markdown(komponen.html_header_pengajuan(":material/inventory_2:","SKU Mapping","Pivot based on Customer SKU data."),
                    unsafe_allow_html=True)
        st.markdown(komponen.html_judul_preview(len(data_sku) if file_siap else None), unsafe_allow_html=True)
        st.markdown(judul_opsi(1,"Manual","select Distributor & fill Product, Customer Product Code"),
                    unsafe_allow_html=True)
        render_manual_sku()
        render_bulk_sku()
        st.markdown('<hr class="pemisah-opsi">', unsafe_allow_html=True)

        st.markdown(judul_opsi(2,"Upload Option","extracted from Failure List file"),
                    unsafe_allow_html=True)
        produk_kosong = False
        ada_pilihan = True
        if file_siap and len(data_sku):
            try:
                map_produk_upload = muat_produk_lookup(SHEET_PRODUCT)
            except Exception:
                map_produk_upload = {}
            try:
                map_deskripsi_upload = muat_deskripsi_produk()
            except Exception as e:
                st.warning(f"Gagal memuat daftar Product Description: {e}")
                map_deskripsi_upload = {}
            ss.setdefault("sku_upload_editor_key", 0)
            tanda_upload = tuple(zip(
                data_sku["Product"].tolist(), data_sku["Customer Product Name"].tolist()
            ))
            if ss.get("_sku_upload_tanda") != tanda_upload:
                baris_cocok = []
                for _, r in data_sku.iterrows():
                    produk_raw = _sku_str(r["Product"])
                    kunci_raw  = _kunci_produk(produk_raw)
                    if kunci_raw in map_produk_upload:
                        hasil_p, status = kunci_raw, "Exact"
                    else:
                        # ambil kata pertama (sebelum spasi) dari Customer SKU Name,
                        # cek exact match saja — tidak ada fuzzy sama sekali
                        kode_depan  = _ambil_kode_depan(r["Customer Product Name"])
                        kunci_depan = _kunci_produk(kode_depan) if kode_depan else ""
                        if kunci_depan in map_produk_upload:
                            hasil_p, status = kunci_depan, "Exact"
                        else:
                            hasil_p, status = None, "Not found"
                    baris_cocok.append({"_match": status, "product_fix": hasil_p or produk_raw})
                ss._sku_upload_baris = baris_cocok
                ss._sku_upload_tanda = tanda_upload
                ss.sku_upload_editor_key += 1
            df_edit = data_sku.copy()
            df_edit["Customer SKU Name"] = data_sku["Customer Product Name"]  # ← teks asli dari file, hanya referensi tampilan
            df_edit["Product"] = df_edit["Product"].astype(object)   # kolom bisa terbaca numerik; pandas baru menolak isi teks
            for i, b in enumerate(ss.get("_sku_upload_baris", [])):
                if i < len(df_edit):
                    df_edit.loc[df_edit.index[i], "Product"] = b["product_fix"]

            if ss.get("sku_fix_on"):
                df_edit = perbaiki_cc(df_edit)     # tampilan Customer Code ikut terkoreksi
            LEBAR_SKU_UPLOAD = [0.6, 1.0, 1.2, 1.8, 2.0, 1.2, 1.3, 3.0]
            _ek, _n_baris = ss.sku_upload_editor_key, len(df_edit)
            _sel_keys = [f"sku_upload_sel_{_ek}_{i}" for i in range(_n_baris)]
            _sel_all_key = f"sku_upload_sel_all_{_ek}"
            for _k in _sel_keys:
                ss.setdefault(_k, True)            # default: semua baris tercentang
            ss.setdefault(_sel_all_key, True)

            def _pilih_semua_upload(keys=tuple(_sel_keys), all_key=_sel_all_key):
                for _k in keys:
                    st.session_state[_k] = st.session_state[all_key]

            def _sinkron_pilih_semua(keys=tuple(_sel_keys), all_key=_sel_all_key):
                st.session_state[all_key] = all(st.session_state[_k] for _k in keys)

            kolom_tampil = ["Select", "Customer Code", "Customer Name", "Customer SKU Name",
                            "Product Description (Reference)", "Product", "Customer Product Code",
                            "Customer Product Name"]

            # checkbox Select dikecilkan & label tidak boleh turun baris (kolom sempit)
            st.markdown(
                '<style>.st-key-tabel_sku_upload_scroll [data-testid="stCheckbox"]'
                '{transform:scale(.75);transform-origin:left center;white-space:nowrap;min-height:0}'
                '.st-key-tabel_sku_upload_scroll [data-testid="stCheckbox"] p{font-size:.78rem;white-space:nowrap}'
                '</style>', unsafe_allow_html=True)
            tabel_sku_upload = st.container(key="tabel_sku_upload_scroll")
            tabel_sku_upload.__enter__()
            kepala = st.columns(LEBAR_SKU_UPLOAD)
            for kolom, teks in zip(kepala, kolom_tampil):
                if teks == "Select":
                    kolom.checkbox("All", key=_sel_all_key, on_change=_pilih_semua_upload,
                                   help="Select / unselect all rows")
                    continue
                kolom.markdown(
                    f'<b style="font-size:0.78rem; white-space:nowrap">{teks}</b>',
                    unsafe_allow_html=True)

            CELL_STYLE = ("font-size:0.78rem; white-space:nowrap; overflow:hidden; "
                          "text-overflow:ellipsis; display:block;")
            CELL_STYLE_WRAP = ("font-size:0.78rem; white-space:normal; word-break:break-word; "
                               "line-height:1.3; display:block;")
            opsi_deskripsi = [""] + sorted(map_deskripsi_upload.keys())

            # auto-saran Product Description (contains / fuzzy) sekali per upload baru, hanya untuk baris yang Product-nya belum ketemu
            _kunci_saran = f"_saran_desk_{ss.sku_upload_editor_key}"
            if not ss.get(_kunci_saran):
                ss[_kunci_saran] = True
                for _i, (_, _r) in enumerate(df_edit.reset_index(drop=True).iterrows()):
                    if _kunci_produk(_r["Product"]) in map_produk_upload:
                        continue            # Product sudah cocok (Exact), tidak perlu saran
                    _d = _saran_deskripsi(_r["Customer SKU Name"], opsi_deskripsi[1:])
                    if _d:
                        ss[f"sku_upload_desc_{ss.sku_upload_editor_key}_{_i}"] = _d
                        ss[f"sku_upload_produk_{ss.sku_upload_editor_key}_{_i}"] = map_deskripsi_upload[_d]

            produk_terupdate = []
            for i, r in df_edit.reset_index(drop=True).iterrows():
                c_sel, c_cc, c_cn, c_skuname, c_desk, c_produk, c_kode, c_namaprod = st.columns(LEBAR_SKU_UPLOAD)
                c_sel.checkbox("", key=_sel_keys[i], label_visibility="collapsed",
                               on_change=_sinkron_pilih_semua)
                c_cc.markdown(
                    f'<span style="{CELL_STYLE}">{r["Customer Code"]}</span>',
                    unsafe_allow_html=True)
                c_cn.markdown(
                    f'<span style="{CELL_STYLE_WRAP}">{r["Customer Name"]}</span>',
                    unsafe_allow_html=True)
                c_skuname.markdown(
                    f'<span style="font-size:0.68rem; white-space:normal; '
                    f'word-break:break-word; line-height:1.25; color:#64748b">'
                    f'{r["Customer SKU Name"]}</span>',
                    unsafe_allow_html=True)

                desc_key   = f"sku_upload_desc_{ss.sku_upload_editor_key}_{i}"
                produk_key = f"sku_upload_produk_{ss.sku_upload_editor_key}_{i}"
                c_desk.selectbox(
                    "", opsi_deskripsi, label_visibility="collapsed",
                    key=desc_key,
                    on_change=_set_produk_dari_deskripsi,
                    args=(produk_key, desc_key, map_deskripsi_upload),
                )

                opsi = [""] + sorted(map_produk_upload)          # "" = belum ada produk yang cocok (kode semula tidak ketemu)
                idx  = opsi.index(r["Product"]) if r["Product"] in opsi else 0
                produk_pilih = c_produk.selectbox(
                    "", opsi, index=idx, label_visibility="collapsed",
                    key=produk_key,
                )
                c_kode.markdown(
                    f'<span style="{CELL_STYLE}">{r["Customer Product Code"]}</span>',
                    unsafe_allow_html=True)
                nama_produk = cari_nama_produk(produk_pilih, map_produk_upload)
                c_namaprod.markdown(
                    f'<span style="font-size:0.78rem; white-space:nowrap;">{nama_produk}</span>',
                    unsafe_allow_html=True)
                produk_terupdate.append(produk_pilih)
            tabel_sku_upload.__exit__(None, None, None)

            data_sku = df_edit.drop(columns=["Customer SKU Name"]).reset_index(drop=True)
            data_sku["Product"] = produk_terupdate
            data_sku["Customer Product Name"] = [
                cari_nama_produk(p, map_produk_upload) for p in produk_terupdate
            ]
            if ss.get("sku_fix_on"):
                # Product bisa berubah setelah auto-match / dropdown, jadi prefix harus dihitung ulang
                # terhadap Product FINAL (sebelumnya hanya terhadap Product mentah dari file)
                data_sku = perbaiki_cc(data_sku)
            # Hanya baris yang dicentang yang divalidasi & di-submit
            _mask_pilih = [bool(ss.get(_k, True)) for _k in _sel_keys]
            n_dipilih = sum(_mask_pilih)
            ada_pilihan = n_dipilih > 0
            st.caption(f"{n_dipilih} of {_n_baris} rows selected for submission")
            data_sku = data_sku[_mask_pilih].reset_index(drop=True)
            produk_terupdate = [p for p, s in zip(produk_terupdate, _mask_pilih) if s]
            if not ada_pilihan:
                st.warning("Belum ada baris yang dipilih. Centang minimal satu baris untuk di-submit.")
            produk_kosong = any(not _sku_str(p) for p in produk_terupdate)
            if produk_kosong:
                n_kosong = sum(not _sku_str(p) for p in produk_terupdate)
                st.warning(f"{n_kosong} baris terpilih belum punya Product. Pilih Product Description atau Product, "
                           f"Submit terkunci sampai semua baris terpilih punya Product.")
            salah_cc = cc_salah(data_sku)
            if salah_cc:
                contoh = ", ".join(f"{p}: {cc}→{b}…" for _, p, cc, b in salah_cc[:5])
                st.error(f"{len(salah_cc)} baris punya awalan Customer Code yang salah "
                         f"(product G2G- harus 12, selain itu harus 17). Contoh: {contoh}. "
                         f"Submit terkunci sampai diperbaiki.")
                st.button(":material/build: Fix Customer Code", key="sku_fix", on_click=_aktifkan_fix_cc)
            elif ss.get("sku_fix_on"):
                st.success("Customer Code sudah dikoreksi sesuai brand product.")
        else:
            st.markdown('<div class="preview-kosong">No data yet, please upload a file first</div>',
                        unsafe_allow_html=True)

    if st.button(":material/send: Submit SKU Mapping", disabled=not file_siap or bool(salah_cc) or produk_kosong or not ada_pilihan,
                 type="primary", width="stretch", key="submit_sku"):
        if cc_salah(data_sku):          
            st.error("Submit dibatalkan: masih ada Customer Code dengan awalan yang salah.")
            st.stop()
        rows = data_sku.fillna("").to_dict("records")
        with st.spinner("Memeriksa duplikat..."):
            dup_db, gagal_cek = sb_cari_duplikat_sku(
                "sku_mapping", [(_sku_str(r["Customer Code"]), _sku_str(r["Product"])) for r in rows])
            dup_kode, gagal_kode = sb_cari_duplikat_kode_sku(
                "sku_mapping", [(_sku_str(r["Customer Code"]), _sku_str(r["Customer Product Code"])) for r in rows])
        gagal_cek = set(gagal_cek) | set(gagal_kode)
        if gagal_cek:
            ss.pesan_toast = "Dibatalkan — gagal memeriksa duplikat: " + ", ".join(sorted(gagal_cek))
            ss.pesan_toast_icon = ":material/warning:"
            st.rerun()
        seen, seen_kode, baru = set(), set(), []
        for r in rows:
            k  = _sku_kunci(r["Customer Code"], r["Product"])
            kk = (_sku_str(r["Customer Code"]).upper(), _sku_str(r["Customer Product Code"]).upper())
            # duplikat = pasangan Customer Code+Product ATAU Customer Code+Customer Product Code sudah ada (DB / baris lain di batch ini)
            if k in dup_db or k in seen or (kk[1] and (kk in dup_kode or kk in seen_kode)):
                continue
            seen.add(k)
            if kk[1]:
                seen_kode.add(kk)
            baru.append(r)
        if not baru:
            ss.pesan_toast = "Semua baris sudah ada di sku_mapping. Tidak ada yang tersimpan."
            ss.pesan_toast_icon = ":material/warning:"
            st.rerun()
        ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
        kolom_ada = [k for k in SKU_KOLOM_DB if k in data_sku.columns]
        payload = [{**{SKU_KOLOM_DB[k]: (_sku_str(r[k]) or None) for k in kolom_ada},
                    "created_at": ts} for r in baru]
        with st.spinner("Menyimpan ke Supabase..."):
            result = sb_insert("sku_mapping", payload)
        if isinstance(result, dict) and "_error" in result:
            st.error(f"Gagal menyimpan: {result['_error']}")
        else:
            catat_riwayat("Submit SKU Mapping", f"{len(payload)} rows (skipped: {len(rows)-len(baru)})",
                          distributor=next((_sku_str(r["Customer Name"]) for r in baru if _sku_str(r["Customer Name"])), None))
            ss.pesan_toast = (f"SKU Mapping tersimpan — {len(payload)} baris"
                              + (f", {len(rows)-len(baru)} duplikat dilewati" if len(baru) < len(rows) else ""))
            ss.pesan_toast_icon = ":material/warning:" if len(baru) < len(rows) else ":material/check_circle:"
            minta_feedback()
            st.rerun()
    st.markdown('<div style="height:16px"></div>', unsafe_allow_html=True)

    # ── NOO ──────────────────────────────────────────────────────────────────
    with st.container(key="kartu_noo"):
        lbl = "\u200b"
        st.markdown(komponen.html_header_pengajuan(":material/storefront:","NOO","Pivot based on outlet data."),
                    unsafe_allow_html=True)
        # Tombol Check kecil di samping judul "NOO" (posisi diatur CSS .st-key-cek_noo_btn). Berlaku untuk Manual + Upload.
        _bagian_cek = []
        if ss.get("bulk_data"):
            _bagian_cek.append(("Manual", pd.DataFrame(ss.bulk_data)))
        if file_siap and not data_noo.empty:
            _bagian_cek.append(("Upload", data_noo))
        with st.container(key="cek_noo_btn"):
            _cb, _cc = st.columns([1, 1], gap="small", vertical_alignment="center")
            _cc.markdown('<div class="catatan-kecil" style="color:#ef4f58;font-style:italic">&larr; Klik untuk mengecek apakah '
                         'Customer Store Code (Manual &amp; Upload) sudah ada di Master Data/ sudah ada di G2G.</div>',
                         unsafe_allow_html=True)
            if _cb.button(":material/search: Check", key="cek_status_noo", disabled=not _bagian_cek):
                with st.spinner("Checking..."):
                    try:
                        _hs = []
                        for _src, _d in _bagian_cek:
                            _r = cek_status_noo(_d)
                            _r.insert(0, "Source", _src)
                            _hs.append(_r)
                        ss["_cek_noo_hasil"] = pd.concat(_hs, ignore_index=True)
                    except Exception as e:
                        ss["_cek_noo_hasil"] = None
                        st.error(f"Check failed: {e}")
        if _bagian_cek and ss.get("_cek_noo_hasil") is not None:
            _h = ss["_cek_noo_hasil"]
            _n_baru = int((_h["Status"] == "New").sum())
            st.caption(f"{len(_h)} codes checked — {_n_baru} new, {len(_h) - _n_baru} already exist / need attention")
            _h = _h[["Customer Store Code", "Store Name", "Status"]]
            st.dataframe(_h.style.map(lambda v: "" if v == "New" else "color:#b45309;font-weight:600", subset=["Status"]),
                         hide_index=True, width="stretch")
        st.markdown(komponen.html_judul_preview(len(data_noo) if file_siap else None), unsafe_allow_html=True)

        # Opsi 1: Manual bulk paste
        st.markdown(judul_opsi(1,"Manual","paste Customer Store Code & Store Name"), unsafe_allow_html=True)
        with st.expander(":material/edit_note: Manual Input and Paste Customer Store Code", expanded=bool(ss.get("bulk_data"))):
            st.caption("Step 1 — Paste Customer Store Code and Store Name (one per line)")
            c_bulk_kode, c_bulk_nama = st.columns(2)
            bulk_kode = c_bulk_kode.text_area("Customer Store Code",height=120,key="bulk_kode_noo",
                                               placeholder="DST001\nDST002\n...")
            bulk_nama = c_bulk_nama.text_area("Store Name",height=120,key="bulk_nama_noo",
                                               placeholder="STORE A\nSTORE B\n...")
            if st.button("Apply Paste", key="terapkan_bulk"):
                baris_kode = [k.strip().upper() for k in bulk_kode.splitlines() if k.strip()]   # kode toko selalu huruf besar
                baris_nama = [k.strip() for k in bulk_nama.splitlines() if k.strip()]
                if not baris_kode:
                    st.warning("Customer Store Code wajib diisi.")
                elif baris_nama and len(baris_nama) != len(baris_kode):
                    st.error(f"Jumlah tidak sama: {len(baris_nama)} nama dan {len(baris_kode)} kode.")
                else:
                    ss.bulk_data = [{"Customer Store Code":baris_kode[n],
                                     "Store Name":baris_nama[n] if baris_nama else ""}
                                    for n in range(len(baris_kode))]
                    st.rerun()

            if ss.get("bulk_data"):
                st.markdown("---")
                st.caption("Step 2 — Select distributor, then complete details for each outlet")
                distri_map      = muat_distri_code_map()
                prefix_map      = {"NXP":"17","G2G":"12"}
                LEBAR_MANUAL    = [1.2,1.2,1.3,0.8,0.9,0.9,1.3,1.5,1.1,1.1,1.2]
                spv_sales_lookup = muat_spv_sales_lookup()
                tabel_manual = st.container(key="tabel_manual_scroll")
                tabel_manual.__enter__()

                _peta_row = [peta_spv_sales(
                                (distri_map.get(str(b["Customer Store Code"]).strip().upper()[:6]) or {}).get("distributor", ""),
                                spv_sales_lookup) for b in ss.bulk_data]
                tampilkan_helper_apply_all("bulk", LEBAR_MANUAL,
                                           {"prefix":3, "city":6, "spv":8, "sales":9, "tipe":10}, _peta_row)

                h = st.columns(LEBAR_MANUAL)
                for col, (teks, wajib) in zip(h,[
                    ("Store Code",False),("Store Name",False),("Distributor",False),
                    ("NXP/G2G",True),("Customer Code",False),("Branch Code",False),
                    ("City",True),("Store Address",True),("SPV",True),("Sales Name",True),("Store Type",True)]):
                    tanda = ' <b style="color:#ef4f58">*</b>' if wajib else ""
                    col.markdown(f"<b>{teks}</b>{tanda}", unsafe_allow_html=True)

                bulk_semua_terisi = True
                tidak_ketemu = []
                for idx, baris in enumerate(ss.bulk_data):
                    c1,c2,c3,c4,c5,c6,c6b,c7,c8,c9,c10 = st.columns(LEBAR_MANUAL)
                    kode_toko   = str(baris["Customer Store Code"]).strip().upper()   # juga untuk data paste lama di sesi
                    baris["Customer Store Code"] = kode_toko
                    branch_code = kode_toko[:6]
                    info        = distri_map.get(branch_code.upper())
                    distri_nama = info["distributor"] if info else ""
                    company_code = info["company_code"] if info else ""
                    if not info:
                        tidak_ketemu.append(kode_toko)
                    c1.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{kode_toko}</div>', unsafe_allow_html=True)
                    c2.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{baris["Store Name"]}</div>', unsafe_allow_html=True)
                    c3.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{distri_nama or "not found"}</div>', unsafe_allow_html=True)
                    prefix_pilih  = c4.selectbox(lbl,["","NXP","G2G"],label_visibility="collapsed",key=f"bulk_prefix_{idx}")
                    custcode_final = prefix_map[prefix_pilih]+company_code if (prefix_pilih and company_code) else ""
                    c5.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{custcode_final or "-"}</div>', unsafe_allow_html=True)
                    c6.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{branch_code or "-"}</div>', unsafe_allow_html=True)
                    kota_pilih = c6b.selectbox(lbl,[""] + CITY,label_visibility="collapsed",key=f"bulk_city_{idx}")
                    alamat = c7.text_input(lbl,label_visibility="collapsed",key=f"bulk_alamat_{idx}",placeholder="Enter address...")
                    spv, sales = input_spv_sales(distri_nama, f"bulk_{idx}", c8, c9, spv_sales_lookup)
                    tipe = c10.selectbox(lbl,[""] + JENIS_TOKO_DEFAULT,label_visibility="collapsed",key=f"bulk_tipe_{idx}")
                    baris.update({
                        "Customer Code":custcode_final,      # selalu ikut pilihan NXP/G2G saat ini (jangan pakai nilai lama di baris)
                        "Customer Branch Code":branch_code,
                        "Customer Store Name":str(baris.get("Store Name","")).strip(),   # = Store Name (bukan nama distributor)
                        "Group Name":distri_nama,
                        "Channel":CHANNEL_DARI_STORE_TYPE.get(tipe, "GT"),   # lookup dari Store Type
                        "City":kota_pilih,
                        "Store Address":alamat,
                        "SPV":spv,
                        "SE/KAE":sales,
                        "Store Type":tipe,
                    })
                    if not (info and prefix_pilih and kota_pilih and alamat.strip() and spv.strip() and sales.strip() and tipe):
                        bulk_semua_terisi = False
                tabel_manual.__exit__(None, None, None)

                if tidak_ketemu:
                    st.warning("Kode distributor tidak ditemukan untuk: " + ", ".join(tidak_ketemu))

                df_bulk = pd.DataFrame(ss.bulk_data)
                for k in KOLOM_NOO_OUTPUT:
                    if k not in df_bulk.columns:
                        df_bulk[k] = ""
                df_bulk = df_bulk[KOLOM_NOO_OUTPUT]

                if st.button(":material/send: Submit Manual NOO", disabled=not bulk_semua_terisi,
                             type="primary", width="stretch", key="submit_bulk_noo"):
                    kode_list  = df_bulk["Customer Store Code"].astype(str).str.strip().tolist()
                    tanda_batch = ("bulk",) + tuple(sorted(kode_list))
                    if ss.get("noo_batch_terkirim") == tanda_batch:
                        set_keterangan_noo("warning","Data sudah pernah di-submit.")
                    else:
                        with st.spinner("Memeriksa duplikat..."):
                            dup_idx, gagal, duplikat, ada_master = cari_duplikat_noo_per_brand(df_bulk)
                        if gagal:
                            set_keterangan_noo("error","Submit dibatalkan — gagal memeriksa: " + ", ".join(sorted(gagal)))
                        else:
                            mask_dup   = df_bulk.index.isin(list(dup_idx))
                            data_bersih   = df_bulk[~mask_dup]
                            data_dilewati = df_bulk[mask_dup]
                            if data_bersih.empty:
                                set_keterangan_noo("error","Semua kode sudah ada: " + ", ".join(sorted(duplikat)))
                            else:
                                with st.spinner("Mengirim..."):
                                    wkt = datetime.datetime.now(ZONA_WAKTU).isoformat(timespec="seconds")
                                    result = sb_insert(TABLE_SUBMIT_NOO, [noo_row_ke_supabase(b,wkt,*ada_master.get(i,("",""))) for i,b in data_bersih.iterrows()])
                                if isinstance(result,dict) and "_error" in result:
                                    set_keterangan_noo("error",f"Gagal: {result['_error']}")
                                else:
                                    info_master = info_kode_di_master(data_bersih, ada_master)
                                    ss.noo_batch_terkirim = tanda_batch
                                    ambil_raw_noo.clear()
                                    sisa =set(data_dilewati["Customer Store Code"].astype(str).str.strip())
                                    ss.bulk_data = [b for b in ss.bulk_data
                                                    if str(b["Customer Store Code"]).strip() in sisa] or None
                                    catat_riwayat("Submit Manual NOO",
                                                  f"{len(data_bersih)} rows (skipped: {len(data_dilewati)})",
                                                  distributor=_distri_dari_noo(data_bersih))
                                    if data_dilewati.empty:
                                        set_keterangan_noo("success",f"Berhasil di-submit — {len(data_bersih)} baris{info_master}")
                                    else:
                                        kode_skip = ", ".join(sorted(data_dilewati["Customer Store Code"].astype(str)))
                                        set_keterangan_noo("warning",
                                                           f"Terkirim {len(data_bersih)} baris. Dilewati: {kode_skip}{info_master}")
                                    minta_feedback()
                                    st.rerun()
            tampilkan_keterangan_noo(); _tampilkan_err_sheet()

        st.markdown('<hr class="pemisah-opsi">', unsafe_allow_html=True)

        # Opsi 2: dari file upload
        st.markdown(judul_opsi(2,"Upload Option","extracted from Failure List file"), unsafe_allow_html=True)
        noo_siap = False
        if not file_siap or data_noo.empty:
            st.markdown('<div class="preview-kosong">No data yet, please upload a file first</div>',
                        unsafe_allow_html=True)
            ss["_noo_siap_btn"] = False
        else:
            # Fragment: mengetik/memilih di tabel ini hanya me-render ulang tabel, bukan seluruh halaman (tanpa loading panjang)
            @st.fragment
            def _tabel_noo_upload(data_noo_in):
                ss = st.session_state
                LEBAR_NOO = [1.7,1.6,1.6,1.0,1.5,1.5,2.0,2.0,1.3]
                tabel_noo = st.container(key="tabel_noo_scroll")
                tabel_noo.__enter__()
                _distri_kode_helper = muat_distri_code_map()
                _lookup_helper      = muat_spv_sales_lookup()
                _peta_noo = []
                for _, _b in data_noo_in.reset_index(drop=True).iterrows():
                    _csn = str(_b.get("Group Name","") or _b.get("Customer Store Name","")).strip().upper()
                    _inf = _distri_kode_helper.get(str(_b.get("Customer Store Code","")).strip()[:6].upper())
                    if _inf:
                        _csn = _inf["distributor"].strip().upper()
                    _peta_noo.append(peta_spv_sales(_csn, _lookup_helper))
                tampilkan_helper_apply_all("noo", LEBAR_NOO, {"city":4, "spv":6, "sales":7, "tipe":8}, _peta_noo)
                header = st.columns(LEBAR_NOO)
                for kolom, (teks, wajib) in zip(header,[
                    ("Customer Store Code",True),("Store Name",False),("Customer Store Name",True),
                    ("Brand",False),("City",True),("Store Address",True),("SPV",True),("Sales Name",True),("Store Type",True)]):
                    tanda = ' <b style="color:#ef4f58">*</b>' if wajib else ""
                    kolom.markdown(
                        f'<div style="font-size:13px; line-height:1.3; '
                        f'margin-bottom:6px; word-break:break-word;">{teks}{tanda}</div>',
                        unsafe_allow_html=True)
                spv_sales_lookup = muat_spv_sales_lookup()
                semua_terisi = True
                data_noo = data_noo_in.reset_index(drop=True)
                OPSI_TIPE = [""] + JENIS_TOKO_DEFAULT
                IDX_TIPE_DEFAULT = next(
                    (n for n, o in enumerate(OPSI_TIPE) if str(o).strip().lower() == "retail store"), 0)
                for _c in ["Customer Store Code","City","Store Address","SPV","SE/KAE","Store Type","Channel"]:
                    if _c not in data_noo.columns:
                        data_noo[_c] = ""
                    data_noo[_c] = data_noo[_c].astype("object")
                for _baris_info in info_alamat:
                    st.caption("" + _baris_info)
                # Store Address dari file hanya dipakai untuk file yang alamatnya bervariasi (> 2 nilai unik, dinilai per file
                # upload, lihat alamat_valid_kode). File lain dikosongkan (tetap bisa diisi/edit).
                # key widget memuat versi file + aturan: tanpa ini Streamlit memakai nilai lama dari upload sebelumnya
                ver_file = abs(hash((tanda_file, len(alamat_valid_kode)))) % 10**8
                distri_kode_map = muat_distri_code_map()
                for i, baris in data_noo.iterrows():
                    # distributor (untuk lookup SPV/Sales) = Customer Branch Name dari file, disimpan di Group Name
                    csn = str(baris.get("Group Name","") or baris.get("Customer Store Name","")).strip().upper()
                    # Nama distributor di file bisa berubah -> utamakan lookup dari 6 karakter awal Customer Store Code
                    # ke sheet Distributor Mapping (kolom H), baru cocokkan SPV/Sales di Sales Mapping.
                    _info_distri = distri_kode_map.get(str(baris["Customer Store Code"]).strip()[:6].upper())
                    if _info_distri:
                        csn = _info_distri["distributor"].strip().upper()
                        data_noo.loc[i, "Group Name"] = _info_distri["distributor"].strip()   # ikut tersimpan ke Supabase
                    #EDIT DISINI KOLOM NOO
                    c_kode,c_nama,c_csn,c_brand,c_city,c_alamat,c_spv,c_sales,c_tipe = st.columns(LEBAR_NOO)
                    #-------------
                    kode_val = str(baris["Customer Store Code"])
                    c_kode.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{kode_val}</div>', unsafe_allow_html=True)
                    c_nama.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{baris["Store Name"]}</div>', unsafe_allow_html=True)
                    # Customer Store Name otomatis terisi dari Store Name, tetap bisa diedit
                    csn_noo = c_csn.text_input(lbl, value=str(baris["Store Name"]).strip(), label_visibility="collapsed",
                                               key=f"noo_csn_{i}_{ver_file}", placeholder="Customer store name...").strip()
                    # Brand dari 2 digit awal Customer Code di file: 12 = G2G, 17 = NXP/BB
                    _cc2 = str(baris.get("Customer Code","")).strip()[:2]
                    brand_val = {"12": "G2G", "17": "NXP/BB"}.get(_cc2, "-")
                    c_brand.markdown(f'<div class="catatan-kecil" style="margin-top:8px">{brand_val}</div>', unsafe_allow_html=True)
                    city_noo = c_city.selectbox(lbl,[""] + CITY,label_visibility="collapsed",key=f"noo_city_{i}")
                    alamat_raw = str(baris.get("Store Address","") or "")
                    alamat_val = ("" if kode_val.strip() not in alamat_valid_kode or alamat_raw.strip() in ("nan","None","","NaN")
                                  else alamat_raw.strip())
                    # text_area: alamat panjang membungkus ke baris berikutnya, tidak terpotong; tetap bisa diedit
                    alamat_noo = c_alamat.text_area(lbl,value=alamat_val,label_visibility="collapsed",height=68,
                                                    key=f"noo_alamat_{i}_{ver_file}",placeholder="Store address...")
                    alamat_noo = " ".join(str(alamat_noo).split())   # Enter di text_area = baris baru -> jadikan spasi
                    spv_noo, sales_noo = input_spv_sales(csn, f"noo_{i}", c_spv, c_sales, spv_sales_lookup)
                    tipe_noo = c_tipe.selectbox(lbl,OPSI_TIPE,index=IDX_TIPE_DEFAULT,
                                                label_visibility="collapsed",key=f"noo_tipe_{i}")
                    channel_noo = CHANNEL_DARI_STORE_TYPE.get(tipe_noo, "GT")   # Channel = lookup dari Store Type, tidak ditampilkan
                    data_noo.loc[i,"Customer Store Code"] = kode_val
                    data_noo.loc[i,"Customer Store Name"] = csn_noo
                    data_noo.loc[i,"City"]       = city_noo
                    data_noo.loc[i,"Store Address"] = alamat_noo
                    data_noo.loc[i,"SE/KAE"]     = sales_noo
                    data_noo.loc[i,"SPV"]        = spv_noo
                    data_noo.loc[i,"Store Type"] = tipe_noo
                    data_noo.loc[i,"Channel"] = channel_noo
                    if not (kode_val.strip() and csn_noo and city_noo and alamat_noo.strip() and tipe_noo and spv_noo.strip() and sales_noo.strip()):
                        semua_terisi = False
                tabel_noo.__exit__(None, None, None)
                # status tombol Submit NOO ada di luar fragment: kalau berubah, segarkan seluruh halaman sekali
                ss['_noo_data_final'] = data_noo
                if ss.get('_noo_siap_btn') != semua_terisi:
                    ss['_noo_siap_btn'] = semua_terisi
                    st.rerun(scope='app')
            _tabel_noo_upload(data_noo)

    if st.button(":material/send: Submit NOO", disabled=not (file_siap and ss.get("_noo_siap_btn", False)),
                 type="primary", width="stretch", key="submit_noo"):
        data_noo = ss["_noo_data_final"]
        kode_list   = data_noo["Customer Store Code"].astype(str).str.strip().tolist()
        tanda_batch = tuple(sorted(kode_list))
        if ss.get("noo_batch_terkirim") == tanda_batch:
            set_keterangan_noo("warning","Sudah pernah di-submit. Ubah datanya atau upload file baru.")
        else:
            with st.spinner("Memeriksa duplikat..."):
                dup_idx, gagal, duplikat, ada_master = cari_duplikat_noo_per_brand(data_noo)
            if gagal:
                set_keterangan_noo("error","Dibatalkan — gagal memverifikasi: " + ", ".join(sorted(gagal)))
            else:
                mask_dup      = data_noo.index.isin(list(dup_idx))
                data_bersih   = data_noo[~mask_dup]
                data_dilewati = data_noo[mask_dup]
                if data_bersih.empty:
                    set_keterangan_noo("error","Semua kode sudah ada: " + ", ".join(sorted(duplikat)))
                else:
                    with st.spinner("Mengirim..."):
                        wkt    = datetime.datetime.now(ZONA_WAKTU).isoformat(timespec="seconds")
                        result = sb_insert(TABLE_SUBMIT_NOO, [noo_row_ke_supabase(b,wkt,*ada_master.get(i,("",""))) for i,b in data_bersih.iterrows()])
                    if isinstance(result,dict) and "_error" in result:
                        set_keterangan_noo("error",f"Gagal: {result['_error']}")
                    else:
                        info_master = info_kode_di_master(data_bersih, ada_master)
                        ss.noo_batch_terkirim = tanda_batch
                        ambil_raw_noo.clear()
                        catat_riwayat("Submit NOO", f"{len(data_bersih)} rows (skipped: {len(data_dilewati)})",
                                      distributor=_distri_dari_noo(data_bersih))
                        if data_dilewati.empty:
                            set_keterangan_noo("success",f"NOO berhasil di-submit — {len(data_bersih)} baris{info_master}")
                        else:
                            kode_skip = ", ".join(sorted(data_dilewati["Customer Store Code"].astype(str)))
                            set_keterangan_noo("warning",f"Terkirim {len(data_bersih)} baris. Dilewati: {kode_skip}{info_master}")
                        minta_feedback()
                        st.rerun()
    tampilkan_keterangan_noo(); _tampilkan_err_sheet()

# ═════════════════════════════════════════════════════════════════════════════
# HALAMAN: SPV CONFIRMATION
# ═════════════════════════════════════════════════════════════════════════════
OPSI_JENIS_SPV  = ["NOO","Existing"]
LABEL_KOSONG    = "\u200b"
# urutan: ... | Sim Name, Sim Distributor, Sim Code, Sim Address, Sim City, Sim Region | NOO/Existing, Store ID, Remarks
LEBAR_KOLOM_SPV = [0.5,2.2,2.2,1.6,1.1,2.2,2.8,1.8,2.4,2.6,2.0,2.8,1.8,2.2,2.0,2.0,2.2]
IDX_JENIS, IDX_STORE_ID = 14, 15

def _kid(baris) -> str:
    return re.sub(r"[^A-Za-z0-9_]","_",str(baris["id"]))

def _masalah_baris_spv(b) -> dict:
    return {
        "jenis":    b["jenis_outlet"] not in OPSI_JENIS_SPV,
        "store_id": b["jenis_outlet"] == "Existing" and not str(b["store_id_validasi"]).strip(),
    }

def _css_status_spv(baris_tampil, tampil_error: bool) -> str:
    aturan = []
    for b in baris_tampil:
        k = _kid(b)
        m = _masalah_baris_spv(b)
        # !important + sampai lapisan dalam: Streamlit baru mewarnai lapisan di dalam select, dan style_app.css
        # memaksa border-color dengan !important, sehingga warna status tidak terlihat
        sel = (f'html body .st-key-spv_jenis_{k} [data-baseweb="select"] > div, '
               f'html body .st-key-spv_jenis_{k} [data-baseweb="select"] > div > div')
        if b["jenis_outlet"] == "NOO":
            aturan.append(f"{sel}{{background:#d3f9d8 !important;border-color:#86d98f !important}}")
        elif b["jenis_outlet"] == "Existing":
            aturan.append(f"{sel}{{background:#fff3b0 !important;border-color:#e6c84a !important}}")
        elif tampil_error:
            aturan.append(f"{sel}{{border-color:#ef4f58 !important;background:#fef2f2 !important}}")
        else:
            aturan.append(f"{sel}{{border-color:#cbd5e1 !important;background:#ffffff !important}}")
        if tampil_error and m["store_id"]:
            aturan.append(f'html body .st-key-spv_sid_{k} [data-baseweb="input"], html body .st-key-spv_sidtxt_{k} [data-baseweb="input"], '
                          f'html body .st-key-spv_sid_{k} [data-baseweb="select"] > div, '
                          f'html body .st-key-spv_sid_{k} [data-baseweb="select"] > div > div'
                          f'{{border-color:#ef4f58 !important;background:#fef2f2 !important}}')
    return "<style>" + "".join(aturan) + "</style>"

PEMISAH_LABEL_SID = " - "   # label dropdown Store ID = "<Store ID> - <Store Name>"

def _id_dari_label(label) -> str:
    return str(label or "").split(PEMISAH_LABEL_SID, 1)[0].strip()

@st.cache_resource(ttl=600, show_spinner=False)     # tuple besar & read-only: jangan disalin/di-pickle tiap rerun
def _opsi_store_id(distributor: str, region: tuple) -> tuple:
    master = _master_ternormalisasi()
    region_n = {r for r in (normalisasi_wilayah(x) for x in region) if r}
    kunci_d  = re.sub(r"[^A-Z0-9]", "", str(distributor or "").upper())
    milik    = master["_dist"].map(lambda d: bool(kunci_d) and kunci_d in d)     # toko yang tercatat milik distributor ini
    # toko Region distributor + SEMUA toko milik distributor (walau Region-nya di luar daftar, mis. porsi < 5% atau tertulis beda)
    sub = master[master["_region"].isin(region_n) | milik] if region_n else master[milik]
    label = {f'{cid.strip()}{PEMISAH_LABEL_SID}{nama.strip()}'
             for cid, nama in zip(sub["Cust ID"], sub["Store Name"]) if cid.strip()}
    return tuple(sorted(label))

def _isi_store_id_otomatis(kandidat):
    """kandidat: (kid, kode Similarity, distributor, region). Tidak perlu 'Load Store ID' dulu:
    opsi dropdown dihitung di sini, lalu dropdown baris tersebut ikut diaktifkan."""
    ss = st.session_state
    for k, kode, distributor, region in kandidat:
        if ss.get(f"spv_jenis_{k}") != "Existing" or str(ss.get(f"spv_sid_{k}", "") or "").strip():
            continue
        if str(kode).strip() in ("", "-"):
            continue
        try:
            opsi = _opsi_store_id(distributor, region)
        except Exception:
            continue
        target = str(kode).strip().upper()
        label_ok = next((l for l in opsi if _id_dari_label(l).upper() == target), None)
        if label_ok is None:
            # Kode dari Similarity di luar Region distributor (tidak ada di dropdown): ambil dari seluruh master
            # dan tambahkan sebagai opsi ekstra baris ini supaya tetap terisi.
            try:
                m = _master_ternormalisasi()
                hit = m[m["Cust ID"].astype(str).str.strip().str.upper() == target]
                if not hit.empty:
                    label_ok = f'{str(hit.iloc[0]["Cust ID"]).strip()}{PEMISAH_LABEL_SID}{str(hit.iloc[0]["Store Name"]).strip()}'
                    ss[f"spv_extra_{k}"] = label_ok
            except Exception:
                pass
        if label_ok is not None:
            ss[f"spv_sid_{k}"] = label_ok
            ss.setdefault("spv_sid_aktif", set()).add(k)

def _tagging_dari_jenis(jenis: str) -> str:
    return STATUS_REVIEW if jenis == "NOO" else jenis

def _nama_jejak_konfirmasi() -> str:
    """Siapa yang mengonfirmasi: RSA = 'RSA - <nama yang dipilih saat Welcome>' (belum memilih -> username); lainnya sama
    dengan nama_pengguna (BD Support: username, SPV: 'SPV - KODE', Admin: 'Admin - KODE')."""
    ss = st.session_state
    user = ss.get("user") or {}
    if str(user.get("tagging") or "").strip().upper() == "RSA" and ss.get("rsa_nama"):
        return f"RSA - {ss.rsa_nama}"
    return nama_pengguna(user)

def simpan_konfirmasi_spv(baris: list) -> tuple[int, list]:
    berhasil, gagal = 0, []
    # Kolom jejak di INPUT_NOO (opsional, dibuat lewat SQL): spv_confirmed_by, last_change_by, last_change_at, status_history
    try:
        _rows = ambil_raw_noo()
        _kolom = {re.sub(r"[^a-z0-9]", "", k.lower()): k for k in (_rows[0] if _rows else {})}
    except Exception:
        _kolom = {}
    kol = {n: _kolom[n] for n in ("spvconfirmedby", "lastchangeby", "lastchangeat", "statushistory") if n in _kolom}
    siapa = _nama_jejak_konfirmasi()
    waktu = datetime.datetime.now(ZONA_WAKTU)
    riwayat = (_shared.sb_baca_riwayat([(str(b["store_code"]).strip(), str(b.get("csn", b["distributor"])).strip()) for b in baris])
               if "statushistory" in kol else {})
    for b in baris:
        kode = str(b["store_code"]).strip()
        nama = str(b.get("csn", b["distributor"])).strip()   # Customer Store Name asli (kunci update)
        if not kode or not nama:
            gagal.append(f"baris #{b['no']} (kode/nama kosong)")
            continue
        patch = {"tagging": _tagging_dari_jenis(b["jenis_outlet"])}
        if b.get("ada_kolom_spv"):
            patch["spv_confirmed"] = True          # NOO & Existing sama-sama dianggap sudah dikonfirmasi
        if b["jenis_outlet"] == "Existing":
            patch["Store ID"]     = str(b["store_id_validasi"]).strip()
            patch["generated_at"] = None
        if "spvconfirmedby" in kol:
            patch[kol["spvconfirmedby"]] = siapa          # siapa yang mengonfirmasi dari BD & RSA NOO Check / SPV Confirmation
        if "lastchangeby" in kol:
            patch[kol["lastchangeby"]] = siapa
        if "lastchangeat" in kol:
            patch[kol["lastchangeat"]] = waktu.isoformat(timespec="seconds")
        if "statushistory" in kol:
            entri = f"[{waktu.strftime('%Y-%m-%d %H:%M:%S')}] {siapa}: SPV Confirmation > {b['jenis_outlet']}"
            lama_r = riwayat.get((kode, nama), "")
            patch[kol["statushistory"]] = f"{lama_r} ; {entri}" if lama_r.strip() else entri
        if sb_patch_by_kode_nama(TABLE_SUBMIT_NOO, kode, nama, patch):
            berhasil += 1
            st.session_state.setdefault("spv_selesai", set()).add(b["id"])   # langsung hilang dari daftar
        else:
            gagal.append(f"{kode} / {nama}")
    return berhasil, gagal

SPV_PER_HALAMAN = 15


def _sinkron_baris_luar_halaman(b):
    """Baris yang tidak dirender di halaman ini: pertahankan pilihan user (widget yang tidak dirender kehilangan state)
    dan ambil nilainya ke dict baris supaya hitungan ringkasan & Submit tetap memakai pilihan terbaru."""
    ss = st.session_state
    k = _kid(b)
    kj, ks, kt, kk = f"spv_jenis_{k}", f"spv_sid_{k}", f"spv_sidtxt_{k}", f"spv_ket_{k}"
    for kunci in (kj, ks, kt, kk, f"spv_opsi_{k}"):
        if kunci in ss:
            ss[kunci] = ss[kunci]
    jenis = ss.get(kj, b["jenis_outlet"])
    b["jenis_outlet"] = jenis
    if jenis == "Existing":
        sid = ss.get(ks)
        b["store_id_validasi"] = _id_dari_label(sid) if sid else str(ss.get(kt, "") or "").strip()
    else:
        b["store_id_validasi"] = ""
    b["keterangan"] = ss.get(kk, b["keterangan"])


@st.fragment   # tiap baris fragment sendiri: ubah dropdown/remark HANYA me-render ulang baris ini, bukan seluruh tabel
def _baris_spv(b):
    ss = st.session_state
    k = _kid(b)
    kunci_jenis, kunci_sid, kunci_ket = f"spv_jenis_{k}",f"spv_sid_{k}",f"spv_ket_{k}"
    ss.setdefault(kunci_jenis, b["jenis_outlet"])
    ss.setdefault(kunci_ket, b["keterangan"])
    with st.container(key=f"baris_spv_{k}"):
        c_no,c_kode,c_distri,c_region_asli,c_brand,c_nama,c_alamat,c_kota,c_sim_nama,c_sim_distri,c_sim_kode,c_sim_alamat,c_sim_kota,c_sim_region,c_jenis,c_sid,c_ket = \
            st.columns(LEBAR_KOLOM_SPV)
        c_no.markdown(komponen.html_sel_teks(b["no"]), unsafe_allow_html=True)
        c_kode.markdown(komponen.html_sel_teks(b["store_code"],"sel-baca"), unsafe_allow_html=True)
        c_distri.markdown(komponen.html_sel_teks(b["distributor"]), unsafe_allow_html=True)
        c_region_asli.markdown(komponen.html_sel_teks(", ".join(b.get("region_noo") or ()) or "-","sel-baca"), unsafe_allow_html=True)
        c_brand.markdown(komponen.html_sel_teks(b.get("brand") or "-","sel-baca"), unsafe_allow_html=True)
        c_nama.markdown(komponen.html_sel_teks(b["nama"],"sel-tebal"), unsafe_allow_html=True)
        c_alamat.markdown(komponen.html_sel_teks(b["alamat"],"sel-baca"), unsafe_allow_html=True)
        kota_tampil = b.get("kota") or "-"
        if b.get("kota_efektif") and b["kota_efektif"] != b.get("kota"):
            kota_tampil = f'{kota_tampil} → {b["kota_efektif"]} (from address)'
        c_kota.markdown(komponen.html_sel_teks(kota_tampil,"sel-baca"), unsafe_allow_html=True)
        # kolom Similarity diberi warna sendiri (sel-sim) supaya beda dari data biasa (abu-abu)
        # Similarity (Name) = dropdown 3 kandidat teratas; kolom Similarity lain mengikuti kandidat yang dipilih
        opsi_sim = tuple(b.get("sim_opsi") or ())
        if len(opsi_sim) > 1:
            k_sim = kunci_pilih_sim(b)
            if not isinstance(ss.get(k_sim, 0), int) or not 0 <= ss.get(k_sim, 0) < len(opsi_sim):
                ss.pop(k_sim, None)
            c_sim_nama.selectbox(LABEL_KOSONG, list(range(len(opsi_sim))), index=0, key=k_sim, label_visibility="collapsed",
                                 format_func=lambda i, o=opsi_sim: str(o[i][1]))
            terapkan_pilihan_sim(b)                   # kolom di bawah ikut kandidat yang dipilih
        else:
            c_sim_nama.markdown(komponen.html_sel_teks(b.get("similarity_nama",""),"sel-baca sel-sim"), unsafe_allow_html=True)
        for sel, kunci_sim in ((c_sim_distri,"similarity_distri"),
                               (c_sim_kode,"similarity_kode"),(c_sim_alamat,"similarity_alamat"),
                               (c_sim_kota,"similarity_kota"),(c_sim_region,"similarity_region")):
            sel.markdown(komponen.html_sel_teks(b.get(kunci_sim,""),"sel-baca sel-sim"), unsafe_allow_html=True)
        jenis    = c_jenis.selectbox(LABEL_KOSONG, OPSI_JENIS_SPV, index=None,
                                     placeholder="Pilih", label_visibility="collapsed", key=kunci_jenis)
        # Store ID (Validation): kalau Existing -> dropdown "Store ID - Store Name" dari master (per region
        # distributor baris ini). Yang dipakai/disimpan hanya Store ID-nya (lewat _id_dari_label).
        if jenis == "Existing" and k not in ss["spv_sid_aktif"]:
            # belum dimuat: pilihan Store ID lama (kalau ada) dipertahankan, kolom dikunci sementara
            if kunci_sid in ss:
                ss[kunci_sid] = ss[kunci_sid]
            c_sid.text_input(LABEL_KOSONG, label_visibility="collapsed", key=f"spv_sidwait_{k}",
                             placeholder="Click 'Load Store ID' above", disabled=True)
            store_id = _id_dari_label(ss.get(kunci_sid))
        elif jenis == "Existing":
            try:
                opsi_sid = _opsi_store_id(b["distributor"], tuple(b.get("region_noo") or ()))
            except Exception:
                opsi_sid = ()
            _extra = ss.get(f"spv_extra_{k}")
            if _extra and _extra not in opsi_sid:
                opsi_sid = tuple(opsi_sid) + (_extra,)       # hasil Auto-fill di luar Region
            ss[f"spv_opsi_{k}"] = opsi_sid
            if opsi_sid:
                store_id = _id_dari_label(c_sid.selectbox(
                    LABEL_KOSONG, opsi_sid, index=None, placeholder="Pilih Store ID",
                    label_visibility="collapsed", key=kunci_sid))
            else:      # master tidak terbaca / kosong -> tetap bisa ketik manual seperti sebelumnya
                store_id = c_sid.text_input(LABEL_KOSONG, label_visibility="collapsed",
                                            key=f"spv_sidtxt_{k}", placeholder="Isi Store ID").strip()
        else:
            ss["spv_sid_aktif"].discard(k)             # kembali NOO / belum dipilih -> dropdown dimuat lagi nanti
            c_sid.text_input(LABEL_KOSONG, label_visibility="collapsed", key=f"spv_sidoff_{k}",
                             placeholder="Isi jika Existing", disabled=True)
            store_id = ""
        ket      = c_ket.text_input(LABEL_KOSONG, label_visibility="collapsed",
                                    key=kunci_ket, placeholder="Add remark...")
        b["jenis_outlet"] = jenis
        b["store_id_validasi"] = store_id
        b["keterangan"] = ket
        # warna NOO/Existing baris ini: ikut ter-update di fragment baris yang sama (container tersembunyi lewat CSS)
        with st.container(key=f"css_spv_{k}"):
            st.markdown(_css_status_spv([b], ss.spv_tampil_error), unsafe_allow_html=True)
        if ss.spv_tampil_error:
            m = _masalah_baris_spv(b)
            if m["jenis"] or m["store_id"]:
                e = st.columns(LEBAR_KOLOM_SPV)
                if m["jenis"]:
                    e[IDX_JENIS].markdown(komponen.html_pesan_error("Wajib dipilih"), unsafe_allow_html=True)
                if m["store_id"]:
                    e[IDX_STORE_ID].markdown(komponen.html_pesan_error("Store ID wajib diisi"), unsafe_allow_html=True)



@st.fragment   # ubah NOO/Existing, Store ID, Remarks hanya me-render ulang fragment ini, bukan seluruh halaman/app
def halaman_konfirmasi_spv(judul: str = "SPV Confirmation", kembali_ke: str = "pengajuan"):
    ss = st.session_state
    ss.setdefault("spv_tampil_error", False)
    st.markdown(komponen.html_breadcrumb(judul), unsafe_allow_html=True)
    st.markdown(komponen.html_header(judul,
                                      "Confirm outlet type and validate data before submission.",":material/verified_user:"),
                unsafe_allow_html=True)

    kunci_distri = distributor_terkunci(ss.get("user"))
    if not boleh_spv_confirmation(ss.get("user")):
        st.error("Akses ditolak. SPV Confirmation hanya untuk akun SPV."); return
    if (ss.get("user") or {}).get("tagging") == "SPV":
        st.caption(f"Logged in as SPV code {str(ss.user.get('username', '')).upper()}"
                   f" · distributor: {kunci_distri or '-'}")
    if kunci_distri is None:       # RSA / BD Support: filter Region (kolom J sheet Distributor Mapping) menyaring pilihan Distributor
        c_filter_region, c_distributor, c_region, c_refresh_spv = st.columns([1.0,2.7,1.4,0.8])
    else:
        c_filter_region = None
        c_distributor, c_region, c_refresh_spv, _ = st.columns([2.7,1.4,0.8,1.0])
    with c_distributor:
        if kunci_distri is None:
            _pilih_region = st.session_state.get("region_filter_spv", "All regions")
            _daftar = daftar_distributor()
            if _pilih_region != "All regions":
                _daftar = [d for d in _daftar if _shared.region_grup(d) == _pilih_region]
            if st.session_state.get("distributor_spv") not in ([""] + _daftar):
                st.session_state["distributor_spv"] = ""      # pilihan lama tidak ada di Region ini -> kosongkan
            distributor = st.selectbox("Distributor *",[""] + _daftar, key="distributor_spv")
        elif kunci_distri:
            # akun distributor: terkunci ke distributornya sendiri
            st.selectbox("Distributor *", [kunci_distri], key="distributor_spv_terkunci", disabled=True)
            distributor = kunci_distri
        else:
            st.selectbox("Distributor *", [], key="distributor_spv_terkunci", disabled=True)
            st.warning("Kode akunmu belum terhubung ke distributor aktif.")
            distributor = "__no_distributor__"      # tidak cocok dengan distributor mana pun -> tidak ada baris
        region_noo  = _region_dalam_grup(distributor, region_dari_master(distributor) or region_distributor(distributor))   # master BigQuery dulu, sheet sbg cadangan; hanya wilayah di Region distributor
    if c_filter_region is not None:
        with c_filter_region:
            st.selectbox("Region", ["All regions"] + _shared.daftar_region(), key="region_filter_spv")
    with c_region:
        st.markdown('<div style="height:1.7rem"></div>', unsafe_allow_html=True)
        st.markdown(komponen.html_info_region(region_noo), unsafe_allow_html=True)
    with c_refresh_spv:
        st.markdown('<div style="height:1.7rem"></div>', unsafe_allow_html=True)
        if st.button(":material/refresh: Refresh", key="refresh_spv", width="stretch"):
            ambil_raw_noo.clear()
            # MIFTAH EDIT (BARU): Refresh juga menghapus cache master BigQuery supaya data master terbaru terbaca.
            ambil_master_toko.clear(); _master_ternormalisasi.clear(); _indeks_kode_master.clear()
            ss.sim_tanda = None; ss.sim_hasil = {}
            try: _shared.muat_distributor_dari_sheet.clear()     # Refresh juga memuat ulang daftar distributor dari sheet
            except Exception: pass
            ss.pesan_toast = "Data diperbarui"
            st.rerun()

    semua = bangun_baris_spv(distributor)
    if distributor:
        _nk = lambda s: re.sub(r"[^A-Z0-9]", "", str(s or "").upper())   # abaikan spasi/tanda baca/huruf besar-kecil
        semua = [b for b in semua if _nk(b["distributor"]) == _nk(distributor)]
    elif kunci_distri is None and ss.get("region_filter_spv", "All regions") != "All regions":
        # belum pilih distributor, tapi Region (kolom J Distributor Mapping) dipilih -> tampilkan hanya outlet di region itu
        _rg = ss["region_filter_spv"]
        _cache_grup = {}
        def _grup(d):
            if d not in _cache_grup:
                _cache_grup[d] = _shared.region_grup(d)
            return _cache_grup[d]
        semua = [b for b in semua if _grup(b["distributor"]) == _rg]
    _cache_rg = {}
    for b in semua:                      # region tiap baris dari distributor-nya sendiri (bukan hanya dropdown)
        d = b["distributor"]
        if d not in _cache_rg:
            _cache_rg[d] = _region_dalam_grup(d, region_dari_master(d) or region_distributor(d))
        b["region_noo"] = _cache_rg[d]
    for n, b in enumerate(semua, 1):
        b["no"] = n                      # nomor urut ulang; "id" tetap (key widget stabil)
    ss.baris_spv = semua
    selesai = ss.get("spv_selesai", set())
    baris_tampil = [b for b in semua if b.get("tagging","") == STATUS_REVIEW
                    and not b.get("spv_confirmed") and b["id"] not in selesai]
    # Paging: hanya SPV_PER_HALAMAN baris per halaman yang dihitung similarity-nya & dirender (supaya tidak lambat)
    if ss.get("_spv_distri_hal") != distributor:
        ss["_spv_distri_hal"] = distributor
        ss["spv_halaman"] = 1
    n_hal = max(1, math.ceil(len(baris_tampil) / SPV_PER_HALAMAN))
    ss["spv_halaman"] = min(max(1, int(ss.get("spv_halaman", 1))), n_hal)
    _awal = (ss["spv_halaman"] - 1) * SPV_PER_HALAMAN
    baris_halaman = baris_tampil[_awal:_awal + SPV_PER_HALAMAN]
    _id_halaman = {b["id"] for b in baris_halaman}
    for b in baris_tampil:
        if b["id"] not in _id_halaman:
            _sinkron_baris_luar_halaman(b)
    ss.pop("_grup_region_err", None)
    isi_similarity_spv(baris_halaman, region_noo)
    if ss.get("_grup_region_err"):      # pembatasan Similarity ke Region distributor gagal -> beri tahu, jangan diam-diam
        st.warning("Similarity belum dibatasi ke Region distributor (gagal membaca sheet Distributor Mapping): "
                   + ss["_grup_region_err"] + ". Hasil memakai aturan lama.")
    if distributor and kunci_distri is None:        # keterangan pembatasan Similarity (supaya kelihatan aktif / tidak)
        try:
            _grup = _shared.region_grup(distributor)
            _wil = _wilayah_per_region_grup().get(_grup) if _grup else None
        except Exception:
            _grup, _wil = "", None
        st.caption(f"Similarity dicari hanya di {_grup}: {', '.join(sorted(_wil))}" if _wil else
                   "Region (kolom J) distributor ini tidak ditemukan di sheet Distributor Mapping, jadi Similarity tidak dibatasi per Region.")
    tempat_ringkasan = st.empty()

    n_sudah = len(semua) - len(baris_tampil)
    if n_sudah and baris_tampil and distributor:
        st.success(f"{n_sudah} outlet sudah dikonfirmasi, {len(baris_tampil)} tersisa.")

    _ingat_scroll_tabel()
    with st.container(key="kartu_spv"):
        st.markdown(komponen.html_catatan_spv(), unsafe_allow_html=True)
        if not baris_tampil:
            st.info(f"Tidak ada data outlet NOO untuk {distributor}." if distributor
                    else "Tidak ada data outlet NOO untuk ditampilkan.")
        else:
          # Tahap 1: pilih NOO / Existing untuk semua baris (ringan, dropdown Store ID belum dimuat).
          # Tahap 2: tombol ini memuat dropdown Store ID untuk baris Existing sekaligus (satu kali muat, bukan tiap pilihan).
          sid_aktif = ss.setdefault("spv_sid_aktif", set())
          # Dropdown di tiap baris hanya me-render ulang barisnya sendiri, jadi tombol di bawah SELALU tampil dan
          # menghitung barisnya saat diklik (bukan saat halaman digambar).
          kunci_halaman = tuple(_kid(b) for b in baris_halaman)
          kandidat_isi = tuple((_kid(b), str(b.get("similarity_kode", "")).strip(), b["distributor"],
                                tuple(b.get("region_noo") or ())) for b in baris_halaman)
          def _muat_sid_halaman(kunci=kunci_halaman):
              sid_aktif.update(k for k in kunci if ss.get(f"spv_jenis_{k}") == "Existing")
          with st.container(key="tabel_spv_scroll"):
            # Tombol aksi tepat di atas kolomnya: Auto-fill di atas "NOO / Existing", Load di atas "Store ID (Validation)".
            aksi = st.columns(LEBAR_KOLOM_SPV)
            aksi[IDX_JENIS].button(":material/auto_fix_high: Auto-fill", key="spv_isi_otomatis",
                                   on_click=_isi_store_id_otomatis, args=(kandidat_isi,), width="stretch",
                                   help="Isi Store ID otomatis dari rekomendasi Similarity (Code) untuk baris Existing.")
            aksi[IDX_STORE_ID].button(":material/manage_search: Load Store ID", key="spv_muat_sid", type="primary",
                                      width="stretch", on_click=_muat_sid_halaman,
                                      help="Muat dropdown Store ID untuk baris Existing.")
            kepala = st.columns(LEBAR_KOLOM_SPV)
            for kolom, (teks, wajib) in zip(kepala,[
                ("No.",False),("Customer Store Code",False),("Distributor",False),("Region",False),("Brand",False),
                ("Store Name",False),("Store Address",False),("City",False),("Similarity (Name)",False),
                ("Similarity (Distributor)",False),("Similarity (Code)",False),("Similarity (Address)",False),("Similarity (City)",False),("Similarity (Region)",False),("NOO / Existing",True),
                ("Store ID (Validation)",False),("Remarks",False)]):
                kolom.markdown(komponen.html_kepala_kolom(teks, wajib, "kepala-sim" if teks.startswith("Similarity") else ""),
                               unsafe_allow_html=True)

            for b in baris_halaman:
                _baris_spv(b)

            f_info, f_prev, f_hal, f_next = st.columns([8, 1.2, 1.2, 1.2], gap="xxsmall", vertical_alignment="center")
            f_info.markdown(f'<div class="teks-showing">Showing {_awal + 1} – {_awal + len(baris_halaman)} of {len(baris_tampil)}</div>',
                            unsafe_allow_html=True)
            f_prev.button(":material/chevron_left: Prev", key="spv_hal_prev", width="stretch", disabled=ss["spv_halaman"] <= 1,
                          on_click=lambda: ss.update(spv_halaman=ss["spv_halaman"] - 1))
            f_hal.markdown(f'<div class="teks-showing" style="text-align:center">Page {ss["spv_halaman"]} / {n_hal}</div>',
                           unsafe_allow_html=True)
            f_next.button("Next :material/chevron_right:", key="spv_hal_next", width="stretch", disabled=ss["spv_halaman"] >= n_hal,
                          on_click=lambda: ss.update(spv_halaman=ss["spv_halaman"] + 1))

    total      = len(semua)
    n_noo      = sum(b["jenis_outlet"] == "NOO" for b in semua)
    n_existing = sum(b["jenis_outlet"] == "Existing" for b in semua)
    n_belum    = sum(b["jenis_outlet"] not in OPSI_JENIS_SPV for b in semua)
    n_kurang_id= sum(_masalah_baris_spv(b)["store_id"] for b in semua)
    n_lengkap  = sum(not any(_masalah_baris_spv(b).values()) for b in semua)
    tempat_ringkasan.markdown(
        komponen.html_ringkasan_spv(total,n_lengkap,n_noo,n_existing,n_belum,n_kurang_id)
        + _css_status_spv(baris_halaman, ss.spv_tampil_error),   # cadangan; aturan per baris di atas yang utama
        unsafe_allow_html=True)

    n_bermasalah = sum(any(_masalah_baris_spv(b).values()) for b in baris_tampil)
    if ss.spv_tampil_error and n_bermasalah:
        st.error(f"{n_bermasalah} outlet belum lengkap, mohon isi semua kolom wajib.")
    st.markdown('<hr class="pemisah-tipis">', unsafe_allow_html=True)
    c_kembali,_,c_draft,c_submit = st.columns([1.2,5.2,1.5,1.9], gap="xxsmall")
    if c_kembali.button("← Kembali", key="spv_kembali"):
        tuju_halaman(kembali_ke); st.rerun()
    if c_draft.button(":material/save: Save as Draft", key="spv_draft", disabled=not semua, width="stretch"):
        with st.spinner("Menyimpan draft..."):
            time.sleep(0.7)
        catat_riwayat("SPV - Save as Draft", f"{len(semua)} rows", distributor=distributor)
        ss.pesan_toast = "Draft SPV Confirmation tersimpan"
        st.rerun()
    if c_submit.button(":material/send: Submit Confirmation", type="primary", key="spv_submit", disabled=not baris_tampil, width="stretch"):
        # Submit SEBAGIAN: hanya baris yang sudah lengkap (NOO, atau Existing + Store ID) yang dikirim dan hilang dari
        # daftar (masuk ke Store Validation). Baris yang belum dipilih / Existing tanpa Store ID tetap tinggal.
        baris_siap = [b for b in baris_tampil if not any(_masalah_baris_spv(b).values())]
        if not baris_siap:
            ss.spv_tampil_error = True; st.rerun()
        n_tertinggal = len(baris_tampil) - len(baris_siap)
        with st.spinner("Mengirim konfirmasi..."):
            berhasil, gagal = simpan_konfirmasi_spv(baris_siap)
            if berhasil:
                ambil_raw_noo.clear()          # paksa reload supaya Store Validation lihat data terbaru
                ss.sim_tanda = None; ss.sim_hasil = {}
        ss.spv_tampil_error = False
        n_noo_kirim = sum(b["jenis_outlet"] == "NOO" for b in baris_siap)
        n_exi_kirim = sum(b["jenis_outlet"] == "Existing" for b in baris_siap)
        catat_riwayat("SPV - Submit Confirmation",
                      f"{berhasil} rows (NOO {n_noo_kirim}, Existing {n_exi_kirim})"
                      + (f", failed: {len(gagal)}" if gagal else ""),
                      distributor=distributor)
        if gagal:
            ss.pesan_toast      = f"Terkirim {berhasil} baris. Gagal: {', '.join(gagal)}"
            ss.pesan_toast_icon = ":material/warning:"
        else:
            ss.pesan_toast = (f"SPV Confirmation berhasil di-submit — {berhasil} baris"
                              + (f" | {n_tertinggal} baris belum lengkap, tetap ada di daftar" if n_tertinggal else ""))
        if berhasil:
            minta_feedback()
        st.rerun()

# ═════════════════════════════════════════════════════════════════════════════
# HISTORY (NOO yang sudah disubmit, per bulan)
# ═════════════════════════════════════════════════════════════════════════════
@swr_cache(ttl=60)
def ambil_history_noo() -> pd.DataFrame:
    import requests
    rows, start, step = [], 0, 1000
    while True:
        r = requests.get(
            f"{_shared.SUPABASE_URL}/rest/v1/{TABLE_SUBMIT_NOO}",
            headers={**_shared._SB_HEADERS, "Prefer": "", "Range-Unit": "items",
                     "Range": f"{start}-{start+step-1}"},
            params={"select": "*", "order": "created_at.desc"}, timeout=20)
        if r.status_code == 416:
            break
        r.raise_for_status()
        batch = r.json()
        rows += batch
        if len(batch) < step:
            break
        start += step
    return pd.DataFrame(rows)

@swr_cache(ttl=60)
def ambil_history_sku() -> pd.DataFrame:
    import requests
    rows, start, step = [], 0, 1000
    while True:
        r = requests.get(
            f"{_shared.SUPABASE_URL}/rest/v1/{_shared.TABLE_SKU_MAPPING}",
            headers={**_shared._SB_HEADERS, "Prefer": "", "Range-Unit": "items",
                     "Range": f"{start}-{start+step-1}"},
            params={"select": "*", "order": "created_at.desc"}, timeout=20)
        if r.status_code == 416:
            break
        r.raise_for_status()
        batch = r.json()
        rows += batch
        if len(batch) < step:
            break
        start += step
    return pd.DataFrame(rows)

def _history_sku():
    ss = st.session_state
    try:
        df = ambil_history_sku()
    except Exception as e:
        st.error(f"Gagal memuat riwayat SKU Mapping: {e}"); return
    if df.empty:
        st.info("Belum ada data SKU Mapping."); return

    # akun distributor hanya melihat SKU Mapping milik COMPANY CODE-nya (username = kode, mis. DST217).
    # SKU Mapping berbasis Company Code: customer_code = "17"/"12" + company code, jadi dicocokkan lewat kode, bukan nama distributor.
    kunci_distri = distributor_terkunci(ss.get("user"))
    if kunci_distri is not None:
        kode_user = str((ss.get("user") or {}).get("username", "")).strip().upper()
        kandidat = {kode_user} if kode_user else set()
        try:   # company code kolom G sheet Distributor Mapping (mis. SPL, tanpa awalan 12/17)
            cc_user = str((_shared.muat_distri_code_map().get(kode_user) or {}).get("company_code", "")).strip().upper()
            if cc_user:
                kandidat.add(cc_user)
        except Exception:
            pass
        try:   # cadangan: kode dari nama distributor
            raw = muat_distri_customer_code_raw().get(kunci_distri, "") if kunci_distri else ""
            sisa = re.sub(r"^\s*\d+\s*/\s*", "", raw) if re.match(r"^\s*\d+\s*/", raw) else re.sub(r"^(12|17)", "", raw)
            if sisa.strip():
                kandidat.add(sisa.strip().upper())
        except Exception:
            pass
        if "customer_code" in df.columns and kandidat:
            cocok = cocok_company_code(df["customer_code"], kandidat)
            try:   # cadangan: nama perusahaan (kolom A sheet) = customer_name. Menangkap data yang tersimpan dengan company
                   # code lama / salah ketik (mis. tersimpan 12SS padahal kode di sheet sekarang SSM)
                nm = re.sub(r"\s+", " ", str(_shared.muat_distri_customer_name().get(kunci_distri, ""))).strip().upper()
                if nm and "customer_name" in df.columns:
                    cocok |= df["customer_name"].fillna("").astype(str).map(lambda v: re.sub(r"\s+", " ", v).strip().upper()) == nm
            except Exception:
                pass
            df = df[cocok]
        else:
            df = df.iloc[0:0]
        st.caption(f"Showing data for company code {kode_user or '-'}")

    out = pd.DataFrame(index=df.index)
    waktu = (pd.to_datetime(df["created_at"], errors="coerce", utc=True, format="ISO8601").dt.tz_convert(ZONA_WAKTU)
             if "created_at" in df.columns else pd.Series(pd.NaT, index=df.index))
    out["Month"]        = waktu.dt.strftime("%Y-%m").fillna("-")
    out["Submitted At"] = waktu.dt.strftime("%Y-%m-%d %H:%M").fillna("-")
    for label, kol in SKU_KOLOM_DB.items():
        if label in ("Product Chinese Short Name", "Product English Name", "Specification", "Barcode", "Description"):
            continue
        out[label] = df[kol].fillna("").astype(str) if kol in df.columns else ""
    # Tagging SKU Mapping: Done / Not Yet (kosong dianggap Not Yet)
    k_tagging = next((c for c in df.columns if str(c).strip().lower() == "tagging"), None)
    out["Tagging"] = (df[k_tagging].fillna("").astype(str).str.strip().replace("", "Not Yet") if k_tagging else "Not Yet")

    f1, f2, f3 = st.columns([1.2, 2.4, 0.9], vertical_alignment="bottom")
    bulan = ["All months"] + sorted([m for m in out["Month"].unique() if m != "-"], reverse=True)
    pilih_bulan = f1.selectbox("Month", bulan, key="hist_sku_bulan")
    cari = f2.text_input("Customer Code / Product / Customer Product Code", key="hist_sku_cari",
                         placeholder="Type a Customer Code, Product or Customer Product Code...")
    if f3.button(":material/refresh: Refresh", key="hist_sku_refresh", width="stretch"):
        ambil_history_sku.clear(); st.rerun()

    mask_cc = _filter_company_customer(out, "Customer Code", "Customer Name", "hist_sku")
    tampil = out[mask_cc]
    if pilih_bulan != "All months":
        tampil = tampil[tampil["Month"] == pilih_bulan]
    if cari.strip():
        q = cari.strip().upper()
        tampil = tampil[tampil["Customer Code"].str.upper().str.contains(q, regex=False)
                        | tampil["Product"].str.upper().str.contains(q, regex=False)
                        | tampil["Customer Product Code"].str.upper().str.contains(q, regex=False)]

    ringkas = (out.groupby("Month").size().rename("Submitted").reset_index().sort_values("Month", ascending=False))
    with st.expander(":material/calendar_month: Submissions per month", expanded=False):
        st.dataframe(ringkas, hide_index=True, width="stretch")
    st.markdown(f'<div class="teks-showing">Showing {len(tampil):,} of {len(out):,} records</div>', unsafe_allow_html=True)
    if tampil.empty:
        st.info("Tidak ada data yang cocok dengan filter."); return
    warna_tag = {"Done": "background-color:#dcfce7;color:#166534;font-weight:600",
                 "Not Yet": "background-color:#fee2e2;color:#b91c1c;font-weight:600"}
    tabel_sku = tampil.drop(columns=["Month"])
    st.dataframe(tabel_sku.style.map(lambda v: warna_tag.get(v, ""), subset=["Tagging"]), hide_index=True, width="stretch",
                 height=min(len(tampil) * 35 + 38, 560))

def _filter_company_customer(out: pd.DataFrame, kolom: str, kolom_distri: str, key: str) -> pd.Series:
    """Dua selectbox berjenjang Distributor > Customer Code; mengembalikan mask baris yang lolos."""
    kode = out[kolom].fillna("").astype(str).str.strip()
    cc   = out[kolom_distri].fillna("").astype(str).str.strip()
    m = pd.Series(True, index=out.index)
    # Filter Region (kolom J sheet Distributor Mapping) hanya untuk akun yang melihat banyak distributor (RSA / BD Support)
    if distributor_terkunci(st.session_state.get("user")) is None:
        c0, c1, c2 = st.columns([0.9, 2.6, 1.2])
        reg_map = {d: _shared.region_grup(d) for d in cc.unique() if d}
        sem_r = "All regions"
        pilih_r = c0.selectbox("Region", [sem_r] + sorted({r for r in reg_map.values() if r}), key=f"{key}_region")
        if pilih_r != sem_r:
            m &= cc.map(lambda d: reg_map.get(d, "")) == pilih_r
        distri_opsi = sorted(x for x in cc[m].unique() if x)
    else:
        c1, c2 = st.columns([2.2, 1])
        distri_opsi = sorted(x for x in cc.unique() if x)
    sem_cc = "All distributors"
    pilih_cc = c1.selectbox("Distributor", [sem_cc] + distri_opsi, key=f"{key}_distri")
    if pilih_cc != sem_cc:
        m &= cc == pilih_cc
    sem_k = "All customer codes"
    pilih_k = c2.selectbox("Customer Code", [sem_k] + sorted(k for k in kode[m].unique() if k), key=f"{key}_kode")
    if pilih_k != sem_k:
        m &= kode == pilih_k
    return m

def halaman_history():
    st.markdown(komponen.html_breadcrumb("History"), unsafe_allow_html=True)
    st.markdown(komponen.html_header("History", "Data that has been submitted, month by month.", ":material/history:"),
                unsafe_allow_html=True)
    tab = st.segmented_control("History type", ["NOO", "SKU Mapping"], default="NOO",
                               key="hist_tab", label_visibility="collapsed") or "NOO"
    if tab == "SKU Mapping":
        _history_sku()
    else:
        _history_noo()

def _history_noo():
    ss = st.session_state
    try:
        df = ambil_history_noo()
    except Exception as e:
        st.error(f"Gagal memuat riwayat: {e}"); return
    if df.empty:
        st.info("Belum ada data yang di-submit."); return

    norm = lambda x: re.sub(r"[^a-z0-9]", "", str(x).lower())
    peta = {norm(c): c for c in df.columns}
    ambil = lambda *nama: next((peta[norm(n)] for n in nama if norm(n) in peta), None)
    k_waktu, k_kode, k_sid = ambil("created_at"), ambil("Customer Store Code"), ambil("Store ID")
    k_nama, k_city, k_tag = ambil("Store Name"), ambil("City"), ambil("tagging")
    k_distri = ambil("Group Name", "Customer Store Name")

    # akun distributor hanya melihat data distributornya sendiri
    kunci_distri = distributor_terkunci(ss.get("user"))
    if kunci_distri is not None:
        nk = lambda v: re.sub(r"\s+", " ", str(v or "")).strip().upper()
        # Baris milik KODE akun ini: cocok bila salah satu benar -> Customer Branch Code = kode akun, Customer Store Code
        # berawalan kode akun, atau nama distributornya = distributor kode ini (1 distributor = 1 kode, jadi tidak tumpang tindih)
        kode_user = str((ss.get("user") or {}).get("username", "")).strip().upper()
        k_branch = ambil("Customer Branch Code")
        cocok = pd.Series(False, index=df.index)
        if kode_user:
            if k_branch:
                cocok |= df[k_branch].fillna("").astype(str).str.strip().str.upper() == kode_user
            if k_kode:
                cocok |= df[k_kode].fillna("").astype(str).str.strip().str.upper().str.startswith(kode_user)
            # Company code (kolom G sheet Distributor Mapping, mis. SPL; dipakai bersama oleh DST215/216/217):
            # baris tampil bila kolom Customer Code (juga Customer Store Code) MENGANDUNG company code akun ini
            kand_cc = set()
            try:
                c0 = str((_shared.muat_distri_code_map().get(kode_user) or {}).get("company_code", "")).strip().upper()
                if c0:
                    kand_cc.add(c0)
            except Exception:
                pass
            try:   # cadangan: dari nama distributor (kolom G, tanpa awalan 12/17)
                raw = _shared.muat_distri_customer_code_raw().get(kunci_distri, "") if kunci_distri else ""
                raw = re.sub(r"^\s*\d+\s*/\s*", "", raw) if re.match(r"^\s*\d+\s*/", raw) else re.sub(r"^(12|17)", "", raw)
                if raw.strip():
                    kand_cc.add(raw.strip().upper())
            except Exception:
                pass
            k_cc = ambil("Customer Code")
            if k_cc and kand_cc:
                cocok |= cocok_company_code(df[k_cc], kand_cc)
            if k_distri and kunci_distri:
                cocok |= df[k_distri].map(nk) == nk(kunci_distri)
        df = df[cocok]
        st.caption(f"Showing data for code {kode_user or '-'} · distributor: {kunci_distri or '-'}")

    out = pd.DataFrame(index=df.index)
    if k_waktu:
        waktu = pd.to_datetime(df[k_waktu], errors="coerce", utc=True, format="ISO8601").dt.tz_convert(ZONA_WAKTU)
        out["Month"] = waktu.dt.strftime("%Y-%m").fillna("-")
        out["Submitted At"] = waktu.dt.strftime("%Y-%m-%d %H:%M").fillna("-")
    else:
        out["Month"] = "-"; out["Submitted At"] = "-"
    out["Customer Store Code"] = df[k_kode].fillna("").astype(str) if k_kode else ""
    out["Store ID"]            = df[k_sid].fillna("").astype(str) if k_sid else ""
    out["Store Name"]          = df[k_nama].fillna("").astype(str) if k_nama else ""
    out["Distributor"]         = df[k_distri].fillna("").astype(str) if k_distri else ""
    out["City"]                = df[k_city].fillna("").astype(str) if k_city else ""
    out["Status"]              = df[k_tag].fillna("").astype(str) if k_tag else ""
    k_cc_f = ambil("Customer Code")
    out["_Customer Code"]      = df[k_cc_f].fillna("").astype(str) if k_cc_f else ""

    # label status yang ditampilkan (mis. "Sedang Direview"); dipakai juga sebagai isi dropdown filter Status
    label_status = _shared.LABEL_HISTORY      # pemetaan status -> label ada di shared.py (LABEL_HISTORY)
    out["_StatusLabel"] = out["Status"].map(lambda s: label_status.get(str(s).strip(), str(s).strip()))
    f1, f2, f3, f4 = st.columns([1.2, 2.2, 1.2, 0.9], vertical_alignment="bottom")
    bulan = ["All months"] + sorted([m for m in out["Month"].unique() if m != "-"], reverse=True)
    pilih_bulan = f1.selectbox("Month", bulan, key="hist_bulan")
    cari = f2.text_input("Store Code / Store ID / Store Name", key="hist_cari",
                         placeholder="Type a Customer Store Code, Store ID or Store Name...")
    opsi_status = ["All statuses"] + sorted({x for x in out["_StatusLabel"] if x})
    if st.session_state.get("hist_status") not in opsi_status:
        st.session_state["hist_status"] = "All statuses"
    pilih_status = f3.selectbox("Status", opsi_status, key="hist_status")
    if f4.button(":material/refresh: Refresh", key="hist_refresh", width="stretch"):
        ambil_history_noo.clear(); st.rerun()

    mask_cc = _filter_company_customer(out, "_Customer Code", "Distributor", "hist_noo")
    tampil = out[mask_cc]
    if pilih_bulan != "All months":
        tampil = tampil[tampil["Month"] == pilih_bulan]
    if pilih_status != "All statuses":
        tampil = tampil[tampil["_StatusLabel"] == pilih_status]
    if cari.strip():
        q = cari.strip().upper()
        tampil = tampil[tampil["Customer Store Code"].str.upper().str.contains(q, regex=False)
                        | tampil["Store ID"].str.upper().str.contains(q, regex=False)
                        | tampil["Store Name"].str.upper().str.contains(q, regex=False)]

    ringkas = (out.groupby("Month").size().rename("Submitted").reset_index()
               .sort_values("Month", ascending=False))
    with st.expander(":material/calendar_month: Submissions per month", expanded=False):
        st.dataframe(ringkas, hide_index=True, width="stretch")
    st.markdown(f'<div class="teks-showing">Showing {len(tampil):,} of {len(out):,} records</div>',
                unsafe_allow_html=True)
    if tampil.empty:
        st.info("Tidak ada data yang cocok dengan filter."); return
    # label status ramah-pengguna + conditional formatting
    warna_status = _shared.WARNA_HISTORY
    tabel = tampil.drop(columns=["Month", "_Customer Code", "_StatusLabel"]).copy()
    tabel["Status"] = tabel["Status"].map(lambda s: label_status.get(s.strip(), s))
    st.dataframe(tabel.style.map(lambda v: warna_status.get(v, ""), subset=["Status"]),
                 hide_index=True, width="stretch",
                 height=min(len(tabel) * 35 + 38, 560))

# ═════════════════════════════════════════════════════════════════════════════
# MAIN
# ═════════════════════════════════════════════════════════════════════════════

def cari_duplikat_noo_per_brand(df: pd.DataFrame):
    """Cek duplikat Customer Store Code PER BRAND (Customer Code 12 = G2G, 17 = NXP/BB): toko yang sama di brand
    berbeda bukan duplikat. Return (set indeks baris duplikat, set kode gagal dicek, daftar label untuk pesan)."""
    kode = df["Customer Store Code"].astype(str).str.strip()
    brand = df["Customer Code"].astype(str).str.strip().str[:2]
    dup_idx, gagal, dup_sb = set(), set(), set()
    id_sb = {}          # {indeks baris: Store ID yang sudah tersimpan di Supabase (brand sama)}
    # 1) Supabase INPUT_NOO: kode sama DAN brand sama
    for kd in sorted({k for k in kode if k}):
        try:
            r = requests.get(f"{_shared.SUPABASE_URL}/rest/v1/{TABLE_SUBMIT_NOO}",
                             headers={**_shared._SB_HEADERS, "Prefer": ""},
                             params={"select": '"Customer Store Code","Customer Code","Store ID"',
                                     "Customer Store Code": f"ilike.{kd}", "limit": 100}, timeout=10)
            if not r.ok:
                gagal.add(kd); continue
            baris_sb = r.json()
        except Exception:
            gagal.add(kd); continue
        _brand_x = lambda x: str(x.get("Customer Code") or "").strip()[:2]
        for i in df.index[kode == kd]:
            # Baris relevan: brand yang sama (data lama tanpa Customer Code dianggap bentrok). Untuk NXP/BB (17) record G2G (12)
            # dengan kode yang sama juga relevan: itu toko yang sama, dan Store ID-nya dipakai sebagai Store ID Existing.
            boleh = ("12", "17", "") if brand[i] == "17" else (brand[i], "")
            relevan = [x for x in baris_sb if _brand_x(x) in boleh]
            if relevan:
                dup_sb.add(i)
                for x in sorted(relevan, key=lambda x: _brand_x(x) != "12"):      # record G2G didahulukan
                    sid = str(x.get("Store ID") or "").strip()
                    if sid and sid != "-":                                        # yang kosong / "-" (belum digenerate) dilewati
                        id_sb[i] = sid; break
    # 1b) Dalam batch yang sama: baris NXP/BB (17) yang kodenya sama dengan baris G2G (12) di batch ini. Baris G2G belum
    # masuk Supabase saat pengecekan, jadi tidak terdeteksi di langkah 1 -> tetap dianggap Existing (Store ID belum ada).
    kode_g2g_batch = {kode[i].upper() for i in df.index if brand[i] == "12" and kode[i]}
    for i in df.index:
        if brand[i] == "17" and kode[i] and kode[i].upper() in kode_g2g_batch:
            dup_sb.add(i)
    # 2) Master basis BigQuery, kolom referensi G2G ID (reference_id_g2g), untuk SEMUA brand (G2G dan NXP/BB).
    dup_master, id_master = set(), {}
    semua_kode = [kode[i] for i in df.index if kode[i]]
    if semua_kode:
        peta_master, g_bq = _shared.bq_cari_id_master(semua_kode)       # {KODE: cust_id}
        gagal |= g_bq
        dup_master = {i for i in df.index if kode[i].upper() in peta_master}
        id_master = {i: peta_master[kode[i].upper()] for i in dup_master}
    # Aturan: duplikat (di Supabase ATAU master basis) pada brand NXP/BB (17) TETAP dikirim, tapi sebagai Existing + Remark
    # (ada_master). Brand lain (G2G dll) yang duplikat DITOLAK (dup_idx).
    semua_dup = dup_sb | dup_master
    # ada_master = {indeks baris: (teks Remark, Store ID)}. Ada di master basis -> remark master + cust_id master;
    # hanya ada di Supabase -> remark INPUT_NOO + Store ID yang sudah tersimpan di Supabase (kalau ada).
    ada_master = {}
    for i in semua_dup:
        if brand[i] != "17":
            continue
        remark_i = _shared.REMARK_DI_MASTER if i in dup_master else _shared.REMARK_DI_INPUT_NOO
        sid_i = (id_master.get(i) or id_sb.get(i, "")) if i in dup_master else id_sb.get(i, "")
        if not sid_i:      # Existing harus punya Store ID: belum ada (record G2G-nya belum digenerate) -> beri catatan untuk BD
            remark_i += _shared.REMARK_GENERATE_DULU
        ada_master[i] = (remark_i, sid_i)
    dup_idx = semua_dup - set(ada_master)
    label = sorted({f"{kode[i]} ({'G2G' if brand[i] == '12' else 'NXP/BB' if brand[i] == '17' else brand[i]})" for i in dup_idx})
    return dup_idx, gagal, label, ada_master


def cek_status_noo(df: pd.DataFrame) -> pd.DataFrame:
    """Cek per baris (tanpa submit): apakah Customer Store Code sudah pernah masuk INPUT_NOO (Supabase, brand sama;
    NXP/BB juga memeriksa record G2G) dan/atau sudah ada di master basis BigQuery (reference_id_g2g)."""
    kode  = df["Customer Store Code"].astype(str).str.strip().reset_index(drop=True)
    brand = (df["Customer Code"].astype(str).str.strip().str[:2].reset_index(drop=True)
             if "Customer Code" in df.columns else pd.Series([""] * len(df)))
    nama  = (df["Store Name"].astype(str).reset_index(drop=True) if "Store Name" in df.columns
             else pd.Series([""] * len(df)))
    peta_master, g_bq = _shared.bq_cari_id_master([k for k in kode if k])
    cache_sb, gagal_sb = {}, set()
    hasil = []
    for i in range(len(kode)):
        kd = kode[i]
        if not kd:
            hasil.append(("Empty code", "", "")); continue
        if kd not in cache_sb:
            try:
                r = requests.get(f"{_shared.SUPABASE_URL}/rest/v1/{TABLE_SUBMIT_NOO}",
                                 headers={**_shared._SB_HEADERS, "Prefer": ""},
                                 params={"select": '"Customer Store Code","Customer Code","Store ID"',
                                         "Customer Store Code": f"ilike.{kd}", "limit": 100}, timeout=10)
                cache_sb[kd] = r.json() if r.ok else None
            except Exception:
                cache_sb[kd] = None
        baris_sb = cache_sb[kd]
        if baris_sb is None:
            gagal_sb.add(kd)
        bx = lambda x: str(x.get("Customer Code") or "").strip()[:2]
        boleh = ("12", "17", "") if brand[i] == "17" else (brand[i], "")
        relevan = [x for x in (baris_sb or []) if bx(x) in boleh]
        sid_sb = next((str(x.get("Store ID") or "").strip() for x in relevan
                       if str(x.get("Store ID") or "").strip() not in ("", "-")), "")
        id_m = peta_master.get(kd.upper(), "")
        if baris_sb is None and kd.upper() not in peta_master:
            status = "Check failed"
        elif id_m and relevan:
            status = "In INPUT_NOO + Master Basis"
        elif id_m:
            status = "In Master Basis"
        elif relevan:
            status = "Already submitted (INPUT_NOO)"
        else:
            status = "New"
        hasil.append((status, id_m or sid_sb, nama[i]))
    out = pd.DataFrame({
        "Customer Store Code": kode, "Store Name": [h[2] for h in hasil],
        "Brand": brand.map({"12": "G2G", "17": "NXP/BB"}).fillna("-"),
        "Status": [h[0] for h in hasil], "Store ID": [h[1] for h in hasil]})
    return out

def info_kode_di_master(data_bersih: pd.DataFrame, ada_master: set) -> str:
    """Tambahan teks notifikasi untuk baris yang kodenya sudah ada di master basis (terkirim sebagai Existing)."""
    kode = sorted(set(data_bersih.loc[data_bersih.index.isin(list(ada_master)), "Customer Store Code"].astype(str).str.strip()))
    return f" | Code already in master (submitted as Existing): {', '.join(kode)}" if kode else ""

def nama_pengguna(user: dict) -> str:
    uname = str(user.get("username", "")).strip()
    if user.get("tagging") in ("RSA", "BD SUPPORT"):
        return uname
    if user.get("tagging") == "Admin Distributor":
        return f"Admin - {uname.upper()}"
    if user.get("tagging") == "SPV":
        return f"SPV - {uname.upper()}"       # jejak: SPV dari kode distributor mana
    return uname or "Admin"
def main():
    st.set_page_config(page_title="NOO & SKU Submission", page_icon=":material/inventory_2:", layout="wide")
    # mulai memuat data berat di latar belakang selagi user masih di halaman login
    _shared.prewarm(ambil_master_toko, _master_ternormalisasi, _indeks_kode_master, ambil_raw_noo, ambil_history_noo)
    user = require_login("submission")
    _shared.PENGGUNA = nama_pengguna(user)
    inisialisasi_state()
    ss = st.session_state
    CSS_PATH = os.path.join(os.path.dirname(__file__), "style_app.css")
    try:
        with open(CSS_PATH, encoding="utf-8") as f:
            st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)
    except FileNotFoundError:
        st.error(f"CSS tidak ketemu di: {CSS_PATH}")
    _shared.pasang_dropdown_otomatis()      # lebar popup dropdown mengikuti opsi terpanjang (tidak terpotong)
    if ss.get("pesan_toast"):
        _shared.tampilkan_toast_warna(ss.pop("pesan_toast"), ss.pop("pesan_toast_icon", ":material/check_circle:"))
    if str(user.get("tagging") or "").strip().upper() == "RSA":
        try:
            from presence import render_presence      # avatar siapa saja yang sedang online (kanan atas), khusus akun RSA
            render_presence(user)
        except Exception:
            pass

    with st.sidebar:
        # Profil user (di atas judul): avatar inisial + kode/nama + badge peran berwarna
        _peran = {"SPV": ("SPV", "#7c3aed", "#ede9fe"), "RSA": ("RSA", "#0369a1", "#e0f2fe"),
                  "BD SUPPORT": ("BD Support", "#b45309", "#fef3c7"), "BD_SUPPORT": ("BD Support", "#b45309", "#fef3c7")}
        _tag = str(user.get("tagging", "")).strip()
        _lbl, _fg, _bg = _peran.get(_tag, ("Admin Distributor", "#166534", "#dcfce7"))
        _uname = str(user.get("username", "")).strip()
        _inisial = (re.sub(r"[^A-Za-z0-9]", "", _uname)[:2] or "U").upper()
        _distri = distributor_terkunci(user) or ""          # None (RSA/BD) atau kosong -> baris distributor tidak ditampilkan
        _baris_distri = (f'<div style="font-size:11px;color:#758299;margin-top:4px;line-height:1.35;'
                         f'word-break:break-word">{_distri}</div>') if _distri else ""
        st.markdown(
            f'<div style="font-family:inherit;display:flex;flex-direction:column;align-items:center;text-align:center;'
            f'padding:0 4px;margin:-48px 0 20px 0">'
            f'<div style="width:46px;height:46px;border-radius:50%;background:{_bg};color:{_fg};font-weight:700;'
            f'font-size:16px;display:flex;align-items:center;justify-content:center;margin-bottom:6px">{_inisial}</div>'
            f'<div style="font-weight:700;font-size:14px;color:#10213f;line-height:1.2">{_uname.upper() or "-"}</div>'
            f'<span style="display:inline-block;margin-top:4px;padding:0 8px;border-radius:999px;font-size:10px;'
            f'font-weight:600;background:{_bg};color:{_fg}">{_lbl}</span>{_baris_distri}</div>',
            unsafe_allow_html=True)
        st.markdown('<div class="brand"><span class="mi">inventory_2</span> NOO & SKU Submission</div>'
                    '<div class="brand-sub">Submit and confirm NOO data.</div>',
                    unsafe_allow_html=True)
        for label, ikon, kunci in NAVIGASI:
            if kunci == "spv" and not tampil_menu_spv(user):
                continue                      # Admin Distributor: tombol SPV Confirmation tidak ditampilkan
            nama_tombol = f"navaktif_{kunci}" if ss.halaman_aktif == kunci else f"nav_{kunci}"
            st.button(label, icon=ikon, key=nama_tombol, on_click=tuju_halaman,
                      args=(kunci,), width="stretch")
        st.markdown(f'<div class="status-update">Last updated: {ss.terakhir_update}</div>',
                    unsafe_allow_html=True)
        with st.container(key="logout"):
            if st.button(":material/logout: Log Out", width="stretch"):
                keluar()
                st.rerun()

    # Help & Support: teks biasa di kanan atas, klik -> dialog
    with st.container(key="help_kanan"):
        if st.button("Help & Support", key="btn_help_support"):
            dialog_help_support()
    # Tutorial: tombol kecil di sebelah Help & Support (kanan atas); membuka tutorial halaman yang sedang aktif
    with st.container(key="tutorial_kanan"):
        if st.button(":material/school: Tutorial", key="btn_tutorial", help="Step-by-step guide for this page"):
            buka_tutorial(ss.halaman_aktif)
    # Chat: balasan BD Support atas feedback user (bulatan merah = jumlah balasan baru)
    if str(user.get("tagging") or "").strip().upper() != "RSA":      # akun RSA: tombol Chat disembunyikan (menutupi avatar online)
        _n_chat = jumlah_baru(user)
        with st.container(key="chat_kanan"):
            if st.button(":material/chat: Chat", key="btn_chat_bd", help="Replies from BD Support to your feedback"):
                dialog_chat_user(user)
            if _n_chat:
                st.markdown(f'<span class="chat-badge">{_n_chat if _n_chat < 100 else "99+"}</span>', unsafe_allow_html=True)
    _is_rsa_user = str(user.get("tagging") or "").strip().upper() == "RSA"
    # pop-up Welcome: sekali per login (sesudah itu tutorial / feedback boleh muncul); akun RSA wajib memilih nama dulu
    tampil_welcome = (not ss.get("_welcome_done")) or (_is_rsa_user and not ss.get("rsa_nama"))
    if tampil_welcome:
        ss["_welcome_done"] = True
    else:
        picu_tutorial_otomatis(ss.halaman_aktif)      # semua user sekali saja: intro, lalu tutorial halaman yang dibuka (bisa Skip)
  # nama + peran + menu (Log Out ada di dalam menu ini)

    if ss.halaman_aktif == "spv" and not tampil_menu_spv(user):
        ss.halaman_aktif = "pengajuan"        # tidak punya akses (mis. halaman aktif sisa sesi lama)
    {"pengajuan": halaman_pengajuan_noo, "spv": halaman_konfirmasi_spv,
     "history": halaman_history}[ss.halaman_aktif]()

    if tampil_welcome:
        dialog_welcome(user, indo=True, pilih_rsa=_is_rsa_user)     # RSA: ada dropdown nama RSA (tampil di tooltip avatar online)
    elif ss.pop("_buka_help_dari_welcome", False):
        dialog_help_support()                 # dari tombol "Buka Help & Support" di pop-up Welcome
    elif ss.get("fb_wajib"):
        tampilkan_feedback_jika_diminta()     # popup bintang setelah submit NOO / SKU Mapping sukses
    else:
        tampilkan_tutorial_jika_aktif()       # hanya satu dialog per run: feedback didahulukan

if __name__ == "__main__":
    main()