import streamlit as st
import pandas as pd
import io
import zipfile
import re
import base64
import urllib.request
from pathlib import Path
import openpyxl
import numpy as np
from datetime import datetime
from openpyxl import Workbook
from openpyxl.styles import PatternFill, Font, Alignment, Side, Border
from openpyxl.utils.dataframe import dataframe_to_rows
from google.cloud import bigquery
from google.oauth2 import service_account
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer, Image
import os

BASE_DIR = os.path.dirname(__file__)

pdfmetrics.registerFont(TTFont('Trebuchet', os.path.join(BASE_DIR, 'trebuc.ttf')))
pdfmetrics.registerFont(TTFont('Trebuchet-Bold', os.path.join(BASE_DIR, 'trebucbd.ttf')))

try:
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    MATPLOTLIB_OK = True
except ImportError:
    MATPLOTLIB_OK = False

st.set_page_config(
    page_title="PO Simulator - G2G",
    layout="wide",
    page_icon='📁',
    initial_sidebar_state="expanded",
)

TEMPLATE_DRIVE_URL = "https://docs.google.com/spreadsheets/d/1_4SFn2_SvGm1on0EJkntYjC2cLvNZyDjX54zcQAWRtQ/edit?gid=0#gid=0"
TEMPLATE_PO_URL = "https://docs.google.com/spreadsheets/d/1_4SFn2_SvGm1on0EJkntYjC2cLvNZyDjX54zcQAWRtQ/edit?gid=0#gid=0"
BQ_DATASET = "rsa"
BQ_TABLE = "stock_analysis"


try:
    gcp_secrets = st.secrets["connections"]["bigquery"]
    private_key = gcp_secrets["private_key"].replace("\\n", "\n")
    _bq_credentials = service_account.Credentials.from_service_account_info({
        "type": gcp_secrets["type"],
        "project_id": gcp_secrets["project_id"],
        "private_key_id": gcp_secrets["private_key_id"],
        "private_key": private_key,
        "client_email": gcp_secrets["client_email"],
        "client_id": gcp_secrets["client_id"],
        "auth_uri": gcp_secrets["auth_uri"],
        "token_uri": gcp_secrets["token_uri"],
        "auth_provider_x509_cert_url": gcp_secrets["auth_provider_x509_cert_url"],
        "client_x509_cert_url": gcp_secrets["client_x509_cert_url"],
    })
    GCP_PROJECT_ID = st.secrets["bigquery"]["project"]
except Exception:
    GCP_CREDENTIALS_PATH = r"C:\Users\Shaltsa Nadya\Documents\try python\streamlit\skintific-data-warehouse-ea77119e2e7a.json"
    GCP_PROJECT_ID = "skintific-data-warehouse"
    _bq_credentials = service_account.Credentials.from_service_account_file(GCP_CREDENTIALS_PATH)

TEST_TABLE = "skintific-data-warehouse.gt_schema.po_supply_control_g2g"

@st.cache_resource(show_spinner=False)
def get_bq_client() -> bigquery.Client:
    return bigquery.Client(credentials=_bq_credentials, project=GCP_PROJECT_ID)


# ===== Supply Control (Section 8) =====
SUPPLY_CONTROL_STATUSES = ["STOP PO", "DISCONTINUED", "OOS"]
DATA_COLS = ["region", "distributor_name", "brand", "sku", "product_name",
             "status_supply", "po_qty", "current_woi", "allocation",
             "final_qty", "file_name", "record_time", "calendar_date"]


@st.cache_data(ttl=3600, show_spinner=False)
def get_distributor_region_map(distributor_names: tuple) -> dict:
    names = [d for d in distributor_names if d]
    if not names:
        return {}
    client = get_bq_client()
    table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ArrayQueryParameter("names", "STRING", [n.strip().upper() for n in names])]
    )
    query = f"""
    SELECT UPPER(TRIM(distributor)) AS DISTRIBUTOR, ANY_VALUE(UPPER(TRIM(region))) AS REGION
    FROM `{table_id}`
    WHERE UPPER(TRIM(distributor)) IN UNNEST(@names)
      AND region IS NOT NULL AND TRIM(region) != ''
    GROUP BY 1
    """
    try:
        df = client.query(query, job_config=job_config).to_dataframe()
    except Exception as e:
        st.error(f"Error fetching region map: {e}")
        return {}
    return df.set_index("DISTRIBUTOR")["REGION"].to_dict()


def _insert_supply_control(df: pd.DataFrame):
    client = get_bq_client()
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
    job = client.load_table_from_dataframe(df, TEST_TABLE, job_config=job_config)
    job.result()


@st.cache_data(ttl=3600, show_spinner=False)
def get_actual_so(distributor_code: str) -> pd.DataFrame:
    client = get_bq_client()
    query = f"""
        SELECT
            UPPER(TRIM(distributor_name)) AS distributor_name,
            UPPER(TRIM(sku))              AS sku,
            SUM(sell_out_qty)             AS actual_so_mtd
        FROM `skintific-data-warehouse.rsa.si_st_so_target_data_all`
    WHERE UPPER(TRIM(distributor_code)) = '{distributor_code.upper()}'
      AND DATE_TRUNC(calendar_date, MONTH) = DATE_TRUNC(CURRENT_DATE(), MONTH)
    GROUP BY 1, 2
    """
    try:
        return client.query(query).to_dataframe()
    except Exception as e:
        st.warning(f"⚠️ Gagal fetch actual SO ({distributor_code}): {e}")
        return pd.DataFrame(columns=["distributor_name", "sku", "actual_so_mtd"])


@st.cache_data(ttl=3600, show_spinner=False)
def get_actual_si(distributor_code: str) -> pd.DataFrame:
    client = get_bq_client()
    query = f"""
        SELECT
            UPPER(TRIM(distributor_name)) AS distributor_name,
            UPPER(TRIM(sku))              AS sku,
            SUM(sell_in_qty)              AS actual_si_mtd
        FROM `skintific-data-warehouse.rsa.si_st_so_target_data_all`
    WHERE UPPER(TRIM(distributor_code)) = '{distributor_code.upper()}'
      AND DATE_TRUNC(calendar_date, MONTH) = DATE_TRUNC(CURRENT_DATE(), MONTH)
    GROUP BY 1, 2
    """
    try:
        return client.query(query).to_dataframe()
    except Exception as e:
        st.warning(f"⚠️ Gagal fetch actual SI ({distributor_code}): {e}")
        return pd.DataFrame(columns=["distributor_name", "sku", "actual_si_mtd"])


def _filter_already_saved(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    client = get_bq_client()
    file_names = sorted(set(df["file_name"].dropna().astype(str)))
    if not file_names:
        return df
    file_str = ", ".join(["'" + f.replace("\\", "\\\\").replace("'", "\\'") + "'" for f in file_names])
    dates = sorted({pd.Timestamp(d).strftime("%Y-%m-%d") for d in df["calendar_date"].dropna()})
    if not dates:
        return df
    date_str = ", ".join([f"DATE '{d}'" for d in dates])
    query = f"""
        SELECT DISTINCT file_name, sku, po_qty, calendar_date
        FROM `{TEST_TABLE}`
        WHERE file_name IN ({file_str})
          AND calendar_date IN ({date_str})
    """
    try:
        existing = client.query(query).to_dataframe()
    except Exception as e:
        st.warning(f"⚠️ Gagal cek data existing (lanjut tanpa dedup check): {e}")
        return df
    if existing.empty:
        return df
    _to_date = lambda s: pd.to_datetime(s).dt.date
    existing_keys = set(zip(
        existing["file_name"].astype(str),
        existing["sku"].astype(str),
        existing["po_qty"].astype(int),
        _to_date(existing["calendar_date"]),
    ))
    key_series = list(zip(
        df["file_name"].astype(str),
        df["sku"].astype(str),
        df["po_qty"].astype(int),
        _to_date(df["calendar_date"]),
    ))
    mask = [k not in existing_keys for k in key_series]
    return df[mask]




@st.cache_data(ttl=21600, show_spinner=False)
def get_zero_price_skus() -> set:
    try:
        client = get_bq_client()
        query = "SELECT UPPER(sku) as sku FROM `skintific-data-warehouse.gt_schema.master_product` WHERE price_for_distri = 0 AND brand in ('G2G', 'BODIBREZE', 'NEXTPRIME')"
        rows = client.query(query).result()
        return {r.sku for r in rows if r.sku}
    except Exception:
        return set()
    


@st.cache_data(ttl=3600, show_spinner=False)
def fetch_customer_names() -> list:
    try:
        client = get_bq_client()
        table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"
        rows = client.query(f"SELECT DISTINCT distributor FROM `{table_id}` ORDER BY distributor").result()
        return [r.distributor for r in rows if r.distributor]
    except Exception as e:
        st.warning(f"⚠️ Gagal memuat daftar distributor: {e}")
        return []
#ADD MOQ MINIMUM
@st.cache_data(show_spinner=False)
def check_moq() -> pd.DataFrame:
    try:
        client = get_bq_client()
        query = f"select sku, product_name, case when inner_pcs IS NULL or inner_pcs = 0 OR LOWER(CAST(inner_pcs AS STRING)) LIKE '%inner%' then outer_pcs  else inner_pcs end as MOQ FROM `{GCP_PROJECT_ID}.gt_schema.master_product` WHERE brand in ('G2G', 'BODIBREZE', 'NEXTPRIME')"
        return client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error fetching MOQ data: {e}")
        return pd.DataFrame()
#----------------------------
CUSTOMER_NAMES = fetch_customer_names()

@st.cache_data(ttl=21600, show_spinner="Fetching SKU data from BigQuery...")
def get_sku_data(sku_list) -> pd.DataFrame:
    if not sku_list:
        return pd.DataFrame()
    client = get_bq_client()
    sku_list_str = ", ".join([f"'{sku}'" for sku in sku_list])
    query = f"SELECT sku, product_name, price_for_distri, dpp, brand FROM `{GCP_PROJECT_ID}.gt_schema.master_product` WHERE UPPER(sku) IN ({sku_list_str})"
    try:
        return client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error fetching SKU data: {e}")
        return pd.DataFrame()



# =====================================================================
# NPD ALLOCATION SKU FILTER  (<-- EDIT DI SINI KALAU SKU BERUBAH)
# ---------------------------------------------------------------------
# Daftar SKU yang dianggap NPD / punya allocation di bulan ini.
# Dipakai di 2 tempat (otomatis ikut berubah, tidak perlu edit query):
#   1. _get_npd_data_cached()    -> highlight biru NPD di Excel
#   2. get_national_alloc_total() -> hitung total alokasi nasional per SKU
#
# Cara ganti tiap bulan: ubah isi list di bawah (pakai huruf BESAR).
# Mau tampilkan SEMUA SKU di npd_allocation (tanpa filter)? -> set jadi [].
#
# CATATAN: hasil di-cache (6 jam untuk NPD, 1 jam untuk national alloc).
# Setelah ganti list, clear cache (menu Streamlit "Clear cache" / tekan C)
# atau restart app, supaya perubahan langsung terlihat.
# =====================================================================
NPD_ALLOC_SKUS = []   # periode: bulan ini


def _npd_sku_filter_sql(col: str = "sku") -> str:
    """Return potongan SQL 'AND UPPER(col) IN (...)' dari NPD_ALLOC_SKUS.
    Kalau list kosong -> string kosong (artinya tanpa filter SKU)."""
    if not NPD_ALLOC_SKUS:
        return ""
    skus = ", ".join(f"'{s.upper()}'" for s in NPD_ALLOC_SKUS)
    return f"AND UPPER({col}) IN ({skus})"


def _alloc_applies(sku_series: pd.Series) -> pd.Series:
    """True untuk SKU yang aturan allocation-nya boleh berlaku (= SKU di NPD_ALLOC_SKUS).

    Dipakai supaya remark 'Reject (Negative Allocation)' HANYA muncul untuk SKU NPD.
    SKU lain (mis. G2G-32500x) dianggap tidak punya allocation bulan ini, jadi nilai
    remaining_allocation_qty_region negatif di BQ-nya diabaikan.
    Kalau NPD_ALLOC_SKUS kosong ([]) -> berlaku untuk semua SKU (perilaku lama).
    """
    if not NPD_ALLOC_SKUS:
        return pd.Series(True, index=sku_series.index)
    return sku_series.astype(str).str.upper().isin([s.upper() for s in NPD_ALLOC_SKUS])


@st.cache_data(ttl=21600, show_spinner="Fetching NPD data from BigQuery...")
def _get_npd_data_cached() -> pd.DataFrame:
    client = get_bq_client()
    query = (
        f"SELECT calendar_date, region, sku "
        f"FROM `{GCP_PROJECT_ID}.gt_schema.npd_allocation` "
        f"WHERE calendar_date = DATE_TRUNC(CURRENT_DATE('Asia/Jakarta'), MONTH) "
        f"{_npd_sku_filter_sql('sku')}"
    )
    try:
        return client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error fetching NPD data: {e}")
        return pd.DataFrame()

def get_npd_data(sku_list=None) -> pd.DataFrame:
    return _get_npd_data_cached()


@st.cache_data(ttl=21600, show_spinner="Fetching suggestions from BigQuery...")
def get_distributor_suggestions(distributor_names, brand_name: str = "All") -> pd.DataFrame:
    if isinstance(distributor_names, str):
        distributor_names = [distributor_names]
    distributor_names = [d for d in distributor_names if d and d != "(Pilih Distributor)"]
    if not distributor_names:
        return pd.DataFrame()
    client = get_bq_client()
    table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"
    _brand_filter = f"AND UPPER(brand) = UPPER('{brand_name}')" if brand_name and brand_name != "All" else ""
    _dist_str = ", ".join([f"'{d.upper()}'" for d in distributor_names])
    _REJECT_APPROVAL = ["G2G-840","G2G-844","G2G-841","G2G-800","G2G-213","G2G-217","G2G-30701","G2G-30702","G2G-30703","G2G-30704","G2G-243"]
    _NO_TOL = ["G2G-2721","G2G-224","G2G-226","G2G-228","G2G-74"]
    _steve_str = ", ".join([f"'{s.upper()}'" for s in _REJECT_APPROVAL])
    _no_tol_str = ", ".join([f"'{s.upper()}'" for s in _NO_TOL])
    query = f"""
    SELECT UPPER(region) AS REGION, UPPER(distributor) AS DISTRIBUTOR, UPPER(sku) AS SKU,
        ROUND(current_woi_by_lm,2) AS CURRENT_WOI,
        buffer_plan_by_lm_qty_adj AS SUGGESTION_QTY,
        ROUND(SAFE_DIVIDE(COALESCE(total_stock,0)+COALESCE(buffer_plan_by_lm_qty_adj,0),NULLIF(avg_weekly_st_lm_qty,0)),2) AS WOI_AFTER_PO,
        remaining_allocation_qty_region AS REMAINING_ALLOCATION,
        CASE
            WHEN UPPER(sku) IN ({_steve_str}) AND remaining_allocation_qty_region > 0 THEN 'Reject by Steve'
            WHEN remaining_allocation_qty_region > 0 THEN 'Terdapat Alokasi'
            WHEN remaining_allocation_qty_region <= 0 THEN 'Alokasi Habis'
            ELSE NULL
        END AS STATUS_ALOKASI
    FROM `{table_id}`
    WHERE UPPER(distributor) IN ({_dist_str}) AND buffer_plan_by_lm_qty_adj > 0
    {_brand_filter} AND SKU NOT IN ({_no_tol_str})
    ORDER BY DISTRIBUTOR, SUGGESTION_QTY DESC
    """
    try:
        return client.query(query).to_dataframe()
    except Exception as e:
        st.error(f"Error fetching suggestions: {e}")
        return pd.DataFrame()


#===modifikasi ST dari Distri baru===== (INFO)
# Fungsi ini = get_stock_data ASLI (query BigQuery stock analysis), isinya TIDAK diubah.
# Namanya diganti jadi _get_stock_data_bq karena get_stock_data sekarang jadi wrapper di blok
# "modifikasi ST dari Distri baru" di bawah (yang menimpa avg_weekly_st_lm_qty utk distri tertentu, mis. KLATEN).
# Kalau modifikasi dihapus: ganti nama fungsi ini kembali jadi get_stock_data.
#===modifikasi ST dari Distri baru=====
@st.cache_data(ttl=21600, show_spinner="Fetching Stock Analysis from BigQuery...")
def _get_stock_data_bq(distributor_name: str, sku_list) -> pd.DataFrame:
    if not sku_list:
        return pd.DataFrame()
    client = get_bq_client()
    table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"
    sku_list_str = ", ".join([f"'{sku}'" for sku in sku_list])
    query = f"""
SELECT UPPER(region) AS region, UPPER(distributor) AS distributor,
    distributor_code, sku,
    assortment, supply_control_status_gt, total_stock,
    buffer_plan_by_lm_qty_adj, avg_weekly_st_lm_qty,
    buffer_plan_by_lm_val_adj, remaining_allocation_qty_region, woi_end_of_month_by_lm, woi_standard
    FROM `{table_id}`
    WHERE UPPER(distributor) = '{distributor_name}'
    AND (UPPER(sku) IN ({sku_list_str}) OR buffer_plan_by_lm_qty_adj > 0)
    """
    try:
        df = client.query(query).to_dataframe()
        # Supply control mengandung "Hold" diperlakukan sama dengan "Stop PO"
        if "supply_control_status_gt" in df.columns:
            _is_hold = df["supply_control_status_gt"].astype(str).str.contains("hold", case=False, na=False)
            df.loc[_is_hold, "supply_control_status_gt"] = "Stop PO"
        return df
    except Exception as e:
        st.error(f"Error fetching stock data: {e}")
        return pd.DataFrame()


#===modifikasi ST dari Distri baru===== START
# SATU-SATUNYA blok modifikasi
# jadi avg_weekly_st_lm_qty (kolom yang sama) -> WOI & Remark ikut berubah tanpa edit lain.
# Rumus: avg distri target = persentase brand x SUM(avg_weekly_st_lm_qty distri sumber) per SKU.
# Brand di luar brand_pct tidak diubah. Tambah/ganti distri lain: edit dict ini saja.
ST_FROM_OTHER_DISTRI = {
    "PT UNIRAMA DUTA NIAGA - KLATEN": {
        "sources": ["PT UNIRAMA DUTA NIAGA - SURAKARTA", "PT UNIRAMA DUTA NIAGA - YOGYAKARTA"],
        "brand_pct": {"G2G": 0.0675, "NEXTPRIME": 0.1519, "BODIBREZE": 0.0541},
    },
}

# Cara maintain
# 
# Untuk menambah distributor lain, cukup tambah satu entri di dict ST_FROM_OTHER_DISTRI: 
# >nama distributor target, distributor sumber, dan persentase brand.
# >Untuk menghapus modifikasi ini, hapus blok di antara dua penanda dan ganti nama _get_stock_data_bq kembali jadi get_stock_data.

def get_stock_data(distributor_name: str, sku_list) -> pd.DataFrame:
    # Wrapper: ambil data asli dulu. Distri yg TIDAK ada di ST_FROM_OTHER_DISTRI -> dikembalikan apa adanya.
    df = _get_stock_data_bq(distributor_name, sku_list)
    cfg =ST_FROM_OTHER_DISTRI.get(str(distributor_name).strip().upper())
    if not cfg or df.empty or "avg_weekly_st_lm_qty" not in df.columns:
        return df

    # Langkah 1: jumlahkan avg_weekly_st_lm_qty per SKU dari distri sumber (mis. SURAKARTA + YOGYAKARTA)
    src_sum = pd.Series(dtype=float)
    for src in cfg["sources"]:
        d = _get_stock_data_bq(src.strip().upper(), sku_list)
        if d.empty or "avg_weekly_st_lm_qty" not in d.columns:
            continue
        v = pd.to_numeric(d["avg_weekly_st_lm_qty"], errors="coerce").fillna(0)
        v.index = d["sku"].astype(str).str.strip().str.upper()
        src_sum = src_sum.add(v.groupby(level=0).sum(), fill_value=0)

    def _brand(sku):
        s = str(sku).strip().upper()
        return "NEXTPRIME" if s.startswith("N") else "BODIBREZE" if s.startswith("B") else "G2G" if s.startswith("G") else "LAINNYA"

    # Langkah 2 (INI YG MENIMPA AVG WEEKLY): avg distri target = persentase brand x total avg distri sumber.
    # Kolom 'avg_weekly_st_lm_qty' di-overwrite (kolom sama) -> otomatis dipakai WOI, Remark, dst.
    # Brand di luar brand_pct (pct NaN) tidak ditimpa. SKU tidak ada di distri sumber -> avg = 0.
    df = df.copy()
    skus = df["sku"].astype(str).str.strip().str.upper()
    pct = skus.map(_brand).map(cfg["brand_pct"])      # NaN = brand di luar tabel
    new_avg = skus.map(src_sum).fillna(0) * pct
    df.loc[pct.notna(), "avg_weekly_st_lm_qty"] = new_avg[pct.notna()]
    return df
#===modifikasi ST dari Distri baru===== END

TARGET_SO_SHEET_URL = "https://docs.google.com/spreadsheets/d/1VZLM_H3QJCvLdAYioXh2Ap1wykf85gMVVrzbMJFm4eE/edit?gid=1652651155#gid=1652651155"
TARGET_SO_DATA_TYPE = "SO" 
TARGET_SI_DATA_TYPE = "SI"  # CEK nilai data_type di sheet


@st.cache_data(ttl=3600, show_spinner=False)
def _load_target_so_raw() -> pd.DataFrame:
    csv_url, _ = gsheet_to_csv_url(TARGET_SO_SHEET_URL)
    if csv_url is None:
        st.error("Link Target SO tidak valid.")
        return pd.DataFrame()
    try:
        req = urllib.request.Request(csv_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
        df = pd.read_csv(io.BytesIO(raw), dtype=str)
        df.columns = [str(c).strip().lower() for c in df.columns]
        return df
    except Exception as e:
        st.error(f"Error fetching Target SO sheet: {e}")
        return pd.DataFrame()


def get_target_so(distributor_code: str, month: int, data_type: str = None, out_col: str = "target_so") -> pd.DataFrame:
    data_type = data_type or TARGET_SO_DATA_TYPE
    df = _load_target_so_raw()
    if df.empty:
        return pd.DataFrame(columns=["distributor_code", "sku", out_col])

    required_cols = {"distributor_code", "sku", "qty_target", "month", "data_type"}
    missing = required_cols - set(df.columns)
    if missing:
        st.error(f"Kolom berikut tidak ditemukan di sheet Target SO: {missing}. Kolom tersedia: {list(df.columns)}")
        return pd.DataFrame(columns=["distributor_code", "sku", out_col])

    df["distributor_code"] = df["distributor_code"].astype(str).str.strip().str.upper()
    df["sku"] = df["sku"].astype(str).str.strip().str.upper()
    df["data_type"] = df["data_type"].astype(str).str.strip().str.upper()
    df["month"] = pd.to_numeric(df["month"], errors="coerce")
    df["qty_target"] = pd.to_numeric(df["qty_target"], errors="coerce").fillna(0)

    filtered = df[
        (df["distributor_code"] == str(distributor_code).strip().upper())
        & (df["month"] == int(month))
        & (df["data_type"] == str(data_type).strip().upper())
    ].copy()

    if filtered.empty:
        return pd.DataFrame(columns=["distributor_code", "sku", out_col])

    result = (
        filtered.groupby(["distributor_code", "sku"], as_index=False)["qty_target"]
        .sum()
        .rename(columns={"qty_target": out_col})
    )
    return result


NEW_TARGET_SO_SHEET_URL = "https://docs.google.com/spreadsheets/d/1Eht-JBLumyloyfd1geyEt3IWwzuY6IV9iiuLiganiP8/edit?gid=2081208609#gid=2081208609"


@st.cache_data(ttl=3600, show_spinner=False)
def _load_new_target_so_raw() -> pd.DataFrame:
    # Header di row 2; kolom B = distributor, C = sku, H = target qty (posisi kolom)
    csv_url, _ = gsheet_to_csv_url(NEW_TARGET_SO_SHEET_URL)
    try:
        req = urllib.request.Request(csv_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
        df = pd.read_csv(io.BytesIO(raw), header=1, dtype=str)
        df = df.iloc[:, [1, 2, 7]].copy()
        df.columns = ["distributor_name", "sku", "qty_target"]
        df["distributor_name"] = df["distributor_name"].astype(str).str.replace("​", "", regex=False).str.strip().str.upper()
        df["sku"] = df["sku"].astype(str).str.replace("​", "", regex=False).str.strip().str.upper()
        df["qty_target"] = pd.to_numeric(df["qty_target"].astype(str).str.replace(",", "", regex=False), errors="coerce").fillna(0)
        return df
    except Exception as e:
        st.error(f"Error fetching Target SO sheet (baru): {e}")
        return pd.DataFrame(columns=["distributor_name", "sku", "qty_target"])


def get_target_so_new(distributor_name: str) -> pd.DataFrame:
    df = _load_new_target_so_raw()
    f = df[df["distributor_name"] == str(distributor_name).strip().upper()]
    if f.empty:
        return pd.DataFrame(columns=["distributor_code", "sku", "target_so"])
    r = f.groupby("sku", as_index=False)["qty_target"].sum().rename(columns={"qty_target": "target_so"})
    r["distributor_code"] = ""
    return r


def get_target_si(distributor_code: str, month: int) -> pd.DataFrame:
    return get_target_so(distributor_code, month, data_type=TARGET_SI_DATA_TYPE, out_col="target_si")

##################################--------LOGIC SO : QTY FINAL SUGGESTED
def apply_oos_sellout_logic(
    df: pd.DataFrame,
    target_df: pd.DataFrame,
    target_so_bottom_up: pd.DataFrame | None = None,
    actual_so_df: pd.DataFrame | None = None,   # <-- param baru
    target_si_df: pd.DataFrame | None = None,
    actual_si_df: pd.DataFrame | None = None,
) -> pd.DataFrame:

    # --- Target SO ---
    if target_df is not None and not target_df.empty:
        tmap = target_df.set_index("sku")["target_so"].to_dict()
        df["target_so"] = df["Customer SKU Code"].map(tmap)
    else:
        df["target_so"] = 0
    df["target_so"] = pd.to_numeric(df["target_so"], errors="coerce").fillna(0)

    # --- Actual SO MTD (baru): kurangi target_so dg actual yg sdh terjadi ---
    if actual_so_df is not None and not actual_so_df.empty:
        amap = actual_so_df.set_index("sku")["actual_so_mtd"].to_dict()
        df["actual_so_mtd"] = df["Customer SKU Code"].map(amap)
    else:
        df["actual_so_mtd"] = 0
    df["actual_so_mtd"] = pd.to_numeric(df["actual_so_mtd"], errors="coerce").fillna(0)

    # net_target = sisa target yg belum terpenuhi
    df["net_target_so"] = np.maximum(df["target_so"] - df["actual_so_mtd"], 0)

    # --- Target SI & Actual SI MTD (logika sama dengan SO) ---
    if target_si_df is not None and not target_si_df.empty:
        df["target_si"] = df["Customer SKU Code"].map(target_si_df.set_index("sku")["target_si"].to_dict())
    else:
        df["target_si"] = 0
    df["target_si"] = pd.to_numeric(df["target_si"], errors="coerce").fillna(0)

    if actual_si_df is not None and not actual_si_df.empty:
        df["actual_si_mtd"] = df["Customer SKU Code"].map(actual_si_df.set_index("sku")["actual_si_mtd"].to_dict())
    else:
        df["actual_si_mtd"] = 0
    df["actual_si_mtd"] = pd.to_numeric(df["actual_si_mtd"], errors="coerce").fillna(0)
    df["net_target_si"] = np.maximum(df["target_si"] - df["actual_si_mtd"], 0)

    # --- Base series ---
    sugg_init = pd.to_numeric(df["buffer_plan_by_lm_qty_adj"], errors="coerce").fillna(0)
    stock     = pd.to_numeric(df["total_stock"], errors="coerce").fillna(0)
    po        = pd.to_numeric(df["PO Qty"], errors="coerce").fillna(0)
    alloc     = pd.to_numeric(df["remaining_allocation_qty_region"], errors="coerce").fillna(0)

    # --- Gap pakai net_target (bukan target_so mentah) ---
    gap  = df["net_target_so"] - stock
    calc = np.maximum(sugg_init, gap)
    calc = np.where(alloc > 0, np.minimum(calc, alloc), calc)

    # calc > 0 -> final = calc. Kalau tidak ada / 0 -> 0 (JANGAN fallback ke PO Qty),
    # supaya Remark ngikutin aturan WOI (bp_fin == 0 -> Reject / avg==0 -> Proceed)
    final = np.where(calc > 0, calc, 0)

    df["target_so_minus_stock"] = gap

    # Suggested QTY SI: sama dengan SO tapi pakai net_target_si
    gap_si  = df["net_target_si"] - stock
    calc_si = np.maximum(sugg_init, gap_si)
    calc_si = np.where(alloc > 0, np.minimum(calc_si, alloc), calc_si)
    df["sugg_qty_si"] = np.where(calc_si > 0, calc_si, 0)

    # Suggested QTY SO = final (tanpa cabang STOP / NORMAL)
    df["sugg_qty_so"] = final

    # Suggested QTY Final = max(Suggested QTY SO, Suggested QTY SI, Suggested PO buffer)
    df["sugg_qty_final"] = np.maximum(np.maximum(df["sugg_qty_so"], df["sugg_qty_si"]), sugg_init)
    return df
##################################--------LOGIC SO : QTY FINAL SUGGESTED

@st.cache_data(ttl=21600, show_spinner=False)
def get_brand_list() -> list:
    try:
        client = get_bq_client()
        rows = client.query(f"SELECT DISTINCT brand FROM `{GCP_PROJECT_ID}.gt_schema.master_product` WHERE brand IS NOT NULL ORDER BY brand").result()
        return [r.brand for r in rows if r.brand]
    except Exception:
        return []


def calculate_woi(stock, po_qty, avg_weekly_sales):
    return np.where(avg_weekly_sales > 0, (stock + po_qty) / avg_weekly_sales, 0)


@st.cache_data(ttl=3600, show_spinner="Menghitung MOQ, Target SO/SI & Suggested Final...")
def add_drill_extra_cols(agg: pd.DataFrame) -> pd.DataFrame:
    """Tambah ASSORTMENT, MOQ, TARGET_SO, TARGET_SI, SUGGESTED_QTY_FINAL, WOI_STANDARD
    ke tabel suggestion (logic sama dengan PO Simulator, PO Qty = 0)."""
    out = agg.copy()
    for c in ["ASSORTMENT", "SUPPLY_CONTROL", "MOQ", "TARGET_SO", "TARGET_SI", "SUGGESTED_QTY_FINAL", "WOI_STANDARD"]:
        out[c] = np.nan if c not in ("ASSORTMENT", "SUPPLY_CONTROL") else ""
    moq_df = check_moq()
    moq_map = ({} if moq_df.empty else
               moq_df.assign(sku=moq_df["sku"].astype(str).str.strip().str.upper())
                     .set_index("sku")["MOQ"].to_dict())
    parts = []
    for dist in out["DISTRIBUTOR"].unique():
        skus = tuple(sorted(out.loc[out["DISTRIBUTOR"] == dist, "SKU"].astype(str).str.upper().unique()))
        st_df = get_stock_data(dist, skus)
        if st_df.empty:
            continue
        st_df = st_df.rename(columns={"sku": "Customer SKU Code"}).copy()
        st_df["Customer SKU Code"] = st_df["Customer SKU Code"].astype(str).str.strip().str.upper()
        st_df = st_df[st_df["Customer SKU Code"].isin(skus)].copy()
        st_df["PO Qty"] = 0
        for fc in ["total_stock", "buffer_plan_by_lm_qty_adj", "remaining_allocation_qty_region"]:
            st_df[fc] = pd.to_numeric(st_df[fc], errors="coerce").fillna(0)
        st_df = st_df[st_df["buffer_plan_by_lm_qty_adj"] > 0].copy()
        if st_df.empty:
            continue
        code = ""
        if "distributor_code" in st_df.columns and st_df["distributor_code"].notna().any():
            code = str(st_df["distributor_code"].dropna().iloc[0]).strip().upper()
        t_new = get_target_so_new(dist)
        t_old = get_target_so(code, datetime.now().month, data_type=TARGET_SO_DATA_TYPE) if code else pd.DataFrame()
        tp = [t[["sku", "target_so"]] for t in (t_new, t_old) if t is not None and not t.empty]
        target_df = (pd.concat(tp, ignore_index=True).groupby("sku", as_index=False)["target_so"].max()
                     if tp else pd.DataFrame(columns=["sku", "target_so"]))
        st_df = apply_oos_sellout_logic(
            st_df, target_df,
            actual_so_df=get_actual_so(code) if code else pd.DataFrame(),
            target_si_df=get_target_si(code, datetime.now().month) if code else pd.DataFrame(),
            actual_si_df=get_actual_si(code) if code else pd.DataFrame())
        # Supply Control: sama dengan PO Simulator (blank -> UNAVAILABLE, STOP_PO_BB, SKU khusus region)
        sc = st_df["supply_control_status_gt"].astype(str).str.strip()
        sc = sc.where(~sc.str.lower().isin(["", "nan", "none", "null", "<na>"]), "UNAVAILABLE")
        _nm = get_sku_data(skus)
        _bb = set()
        if not _nm.empty:
            _bb = set(_nm.loc[_nm["product_name"].astype(str).str.lower().str.contains("bodibreze", na=False),
                              "sku"].astype(str).str.strip().str.upper())
        _stop_bb = {s.strip().upper() for s in STOP_PO_BB}
        sc[st_df["Customer SKU Code"].isin(_stop_bb - _bb)] = "Stop PO"
        for _sku, _regs in _STOP_PO_SKU_ALLOWED_REGION.items():
            _ok = st_df["region"].astype(str).str.upper().isin([r.upper() for r in _regs])
            sc[(st_df["Customer SKU Code"] == _sku) & ~_ok] = "Stop PO"
        st_df["_sc"] = sc
        _stop_set = ["STOP PO", "DISCONTINUED", "OOS", "UNAVAILABLE"]

        def _pick_sc(s):
            # kalau ada region yang masih aktif, pakai status aktif itu; kalau semua stop, pakai status stop-nya
            act = s[~s.str.upper().isin(_stop_set)]
            return act.iloc[0] if len(act) else s.iloc[0]

        g = (st_df.groupby("Customer SKU Code", as_index=False)
             .agg(SUPPLY_CONTROL=("_sc", _pick_sc),
                  ASSORTMENT=("assortment", "first"),
                  TARGET_SO=("target_so", "first"),
                  TARGET_SI=("target_si", "first"),
                  SUGGESTED_QTY_FINAL=("sugg_qty_final", "sum"),
                  WOI_STANDARD=("woi_standard", "first")))
        g["DISTRIBUTOR"] = dist
        parts.append(g.rename(columns={"Customer SKU Code": "SKU"}))
    if parts:
        ex = pd.concat(parts, ignore_index=True)
        out = out.drop(columns=["ASSORTMENT", "SUPPLY_CONTROL", "TARGET_SO", "TARGET_SI", "SUGGESTED_QTY_FINAL", "WOI_STANDARD"])
        out["SKU"] = out["SKU"].astype(str).str.upper()
        out = out.merge(ex, on=["DISTRIBUTOR", "SKU"], how="left")
    out["MOQ"] = out["SKU"].astype(str).str.strip().str.upper().map(moq_map).astype(float)
    return out.sort_values(["DISTRIBUTOR", "SKU"]).reset_index(drop=True)


#===modifikasi ST dari Distri baru===== (INFO)
# Fungsi ini = get_max_monthly_st_ytd ASLI (isi TIDAK diubah), namanya diganti jadi _get_max_monthly_st_ytd_bq.
# get_max_monthly_st_ytd sekarang wrapper di blok "modifikasi ST dari Distri baru" tepat di bawahnya.
# Kalau modifikasi dihapus: ganti nama fungsi ini kembali jadi get_max_monthly_st_ytd.
#===modifikasi ST dari Distri baru=====
@st.cache_data(ttl=3600, show_spinner=False)
def _get_max_monthly_st_ytd_bq() -> pd.DataFrame:
    query = """
        WITH bulan AS (
            SELECT EXTRACT(MONTH FROM order_date) AS month, distributor, sku, SUM(qty) AS total_qty
            FROM `skintific-data-warehouse.dms.gt_st_all_mv`
            WHERE EXTRACT(YEAR FROM order_date) = EXTRACT(YEAR FROM CURRENT_DATE())
              AND order_date <= CURRENT_DATE()
              AND brand IN ('NEXTPRIME', 'G2G', 'BODIBREZE')
            GROUP BY ALL
        )
        SELECT UPPER(TRIM(distributor)) AS distributor, UPPER(TRIM(sku)) AS sku,
               0.8* MAX(total_qty) AS max_qty_ytd
        FROM bulan
        GROUP BY ALL
    """
    try:
        return get_bq_client().query(query).to_dataframe()
    except Exception as e:
        st.warning(f"⚠️ Gagal memuat ST bulanan tertinggi YTD (WOI Threshold dilewati): {e}")
        return pd.DataFrame(columns=["distributor", "sku", "max_qty_ytd"])


#===modifikasi ST dari Distri baru===== START (80% Max ST YTD -> dipakai WOI Threshold)
# Memakai config ST_FROM_OTHER_DISTRI yang sama dengan avg weekly (sources & brand_pct).
# Rumus distri target per SKU = brand_pct x (max_qty_ytd SURAKARTA + max_qty_ytd YOGYAKARTA).
# max_qty_ytd dari fungsi asli SUDAH x 80% (per distri, ST bulanan tertinggi YTD), jadi tidak dikali 0.8 lagi.
# Distri yang sudah punya data sendiri di hasil asli tidak ditimpa; brand di luar brand_pct tidak dibuat barisnya.
def get_max_monthly_st_ytd() -> pd.DataFrame:
    df = _get_max_monthly_st_ytd_bq()
    if df.empty:
        return df
    extra = []
    for target, cfg in ST_FROM_OTHER_DISTRI.items():
        src = df[df["distributor"].isin([s.strip().upper() for s in cfg["sources"]])]
        if src.empty:
            continue
        tot = src.groupby("sku", as_index=False)["max_qty_ytd"].sum()   # max Yogya + max Surakarta per SKU
        def _pct(sku):
            s = str(sku).strip().upper()
            b = "NEXTPRIME" if s.startswith("N") else "BODIBREZE" if s.startswith("B") else "G2G" if s.startswith("G") else ""
            return cfg["brand_pct"].get(b)
        tot["pct"] = tot["sku"].map(_pct)
        tot = tot[tot["pct"].notna()].copy()
        tot["max_qty_ytd"] = tot["max_qty_ytd"] * tot["pct"]
        tot["distributor"] = target.strip().upper()
        extra.append(tot[["distributor", "sku", "max_qty_ytd"]])
    if not extra:
        return df
    df = df[~df["distributor"].isin([t.strip().upper() for t in ST_FROM_OTHER_DISTRI])]
    return pd.concat([df] + extra, ignore_index=True)
#===modifikasi ST dari Distri baru===== END


# get_alloc = TOTAL alokasi nasional per SKU bulan ini = SUM(allocation) dari npd_allocation
# (alokasi awal, bukan "remaining" per region yang bisa minus).
# Error sengaja tidak ditangkap di fungsi cache ini supaya kegagalan tidak ke-cache 1 jam.
@st.cache_data(ttl=3600, show_spinner=False)
def get_alloc() -> pd.DataFrame:
    query = f"""
        SELECT UPPER(TRIM(sku)) AS sku, SUM(allocation) AS national_alloc_sku
        FROM `{GCP_PROJECT_ID}.gt_schema.npd_allocation`
        WHERE calendar_date = DATE_TRUNC(CURRENT_DATE('Asia/Jakarta'), MONTH)
        {_npd_sku_filter_sql('sku')}  -- filter SKU NPD: ubah di NPD_ALLOC_SKUS
        GROUP BY sku
    """
    return get_bq_client().query(query).to_dataframe()


def get_national_alloc_total() -> pd.DataFrame:
    try:
        return get_alloc()
    except Exception as e:
        st.warning(f"⚠️ Gagal memuat total alokasi nasional (get_alloc): {e}")
        return pd.DataFrame(columns=["sku", "national_alloc_sku"])


def add_national_alloc_total(res_df: pd.DataFrame) -> pd.DataFrame:
    nat =get_national_alloc_total()
    res_df["National Alloc Total (SKU)"] = np.nan
    res_df["National Alloc Total (All NPD)"] = np.nan
    if nat.empty:
        return res_df
    nat_map = nat.set_index("sku")["national_alloc_sku"].to_dict()
    res_df["National Alloc Total (SKU)"] = pd.to_numeric(
        res_df["SKU"].astype(str).str.strip().str.upper().map(nat_map), errors="coerce")
    res_df["National Alloc Total (All NPD)"] = float(nat["national_alloc_sku"].sum())
    res_df.loc[res_df["National Alloc Total (SKU)"].isna(), "National Alloc Total (All NPD)"] = np.nan
    return res_df


# MIN PO  = tanggal order PERTAMA (MIN order_date) per distributor + SKU.
# PO MTD  = SUM(order_qty) bulan berjalan per SKU (dipakai utk National Alloc %).
# Sumber: dms.gt_po_tracking_all_mv.
#
# Aturan PO MTD (bulan = bulan berjalan, hari bisa diubah di sini):
#   - brand harus G2G / NEXTPRIME / BODIBREZE
#   - SKU harus ada di npd_allocation bulan ini (hanya utk PO MTD, bukan MIN PO)
#   - order_date >= tgl PO_MTD_START_DAY bulan ini
#   - SKU di PO_MTD_LATE_SKUS baru dihitung mulai tgl PO_MTD_LATE_SKU_START_DAY bulan ini
# Naikkan angka ini tiap rumus/query National Alloc diubah -> hasil simulasi lama di session otomatis dibuang & dihitung ulang
ALLOC_LOGIC_VERSION = 3
PO_MTD_BRANDS = ("G2G", "NEXTPRIME", "BODIBREZE")
PO_MTD_START_DAY = 11
PO_MTD_LATE_SKU_START_DAY = 17
PO_MTD_LATE_SKUS = (
    "G2G-20900", "G2G-20901", "G2G-20902", "G2G-20903", "G2G-20904", "G2G-20905",
    "G2G-325000", "G2G-325001", "G2G-325002", "G2G-325003", "G2G-325004", "G2G-325005",
)


@st.cache_data(ttl=3600, show_spinner=False)
def _fetch_first_po_date() -> pd.DataFrame:
    # error sengaja TIDAK ditangkap di sini: st.cache_data tidak menyimpan hasil yang error,
    # jadi kegagalan query tidak ke-cache sebagai tabel kosong selama 1 jam.
    _brands = ", ".join(f"'{b}'" for b in PO_MTD_BRANDS)
    _late = ", ".join(f"'{x}'" for x in PO_MTD_LATE_SKUS)
    query = f"""
        WITH d AS (
            SELECT CURRENT_DATE('Asia/Jakarta') AS today,
                   DATE_TRUNC(CURRENT_DATE('Asia/Jakarta'), MONTH) AS m0
        ),
        -- PO MTD hanya utk SKU yang ada di npd_allocation bulan ini (MIN PO tetap semua SKU)
        npd AS (
            SELECT DISTINCT UPPER(TRIM(sku)) AS sku
            FROM `{GCP_PROJECT_ID}.gt_schema.npd_allocation`
            WHERE calendar_date = DATE_TRUNC(CURRENT_DATE('Asia/Jakarta'), MONTH)
            {_npd_sku_filter_sql('sku')}
        )
        SELECT UPPER(TRIM(a.distributor_name)) AS distributor_name,
               UPPER(TRIM(a.sku)) AS sku,
               MIN(a.order_date) AS first_po_date,
               SUM(IF(
                   n.sku IS NOT NULL
                   AND a.order_date >= DATE_ADD(d.m0, INTERVAL {PO_MTD_START_DAY - 1} DAY)
                   AND a.order_date <= d.today
                   AND (UPPER(TRIM(a.sku)) NOT IN ({_late})
                        OR a.order_date >= DATE_ADD(d.m0, INTERVAL {PO_MTD_LATE_SKU_START_DAY - 1} DAY)),
                   a.order_qty, 0)) AS po_qty_mtd
        FROM `skintific-data-warehouse.dms.gt_po_tracking_all_mv` AS a
        CROSS JOIN d
        LEFT JOIN npd AS n ON UPPER(TRIM(a.sku)) = n.sku
        WHERE a.brand IN ({_brands})
        GROUP BY ALL
    """
    return get_bq_client().query(query).to_dataframe()


def get_first_po_date() -> pd.DataFrame:
    try:
        return _fetch_first_po_date()
    except Exception as e:
        st.warning(f"⚠️ Gagal memuat MIN PO / PO MTD: {e}")
        return pd.DataFrame(columns=["distributor_name", "sku", "first_po_date", "po_qty_mtd"])


def add_first_po_date(res_df: pd.DataFrame) -> pd.DataFrame:
    # Isi kolom "MIN PO" (YYYY-MM-DD, lookup Distributor+SKU; kosong kalau belum pernah PO)
    # dan "National PO MTD (SKU)" (SUM PO bulan ini semua distributor per SKU).
    res_df["MIN PO"] = ""
    res_df["National PO MTD (SKU)"] = 0.0
    fp = get_first_po_date()
    if fp.empty:
        return res_df
    _mtd = pd.to_numeric(fp["po_qty_mtd"], errors="coerce").fillna(0).groupby(fp["sku"]).sum().to_dict()
    res_df["National PO MTD (SKU)"] = res_df["SKU"].astype(str).str.strip().str.upper().map(_mtd).fillna(0.0)
    fp = fp.assign(first_po_date=pd.to_datetime(fp["first_po_date"], errors="coerce").dt.strftime("%Y-%m-%d"))
    fp_map = fp.set_index(["distributor_name", "sku"])["first_po_date"].to_dict()
    keys = zip(res_df["Distributor"].astype(str).str.strip().str.upper(),
               res_df["SKU"].astype(str).str.strip().str.upper())
    res_df["MIN PO"] = [fp_map.get(k, "") or "" for k in keys]
    return res_df


def _national_alloc_pct_status(res_df: pd.DataFrame, qty: pd.Series):
    """National Alloc % = PO MTD nasional SKU (gt_po_tracking_all_mv) / Total alokasi nasional SKU (npd_allocation).
    Bisa > 100% (mis. 150%). Status kosong kalau baris ini tidak ada qty / persen tidak bisa dihitung."""
    mtd = pd.to_numeric(res_df["National PO MTD (SKU)"], errors="coerce").astype("float64").fillna(0)
    total = pd.to_numeric(res_df["National Alloc Total (SKU)"], errors="coerce").astype("float64")
    pct = mtd / total.abs().where(total != 0)
    pct_np = pct.to_numpy(dtype="float64", na_value=np.nan)
    total_np = total.to_numpy(dtype="float64", na_value=np.nan)
    qty_np = qty.to_numpy(dtype="float64")
    status = np.select(
        [(total_np < 0) & (qty_np > 0), (qty_np <= 0) | np.isnan(pct_np), pct_np >= 0.75],
        ["> 75% National Alloc", "", "> 75% National Alloc"],
        default="< 75% National Alloc",
    )
    return pct, status


def add_national_alloc_status(res_df: pd.DataFrame) -> pd.DataFrame:
    po = pd.to_numeric(res_df["PO Qty"], errors="coerce").astype("float64").fillna(0)
    pct, status = _national_alloc_pct_status(res_df, po)
    res_df["National Alloc %"] = pct
    res_df["National Alloc Status"] = status
    return res_df

def additional_suggestion(res_df: pd.DataFrame) -> pd.DataFrame:
    is_add =res_df["Remark"].astype(str).str.strip().str.lower().eq("additional suggestion")
    if not is_add.any():
        return res_df
    qty = pd.to_numeric(res_df["Suggested QTY Final"], errors="coerce").astype("float64").fillna(0)
    pct, status = _national_alloc_pct_status(res_df, qty)
    res_df.loc[is_add, "National Alloc %"] = pct[is_add]
    res_df.loc[is_add, "National Alloc Status"] = status[is_add.to_numpy()]
    return res_df


def add_woi_threshold_status(res_df: pd.DataFrame, dist_name: str, max_st_df: pd.DataFrame) -> pd.DataFrame:
    res_df["80% Max ST YTD"] = np.nan
    res_df["WOI Threshold"] = np.nan
    res_df["WOI Threshold Status"] = ""
    if max_st_df.empty:
        return res_df
    m = max_st_df[max_st_df["distributor"] == str(dist_name).strip().upper()]
    max_map = m.set_index("sku")["max_qty_ytd"].to_dict()
    max_qty = pd.to_numeric(res_df["SKU"].astype(str).str.strip().str.upper().map(max_map), errors="coerce")
    res_df["80% Max ST YTD"] = max_qty
    weekly_max = max_qty / 30 * 7
    stock_po = (pd.to_numeric(res_df["Total Stock (Qty)"], errors="coerce").fillna(0)
                + pd.to_numeric(res_df["PO Qty"], errors="coerce").fillna(0))
    threshold = (stock_po / weekly_max.where(weekly_max > 0)) 
    if "woi_standard" in res_df.columns:
        woi_po = pd.to_numeric(res_df["woi_standard"], errors="coerce").astype("float64")
    else:
        woi_po = pd.Series(np.nan, index=res_df.index, dtype="float64")
    res_df["WOI Threshold"] = threshold
    res_df["WOI Threshold Status"] = np.select(
        [np.isnan(threshold.to_numpy(dtype="float64", na_value=np.nan)) | np.isnan(woi_po.to_numpy()),
         threshold.to_numpy(dtype="float64", na_value=np.nan) > woi_po.to_numpy()],
        ["", "> Highest WOI Threshold"],
        default="< Highest WOI Threshold",
    )
    return res_df


def apply_sku_rejection_rules(sku_list, df, regions, is_in):
    regions_upper = [r.upper() for r in regions]
    if "SKU" not in df.columns or "region" not in df.columns:
        return df
    if not is_in:
        condition = df["SKU"].isin(sku_list) & ~df["region"].str.upper().isin(regions_upper)
    else:
        condition = df["SKU"].isin(sku_list) & df["region"].str.upper().isin(regions_upper)
    df.loc[condition, "Remark"] = "Reject (Stop by Steve)"
    return df


def _drive_to_direct(url: str) -> str:
    m = re.search(r'/spreadsheets/d/([a-zA-Z0-9_-]+)', url)
    if m:
        return f"https://docs.google.com/spreadsheets/d/{m.group(1)}/export?format=xlsx"
    m = re.search(r'/file/d/([a-zA-Z0-9_-]+)', url)
    if m:
        return f"https://drive.usercontent.google.com/download?id={m.group(1)}&export=download&authuser=0"
    return url


@st.cache_data(show_spinner=False)
def _fetch_template_bytes(url: str) -> bytes:
    if not url or not url.strip():
        raise ValueError("TEMPLATE_DRIVE_URL belum diset.")
    direct = _drive_to_direct(url)
    req = urllib.request.Request(direct, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = resp.read()
    if not data or data[:4] != b'PK\x03\x04':
        raise ValueError("File yang didownload bukan xlsx yang valid.")
    return data


def _logo_src() -> str:
    local = Path(__file__).parent / "logo.png"
    if local.exists():
        b64 = base64.b64encode(local.read_bytes()).decode()
        return f"data:image/png;base64,{b64}"
    return "https://glad2glow.com/cdn/shop/files/logo-svg.svg?v=1777280269&width=280"


LOGO_URL = _logo_src()


@st.cache_data(show_spinner=False)
def create_po_template_excel() -> bytes:
    output = io.BytesIO()
    wb = Workbook()
    ws = wb.active
    ws.title = "PO Template"

    ws["A2"] = "PUCHASE ORDER FORM"
    ws["A3"] = "CUSTOMER NAME :"
    ws["A4"] = "NPWP / ID CARD :"
    ws["A5"] = "ADDRESS :"
    ws["D3"] = "DATE :"
    ws["D4"] = "Berlaku Sampai"
    ws["D5"] = "Issued by"

    ws["A2"].font = Font(bold=True, size=16)

    headers = ["DISTRIBUTOR", "PRODUCT CODE", "DESCRIPTION", "QTY", "DPP", "TOTAL PRICE"]

    for col_idx, header in enumerate(headers, 1):
        cell = ws.cell(row=8, column=col_idx, value=header)
        cell.font = Font(bold=True)

    ws.freeze_panes = "A9"

    wb.save(output)
    output.seek(0)
    return output.getvalue()


def _excel_engine(fname: str) -> str:
    if fname.lower().endswith('.xls'):
        import importlib.util
        if importlib.util.find_spec('xlrd') is None:
            raise ImportError("Library `xlrd` tidak ditemukan.")
        return 'xlrd'
    return 'openpyxl'


def detect_header_row(file_bytes: bytes, fname: str = "", max_scan: int = 15, sheet_name=0) -> int:
    engine = _excel_engine(fname)
    df_raw = pd.read_excel(io.BytesIO(file_bytes), sheet_name=sheet_name, header=None, engine=engine, dtype=str, nrows=max_scan)
    best_row, best_score = 0, -1
    # Kata kunci header umum: baris yg berisi kata ini diprioritaskan (menghindari baris kop surat
    # seperti "CUSTOMER NAME / NPWP / ADDRESS" yang jumlah teksnya sama/lebih banyak dari header asli)
    _HDR_KW = {"PRODUCT CODE","SKU","SKU CODE","KODE","KODE PRODUK","KODE G2G","PRODUCT KODE","KODE SKU",
               "PRODUCT ID","ITEM CODE","QTY","QUANTITY","FINAL PO","QTY PO","JUMLAH","DESCRIPTION"}
    for i in range(len(df_raw)):
        vals = [str(v).strip() for v in df_raw.iloc[i].values if pd.notna(v) and str(v).strip()]
        text_count = sum(1 for v in vals if not v.replace('.','',1).replace(',','',1).lstrip('-').isdigit())
        kw_hits = sum(1 for v in vals if v.upper().rstrip(" :") in _HDR_KW)
        score = text_count * 10 + len(vals) + kw_hits * 100
        if score > best_score:
            best_score = score; best_row = i
    return best_row



def _convert_to_xlsx(fname: str, fbytes: bytes):
    ext = fname.rsplit(".", 1)[-1].lower()
    base = fname.rsplit(".", 1)[0]
    if ext == "xlsx":
        return fname, fbytes
    elif ext == "xls":
        try:
            import xlrd as _xlrd
            _book = _xlrd.open_workbook(file_contents=fbytes)
            _wb = openpyxl.Workbook()
            _wb.remove(_wb.active)
            for _si in range(_book.nsheets):
                _ws_old = _book.sheet_by_index(_si)
                _ws_new = _wb.create_sheet(title=_ws_old.name)
                for _r in range(_ws_old.nrows):
                    for _c in range(_ws_old.ncols):
                        _ws_new.cell(row=_r+1, column=_c+1, value=_ws_old.cell_value(_r, _c))
            _buf = io.BytesIO(); _wb.save(_buf)
            return base + ".xlsx", _buf.getvalue()
        except Exception:
            pass
        _all_sheets = pd.read_excel(io.BytesIO(fbytes), sheet_name=None, dtype=object)
        _buf = io.BytesIO()
        with pd.ExcelWriter(_buf, engine="openpyxl") as _wr:
            for _nm, _df in _all_sheets.items():
                _df.to_excel(_wr, sheet_name=str(_nm)[:31], index=False)
        return base + ".xlsx", _buf.getvalue()
    elif ext == "csv":
        _df = pd.read_csv(io.BytesIO(fbytes), dtype=str, encoding_errors="replace")
        _buf = io.BytesIO()
        _df.to_excel(_buf, index=False, engine="openpyxl")
        return base + ".xlsx", _buf.getvalue()
    return fname, fbytes




@st.cache_data(show_spinner=False, max_entries=64)
def _convert_to_xlsx_cached(fname: str, fbytes: bytes):
    return _convert_to_xlsx(fname, fbytes)


@st.cache_data(show_spinner=False, max_entries=64)
def _visible_sheets_cached(fbytes: bytes) -> list:
    wb = openpyxl.load_workbook(io.BytesIO(fbytes), data_only=True, read_only=True)
    try:
        return [ws.title for ws in wb.worksheets if ws.sheet_state == 'visible']
    finally:
        wb.close()


@st.cache_data(show_spinner=False, max_entries=128)
def _detect_header_row_cached(fbytes: bytes, fname: str, sheet_name) -> int:
    return detect_header_row(fbytes, fname, sheet_name=sheet_name)


@st.cache_data(show_spinner=False, max_entries=128)
def _read_sheet_cached(fbytes: bytes, fname: str, sheet_name, header: int) -> pd.DataFrame:
    if fname.rsplit(".", 1)[-1].lower() == "csv":
        return pd.read_csv(io.BytesIO(fbytes), header=header, dtype=str, encoding_errors="replace")
    return pd.read_excel(io.BytesIO(fbytes), sheet_name=sheet_name, header=header,
                         engine=_excel_engine(fname), dtype=str)


def numeric_coerce(df: pd.DataFrame) -> pd.DataFrame:
    for col in df.columns:
        try:
            numeric_vals = pd.to_numeric(df[col], errors='coerce')
            if numeric_vals.notna().sum() / max(df[col].notna().sum(), 1) > 0.8:
                df[col] = numeric_vals
        except Exception:
            pass
    return df


def gsheet_to_csv_url(url: str):
    match = re.search(r'/spreadsheets/d/([a-zA-Z0-9-_]+)', url)
    if not match:
        return None, None
    sheet_id = match.group(1)
    gid_match = re.search(r'gid=(\d+)', url)
    gid = gid_match.group(1) if gid_match else '0'
    csv_url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv&gid={gid}"
    return csv_url, sheet_id




def _write_po_rows(ws, df_no_flag, is_po_sku_series, npd_sku_list=None):
    rows = list(dataframe_to_rows(df_no_flag, index=False, header=True))
    headers = list(df_no_flag.columns)
    col_map = {col: i for i, col in enumerate(headers)}
    for r_idx, row in enumerate(rows, 1):
        for c_idx, value in enumerate(row, 1):
            ws.cell(row=r_idx, column=c_idx, value=value)
# WARNAIN ISI ROW DIKOLOM MANAPUN ------------------- KEY : WARNA ROW
    po_fill = PatternFill(start_color="D9EAD3", end_color="D9EAD3", fill_type="solid")
    suggestion_fill = PatternFill(start_color="FFF2CC", end_color="FFF2CC", fill_type="solid")
    npd_fill = PatternFill(start_color="B1DBF0", end_color="B1DBF0", fill_type="solid")
    header_font = Font(bold=True)
    header_fill = PatternFill(start_color="FFFFFF", end_color="FFFFFF", fill_type="solid")
    header_alignment = Alignment(horizontal='left', vertical='center')
    proceed_font = Font(bold=True, color="54CE54")
    reject_font = Font(bold=True, color="D73E3E")
    suggest_font = Font(bold=True, color="F3C94C")
    currency_cols = ["PO Value", "Suggested PO Value", "Suggested Value Final"]
    integer_cols = ["Remaining Allocation (By Region)", "National PO MTD (SKU)", "Avg Weekly Sales LM (Qty)",
                    "Target SO", "Suggested QTY SO", "Suggested QTY Final"]
    decimal_cols = ["WOI (Stock + PO Ori)", "WOI STANDARD", "WOI Threshold", "Current WOI",
                    "WOI After Buffer (Stock + Suggested Qty)",
                    "Stock + Suggested Qty WOI (Projection at EOM)"]
    moq_safe_font = Font(bold=True, color="54CE54")
    moq_under_font = Font(bold=True, color="D73E3E")

    for r_idx, row in enumerate(rows, 1):
        for c_idx, value in enumerate(row, 1):
            cell = ws.cell(row=r_idx, column=c_idx)
            if r_idx == 1:
                cell.font = header_font; cell.fill = header_fill; cell.alignment = header_alignment
            else:
                orig_idx = r_idx - 2
                col_name = headers[c_idx - 1] if c_idx - 1 < len(headers) else ""
                if c_idx <= 12:  # 12 kolom pertama diwarnai (sudah termasuk "MIN PO"); naikkan kalau tambah kolom sebelum "Remark"
                    is_po_row = is_po_sku_series.iloc[orig_idx]
                    cell.fill = po_fill if is_po_row else suggestion_fill
                if col_name in currency_cols: cell.number_format = "#,##0.00"
                elif col_name in integer_cols: cell.number_format = "#,##0"
                elif col_name in decimal_cols: cell.number_format = "0.00"
                elif col_name == "National Alloc %": cell.number_format = "0.0%"

#LOGIC : WARNA ROW
                if col_name == "Remark":
                    val = str(cell.value or "")
                    if "Proceed" in val: cell.font = proceed_font
                    elif "Reject" in val: cell.font = reject_font
                    elif "Additional" in val: cell.font = suggest_font
                elif col_name == "National Alloc Status":
                    val = str(cell.value or "")
                    if val.startswith(">"): cell.font = reject_font
                    elif val.startswith("<"): cell.font = proceed_font
                elif col_name == "WOI Threshold Status":
                    val = str(cell.value or "")
                    if val.startswith(">"): cell.font = reject_font
                    elif val.startswith("<"): cell.font = proceed_font
                elif col_name == "Check MOQ":
                    val = str(cell.value or "")
                    if val == "SAFE MOQ": cell.font = moq_safe_font
                    elif val == "Under MOQ": cell.font = moq_under_font
#------- END --------------
                if col_name in ["Remaining Allocation (By Region)","Suggested Value Final", "Suggested QTY Final"] and npd_sku_list:
                    sku_ci = col_map.get("SKU")
                    if sku_ci is not None:
                        sku_val = ws.cell(row=r_idx, column=sku_ci + 1).value
                        if sku_val in npd_sku_list:
                            cell.fill = npd_fill


def to_excel_with_styling(dfs: dict, npd_sku_list=None) -> bytes:
    output = io.BytesIO()
    wb = Workbook()
    del wb["Sheet"]
    for sheet_name, df in dfs.items():
        ws = wb.create_sheet(title=sheet_name[:31])
        is_po_sku_series = df["is_po_sku"]
        df_no_flag = df.drop("is_po_sku", axis=1)
        _write_po_rows(ws, df_no_flag, is_po_sku_series, npd_sku_list)
    wb.save(output); output.seek(0)
    return output.getvalue()


def to_excel_single_sheet(df: pd.DataFrame, npd_sku_list=None) -> bytes:
    output = io.BytesIO()
    wb = Workbook()
    ws = wb.active; ws.title = "PO Simulator"
    is_po_sku_series = df["is_po_sku"]
    df_no_flag = df.drop("is_po_sku", axis=1)
    _write_po_rows(ws, df_no_flag, is_po_sku_series, npd_sku_list)
    wb.save(output); output.seek(0)
    return output.getvalue()




_REMARK_STYLES = [
    ('reject with suggestion', '#FFF3CD', '#856404'),
    ('reject (stop by steve',  '#F8D7DA', '#721C24'),
    ('reject',                 '#F8D7DA', '#721C24'),
    ('proceed with suggestion','#D4EDDA', '#155724'),
    ('proceed',                '#D4EDDA', '#155724'),
    ('additional suggestion',  '#D1ECF1', '#0C5460'),
]


@st.cache_data(show_spinner=False, max_entries=64)
def df_to_image_bytes(df: pd.DataFrame, title: str = "") -> bytes:
    if not MATPLOTLIB_OK:
        raise RuntimeError("matplotlib tidak tersedia.")
    n_rows, n_cols = df.shape
    fig_w = max(16, n_cols * 2.0)
    fig_h = max(1.2, n_rows * 0.38 + 0.6)
    fig, ax = plt.subplots(figsize=(fig_w, fig_h))
    ax.axis('off')
    if title:
        ax.set_title(title, fontsize=11, fontweight='bold', color='#1a1a2e', pad=10)
    cell_text = [[str(v) if pd.notna(v) else '' for v in row] for row in df.values]
    tbl = ax.table(cellText=cell_text, colLabels=df.columns.tolist(), loc='center', cellLoc='left')
    tbl.auto_set_font_size(False); tbl.set_fontsize(9)
    tbl.auto_set_column_width(col=list(range(n_cols)))
    tbl.scale(1, 1.6)
    for j in range(n_cols):
        tbl[0, j].set_facecolor('#1a1a2e')
        tbl[0, j].set_text_props(color='white', fontweight='bold')
    remark_idx = df.columns.tolist().index('Remark') if 'Remark' in df.columns else None
    for i in range(1, n_rows + 1):
        row_bg = '#EBF5FB' if i % 2 == 0 else '#FFFFFF'
        for j in range(n_cols):
            tbl[i, j].set_facecolor(row_bg)
            tbl[i, j].set_text_props(color='#1a1a2e')
        if remark_idx is not None:
            val = str(df.iloc[i-1, remark_idx]).lower().strip()
            for keyword, bg, fg in _REMARK_STYLES:
                if keyword in val:
                    tbl[i, remark_idx].set_facecolor(bg)
                    tbl[i, remark_idx].set_text_props(color=fg, fontweight='bold')
                    break
    fig.patch.set_facecolor('white')
    buf = io.BytesIO()
    plt.savefig(buf, format='jpg', bbox_inches='tight', dpi=150, facecolor='white')
    buf.seek(0); plt.close(fig)
    return buf.getvalue()


@st.cache_data(show_spinner=False, max_entries=16)
@st.cache_data(show_spinner=False, max_entries=16)
def pivot_to_png_bytes(df: pd.DataFrame, kinds: list, title: str = "") -> bytes:
    if not MATPLOTLIB_OK:
        raise RuntimeError("matplotlib tidak tersedia.")
    n_rows, n_cols = df.shape
    fig, ax = plt.subplots(figsize=(max(8, n_cols * 1.5), max(1.0, n_rows * 0.24 + 0.6)))
    ax.axis('off')
    if title:
        ax.set_title(title, fontsize=9, fontweight='bold', color='#5A1E38', pad=20, loc='left')
    tbl = ax.table(cellText=df.values.tolist(), colLabels=df.columns.tolist(), loc='upper left', cellLoc='left')
    tbl.auto_set_font_size(False); tbl.set_fontsize(7)
    tbl.auto_set_column_width(col=list(range(n_cols)))
    tbl.scale(1, 1.3)
    for j in range(n_cols):
        tbl[0, j].set_facecolor('#D9D9D9')
        tbl[0, j].set_text_props(color='#1F1F1F', fontweight='bold')
    for i, k in enumerate(kinds, start=1):
        for j in range(n_cols):
            c = tbl[i, j]
            c.set_facecolor('#FFFFFF')
            c.set_text_props(color='#1F1F1F', fontweight='normal' if k == "item" else 'bold')
    fig.patch.set_facecolor('white')
    buf = io.BytesIO()
    plt.savefig(buf, format='png', bbox_inches='tight', dpi=150, facecolor='white')
    buf.seek(0); plt.close(fig)
    return buf.getvalue()





@st.cache_data(show_spinner=False, max_entries=16)
def summary_pivot_png_bytes(df: pd.DataFrame, kinds: list, title: str = "") -> bytes:
    """Gambar pivot dengan gaya yang sama seperti tabel di web (header abu terang, garis tipis,
    baris distributor/status tebal, Grand Total biru muda, angka rata kanan).
    df kolom: Row Labels (teks) + kolom angka lain (sudah berformat teks)."""
    if not MATPLOTLIB_OK:
        raise RuntimeError("matplotlib tidak tersedia.")
    HDR_BG, HDR_INK, GRID, INK, MUTED, GRAND = "#F6F7FA", "#7A8394", "#E3E6EC", "#1F2430", "#6B7280", "#DDEBF7"
    n_rows, n_cols = df.shape
    with plt.rc_context({"font.family": "sans-serif",
                         "font.sans-serif": ["Segoe UI", "Arial", "Liberation Sans", "DejaVu Sans"]}):
        # Ukuran figure dihitung dari isi: tiap baris tinggi tetap (inci), lebar kolom ikut panjang teks,
        # jadi berapa pun jumlah barisnya teks tidak mepet garis & judul tidak terpotong.
        ROW_H, CHAR_W, MARGIN = 0.34, 0.082, 0.25
        title_h = 0.55 if title else 0.15
        col_w = [max(len(str(df.columns[j])), *(len(str(v)) for v in df.iloc[:, j])) * CHAR_W + 0.45
                 for j in range(n_cols)]
        tot_w, tbl_h = sum(col_w), (n_rows + 1) * ROW_H
        fig_w, fig_h = tot_w + 2 * MARGIN, tbl_h + title_h + MARGIN
        fig = plt.figure(figsize=(fig_w, fig_h))
        ax = fig.add_axes([MARGIN / fig_w, MARGIN / 2 / fig_h, tot_w / fig_w, tbl_h / fig_h])
        ax.axis("off")
        if title:
            fig.text(MARGIN / fig_w, 1 - 0.3 / fig_h, title, fontsize=11, fontweight="bold", color=INK, va="center", ha="left")
        tbl = ax.table(cellText=df.values.tolist(), colLabels=df.columns.tolist(), bbox=[0, 0, 1, 1], cellLoc="left")
        tbl.auto_set_font_size(False); tbl.set_fontsize(9.5)
        for (i, j), c in tbl.get_celld().items():
            c.set_width(col_w[j] / tot_w); c.set_height(1 / (n_rows + 1))
        for (i, j), c in tbl.get_celld().items():
            c.set_edgecolor(GRID); c.set_linewidth(0.8)
            c.PAD = 0.04
            c._loc = "right" if j > 0 else "left"
            c.get_text().set_ha("right" if j > 0 else "left")
            if i == 0:
                c.set_facecolor(HDR_BG); c.set_text_props(color=HDR_INK, fontweight="normal")
                continue
            k = kinds[i - 1]
            c.set_facecolor(GRAND if k == "grand" else "#FFFFFF")
            c.set_text_props(color=MUTED if k == "item" else INK,
                             fontweight="normal" if k == "item" else "bold")
        fig.patch.set_facecolor("white")
        buf = io.BytesIO()
        plt.savefig(buf, format="png", bbox_inches="tight", dpi=200, facecolor="white")
        buf.seek(0); plt.close(fig)
    return buf.getvalue()




#################CSS

st.markdown("""<style>
body,p,div,span,label,input,textarea,select,button,h1,h2,h3,h4,h5,h6,li,td,th,caption,small,strong,em{font-family:'Trebuchet MS',sans-serif;box-sizing:border-box;}
html{font-size:14px!important;}
[data-testid="stSidebarCollapseButton"]{display:none!important;}
:root{--rose:#CA6180;--rose-dark:#A84D6A;--blush:#FCB7C7;--dark:#E07BA3;--g-rose:linear-gradient(135deg,#751F58,#A84D6A);}
h1,h2,h3,h4,h5,h6{color:#FFFFFF!important;}
[data-testid="stSidebar"]{background:var(--dark)!important;box-shadow:4px 0 24px rgba(0,0,0,.35);}
[data-testid="stSidebar"],[data-testid="stSidebar"] *{color:#FFFFFF!important;}
[data-testid="stSidebar"] input{background:rgba(255,255,255,.1)!important;border:1px solid rgba(255,255,255,.2)!important;color:#2D1B26!important;border-radius:8px!important;}
[data-testid="stSidebar"] [data-baseweb="select"]>div{background:rgba(255,255,255,.1)!important;border:1px solid rgba(255,255,255,.2)!important;color:#FFFFFF!important;}
[data-testid="stMain"] input,[data-testid="stMain"] textarea{color:#FFFFFF!important;background:rgba(255,255,255,.15)!important;border:1.5px solid rgba(255,255,255,.35)!important;border-radius:10px!important;}
[data-testid="stMain"] .stSelectbox>div>div{color:#FFFFFF!important;background:rgba(255,255,255,.15)!important;border:1.5px solid rgba(255,255,255,.35)!important;border-radius:10px!important;}
[data-testid="stSidebar"] [data-testid="stButton-nav_po"] button {background: #FF89AA !important;  /* PO Simulator - RSA */
}[data-testid="stMain"] [data-baseweb="select"] span,[data-testid="stMain"] [data-baseweb="select"] div{color:#FFFFFF!important;}
.hero-wrap{padding:.5rem 0 1.5rem;} .hero-tag{display:inline-block;background:rgba(168,77,106,.6);color:#FFFFFF!important;font-size:.72rem;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;padding:.25rem .8rem;border-radius:20px;border:1px solid rgba(255,255,255,.25);margin-bottom:.75rem;}
.hero-title{font-size:2rem;font-weight:700;color:#FFFFFF!important;margin-bottom:.5rem;}
.pipeline-step{background:#A84D6A;border:none;border-radius:12px;padding:.9rem 1.3rem;margin-bottom:1rem;box-shadow:0 2px 12px rgba(0,0,0,.15);}
.pipeline-step *,.pipeline-step strong,.pipeline-step code{color:#FFFFFF!important;}
.pipeline-step.active{background:#8B2040;}
.step-number{display:inline-flex;align-items:center;justify-content:center;width:24px;height:24px;border-radius:50%;background:var(--g-rose);color:#FFF!important;font-weight:700;font-size:.75rem;margin-right:.6rem;vertical-align:middle;}
.metric-card{background:rgba(168,77,106,.35);border:1px solid rgba(255,255,255,.2);border-radius:12px;padding:1.1rem 1.3rem;position:relative;overflow:hidden;}
.metric-card::before{content:'';position:absolute;top:0;left:0;width:3px;height:100%;background:rgba(255,255,255,.5);}
.badge{display:inline-block;padding:.18rem .65rem;border-radius:20px;font-size:.65rem;font-weight:700;text-transform:uppercase;}
.badge-info{background:rgba(255,255,255,.2);color:#FFFFFF!important;border:1px solid rgba(255,255,255,.3);}
.stDownloadButton>button,.stButton>button{background:var(--g-rose)!important;color:#FFF!important;border:none!important;border-radius:10px!important;font-weight:700!important;padding:.55rem 1.4rem!important;}
hr{border-color:#E8EAED!important;margin:1.2rem 0!important;}
</style>""", unsafe_allow_html=True)

st.markdown("""<style>
[data-testid="stSidebar"] .stLinkButton>a{
    background:var(--g-rose)!important;
    color:#FFF!important;
    border:none!important;
    border-radius:10px!important;
    font-weight:700!important;
    padding:.55rem 1.4rem!important;
    text-decoration:none!important;
    display:flex!important;
    justify-content:center!important;
    width:100%!important;
}
</style>""", unsafe_allow_html=True)

st.markdown("""<style>
html,body,[data-testid="stAppViewContainer"],[data-testid="stMain"],.main,.block-container{background:#FFFFFF!important;}
[data-testid="stHeader"]{background:#FFFFFF!important;}
[data-testid="stMain"] *:not(svg):not(path):not(button):not([style*="color"]){color:#1F1F1F!important;}
[data-testid="stMain"] [data-baseweb="select"] input,[data-testid="stMain"] [data-baseweb="select"] input:focus{background:transparent!important;border:none!important;box-shadow:none!important;border-radius:0!important;}
[data-testid="stMain"] input,[data-testid="stMain"] textarea{color:#1F1F1F!important;background:#FFFFFF!important;border:1.5px solid #C9C9C9!important;}
[data-testid="stMain"] .stSelectbox>div>div{color:#1F1F1F!important;background:#FFFFFF!important;border:1.5px solid #C9C9C9!important;}
[data-testid="stMain"] [data-baseweb="select"] span,[data-testid="stMain"] [data-baseweb="select"] div{color:#1F1F1F!important;}
[data-testid="stMain"] .stDownloadButton>button,[data-testid="stMain"] .stButton>button{background:#D9D9D9!important;color:#111111!important;border:1px solid #B0B0B0!important;font-weight:700!important;}
[data-testid="stMain"] .pipeline-step{background:#F5EEF2!important;border:1px solid #E6D7DF!important;box-shadow:none!important;}
[data-testid="stMain"] .pipeline-step.active{background:#F0D9E2!important;}
[data-testid="stMain"] .pipeline-step,[data-testid="stMain"] .pipeline-step *,[data-testid="stMain"] .pipeline-step strong,[data-testid="stMain"] .pipeline-step code{color:#5A1E38!important;}
[data-testid="stMain"] .pipeline-step .step-number{background:#8B2040!important;color:#FFFFFF!important;}
[data-testid="stMain"] hr{margin:.6rem 0!important;}
[data-testid="stMain"] .stAlert,[data-testid="stMain"] .stAlert *{color:#1F1F1F!important;}
</style>""", unsafe_allow_html=True)



with st.sidebar:
    st.markdown(f'<div style="text-align:center;padding:.5rem 0 .2rem;"><img src="{LOGO_URL}" style="max-width:200px;height:auto;" /></div>', unsafe_allow_html=True)

    def _rsa_token():
        import hmac, hashlib
        day = datetime.now().strftime("%Y-%m-%d")
        return hmac.new(str(st.secrets["glowithyou"]).encode(), day.encode(), hashlib.sha256).hexdigest()[:32]

    def _rsa_token_valid():
        import hmac
        t = st.query_params.get("rsa_t", "")
        return bool(t) and hmac.compare_digest(str(t), _rsa_token())

    # Sesi baru (mis. habis refresh): kalau token hari ini masih valid, langsung masuk & kembali ke halaman terakhir
    if 'page' not in st.session_state:
        st.session_state['page'] = 'spv'
        if _rsa_token_valid():
            st.session_state['rsa_authenticated'] = True
            _pg = st.query_params.get("pg", "spv")
            st.session_state['page'] = _pg if _pg in ("spv", "po_spv", "po_changer", "modify") else "spv"
    # Simpan halaman aktif di URL supaya refresh kembali ke halaman yang sama
    if _rsa_token_valid() and st.session_state.get('page') != 'po_changer_login':
        st.query_params["pg"] = st.session_state['page']

    # ---- Gaya sidebar: terang & rapi, menu pakai ikon, item aktif ditandai garis di kiri ----
    _active_key = {"spv": "nav_spv", "po_spv": "nav_po_spv", "po_changer": "nav_po",
                   "po_changer_login": "nav_po", "modify": "nav_modify"}.get(st.session_state.get('page'), "")
    st.markdown("""<style>
    [data-testid="stSidebar"]{background:#FDF1F5!important;box-shadow:none!important;border-right:1px solid #F0D3DE;}
    [data-testid="stSidebar"] .sb-title,[data-testid="stSidebar"] .sb-title *{color:#3A2430!important;}
    [data-testid="stSidebar"] .sb-sub{color:#8A6B78!important;}
    [data-testid="stSidebar"] .sb-foot{color:#000000!important;}
    [data-testid="stSidebar"] .stButton>button,[data-testid="stSidebar"] div.stLinkButton>a{
        background:transparent!important;border:none!important;box-shadow:none!important;
        border-left:4px solid transparent!important;border-radius:12px!important;
        justify-content:flex-start!important;text-align:left!important;
        font-weight:600!important;padding:.6rem .9rem!important;}
    [data-testid="stSidebar"] .stButton>button>div,[data-testid="stSidebar"] div.stLinkButton>a>div,[data-testid="stSidebar"] div.stLinkButton>a>span{
        display:flex!important;justify-content:flex-start!important;align-items:center!important;width:100%!important;text-align:left!important;}
    [data-testid="stSidebar"] .stButton>button p,[data-testid="stSidebar"] div.stLinkButton>a p{text-align:left!important;margin:0!important;}
    [data-testid="stSidebar"] .stButton>button *,[data-testid="stSidebar"] div.stLinkButton>a *{color:#4A3440!important;}
    [data-testid="stSidebar"] .stButton>button:hover,[data-testid="stSidebar"] div.stLinkButton>a:hover{background:#F8E1EA!important;}
    """ + (f"""[data-testid="stSidebar"] .st-key-{_active_key} button{{background:#F8DCE6!important;border-left:4px solid #8B2040!important;}}
    [data-testid="stSidebar"] .st-key-{_active_key} button *{{color:#8B2040!important;}}""" if _active_key else "") + """
    </style>""", unsafe_allow_html=True)

    # st.markdown("""<div class="sb-title" style="display:flex;align-items:center;gap:.6rem;margin:.6rem .2rem .1rem;font-size:1.05rem;font-weight:800;">
    #     <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="#3A2430" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="18" height="5" rx="1"/><path d="M5 8v11a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8"/><path d="M10 12h4"/></svg>
    #     <span>PO Simulator</span></div>
    #     <div class="sb-sub" style="font-size:.8rem;margin:0 .2rem 1rem;"></div>""", unsafe_allow_html=True)

    if st.button("Request PO - SPV", icon=":material/description:", use_container_width=True, key="nav_spv"):
        st.session_state['page'] = 'spv'; st.rerun()
    if st.button("PO Simulator - SPV", icon=":material/calculate:", use_container_width=True, key="nav_po_spv"):
        st.session_state['page'] = 'po_spv'; st.rerun()

    if st.button("PO Simulator - RSA", icon=":material/lock:", use_container_width=True, key="nav_po"):
        # Login RSA bertahan sehari: token di URL (query param) tetap ada walau halaman di-refresh
        if _rsa_token_valid():
            st.session_state['rsa_authenticated'] = True
            st.session_state['page'] = 'po_changer'
        else:
            st.session_state.pop('rsa_authenticated', None)
            st.session_state['page'] = 'po_changer_login'
        st.rerun()

    if st.button("Modify File", icon=":material/edit:", use_container_width=True, key="nav_modify"):
        st.session_state['page'] = 'modify'; st.rerun()
    

    # Shared constants used in PO simulation pages
    _MANUAL_REJECT_APPROVAL = []
    _MANUAL_REJECT_NO_TOL = []
    _LIMITED_SKUS_QTY = []
    ___MAX_QTY_LIMIT = 500
    _REJECTED_SKUS_1 = []
    __REGION_LIST_1 = ["Central Sumatera","Northern Sumatera","Jakarta (Csa)","West Kalimantan","South Kalimantan","East Kalimantan"]
    __REJECTED_SKUS_2 = []
    _REGION_LIST_2 = []
    _STOP_PO_SKU_ALLOWED_REGION = {"G2G-176": [
        'Bali Nusa Tenggara', 'Northern East Java','Southern East Java','Northern Sulawesi','Southern Sulawesi','Maluku Papua',
        'East Kalimantan', 'South Kalimantan'],
                "" :  ["CENTRAL JAVA 1", "CENTRAL JAVA 2", "CENTRAL JAVA 3", "NORTH CENTRAL JAVA", "SOUTH CENTRAL JAVA", "WEST JAVA", "JABODETABEK"] }
    VITA_C_INC_STOP = [
        "G2G-106", "G2G-110", "G2G-1445", "G2G-186", "G2G-193", "G2G-1945", "G2G-20900", "G2G-222", "G2G-254", "G2G-255", "G2G-27300", "G2G-29700", "G2G-325000", "G2G-325005", "G2G-3271", "G2G-800",
        'G2G-212','G2G-213','G2G-214','G2G-215','G2G-216','G2G-217','G2G-218']
    STOP_PO_BB= ["BXS003001", "BXS012001", "BXS006001", "BXS009001","BXS005001", "BXS004001", "BXS017001",
"BXS015" , "BXS014", "BXS013", "BXS008001"]
    st.markdown("<div style='height:40px;'></div>", unsafe_allow_html=True)
    st.divider()

    if st.button("Logout", icon=":material/logout:", key="logout_btn", use_container_width=True):
        st.session_state["authenticated"] = False
        st.session_state.pop('rsa_authenticated', None)
        st.query_params.pop("rsa_t", None)
        for k in ("raw_df","data_source","source_type"):
            st.session_state.pop(k, None)
        st.rerun()
    st.markdown(f"<div class='sb-foot' style='font-size:.7rem;margin:1rem .3rem 0;'>Last updated: {datetime.now().strftime('%d %b %Y %H:%M')}</div>", unsafe_allow_html=True)


# PO SIMULATOR LOGIC - RSA PAGE--------------->>


def _run_po_simulation(sim_df, sku_col, qty_col, dist_col,
                       manual_reject_approval, manual_reject_no_tol,
                       rejected_skus_1, _region_list_1,
                       _rejected_skus_2, region_list_2,
                       limited_skus_qty, __MAX_QTY_LIMIT):
    sim_df[qty_col] = pd.to_numeric(sim_df[qty_col], errors="coerce")
    sim_df = sim_df.dropna(subset=[qty_col])
    sim_df = sim_df[sim_df[qty_col] > 0].copy()
    sim_df[dist_col] = sim_df[dist_col].astype(str).str.strip().str.upper()
    sim_df[sku_col] = sim_df[sku_col].astype(str).str.strip().str.upper()
    sim_df = sim_df.rename(columns={dist_col:"Distributor", sku_col:"Customer SKU Code", qty_col:"PO Qty"})

   
    dup_check = sim_df.groupby(["Distributor","Customer SKU Code"]).size()
    n_dup = (dup_check > 1).sum()
    if n_dup > 0:
        st.info(f"ℹ️ {n_dup} SKU duplikat ditemukan — QTY-nya digabung (sum) per Distributor+SKU.")
    sim_df = sim_df.groupby(["Distributor","Customer SKU Code"], as_index=False)["PO Qty"].sum()

    sim_df["is_po_sku"] = True
    sim_df = sim_df[["Distributor","Customer SKU Code","PO Qty","is_po_sku"]]

    all_npd = []; excel_dfs = {}; brand_map = {}; zero_sugg_all = []
    zero_price_skus = get_zero_price_skus()
    prog = st.progress(0)
    distributors = sim_df["Distributor"].unique().tolist()
                           
    valid_dist = {c.upper().strip() for c in CUSTOMER_NAMES}
    invalid_dist = [d for d in distributors if d not in valid_dist]
    if invalid_dist:
        st.error(f"❌ Distributor tidak match ke master BQ: {invalid_dist}")
        from difflib import get_close_matches
        for d in invalid_dist:
            near = get_close_matches(d, list(valid_dist), n=2, cutoff=0.7)
            st.caption(f"  {d!r} → mirip: {near}")   


    for di, dist_name in enumerate(distributors):
        prog.progress((di+1)/len(distributors), f"Processing {dist_name}...")
        cur_po = sim_df[sim_df["Distributor"] == dist_name].copy()
        sku_list = cur_po["Customer SKU Code"].dropna().astype(str).str.strip().loc[lambda s: s.ne("") & s.str.lower().ne("nan")].unique().tolist()

        sku_df = get_sku_data(tuple(sku_list))
        stock_df = get_stock_data(dist_name, tuple(sku_list))

        if sku_df.empty and stock_df.empty:
            st.warning(f"Tidak ada data untuk distributor: {dist_name}"); continue

        sku_df = sku_df.rename(columns={"sku":"Customer SKU Code","price_for_distri":"SIP","product_name":"Product Name"})
        if "Customer SKU Code" in sku_df.columns:
            sku_df["Customer SKU Code"] = sku_df["Customer SKU Code"].astype(str).str.strip().str.upper()
        if "sku" in stock_df.columns:
            stock_df = stock_df.rename(columns={"sku":"Customer SKU Code"})
        if "Customer SKU Code" in stock_df.columns:
            stock_df["Customer SKU Code"] = stock_df["Customer SKU Code"].astype(str).str.strip().str.upper()
        stock_df = stock_df.drop(columns=["distributor","Distributor","product_name"], errors="ignore")

        skus_in_sku = set(sku_df["Customer SKU Code"].tolist()) if not sku_df.empty else set()
        skus_in_stock = set(stock_df["Customer SKU Code"].tolist()) if not stock_df.empty else set()
        skus_not_found = set(sku_list) - (skus_in_sku | skus_in_stock)
        if skus_not_found:
            skus_clean = [s for s in skus_not_found if s and pd.notna(s) and str(s).strip()]
            if skus_clean:
                st.warning(f"SKU tidak ditemukan ({dist_name}): {', '.join(sorted(skus_clean))}")

        res_df = pd.merge(cur_po, sku_df, on="Customer SKU Code", how="left")
        res_df["SIP"] = pd.to_numeric(res_df.get("SIP", 0), errors="coerce").fillna(0)
        res_df["PO Value"] = res_df["SIP"] * res_df["PO Qty"]
        res_df = pd.merge(res_df, stock_df, on="Customer SKU Code", how="outer")
        res_df["Distributor"] = dist_name

        miss_pn = res_df["Product Name"].isna()
        if miss_pn.any():
            extra_skus = res_df.loc[miss_pn, "Customer SKU Code"].unique().tolist()
            extra_df = get_sku_data(tuple(extra_skus))
            if not extra_df.empty:
                extra_df = extra_df.rename(columns={"sku":"Customer SKU Code","product_name":"Product Name","price_for_distri":"SIP"})
                extra_df["Customer SKU Code"] = extra_df["Customer SKU Code"].astype(str).str.strip().str.upper()
                name_map = extra_df.set_index("Customer SKU Code")["Product Name"].to_dict()
                res_df.loc[miss_pn, "Product Name"] = res_df.loc[miss_pn, "Customer SKU Code"].map(name_map)
                if "SIP" in extra_df.columns:
                    sip_map = extra_df.set_index("Customer SKU Code")["SIP"].to_dict()
                    miss_sip = res_df["SIP"].isna() | (res_df["SIP"] == 0)
                    res_df.loc[miss_sip, "SIP"] = res_df.loc[miss_sip, "Customer SKU Code"].map(sip_map)

        npd_df = get_npd_data(tuple(res_df["Customer SKU Code"].unique().tolist()))
        cur_npd = npd_df["sku"].unique().tolist() if not npd_df.empty else []
        all_npd = list(set(all_npd + cur_npd))
        npd_sku_upper = [s.upper() for s in cur_npd]

        res_df["is_po_sku"] = res_df["is_po_sku"].astype("boolean").fillna(False)
        for fc in ["PO Qty","PO Value","total_stock","buffer_plan_by_lm_qty_adj","avg_weekly_st_lm_qty","buffer_plan_by_lm_val_adj","remaining_allocation_qty_region","woi_end_of_month_by_lm"]:
            if fc in res_df.columns:
                res_df[fc] = pd.to_numeric(res_df[fc], errors="coerce").fillna(0)

        # SKU tanpa supply control di offline stock / product master -> UNAVAILABLE
        if "supply_control_status_gt" not in res_df.columns:
            res_df["supply_control_status_gt"] = np.nan
        _sc_blank = (res_df["supply_control_status_gt"].isna()
                     | res_df["supply_control_status_gt"].astype(str).str.strip().str.lower().isin(["", "nan", "none", "null", "<na>"]))
        res_df.loc[_sc_blank, "supply_control_status_gt"] = "UNAVAILABLE"

        res_df["SIP"] = pd.to_numeric(res_df["SIP"], errors="coerce").fillna(0)
        zv =(res_df["buffer_plan_by_lm_val_adj"] == 0) & (res_df["buffer_plan_by_lm_qty_adj"] > 0) & (res_df["SIP"] > 0)
        res_df.loc[zv, "buffer_plan_by_lm_val_adj"] = res_df.loc[zv, "SIP"] * res_df.loc[zv, "buffer_plan_by_lm_qty_adj"]

        # --- OOS Sell Out logic ---
 
        _dist_code = ""
        if "distributor_code" in stock_df.columns:
            _codes = stock_df["distributor_code"].dropna().unique()
            if len(_codes) > 0:
                _dist_code = str(_codes[0]).strip().upper()

        if not _dist_code:
            st.warning(f"⚠️ distributor_code tidak ditemukan untuk {dist_name}, target SO dilewati.")

        # Target SO = MAX per SKU antara sheet baru (get_target_so_new) dan sheet lama (data_type = TARGET_SO_DATA_TYPE).
        # SKU yang hanya ada di salah satu sheet tetap dipakai apa adanya.
        _target_new = get_target_so_new(dist_name)
        _target_old = (get_target_so(_dist_code, datetime.now().month, data_type=TARGET_SO_DATA_TYPE)
                       if _dist_code else pd.DataFrame())
        _parts = [t[["sku", "target_so"]] for t in (_target_new, _target_old) if t is not None and not t.empty]
        if _parts:
            _target_df = pd.concat(_parts, ignore_index=True).groupby("sku", as_index=False)["target_so"].max()
        else:
            _target_df = pd.DataFrame(columns=["sku", "target_so"])
        _actual_so_df = get_actual_so(_dist_code) if _dist_code else pd.DataFrame()
        _target_si_df = get_target_si(_dist_code, datetime.now().month) if _dist_code else pd.DataFrame()
        _actual_si_df = get_actual_si(_dist_code) if _dist_code else pd.DataFrame()
        res_df = apply_oos_sellout_logic(res_df, _target_df,
                                         actual_so_df=_actual_so_df,
                                         target_si_df=_target_si_df,
                                         actual_si_df=_actual_si_df)


#STOP PO BB-------------------------------
        STOP_PO_BB_NORM = set(s.strip().upper() for s in STOP_PO_BB)
        sku_norm = res_df["Customer SKU Code"].astype(str).str.strip().str.upper()
        is_bodibreze = res_df["Product Name"].str.lower().str.contains("bodibreze", case=False, na=False)
        is_in_allowlist = sku_norm.isin(STOP_PO_BB_NORM)

        mask_stop = ~is_bodibreze & is_in_allowlist
        res_df.loc[mask_stop, "supply_control_status_gt"] = "Stop PO"


  
        # --------------------------

        bp = res_df.get("buffer_plan_by_lm_qty_adj", pd.Series([0]*len(res_df), index=res_df.index))
        res_df = res_df[(res_df["PO Qty"] > 0) | (bp > 0)].copy()
        
        for sku, allowed_regions in _STOP_PO_SKU_ALLOWED_REGION.items():
            allowed_up = [r.upper() for r in allowed_regions]
            sku_mask = res_df["Customer SKU Code"] == sku
            region_allowed = res_df["region"].str.upper().isin(allowed_up)
            res_df.loc[sku_mask & ~region_allowed, "supply_control_status_gt"] = "Stop PO"

##-------------------------------
        sugg_mask = res_df["is_po_sku"] == False
        sc_s = res_df.get("supply_control_status_gt", pd.Series([""]*len(res_df), index=res_df.index))
        ra_s = res_df.get("remaining_allocation_qty_region", pd.Series([0]*len(res_df), index=res_df.index))
        bp_s = res_df.get("buffer_plan_by_lm_qty_adj", pd.Series([0]*len(res_df), index=res_df.index))

        excl = (res_df["Customer SKU Code"].isin(skus_not_found) |
                ((ra_s < 0) & _alloc_applies(res_df["Customer SKU Code"])) |   # negative alloc hanya utk SKU NPD (NPD_ALLOC_SKUS)
                sc_s.str.upper().isin(["STOP PO","DISCONTINUED","OOS","UNAVAILABLE"]) |
                (res_df["Customer SKU Code"].isin(limited_skus_qty) & (bp_s > __MAX_QTY_LIMIT)) |
                (bp_s == 0))
        if rejected_skus_1:
            reg_up = [r.upper() for r in __REGION_LIST_1]
            reg_s = res_df.get("region", pd.Series([""]*len(res_df), index=res_df.index))
            excl = excl | (res_df["Customer SKU Code"].isin(rejected_skus_1) & ~reg_s.str.upper().isin(reg_up))
        res_df = res_df[~(sugg_mask & excl)].copy()

        avg = res_df.get("avg_weekly_st_lm_qty", pd.Series([0]*len(res_df), index=res_df.index))
        stk = res_df.get("total_stock", pd.Series([0]*len(res_df), index=res_df.index))
        bp2 = res_df.get("buffer_plan_by_lm_qty_adj", pd.Series([0]*len(res_df), index=res_df.index))
        res_df["WOI PO Original"] = calculate_woi(stk, res_df["PO Qty"], avg)
        bp_fin = pd.to_numeric(res_df["sugg_qty_final"], errors="coerce").fillna(0)
        res_df["WOI Suggest"] = calculate_woi(stk, bp_fin, avg)
        res_df["Current WOI"] = calculate_woi(stk, 0, avg)

        ra2 = res_df.get("remaining_allocation_qty_region", pd.Series([0]*len(res_df), index=res_df.index))
        sc2 = res_df.get("supply_control_status_gt", pd.Series([""]*len(res_df), index=res_df.index))
        bp3 = res_df.get("buffer_plan_by_lm_qty_adj", pd.Series([0]*len(res_df), index=res_df.index))
        bp_fin = pd.to_numeric(res_df["sugg_qty_final"], errors="coerce").fillna(0)
        avg2 = res_df.get("avg_weekly_st_lm_qty", pd.Series([0]*len(res_df), index=res_df.index))

#-----------------KLO MAU TAMBAH KOLOM BARU---------------

        conds = [
            res_df["Customer SKU Code"].isin(zero_price_skus), #1
            res_df["Customer SKU Code"].isin(skus_not_found), #2
            res_df["Customer SKU Code"].isin(limited_skus_qty) & (res_df["PO Qty"] > __MAX_QTY_LIMIT), #3
            (ra2 < 0) & _alloc_applies(res_df["Customer SKU Code"]), #4  (hanya SKU NPD_ALLOC_SKUS)
            res_df["is_po_sku"] == False, #5
            (res_df["Customer SKU Code"].isin(VITA_C_INC_STOP) 
             &((res_df["region"].astype(str).str.lower().str.contains("sulawesi", case=False, na=False)) |(res_df["region"].astype(str).str.lower().str.contains("maluku", case=False, na=False)))), #6
            sc2.str.upper().isin(["STOP PO","DISCONTINUED","OOS","UNAVAILABLE"]), #9
            ((avg2 == 0) & (bp_fin == 0) & ~res_df["Customer SKU Code"].str.upper().isin(npd_sku_upper) & ~sc2.str.upper().isin(["STOP PO","DISCONTINUED","OOS"])), #10
            bp_fin == 0, #11
            (res_df["PO Qty"] > bp_fin)  , #12
            res_df["PO Qty"] < bp_fin, #13
            res_df["PO Qty"] == bp_fin, #14
        ]
        choices = [
            "Price Not Available Yet",                              #1
            "Reject (SKU Not Found in System)",                     #2
            f"Reject (Exceeds Qty Limit of {__MAX_QTY_LIMIT})",      #3
            "Reject (Negative Allocation)",                          #4
            "Additional Suggestion",                                 #5
            "Reject (Sulawesi Only)",                              #6
            "Reject",                                                 #9
            "Proceed",                                                #10
            "Reject",                                                 #11
            "Reject with suggestion",                                 #12
            "Proceed with suggestion",                                #13
            "Proceed",                                                 #14
        ]
        res_df["Remark"] = np.select(conds, choices, default="N/A (Missing Data)")
        res_df = res_df.rename(columns={
            "Customer SKU Code":"SKU","assortment":"Assortment","supply_control_status_gt":"Supply Control",
            "total_stock":"Total Stock (Qty)","avg_weekly_st_lm_qty":"Avg Weekly Sales LM (Qty)",
            "buffer_plan_by_lm_qty_adj":"Suggested PO buffer","buffer_plan_by_lm_val_adj":"Suggested PO Value",
            "WOI PO Original":"WOI (Stock + PO Ori)","WOI Suggest":"WOI After Buffer (Stock + Suggested Qty)",
            "woi_end_of_month_by_lm":"Stock + Suggested Qty WOI (Projection at EOM)",
            "remaining_allocation_qty_region":"Remaining Allocation (By Region)",
            "target_so":"Target SO",
            "sugg_qty_so":"Suggested QTY SO",
            "target_si":"Target SI",
            "actual_si_mtd":"Actual SI MTD",
            "sugg_qty_si":"Suggested QTY SI",
            "sugg_qty_final":"Suggested QTY Final",
        })
        if rejected_skus_1:
            res_df = apply_sku_rejection_rules(rejected_skus_1, res_df, __REGION_LIST_1, is_in=False)
        if __REJECTED_SKUS_2:
            res_df = apply_sku_rejection_rules(__REJECTED_SKUS_2, res_df, region_list_2, is_in=False)
        
        res_df = add_woi_threshold_status(res_df, dist_name, get_max_monthly_st_ytd())
        res_df = add_first_po_date(res_df)
        res_df = add_national_alloc_total(res_df)
        res_df = add_national_alloc_status(res_df)
        res_df = additional_suggestion(res_df)

        res_df["RSA Notes"] = ""
        res_df["Suggested Value Final"] = (
            pd.to_numeric(res_df["SIP"], errors="coerce").fillna(0)
            * pd.to_numeric(res_df["Suggested QTY Final"], errors="coerce").fillna(0)
        )
        moq_df_lookup = check_moq()
        if not moq_df_lookup.empty:
            moq_map_lookup = (moq_df_lookup.assign(sku=moq_df_lookup["sku"].astype(str).str.strip().str.upper())
                                            .set_index("sku")["MOQ"].to_dict())

            sku_upper = res_df["SKU"].astype(str).str.strip().str.upper()
            moq_lookup_val =  sku_upper.map(moq_map_lookup).astype(float) 
            po_qty_val = pd.to_numeric(res_df["PO Qty"], errors="coerce")

            # <50 pcs: wajib kelipatan inner pcs. >=50 pcs: tidak wajib (hanya direkomendasikan)
            is_multiple = np.mod(po_qty_val, moq_lookup_val) == 0
            under_moq_mask = (po_qty_val < 50) & ~is_multiple & (moq_lookup_val > 0) &(po_qty_val < moq_lookup_val)
            suggested_qty = np.ceil(po_qty_val / moq_lookup_val) * moq_lookup_val

            res_df["MOQ"] = moq_lookup_val
            res_df["Check MOQ"] = np.select(
                [
                    moq_lookup_val.isna(),
                    under_moq_mask,
                ],
                [
                    "MOQ Not Found",
                    "Under MOQ",
                ],
                default="SAFE MOQ"
            )
            res_df["Suggested Min Order Qty"] = np.where(under_moq_mask, suggested_qty, np.nan)
        else:
            res_df["MOQ"] = np.nan
            res_df["Check MOQ"] = "MOQ Not Found"
            res_df["Suggested Min Order Qty"] = np.nan

        # Region Sulawesi / Maluku Papua (pakai contains, sama dengan logic Remark "Reject (Sulawesi Only)"):
        # SKU yang kena "Reject (Sulawesi Only)" dikecualikan dari cek MOQ, sama seperti Stop PO / Discontinued
        _reg_s = res_df["region"].astype(str).str.lower() if "region" in res_df.columns else pd.Series("", index=res_df.index)
        _is_sulmal = _reg_s.str.contains("sulawesi", na=False) | _reg_s.str.contains("maluku", na=False) | _reg_s.str.contains("papua", na=False)
        _is_sul_only = _is_sulmal & res_df["Remark"].astype(str).str.strip().str.lower().eq("reject (sulawesi only)")
        is_stop = (res_df["Supply Control"].astype(str).str.upper().isin(["STOP PO", "DISCONTINUED", "UNAVAILABLE"])
                   | _is_sul_only)
        res_df.loc[is_stop, "Check MOQ"] = ""
        res_df.loc[is_stop, "Suggested Min Order Qty"] = np.nan

#----------------PENAMAAN KOLOM", jika mau tambah kolom
        out_cols = ["Distributor","SKU","Product Name","Assortment","Supply Control",
                    "Avg Weekly Sales LM (Qty)","Total Stock (Qty)","Current WOI",
                    "MIN PO","PO Qty","PO Value","WOI (Stock + PO Ori)","WOI STANDARD","80% Max ST YTD","WOI Threshold","WOI Threshold Status","Remark",
                    "Suggested PO buffer","Suggested PO Value",
                    "Target SO","Suggested QTY SO","Target SI",#"Actual SI MTD",
                    "Suggested QTY SI","Suggested QTY Final","Suggested Value Final",
                    "WOI After Buffer (Stock + Suggested Qty)",
                    "Stock + Suggested Qty WOI (Projection at EOM)",
                    "Remaining Allocation (By Region)","National Alloc Total (SKU)","National PO MTD (SKU)","National Alloc %","National Alloc Status","is_po_sku","RSA Notes", "MOQ", "Check MOQ"]

        # brand ditangkap terpisah (tidak masuk output PO Simulator), khusus untuk Section 8
        if "brand" in res_df.columns:
            _bm = res_df.set_index(res_df["SKU"].astype(str).str.upper())["brand"].dropna().to_dict()
            brand_map.update(_bm)

        res_df = res_df.rename(columns={"woi_standard": "WOI STANDARD"})
        res_df = res_df.reindex(columns=out_cols)
        res_df.sort_values(by=["is_po_sku","SKU"], ascending=[False,True], inplace=True)
        zero_sugg = res_df[(res_df["Suggested PO buffer"] == 0) & (res_df["is_po_sku"] == True)][["SKU","Product Name","PO Qty","Suggested PO buffer","Remark"]]
        if not zero_sugg.empty:
            zero_sugg_all.append(zero_sugg.assign(Distributor=dist_name))

        excel_dfs[dist_name] = res_df.copy()

    prog.progress(1.0, "Selesai")
    if zero_sugg_all:
        _zs = pd.concat(zero_sugg_all, ignore_index=True)
        with st.expander(f"ℹ️ {len(_zs)} SKU dengan Suggested PO Qty = 0 (detail)", expanded=False):
            st.dataframe(_zs[["Distributor", "SKU", "Product Name", "PO Qty", "Suggested PO buffer", "Remark"]],
                         use_container_width=True, hide_index=True)
            
    missing_dist = [d for d in distributors if d not in excel_dfs]
    if missing_dist:
        st.error(f"⚠️ **{len(missing_dist)} distributor TIDAK diproses** (tidak ada data SKU/Stock di BigQuery): {', '.join(missing_dist)}")
    return excel_dfs, all_npd, brand_map

PO_TEMPLATE_COLS = [
    'Distributor','SKU','Product Name','Assortment','Supply Control',
    'Avg Weekly Sales LM (Qty)','Total Stock (Qty)','Current WOI',
    'PO Qty','PO Value','WOI (Stock + PO Ori)','Remark',
    'Suggested PO buffer','Suggested PO Value',
    'WOI After Buffer (Stock + Suggested Qty)',
    'Stock + Suggested Qty WOI (Projection at EOM)',
    'Remaining Allocation (By Region)','RSA Notes','MOQ', 'Check MOQ',
]
PO_IMG_COLS = PO_TEMPLATE_COLS[0:4] + PO_TEMPLATE_COLS[6:14]
PO_COLS_copy = PO_TEMPLATE_COLS[:14]

# ===== PI Validation helpers =====
@st.cache_data(ttl=600, show_spinner=False)
def fetch_pi_anomaly() -> pd.DataFrame:
    client = get_bq_client()
    query = f"""
        SELECT
            UPPER(distributor_name)                                          AS distributor_name,
            file_name,
            MAX(DATE(record_time))                                           AS record_date,
            COUNT(DISTINCT reference_cust_order_no)                          AS cnt_ref,
            STRING_AGG(DISTINCT CAST(reference_cust_order_no AS STRING), '|'
                       ORDER BY CAST(reference_cust_order_no AS STRING))     AS ref_list,
            MAX(validation_by_rsa)                                           AS validation_by_rsa
        FROM `{TEST_TABLE}`
        WHERE reference_cust_order_no IS NOT NULL
          AND file_name IS NOT NULL AND file_name != ''
        GROUP BY 1, 2
        HAVING COUNT(DISTINCT reference_cust_order_no) > 1
        ORDER BY distributor_name, file_name
    """
    try:
        return client.query(query).to_dataframe()
    except Exception as e:
        st.warning(f"⚠️ Gagal fetch PI Validation: {e}")
        return pd.DataFrame()


def fetch_existing_maps(*_a, **_k) -> dict:
    return {}


def _update_pi_validation(
    distributor_name: str,
    file_name: str,
    validation_text: str,
    selected_refs: list[str],
    primary_ref: str,
    candidate_refs: list[str],
) -> bool:
    if not primary_ref or primary_ref not in candidate_refs:
        st.error(f"PI '{primary_ref}' tidak valid untuk {distributor_name} / {file_name}.")
        return False
    try:
        client = get_bq_client()
        col_type = next(f.field_type for f in client.get_table(TEST_TABLE).schema
                        if f.name == "reference_cust_order_no")
        _num = col_type in ("INTEGER", "INT64")
        _ptype = "INT64" if _num else "STRING"
        _pval = int(primary_ref) if _num else str(primary_ref)
        client.query(
            f"""
            UPDATE `{TEST_TABLE}`
            SET order_no_mapped_from = IF(order_no_mapped_from IS NULL AND reference_cust_order_no != @primary,
                                        CAST(reference_cust_order_no AS STRING), order_no_mapped_from),
                order_no_mapped_at = IF(IFNULL(validation_by_rsa, '') != @note OR reference_cust_order_no != @primary,
                                        CURRENT_TIMESTAMP(), order_no_mapped_at),
                reference_cust_order_no = @primary,
                validation_by_rsa = @note
            WHERE UPPER(distributor_name) = UPPER(@dist)
              AND file_name = @file
              AND reference_cust_order_no IS NOT NULL
            """,
            job_config=bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("dist", "STRING", distributor_name),
                bigquery.ScalarQueryParameter("file", "STRING", file_name),
                bigquery.ScalarQueryParameter("primary", _ptype, _pval),
                bigquery.ScalarQueryParameter("note", "STRING", validation_text),
            ]),
        ).result()
        return True
    except Exception as e:
        st.error(f"Gagal update PI Validation ({distributor_name} / {file_name}): {e}")
        return False


@st.dialog("Confirm PI Validation")
def _confirm_pi_save_dialog(rows: list):
    # Peringatan sebelum UPDATE ke BigQuery. Yes -> simpan; Cancel -> tutup tanpa menyimpan.
    st.markdown(
        f"<div style='background:#FFF8E1;border:1px solid #F5D77A;border-radius:14px;padding:14px 16px;'>"
        f"<div style='font-weight:800;color:#8A5A00;margin-bottom:4px;'>⚠️ Please double-check before saving</div>"
        f"<div style='color:#444;font-size:.9rem;line-height:1.5;'>"
        f"<b>{len(rows)}</b> file will be updated in the table. All rows of each file will have their "
        f"<code>reference_cust_order_no</code> replaced with the selected PI. "
        f"Make sure the selected PI is the valid one. This overwrites existing data and cannot be undone from this page."
        f"</div></div>",
        unsafe_allow_html=True,
    )
    ok = st.checkbox("I have checked the selected PI numbers", key="chk_pi_save_confirm")
    c_no, c_yes = st.columns(2)
    if c_no.button("Cancel", use_container_width=True, key="btn_pi_save_no"):
        st.rerun()
    if c_yes.button("Yes, save", type="primary", use_container_width=True,
                    disabled=not ok, key="btn_pi_save_yes"):
        _saved, _skipped = 0, 0
        for row in rows:
            if not row["Selected Refs"]:
                _skipped += 1
                continue
            if _update_pi_validation(row["Distributor"], row["File"], row["Validation by RSA"].strip(),
                                     row["Selected Refs"], row["Primary Ref"], row["Candidate Refs"]):
                _saved += 1
        if _saved:
            fetch_pi_anomaly.clear()
            msg = f"✅ {_saved} file berhasil di-map (one-to-many)."
            if _skipped:
                msg += f" ({_skipped} file dilewati karena belum ada PI yang dicentang.)"
            st.session_state["pi_flash"] = msg
            st.rerun()
        else:
            st.info("Tidak ada perubahan — pilih nomor PI dulu.")


def _render_pi_validation():

    st.markdown(
        """<div class="pipeline-step active">
               <strong>PI Validation — Double Reference Order No (Semua Distributor)</strong>
           </div>""",
        unsafe_allow_html=True,
    )

    # pesan hasil save (tetap tampil setelah st.rerun)
    _flash = st.session_state.pop("pi_flash", None)
    if _flash:
        st.success(_flash)

    anomaly_df = fetch_pi_anomaly()

    if anomaly_df.empty:
        st.success("Semua file hanya memiliki 1 Reference Order No.")
        return

    st.warning(
        f"⚠️ **{len(anomaly_df)} file** memiliki lebih dari 1 `reference_cust_order_no` "
        f"dari {anomaly_df['distributor_name'].nunique()} distributor."
    )
    st.caption(
        "Pilih satu atau banyak nomor PI yang sah (default: semua reference_cust_order_no unik dari file). "
        "PI pertama yang dipilih ditulis ke kolom utama; semua yang dipilih disimpan di tabel link."
    )

    st.markdown("""
    <style>
    div[data-testid="stHorizontalBlock"] { gap: 0.4rem !important; }
    .pi-row-text { font-size: 0.68rem; line-height: 1.1; margin: 0; padding-top: 0.5rem; white-space: normal; overflow-wrap: anywhere; }
    .pi-row-header { font-size: 0.7rem; font-weight: 700; margin: 0; white-space: nowrap; }
    div[data-baseweb="select"] { font-size: 0.7rem; min-height: 2rem; }
    .st-key-pi_table div[data-baseweb="select"] * { font-size: 0.7rem !important; }
    .stTextInput input { font-size: 0.7rem; padding: 0.25rem 0.5rem; height: 2rem; }

    /* scroll horizontal untuk seluruh tabel PI (header + semua baris dalam 1 container) */
    .st-key-pi_table { overflow-x: auto; padding-bottom: .5rem; }
    .st-key-pi_table div[data-testid="stColumn"],
    .st-key-pi_table div[data-testid="stColumn"] div[data-testid="stMarkdownContainer"] {
        min-width: 0 !important; overflow-wrap: anywhere !important; }
    .st-key-pi_table .pi-row-text, .st-key-pi_table div[data-testid="stMarkdownContainer"] p.pi-row-text {
        font-size: 0.62rem !important; line-height: 1.15 !important;
        white-space: normal !important; overflow-wrap: anywhere !important; word-break: break-word !important; }
    .st-key-pi_table .pi-row-header, .st-key-pi_table div[data-testid="stMarkdownContainer"] p.pi-row-header {
        font-size: 0.66rem !important; white-space: nowrap !important; }
    /* panel opsi dropdown ref saja: tampil penuh tanpa "..." */
    div[data-baseweb="popover"] li[role="option"] { white-space: nowrap !important; }
    /* tag multiselect PI: tampilkan nama PI penuh (tanpa "...") */
    div[data-baseweb="tag"] { max-width: 100% !important; height: auto !important; }
    div[data-baseweb="tag"] span { max-width: none !important; overflow: visible !important;
                                   text-overflow: clip !important; white-space: nowrap !important; }
    </style>
    """, unsafe_allow_html=True)

    _NOTE_OPTIONS = ["Not mapped", "Mapping PI by RSA", "Others"]

    _dist_opts = sorted(anomaly_df["distributor_name"].astype(str).str.strip().str.upper().unique())
    _month_series = pd.to_datetime(anomaly_df["record_date"], errors="coerce").dt.strftime("%Y-%m")
    _month_opts = sorted(_month_series.dropna().unique(), reverse=True)
    _fc1, _fc2 = st.columns(2)
    _dist_filter = _fc1.multiselect("🔎 Filter Distributor", options=_dist_opts, key="pi_filter_dist",
                                    placeholder="Semua distributor")
    _month_filter = _fc2.multiselect("📅 Filter Month", options=_month_opts, key="pi_filter_month",
                                     placeholder="Semua bulan")
    _all_anomaly_df = anomaly_df
    if _dist_filter:
        anomaly_df = anomaly_df[anomaly_df["distributor_name"].astype(str).str.strip().str.upper().isin(_dist_filter)]
    if _month_filter:
        anomaly_df = anomaly_df[_month_series.reindex(anomaly_df.index).isin(_month_filter)]
    if _dist_filter or _month_filter:
        st.caption(f"Menampilkan {len(anomaly_df)} dari {len(_all_anomaly_df)} file. "
                   "Save hanya menyimpan baris yang sedang tampil.")
        if anomaly_df.empty:
            st.info("Tidak ada file untuk filter ini.")
            return
    _headers = ["Distributor", "File", "Date", "Jumlah Ref", "PI yang di-map ✏️",
                "Validation by RSA ✏️", "Catatan (jika Others)"]
    _CH = 6.6  # perkiraan px per karakter (font 0.62rem; teks panjang otomatis wrap)
    def _fit(hdr, vals, minpx=0, maxpx=320):
        # kalau isi lebih panjang dari maxpx, teks turun ke baris berikutnya (wrap)
        return min(maxpx, max(minpx, _CH * max([len(hdr)] + [len(str(v)) for v in vals]) + 24))
    _col_widths = [
        _fit(_headers[0], anomaly_df["distributor_name"].astype(str).str.strip().str.upper()),
        _fit(_headers[1], anomaly_df["file_name"].astype(str).str.strip()),
        _fit(_headers[2], ["0000-00-00"]),
        _fit(_headers[3], []),
        _fit(_headers[4], [r for rl in anomaly_df["ref_list"].astype(str) for r in rl.split("|")], 200, 420) + 30,
        _fit(_headers[5], ["Mapping PI by RSA"], 170),
        _fit(_headers[6], [], 200),
    ]
    st.markdown(
        f"<style>.st-key-pi_table div[data-testid='stHorizontalBlock']"
        f"{{min-width:{int(sum(_col_widths) + 8 * len(_col_widths))}px;flex-wrap:nowrap !important;}}"
        f".st-key-pi_table div[data-testid='stColumn']{{min-width:0 !important;}}</style>",
        unsafe_allow_html=True,
    )

    existing_maps = {}
    try:
        existing_maps = fetch_existing_maps(
            get_bq_client(),
            anomaly_df["distributor_name"].astype(str).tolist(),
            anomaly_df["file_name"].astype(str).tolist(),
        )
    except Exception as e:
        st.warning(f"⚠️ Gagal memuat mapping PI yang sudah tersimpan: {e}")

    _pending_rows = []
    with st.container(key="pi_table"):
        h = st.columns(_col_widths, gap="small")
        for col, txt in zip(h, _headers):
            col.markdown(f"<p class='pi-row-header'>{txt}</p>", unsafe_allow_html=True)

        for i, anom_row in anomaly_df.iterrows():  # i = index asli, stabil walau difilter
            _dist = str(anom_row["distributor_name"]).strip().upper()
            _file = str(anom_row["file_name"]).strip()
            _refs = list(dict.fromkeys(r.strip() for r in str(anom_row.get("ref_list") or "").split("|") if r.strip()))
            _existing_note = str(anom_row.get("validation_by_rsa") or "").strip()
            _saved = existing_maps.get((_dist, _file), {})
            _default_selected = [r for r in _saved.get("selected", []) if r in _refs] or list(_refs)
            _default_primary = _saved.get("primary") if _saved.get("primary") in _default_selected else (
                _default_selected[0] if _default_selected else None
            )
            if _saved.get("note"):
                _existing_note = _saved["note"]

            if not _existing_note or _existing_note in ("Not mapped", "Others"):
                _default_choice, _default_manual = "Not mapped", ""
            elif _existing_note == "Mapping PI by RSA":
                _default_choice, _default_manual = "Mapping PI by RSA", ""
            else:
                _default_choice, _default_manual = "Others", _existing_note

            _rec_date = anom_row.get("record_date")
            _rec_date = "-" if pd.isna(_rec_date) else str(_rec_date)[:10]

            c1, c2, c_date, c3, c4, c6, c7 = st.columns(_col_widths, gap="small")
            with c1:
                st.markdown(f"<p class='pi-row-text'>{_dist}</p>", unsafe_allow_html=True)
            with c2:
                st.markdown(f"<p class='pi-row-text'>{_file}</p>", unsafe_allow_html=True)
            with c_date:
                st.markdown(f"<p class='pi-row-text'>{_rec_date}</p>", unsafe_allow_html=True)
            with c3:
                st.markdown(f"<p class='pi-row-text'>{int(anom_row.get('cnt_ref', 0))}</p>", unsafe_allow_html=True)
            with c4:
                _sel_idx = _refs.index(_default_primary) if _default_primary in _refs else 0
                ref_pick = st.selectbox(
                    "pi_map", options=_refs or ["(tidak ada PI)"], index=_sel_idx,
                    key=f"pi_sel_{i}_{_dist}_{_file}", label_visibility="collapsed",
                    disabled=not _refs,
                )
                ref_picks = [ref_pick] if _refs else []
            with c6:
                choice_pick = st.selectbox("note_choice", options=_NOTE_OPTIONS,
                                           index=_NOTE_OPTIONS.index(_default_choice),
                                           key=f"pi_choice_{i}_{_dist}_{_file}", label_visibility="collapsed")
            with c7:
                if choice_pick == "Others":
                    manual_val = st.text_input("manual_note", value=_default_manual,
                                               key=f"pi_manual_{i}_{_dist}_{_file}",
                                               label_visibility="collapsed", placeholder="Tulis catatan...")
                else:
                    manual_val = ""
                    st.markdown("<p class='pi-row-text'>—</p>", unsafe_allow_html=True)

            _pending_rows.append({
                "Distributor": _dist,
                "File": _file,
                "Selected Refs": list(ref_picks),
                "Primary Ref": ref_picks[0] if ref_picks else "",
                "Candidate Refs": list(_refs),
                "Validation by RSA": choice_pick if choice_pick != "Others" else manual_val.strip(),
            })

    st.divider()
    if st.button("💾 Save PI Validation", use_container_width=True, key="btn_save_pi_validation"):
        # "Not mapped" = user tidak mengubah -> tidak di-replace, tetap punya 2 ref
        _to_save = [r for r in _pending_rows if r["Validation by RSA"].strip() != "Not mapped"]
        if not _to_save:
            st.info("Tidak ada perubahan — pilih nomor PI dulu.")
        else:
            _confirm_pi_save_dialog(_to_save)

def _flag_po_downloaded():
    # Dipanggil saat user klik download apa pun -> Supply Control otomatis disimpan di step 8
    st.session_state["pending_auto_save_sc"] = True


@st.dialog("Confirm submit")
def _confirm_submit_dialog(n_rows: int):
    # Konfirmasi SEBELUM data Supply Control ditulis ke BigQuery.
    # Yes    -> set flag 'sc_confirmed_save', lalu rerun -> blok AUTO SAVE di step 8 yang menyimpan.
    # Cancel -> tutup dialog, tidak ada yang disimpan.
    st.markdown(
        f"<div style='text-align:center;'>"
        f"<p style='font-size:1.1rem;font-weight:700;margin:.2rem 0;'>Are you sure you want to submit?</p>"
        f"<p style='color:#555;margin:0 0 1rem;'>{n_rows} Supply Control rows will be saved to the table.</p>"
        f"</div>",
        unsafe_allow_html=True,
    )
    c_yes, c_no = st.columns(2)
    if c_yes.button("Yes, submit", use_container_width=True, type="primary", key="btn_confirm_submit_yes"):
        st.session_state["sc_confirmed_save"] = True
        st.rerun()
    if c_no.button("Cancel", use_container_width=True, key="btn_confirm_submit_no"):
        st.rerun()


@st.dialog("Successfully submitted to Table")
def _submitted_dialog(n_rows: int):
    # HTML ditulis TANPA indentasi di awal baris (indentasi 4+ spasi dianggap code block oleh markdown)
    _html = (
        "<style>"
        "@keyframes sc-bounce{0%,100%{transform:translateY(0) rotate(-6deg);}50%{transform:translateY(-14px) rotate(6deg);}}"
        "@keyframes sc-pop{0%,100%{transform:scale(1);}50%{transform:scale(1.25);}}"
        ".sc-emo1{display:inline-block;animation:sc-bounce 1s ease-in-out infinite;}"
        ".sc-emo2{display:inline-block;animation:sc-pop 1s ease-in-out infinite .25s;}"
        "</style>"
        '<div style="text-align:center;">'
        '<div style="font-size:5rem;line-height:1.2;"><span class="sc-emo1">🥳</span> <span class="sc-emo2">🎉</span></div>'
        '<p style="color:#1E8E3E;font-size:1.3rem;font-weight:800;margin:.5rem 0 .2rem;">Submitted!</p>'
        f'<p style="color:#555;margin:0 0 1rem;">{n_rows} Supply Control rows were saved successfully 🐥</p>'
        "</div>"
    )
    st.markdown(_html, unsafe_allow_html=True)
    st.markdown("""<style>
    .st-key-btn_close_submitted button{background:#D32F2F!important;border:1px solid #D32F2F!important;}
    .st-key-btn_close_submitted button:hover{background:#B71C1C!important;border-color:#B71C1C!important;}
    .st-key-btn_close_submitted button *{color:#FFFFFF!important;}
    </style>""", unsafe_allow_html=True)
    if st.button("Back", use_container_width=True, key="btn_close_submitted"):
        st.rerun()   # tutup dialog, kembali ke tampilan hasil sebelum popup


# =====================================================================
# SUPPLY CONTROL HISTORY (tab ke-3 PO Simulator - RSA)
# Satu "history" = satu file_name + calendar_date yang pernah disimpan ke TEST_TABLE.
# =====================================================================
@st.cache_data(ttl=60, show_spinner=False)
def fetch_sc_history(d_from, d_to, limit: int = 500) -> pd.DataFrame:
    """Filter berdasarkan tanggal simpan (record_time), inklusif d_from..d_to."""
    client = get_bq_client()
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("d1", "DATE", pd.Timestamp(d_from).date()),
        bigquery.ScalarQueryParameter("d2", "DATE", pd.Timestamp(d_to).date()),
    ])
    query = f"""
        SELECT file_name, calendar_date,
               COUNT(*)                         AS n_rows,
               COUNT(DISTINCT distributor_name) AS n_dist,
               SUM(po_qty)                      AS sum_po,
               SUM(final_qty)                   AS sum_final,
               MAX(record_time)                 AS last_saved,
               STRING_AGG(DISTINCT region, ', ' ORDER BY region) AS regions
        FROM `{TEST_TABLE}`
        WHERE DATE(record_time) BETWEEN @d1 AND @d2
        GROUP BY file_name, calendar_date
        ORDER BY last_saved DESC
        LIMIT {int(limit)}
    """
    return client.query(query, job_config=cfg).to_dataframe()


@st.cache_data(ttl=60, show_spinner=False)
def fetch_sc_history_detail(file_name: str, calendar_date) -> pd.DataFrame:
    client = get_bq_client()
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("f", "STRING", file_name),
        bigquery.ScalarQueryParameter("d", "DATE", pd.Timestamp(calendar_date).date()),
    ])
    query = f"""
        SELECT region, distributor_name, brand, sku, product_name, status_supply,
               po_qty, current_woi, allocation, final_qty
        FROM `{TEST_TABLE}`
        WHERE file_name = @f AND calendar_date = @d
        ORDER BY distributor_name, sku
    """
    return client.query(query, job_config=cfg).to_dataframe()


def _delete_sc_history(file_name: str, calendar_date) -> int:
    client = get_bq_client()
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("f", "STRING", file_name),
        bigquery.ScalarQueryParameter("d", "DATE", pd.Timestamp(calendar_date).date()),
    ])
    job = client.query(
        f"DELETE FROM `{TEST_TABLE}` WHERE file_name = @f AND calendar_date = @d",
        job_config=cfg,
    )
    job.result()
    return job.num_dml_affected_rows or 0


@st.dialog("Delete this history?")
def _delete_history_dialog(file_name: str, calendar_date, n_rows: int):
    from html import escape as _esc
    st.markdown(
        f"<div style='background:#FFF1F1;border:1px solid #F3B4B4;border-radius:14px;padding:14px 16px;'>"
        f"<div style='font-weight:800;color:#B3261E;margin-bottom:4px;'>⚠️ This action is permanent</div>"
        f"<div style='color:#444;font-size:.9rem;line-height:1.5;'>"
        f"<b>{n_rows}</b> Supply Control rows from file <b>{_esc(file_name)}</b> "
        f"({pd.Timestamp(calendar_date).strftime('%d %b %Y')}) will be deleted from table "
        f"<code>po_supply_control_g2g</code> and <b>cannot be restored</b>. "
        f"Deleted data will no longer be used as Supply Control context."
        f"</div></div>",
        unsafe_allow_html=True,
    )
    ok = st.checkbox("I understand and want to delete this history", key="chk_del_hist")
    c_no, c_yes = st.columns(2)
    if c_no.button("Cancel", use_container_width=True, key="btn_del_hist_no"):
        st.rerun()
    if c_yes.button("Delete permanently", type="primary", use_container_width=True,
                    disabled=not ok, key="btn_del_hist_yes"):
        try:
            n = _delete_sc_history(file_name, calendar_date)
            fetch_sc_history.clear()
            fetch_sc_history_detail.clear()
            st.session_state.pop("supply_control_saved", None)
            st.session_state.pop("hist_open", None)
            st.session_state["hist_toast"] = f"{n} rows from '{file_name}' deleted."
            st.rerun()
        except Exception as e:
            st.error(f"Failed to delete: {e}")


def _render_sc_history():
    from html import escape as _esc
    st.markdown("""<style>
    [class*="st-key-hist_card_"]{background:#fff;border:1px solid #F0E3E8!important;border-radius:20px!important;
        padding:.9rem 1.1rem!important;box-shadow:0 4px 14px rgba(110,37,58,.06);transition:box-shadow .2s,transform .2s;}
    [class*="st-key-hist_card_"]:hover{box-shadow:0 8px 22px rgba(255,137,170,.25);transform:translateY(-1px);}
    .hc-title{font-weight:800;font-size:1rem;color:#2B1B20;word-break:break-all;}
    .hc-time{font-size:.78rem;color:#8A7A80;}
    .hc-chip{display:inline-block;padding:2px 10px;border-radius:999px;font-size:.74rem;font-weight:700;margin:6px 6px 0 0;}
    .hc-pink{background:#FFE8EF;color:#C2185B;border:1px solid #FAC3D4;}
    .hc-green{background:#E3F6F1;color:#13806B;}
    .hc-amber{background:#FFF4D6;color:#9A6B00;}
    .hc-gray{background:#F3F0F1;color:#5F5257;}
    [class*="st-key-hist_card_"]{padding-bottom:1.1rem!important;overflow:visible!important;}
    [class*="st-key-hist_card_"] .hc-chip{margin-bottom:8px;}
    [class*="st-key-hist_det_"] button,[class*="st-key-hist_del_"] button,.st-key-hist_refresh button{
        min-height:1.9rem!important;padding:.15rem .6rem!important;font-size:.78rem!important;
        border-radius:10px!important;}
    [class*="st-key-hist_det_"] button p,.st-key-hist_refresh button p{font-size:.78rem!important;}
    .st-key-hist_search [data-baseweb="input"],.st-key-hist_search [data-baseweb="base-input"]{
        min-height:2.4rem!important;border-radius:12px!important;background:#fff!important;}
    .st-key-hist_search input{font-size:.88rem!important;padding:0 .8rem!important;height:2.4rem!important;}
    .st-key-hist_search,.st-key-hist_refresh,.st-key-hist_period{margin:0!important;}
    .st-key-hist_period [data-baseweb="select"]>div{min-height:2.4rem!important;border-radius:12px!important;background:#fff!important;font-size:.85rem!important;}
    .st-key-hist_search input::placeholder{font-size:.88rem!important;}
    .st-key-hist_refresh button{min-height:2.4rem!important;width:100%!important;}
    [class*="st-key-hist_det_"] button,.st-key-hist_refresh button{background:#fff!important;border:1px solid #E5D5DB!important;}
    </style>""", unsafe_allow_html=True)

    if _t := st.session_state.pop("hist_toast", None):
        st.toast(_t, icon="🗑️")

    # Preset ringkas; default 7 hari terakhir (rolling, bergeser tiap hari).
    _today = pd.Timestamp.now().date()
    _presets = {"Last 7 days": 6, "Last 14 days": 13, "Last 30 days": 29}
    c_m, c_s, c_r = st.columns([2, 8.8, 1.2], vertical_alignment="center")
    _opt = c_m.selectbox("Period", list(_presets) + ["Pick dates..."], key="hist_period",
                         label_visibility="collapsed")
    q = c_s.text_input("Search file", placeholder="🔍 Search file name...", label_visibility="collapsed", key="hist_search")
    if c_r.button("↻ Refresh", use_container_width=True, key="hist_refresh"):
        fetch_sc_history.clear()
        fetch_sc_history_detail.clear()
        st.rerun()

    if _opt in _presets:
        d_from, d_to = (pd.Timestamp(_today) - pd.Timedelta(days=_presets[_opt])).date(), _today
    else:
        c_d, _ = st.columns([3, 9])
        rng = c_d.date_input("Date range", value=((pd.Timestamp(_today) - pd.Timedelta(days=6)).date(), _today),
                             max_value=_today, key="hist_range", format="DD/MM/YYYY")
        if not isinstance(rng, (list, tuple)) or len(rng) != 2:
            st.caption("Pick an end date to show history.")
            return
        d_from, d_to = rng

    try:
        with st.spinner("Loading history..."):
            hist = fetch_sc_history(d_from, d_to)
    except Exception as e:
        st.error(f"Failed to load history: {e}")
        return
    if q:
        hist = hist[hist["file_name"].astype(str).str.contains(q, case=False, na=False, regex=False)]
    if hist.empty:
        st.info("No history in this date range.")
        return
    st.caption(f"{len(hist)} files • {d_from.strftime('%d %b')} – {d_to.strftime('%d %b %Y')}")

    for i, r in enumerate(hist.itertuples(index=False)):
        fname = str(r.file_name)
        key = f"{fname}|{pd.Timestamp(r.calendar_date).date()}"
        with st.container(border=True, key=f"hist_card_{i}"):
            c_main, c_a, c_b = st.columns([12, 1.5, 0.7], vertical_alignment="center")
            saved = pd.Timestamp(r.last_saved).strftime("%b %d, %Y • %H:%M") if pd.notna(r.last_saved) else "-"
            c_main.markdown(
                f"<div class='hc-title'>{_esc(fname)}</div>"
                f"<div class='hc-time'>Saved {saved}</div>"
                f"<span class='hc-chip hc-pink'>{int(r.n_rows)} rows</span>"
                f"<span class='hc-chip hc-green'>{int(r.n_dist)} distributor</span>"
                f"<span class='hc-chip hc-amber'>PO {int(r.sum_po or 0):,} → Final {int(r.sum_final or 0):,}</span>"
                f"<span class='hc-chip hc-gray'>{_esc(str(r.regions or '-'))}</span>",
                unsafe_allow_html=True,
            )
            is_open = st.session_state.get("hist_open") == key
            if c_a.button("Close" if is_open else "Detail", key=f"hist_det_{i}", use_container_width=True,
                          icon=":material/visibility:", type="secondary"):
                st.session_state["hist_open"] = None if is_open else key
                st.rerun()
            if c_b.button("", key=f"hist_del_{i}", icon=":material/delete:", use_container_width=True,
                          help="Delete this file's history"):
                _delete_history_dialog(fname, r.calendar_date, int(r.n_rows))
            if is_open:
                st.dataframe(fetch_sc_history_detail(fname, r.calendar_date),
                             use_container_width=True, hide_index=True)

def _render_sim_results(e_dfs, e_npd, folder_res, sku_col_sim, qty_col_sim, dist_col_sim, brand_map=None):
    brand_map = brand_map or {}
    final_disp = pd.concat(e_dfs.values(), ignore_index=True)

    combined_raw = folder_res["df"].copy()
    combined_raw[sku_col_sim] = combined_raw[sku_col_sim].astype(str).str.strip().str.upper()
    combined_raw[dist_col_sim] = combined_raw[dist_col_sim].astype(str).str.strip().str.upper()
    combined_raw = combined_raw.rename(columns={sku_col_sim:"SKU", dist_col_sim:"Distributor"})
    sim_cols_upper = {c.upper() for c in final_disp.columns}
    exclude = {"SKU","DISTRIBUTOR", qty_col_sim.upper()}
    extra_cols = [c for c in combined_raw.columns if c.upper() not in exclude and c.upper() not in sim_cols_upper]
    if extra_cols:
        combined_agg = combined_raw.groupby(["SKU","Distributor"], as_index=False)[extra_cols].first()
        final_disp = final_disp.merge(combined_agg, on=["SKU","Distributor"], how="left")

    woi_col = next((c for c in final_disp.columns if "woi" in c.lower() and "stock" in c.lower()), None)
    if woi_col is None:
        woi_col = next((c for c in final_disp.columns if "woi" in c.lower()), "WOI (Stock + PO Ori)")

    st.markdown("""<div class="pipeline-step active"><span class="step-number">3</span><strong>Preview Data - Top 10 WOI (Exclude : STOP PO/DISCONTINUED)</strong></div>""", unsafe_allow_html=True)

    _woi_ori = "WOI (Stock + PO Ori)"
    _stock_col = "Total Stock (Qty)"
    _final_num = final_disp.copy()
    _final_num[_woi_ori] = pd.to_numeric(_final_num[_woi_ori], errors="coerce")
    _final_num[_stock_col] = pd.to_numeric(_final_num[_stock_col], errors="coerce")

    prev_df = _final_num[
        ~_final_num["Supply Control"].str.contains("Stop PO|Discontinued", case=False, na=False)
        & (_final_num[_stock_col] > 0)
        & ~_final_num["Remark"].str.contains("Steve", case=False, na=False)
        & _final_num["Remark"].str.contains("Reject", case=False, na=False)
       &  ~_final_num["Remark"].str.contains("Reject (Sulawesi Only)", case=False, na=False, regex=False)
        & (_final_num[_woi_ori] > 17 )
        & (_final_num["WOI Threshold Status"].fillna("").astype(str).str.strip() == "> Highest WOI Threshold")
        & ((_final_num["National Alloc Status"].fillna("").astype(str).str.strip() != "> 75% National Alloc")
           | _final_num["Remark"].str.contains("Reject (Negative Allocation)", case=False, na=False, regex=False))
    ].copy()

    _final_map = {"Suggested PO buffer": "Suggested QTY Final", "Suggested PO Value": "Suggested Value Final"}
    _top10_base = [_final_map.get(c, c) for c in PO_IMG_COLS]
    _top10_base.insert(_top10_base.index("Assortment") + 1, "Supply Control")  # tampilkan Supply Control setelah Assortment
    _top10_cols = _top10_base + ["WOI Threshold Status", "National Alloc Status"]
    top10 = prev_df.sort_values(_woi_ori, ascending=False)[_top10_cols].reset_index(drop=True)
    num_cols_top10 = top10.select_dtypes(include=['number']).columns
    if top10.empty:
        st.info("Tidak ada SKU Reject dengan stock > 0 dan WOI (Stock + PO Ori) > 15.")
    else:
        # Baris info "N baris ditemukan" + tombol download gambar di sebelahnya (format angka sama dgn gambar kategori)
        _c_info, _c_dl = st.columns([3, 1], vertical_alignment="center")
        _c_info.caption(f"{len(top10)} baris ditemukan")
        if MATPLOTLIB_OK:
            try:
                _top10_img = top10.copy()
                for _nc in num_cols_top10:
                    _top10_img[_nc] = _top10_img[_nc].apply(
                        lambda v: f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".") if pd.notna(v) else "")
                _top10_png = df_to_image_bytes(_top10_img, title="Preview Data - Top WOI (Exclude STOP PO/DISCONTINUED)")
                _c_dl.download_button(label="Download Preview Top WOI (.png)", data=_top10_png,
                                      file_name=f"top_woi_preview_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png",
                                      mime="image/png", use_container_width=True, key="dl_img_top10_woi")
            except Exception as e:
                _c_dl.error(f"Gagal generate gambar Top WOI: {e}")
        st.dataframe(
            top10.style.set_properties(**{"background-color":"#D6EAF8","color":"#1a1a2e","border":"1px solid #AED6F1"})
                 .format({c: "{:.2f}" for c in num_cols_top10}, na_rep="-"),
            use_container_width=True, hide_index=True,
        )

    alloc_col = next((c for c in final_disp.columns if "allocation" in c.lower()), None)
    if alloc_col:
        st.markdown("""<div class="pipeline-step active"><span class="step-number">4</span><strong>Remaining Allocation (per Distributor)</strong></div>""", unsafe_allow_html=True)
        alloc_df = final_disp.copy()
        alloc_df[alloc_col] = pd.to_numeric(alloc_df[alloc_col], errors="coerce")
        alloc_df = alloc_df[alloc_df[alloc_col].notna() & (alloc_df[alloc_col] != 0)]
        # + total alokasi nasional per SKU, PO nasional bulan ini (MTD), dan persentasenya
        _nat_cols = ["National Alloc Total (SKU)", "National PO MTD (SKU)", "National Alloc %"]
        show_cols = list(dict.fromkeys([c for c in PO_IMG_COLS + [alloc_col] + _nat_cols if c in alloc_df.columns]))
        if alloc_df.empty:
            st.info("Tidak ada baris dengan allocation tersedia.")
        else:
            for dist_alloc, grp in alloc_df.groupby("Distributor"):
                with st.expander(f"📦 {dist_alloc} — {len(grp)} baris", expanded=True):
                    grp_disp = grp[show_cols].reset_index(drop=True)
                    num_cols_alloc = grp_disp.select_dtypes(include=['number']).columns
                    _fmt_alloc = {c: "{:.2f}" for c in num_cols_alloc}
                    if "National Alloc %" in _fmt_alloc: _fmt_alloc["National Alloc %"] = "{:.1%}"
                    for _c in ("National Alloc Total (SKU)", "National PO MTD (SKU)"):
                        if _c in _fmt_alloc: _fmt_alloc[_c] = "{:,.0f}"
                    st.dataframe(grp_disp.style.format(_fmt_alloc, na_rep="-"), use_container_width=True, hide_index=True)


    final_step = 3 + (1 if alloc_col else 0)

    # kolom bantu (tidak ditampilkan di file download PO Result)
    # + semua kolom bawaan file upload (DESCRIPTION, DPP, TOTAL PRICE, _source_file, dst.) yang digabung ke hasil
    # _source_file tetap ditampilkan di Excel (nama file sumber PO)
    _hide_dl = ["WOI Threshold", "National Alloc Total (SKU)"] +[c for c in extra_cols if c != "_source_file"]
    dl_data = to_excel_single_sheet(final_disp.drop(columns=_hide_dl, errors="ignore"), e_npd)
    st.download_button(label=f"Download PO Result.xlsx ({len(final_disp)} baris)", data=dl_data,
                        file_name=f"PO Result {datetime.now().strftime('%Y%m%d')}.xlsx",
                        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", use_container_width=True,
                        key="dl_po_result", on_click=_flag_po_downloaded)

    st.markdown(f"""<div class="pipeline-step active"><span class="step-number">{final_step+1}</span><strong>Auto Kategorisasi &amp; Download Gambar</strong></div>""", unsafe_allow_html=True)

    if not MATPLOTLIB_OK:
        st.error("❌ Library matplotlib tidak tersedia."); st.stop()

    img_df = final_disp[PO_COLS_copy].copy()
    # Kategori & gambar hanya untuk SKU dari file PO: baris Remark "Additional Suggestion" tidak ikut (index asli dipertahankan)
    img_df = img_df[~img_df["Remark"].astype(str).str.strip().str.lower().eq("additional suggestion")]
    num_cols_img = img_df.select_dtypes(include=['number']).columns
    for nc in num_cols_img:
        img_df[nc] = img_df[nc].apply(lambda v: f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".") if pd.notna(v) else "")
    sc_col = next((c for c in img_df.columns if "supply" in c.lower() and "control" in c.lower()), None)
    stop_mask = (img_df[sc_col].str.strip().str.upper().isin(["STOP PO","OOS","DISCONTINUED","UNAVAILABLE"])
                 | img_df["Remark"].astype(str).str.strip().str.lower().eq("price not available yet"))
    stop_df = img_df[stop_mask].reset_index(drop=True)
    non_stop_df = img_df[~stop_mask].copy()
    _na_75 = (final_disp["National Alloc Status"].reindex(non_stop_df.index).fillna("").astype(str).str.strip()
              == "> 75% National Alloc")
    steve_mask = (non_stop_df["Remark"].str.lower().str.contains("reject (stop by steve", na=False, regex=False) |
                  (non_stop_df["Remark"].str.lower().str.contains("reject (negative allocation)", na=False, regex=False) & _na_75))
    steve_df = non_stop_df[steve_mask].reset_index(drop=True)
    sul1_mask = non_stop_df["Remark"].str.strip().str.lower() == "reject (sulawesi only)"
    sul1_df = non_stop_df[sul1_mask].reset_index(drop=True)
    # Gambar kategori "Reject (Negative Allocation)": semua baris (non-stop) dengan National Alloc Status "> 75%"
    # + Reject (Stop by Steve). Hanya utk gambar; daftar "Product Code yang Harus Dihapus" tetap pakai steve_mask.
    neg_img_mask = steve_mask | (_na_75 & ~sul1_mask)
    neg_img_df = non_stop_df[neg_img_mask].reset_index(drop=True)
    approval_mask = (non_stop_df["Remark"].str.strip().str.lower().isin(["reject","reject with suggestion"]) & ~neg_img_mask & ~sul1_mask)
    approval_df = non_stop_df[approval_mask].reset_index(drop=True)

    cat1, cat2, cat3 = st.columns(3)
    for col_ui, df_cat, title, label, icon in [
        (cat1, stop_df, "Product <br> Stop PO / OOS / DISCONTINUED / UNAVAILABLE / Price Not Available Yet", "product_stop_po", "🚫"),
        (cat2, neg_img_df, "Reject (Negative Allocation) - National Alloc > 75%", "reject_negative_allocation", "❌"),
        (cat3, approval_df, "Product Reject ≠ High WOI", "product_reject", "⚠️"),
    ]:
        with col_ui:
            st.markdown(f"""<div class="metric-card" style="text-align:center;"><div style="font-size:1.6rem;">{icon}</div><div style="font-weight:700;color:#CA6180;">{title}</div></div>""", unsafe_allow_html=True)
            if df_cat.empty:
                st.info("Tidak ada data kategori ini.")
            else:
                st.caption(f"{len(df_cat)} baris ditemukan")
                try:
                    img_bytes = df_to_image_bytes(df_cat, title=title)
                    st.download_button(label=f"Download {label} (.png)", data=img_bytes,
                                       file_name=f"{label}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png",
                                       mime="image/png", use_container_width=True,
                                       key=f"dl_img_{label}", on_click=_flag_po_downloaded)
                except Exception as e:
                    st.error(f"Gagal generate gambar: {e}")

    st.markdown(f"""<div class="pipeline-step active"><span class="step-number">{final_step+2}</span><strong>Product Code yang Harus Dihapus</strong></div>""", unsafe_allow_html=True)
####################KHUSUS SULAWESI 1
    # Hanya SKU dari file PO (bukan baris kuning / Additional Suggestion, is_po_sku=False)
    if "is_po_sku" in final_disp.columns:
        _po_only = (final_disp["is_po_sku"] == True).reindex(img_df.index).fillna(False).astype(bool)
    else:
        _po_only = pd.Series(True, index=img_df.index)
    stop_df_po = img_df[stop_mask & _po_only].reset_index(drop=True)
    _ns_po = _po_only.reindex(non_stop_df.index).fillna(False).astype(bool)
    steve_df_po = non_stop_df[steve_mask & _ns_po].reset_index(drop=True)
    sul1_df_po = non_stop_df[sul1_mask & _ns_po].reset_index(drop=True)

    pairs = []
    if "SKU" in stop_df_po.columns and "Supply Control" in stop_df_po.columns:
        _stop_pairs = stop_df_po[["Distributor", "SKU", "Supply Control"]].rename(columns={"Supply Control": "Remark"})
        if "Remark" in stop_df_po.columns:
            _price_na = stop_df_po["Remark"].astype(str).str.strip().str.lower().eq("price not available yet")
            _stop_pairs.loc[_price_na.values, "Remark"] = "Price Not Available Yet"
        pairs.append(_stop_pairs)
    if "SKU" in steve_df_po.columns and "Remark" in steve_df_po.columns:
        pairs.append(steve_df_po[["Distributor", "SKU", "Remark"]])

    if "SKU" in sul1_df_po.columns and "Remark" in sul1_df_po.columns:
        pairs.append(sul1_df_po[["Distributor", "SKU", "Remark"]])

    if not pairs:
        st.info("Tidak ada product code yang perlu dihapus.")
    else:
        combined = pd.concat(pairs, ignore_index=True)
        combined["SKU"] = combined["SKU"].astype(str).str.strip()
        combined["Remark"] = combined["Remark"].astype(str).str.strip().str.upper()
        combined["Distributor"] = combined["Distributor"].astype(str).str.strip()
        combined = combined[
            combined["SKU"].ne("") & combined["Remark"].ne("")
        ].drop_duplicates()

        if combined.empty:
            st.info("Tidak ada product code yang perlu dihapus.")
        else:
            grouped = (
                combined.groupby("Remark")["SKU"]
                .apply(lambda s: sorted(set(s)))
                .reset_index()
            )
            grouped["Jumlah SKU"] = grouped["SKU"].apply(len)

            pc1, pc2 = st.columns(2)
            with pc1:
                st.dataframe(
                    grouped[["Remark", "Jumlah SKU"]]
                    .rename(columns={"Remark": "Remark/Supply Control"}),
                    use_container_width=True, hide_index=True
                )
            with pc2:
                total_sku = grouped["Jumlah SKU"].sum()  
                grouped_dist = (
                    combined.groupby(["Distributor", "Remark"])["SKU"]
                    .apply(lambda s: sorted(set(s)))
                    .reset_index())
                grouped_dist["Jumlah SKU"] = grouped_dist["SKU"].apply(len)
                with st.expander(f"📦 Copy SKU per Distributor ({total_sku} SKU total)", expanded=False):
                    for dist_name, dist_grp in grouped_dist.groupby("Distributor"):
                        dist_lines = [f"=== {dist_name} ==="]
                        for _, row in dist_grp.iterrows():
                            dist_lines.append(f"-- {row['Remark']} ({row['Jumlah SKU']} SKU)") 
                            dist_lines.extend(row["SKU"])  
                            dist_lines.append("")  
                        st.code("\n".join(dist_lines), language=None)
                    
    st.markdown(f"""<div class="pipeline-step active"><span class="step-number">{final_step+3}</span><strong>Summary PO</strong></div>""", unsafe_allow_html=True)
    summary_df = final_disp.copy()
    summary_df["PO Value"] = pd.to_numeric(summary_df["PO Value"], errors="coerce").fillna(0)
    summary_df["Supply Control"] = summary_df["Supply Control"].fillna("").astype(str)
    summary_df["Remark"] = summary_df["Remark"].fillna("").astype(str)
    po_date_str = datetime.now().strftime("%d %B %Y")
    stop_kw = ["STOP PO","OOS","DISCONTINUED","UNAVAILABLE"]

    def _rp(v):
        try: return f"Rp {v:,.0f}".replace(",",".")
        except: return "Rp 0"

    def _brand_from_sku(sku):
        s = str(sku).strip().upper()
        if s.startswith("N"): return "NEXTPRIME"
        if s.startswith("B"): return "BODIBREZE"
        if s.startswith("G"): return "G2G"
        return "LAINNYA"

    def _render_summary(dist_sum, grp_po, brand_label=None):
        sc_stop_s = grp_po["Supply Control"].str.strip().str.upper().isin([k.upper() for k in stop_kw])
        price_na_s = grp_po["Remark"].str.strip().str.lower().eq("price not available yet")
        stop_mask_s = sc_stop_s | price_na_s
        stop_grp = grp_po[stop_mask_s]
        _neg_s = (grp_po["Remark"].str.lower().str.contains("reject (negative allocation)", na=False, regex=False)
                  & (grp_po["National Alloc Status"].fillna("").astype(str).str.strip() == "> 75% National Alloc"))
        steve_mask_s = ((grp_po["Remark"].str.lower().str.contains("reject (stop by steve", na=False, regex=False) | _neg_s)
                        & ~stop_mask_s)   # SKU stop/OOS sudah dihitung di baris stop, jangan dobel (sama dengan pivot)
        steve_grp = grp_po[steve_mask_s]
        sul1_mask_s = (grp_po["Remark"].str.strip().str.lower().str.contains("sulawesi only", na=False) & ~stop_mask_s)
        sul1_grp = grp_po[sul1_mask_s]
        total_reduction = stop_grp["PO Value"].sum() + steve_grp["PO Value"].sum() + sul1_grp["PO Value"].sum()
        grand_total_po = grp_po["PO Value"].sum()
        grand_total_after = grand_total_po - total_reduction

        stop_cats = (stop_grp["Supply Control"].where(sc_stop_s[stop_mask_s], "Price Not Available Yet")
                     .dropna().astype(str).str.strip().str.title().replace({"Stop Po":"STOP PO","Oos":"OOS"}).unique().tolist())
        stop_cats = [c for c in stop_cats if c]
        stop_label = ", ".join(stop_cats) if stop_cats else "Discontinued / Stop PO"
        steve_cats = []
        if len(steve_grp):
            if grp_po["Remark"].str.lower().str.contains("reject (stop by steve", na=False, regex=False).any():
                steve_cats.append("Stop by Steve")
            if (_neg_s & steve_mask_s).any():
                steve_cats.append("Negative Allocation")
        steve_label = ", ".join(steve_cats) if steve_cats else "Reject by Steve"

        st.markdown(f"""
        <div style="background:#FFF5F8;border:1px solid #F0C8D6;border-radius:12px;padding:1rem 1.2rem;margin:.6rem 0 .4rem;">
            <div style="font-size:.95rem;font-weight:700;color:#8B2040;margin-bottom:.5rem;">
                Summary PO dari Distributor <strong>{dist_sum}</strong>{f" — Brand: <strong>{brand_label}</strong>" if brand_label else ""} — PO Date: <strong>{po_date_str}</strong>
            </div>
            <ul style="margin:0;padding-left:1.2rem;color:#1F1F1F;font-size:.88rem;line-height:1.7;">
                <li>Total SKU: <strong>{grp_po["SKU"].nunique():,}</strong></li>
                <li>Grand Total PO (sebelum pengurangan): <strong>{_rp(grand_total_po)}</strong></li>
                <li>KHUSUS Sulawesi & Maluku Papua SKU VITA C & STOP PO request series: <strong>{sul1_grp["SKU"].nunique():,}</strong> SKU — <strong>{_rp(sul1_grp["PO Value"].sum())}</strong></li>
                <li>{stop_label}: <strong>{stop_grp["SKU"].nunique():,}</strong> SKU — <strong>{_rp(stop_grp["PO Value"].sum())}</strong></li>
                <li>{steve_label}: <strong>{steve_grp["SKU"].nunique():,}</strong> SKU — <strong>{_rp(steve_grp["PO Value"].sum())}</strong></li>
                <li>Total pengurangan: <strong>{_rp(total_reduction)}</strong></li>
                <li>Grand Total setelah pengurangan: <strong>{_rp(grand_total_after)}</strong></li>
            </ul>
        </div>""", unsafe_allow_html=True)

    for dist_sum in sorted(summary_df["Distributor"].dropna().unique()):
        grp = summary_df[summary_df["Distributor"] == dist_sum]
        grp_po = grp[grp["is_po_sku"] == True] if "is_po_sku" in grp.columns else grp
        # Kalau dalam 1 distributor ada >1 brand (prefix SKU G2G / N / B), tampilkan summary per brand saja (tanpa total gabungan)
        _brands = grp_po["SKU"].map(_brand_from_sku)
        if _brands.nunique() > 1:
            _blist = sorted(_brands.unique())
            for _col, _b in zip(st.columns(len(_blist)), _blist):
                with _col:
                    _render_summary(dist_sum, grp_po[_brands == _b], brand_label=_b)
        else:
            _render_summary(dist_sum, grp_po)

    # ---- Summary Pivot: Distributor > Status > Product > QTY > Value ----
    def _pivot_status(r):
        sc = str(r["Supply Control"]).strip().upper()
        rm = str(r["Remark"]).strip().lower()
        if sc in [k.upper() for k in stop_kw]:
            return {"STOP PO": "STOP PO", "OOS": "OOS"}.get(sc, sc.title())
        if rm == "price not available yet":
            return "Price Not Available Yet"
        if "reject (stop by steve" in rm:
            return "Reject (Stop by Steve)"
        if "reject (negative allocation)" in rm:
            if str(r.get("National Alloc Status", "")).strip() == "> 75% National Alloc":
                return "Reject (Negative Allocation)"
            return None
        if "sulawesi only" in rm:
            return "Reject (Sulawesi Only)"
        return None

    # ---- Summary Pivot: Distributor > Status pengurangan > Product ----
    # Sum of PO Value = nilai PO sebelum pengurangan. Sum of Final = setelah dikurangi baris berstatus
    # Stop PO / OOS / Discontinued / Unavailable / Price Not Available / Reject (Steve, Neg. Alloc, Sulawesi Only).
    pv_all = summary_df[summary_df["is_po_sku"] == True].copy() if "is_po_sku" in summary_df.columns else summary_df.copy()
    pv_all["_Status"] = pv_all.apply(_pivot_status, axis=1)
    pv_all["PO Value"] = pd.to_numeric(pv_all["PO Value"], errors="coerce").fillna(0)
    pv_all["_Final"] = pv_all["PO Value"].where(pv_all["_Status"].isna(), 0)

    def _build_pivot(src):
        _ind1, _ind2 = chr(160) * 4, chr(160) * 8
        rows, kinds = [], []
        _has_woi = "_woi_a" in src.columns and src["_woi_a"].notna().any()

        def _woi_cols(g):   # g: baris yang punya simulasi WOI. Group = WOI gabungan (stock+qty)/avg
            if not _has_woi:   # Summary Pivot utama tidak punya kolom simulasi WOI
                return {}
            g = g[g["_woi_a"].notna()]
            if g.empty:
                return {}
            avg = g["_avg"].sum()
            wb = float(calculate_woi(g["_stk"].sum(), g["_po_r"].sum(), avg))
            wa = float(calculate_woi(g["_stk"].sum(), g["_fq"].sum(), avg))
            return {"Qty Final": float(g["_fq"].sum()), "WOI Before": wb, "WOI After": wa}

        for d_name, d_grp in src.groupby("Distributor", sort=True):
            rows.append({"Row Labels": d_name, "Sum of PO Value": d_grp["PO Value"].sum(), "Sum of Final": d_grp["_Final"].sum()})
            kinds.append("dist")
            red = d_grp[d_grp["_Status"].notna()]
            for s_name, s_grp in red.groupby("_Status", sort=True):
                rows.append({"Row Labels": _ind1 + s_name, "Sum of PO Value": s_grp["PO Value"].sum(),
                             "Sum of Final": s_grp["_Final"].sum(), **_woi_cols(s_grp)})
                kinds.append("sub")
                for _, r in s_grp.sort_values("SKU").iterrows():
                    _pn = str(r.get("Product Name", "") or "")
                    rows.append({"Row Labels": f"{_ind2}{r['SKU']} - {_pn}"[:95],
                                 "Sum of PO Value": r["PO Value"], "Sum of Final": r["_Final"],
                                 **_woi_cols(src.loc[[r.name]])})
                    kinds.append("item")
        rows.append({"Row Labels": "Grand Total", "Sum of PO Value": src["PO Value"].sum(), "Sum of Final": src["_Final"].sum()})
        kinds.append("grand")
        return pd.DataFrame(rows), kinds

    def _show_pivot(src, png_title, key):
        if src.empty:
            st.info("Tidak ada baris PO untuk diringkas.")
            return
        pv_num, kinds = _build_pivot(src)
        _bold = [k != "item" for k in kinds]
        _grand = [k == "grand" for k in kinds]

        def _style_rows(row):
            i = row.name
            base = "font-weight:700;" if _bold[i] else "color:#555;"
            if _grand[i]:
                base += "background-color:#DDEBF7;"
            return [base] * len(row)

        # Angka diformat jadi teks supaya sel kosong benar-benar kosong (bukan "None"); rata kanan lewat column_config
        _fmts = {"Sum of PO Value": "{:,.0f}", "Sum of Final": "{:,.0f}", "Qty Final": "{:,.0f}",
                 "WOI Before": "{:.1f}", "WOI After": "{:.1f}"}
        _disp = pv_num.copy()
        for _c, _f in _fmts.items():
            if _c in _disp.columns:
                _disp[_c] = _disp[_c].apply(lambda v, _f=_f: "" if pd.isna(v) else _f.format(v))
        st.dataframe(
            _disp.style.apply(_style_rows, axis=1),
            column_config={_c: st.column_config.TextColumn(_c, alignment="right") for _c in _disp.columns if _c != "Row Labels"},
            use_container_width=True, hide_index=True,
            height=min(520, 35 * (len(pv_num) + 1) + 3),
        )
        pv_df = pv_num.copy()
        pv_df["Sum of PO Value"] = pv_df["Sum of PO Value"].apply(lambda v: f"{v:,.0f}")
        pv_df["Sum of Final"] = pv_df["Sum of Final"].apply(lambda v: f"{v:,.0f}")
        for _wc, _fmt in (("Qty Final", "{:,.0f}"), ("WOI Before", "{:.1f}"), ("WOI After", "{:.1f}")):
            if _wc in pv_df.columns:
                pv_df[_wc] = pv_df[_wc].apply(lambda v, _f=_fmt: "" if pd.isna(v) else _f.format(v))
        try:
            png = summary_pivot_png_bytes(pv_df, kinds, title=png_title)
            st.download_button(label="Download Summary Pivot (.png)", data=png,
                               file_name=f"{key}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png",
                               mime="image/png", key=f"dl_img_{key}", on_click=_flag_po_downloaded)
        except Exception as e:
            st.error(f"Gagal generate gambar pivot: {e}")

    st.markdown("""<div style="font-size:.95rem;font-weight:700;color:#FFFFFF;margin:1rem 0 .4rem;">Summary Pivot — Distributor › Status › Product</div>""", unsafe_allow_html=True)
    _show_pivot(pv_all, f"Summary Pivot PO - All Brand - {po_date_str}", "summary_pivot")

    # ---- Pivot Helper: simulasi pengurangan High WOI, dipisah per brand ----
    st.markdown("""<div style="font-size:.95rem;font-weight:700;color:#FFFFFF;margin:1.4rem 0 .4rem;">Pivot Helper — Pengurangan High WOI (per Brand)</div>""", unsafe_allow_html=True)
    _hw_box = st.container(border=True)
    with _hw_box:
        hw1, _ = st.columns([1, 2])
        hw_limit = hw1.number_input("Batas WOI (dikurangi jika WOI Stock + PO Ori >)", min_value=0.0, value=17.0,
                                    step=1.0, key="hw_limit")
        hw_remarks = ["Reject with suggestion", "Reject"]   # tetap: kedua remark Reject, kondisi lain sama dengan preview poin 3
        hw_follow = st.radio("Isi awal Qty Final",
                             ["Ikuti Suggested Final", "Tidak ikut Suggested (mulai dari PO Qty)"], horizontal=True, key="hw_follow")

    def _high_woi_mask(df, limit, remark_opts):
        sc = df["Supply Control"].astype(str)
        rm = df["Remark"].astype(str)
        rm_lo = rm.str.strip().str.lower()
        woi = pd.to_numeric(df["WOI (Stock + PO Ori)"], errors="coerce")
        stock = pd.to_numeric(df["Total Stock (Qty)"], errors="coerce")
        is_sugg = rm_lo.eq("reject with suggestion")
        is_rej_other = rm_lo.str.startswith("reject") & ~is_sugg
        remark_ok = pd.Series(False, index=df.index)
        if "Reject with suggestion" in remark_opts:
            remark_ok |= is_sugg
        if "Reject" in remark_opts:
            remark_ok |= is_rej_other
        return (~sc.str.contains("Stop PO|Discontinued", case=False, na=False)
                & (stock > 0)
                & ~rm.str.contains("Steve", case=False, na=False)
                & remark_ok
                & ~rm.str.contains("Reject (Sulawesi Only)", case=False, na=False, regex=False)
                & (woi > limit)
                & (df["WOI Threshold Status"].fillna("").astype(str).str.strip() == "> Highest WOI Threshold")
                & ((df["National Alloc Status"].fillna("").astype(str).str.strip() != "> 75% National Alloc")
                   | rm.str.contains("Reject (Negative Allocation)", case=False, na=False, regex=False)))

    if not hw_remarks:
        st.info("Pilih minimal satu Remark yang perlu dikurangi.")
    elif pv_all.empty:
        st.info("Tidak ada baris PO untuk diringkas.")
    else:
        pv_hw = pv_all.copy()
        _hw_m = _high_woi_mask(pv_hw, hw_limit, hw_remarks) & pv_hw["_Status"].isna()
        _hw_label = f"High WOI (> {hw_limit:g})"
        pv_hw["_Brand"] = pv_hw["SKU"].map(_brand_from_sku)   # G2G / NEXTPRIME / BODIBREZE dari awalan product code
        _cand_all = pv_hw[_hw_m].copy()
        _cand_all["_woi"] = pd.to_numeric(_cand_all["WOI (Stock + PO Ori)"], errors="coerce").fillna(0)
        _cand_all["_po_q"] = pd.to_numeric(_cand_all["PO Qty"], errors="coerce").fillna(0)
        _cand_all["_sg_q"] = pd.to_numeric(_cand_all["Suggested QTY Final"], errors="coerce").fillna(0)
        # Qty awal dropdown: ikut Suggested Final HANYA kalau suggested-nya ada (> 0); kalau 0/kosong -> PO Qty asli
        # (tidak di-0-kan otomatis). Mode "Tidak ikut Suggested" juga mulai dari PO Qty.
        _cand_all["_init_q"] = (np.where(_cand_all["_sg_q"] > 0, np.minimum(_cand_all["_sg_q"], _cand_all["_po_q"]), _cand_all["_po_q"])
                                if hw_follow == "Ikuti Suggested Final" else _cand_all["_po_q"])
        _moq_df = check_moq()
        _moq_map = ({} if _moq_df.empty else
                    _moq_df.assign(sku=_moq_df["sku"].astype(str).str.strip().str.upper())
                           .set_index("sku")["MOQ"].to_dict())

        # Store stabil di session_state: pilihan SKU & qty disimpan di sini (kunci = "distributor|SKU"), terpisah dari
        # kunci widget. Jadi walau kunci widget / daftar opsi berubah (mis. setelah update kode), pilihan tidak hilang.
        _store = st.session_state.setdefault("_hw_store", {"qty": {}, "pick": {}, "follow": hw_follow})
        if _store.get("ver") != 3:                 # versi default berubah (qty awal 0 -> PO Qty): buang qty lama yang tersimpan
            _store["qty"].clear(); _store["ver"] = 3
            # state widget qty lama (termasuk backup di _widget_snap) ikut dibuang, kalau tidak default baru diabaikan
            for _k in [k for k in list(st.session_state.keys()) if str(k).startswith("hw_qty_")]:
                del st.session_state[_k]
            for _k in [k for k in st.session_state.get("_widget_snap", {}) if str(k).startswith("hw_qty_")]:
                del st.session_state["_widget_snap"][_k]
        if _store.get("follow") != hw_follow:      # ganti mode awal -> qty tersimpan di-reset sekali
            _store["qty"].clear(); _store["follow"] = hw_follow

        _cap = st.empty()   # ringkasan total diisi setelah semua tab diproses
        _qty_new, _n_red, _val_red = {}, 0, 0.0
        _brands = sorted(pv_hw["_Brand"].unique())
        for _tab, _b in zip(st.tabs(_brands), _brands):
            with _tab:
                # --- SKU di atas batas WOI untuk brand ini: pilih Qty Final (kelipatan MOQ) ---
                _cb = _cand_all[_cand_all["_Brand"] == _b].sort_values(["_woi", "SKU"], ascending=[False, True])   # WOI tertinggi di atas
                if _cb.empty:
                    st.caption(f"Tidak ada SKU {_b} di atas batas WOI.")
                else:
                    def _short_d(d):   # "PT SINAR PONTI LESTARI - PONTIANAK" -> "PONTIANAK"
                        return str(d).split(" - ")[-1].strip()
                    st.markdown(f"**{len(_cb)} SKU {_b} di atas batas WOI (> {hw_limit:g})** — diurutkan dari WOI tertinggi")
                    for _i, _r in _cb.iterrows():
                        _po, _sg, _in = int(_r["_po_q"]), int(_r["_sg_q"]), int(_r["_init_q"])
                        _moq = pd.to_numeric(_moq_map.get(str(_r["SKU"]).strip().upper()), errors="coerce")
                        cl, cm, cr = st.columns([3, 2.2, 3.2], vertical_alignment="center")   # info | dropdown | After + WOI (satu baris, compact)
                        with cl:   # SKU, dan PO Qty tepat di bawahnya
                            st.markdown(f"**{_r['SKU']}** · {_short_d(_r['Distributor'])}")
                            _pv = float(pd.to_numeric(_r["PO Value"], errors="coerce") or 0)
                            st.caption(f"Before — Qty: {_po:,} · Value: Rp {_pv:,.0f}")
                            st.caption(f"Sugg. Final: {_sg:,} · "
                                       f"WOI {pd.to_numeric(_r['WOI (Stock + PO Ori)'], errors='coerce'):.1f} · {_r['Remark']}")
                        _sid = f"{_r['Distributor']}|{_r['SKU']}"
                        _kfx = f"{_sid}_{hw_follow[:5]}"        # kunci stabil per distributor+SKU
                        _in = _store["qty"].get(_sid, _in)      # nilai tersimpan menang atas default
                        if pd.notna(_moq) and _moq > 0:
                            _m = int(_moq)
                            _opts = sorted(set(range(0, _po + 1, _m)) | {_po})   # 0, MOQ, 2xMOQ, ... + PO Qty asli (supaya bisa tetap tanpa diubah)
                            _def = max((o for o in _opts if o <= _in), default=0)
                            _val = cm.selectbox(f"Qty Final (kelipatan {_m})", _opts, index=_opts.index(_def),
                                                key=f"hw_qty_{_kfx}",
                                                format_func=lambda o, _m=_m: ("0" if o == 0 else f"{o:,}  ({o // _m}×{_m})" if o % _m == 0 else f"{o:,}  (PO Qty)"))
                        else:   # MOQ tidak ditemukan -> input angka biasa
                            _val = cm.number_input("Qty Final (MOQ tidak ditemukan)", min_value=0, max_value=max(_po, 0),
                                                   value=min(_in, _po), step=1, key=f"hw_qty_{_kfx}")
                        _qty_new[_i] = float(min(max(_val, 0), _po))
                        _store["qty"][_sid] = int(_qty_new[_i])
                        _after_v = _qty_new[_i] * (_pv / _po if _po > 0 else 0)
                        cr.caption(f"After — Qty: {int(_qty_new[_i]):,} · Value: Rp {_after_v:,.0f}  "
                                   f"(−Rp {_pv - _after_v:,.0f})")
                        # Simulasi WOI: (Total Stock + Qty) / Avg Weekly Sales LM  (rumus sama dengan calculate_woi)
                        _stk = float(pd.to_numeric(_r["Total Stock (Qty)"], errors="coerce") or 0)
                        _avg = float(pd.to_numeric(_r["Avg Weekly Sales LM (Qty)"], errors="coerce") or 0)
                        _woi_b = float(calculate_woi(_stk, _po, _avg))
                        _woi_a = float(calculate_woi(_stk, _qty_new[_i], _avg))
                        _ok = "✅" if _woi_a <= hw_limit else "⚠️"
                        cr.caption(f"WOI: {_woi_b:.1f} → **{_woi_a:.1f}** {_ok}"
                                   + ("" if _woi_a <= hw_limit else f" (masih > {hw_limit:g})"))

                # --- pivot brand ini: nilai final = qty pilihan x harga satuan (PO Value / PO Qty) ---
                _sub = pv_hw[pv_hw["_Brand"] == _b].copy()
                _m_sub = _sub.index.isin(list(_qty_new.keys()))
                if _m_sub.any():
                    _po_s = pd.to_numeric(_sub.loc[_m_sub, "PO Qty"], errors="coerce").fillna(0)
                    _unit = (_sub.loc[_m_sub, "PO Value"] / _po_s.where(_po_s > 0)).fillna(0)
                    _fq_arr = np.array([_qty_new[i] for i in _sub.index[_m_sub]], dtype=float)
                    _stk_s = pd.to_numeric(_sub.loc[_m_sub, "Total Stock (Qty)"], errors="coerce").fillna(0).values
                    _avg_s = pd.to_numeric(_sub.loc[_m_sub, "Avg Weekly Sales LM (Qty)"], errors="coerce").fillna(0).values
                    for _cn in ("_stk", "_avg", "_po_r", "_fq", "_woi_b", "_woi_a"):
                        _sub[_cn] = np.nan
                    _sub.loc[_m_sub, "_stk"], _sub.loc[_m_sub, "_avg"] = _stk_s, _avg_s
                    _sub.loc[_m_sub, "_po_r"], _sub.loc[_m_sub, "_fq"] = _po_s.values, _fq_arr
                    _sub.loc[_m_sub, "_woi_b"] = calculate_woi(_stk_s, _po_s.values, _avg_s)
                    _sub.loc[_m_sub, "_woi_a"] = calculate_woi(_stk_s, _fq_arr, _avg_s)
                    _sub.loc[_m_sub, "_Status"] = _hw_label
                    _sub.loc[_m_sub, "_Final"] = [_qty_new[i] for i in _sub.index[_m_sub]] * _unit.values
                    _n_red += int(_m_sub.sum())
                    _val_red += float((_sub.loc[_m_sub, "PO Value"] - _sub.loc[_m_sub, "_Final"]).sum())
                _show_pivot(_sub, f"Summary Pivot PO - {_b} - High WOI > {hw_limit:g} - {po_date_str}",
                            f"pivot_helper_{_b.lower()}")
        _cap.caption(f"{_n_red} SKU kena pengurangan High WOI · nilai dikurangi Rp {_val_red:,.0f}")

        # ---- Prepare MODIFY PO: hasil final per distributor, format yang dibaca halaman Modify File ----
        # Qty final per SKU SAMA dengan pivot: status pengurangan (Stop PO, Steve, dst) -> dihapus;
        # SKU yang dipilih di Pivot Helper -> qty pilihan (0 = dihapus); selain itu -> PO Qty asli.
        _all_map, _chg_map, _del_map = {}, {}, {}
        _moq_fix_n = 0
        _moq_map_out = {}
        _moq_rows = []
        _moq_pm = {}
        try:
            _moq_pdf = check_moq()
            if not _moq_pdf.empty:
                _moq_pm = (_moq_pdf.assign(sku=_moq_pdf["sku"].astype(str).str.strip().str.upper())
                                   .set_index("sku")["MOQ"].to_dict())
        except Exception:
            _moq_pm = {}
        for _i, _rr in pv_hw.iterrows():
            _d, _sku = _rr["Distributor"], str(_rr["SKU"])
            _po_i = int(pd.to_numeric(_rr["PO Qty"], errors="coerce") or 0)
            if pd.notna(_rr["_Status"]):
                _fq_i = 0                      # kena pengurangan utama (Stop PO / Steve / Neg. Alloc / Sulawesi Only, dst.)
            elif _i in _qty_new:
                _fq_i = int(_qty_new[_i])      # dipilih di Pivot Helper
            else:
                _fq_i = _po_i
            if _fq_i <= 0:
                _del_map.setdefault(_d, set()).add(_sku)
                continue
            # Under MOQ (aturan sama dengan Check Minimum MOQ): qty < 50, < MOQ, bukan kelipatan -> naikkan ke MOQ
            _mq = pd.to_numeric(_moq_pm.get(_sku.strip().upper()), errors="coerce")
            if pd.notna(_mq) and _mq > 0 and _fq_i < 50 and _fq_i < _mq and _fq_i % _mq != 0:
                _moq_rows.append({"Distributor": _d, "SKU": _sku, "Before": _fq_i, "After": int(_mq), "MOQ": int(_mq)})
                _fq_i = int(_mq)
                _moq_fix_n += 1
                _all_map.setdefault(_d, {})[_sku] = _fq_i
                _moq_map_out.setdefault(_d, {})[_sku] = _fq_i   # kotak terpisah khusus kasus MOQ
                continue
            _all_map.setdefault(_d, {})[_sku] = _fq_i
            if _fq_i != _po_i:
                _chg_map.setdefault(_d, {})[_sku] = _fq_i

        def _fmt_blocks(m, with_qty):
            out = []
            for _d in sorted(m):
                out.append(f"=== {_d} ===")
                if with_qty:
                    out += [f"{k}, {v}" for k, v in sorted(m[_d].items())]
                else:
                    out += sorted(m[_d])
                out.append("")
            return chr(10).join(out).strip()

        st.markdown("""<div style="font-size:.95rem;font-weight:700;color:#FFFFFF;margin:1.4rem 0 .4rem;">Prepare MODIFY PO — hasil final per distributor</div>""", unsafe_allow_html=True)
        _mod_map = _chg_map   # hanya SKU yang qty-nya berubah (SKU yang dihapus ada di kotak Hapus)
        if not _mod_map and not _del_map and not _moq_map_out:
            st.info("Belum ada SKU yang perlu dimodify / dihapus.")
        else:
            _pm1, _pm2 = st.columns(2)
            with _pm1:
                st.caption(f"✏️ Modify QTY (format: SKU, QTY) — {sum(len(v) for v in _mod_map.values())} SKU")
                st.code(_fmt_blocks(_mod_map, True) or "-", language=None)
            with _pm2:
                st.caption(f"🗑️ Hapus SKU — {sum(len(v) for v in _del_map.values())} SKU")
                st.code(_fmt_blocks(_del_map, False) or "-", language=None)
            if _moq_map_out:
                _pm3, _pm4 = st.columns(2)
                with _pm3:
                    st.caption(f"📦 Modify QTY — Under MOQ (format: SKU, QTY) — {_moq_fix_n} SKU (qty dinaikkan ke MOQ)")
                    st.code(_fmt_blocks(_moq_map_out, True), language=None)
                with _pm4:
                    st.caption("Before / After / MOQ")
                    st.dataframe(pd.DataFrame(_moq_rows).sort_values(["Distributor", "SKU"]),
                                 use_container_width=True, hide_index=True)
            st.caption("Copy masing-masing kotak lalu paste ke Modify File (kolom Modify QTY / Hapus QTY per distributor).")

    # ============ 8. Save Supply Control ============
    st.markdown("""<div class="pipeline-step active"><span class="step-number">8</span><strong>Save Supply Control</strong></div>""", unsafe_allow_html=True)
    st.caption("Tersimpan otomatis saat kamu klik download (PO Result / gambar).")
#--------------------MASUKKAN/MAPPING KOLOM BARU
    sc_base = final_disp.rename(columns={
    "Distributor": "distributor_name", "SKU": "sku",
    "Product Name": "product_name", "Supply Control": "status_supply",
    "PO Qty": "po_qty", "_source_file": "file_name",
    "Suggested PO buffer": "suggested_po_qty",
    "Remaining Allocation (By Region)": "remaining_allocation",
    "WOI (Stock + PO Ori)": "current_woi" }).copy()

    sc_base["status_supply"] = sc_base["status_supply"].astype(str).str.strip().str.upper()

    if "file_name" not in sc_base.columns:
        sc_base["file_name"] = ""
    sc_base["file_name"] = sc_base["file_name"].fillna("")

    # brand diambil dari mapping terpisah (tidak ikut tampil/download di output PO Simulator)
    sc_base["brand"] = sc_base["sku"].astype(str).str.upper().map(brand_map).fillna("")

    # po_qty TETAP qty asli dari file upload — tidak diubah
    sc_base["po_qty"] = pd.to_numeric(sc_base.get("po_qty"), errors="coerce").fillna(0)
    sc_base["suggested_po_qty"] = pd.to_numeric(sc_base.get("suggested_po_qty"), errors="coerce").fillna(0)
    sc_base["remaining_allocation"] = pd.to_numeric(sc_base.get("remaining_allocation"), errors="coerce")
    sc_base["current_woi"] = pd.to_numeric(sc_base.get("current_woi"), errors="coerce").round(2)
    sc_base["allocation"] = sc_base["remaining_allocation"]

    is_unavailable = sc_base["status_supply"] == "UNAVAILABLE"

    # =========== LOGIC SUPPLY CONTROL FINAL QTY (kolom baru: final_qty) ===========
    # 1. Supply control TIDAK normal (STOP PO / DISCONTINUED / OOS) -> final_qty = po_qty
    # 2. Supply control normal & remaining allocation > 0       ->po_qty    -> final_qty = N/A (baris di-skip, tidak disimpan) => diubah tgl 30 nov jadi po_qty
    # 3. Supply control normal & (tidak ada allocation / alloc = 0) & po_qty > suggested ->po_qty --- final_qty = suggested_po_qty => diubah tgl 30 nov jadi po_qty
    # 4. Supply control normal & (tidak ada allocation / alloc = 0) & po_qty <= suggested -> final_qty = po_qty
    is_abnormal = sc_base["status_supply"].isin(SUPPLY_CONTROL_STATUSES)  # STOP PO / DISCONTINUED / OOS
    has_allocation = sc_base["remaining_allocation"].notna() & (sc_base["remaining_allocation"] > 0)
    over_suggested = sc_base["po_qty"] > sc_base["suggested_po_qty"]

    sc_base["final_qty"] = np.select(
        [
            is_abnormal,                                             # 1
            (~is_abnormal) & has_allocation,                         # 2 -> N/A (np.nan)
            (~is_abnormal) & (~has_allocation) & over_suggested,     # 3
            (~is_abnormal) & (~has_allocation) & (~over_suggested),  # 4
        ],
        [
            sc_base["po_qty"],
            sc_base["po_qty"], #np.nan
            sc_base["po_qty"],
            sc_base["po_qty"],
        ],
        default=np.nan,
    )
    # =================================================================

    base_cols = ["distributor_name", "sku", "product_name", "brand", "file_name", "po_qty", "current_woi", "allocation","final_qty"]

    is_po_row = sc_base.get("is_po_sku", False) == True
    # semua baris PO asli ter-capture (termasuk kasus #2 -> final_qty NaN, tersimpan sebagai 0); hanya UNAVAILABLE yang di-exclude
    valid_final = is_po_row & (~is_unavailable)

    supply_rows = sc_base.loc[valid_final, base_cols].copy()
    supply_rows["status_supply"] = sc_base.loc[supply_rows.index, "status_supply"]

    # NPD hanya dari baris PO asli; baris Additional Suggestion (is_po_sku=False, warna kuning) tidak ikut disimpan
    npd_mask = sc_base["sku"].astype(str).str.upper().isin([str(s).upper() for s in (e_npd or [])]) & is_po_row
    npd_rows = sc_base.loc[npd_mask, base_cols].copy()
    npd_rows["status_supply"] = "NPD ALLOCATION"

    sc_df = pd.concat([supply_rows, npd_rows], ignore_index=True)
    sc_df = sc_df.drop_duplicates(subset=["distributor_name", "sku", "status_supply"])

    if sc_df.empty:
        st.info("Tidak ada SKU supply control / NPD allocation.")
    else:
        dist_tuple = tuple(sorted(sc_df["distributor_name"].dropna().astype(str).str.strip().str.upper().unique()))
        region_map = get_distributor_region_map(dist_tuple)
        dist_norm = sc_df["distributor_name"].astype(str).str.strip().str.upper()
        sc_df["region"] = dist_norm.map(region_map).fillna("UNMAPPED")

        unmapped = sorted(sc_df.loc[sc_df["region"] == "UNMAPPED", "distributor_name"].unique().tolist())
        if unmapped:
            st.warning(f"⚠️ Distributor tidak ter-mapping ke region: {', '.join(unmapped)}")
        preview_cols = ["region", "distributor_name", "brand", "sku", "product_name", "status_supply", "po_qty", "current_woi", "allocation", "final_qty", "file_name"]
        
        st.caption(f"{len(sc_df)} baris · {sc_df['distributor_name'].nunique()} distributor")
        st.dataframe(sc_df[preview_cols].reset_index(drop=True), use_container_width=True, hide_index=True)

    # ===== AUTO SAVE: tanpa tombol, otomatis tersimpan saat user download (PO Result / gambar / pivot) =====
    # Duplikat dicegah oleh _filter_already_saved (file_name+sku+qty+tanggal) + flag per simulasi.
    # Alur: download -> pending_auto_save_sc -> dialog konfirmasi -> (Yes) sc_confirmed_save -> simpan -> dialog sukses.
    _ask_save = st.session_state.pop("pending_auto_save_sc", False)
    _do_save = st.session_state.pop("sc_confirmed_save", False)   # hanya True setelah user klik "Yes, submit"
    _submitted_rows = None
    if _ask_save and not sc_df.empty:
        if st.session_state.get("supply_control_saved", False):
            st.toast("Supply Control has already been saved.", icon="ℹ️")
        else:
            _confirm_submit_dialog(len(sc_df))
    if _do_save and not sc_df.empty:
        if st.session_state.get("supply_control_saved", False):
            st.toast("Supply Control has already been saved.", icon="ℹ️")
        else:
            try:
                out_df = sc_df[preview_cols].copy()
                out_df["po_qty"] = pd.to_numeric(out_df["po_qty"], errors="coerce").fillna(0).astype(int)
                out_df["final_qty"] = pd.to_numeric(out_df["final_qty"], errors="coerce").fillna(0).astype(int)
                out_df["current_woi"] = pd.to_numeric(out_df["current_woi"], errors="coerce").round(2)
                out_df["allocation"] = pd.to_numeric(out_df["allocation"], errors="coerce").fillna(0).astype(int)
                now_jkt = pd.Timestamp.now(tz="Asia/Jakarta")
                out_df["calendar_date"] = now_jkt.date()
                out_df["record_time"] = now_jkt.tz_localize(None)
                out_df = out_df[DATA_COLS]

                filtered_df = _filter_already_saved(out_df)
                n_skipped = len(out_df) - len(filtered_df)

                if filtered_df.empty:
                    st.session_state["supply_control_saved"] = True
                    st.toast("All rows were already saved (file_name+sku+qty+date).", icon="ℹ️")
                else:
                    _insert_supply_control(filtered_df)
                    st.session_state["supply_control_saved"] = True
                    msg = f"{len(filtered_df)} rows saved to po_supply_control_g2g"
                    if n_skipped:
                        msg += f" ({n_skipped} skipped, already exist)"
                    st.toast(msg, icon="✅")
                    _submitted_rows = len(filtered_df)
            except Exception as e:
                st.error(f"Failed to save to BigQuery: {e}")
    if _submitted_rows:
        _submitted_dialog(_submitted_rows)

def _file_upload_section(page_key: str):
    _INVALID_QTY = {"-","null","none","","0","0.0"}

    def _parse_idx(rng):
        rng = rng.strip()
        if not rng or rng == ":": return None, None
        if ":" not in rng:
            n = int(rng); return n, n+1
        left, right = rng.split(":",1)
        start = int(left.strip()) if left.strip() else None
        end = int(right.strip()) if right.strip() else None
        return start, (end+1) if end is not None else None
    
    def _resolve_header_row(row_rng_str, fbytes, fname, sheet_sel):
        if row_rng_str and row_rng_str.strip():
            start_str = row_rng_str.strip().split(":", 1)[0].strip()
            if start_str:
                try:
                    h = int(start_str) - 1
                    if h >= 0:
                        return h, True
                except ValueError:
                    pass
        return _detect_header_row_cached(fbytes, fname, sheet_sel), False

    def _apply_range(df, rng_r, rng_c):
        if rng_c.strip():
            try:
                cs, ce = _parse_idx(rng_c); df = df.iloc[:, cs:ce]
            except Exception: pass
        return df

        # alias nama kolom
    _COL_ALIASES = {
        "PRODUCT CODE": ["PRODUCT CODE", "SKU", "SKU CODE", "KODE", "KODE PRODUK",
                         "KODE G2G", "PRODUCT KODE", "SKU KODE","KODE SKU", "PRODUCT ID", "ITEM CODE"],
        "QTY":          ["QTY", "QUANTITY", "FINAL PO", "QTY PO", "JUMLAH"],
        "DISTRIBUTOR":  ["DISTRIBUTOR", "DISTRIBUTOR NAME", "CUSTOMER NAME"],
        "DESCRIPTION":  ["DESCRIPTION", "PRODUCT NAME", "NAMA PRODUK", "NAMA BARANG"],
        "DPP":          ["DPP"],
    }

    def _norm_col(c):
        return re.sub(r'[\s_]+', ' ', str(c)).strip().upper()

    def _unify_columns(df):
        rename = {}
        for canon, aliases in _COL_ALIASES.items():
            for alias in aliases:
                hit = next((c for c in df.columns if c not in rename and _norm_col(c) == alias), None)
                if hit is not None:
                    rename[hit] = canon
                    break
        return df.rename(columns=rename)

    folder_files = st.file_uploader("📁 Upload File PO (.xlsx / .xls / .csv / .zip)",
                                     type=["xlsx","xls","csv","zip"],
                                     accept_multiple_files=True, key=f"po_folder_{page_key}")
    # Widget uploader hilang kalau pindah halaman (mis. ke Modify File) -> simpan isinya di session_state
    _up_cache_key = f"_up_cache_{page_key}"
    if folder_files:
        st.session_state[_up_cache_key] = [(uf.name, uf.getvalue()) for uf in folder_files]
    elif st.session_state.get(_up_cache_key):
        class _CachedUpload:
            def __init__(self, name, data): self.name, self._data = name, data
            def read(self): return self._data
            def getvalue(self): return self._data
        folder_files = [_CachedUpload(n, b) for n, b in st.session_state[_up_cache_key]]
        _c1, _c2 = st.columns([5, 1])
        _c1.caption("♻️ File dipulihkan dari sesi sebelumnya: " + ", ".join(n for n, _ in st.session_state[_up_cache_key]))
        if _c2.button("✖ Hapus", key=f"clear_up_cache_{page_key}", use_container_width=True):
            st.session_state.pop(_up_cache_key, None)
            st.session_state.pop(f"folder_result_{page_key}", None)
            st.session_state.pop(f"sim_result_{page_key}", None)
            st.rerun()
    if not folder_files:
        return None, None

    raw_entries = []
    for uf in folder_files:
        fb = uf.read()
        if uf.name.lower().endswith(".zip"):
            with zipfile.ZipFile(io.BytesIO(fb)) as zf:
                for zname in zf.namelist():
                    ext = zname.rsplit(".",1)[-1].lower() if "." in zname else ""
                    if ext in ("xlsx","xls","csv"):
                        new_name, new_bytes = _convert_to_xlsx_cached(zname, zf.read(zname))
                        raw_entries.append((new_name, new_bytes))
        else:
            
            new_name, new_bytes = _convert_to_xlsx_cached(uf.name, fb)
            raw_entries.append((new_name, new_bytes))


    mode_sel = st.radio(
        "Mode",
        options=["General", "Dedicated Kalimantan"],
        horizontal=True,
        key=f"region_mode_radio_{page_key}",
        label_visibility="collapsed",
    )
    is_kalbar_mode = mode_sel.endswith("Dedicated Kalimantan")
    st.session_state[f"region_mode_{page_key}"] = "kalimantan_dedicated_gt" if is_kalbar_mode else "standard"
    
    is_kalbar_mode = st.session_state.get(f"region_mode_{page_key}") == "kalimantan_dedicated_gt"
    kalbar_submode = "template"
    if is_kalbar_mode:
        with st.container(border=True):
            st.markdown("**Sumber Kolom**")
            kalbar_submode_sel = st.radio(
                "Sumber Kolom",
                options=["WITH TEMPLATE", "NO TEMPLATE KOLOM"],
                captions=[
                    "Baca row 7, kolom T",
                    "Hanya kolom SKU & QTY per sheet",
                ],
                horizontal=True,
                key=f"kalbar_submode_{page_key}",
                label_visibility="collapsed",
            )
            kalbar_submode = "template" if kalbar_submode_sel == "WITH TEMPLATE" else "sku_qty_only"
        st.session_state[f"kalbar_submode_value_{page_key}"] = kalbar_submode

    # Deteksi sheet per file sekali di awal
    file_sheets_map = {}
    for idx, (fname, fbytes) in enumerate(raw_entries):
        try:
            file_sheets_map[idx] = _visible_sheets_cached(fbytes)
        except Exception:
            file_sheets_map[idx] = []

    # Step khusus Kalimantan: pilih sheet mana yg mau diproses (per file)
    if is_kalbar_mode:
        st.markdown("""<div class="pipeline-step active"><span class="step-number">1</span>
        <strong>Pilih Sheet (Kalimantan Dedicated GT)</strong></div>""", unsafe_allow_html=True)
        for idx, (fname, fbytes) in enumerate(raw_entries):
            sheets = file_sheets_map[idx]
            if len(sheets) > 1:
                st.multiselect(f"Sheet — {fname}", options=sheets, default=sheets,
                                key=f"sheetpick_{page_key}_{idx}_{fname}")
        st.divider()

    # Bangun daftar baris konfigurasi: 1 baris per file (standard) atau 1 baris per sheet terpilih (kalimantan)
    entries_to_configure = []
    for idx, (fname, fbytes) in enumerate(raw_entries):
        sheets = file_sheets_map[idx]
        if is_kalbar_mode and len(sheets) > 1:
            picked = st.session_state.get(f"sheetpick_{page_key}_{idx}_{fname}", sheets) or sheets
            for sh in picked:
                entries_to_configure.append((idx, fname, fbytes, sh))
        elif sheets:
            entries_to_configure.append((idx, fname, fbytes, None if len(sheets) > 1 else sheets[0]))
        else:
            entries_to_configure.append((idx, fname, fbytes, 0))

    def _key_suffix(idx, fname, sheet_fixed):
        if is_kalbar_mode and sheet_fixed not in (None, 0):
            return f"{page_key}_{idx}_{fname}_{sheet_fixed}"
        return f"{page_key}_{idx}_{fname}"

    prev_mode_key = f"_prev_region_mode_{page_key}"
    cur_mode = st.session_state[f"region_mode_{page_key}"]
    prev_submode_key = f"_prev_kalbar_submode_{page_key}"
    cur_submode = kalbar_submode
    mode_just_changed = (st.session_state.get(prev_mode_key) != cur_mode) or (st.session_state.get(prev_submode_key) != cur_submode)
    if st.session_state.get(prev_mode_key) != cur_mode:
        st.session_state[prev_mode_key] = cur_mode
    if st.session_state.get(prev_submode_key) != cur_submode:
        st.session_state[prev_submode_key] = cur_submode

    def _force_kalbar_default(row_key, col_key):
        marker = f"_kalbar_defaulted_{row_key}"
        if mode_just_changed or not st.session_state.get(marker):
            st.session_state[row_key] = "7:"
            st.session_state[col_key] = "18:22"
            st.session_state[marker] = True

    def _force_kalbar_row_default(row_key):
        marker = f"_kalbar_defaulted_{row_key}"
        if mode_just_changed or not st.session_state.get(marker):
            st.session_state[row_key] = "2:"
            st.session_state[marker] = True

    if mode_just_changed and cur_mode == "standard":
        for idx, fname, fbytes, sheet_fixed in entries_to_configure:
            suf = _key_suffix(idx, fname, sheet_fixed)
            st.session_state[f"row_{suf}"] = ""
            st.session_state[f"col_{suf}"] = ""
            st.session_state.pop(f"_kalbar_defaulted_row_{suf}", None)

    st.markdown("""<div class="pipeline-step active"><span class="step-number">1</span>
    <strong>Konfigurasi per File</strong></div>""", unsafe_allow_html=True)

    parsed = []
    for row_i, (idx, fname, fbytes, sheet_fixed) in enumerate(entries_to_configure):
        with st.container(border=True):

            sheets = file_sheets_map[idx]
            hc1, hc2 = st.columns([2,1])
            with hc1:
                if is_kalbar_mode and sheet_fixed not in (None, 0):
                    title = f"**#{row_i+1} &nbsp; {sheet_fixed}**"
                else:
                    title = f"**#{row_i+1} &nbsp; {fname}**"
                st.markdown(title, unsafe_allow_html=True)
            with hc2:
                if sheet_fixed not in (None, 0):
                    sheet_sel = sheet_fixed
                    if not is_kalbar_mode:
                        st.caption(f"📄 `{sheet_sel}`")
                elif len(sheets) > 1:
                    sheet_sel = st.selectbox("Sheet:", options=sheets, key=f"fs_{page_key}_{idx}_{fname}", label_visibility="collapsed")
                elif sheets:
                    sheet_sel = sheets[0]; st.caption(f"📄 `{sheets[0]}`")
                else:
                    sheet_sel = 0

            key_suf = _key_suffix(idx, fname, sheet_fixed)
            row_rng_key = f"row_{key_suf}"
            col_rng_key = f"col_{key_suf}"

            if is_kalbar_mode:
                if kalbar_submode == "template":
                    _force_kalbar_default(row_rng_key, col_rng_key)
                else:
                    _force_kalbar_row_default(row_rng_key)

            row_rng_prev = st.session_state.get(row_rng_key, "")
            hrow, hrow_overridden = _resolve_header_row(row_rng_prev, fbytes, fname, sheet_sel)

            try:
                df_f = _read_sheet_cached(fbytes, fname, sheet_sel, hrow)
                df_f = df_f.loc[:, ~df_f.columns.astype(str).str.startswith('Unnamed')].dropna(how='all')
                df_f = df_f[df_f.apply(lambda r: r.astype(str).str.strip().ne('').any(), axis=1)]
                parse_err = None
            except Exception as e:
                df_f, parse_err = None, str(e)

            if df_f is not None:
                df_f.columns = [str(c).strip().upper() for c in df_f.columns]
                # Nama kolom kembar (mis. 2 kolom "QTY") bikin df[col] jadi DataFrame -> error indexing.
                # Kolom pertama dipertahankan, kolom kembar berikutnya diberi akhiran .1, .2, dst.
                if df_f.columns.duplicated().any():
                    _dups = sorted(set(df_f.columns[df_f.columns.duplicated()]))
                    _seen_c, _new_c = {}, []
                    for _c in df_f.columns:
                        if _c in _seen_c:
                            _seen_c[_c] += 1; _new_c.append(f"{_c}.{_seen_c[_c]}")
                        else:
                            _seen_c[_c] = 0; _new_c.append(_c)
                    df_f.columns = _new_c
                    st.warning(f"⚠️ Nama kolom kembar di **{fname}**: {', '.join(_dups)}. "
                               "Yang dipakai simulator adalah kolom pertama; kolom kembar lainnya diberi akhiran .1/.2.")
                qty_col = next((c for c in df_f.columns if c.strip().upper() in ("QTY","QUANTITY")), None)
                if qty_col:
                    def _qty_valid(v):
                        s = str(v).strip().lower()
                        if s in _INVALID_QTY: return False
                        try: return float(s.replace(",",".")) > 0
                        except: return False
                    before = len(df_f)
                    df_f = df_f[df_f[qty_col].apply(_qty_valid)].reset_index(drop=True)
                    removed = before - len(df_f)
                    if removed:
                        st.caption(f"🗑 {removed:,} baris dibuang (QTY tidak valid — kolom **{qty_col}**)")

                    if is_kalbar_mode and kalbar_submode == "sku_qty_only" and "SKU" in df_f.columns:
                        dup_sku = (df_f["SKU"].astype(str).str.strip().str.upper()
                                   .loc[lambda s: s.ne("") & s.ne("NAN")])
                        dup_counts = dup_sku[dup_sku.duplicated(keep=False)].value_counts()
                        if not dup_counts.empty:
                            sheet_label = f" (sheet `{sheet_sel}`)" if sheet_fixed not in (None, 0) else ""
                            st.warning(
                                f"⚠️ Ditemukan **{len(dup_counts)} SKU duplikat** di **{fname}**{sheet_label}: "
                                + ", ".join(dup_counts.index.tolist()[:15])
                                + (" ..." if len(dup_counts) > 15 else "")
                            )
                elif is_kalbar_mode and kalbar_submode == "template":
                    # Scope pencarian ke Column Range yang sudah dikonfigurasi (default 18:22 / kolom T)
                    _row_rng_cur = st.session_state.get(row_rng_key, "")
                    _col_rng_cur = st.session_state.get(col_rng_key, "")
                    df_dup_scope = _apply_range(df_f.copy(), _row_rng_cur, _col_rng_cur) if _col_rng_cur.strip() else df_f

                    def _is_sku_code_col(col_name: str, series: pd.Series) -> bool:
                        c = col_name.strip().upper()
                        # nama kolom harus persis "SKU" / "PRODUCT CODE" / diawali "SKU " atau "SKU_"
                        name_ok = c in ("SKU", "PRODUCT CODE", "SKU CODE", "KODE", "KODE PRODUK") \
                                  or c.startswith(("SKU ", "SKU_", "PRODUCT CODE "))
                        if not name_ok:
                            return False
                        # isinya harus mayoritas match pola kode G2G-xxxx, bukan label bebas
                        sample = series.dropna().astype(str).str.strip().head(20)
                        if sample.empty:
                            return False
                        match_ratio = sample.str.match(r'^[A-Z0-9]+-\S+$', case=False).mean()
                        return match_ratio > 0.5

                    sku_col_dup = next((c for c in df_dup_scope.columns if _is_sku_code_col(c, df_dup_scope[c])), None)

                    if sku_col_dup:
                        dup_sku = (df_dup_scope[sku_col_dup].astype(str).str.strip().str.upper()
                                   .loc[lambda s: s.ne("") & s.ne("NAN")])
                        dup_counts = dup_sku[dup_sku.duplicated(keep=False)].value_counts()
                        if not dup_counts.empty:
                            sheet_label = f" (sheet `{sheet_sel}`)" if sheet_fixed not in (None, 0) else ""
                            st.warning(
                                f"⚠️ Ditemukan **{len(dup_counts)} SKU duplikat** di **{fname}**{sheet_label}: "
                                + ", ".join(dup_counts.index.tolist()[:15])
                                + (" ..." if len(dup_counts) > 15 else ""))
                            
                has_dist = any("DISTRIBUTOR" in c.upper() for c in df_f.columns)
                dc1, dc2 = st.columns([1,2])
                with dc1:
                    st.caption("Distributor" + (" *(sudah ada)*" if has_dist else ""))
                with dc2:
                    dist_val = st.selectbox("Distributor", options=["(Pilih)"] + CUSTOMER_NAMES,
                                            key=f"dist_{key_suf}", label_visibility="collapsed")

                rc1, rc2 = st.columns(2)
                with rc1:
                    if is_kalbar_mode:
                        row_rng = st.text_input(
                            "Row Range",
                            value=st.session_state.get(row_rng_key, ""),
                            key=row_rng_key,
                            placeholder="0:6"
                        )
                    else:
                        row_rng = st.text_input("Row Range", value="", key=row_rng_key, placeholder="0:6")

                if is_kalbar_mode and kalbar_submode == "sku_qty_only":
                    with rc2:
                        st.caption("🔎 Pilih kolom sumber")
                        # heuristik default: SKU dari kolom mengandung "kode", QTY dari kolom mengandung "final po"
                        _sku_guess_idx = next((i for i, c in enumerate(df_f.columns)
                                                if "kode" in c.lower()), 
                                               next((i for i, c in enumerate(df_f.columns)
                                                     if any(k in c.lower() for k in ["sku", "product code", "code"])), 0))
                        _qty_guess_idx = next((i for i, c in enumerate(df_f.columns)
                                                if "final po" in c.lower()),
                                               next((i for i, c in enumerate(df_f.columns)
                                                     if c.strip().upper() in ("QTY", "QUANTITY")), 0))
                        sku_pick_key = f"skupick_{key_suf}"
                        qty_pick_key = f"qtypick_{key_suf}"
                        pc1, pc2 = st.columns(2)
                        with pc1:
                            sku_pick = st.selectbox("Kolom SKU / Product Code (Kode)", options=list(df_f.columns),
                                                     index=_sku_guess_idx, key=sku_pick_key)
                        with pc2:
                            qty_pick = st.selectbox("Kolom QTY (FINAL PO)", options=list(df_f.columns),
                                                     index=_qty_guess_idx, key=qty_pick_key)
                    col_rng = ""  # tidak slicing posisi — pakai pilihan kolom manual
                    if sku_pick != "SKU":
                        df_f = df_f.rename(columns={sku_pick: "SKU"})
                    if qty_pick != "QTY" and qty_pick in df_f.columns:
                        df_f = df_f.rename(columns={qty_pick: "QTY"})
                    st.caption(f"✅ Terpilih: SKU dari kolom **{sku_pick}**, QTY dari kolom **{qty_pick}**")
                else:
                    with rc2:
                        if is_kalbar_mode:
                            col_rng = st.text_input(
                                "Column Range",
                                value=st.session_state.get(col_rng_key, ""),
                                key=col_rng_key,
                                placeholder="0:6"
                            )
                        else:
                            col_rng = st.text_input("Column Range", value="", key=col_rng_key, placeholder="0:6")

                df_preview = df_f.copy()
                if col_rng.strip():
                    try:
                        cs, ce = _parse_idx(col_rng)
                        df_preview = df_preview.iloc[:, cs:ce]
                    except Exception:
                        pass

                # Kalau alias QTY tidak ditemukan -> user pilih kolom QTY manual lewat dropdown
                if not (is_kalbar_mode and kalbar_submode == "sku_qty_only"):
                    _qty_aliases = set(_COL_ALIASES["QTY"])
                    if not any(_norm_col(c) in _qty_aliases for c in df_preview.columns):
                        _qty_opts = ["(Pilih kolom QTY)"] + [str(c) for c in df_preview.columns]
                        _qty_manual = st.selectbox(
                            "⚠️ Kolom QTY tidak terdeteksi — pilih kolom QTY manual",
                            options=_qty_opts, key=f"qtymanual_{key_suf}")
                        if _qty_manual != "(Pilih kolom QTY)":
                            df_f = df_f.rename(columns={c: "QTY" for c in df_f.columns if str(c) == _qty_manual})
                            df_preview = df_preview.rename(columns={c: "QTY" for c in df_preview.columns if str(c) == _qty_manual})
                            st.caption(f"✅ QTY diambil dari kolom **{_qty_manual}**")

                override_note = " (manual)" if hrow_overridden else " (auto)"
                with st.expander(
                    f"👁 Lihat isi · header row {hrow+1}{override_note} · {len(df_preview)} baris × {df_preview.shape[1]} kolom",
                    expanded=False
                ):
                    _seen = {}
                    _cols = []
                    for _c in df_preview.columns:
                        _c = str(_c)
                        if _c in _seen:
                            _seen[_c] += 1
                            _c = f"{_c}.{_seen[_c]}"
                        else:
                            _seen[_c] = 0
                        _cols.append(_c)
                    df_preview = df_preview.copy()
                    df_preview.columns = _cols
                    # Tampilkan kolom sesuai template PO di depan (DISTRIBUTOR, PRODUCT CODE, DESCRIPTION, QTY),
                    # kolom tambahan dari file ada di kanan. Distributor diisi dari pilihan di atas kalau file tidak punya.
                    _tmpl_alias = {
                        "DISTRIBUTOR":  {"DISTRIBUTOR", "DISTRIBUTOR NAME", "CUSTOMER NAME"},
                        "PRODUCT CODE": {"PRODUCT CODE", "SKU", "SKU CODE", "KODE", "KODE PRODUK", "KODE G2G",
                                         "PRODUCT KODE", "KODE SKU", "PRODUCT ID", "ITEM CODE"},
                        "DESCRIPTION":  {"DESCRIPTION", "PRODUCT NAME", "NAMA PRODUK", "NAMA BARANG"},
                        "QTY":          {"QTY", "QUANTITY", "FINAL PO", "QTY PO", "JUMLAH"},
                    }
                    _lead = {}
                    for _k, _al in _tmpl_alias.items():
                        _hit = next((c for c in df_preview.columns if _norm_col(c) in _al), None)
                        if _hit is not None:
                            _lead[_k] = _hit
                    _view = df_preview[[*_lead.values()] + [c for c in df_preview.columns if c not in _lead.values()]].copy()
                    _view = _view.rename(columns={v: k for k, v in _lead.items()})
                    if "DISTRIBUTOR" not in _view.columns and dist_val not in ("", "(Pilih)", None):
                        _view.insert(0, "DISTRIBUTOR", dist_val)
                    _missing_t = [k for k in _tmpl_alias if k not in _view.columns and k != "DISTRIBUTOR"]
                    if _missing_t:
                        st.warning("Kolom template PO tidak ditemukan di file: " + ", ".join(_missing_t))
                    # tinggi eksplisit supaya baris terakhir tidak terpotong
                    _h = min(420, 36 * (len(_view) + 1) + 6)
                    st.dataframe(_view.reset_index(drop=True), use_container_width=True, height=_h)

                parsed.append({"name":fname,"df":df_f,"row_rng":row_rng,"col_rng":col_rng,
                                "dist_val":dist_val,"has_dist":has_dist,"error":None,
                                "sheet_name":sheet_sel})
            else:
                st.error(f"❌ {parse_err}")
                parsed.append({"name":fname,"df":None,"row_rng":"","col_rng":"","dist_val":"","has_dist":False,"error":parse_err,
                                "sheet_name": sheet_fixed if sheet_fixed not in (None, 0) else fname})

    ready = [p for p in parsed if p["df"] is not None]
    st.divider()

        # === DOWNLOAD HASIL RAPI PER SHEET (khusus Dedicated Kalimantan) ===
    if is_kalbar_mode and ready:
        st.markdown("""<div class="pipeline-step active"><span class="step-number">✓</span>
        <strong>Download Gabungan</strong></div>""", unsafe_allow_html=True)

        def _find_sku_col(cols):
            return next((c for c in cols if any(k in str(c).upper() for k in ["PRODUCT CODE", "SKU", "KODE"])), None)

        # Satu file output per brand, dipisah berdasarkan SKU:
        #   mengandung G2G/GLAD2GLOW -> G2G, awalan N -> NEXTPRIME, awalan B -> BODIBREZE
        KALBAR_BRANDS = ["G2G", "NEXTPRIME", "BODIBREZE"]
        kalbar_by_brand = {b: {} for b in KALBAR_BRANDS}   # brand -> {sheet: df}
        kalbar_dist_map = {}                               # (brand, sheet) -> distributor
        _brand_missing = []

        def _kalbar_brand_masks(sku_series):
            s = sku_series.astype(str).str.strip().str.upper()
            valid = s.ne("") & s.ne("NAN")
            is_g2g = s.str.contains("G2G", na=False) | s.str.contains("GLAD2GLOW", na=False)
            return {
                "G2G": is_g2g,
                "NEXTPRIME": valid & ~is_g2g & s.str.startswith("N"),
                "BODIBREZE": valid & ~is_g2g & s.str.startswith("B"),
            }

        for p in ready:
            df_src = p["df"].copy()

            _SKU_KEYS = ["SKU", "PRODUCT CODE", "KODE", "KODE G2G", "SKU CODE"]
            sku_col = next(
                (c for c in df_src.columns if any(k in str(c).upper() for k in _SKU_KEYS)),
                None,
            )

            sheet_label = p.get("sheet_name") or p["name"]
            base_name = re.sub(r'[\\/*?:\[\]]', "", str(sheet_label)).strip()[:31] or "Sheet"
            _dv = p.get("dist_val", "")
            _dv = _dv if _dv not in ("", "(Pilih)", None) else ""

            if sku_col:
                _masks = _kalbar_brand_masks(df_src[sku_col])
                brand_frames = {b: df_src[_masks[b].values] for b in KALBAR_BRANDS}
            else:
                # kolom SKU tidak ketemu -> tidak bisa dipisah, semua masuk G2G
                _brand_missing.append(p["name"])
                brand_frames = {"G2G": df_src, "NEXTPRIME": df_src.iloc[0:0], "BODIBREZE": df_src.iloc[0:0]}

            for brand, df_b in brand_frames.items():
                clean_df = _apply_range(df_b, p["row_rng"], p["col_rng"])
                clean_df = clean_df.dropna(how="all")
                # NEXTPRIME / BODIBREZE: lewati sheet yang tidak punya baris brand tsb
                if clean_df.empty and brand != "G2G":
                    continue

                safe_sheet_name = base_name
                dupe_i = 1
                while safe_sheet_name in kalbar_by_brand[brand]:
                    suffix = f"_{dupe_i}"
                    safe_sheet_name = base_name[:31 - len(suffix)] + suffix
                    dupe_i += 1

                kalbar_by_brand[brand][safe_sheet_name] = clean_df
                kalbar_dist_map[(brand, safe_sheet_name)] = _dv

        if _brand_missing:
            st.warning(f"⚠️ Kolom SKU/Product Code tidak ditemukan, pemisahan brand dilewati (semua masuk G2G): {', '.join(_brand_missing)}")

        # Gabungan berlabel "[BRAND] sheet" untuk summary & preview
        kalbar_clean_sheets = {
            f"[{b}] {sn}": d for b, sheets in kalbar_by_brand.items() for sn, d in sheets.items()
        }

        # 3. DESCRIPTION: kumpulkan SKU unik, panggil get_sku_data sekali
        _all_skus = set()
        for _d in kalbar_clean_sheets.values():
            _sc = _find_sku_col(_d.columns)
            if _sc:
                _s = _d[_sc].astype(str).str.strip().str.upper()
                _all_skus.update(_s[_s.ne("") & _s.ne("NAN")].tolist())

        desc_map, dpp_map = {}, {}
        if _all_skus:
            _master = get_sku_data(tuple(sorted(_all_skus)))
            if not _master.empty:
                _master["sku"] = _master["sku"].astype(str).str.strip().str.upper()
                _m = _master.drop_duplicates("sku").set_index("sku")
                desc_map = _m["product_name"].to_dict()
                dpp_map = pd.to_numeric(_m["dpp"], errors="coerce").to_dict()

        # 2. NOTIF sebelum download
        _brand_sku_cnt = {}
        for _b, _sheets in kalbar_by_brand.items():
            _u = set()
            for _d in _sheets.values():
                _sc = _find_sku_col(_d.columns)
                if _sc:
                    _s = _d[_sc].astype(str).str.strip().str.upper()
                    _u.update(_s[_s.ne("") & _s.ne("NAN")].tolist())
            _brand_sku_cnt[_b] = len(_u)
        st.info("SKU unik per brand — " + " · ".join(f"{b}: {n}" for b, n in _brand_sku_cnt.items()))

        # ── Preview ringkas ──
        summary_df = pd.DataFrame(
            [{"Sheet": sn, "Baris": len(d), "Kolom": d.shape[1]} for sn, d in kalbar_clean_sheets.items()],
            columns=["Sheet", "Baris", "Kolom"],
        )

        empty_sheets = summary_df.loc[summary_df["Baris"] == 0, "Sheet"].tolist()
        if empty_sheets:
            st.warning(f"⚠️ Sheet kosong (0 baris): {', '.join(empty_sheets)}")

        with st.expander(
            f"👁 Preview — {len(kalbar_clean_sheets)} sheet · {summary_df['Baris'].sum():,} baris total",
            expanded=False,
        ):
            st.dataframe(summary_df, use_container_width=True, hide_index=True)

            pick = st.selectbox(
                "Lihat isi sheet",
                options=["(Semua sheet)"] + list(kalbar_clean_sheets.keys()),
                key=f"kalbar_preview_pick_{page_key}",
            )

            if pick == "(Semua sheet)":
                frames_prev = []
                for sn, d in kalbar_clean_sheets.items():
                    d = d.loc[:, ~d.columns.duplicated()].copy()
                    d.insert(0, "SHEET", sn)
                    frames_prev.append(d)
                prev_df = pd.concat(frames_prev, ignore_index=True)
            else:
                prev_df = kalbar_clean_sheets[pick]

            st.dataframe(prev_df.reset_index(drop=True), use_container_width=True, height=400)

        KALBAR_ORDERED_BY = "Arif"
        KALBAR_DIST_INFO = {
            'PT BADAN PUTRA NIAGA SEJAHTERA - PANGKALAN BUN': {"npwp": '02.550.014.1-713.000', "address": 'PT. Putra Niaga Sejahtera Jl. Pasanah RT.012 Madurejo'},
            'PT BADAN PUTRA NIAGA BERSAMA - SAMPIT': {"npwp": '02.549.793.4-712.000', "address": 'PT. Putra Niaga bersama Jl. HM. Arsyad RT.016 RW.004 Ketapang-MB Ketapang-Kotim'},
            'PT BADAN NIAGA SINAR JAYA - TANJUNG': {"npwp": '74.143.111.8-735.000', "address": 'PT. Niaga Sinar Jaya Jl. A. Yani RT.02 Maburai Murung Pudak Tabalong'},
            'PT BADAN LAUT INDAH BARU - BARABAI': {"npwp": '74.027.693.6-733.000', "address": 'PT. Laut Indah Baru Jl. Abdul Muis Redhani RT. 004 RW. 002 Mandingin'},
            'PT BINTANG SINAR JAYA - BATULICIN': {"npwp": '03.218.713.0-734.000', "address": 'PT. Bintang Sinar Jaya Jl. Raya Batulicin, No, RT.009 RW.000 Kersik Putih'},
            'PT USAHA INDAH JAYA - BANJARBARU': {"npwp": '73.983.544.5-732.000', "address": 'PT. Usaha Jaya Indah Jl. Guntung Manggis RT. 018 RW. 003 Kel. Guntung Manggis'},
            'PT LAUT INDAH JAYA - BANJARMASIN': {"npwp": '02.614.164.8-731.000', "address": 'PT. Laut Indah Jaya JL.Ahmad Yani km 5,7 No. 56 RT.000 RW.000 Pemurus Luar Banjarmasin Timur'},
            'PT BADAN CAHAYA NIAGA SEMESTA - KAPUAS': {"npwp": '02.618.599.1-711.000', "address": 'PT. Cahaya Niaga Semesta Jl. Jepang RT. 4 Sesudah Puskesmas Kapuas'},
            'PT BINTANG SINAR JAYA - KOTA BARU': {"npwp": '03.218.713.0-734.000', "address": 'PT. Bintang Sinar Jaya Kotabaru Jl. Stagen KM 7,8 Desa Stagen Pulau Laut Utara'},
            'PT BADAN SURYA NIAGA BERSAMA - MUARA TEWEH': {"npwp": '74.448.220.9-714.000', "address": 'PT. Surya Niaga Bersama Jl. Pendreh RT.018 RW.005 Lanjas Teweh Tengah Barito Utara'},
            'PT BADAN KAHAYAN NIAGA UTAMA - PALANGKARAYA': {"npwp": '02.618.564.5-711.000', "address": 'PT. Kahayan Niaga Utama Jl. RTA Milono KM. 5 Langkai - Pahandut - Palangka Raya'},
        }

        def _build_kalbar_clean_excel(sheets_dict: dict, dist_name: str = "", dist_map: dict = None, desc_map: dict = None, dpp_map:dict = None) -> bytes:
            buf = io.BytesIO()
            wb = Workbook()
            wb.remove(wb.active)

            HEADER_FILL   = PatternFill(start_color="FFD700", end_color="FFD700", fill_type="solid")
            HEADER_FONT   = Font(bold=True, size=11)
            TITLE_FONT    = Font(bold=True, size=14)
            COL_HEADERS   = ["DISTRIBUTOR", "PRODUCT CODE", "DESCRIPTION", "QTY", "DPP", "TOTAL PRICE"]
            COL_WIDTHS    = [30, 18, 45, 10, 15, 18]
            DATA_START_ROW = 8

            for sn, sdf in sheets_dict.items():
                ws = wb.create_sheet(title=sn[:31])
                sheet_dist = (dist_map or {}).get(sn) or dist_name

                ws["A1"] = "PUCHASE ORDER FORM"
                ws["A1"].font = TITLE_FONT
                ws.merge_cells("A1:F1")

                _info = KALBAR_DIST_INFO.get(str(sheet_dist).strip().upper(), {})
                _plain = Font(size=10)

                ws["A2"] = "CUSTOMER NAME"
                ws["B2"] = sheet_dist
                ws["D2"] = "DATE"
                ws["E2"] = datetime.now().strftime("%d/%m/%Y")

                ws["A3"] = "NPWP / ID CARD"
                ws["B3"] = _info.get("npwp", "")
                ws["D3"] = "ORDERED BY"
                ws["E3"] = KALBAR_ORDERED_BY

                ws["A4"] = "ADDRESS"
                ws["B4"] = _info.get("address", "")

                for _c in ("A2", "B2", "D2", "E2", "A3", "B3", "D3", "E3", "A4", "B4"):
                    ws[_c].font = _plain
                    ws[_c].alignment = Alignment(horizontal="left", vertical="center")

                HDR_ROW = 7
                for ci, (h, w) in enumerate(zip(COL_HEADERS, COL_WIDTHS), start=1):
                    cell = ws.cell(row=HDR_ROW, column=ci, value=h)
                    cell.font   = HEADER_FONT
                    cell.fill   = HEADER_FILL
                    cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
                    ws.column_dimensions[cell.column_letter].width = w
                ws.row_dimensions[HDR_ROW].height = 20

                col_map = {}
                for src_col in sdf.columns:
                    up = str(src_col).strip().upper()
                    if any(k in up for k in ["DISTRIBUTOR"]):
                        col_map["DISTRIBUTOR"]    = src_col
                    elif any(k in up for k in ["PRODUCT CODE", "SKU", "KODE"]):
                        col_map["PRODUCT CODE"]   = src_col
                    elif any(k in up for k in ["DESCRIPTION", "DESC", "NAMA", "PRODUCT NAME"]):
                        col_map["DESCRIPTION"]    = src_col
                    elif up in ("QTY", "QUANTITY"):
                        col_map["QTY"]            = src_col
                    elif any(k in up for k in ["DPP", "PRICE FOR DISTRI", "SIP", "HARGA"]):
                        col_map["DPP"]            = src_col
                    elif any(k in up for k in ["TOTAL", "TOTAL PRICE"]):
                        col_map["TOTAL PRICE"]    = src_col

                THIN = Side(border_style="thin", color="000000")
                BOX  = Border(left=THIN, right=THIN, top=THIN, bottom=THIN)

                for r_offset, (_, row) in enumerate(sdf.iterrows()):
                    excel_row = DATA_START_ROW + r_offset
                    for ci, col_name in enumerate(COL_HEADERS, start=1):
                        src = col_map.get(col_name)
                        #MAPPING KOLOM KALIMANTAN#
                        if col_name == "DISTRIBUTOR":
                            cell = ws.cell(row=excel_row, column=ci, value=sheet_dist)
                        elif col_name == "TOTAL PRICE":
                            val = f"=D{excel_row}*E{excel_row}"
                            cell = ws.cell(row=excel_row, column=ci, value=val)
                            cell.number_format = "#,##0.00"
                        elif col_name == "DESCRIPTION":
                            _psrc = col_map.get("PRODUCT CODE")
                            _sku_key = str(row[_psrc]).strip().upper() if _psrc else ""
                            cell = ws.cell(row=excel_row, column=ci, value=(desc_map or {}).get(_sku_key) or None)
                        elif col_name == "DPP":
                            _psrc = col_map.get("PRODUCT CODE")
                            _sku_key = str(row[_psrc]).strip().upper() if _psrc else ""
                            _v = (dpp_map or {}).get(_sku_key)
                            if _v is None or pd.isna(_v):
                                _v = pd.to_numeric(row[src], errors="coerce") if src else None
                                if _v is not None and pd.isna(_v):
                                    _v = None
                            cell = ws.cell(row=excel_row, column=ci, value=_v)
                            cell.number_format = "#,##0.00"
                        elif src and src in sdf.columns:
                            raw = row[src]
                            if col_name in ("QTY", "DPP"):
                                raw = pd.to_numeric(raw, errors="coerce")
                                if pd.isna(raw):
                                    raw = None
                            cell = ws.cell(row=excel_row, column=ci, value=raw)
                            if col_name in ("QTY", "DPP"):
                                cell.number_format = "#,##0" if col_name == "QTY" else "#,##0.00"
                        else:
                            cell = ws.cell(row=excel_row, column=ci, value=None)
                        cell.border    = BOX
                        cell.alignment = Alignment(vertical="center",
                                                   horizontal="right" if col_name in ("QTY","DPP","TOTAL PRICE") else "left")

                last_data = DATA_START_ROW + len(sdf) - 1
                sum_start = last_data + 2
                sub_row, tax_row, grand_row = sum_start, sum_start + 1, sum_start + 2

                SUMMARY_FONT = Font(bold=True, size=10)
                for row_idx, label, formula in [
                    (sub_row,   "SUB-TOTAL",    f"=SUM(F{DATA_START_ROW}:F{last_data})"),
                    (tax_row,   "TAX (11%)",    f"=F{sub_row}*0.11"),
                    (grand_row, "GRAND TOTAL",  f"=F{sub_row}+F{tax_row}"),
                ]:
                    lc = ws.cell(row=row_idx, column=5, value=label)
                    lc.font = SUMMARY_FONT
                    lc.alignment = Alignment(horizontal="right")
                    vc = ws.cell(row=row_idx, column=6, value=formula)
                    vc.font = SUMMARY_FONT
                    vc.number_format = "#,##0.00"
                    vc.border = BOX

                ws.freeze_panes = f"A{DATA_START_ROW}"

            wb.save(buf)
            buf.seek(0)
            return buf.getvalue()

        _ts = datetime.now().strftime('%Y%m%d_%H%M%S')
        _active_brands = [b for b in KALBAR_BRANDS if kalbar_by_brand[b]]
        if _active_brands:
            _dl_cols = st.columns(len(_active_brands))
            for _col, _brand in zip(_dl_cols, _active_brands):
                _sheets = kalbar_by_brand[_brand]
                _brand_dist_map = {sn: kalbar_dist_map.get((_brand, sn), "") for sn in _sheets}
                _bytes = _build_kalbar_clean_excel(
                    _sheets, dist_map=_brand_dist_map, desc_map=desc_map, dpp_map=dpp_map
                )
                _col.download_button(
                    label=f"Download {_brand} ({len(_sheets)} sheet)",
                    data=_bytes,
                    file_name=f"Kalimantan_{_brand}_File_PO{_ts}.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    use_container_width=True,
                    key=f"dl_kalbar_clean_{_brand}_{page_key}",
                )
        else:
            st.info("Tidak ada baris G2G / NEXTPRIME / BODIBREZE yang terdeteksi.")
        st.divider()
    # === END DOWNLOAD SHEET ===

    # CHECK MINIMUM MOQ 
    st.markdown("""<div class="pipeline-step active"><span class="step-number">2</span>
    <strong>Check Minimum MOQ</strong></div>""", unsafe_allow_html=True)

    moq_master = check_moq()
    if moq_master.empty:
        st.info("Data MOQ tidak berhasil dimuat dari BigQuery.")
    elif not ready:
        st.info("ℹ️ Belum ada file yang berhasil dikonfigurasi.")
    else:
        moq_master["sku"] = moq_master["sku"].astype(str).str.strip().str.upper()
        moq_map = moq_master.set_index("sku")["MOQ"].to_dict()
        moq_name_map = moq_master.set_index("sku")["product_name"].to_dict()

        st.markdown(
    """
    <p style="color:#A82020; font-size:1 rem; font-weight:bold;">
    If the quantity is <50 pcs, it must be a multiple of the inner pcs.<br>
    If the quantity is >50 pcs, there is no mandatory multiplication restriction; however, using multiples of the inner pcs is recommended.
    </p>
    """,
    unsafe_allow_html=True
        )

        STD_COLS = ["SKU", "Product Name (MOQ Ref)", "QTY", "MOQ", "MOQ Check"]
        moq_summary, moq_preview_all, moq_under_all, moq_skipped = [], {}, [], []

        def _highlight_moq(val):
            if val == "Under MOQ":
                return "background-color:#F8D7DA;color:#721C24;font-weight:600;"
            elif val == "SAFE MOQ":
                return "background-color:#D4EDDA;color:#155724;font-weight:600;"
            elif val == "MOQ Not Found":
                return "background-color:#FFF3CD;color:#856404;font-weight:600;"
            return ""

        def _clean_qty(v):
            s = str(v).strip()
            try:
                f = float(s.replace(",", "."))
                return str(int(f)) if f == int(f) else s
            except Exception:
                return s

        # Stock diambil SEKALI per distributor (gabungan SKU semua file-nya, sorted) -> argumen sama
        # dengan yang dipakai simulasi, jadi query BigQuery tidak diulang per file / per tahap.
        _SKU_KEYS_M = ['sku','product code','kode','code','sku code','sku kode','product kode']
        _dist_skus = {}
        for _p in ready:
            _dv0 = _p.get("dist_val", "")
            if _dv0 in ("", "(Pilih)", None):
                continue
            _d0 = _apply_range(_p["df"].copy(), _p["row_rng"], _p["col_rng"])
            _d0.columns = [str(c).strip().upper() for c in _d0.columns]
            _sc0 = next((c for c in _d0.columns if any(k in c.lower() for k in _SKU_KEYS_M)), None)
            if _sc0 is None:
                continue
            # dropna dulu: di pandas baru astype(str) membiarkan NaN tetap NaN (float) -> sorted() error campur float & str
            _v0 = _d0[_sc0].dropna().astype(str).str.strip().str.upper()
            _v0 = _v0[_v0.ne("") & _v0.ne("NAN") & _v0.ne("NONE")]
            _dist_skus.setdefault(str(_dv0).strip().upper(), set()).update(str(x) for x in _v0.tolist())
        _stock_by_dist = {d: get_stock_data(d, tuple(sorted(sk))) for d, sk in _dist_skus.items()}

        for p in ready:
            fname = p["name"]
            sh = p.get("sheet_name")
            label = f"{fname} · {sh}" if isinstance(sh, str) and sh != fname else fname

            df_moq = _apply_range(p["df"].copy(), p["row_rng"], p["col_rng"])
            df_moq.columns = [str(c).strip().upper() for c in df_moq.columns]

            sku_col_m = next((c for c in df_moq.columns if any(k in c.lower() for k in
                ['sku','product code','kode','code','sku code','sku kode','product kode'])), None)
            qty_col_m = next((c for c in df_moq.columns if c.strip().upper() in ("QTY","QUANTITY")), None)

            if not sku_col_m or not qty_col_m:
                moq_skipped.append(label)
                continue

            df_moq[sku_col_m] = df_moq[sku_col_m].astype(str).str.strip().str.upper()
            ##EDIT LOGIC##
            _dv = p.get("dist_val", "")
            stop_skus = set()
            if _dv not in ("", "(Pilih)", None):
                _stk = _stock_by_dist.get(str(_dv).strip().upper(), pd.DataFrame()).copy()
                if not _stk.empty:
                    _stk["sku"] = _stk["sku"].astype(str).str.upper()
                    stop_skus = set(_stk.loc[
                        _stk["supply_control_status_gt"].astype(str).str.upper()
                        .isin(["STOP PO", "DISCONTINUED", "UNAVAILABLE"]), "sku"])
            df_moq = df_moq[~df_moq[sku_col_m].isin(stop_skus)].copy()
            if df_moq.empty:
                continue
            ##END LOGIC##
            df_moq["MOQ"] = df_moq[sku_col_m].map(moq_map)
            df_moq["Product Name (MOQ Ref)"] = df_moq[sku_col_m].map(moq_name_map)

            def _moq_status(row, _q=qty_col_m):
                moq_val = row["MOQ"]
                s = str(row[_q]).strip().lower()
                if pd.isna(moq_val):
                    return "MOQ Not Found"
                if s in _INVALID_QTY:
                    return "N/A"
                try:
                    qty_val = float(s.replace(",", "."))
                except Exception:
                    return "N/A"
                if moq_val <= 0:
                    return "SAFE MOQ"  # MOQ 0 = tidak ada batasan kelipatan
                if qty_val < 50 and qty_val < moq_val and qty_val % moq_val != 0:
                    return "Under MOQ"
                return "SAFE MOQ"

            df_moq["MOQ Check"] = df_moq.apply(_moq_status, axis=1)

            show_cols = [sku_col_m, "Product Name (MOQ Ref)", qty_col_m, "MOQ", "MOQ Check"]

            under_moq = df_moq[df_moq["MOQ Check"] == "Under MOQ"][show_cols].copy()
            under_moq.columns = STD_COLS
            if not under_moq.empty:
                under_moq.insert(0, "Sheet", label)
                moq_under_all.append(under_moq)

            sku_valid = (df_moq[sku_col_m].notna()
                         & df_moq[sku_col_m].astype(str).str.strip().ne("")
                         & df_moq[sku_col_m].astype(str).str.upper().ne("NAN"))
            df_prev = df_moq[sku_valid & (df_moq["MOQ Check"] != "N/A")][show_cols].copy()
            df_prev.columns = STD_COLS
            df_prev["QTY"] = df_prev["QTY"].apply(_clean_qty)
            df_prev["MOQ"] = df_prev["MOQ"].apply(_clean_qty)
            moq_preview_all[label] = df_prev

            moq_summary.append({
                "Sheet": label,
                "Baris": len(df_prev),
                "Under MOQ": len(under_moq),
                "MOQ Not Found": int((df_prev["MOQ Check"] == "MOQ Not Found").sum()),
            })

        if moq_skipped:
            st.caption(f"ℹ️ Kolom SKU/QTY tidak terdeteksi, skip cek MOQ: {', '.join(moq_skipped)}")

        if moq_summary:
            moq_sum_df = pd.DataFrame(moq_summary)
            total_under = int(moq_sum_df["Under MOQ"].sum())

            if total_under == 0:
                st.success(f"✅ SAFE MOQ — {len(moq_sum_df)} sheet/file dicek, semua aman")
            else:
                n_bad = int((moq_sum_df["Under MOQ"] > 0).sum())
                st.error(f"❌ {total_under} baris di bawah MOQ minimum, dari {n_bad} sheet/file")
                st.dataframe(pd.concat(moq_under_all, ignore_index=True),
                             use_container_width=True, hide_index=True)

            with st.expander(f"👁 Preview MOQ — {len(moq_sum_df)} sheet/file · {int(moq_sum_df['Baris'].sum()):,} baris",
                             expanded=False):
                st.dataframe(moq_sum_df, use_container_width=True, hide_index=True)

                moq_pick = st.selectbox(
                    "Lihat isi sheet",
                    options=["(Semua sheet)"] + list(moq_preview_all.keys()),
                    key=f"moq_preview_pick_{page_key}",
                )
                if moq_pick == "(Semua sheet)":
                    _frames = []
                    for _lb, _d in moq_preview_all.items():
                        _d = _d.copy()
                        _d.insert(0, "Sheet", _lb)
                        _frames.append(_d)
                    moq_prev_df = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame(columns=["Sheet"] + STD_COLS)
                else:
                    moq_prev_df = moq_preview_all[moq_pick]

                st.dataframe(
                    moq_prev_df.reset_index(drop=True).style.map(_highlight_moq, subset=["MOQ Check"]),
                    use_container_width=True, hide_index=True, height=400,
                )

    st.divider()
    # END CHECK MOQ

    auto_run = bool(ready) and any(
        p["row_rng"].strip() or p["col_rng"].strip() or p["dist_val"] not in ("", "(Pilih)")
        for p in ready
    )
    manual_click = st.button("🔎 Cek Semua File", disabled=not ready, use_container_width=True, key=f"concat_btn_{page_key}")
    if ready and (manual_click or auto_run):
        frames = []
        for p in ready:
            df_tmp = _apply_range(p["df"].copy(), p["row_rng"], p["col_rng"])
            df_tmp = _unify_columns(df_tmp)          # <-- samakan nama kolom
            if p["dist_val"] not in ("","(Pilih)"):
                if "DISTRIBUTOR" in df_tmp.columns:
                    df_tmp["DISTRIBUTOR"] = p["dist_val"]
                else:
                    df_tmp.insert(0, "DISTRIBUTOR", p["dist_val"])
            df_tmp["_source_file"] = p["name"]
            frames.append(df_tmp)


        _bad = [f"{p['name']} ({p.get('sheet_name')})" for p, f in zip(ready, frames)
                if "PRODUCT CODE" not in f.columns or "QTY" not in f.columns]
        if _bad:
            st.warning("⚠️ Kolom SKU/QTY tidak terdeteksi di: " + ", ".join(_bad)
                       + ". Tambahkan nama kolomnya ke `_COL_ALIASES`.")
        try:
            tpl_bytes = _fetch_template_bytes(TEMPLATE_DRIVE_URL)
        except Exception:
            tpl_bytes = None
        seen = set(); ref_cols = []
        for f in frames:
            for c in f.columns:
                c_str = str(c).strip()
                if c_str and c_str not in seen:
                    seen.add(c_str); ref_cols.append(c_str)
        # reindex gagal kalau satu frame punya nama kolom kembar -> simpan kolom pertama saja
        frames = [f.loc[:, ~f.columns.duplicated()] for f in frames]
        frames = [f.reindex(columns=ref_cols) for f in frames]
        combined_df = pd.concat(frames, ignore_index=True)
        combined_df = combined_df.loc[:, ~combined_df.columns.duplicated()]


        try:
            new_hash = int(pd.util.hash_pandas_object(combined_df, index=False).sum())
        except Exception:
            new_hash = None
        old_hash = st.session_state.get(f"folder_hash_{page_key}")

        st.session_state[f"folder_result_{page_key}"] = {"df": combined_df, "tpl_bytes": tpl_bytes}
        if new_hash is None or new_hash != old_hash:
            st.session_state[f"folder_hash_{page_key}"] = new_hash
            st.session_state.pop(f"sim_result_{page_key}", None)
            st.session_state.pop("supply_control_saved", None)

    res = st.session_state.get(f"folder_result_{page_key}")
    if res is not None:
        combined_df = res["df"]
        for col in ['QTY','DPP','TOTAL PRICE']:
            if col in combined_df.columns:
                combined_df[col] = pd.to_numeric(combined_df[col], errors='coerce')
        with st.expander(f"✅ {len(combined_df):,} baris · {combined_df.shape[1]} kolom dari {len(ready)} file (lihat hasil gabungan)",
                         expanded=False):
            st.dataframe(combined_df, use_container_width=True, hide_index=True,
                         height=min(420, 36 * (len(combined_df) + 1) + 6))

    return raw_entries, res

# === Simpan/pulihkan nilai widget halaman RSA saat pindah ke Modify File & kembali ===
# Streamlit membuang state widget yang tidak dirender; nilai disalin ke _widget_snap lalu dikembalikan.
_SNAP_PREFIXES = ("region_mode_radio_", "kalbar_submode_", "sheetpick_", "fs_", "row_", "col_", "dist_",
                  "skupick_", "qtypick_", "kalbar_preview_pick_", "moq_preview_pick_",
                  "pi_sel_", "pi_ck_", "pi_refs_", "pi_primary_", "pi_choice_", "pi_manual_",
                  "hw_",                                   # Pivot Helper: batas WOI, remark, pilihan SKU, qty
                  "hist_period", "hist_range", "hist_search")  # filter tab History
_MOD_PREFIXES = ("check_sheet_", "check_hrow_", "check_skupick_", "check_qtypick_", "del_", "edit_", "mass_del", "mass_edit", "mass_dist_",
                 "tab3_enable_", "tab3_file_select", "tab3_del_input", "tab3_edit_input", "tab3_map_")
_ALL_SNAP = _SNAP_PREFIXES + _MOD_PREFIXES
_snap = st.session_state.setdefault('_widget_snap', {})
# tangkap nilai widget yang masih ada di setiap run (run pertama setelah pindah halaman masih memegangnya)
_snap.update({k: v for k, v in st.session_state.items() if isinstance(k, str) and k.startswith(_ALL_SNAP)})
_restore_prefixes = {"modify": _MOD_PREFIXES, "po_changer": _SNAP_PREFIXES}.get(st.session_state.get('page'))
if _restore_prefixes:
    # JANGAN pop: backup harus tetap ada. Kalau run ini terputus/error (mis. file di-update saat rerun) sebelum widget
    # sempat dirender, Streamlit membuang state-nya; dengan backup yang dipertahankan, run berikutnya bisa memulihkannya.
    for _k in [k for k in _snap if k.startswith(_restore_prefixes)]:
        _v = _snap[_k]
        if _k not in st.session_state:
            try:
                st.session_state[_k] = _v
            except Exception:
                pass

# === HALAMAN: Modify File (dijalankan dari po_modify.py, satu app dengan pu.py) ===
if st.session_state.get('page') == 'modify':
    import runpy
    _mod_path = os.path.join(BASE_DIR, "po_modify.py")
    try:
        _mod_src = open(_mod_path, encoding="utf-8").read()
    except OSError:
        _mod_src = None
    if _mod_src is None:
        st.error("File `po_modify.py` tidak ditemukan di folder yang sama dengan app ini.")
    elif 'key="nav_spv"' in _mod_src:
        st.error("`po_modify.py` di repo ini masih versi lama (salinan app PO Simulator). "
                 "Ganti dengan versi Modify Qty yang baru, lalu push lagi.")
    else:
        runpy.run_path(_mod_path, run_name="po_modify")
    st.stop()

# === HALAMAN BARU: Login RSA ===
if st.session_state.get('page') == 'po_changer_login':
    if _rsa_token_valid():
        st.session_state['rsa_authenticated'] = True
        st.session_state['page'] = 'po_changer'
        st.rerun()
    st.markdown("""<div class="hero-wrap">
        <div class="hero-tag">✦ PO Management</div>
        <div class="hero-title">PO Simulator - RSA</div></div>""", unsafe_allow_html=True)
    st.divider()
    _, col, _ = st.columns([1, 1.5, 1])
    with col:
        st.markdown("""<div style="text-align:center;margin:1rem 0 1.5rem;">
            <div style="font-size:1.2rem;font-weight:700;color:#6E253A;">🔒 Masukkan Password RSA</div>
            <div style="color:#555;font-size:.85rem;margin-top:.3rem;">Fitur ini hanya untuk RSA</div>
        </div>""", unsafe_allow_html=True)
        with st.form("rsa_login_form"):
            rsa_password = st.text_input("Password", type="password", placeholder="Masukkan password RSA...")
            submitted = st.form_submit_button("Masuk", use_container_width=True)
            if submitted:
                if rsa_password == st.secrets["glowithyou"]:
                    st.session_state['rsa_authenticated'] = True
                    st.session_state['page'] = 'po_changer'
                    st.query_params["rsa_t"] = _rsa_token()
                    st.rerun()
                else:
                    st.error("❌ Password salah.")
    st.stop()

# === HALAMAN po_changer: tambah guard di baris pertama ===
if st.session_state.get('page') == 'po_changer':
    if not st.session_state.get('rsa_authenticated'):  # <-- TAMBAHAN INI SAJA
        st.session_state['page'] = 'po_changer_login'
        st.rerun()

    st.markdown("""<div class="hero-wrap">
        <div class="hero-tag">✦ PO Management</div>
        <div class="hero-title">PO Simulator - RSA</div></div>""", unsafe_allow_html=True)
    st.divider()


###################PO Simulator (For RSA) 
    tab_po, tab_pi, tab_hist = st.tabs(["📤 PO Simulator", "🔁 PI Validation", "🕘 History"])

    with tab_po:
        raw_entries, folder_res = _file_upload_section("rsa")

        if folder_res is not None:
            sim_df = folder_res["df"].copy()
            sku_col_sim = next((c for c in sim_df.columns if c.upper() in ("SKU","PRODUCT CODE", "SKU CODE")), None)
            qty_col_sim = next((c for c in sim_df.columns if c.upper() in ("QTY","QUANTITY")), None)
            dist_col_sim = next((c for c in sim_df.columns if "DISTRIBUTOR" in c.upper()), None)
            if sku_col_sim and qty_col_sim and dist_col_sim:
                st.divider()
                _cached = st.session_state.get("sim_result_rsa")
                _need_cols = {"Suggested PO buffer", "Suggested QTY SO", "Suggested QTY Final",
                              "WOI Threshold", "WOI Threshold Status", "WOI STANDARD", "80% Max ST YTD",
                              "National Alloc %", "National Alloc Status",
                              "National PO MTD (SKU)", "National Alloc Total (SKU)"}  # penanda versi rumus baru -> cache lama otomatis dihitung ulang
                if _cached and _cached.get("dfs"):
                    _first_df = next(iter(_cached["dfs"].values()))
                    if (not _need_cols.issubset(_first_df.columns)) or _cached.get("alloc_ver") != ALLOC_LOGIC_VERSION:
                        st.session_state.pop("sim_result_rsa", None)
                if st.session_state.get("sim_result_rsa") is None:
                    excel_dfs, all_npd, brand_map = _run_po_simulation(
                        sim_df.copy(), sku_col_sim, qty_col_sim, dist_col_sim,
                        _MANUAL_REJECT_APPROVAL, _MANUAL_REJECT_NO_TOL,
                        _REJECTED_SKUS_1, __REGION_LIST_1,
                        __REJECTED_SKUS_2, _REGION_LIST_2,
                        _LIMITED_SKUS_QTY, ___MAX_QTY_LIMIT,
                    )
                    st.session_state["sim_result_rsa"] = {"dfs": excel_dfs, "npd": all_npd, "brand_map": brand_map,
                                                          "alloc_ver": ALLOC_LOGIC_VERSION}
                    st.rerun()

                sim_out = st.session_state.get("sim_result_rsa")
                if sim_out and sim_out["dfs"]:
                    st.success(f"Simulasi selesai — {len(sim_out['dfs'])} distributor")
                    _render_sim_results(sim_out["dfs"], sim_out["npd"], folder_res, sku_col_sim, qty_col_sim, dist_col_sim, sim_out.get("brand_map", {}))

    with tab_pi:
        _render_pi_validation()

    with tab_hist:
        _render_sc_history()

    st.stop()



class _POFileError(Exception):
    """Error pembacaan file PO dengan pesan yang bisa langsung ditampilkan ke user."""


def _read_spv_po_file(fname: str, fbytes: bytes):
    """Baca file PO untuk PO Simulator - SPV dengan parser yang sama kuatnya dengan RSA
    (auto-detect baris header, alias nama kolom, .xls/.csv, QTY tidak valid dibuang).
    Return (df[Distributor, Customer SKU Code, PO Qty, is_po_sku], notes:list[str]).
    Raise _POFileError berisi alasan jelas kalau file tidak bisa dibaca."""
    notes = []
    ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else ""
    if ext not in ("xlsx", "xls", "csv"):
        raise _POFileError(f"Format file **.{ext or '?'}** tidak didukung. Gunakan .xlsx, .xls, atau .csv.")
    if not fbytes:
        raise _POFileError("File **kosong** (0 byte). Upload ulang file yang benar.")

    # 1) buka file -> xlsx
    try:
        xname, xbytes = _convert_to_xlsx(fname, fbytes)
    except ImportError as e:
        raise _POFileError(f"File .xls tidak bisa dibaca karena library pendukung belum terpasang ({e}). Simpan ulang file sebagai .xlsx lalu upload lagi.")
    except Exception as e:
        raise _POFileError(f"File **rusak / bukan Excel/CSV yang valid / diproteksi password** ({type(e).__name__}: {e}). "
                           "Buka di Excel, hapus password, lalu Save As .xlsx.")

    # 2) pilih sheet: sheet visible pertama yang punya isi
    try:
        wb = openpyxl.load_workbook(io.BytesIO(xbytes), data_only=True, read_only=True)
        sheets = [ws.title for ws in wb.worksheets if ws.sheet_state == "visible"]
        wb.close()
    except Exception as e:
        raise _POFileError(f"File Excel tidak bisa dibuka ({type(e).__name__}: {e}). Kemungkinan rusak atau diproteksi password.")
    if not sheets:
        raise _POFileError("Tidak ada sheet yang terlihat (semua sheet di-hide). Unhide sheet PO lalu upload lagi.")

    def _normc(c):
        return re.sub(r"[\s_]+", " ", str(c)).strip().upper()

    _ALIASES = {
        "PRODUCT CODE": {"PRODUCT CODE", "SKU", "SKU CODE", "KODE", "KODE PRODUK", "KODE G2G", "PRODUCT KODE",
                         "KODE SKU", "PRODUCT ID", "ITEM CODE", "CUSTOMER SKU CODE"},
        "QTY": {"QTY", "QUANTITY", "FINAL PO", "QTY PO", "JUMLAH", "PO QTY"},
        "DISTRIBUTOR": {"DISTRIBUTOR", "DISTRIBUTOR NAME", "CUSTOMER NAME"},
    }
    best, last_cols, last_empty = None, [], False
    for sh in sheets:
        try:
            hrow = detect_header_row(xbytes, xname, sheet_name=sh)
            df = pd.read_excel(io.BytesIO(xbytes), sheet_name=sh, header=hrow, engine="openpyxl", dtype=str)
        except Exception as e:
            continue
        df = df.loc[:, ~df.columns.astype(str).str.startswith("Unnamed")].dropna(how="all")
        if df.columns.duplicated().any():  # kolom kembar -> pakai yang pertama
            df = df.loc[:, ~df.columns.duplicated()]
        last_cols = [str(c) for c in df.columns]
        if df.empty:
            last_empty = True
            continue
        ren = {}
        for canon, al in _ALIASES.items():
            hit = next((c for c in df.columns if c not in ren and _normc(c) in al), None)
            if hit is not None:
                ren[hit] = canon
        df = df.rename(columns=ren)
        if {"PRODUCT CODE", "QTY"}.issubset(df.columns):
            best = (sh, df); break
    if best is None:
        found = ", ".join(last_cols[:12]) or "(tidak ada kolom terbaca)"
        if last_empty and not last_cols:
            raise _POFileError("Sheet PO **kosong** — tidak ada baris data yang terbaca.")
        raise _POFileError("Kolom wajib tidak ditemukan. Dibutuhkan kolom **PRODUCT CODE** (atau SKU/Kode) dan **QTY**, "
                           f"plus **DISTRIBUTOR**. Kolom yang terbaca: {found}. "
                           "Pakai template PO atau samakan nama kolomnya.")
    sh, df = best
    if len(sheets) > 1:
        notes.append(f"Sheet yang dibaca: `{sh}`")

    if "DISTRIBUTOR" not in df.columns:
        raise _POFileError("Kolom **DISTRIBUTOR** tidak ada di file. Tambahkan kolom DISTRIBUTOR (nama distributor sesuai master) lalu upload lagi.")

    # 3) bersihkan
    n0 = len(df)
    qty = pd.to_numeric(df["QTY"].astype(str).str.strip().str.replace(",", ".", regex=False), errors="coerce")
    bad_qty = int((qty.isna() | (qty <= 0)).sum())
    df = df.assign(QTY=qty)
    df = df[df["QTY"].notna() & (df["QTY"] > 0)]
    if bad_qty:
        notes.append(f"{bad_qty:,} baris dibuang karena QTY kosong / 0 / bukan angka.")
    if df.empty:
        raise _POFileError(f"Tidak ada baris dengan QTY > 0 (dari {n0:,} baris terbaca). Cek kolom QTY — pastikan berisi angka, bukan teks.")

    df["PRODUCT CODE"] = df["PRODUCT CODE"].astype(str).str.strip().str.upper()
    df["DISTRIBUTOR"] = df["DISTRIBUTOR"].astype(str).str.strip().str.upper()
    blank = (df["PRODUCT CODE"].isin(["", "NAN", "NONE"])) | (df["DISTRIBUTOR"].isin(["", "NAN", "NONE"]))
    if blank.any():
        notes.append(f"{int(blank.sum()):,} baris dibuang karena PRODUCT CODE atau DISTRIBUTOR kosong.")
        df = df[~blank]
    if df.empty:
        raise _POFileError("Semua baris PRODUCT CODE / DISTRIBUTOR kosong. Isi kedua kolom itu lalu upload lagi.")

    out = df.rename(columns={"PRODUCT CODE": "Customer SKU Code", "QTY": "PO Qty", "DISTRIBUTOR": "Distributor"})
    out = out[["Distributor", "Customer SKU Code", "PO Qty"]].copy()
    out["is_po_sku"] = True
    return out.reset_index(drop=True), notes



def _explain_sim_error(e: Exception) -> str:
    """Terjemahkan error simulasi jadi alasan yang bisa dipahami user."""
    name, msg = type(e).__name__, str(e)
    low = msg.lower()
    if any(k in low for k in ("403", "forbidden", "permission", "access denied")):
        return "Akses ke **BigQuery ditolak** (permission). Hubungi admin untuk cek izin service account."
    if any(k in low for k in ("404", "not found: table", "not found: dataset")) and "bigquery" in (type(e).__module__ + low):
        return "**Tabel/dataset BigQuery tidak ditemukan**. Hubungi admin — kemungkinan nama tabel berubah."
    if any(k in low for k in ("timeout", "timed out", "connection", "503", "502", "temporarily", "ssl")):
        return "**Koneksi ke BigQuery bermasalah / timeout**. Tunggu sebentar lalu upload ulang atau refresh halaman."
    if any(k in low for k in ("quota", "rate limit", "exceeded")):
        return "**Kuota BigQuery habis / terlalu banyak request**. Coba lagi beberapa menit lagi."
    if name == "KeyError":
        return f"Kolom/data yang dibutuhkan simulator **tidak ada**: `{msg}`. Biasanya karena data master di BigQuery berubah atau kolom di file tidak sesuai."
    if name in ("ValueError", "TypeError"):
        return f"Ada **nilai yang tidak bisa diproses** (format angka/teks tidak sesuai): `{name}: {msg}`. Cek isi kolom QTY dan PRODUCT CODE di file."
    return f"Error tak terduga: `{name}: {msg}`."

#################PO Simulator (For SPV) LOGIC SPV

if st.session_state.get('page') == 'po_spv':
    st.markdown("""<div class="hero-wrap">
        <div class="hero-tag">✦ PO Management</div>
        <div class="hero-title">PO Simulator (SPV)</div></div>""", unsafe_allow_html=True)
    st.divider()

    tab1, tab2 = st.tabs(["📖 How to Use", "📂 Upload & Simulate"])

    with tab1:
        st.header("How to Use the PO Simulator")
        with st.expander("📋 Step-by-Step Guide"):
            st.markdown("""
1. **Upload PO Data**: Upload file Excel atau CSV dengan kolom: `DISTRIBUTOR`, `PRODUCT CODE`, `DESCRIPTION`, `QTY`.
2. **Review Rejection Lists**: Cek manual rejection SKUs dan regional rejection jika ada.
3. **Simulate**: App akan fetch data stock & sales dari BigQuery, hitung WOI, dan apply approval/rejection rules.
4. **View Results**: Review simulated data termasuk Remark (Proceed / Reject / Suggest).
5. **Download Excel**: Pilih format output — Separate Sheets (per distributor) atau Single Sheet.
""")

        st.header("Rules & Calculations Logic")
        with st.expander("⚖️ Rules & Calculations Logic"):
            st.markdown("""
**Remark ditentukan berurutan:**

1. **Reject** jika:
   - SKU **tidak ditemukan** di sistem (BigQuery)
   - Ada di **regional rejection list** (Stop by Steve), kecuali region diizinkan
   - Ada di **manual rejection list**:
     - *Need approval email*: G2G-840, G2G-844, G2G-841, G2G-800, dll
     - *No tolerance to open*: G2G-2721, G2G-224, dll
   - **Remaining Allocation < 0** (Negative Allocation)
   - Supply Control = STOP PO / DISCONTINUED / OOS
   - PO Qty **>** Suggested Qty → **Reject with Suggestion**

2. **Proceed** jika:
   - PO Qty **<** Suggested Qty → **Proceed with Suggestion**
   - PO Qty **=** Suggested Qty → **Proceed**
   - NPD dengan allocation > 0 dan PO Qty ≤ remaining allocation
   - Tidak ada historical data, supply control bukan STOP/DISCONTINUED/OOS

3. **Additional Suggestion**: SKU tidak ada di PO tapi disarankan sistem (auto-filtered jika akan di-reject)

**WOI** = (Total Stock + PO/Suggested Qty) / Avg Weekly Sales LM
""")

        st.header("Manual Rejection SKUs")
        with st.expander("🚫 SKU yang di-reject manual (Steve)"):
            reject_data = [{"SKU": s, "Remark": "Need approval email"} for s in _MANUAL_REJECT_APPROVAL]
            reject_data += [{"SKU": s, "Remark": "No tolerance to open"} for s in _MANUAL_REJECT_NO_TOL]
            if reject_data:
                st.dataframe(pd.DataFrame(reject_data, columns=["SKU", "Remark"]).sort_values("SKU").reset_index(drop=True),
                             use_container_width=True, hide_index=True)
            else:
                st.caption("Belum ada SKU yang di-reject manual.")

        if _REJECTED_SKUS_1:
            st.header("Regional Rejection Rules")
            with st.expander("🌍 SKU dengan Pembatasan Regional"):
                st.markdown(f"**SKU: {', '.join(_REJECTED_SKUS_1)}**\n\nHanya diizinkan di region berikut:")
                for r in __REGION_LIST_1:
                    st.markdown(f"- {r}")
                st.markdown("**Region lain akan otomatis di-reject.**")

    with tab2:
        st.header("1. Download PO Template")

        st.download_button(
            label="📥 Download PO Template",
            data=create_po_template_excel(),
            file_name="po_template.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )

        st.header("2. Upload PO Data")
        uploaded_file = st.file_uploader(
            "Upload a PO file (.xlsx/.csv) containing: 'PRODUCT CODE', 'DESCRIPTION', 'QTY', and 'DISTRIBUTOR'.",
            type=["xlsx", "xls", "csv"],
            key="po_spv_uploader",
        )
        # Uploader hilang kalau pindah halaman -> simpan & pulihkan dari session_state
        if uploaded_file:
            st.session_state["_up_cache_po_spv"] = (uploaded_file.name, uploaded_file.getvalue())
        elif st.session_state.get("_up_cache_po_spv"):
            _n, _b = st.session_state["_up_cache_po_spv"]
            uploaded_file = io.BytesIO(_b)
            uploaded_file.name = _n
            _c1, _c2 = st.columns([5, 1])
            _c1.caption(f"♻️ File dipulihkan dari sesi sebelumnya: {_n}")
            if _c2.button("✖ Hapus", key="clear_up_cache_po_spv", use_container_width=True):
                st.session_state.pop("_up_cache_po_spv", None)
                st.rerun()

        if uploaded_file:
            _fname = getattr(uploaded_file, "name", "file")
            try:
                po_df, _notes = _read_spv_po_file(_fname, uploaded_file.getvalue())
            except _POFileError as e:
                st.error(f"❌ **Simulator tidak bisa membaca file `{_fname}`.**  \n{e}")
                st.stop()
            except Exception as e:
                st.error(f"❌ **Simulator tidak bisa membaca file `{_fname}`** karena error tak terduga: `{type(e).__name__}: {e}`")
                st.stop()
            st.success(f"File berhasil dibaca — {len(po_df):,} baris PO, {po_df['Distributor'].nunique()} distributor")
            for _n in _notes:
                st.caption("ℹ️ " + _n)
            st.write("Preview of uploaded PO data:")
            st.dataframe(po_df.drop(columns=["is_po_sku"]).head())

            st.header("3. PO Simulation")

            # Logika simulasi SAMA dengan PO Simulator - RSA (_run_po_simulation).
            # Hasil di-cache per file supaya ganti format output / rerun tidak simulasi ulang.
            import hashlib as _hashlib
            _sig = _hashlib.md5(uploaded_file.getvalue()).hexdigest()
            _need_cols = {"Suggested PO buffer", "Suggested QTY SO", "Suggested QTY Final",
                          "WOI Threshold", "WOI Threshold Status", "WOI STANDARD", "80% Max ST YTD",
                          "National Alloc %", "National Alloc Status",
                          "National PO MTD (SKU)", "National Alloc Total (SKU)"}  # penanda versi rumus baru -> cache lama otomatis dihitung ulang
            _spv_cache =st.session_state.get("sim_result_spv")
            if _spv_cache and _spv_cache.get("dfs"):
                _first = next(iter(_spv_cache["dfs"].values()))
                if (not _need_cols.issubset(_first.columns)) or _spv_cache.get("alloc_ver") != ALLOC_LOGIC_VERSION:
                    _spv_cache = None
            if _spv_cache is None or _spv_cache.get("sig") != _sig:
                _sim_in = po_df[["Distributor", "Customer SKU Code", "PO Qty"]].copy()
                try:
                    _dfs, _npd, _bm = _run_po_simulation(
                        _sim_in, "Customer SKU Code", "PO Qty", "Distributor",
                        _MANUAL_REJECT_APPROVAL, _MANUAL_REJECT_NO_TOL,
                        _REJECTED_SKUS_1, __REGION_LIST_1,
                        __REJECTED_SKUS_2, _REGION_LIST_2,
                        _LIMITED_SKUS_QTY, ___MAX_QTY_LIMIT,
                    )
                except Exception as e:
                    st.error("❌ **Simulator gagal memproses PO.**  \n" + _explain_sim_error(e))
                    with st.expander("Detail teknis (untuk dikirim ke admin)"):
                        import traceback as _tb
                        st.code(_tb.format_exc())
                    st.stop()
                _spv_cache = {"sig": _sig, "dfs": _dfs, "npd": _npd, "alloc_ver": ALLOC_LOGIC_VERSION}
                st.session_state["sim_result_spv"] = _spv_cache

            excel_dfs = _spv_cache["dfs"]
            all_npd_sku_list = _spv_cache["npd"]
            if not excel_dfs:
                st.error("❌ **Tidak ada distributor yang berhasil diproses.**  \n"
                         "Kemungkinan: (1) nama distributor di file tidak sama dengan master "
                         "(lihat pesan error di atas), (2) SKU di file tidak ada di data SKU/Stock BigQuery "
                         "untuk distributor tsb, atau (3) semua baris ter-filter. Perbaiki file lalu upload ulang.")
                st.session_state.pop("sim_result_spv", None)
                st.stop()
            st.success(f"Simulasi selesai — {len(excel_dfs)} distributor")

            # SPV: output sama persis dengan RSA, KECUALI kolom MOQ tidak ikut di Excel
            # + kolom bantu WOI Threshold tidak ikut; WOI STANDARD & 80% Max ST YTD tampil (sama dengan PO Result RSA)
            _MOQ_COLS = ["MOQ", "Check MOQ", "Suggested Min Order Qty",
                         "WOI Threshold"]
            spv_dfs = {k: v.drop(columns=_MOQ_COLS, errors="ignore").assign(_source_file=_fname) for k, v in excel_dfs.items()}

            try:
                st.subheader("4. Select Output Format and Download")
                output_format = st.radio(
                    "Choose Excel Output Format:",
                    ["Separate Sheets (One per Distributor)", "Single Sheet (All Distributors Stacked)"],
                    index=0
                )

                if output_format == "Single Sheet (All Distributors Stacked)":
                    final_excel_df = pd.concat(spv_dfs.values(), ignore_index=True)
                    xlsx_data = to_excel_single_sheet(final_excel_df, all_npd_sku_list)
                    file_name = "po_simulator_result_single_sheet.xlsx"
                else:
                    xlsx_data = to_excel_with_styling(spv_dfs, all_npd_sku_list)
                    file_name = "po_simulator_result_separate_sheets.xlsx"

                st.download_button(
                    label=f"📥 Download PO Simulator Excel ({output_format})",
                    data=xlsx_data,
                    file_name=file_name,
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    key="dl_po_spv_excel",
                )

                st.subheader("Simulated PO Data")
                final_display_df = pd.concat(spv_dfs.values(), ignore_index=True)
                final_cols = [
                    "Distributor", "SKU", "Product Name", "Assortment", "Supply Control",
                    "Avg Weekly Sales LM (Qty)", "Total Stock (Qty)", "Current WOI",
                    "PO Qty", "PO Value", "WOI (Stock + PO Ori)", "WOI Threshold Status", "Remark",
                    "Suggested PO buffer", "Suggested PO Value",
                    "Target SO", "Suggested QTY SO", "Suggested QTY Final", "Suggested Value Final",
                    "WOI After Buffer (Stock + Suggested Qty)",
                    "Stock + Suggested Qty WOI (Projection at EOM)",
                    "Remaining Allocation (By Region)",
                    "National Alloc %", "National Alloc Status",
                ]
                st.dataframe(final_display_df.reindex(columns=final_cols).reset_index(drop=True),
                             column_config={"National Alloc %": st.column_config.NumberColumn("National Alloc %", format="percent")})
            except Exception as e:
                st.error("❌ **Simulasi selesai, tapi hasil gagal dibuat jadi Excel/tabel.**  \n"
                         f"`{type(e).__name__}: {e}`  \nCoba upload ulang file; kalau masih sama, kirim detail ini ke admin.")
                with st.expander("Detail teknis"):
                    import traceback as _tb
                    st.code(_tb.format_exc())

    st.stop()


########################Request PO (For SPV)

st.markdown("""<div class="hero-wrap">
    <div class="hero-tag">✦ REQUEST PO</div>
    <div class="hero-title">REQUEST PO</div></div>""", unsafe_allow_html=True)
st.divider()

st.markdown("""<div class="pipeline-step active"><span class="step-number">1</span>
<strong>ISI DATA</strong>
<span class="badge badge-info" style="margin-left:.8rem;">Mandatory</span></div>""", unsafe_allow_html=True)

with st.popover("ⓘ Info Tutorial"):
    st.markdown("""
**Tentang PO File:**
1. Klik **Make a Copy** setelah pilih Distributor.
2. Copy SKU dan QTY untuk dimasukkan dalam Spreadsheet.
3. Buat Share File jadi **Anyone with Link - View** - Wajib.
4. Paste link Spreadsheet yang sudah di buat **Make Copy**.
5. Pilih Distributor dan Nama RSA yang akan di assign.
6. Lakukan Preview File terlebih dahulu.
7. Export File bisa dalam bentuk PDF atau Excel.

📌 **Template PO:** [Klik di sini](https://docs.google.com/spreadsheets/d/1_4SFn2_SvGm1on0EJkntYjC2cLvNZyDjX54zcQAWRtQ/copy)
""")

st.markdown("<br>", unsafe_allow_html=True)

# ── Drill-down suggestion ──
with st.container(border=True):
    drill_col1, drill_col2 = st.columns([2,1])
    with drill_col1:
        drill_dist = st.multiselect("Pilih Distributor untuk lihat suggestion SKU",
                                     options=["(Pilih Distributor)"] + CUSTOMER_NAMES, key="drill_distri")
                # Auto-sync ke selectbox distributor di bawah
        if drill_dist and any(d != "(Pilih Distributor)" for d in drill_dist):
            valid_drill = [d for d in drill_dist if d != "(Pilih Distributor)"]
            if valid_drill:
                _new_dist = valid_drill[0]
                if st.session_state.get("distri") != _new_dist:
                    st.session_state["distri"] = _new_dist
                    st.rerun()
    with drill_col2:
        _brand_btn = st.radio("Filter Brand", options=["All", "NXP", "BODIBREZE", "G2G"],
                              horizontal=True, key="drill_brand")
        drill_brand = {"NXP": "NEXTPRIME"}.get(_brand_btn, _brand_btn)

    if drill_dist and any(d != "(Pilih Distributor)" for d in drill_dist):
        drill_df = get_distributor_suggestions(drill_dist, drill_brand)
        if drill_df.empty:
            st.info("ℹ️ Tidak ada suggestion SKU.")
        else:
            drill_agg = (drill_df.groupby(["DISTRIBUTOR","SKU"], as_index=False)
                         .agg(SUGGESTION_QTY=("SUGGESTION_QTY","sum"),
                              REMAINING_ALLOCATION=("REMAINING_ALLOCATION","sum"),
                              CURRENT_WOI=("CURRENT_WOI","first"),
                              WOI_AFTER_PO=("WOI_AFTER_PO","first"),
                              STATUS_ALOKASI=("STATUS_ALOKASI","first"))
                         .sort_values(["DISTRIBUTOR","SKU"], ascending=[True,True])
                         .reset_index(drop=True))
            drill_agg = add_drill_extra_cols(drill_agg)
            drill_skus = drill_agg["SKU"].astype(str).str.upper().tolist()
            drill_names = get_sku_data(tuple(drill_skus))
            if not drill_names.empty:
                drill_names["sku"] = drill_names["sku"].astype(str).str.upper()
                drill_agg["SKU"] = drill_agg["SKU"].astype(str).str.upper()
                drill_agg = drill_agg.merge(
                    drill_names[["sku","product_name"]].rename(columns={"sku":"SKU","product_name":"PRODUCT_NAME"}),
                    on="SKU", how="left")
            else:
                drill_agg["PRODUCT_NAME"] = ""

            display_cols = [c for c in ["DISTRIBUTOR","SKU","PRODUCT_NAME","SUPPLY_CONTROL","ASSORTMENT","WOI_STANDARD","SUGGESTION_QTY","SUGGESTED_QTY_FINAL","MOQ","TARGET_SO","TARGET_SI","CURRENT_WOI","WOI_AFTER_PO","REMAINING_ALLOCATION","STATUS_ALOKASI"] if c in drill_agg.columns]
            tbl_df = drill_agg[display_cols].copy()
            for col in ["SUGGESTION_QTY","REMAINING_ALLOCATION","MOQ","TARGET_SO","TARGET_SI","SUGGESTED_QTY_FINAL"]:
                if col in tbl_df.columns:
                    tbl_df[col] = tbl_df[col].apply(lambda x: int(x) if pd.notna(x) else 0)
            tbl_df = tbl_df.rename(columns={"SUGGESTION_QTY": "SUGGESTED_BUFFER"})

            def _highlight_alokasi(val):
                if val == "Reject by Steve": return "background-color:#FFB6C1;color:#8B0000;font-weight:600;"
                elif val == "Terdapat Alokasi": return "background-color:#D6EAF8;color:#1A5490;font-weight:600;"
                elif val == "Alokasi Habis": return "background-color:#FADBD8;color:#922B21;font-weight:600;"
                return ""

            fmt_dict = {c: "{:.2f}" for c in ["CURRENT_WOI","WOI_AFTER_PO","WOI_STANDARD"] if c in tbl_df.columns}
            _STOP_SC = ("STOP PO", "DISCONTINUED", "OOS", "UNAVAILABLE")

            def _highlight_stop_row(row):
                if str(row.get("SUPPLY_CONTROL", "")).upper() in _STOP_SC:
                    return ["background-color:#FFC7CE;color:#9C0006;"] * len(row)
                return [""] * len(row)

            styled_tbl = tbl_df.style.format(fmt_dict)
            if "SUPPLY_CONTROL" in tbl_df.columns:
                styled_tbl = styled_tbl.apply(_highlight_stop_row, axis=1)
            _tgt_cols = [c for c in ["TARGET_SO", "TARGET_SI"] if c in tbl_df.columns]
            if _tgt_cols:
                styled_tbl = styled_tbl.map(
                    lambda v: "background-color:#E2F5D8;color:#2E6B1F;font-weight:600;" if pd.notna(v) and v > 0 else "",
                    subset=_tgt_cols)
            if "STATUS_ALOKASI" in tbl_df.columns:
                styled_tbl = styled_tbl.map(_highlight_alokasi, subset=["STATUS_ALOKASI"])
            st.markdown(
                "<div style='color:#888;font-size:0.72rem;font-style:italic;line-height:1.3;margin-bottom:6px;'>"
                "<b style='color:#000;'>SUGGESTED_QTY_FINAL</b> = angka terbesar (max) dari: Suggested QTY SO (max dari <b style='color:#000;'>SUGGESTED_BUFFER</b> dan <b style='color:#000;'>TARGET_SO</b> bersih dikurangi stock), "
                "Suggested QTY SI (max dari <b style='color:#000;'>SUGGESTED_BUFFER</b> dan <b style='color:#000;'>TARGET_SI</b> bersih dikurangi stock), dan <b style='color:#000;'>SUGGESTED_BUFFER</b>. "
                "Target bersih = Target - Actual MTD. Kalau <b style='color:#000;'>REMAINING_ALLOCATION</b> > 0, SO/SI dibatasi maksimal sebesar alokasi."
                "</div>", unsafe_allow_html=True)
            st.dataframe(styled_tbl, use_container_width=True, hide_index=True)

            # Export
            export_buf = io.BytesIO()
            with pd.ExcelWriter(export_buf, engine='openpyxl') as writer:
                tbl_df.to_excel(writer, index=False, sheet_name='PO Suggestion')
                ws_exp = writer.sheets['PO Suggestion']
                hdr_fill = PatternFill(start_color="8B2040", end_color="8B2040", fill_type="solid")
                hdr_font = Font(bold=True, color="FFFFFF")
                for cell in ws_exp[1]:
                    cell.fill = hdr_fill; cell.font = hdr_font
                    cell.alignment = Alignment(horizontal='center', vertical='center')
                hdrs_exp = {c.value: c.column for c in ws_exp[1]}
                sc_col = hdrs_exp.get("SUPPLY_CONTROL")
                if sc_col:
                    stop_fill = PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid")
                    for r in range(2, ws_exp.max_row+1):
                        if str(ws_exp.cell(row=r, column=sc_col).value or "").upper() in _STOP_SC:
                            for c in range(1, ws_exp.max_column+1):
                                ws_exp.cell(row=r, column=c).fill = stop_fill
                                ws_exp.cell(row=r, column=c).font = Font(color="9C0006")
                green_fill = PatternFill(start_color="E2F5D8", end_color="E2F5D8", fill_type="solid")
                for _tc in ("TARGET_SO", "TARGET_SI"):
                    _tcol = hdrs_exp.get(_tc)
                    if _tcol:
                        for r in range(2, ws_exp.max_row+1):
                            _v = ws_exp.cell(row=r, column=_tcol).value
                            if isinstance(_v, (int, float)) and _v > 0:
                                ws_exp.cell(row=r, column=_tcol).fill = green_fill
                                ws_exp.cell(row=r, column=_tcol).font = Font(color="2E6B1F", bold=True)
                alok_col = hdrs_exp.get("STATUS_ALOKASI")
                if alok_col:
                    alok_blue = PatternFill(start_color="D6EAF8", end_color="D6EAF8", fill_type="solid")
                    alok_red = PatternFill(start_color="FADBD8", end_color="FADBD8", fill_type="solid")
                    for r in range(2, ws_exp.max_row+1):
                        val = ws_exp.cell(row=r, column=alok_col).value
                        if val == "Terdapat Alokasi":
                            ws_exp.cell(row=r, column=alok_col).fill = alok_blue
                            ws_exp.cell(row=r, column=alok_col).font = Font(color="1A5490", bold=True)
                        elif val == "Alokasi Habis":
                            ws_exp.cell(row=r, column=alok_col).fill = alok_red
                            ws_exp.cell(row=r, column=alok_col).font = Font(color="922B21", bold=True)
                for col_cells in ws_exp.columns:
                    max_len = max((len(str(c.value)) if c.value else 0) for c in col_cells)
                    ws_exp.column_dimensions[col_cells[0].column_letter].width = min(max_len+4, 40)
                ws_exp.freeze_panes = "A2"

            fname_label = "_".join([d for d in drill_dist if d != "(Pilih Distributor)"])[:50]
            st.download_button(label="Export PO Suggestion (.xlsx)", data=export_buf.getvalue(),
                                file_name=f"PO_Suggestion_{fname_label}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx",
                                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                use_container_width=True, key="dl_po_suggestion")

            tpl_match = re.search(r'/spreadsheets/d/([a-zA-Z0-9_-]+)', TEMPLATE_PO_URL)
            copy_url = f"https://docs.google.com/spreadsheets/d/{tpl_match.group(1)}/copy" if tpl_match else TEMPLATE_PO_URL
            st.markdown(f"""<div style="margin-top:1rem;padding:.9rem 1.2rem;background:#FFF5F8;border:1px solid #F0C8D6;border-radius:10px;display:flex;align-items:center;justify-content:space-between;">
                <div style="font-size:.88rem;color:#5A1E38;">📄 Gunakan template PO ini, lalu isi dengan data suggestion di atas</div>
                <a href="{copy_url}" target="_blank" style="background:#F49CB6;color:#fff!important;text-decoration:none;padding:.45rem 1.1rem;border-radius:8px;font-size:.85rem;font-weight:700;white-space:nowrap;margin-left:1rem;">
                📝 Make a Copy Template PO</a></div>""", unsafe_allow_html=True)

st.divider()

RSA = ['Aqil','Alfaradi','Erliana','Rizky','Geirda','Rintan','Shaltsa','Daffa']
tabs = st.tabs(["🔗 Google Spreadsheet"])

with tabs[0]:
    gsheet_url = st.text_input("Google Spreadsheet URL",
                                placeholder="https://docs.google.com/spreadsheets/d/...",
                                label_visibility="collapsed")
    if st.button("Load Data"):
        if not gsheet_url.strip():
            st.warning("Masukkan link Google Spreadsheet dulu.")
        else:
            csv_url, sheet_id = gsheet_to_csv_url(gsheet_url)
            if csv_url is None:
                st.error("Link tidak valid.")
            else:
                with st.spinner("🌸 Loading data..."):
                    try:
                        req = urllib.request.Request(csv_url, headers={"User-Agent": "Mozilla/5.0"})
                        with urllib.request.urlopen(req, timeout=30) as resp:
                            data = resp.read()
                        def _read_csv_safe(raw, **kwargs):
                            for enc in ("utf-8","cp1252","latin-1","iso-8859-1"):
                                try:
                                    return pd.read_csv(io.BytesIO(raw), encoding=enc, on_bad_lines='skip', engine='python', **kwargs)
                                except Exception:
                                    continue
                            return pd.read_csv(io.BytesIO(raw), encoding="utf-8", encoding_errors="replace", on_bad_lines='skip', engine='python', **kwargs)
                        df_loaded = _read_csv_safe(data, dtype=str)
                        df_column = _read_csv_safe(data, header=8)
                        df_loaded = numeric_coerce(df_loaded)
                        st.session_state['raw_df'] = df_loaded
                        st.session_state['df'] = df_column
                        st.session_state['gsheet_url'] = gsheet_url
                        st.session_state['data_source'] = f"Google Sheet ({sheet_id[0]}...)"
                        st.session_state['source_type'] = 'GSHEET'
                        st.session_state.pop('export_bytes', None)
                        st.success("✅ Data berhasil dimuat!")
                        st.rerun()
                    except Exception as e:
                        st.error(f"⚠️ Gagal memuat data: {e}")
                        st.info("Pastikan link sudah diset ke 'Anyone with the link'.")

    if 'df' not in st.session_state:
        st.stop()

    df = st.session_state['df'].copy()

    # ── Validation ──
    val_errors = []
    has_product_code = 'PRODUCT CODE' in df.columns
    has_qty = 'QTY' in df.columns
    if not has_product_code: val_errors.append("❌ Kolom **PRODUCT CODE** tidak ditemukan.")
    if not has_qty: val_errors.append("❌ Kolom **QTY** tidak ditemukan.")
    if has_qty:
        df_check = df.copy()
        df_check['_qty_num'] = pd.to_numeric(df_check['QTY'].astype(str).str.replace(',','.').str.strip(), errors='coerce')
        invalid_qty = df_check[df_check['QTY'].notna() & df_check['QTY'].astype(str).str.strip().ne('') & df_check['_qty_num'].isna()]['QTY'].unique().tolist()
        if invalid_qty:
            val_errors.append(f"❌ Kolom **QTY** memiliki nilai bukan angka: `{'`, `'.join([str(v) for v in invalid_qty[:10]])}`")
    if has_product_code:
        df_pc = df['PRODUCT CODE'].dropna().astype(str).str.strip()
        df_pc = df_pc[df_pc != '']
        invalid_pc = df_pc[~df_pc.str.upper().str.match(r'^G2G-\S+$')].unique().tolist()
        if invalid_pc:
            val_errors.append(f"⚠️ **PRODUCT CODE** tidak sesuai format: `{'`, `'.join([str(v) for v in invalid_pc[:10]])}`")
        pc_list = df_pc.str.upper().unique().tolist()
        if pc_list:
            with st.spinner("🔍 Memvalidasi PRODUCT CODE ke BigQuery..."):
                bq_check = get_sku_data(tuple(pc_list))
            if not bq_check.empty:
                found_skus = set(bq_check['sku'].astype(str).str.upper().tolist())
                not_found = [p for p in pc_list if p not in found_skus]
                if not_found:
                    val_errors.append(f"❌ **PRODUCT CODE** tidak ditemukan di sistem: `{'`, `'.join(not_found[:10])}`")
            else:
                val_errors.append("⚠️ Tidak dapat memvalidasi PRODUCT CODE ke BigQuery")

    if val_errors:
        st.warning("**⚠️ Data perlu dicek ulang:**")
        for err in val_errors: st.markdown(f"- {err}")
        st.info("💡 Pastikan PRODUCT CODE sesuai format (contoh: **G2G-223**) dan QTY berisi angka.")
    else:
        st.success("✅ Validasi OK — PRODUCT CODE dan QTY sesuai format.")

    with st.container(border=True):
        col1, col2 = st.columns([1,1])
        with col1:
            st.markdown("**DISTRIBUTOR**")
            pilih = st.selectbox("", options=["(Pilih)"] + CUSTOMER_NAMES, key="distri", label_visibility="collapsed")
        with col2:
            st.markdown("**RSA NAME**")
            rsa_pilih = st.selectbox("", options=["(Pilih)"] + RSA, key="rsa", label_visibility="collapsed")

    distributor_selected = pilih != "(Pilih)"

    if distributor_selected:
        if 'DISTRIBUTOR' not in df.columns:
            df['DISTRIBUTOR'] = pilih
        else:
            df['DISTRIBUTOR'] = df['DISTRIBUTOR'].fillna(pilih)
        distributor_label = pilih
    else:
        if 'DISTRIBUTOR' in df.columns:
            _dist_vals = df['DISTRIBUTOR'].dropna().astype(str).str.strip()
            _dist_vals = _dist_vals[_dist_vals != ""]
            _uniq_dist = _dist_vals.unique().tolist()
        else:
            _uniq_dist = []

        if len(_uniq_dist) == 1:
            distributor_label = _uniq_dist[0]
            st.caption(f"ℹ️ Distributor otomatis terisi dari data: **{distributor_label}**")
        elif len(_uniq_dist) > 1:
            distributor_label = _uniq_dist[0]
            st.warning(f"⚠️ Ditemukan {len(_uniq_dist)} nilai distributor berbeda di data: {', '.join(_uniq_dist)}. Menggunakan **{distributor_label}** sebagai default — pilih manual di atas jika salah.")
        else:
            distributor_label = "Unnamed Distributor"
            st.warning("⚠️ Pilih Distributor (Optional)")
            if 'DISTRIBUTOR' not in df.columns:
                df['DISTRIBUTOR'] = ""

    df['QTY'] = pd.to_numeric(df['QTY'], errors='coerce').fillna(0)
    df['DPP'] = (
    df['DPP'].astype(str)
    .str.replace(r'[^\d,.-]', '', regex=True)
    .str.replace('.', '', regex=False)
    .str.replace(',', '.', regex=False)
    .pipe(pd.to_numeric, errors='coerce')
    .fillna(0))
    df['TOTAL PRICE'] = df['QTY'] * df['DPP']

    discount = 0
    sub_total = df['TOTAL PRICE'].sum()
    tax = sub_total * 0.11
    grand_total = sub_total - discount + tax
    count_sku = df['PRODUCT CODE'].notna().sum()

    with st.expander(f"👁 Lihat isi · {len(df)} baris", expanded=False):
        st.dataframe(df.iloc[:,:6].reset_index(drop=True), use_container_width=True)
        st.success(f"GRAND TOTAL: Rp {grand_total:,.0f} | Total SKU: {count_sku}")

    PRODUCT_LIST_URL = "https://docs.google.com/spreadsheets/d/1_4SFn2_SvGm1on0EJkntYjC2cLvNZyDjX54zcQAWRtQ/export?format=csv&gid=91084545"

    @st.cache_data(ttl=3600, show_spinner=False)
    def load_product_list() -> pd.DataFrame:
        try:
            df_raw = pd.read_csv(PRODUCT_LIST_URL, header=None, nrows=10, dtype=str)
            header_row = 0
            for i, row in df_raw.iterrows():
                row_str = ' '.join(row.fillna('').astype(str).str.upper().tolist())
                if any(k in row_str for k in ['PRODUCT','SKU','CODE']):
                    header_row = i; break
            df_p = pd.read_csv(PRODUCT_LIST_URL, header=header_row, dtype=str)
            df_p.columns = [str(c).strip().upper() for c in df_p.columns]
            return df_p
        except Exception as e:
            st.warning(f"Gagal load Product List: {e}")
            return pd.DataFrame()

    df_product = load_product_list()
    lifecycle_col = next((c for c in df_product.columns if any(k in c for k in ['LIFECYCLE','LIFE CYCLE','STATUS'])), None)
    product_code_col = next((c for c in df_product.columns if any(k in c for k in ['PRODUCT CODE','SKU','CODE'])), None)
    if lifecycle_col and product_code_col:
        df['PRODUCT CODE'] = df['PRODUCT CODE'].astype(str).str.strip()
        df_product[product_code_col] = df_product[product_code_col].astype(str).str.strip()
        df = df.merge(df_product[[product_code_col, lifecycle_col]].rename(
            columns={product_code_col:'PRODUCT CODE', lifecycle_col:'LIFECYCLE STATUS'}),
            on='PRODUCT CODE', how='left')
        preview_cols = [c for c in ['PRODUCT CODE','DESCRIPTION','LIFECYCLE STATUS'] if c in df.columns]
        df_preview = df[preview_cols].dropna(subset=['PRODUCT CODE']).copy()
        matched = df_preview['LIFECYCLE STATUS'].notna().sum()
        unmatched = df_preview['LIFECYCLE STATUS'].isna().sum()
        with st.expander(f"🔗 Preview Lifecycle Status · {matched} matched · {unmatched} not found", expanded=False):
            st.dataframe(df_preview.reset_index(drop=True), use_container_width=True, hide_index=True)

    st.divider()

    @st.cache_data(show_spinner=False)
    def fetch_template_xlsx(url: str) -> bytes:
        m = re.search(r'/spreadsheets/d/([a-zA-Z0-9_-]+)', url)
        if not m: return None
        gid_match = re.search(r'gid=(\d+)', url)
        gid = gid_match.group(1) if gid_match else '0'
        export_url = f"https://docs.google.com/spreadsheets/d/{m.group(1)}/export?format=xlsx&gid={gid}&single=true"
        req = urllib.request.Request(export_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
        wb = openpyxl.load_workbook(io.BytesIO(raw), data_only=False, keep_links=False)
        for sn in wb.sheetnames[2:]: del wb[sn]
        ws = wb.active
        if ws.max_row > 200: ws.delete_rows(201, ws.max_row - 200)
        if ws.max_column > 7: ws.delete_cols(8, ws.max_column - 7)
        buf = io.BytesIO(); wb.save(buf)
        return buf.getvalue()

    def export_to_template(df_data, template_bytes, distributor, rsa_name, discount):
        wb = openpyxl.load_workbook(io.BytesIO(template_bytes), data_only=False, keep_links=False)
        ws = wb.active
        ws['B3'] = distributor
        ws['E3'] = datetime.now().strftime("%d %B %Y")
        ws['E5'] = rsa_name
        COL_MAP = {'DISTRIBUTOR':1,'PRODUCT CODE':2,'DESCRIPTION':3,'QTY':4,'DPP':5,'TOTAL PRICE':6}
        START_ROW = 10
        CLEAR_UNTIL_ROW = ws.max_row + 5
        for r in range(START_ROW, CLEAR_UNTIL_ROW + 1):
            for c in range(1, 7):
                ws.cell(row=r, column=c).value = None
        SUMMARY_LABELS = ['SUB-TOTAL','DISCOUNTS','Tax (11%)','GRAND TOTAL']
        df_export = df_data[df_data['PRODUCT CODE'].notna() & ~df_data['QTY'].astype(str).isin(SUMMARY_LABELS)].copy()
        for r_offset, (_, row) in enumerate(df_export.iterrows()):
            excel_row = START_ROW + r_offset
            for col_name, col_idx in COL_MAP.items():
                if col_name == 'TOTAL PRICE':
                    ws.cell(row=excel_row, column=col_idx).value = f"=D{excel_row}*E{excel_row}"
                else:
                    val = row.get(col_name, "")
                    if pd.isna(val) or str(val).strip() in ('','nan','None'): val = None
                    ws.cell(row=excel_row, column=col_idx, value=val)
        last_data_row = START_ROW + len(df_export) - 1
        summary_start = last_data_row + 2
        sub_row, disc_row, tax_row, grand_row = summary_start, summary_start+1, summary_start+2, summary_start+3
        for row_idx, label, formula in [
            (sub_row, "SUB-TOTAL", f"=SUM(F{START_ROW}:F{last_data_row})"),
            (disc_row, "DISCOUNTS", "=0"),
            (tax_row, "Tax (11%)", f"=F{sub_row}*0.11"),
            (grand_row, "GRAND TOTAL", f"=F{sub_row}-F{disc_row}+F{tax_row}"),
        ]:
            ws.cell(row=row_idx, column=4, value=label)
            ws.cell(row=row_idx, column=6, value=formula)
        try:
            wb.calculation.fullCalcOnLoad = True; wb.calculation.calcMode = 'auto'
        except Exception: pass
        from openpyxl.styles import Border, Side
        sig_row = grand_row + 8
        _green_font = Font(bold=True, color="006400", size=10)
        _red_font = Font(bold=True, color="C00000", size=9)
        _black_font = Font(bold=True, color="000000", size=10)
        _thin_green = Side(border_style="thin", color="006400")
        _box_border = Border(left=_thin_green, right=_thin_green, top=_thin_green, bottom=_thin_green)
        ws.cell(row=sig_row, column=1, value="Initiated by,").font = _black_font
        cell_init = ws.cell(row=sig_row, column=2, value=f"ASM Approval, ({distributor})")
        cell_init.font = _green_font; cell_init.border = _box_border
        ws.cell(row=sig_row, column=6, value="APPROVE").font = _black_font
        ws.cell(row=sig_row+1, column=2, value="(mandatory sign)").font = _red_font
        ws.cell(row=sig_row+1, column=6, value="(SIGN/CAP DISTRIBUTOR)").font = _red_font
        buf = io.BytesIO(); wb.save(buf)
        return buf.getvalue()

    def excel_to_pdf(df_data, distributor, rsa_name, sub_total, tax, grand_total, discount=0):
        df_clean = df_data[df_data['PRODUCT CODE'].notna()].copy()
        df_clean['TOTAL PRICE'] = pd.to_numeric(
            df_clean['TOTAL PRICE'].astype(str).str.replace('.','').str.replace(',','.'), errors='coerce').fillna(0)
        buf = io.BytesIO()
        doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=15*mm, rightMargin=15*mm, topMargin=15*mm, bottomMargin=15*mm)
        elements = []
        styles = getSampleStyleSheet()
        
        # Header: title kiri + logo kanan
        title_style = ParagraphStyle('POHeader', parent=styles['Title'], fontName='Helvetica-Bold',
                                     fontSize=14, textColor=colors.black, alignment=0, spaceAfter=0)
        title_para = Paragraph("PUCHASE ORDER FORM", title_style)

        logo_path = os.path.join(BASE_DIR, 'logo.png')
        logo_cell = ''
        if os.path.exists(logo_path):
            try:
                logo_cell = Image(logo_path, width=35*mm, height=12*mm, kind='proportional')
            except Exception:
                logo_cell = ''

        header_tbl = Table([[title_para, logo_cell]], colWidths=[130*mm, 45*mm])
        header_tbl.setStyle(TableStyle([
            ('VALIGN',(0,0),(-1,-1),'MIDDLE'),
            ('ALIGN',(1,0),(1,0),'RIGHT'),
            ('BOTTOMPADDING',(0,0),(-1,-1),4),
        ]))
        elements.append(header_tbl)
        elements.append(Spacer(1, 4*mm))

        # Info block: 3 rows kiri-kanan (mirip Excel)
        info_data = [
            ['CUSTOMER NAME :', distributor, 'DATE :', datetime.now().strftime("%d %B %Y")],
            ['NPWP / ID CARD :', '', 'Berlaku Sampai:', ''],
            ['ADDRESS :', '', 'Issued by:', rsa_name],
        ]
        info_tbl = Table(info_data, colWidths=[35*mm, 70*mm, 30*mm, 40*mm])
        info_tbl.setStyle(TableStyle([
            ('FONTNAME',(0,0),(-1,-1),'Helvetica'),
            ('FONTSIZE',(0,0),(-1,-1),6),
            ('FONTNAME',(0,0),(0,-1),'Helvetica-Bold'),   
            ('FONTNAME',(2,0),(2,-1),'Helvetica-Bold'),  
            ('FONTNAME',(1,0),(1,0),'Helvetica-Bold'),    
            ('VALIGN',(0,0),(-1,-1),'MIDDLE'),
            ('BOTTOMPADDING',(0,0),(-1,-1),3),
        ]))
        elements.append(info_tbl)
        elements.append(Spacer(1, 6*mm))
        
        header = ['No','PRODUCT CODE','DESCRIPTION','QTY','DPP','TOTAL PRICE']
        data = [header]
        for i, (_, row) in enumerate(df_clean.iterrows(), start=1):
            qty = row.get('QTY',''); dpp = row.get('DPP',''); total = row.get('TOTAL PRICE',0)
            data.append([str(i), str(row.get('PRODUCT CODE','')), str(row.get('DESCRIPTION',''))[:40],
                         f"{qty}" if pd.notna(qty) else "",
                         f"{dpp:,.0f}" if isinstance(dpp,(int,float)) else str(dpp),
                         f"{total:,.0f}" if isinstance(total,(int,float)) else str(total)])
        data += [['','','','','SUB-TOTAL', f"{sub_total:,.0f}"],
                 ['','','','','DISCOUNTS', f"-{discount:,.0f}"],
                 ['','','','','Tax (11%)', f"{tax:,.0f}"],
                 ['','','','','GRAND TOTAL', f"{grand_total:,.0f}"]]
        n_data_rows = len(data)
        # Pakai indeks absolut (bukan negatif) supaya tabel aman saat terbelah ke halaman 2
        # (indeks negatif bikin reportlab IndexError di batas halaman).
        last_item = n_data_rows - 5          # baris item terakhir
        sub_r, last_r = n_data_rows - 4, n_data_rows - 1
        last_c = 5
        tbl = Table(data, colWidths=[10*mm,25*mm,70*mm,20*mm,20*mm,30*mm],
            rowHeights=[5.5*mm] + [4*mm]*(n_data_rows-1), repeatRows=1)
        _style = [
            ('BACKGROUND',(0,0),(last_c,0),colors.HexColor("#F1F382")),
            ('TEXTCOLOR',(0,0),(last_c,0),colors.black),
            ('FONTNAME',(0,0),(last_c,0),'Helvetica-Bold'),
            ('FONTSIZE',(0,0),(last_c,0),6),
            ('ALIGN',(0,0),(last_c,0),'CENTER'),
            ('FONTSIZE',(0,1),(last_c,last_r),6), ('ALIGN',(3,1),(last_c,last_r),'RIGHT'),
            ('VALIGN',(0,0),(last_c,last_r),'MIDDLE'),
            ('FONTNAME',(4,sub_r),(last_c,last_r),'Helvetica-Bold'),
            ('BACKGROUND',(4,last_r),(last_c,last_r),colors.HexColor('#F7F0F0')),
            ('BOTTOMPADDING',(0,0),(last_c,last_r),2), ('TOPPADDING',(0,0),(last_c,last_r),2),
        ]
        if last_item >= 1:
            _style += [
                ('FONTNAME',(0,1),(last_c,last_item),'Helvetica-Bold'),
                ('ROWBACKGROUNDS',(0,1),(last_c,last_item),[colors.white,colors.HexColor('#FAFAFA')]),
            ]
        _style.append(('GRID',(0,0),(last_c,last_item),0.4,colors.HexColor("#000000")))
        tbl.setStyle(TableStyle(_style))
        elements.append(tbl)
        elements.append(Spacer(1, 30*mm))
        sig_data = [['Initiated by,', f'ASM Approval, ({distributor})', '', 'APPROVE'],
                    ['', '(mandatory sign)', '', '(SIGN/CAP DISTRIBUTOR)']]
        sig_tbl = Table(sig_data, colWidths=[25*mm,70*mm,20*mm,60*mm])
        sig_tbl.setStyle(TableStyle([
            ('FONTNAME',(0,0),(-1,0),'Helvetica-Bold'),   
            ('FONTSIZE',(0,0),(-1,0),6),                  
            ('FONTNAME',(0,1),(-1,1),'Helvetica'),        
            ('FONTSIZE',(0,1),(-1,1),7),                  
            ('TEXTCOLOR',(1,0),(1,0),colors.HexColor("#000000")),
            ('TEXTCOLOR',(1,1),(1,1),colors.HexColor('#C00000')),
            ('TEXTCOLOR',(3,1),(3,1),colors.HexColor('#C00000')),
            ]))
        
        elements.append(sig_tbl)
        doc.build(elements)
        return buf.getvalue()

    if st.button("🔄 Generate", use_container_width=True):
        if distributor_label == "Unnamed Distributor":
            st.error("❌ Tidak bisa generate — distributor tidak ditemukan. Pilih manual dulu.")
            st.stop()
        with st.spinner("Prepare file..."):
            try:
                fetch_template_xlsx.clear()  
                tpl_bytes = fetch_template_xlsx(st.session_state['gsheet_url'])
                export_bytes = export_to_template(df, tpl_bytes, distributor_label, rsa_pilih, discount)
                st.session_state['export_bytes'] = export_bytes
            except Exception as e:
                st.error(f"Gagal generate file: {e}")
                st.session_state.pop('export_bytes', None)

    if 'export_bytes' in st.session_state:
        prog = st.progress(0)
        for i in range(101):
            prog.progress(i, text="Processing complete" if i == 100 else f"Loading... {i}%")

        safe_dist_name = re.sub(r'[\\/*?:"<>|]', "", distributor_label).strip() or "Unnamed_Distributor"

        dl_col1, dl_col2 = st.columns(2)
        with dl_col1:
            st.download_button(label="Export Excel", data=st.session_state['export_bytes'],
                                file_name=f"PO_{safe_dist_name}_{datetime.now().strftime('%Y%m%d')}.xlsx",
                                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                use_container_width=True, key="dl_excel")
        with dl_col2:
            try:
                pdf_bytes = excel_to_pdf(df, distributor_label, rsa_pilih, sub_total, tax, grand_total, discount)
                st.download_button(label="📄 Export PDF", data=pdf_bytes,
                                    file_name=f"PO_{safe_dist_name}_{datetime.now().strftime('%Y%m%d')}.pdf",
                                    mime="application/pdf", use_container_width=True, key="dl_pdf")
            except Exception as e:
                st.error(f"Gagal generate PDF: {e}")
