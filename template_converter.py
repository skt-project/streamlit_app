import io
import os
import re
import zipfile
from collections import defaultdict
from datetime import date, datetime
import numpy as np
from typing import Dict, List, Tuple, Optional
import streamlit as st
import pandas as pd
from difflib import get_close_matches
from google.cloud import bigquery
from google.api_core.exceptions import NotFound
from google.oauth2 import service_account

# =========================
# Environment / Secrets
# =========================
try:
    gcp_secrets = st.secrets["connections"]["bigquery"]
    private_key = gcp_secrets["private_key"].replace("\\n", "\n")
    credentials = service_account.Credentials.from_service_account_info({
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
    BQ_DATASET = st.secrets["bigquery"]["dataset"]
    BQ_CONFIGS_TABLE = st.secrets["bigquery"]["config_table"]
except Exception:
    _CRED_FILENAME = "skintific-data-warehouse-ea77119e2e7a.json"
    # Tried in order: file next to this script, then the original C:\script location.
    GCP_CREDENTIALS_PATHS = [
        os.path.join(os.path.dirname(os.path.abspath(__file__)), _CRED_FILENAME),
        os.path.join(r"C:\script", _CRED_FILENAME), 
    ]
    GCP_PROJECT_ID = "skintific-data-warehouse"
    BQ_DATASET = "gt_schema"
    BQ_CONFIGS_TABLE = "distributor_configs"
    credentials = None
    for _path in GCP_CREDENTIALS_PATHS:
        if not os.path.isfile(_path):
            continue
        try:
            credentials = service_account.Credentials.from_service_account_file(_path)
            break
        except Exception:
            continue

# =========================
# Master Schema
# =========================
MASTER_SCHEMA: List[str] = [
    "Customer Code",
    "Customer Name",
    "Customer Branch Code",
    "Customer Branch Name",
    "Customer Address",
    "PO Date",
    "PO Number",
    "Customer Store Code",
    "Customer Store Name",
    "Customer SKU Code",
    "Customer SKU Name",
    "Qty",
]

FIXED_FIRST_5 = MASTER_SCHEMA[:5]

BRAND_PREFIXES = {
    "SKINTIFIC": "11",
    "G2G": "12",
    "TIMEPHORIA": "13",
    "FACERINNA": "1A",
    "BODIBREZE": "17",
    "NEXTPRIME": "17"
}
BRAND_OPTIONS = list(BRAND_PREFIXES.keys())
# Brands whose generated rows are merged into a single file when both are converted.
_MERGED_BRANDS = ("NEXTPRIME", "BODIBREZE")

# Distributors whose raw files require the 3M cleaning pipeline
# (matched via case-insensitive prefix)
M3_DISTRIBUTOR_PREFIX = "pt mitra makmur mandiri sejahtera"
#kalo ada tambahan perbedaan customer branch code tiap brand-------------------------


CUSTOMER_CODE_OVERRIDES = {
    ("CV SUKSES SEHATI SELARAS - BAU BAU", "17"): "17SSS",
}

# ---------------------------------------------------------------------------
# SKU CODE DARI SKU NAME, per kode distributor (DST...)
# ---------------------------------------------------------------------------
# Untuk distributor yang Customer SKU Code-nya tidak bisa dipakai, kode SKU
# diambil dari akhir Customer SKU Name: mulai dari identifier TERAKHIR yang
# ditemukan sampai habis.
#   "G2G PDRN 5% ... 30 GR / G2G-223"  + identifier "G2G-"  ->  "G2G-223"
#
# Kalau nanti ada kasus yang sama di distributor lain, cukup tambah 1 baris:
#     "DSTxxx": "IDENTIFIER-",
# Kunci = awalan Customer Store Code / Customer Branch Code (DST...).
# Hasilnya otomatis ikut aturan split brand (SKU berawalan G -> file G2G,
# selain itu -> NXP_BB), jadi G2G dan NXP_BB bisa di-download sekaligus.
# Urutan pengambilan kode untuk tiap baris:
#   1) identifier terakhir di atas (G2G -> "G2G-223")
#   2) kalau tidak ada: teks setelah pemisah terakhir di bawah, untuk NXP / BB
#      "NEXTPRIME ACNE CARE FACIAL WASH 100 GR / NJM102001" -> "NJM102001"
#   3) kalau dua-duanya tidak ada: Customer SKU Code lama dibiarkan.
SKU_CODE_FALLBACK_SEPARATOR = "/"
SKU_CODE_FROM_NAME_BY_DST: Dict[str, str] = {
    "DST185": "G2G-",
    # "DST999": "NJM-",   # contoh kasus lain
}

# Kode DST yang brand file outputnya ditentukan dari huruf pertama CUSTOMER SKU NAME
#CASE KALAU SKU CODE ENGGA SKU G2G/ubah customer sku code
# (bukan SKU Code): "G..." -> G2G, "N..." (NEXTPRIME) dan lainnya -> NXP_BB.
# Kasus lain yang sama: cukup tambahkan kodenya di sini, mis. ("DST227", "DST999").
SKU_LABEL_FROM_NAME_DST: Tuple[str, ...] = ("DST227", "DST235", "DST190")

# Format Customer Store Code khusus per kode DST (= static Customer Branch Code di config):
#   Store Code = Branch Code + infix + kode customer yang di-nol-kan di depan sampai `pad` digit.
#   DST227, kode 2008  ->  "DST227MK-002008"   (angka yang sudah >= 6 digit tidak diubah)
# Kasus lain yang sama: tambahkan 1 baris, mis. "DSTxxx": {"infix": "AB-", "pad": 5}.
STORE_CODE_FORMAT_BY_DST: Dict[str, Dict] = {
    "DST227": {"infix": "MK-", "pad": 6},
}

STORE_CODE_FROM_NAME_DIST ="CV SUKSES SEHATI SELARAS - BAU BAU"  
STORE_CODE_FROM_NAME_PREFIX = "DST356-"  
# Store code = static Customer Branch Code (e.g. DST305) + the text before the
# first "-" in Customer Store Name ("R3178 - SAGA BEAUTY" -> "DST305R3178").
STORE_CODE_BRANCH_PLUS_NAME_HEAD_DIST = "CV SENDISTAR UTAMA ABADI"
# Master distributor table for BQ lookups
BQ_MASTER_DISTRIBUTOR_TABLE = "skintific-data-warehouse.gt_schema.master_distributor"

# Columns that must remain text end-to-end (leading zeros, codes, names).
# Never coerce these through int/float/pandas numeric inference.
TEXT_FIELDS: Tuple[str, ...] = (
    "Customer SKU Code",
    "Customer SKU Name",
    "Customer Store Code",
    "Customer Store Name",
    "PO Number",
)

_TEXT_FIELD_ALIASES = {
    "customer sku code",
    "customer_sku_code",
    "customer sku name",
    "customer_sku_name",
    "customer store code",
    "customer_store_code",
    "customer store name",
    "customer_store_name",
    "po number",
    "po_number",
    # 3M intermediate columns that feed the master text fields
    "product code",
    "product name",
    "no. transaksi",
    "id cust distributor",
}

_BLANK_TOKENS = {"", "nan", "none", "<na>", "<nat>", "nat", "null"}
_FLOAT_ARTIFACT_RE = re.compile(r"^-?\d+\.0+$")


def is_text_field(col_name: object) -> bool:
    """True when a column is one of the five string-only identity fields (or an alias)."""
    if col_name is None:
        return False
    raw = str(col_name).strip()
    if raw in TEXT_FIELDS:
        return True
    lowered = raw.lower()
    snake = lowered.replace(" ", "_")
    spaced = lowered.replace("_", " ")
    return (
        lowered in _TEXT_FIELD_ALIASES
        or snake in _TEXT_FIELD_ALIASES
        or spaced in _TEXT_FIELD_ALIASES
    )


def as_text(value) -> str:
    """Coerce a cell to text without converting numeric-looking strings to numbers.

    Preserves leading zeros (``00123`` stays ``00123``). Excel float artifacts
    such as ``123.0`` become ``123`` without calling ``int()`` on a string, so
    ``00123.0`` becomes ``00123`` rather than ``123``. Blanks / NaN become
    ``""`` rather than ``"nan"``.
    """
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except (ValueError, TypeError):
        pass

    if isinstance(value, bool):
        return str(value)

    if isinstance(value, int):
        return str(value)

    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return str(value)

    if isinstance(value, str):
        s = value.strip()
        if s.lower() in _BLANK_TOKENS:
            return ""
        # Strip a trailing .0 on an all-digit string without going through int(),
        # so leading zeros survive (``00123.0`` -> ``00123``).
        if _FLOAT_ARTIFACT_RE.match(s):
            return s.split(".")[0]
        return s

    s = str(value).strip()
    if s.lower() in _BLANK_TOKENS:
        return ""
    return s


def series_as_text(series: pd.Series) -> pd.Series:
    """Return a pandas ``string`` dtype series with blanks as empty strings."""
    return series.map(as_text, na_action=None).astype("string")


def norm_col(value) -> str:
    """Canonical column name: NFKC (folds NBSP etc.), collapsed whitespace, lowercase."""
    import unicodedata
    text = "" if value is None else str(value)
    text = unicodedata.normalize("NFKC", text)
    text = text.replace("​", "").replace("﻿", "")
    return " ".join(text.split()).lower()


def uniquify_column_names(columns) -> List[str]:
    """Make headers unique the way pandas mangles duplicates (name, name.1, name.2).

    Distributor files often repeat labels such as TYPE. Duplicate names later
    crash Streamlit preview via PyArrow: 'Duplicate column names found'.
    """
    seen: Dict[str, int] = {}
    unique: List[str] = []
    for raw in columns:
        name = "" if raw is None else str(raw)
        count = seen.get(name, 0)
        unique.append(name if count == 0 else f"{name}.{count}")
        seen[name] = count + 1
    return unique


# =========================
# PO Date parsing
# =========================
# pandas >= 2.0 infers ONE datetime format from the first non-null value of a
# column and coerces every value that does not match it to NaT. Distributor
# .xls exports routinely mix representations inside a single date column: xlrd
# hands pandas real datetime objects, and str() renders those with microseconds
# only when the stored serial has a sub-second remainder, so one column holds
# both "2026-09-01 15:23:40.213000" and "2026-09-08 11:16:33". The batch call
# locks onto whichever style appears first and blanks all the rest - if the
# first row is the one without microseconds, virtually the whole PO Date column
# comes out empty.
#
# The helpers below keep the original vectorised parse (so any value that
# already converted is untouched) and only re-try the values it dropped.

# Excel date serials: 20000 = 1954-10-03, 80000 = 2119-01-24. A bare number
# outside that window is far more likely to be a mis-mapped numeric column than
# a date, so it stays blank.
_EXCEL_SERIAL_MIN = 20000
_EXCEL_SERIAL_MAX = 80000
_EXCEL_EPOCH = pd.Timestamp("1899-12-30")
_BARE_NUMBER_RE = re.compile(r"^\d+(?:\.\d+)?$")


def _parse_single_po_date(value) -> Optional[str]:
    """Parse one PO Date cell the vectorised pass dropped. Returns YYYY-MM-DD or None."""
    text = as_text(value)
    if not text:
        return None

    # An Excel date serial that leaked through as a bare number ("46266.6414").
    if _BARE_NUMBER_RE.match(text):
        try:
            number = float(text)
        except ValueError:
            return None
        if _EXCEL_SERIAL_MIN <= number <= _EXCEL_SERIAL_MAX:
            return (_EXCEL_EPOCH + pd.to_timedelta(number, unit="D")).strftime("%Y-%m-%d")
        return None

    # Element-wise parse: same parser and same defaults as the vectorised call
    # (so a given value is still read the same way), but without the
    # single-format constraint, so a row written in a different style than
    # row 0 resolves instead of becoming NaT.
    stamp = pd.to_datetime(text, errors="coerce")
    if pd.isna(stamp):
        return None
    return stamp.strftime("%Y-%m-%d")


def _parse_po_date_legacy(series: pd.Series) -> pd.Series:
    """Parse a PO Date source column to ``YYYY-MM-DD`` strings.

    Values the vectorised parse already handled keep exactly the result they
    had before; only the ones it coerced to NaT are retried per value. Blank
    and genuinely unparseable cells stay empty, as before.

    Assembled positionally through numpy rather than by masked assignment on
    the datetime Series: the vectorised parse and the per-value retry can land
    on different datetime resolutions (us vs ns), and writing one into the
    other raises.
    """
    parsed = pd.to_datetime(series, errors="coerce")
    values = parsed.dt.strftime("%Y-%m-%d").to_numpy(dtype=object)
    missing = parsed.isna().to_numpy()
    if missing.any():
        source = series.to_numpy(dtype=object)
        values[missing] = [_parse_single_po_date(v) for v in source[missing]]
    return pd.Series(values, index=series.index, dtype=object)


# ISO-like date at the start of a cell: "2026-09-01", "2026-09-01 10:00:00",
# "2026-09-01 10;00;00", "2026/9/1T10:00". Everything after the date (any time
# format, even malformed ones) is ignored because only the date is needed.
_ISO_LIKE_DATE_RE = re.compile(r"^\s*(\d{4})\s*[-/.]\s*(\d{1,2})\s*[-/.]\s*(\d{1,2})(?!\d)")

# A date is treated as day/month-swapped only when its as-written month is a
# clear minority of the file and the swapped month is the clear majority.
_SWAP_MINORITY_MAX_SHARE = 0.25   # as-written month: <= 25% of rows (or a single row)
_SWAP_MAJORITY_MIN_SHARE = 0.50   # swapped month:   >= 50% of rows ...
_SWAP_MAJORITY_MIN_COUNT = 3      # ... and at least 3 rows


# Dates in an upload are expected to fall in this month or the previous N months
# (up to today). Used to spot day/month swaps: a date outside this window whose
# swapped reading is inside it gets corrected. Raise N if users upload older data.
_PLAUSIBLE_MONTHS_BACK = 1


def _plausible_date_window() -> Tuple[date, date]:
    """(first day of N months ago, today)."""
    today = date.today()
    month_index = today.year * 12 + (today.month - 1) - _PLAUSIBLE_MONTHS_BACK
    return date(month_index // 12, month_index % 12 + 1, 1), today


def _extract_ymd(value) -> Optional[Tuple[int, int, int]]:
    m = _ISO_LIKE_DATE_RE.match(as_text(value))
    return (int(m.group(1)), int(m.group(2)), int(m.group(3))) if m else None


def _valid_ymd(y: int, m: int, d: int) -> bool:
    try:
        date(y, m, d)
        return True
    except ValueError:
        return False


def _resolve_iso_dates(
    triples: List[Tuple[int, int, int]],
    fix_swapped: bool = True,
    report: Optional[List[Dict]] = None,
) -> List[Optional[str]]:
    """Resolve (year, a, b) written as YYYY-a-b to YYYY-MM-DD strings.

    ``a`` is *supposed* to be the month and ``b`` the day. When the file has
    day and month swapped (YYYY-DD-MM):
      * certain: ``a`` > 12 can only be a day  -> swap.
      * likely:  both readings are valid dates, but ``a`` is a rare month in
        this file while ``b`` is the dominant one -> swap.
    Anything else is left as written. Swaps are appended to ``report``.
    """
    # Pass 1: classify, and count months from rows we can read unambiguously.
    kinds: List[str] = []
    month_count: Dict[Tuple[int, int], int] = {}
    for y, a, b in triples:
        as_is = 1 <= a <= 12 and _valid_ymd(y, a, b)
        swapped = 1 <= b <= 12 and _valid_ymd(y, b, a)
        if as_is and swapped and a != b:
            kind, month = "ambiguous", a
        elif as_is:
            kind, month = "keep", a
        elif swapped:
            kind, month = "swap", b
        else:
            kind, month = "invalid", None
        kinds.append(kind)
        if month is not None:
            month_count[(y, month)] = month_count.get((y, month), 0) + 1

    total = max(sum(month_count.values()), 1)

    # Votes for the ambiguous rows: how often each value shows up in the
    # "month" slot (2nd part) vs the "day" slot (3rd part) over all readable
    # rows. A YYYY-DD-MM file has a constant/dominant 3rd part (the real month,
    # e.g. 11 = closing month) while the 2nd part varies randomly.
    slot_month: Dict[Tuple[int, int], int] = {}
    slot_day: Dict[Tuple[int, int], int] = {}
    for (y, a, b), kind in zip(triples, kinds):
        if kind == "invalid":
            continue
        slot_month[(y, a)] = slot_month.get((y, a), 0) + 1
        slot_day[(y, b)] = slot_day.get((y, b), 0) + 1
    readable = max(sum(slot_month.values()), 1)

    out: List[Optional[str]] = []
    for (y, a, b), kind in zip(triples, kinds):
        do_swap = False
        if kind == "invalid":
            out.append(None)
            continue
        if kind == "swap":
            do_swap = fix_swapped
            if not fix_swapped:
                out.append(None)
                continue
        elif kind == "ambiguous" and fix_swapped:
            cnt_a = slot_month.get((y, a), 0)   # a as written month
            # b is the "real" month if it shows up as a day in swapped rows AND as
            # a month in correctly written rows (e.g. 2026-11-25 next to 2026-03-11).
            cnt_b = slot_day.get((y, b), 0) + slot_month.get((y, b), 0)
            do_swap = (
                (cnt_a <= max(1, _SWAP_MINORITY_MAX_SHARE * readable) or cnt_a < cnt_b)
                and cnt_b >= max(_SWAP_MAJORITY_MIN_COUNT, _SWAP_MAJORITY_MIN_SHARE * readable)
            )
            # Today's date wins over the heuristic above: an upload normally holds
            # dates from this month / last month. If the date as written falls
            # outside that window but its day/month-swapped reading falls inside,
            # it is a swap (2026-05-11 uploaded in Dec 2026 -> 2026-11-05).
            # If the as-written date is already in the window, keep it.
            window_lo, window_hi = _plausible_date_window()
            as_written_ok = window_lo <= date(y, a, b) <= window_hi
            swapped_ok = window_lo <= date(y, b, a) <= window_hi
            if as_written_ok:
                do_swap = False
            elif swapped_ok:
                do_swap = True
        month, day = (b, a) if do_swap else (a, b)
        result = f"{y:04d}-{month:02d}-{day:02d}"
        out.append(result)
        if do_swap and report is not None:
            report.append({"Original": f"{y:04d}-{a:02d}-{b:02d}", "Corrected": result})
    return out


# Written-out month names (Indonesian + English, full or abbreviated):
# "01 okt 2026", "1-Oktober-2026", "01 Agu 26", "Oct 1, 2026". Unambiguous, so
# they bypass the swap heuristic.
_MONTH_NAMES = {
    "jan": 1, "januari": 1, "january": 1,
    "feb": 2, "februari": 2, "february": 2, "pebruari": 2,
    "mar": 3, "maret": 3, "march": 3,
    "apr": 4, "april": 4,
    "mei": 5, "may": 5,
    "jun": 6, "juni": 6, "june": 6,
    "jul": 7, "juli": 7, "july": 7,
    "agu": 8, "agt": 8, "agus": 8, "agustus": 8, "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "okt": 10, "oktober": 10, "oct": 10, "october": 10,
    "nov": 11, "nop": 11, "november": 11, "nopember": 11,
    "des": 12, "dec": 12, "desember": 12, "december": 12,
}
_DAY_MON_YEAR_RE = re.compile(r"^\s*(\d{1,2})\s*[-/. ,]\s*([A-Za-z]{3,9})\.?\s*[-/. ,]\s*(\d{4}|\d{2})(?!\d)")
_MON_DAY_YEAR_RE = re.compile(r"^\s*([A-Za-z]{3,9})\.?\s*[-/. ]\s*(\d{1,2})\s*[-/. ,]\s*(\d{4})(?!\d)")


def _parse_named_month_date(value) -> Optional[str]:
    """'01 okt 2026' / 'Oct 1, 2026' -> '2026-10-01'; None if not that style."""
    text = as_text(value)
    if not text:
        return None
    m = _DAY_MON_YEAR_RE.match(text)
    if m:
        day, mon, year = m.group(1), m.group(2), m.group(3)
    else:
        m = _MON_DAY_YEAR_RE.match(text)
        if not m:
            return None
        mon, day, year = m.group(1), m.group(2), m.group(3)
    month = _MONTH_NAMES.get(mon.lower())
    if month is None:
        return None
    y = int(year)
    if len(year) == 2:
        y += 2000
    if not _valid_ymd(y, month, int(day)):
        return None
    return f"{y:04d}-{month:02d}-{int(day):02d}"


# "02/11/2026", "2-11-2026", "02.11.2026 10:00" are day/month/year (Indonesian
# convention): 02/11/2026 = 2 November. The generic pandas parser would read
# them month-first (= 11 February), so they are handled explicitly.
_DAY_FIRST_RE = re.compile(r"^\s*(\d{1,2})\s*[-/.]\s*(\d{1,2})\s*[-/.]\s*(\d{4})(?!\d)")


def _parse_day_first_date(value) -> Optional[str]:
    """'02/11/2026' -> '2026-11-02'; None if not that style or not a valid date."""
    m = _DAY_FIRST_RE.match(as_text(value))
    if not m:
        return None
    day, month, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not _valid_ymd(year, month, day):
        return None
    return f"{year:04d}-{month:02d}-{day:02d}"


def parse_po_date(
    series: pd.Series,
    fix_swapped: bool = True,
    report: Optional[List[Dict]] = None,
) -> pd.Series:
    """Parse a PO Date source column to ``YYYY-MM-DD`` strings (date only).

    * ISO-like cells ("2026-09-01 10:00:00", "2026-09-01 10;00;00", ...) are read
      by regex, so any time part is dropped and cannot break parsing.
    * With ``fix_swapped``, YYYY-DD-MM typos are corrected (see
      ``_resolve_iso_dates``); each correction is appended to ``report``.
    * Written-out months ("01 okt 2026", "1-Agustus-2026", "Oct 1, 2026") are
      converted directly (Indonesian and English names).
    * All other formats go through the original pandas parser unchanged.
    """
    source = series.to_numpy(dtype=object)
    triples = [_extract_ymd(v) for v in source]
    iso_pos = [i for i, t in enumerate(triples) if t is not None]
    other_pos = [i for i, t in enumerate(triples) if t is None]

    values = np.full(len(source), None, dtype=object)
    if iso_pos:
        resolved = _resolve_iso_dates([triples[i] for i in iso_pos], fix_swapped, report)
        for i, v in zip(iso_pos, resolved):
            values[i] = v
    legacy_pos = []
    for i in other_pos:
        named = _parse_named_month_date(source[i])
        if named is None:
            named = _parse_day_first_date(source[i])
        if named is not None:
            values[i] = named
        else:
            legacy_pos.append(i)
    if legacy_pos:
        sub = series.iloc[legacy_pos]
        values[legacy_pos] = _parse_po_date_legacy(sub).to_numpy(dtype=object)
    return pd.Series(values, index=series.index, dtype=object)


def force_text_columns(
    df: pd.DataFrame, columns: Optional[List[str]] = None
) -> pd.DataFrame:
    """Force identity fields (or an explicit column list) to string dtype."""
    if df is None:
        return df
    df = df.copy()
    cols = columns if columns is not None else [c for c in df.columns if is_text_field(c)]
    for col in cols:
        if col in df.columns:
            df[col] = series_as_text(df[col])
    return df


def _excel_cell_to_text(cell) -> str:
    """Read an openpyxl cell as text, preserving string values and leading zeros."""
    value = cell.value
    if value is None:
        return ""

    data_type = getattr(cell, "data_type", None)
    if data_type in ("s", "str", "inlineStr"):
        return as_text(value)

    fmt = (getattr(cell, "number_format", None) or "").strip()
    fmt_clean = fmt.replace("\\", "").split(";")[0]
    if (
        data_type == "n"
        and isinstance(value, (int, float))
        and re.fullmatch(r"0+", fmt_clean)
    ):
        try:
            if float(value).is_integer():
                return f"{int(value):0{len(fmt_clean)}d}"
        except (ValueError, OverflowError, OSError):
            pass

    return as_text(value)


def _read_excel_cells_as_text(
    uploaded_file,
    sheet_name=0,
    header: Optional[int] = 0,
) -> pd.DataFrame:
    """Load an .xlsx workbook cell-by-cell as text (no pandas type inference)."""
    from openpyxl import load_workbook

    if hasattr(uploaded_file, "seek"):
        uploaded_file.seek(0)

    wb = load_workbook(uploaded_file, data_only=True, read_only=True)
    try:
        if isinstance(sheet_name, str):
            if sheet_name not in wb.sheetnames:
                raise ValueError(f"Sheet {sheet_name!r} not found")
            ws = wb[sheet_name]
        else:
            ws = wb.worksheets[int(sheet_name)]

        # Files with a bloated declared dimension (e.g. A1:XFD1048576 from stray
        # formatting) make read-only mode walk millions of empty cells. Ignore the
        # declared size and scan only cells that actually exist.
        try:
            ws.reset_dimensions()
        except Exception:
            pass

        all_rows: List[List[str]] = []
        for row in ws.iter_rows():
            all_rows.append([_excel_cell_to_text(c) for c in row])
    finally:
        wb.close()

    # Trailing rows with no text at all only add work downstream.
    while all_rows and not any(all_rows[-1]):
        all_rows.pop()

    if not all_rows:
        return pd.DataFrame()

    # openpyxl read-only rows can have different lengths. pandas 3 warns (and a
    # later version will raise) on ragged rows, so pad every row to the same width.
    width = max(len(r) for r in all_rows)
    for r in all_rows:
        if len(r) < width:
            r.extend([""] * (width - len(r)))

    if header is None:
        return pd.DataFrame(all_rows)

    header_idx = int(header)
    if header_idx >= len(all_rows):
        return pd.DataFrame()

    columns = uniquify_column_names(
        [
            cell if cell != "" else f"Unnamed: {i}"
            for i, cell in enumerate(all_rows[header_idx])
        ]
    )
    data = all_rows[header_idx + 1 :]
    return pd.DataFrame(data, columns=columns)


def sniff_file_kind(uploaded_file) -> str:
    """Detect the real format from file content, not the extension.

    Returns "xlsx" (also xlsm), "ods", "xls" (legacy binary), "html" (fake .xls
    exported as an HTML table), or "unknown" (treated as CSV/text by callers).
    Lets a mislabelled file (xlsx saved as .xls, .xls that is really xlsx, ...)
    still load.
    """
    # Only the first couple of KB are needed; reading the whole upload on every
    # rerun copies the full file into RAM each time.
    if hasattr(uploaded_file, "seek"):
        uploaded_file.seek(0)
    data = uploaded_file.read(2048)
    if hasattr(uploaded_file, "seek"):
        uploaded_file.seek(0)
    if isinstance(data, str):
        data = data.encode("utf-8", errors="ignore")

    if data[:4] == b"PK\x03\x04":
        try:
            # ZipFile reads just the central directory from the file object.
            with zipfile.ZipFile(uploaded_file) as zf:
                names = set(zf.namelist())
            if "xl/workbook.xml" in names or "xl/workbook.bin" in names:
                return "xlsx"
            if "content.xml" in names and "mimetype" in names:
                return "ods"
        except zipfile.BadZipFile:
            pass
        finally:
            if hasattr(uploaded_file, "seek"):
                uploaded_file.seek(0)
        return "unknown"
    if data[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
        return "xls"
    head = data[:2048].lstrip(b"\xef\xbb\xbf \t\r\n").lower()
    if head.startswith((b"<html", b"<!doctype html", b"<table", b"<?xml")):
        return "html"
    return "unknown"


def _read_excel_as_text(
    uploaded_file,
    sheet_name=0,
    header: Optional[int] = 0,
) -> pd.DataFrame:
    """Read any Excel-like file as text, whatever its extension says.

    .xlsx goes through openpyxl (cell-by-cell, keeps leading zeros); .xls, .ods
    and others fall back to pandas dtype=str.
    """
    name = str(getattr(uploaded_file, "name", "") or "").lower()
    kind = sniff_file_kind(uploaded_file)
    use_openpyxl = kind == "xlsx" or (kind == "unknown" and not name.endswith(".xls"))
    if use_openpyxl:
        try:
            return _read_excel_cells_as_text(
                uploaded_file, sheet_name=sheet_name, header=header
            )
        except ValueError:
            raise
        except Exception:
            pass

    if hasattr(uploaded_file, "seek"):
        uploaded_file.seek(0)

    if kind == "html":
        tables = pd.read_html(
            uploaded_file,
            header=header,
            keep_default_na=False,
            converters=defaultdict(lambda: str),  # keep text; "00123" must not become 123
        )
        if not tables:
            raise ValueError("No table found in the uploaded file")
        df = tables[0]
        return df.apply(lambda col: col.map(as_text))

    kwargs = {"dtype": str, "keep_default_na": False, "header": header}
    if sheet_name is not None:
        kwargs["sheet_name"] = sheet_name
    df = pd.read_excel(uploaded_file, **kwargs)
    return df.apply(lambda col: col.map(as_text))



# =========================
# BigQuery Client
# =========================
@st.cache_resource(show_spinner=False)
def get_bq_client() -> bigquery.Client:
    if credentials is None:
        raise RuntimeError(
            "BigQuery credentials not found. Add [connections.bigquery] to "
            ".streamlit/secrets.toml, or place the service-account JSON at: "
            + " or ".join(GCP_CREDENTIALS_PATHS)
        )
    return bigquery.Client(credentials=credentials, project=credentials.project_id)


# =========================
# BigQuery Bootstrap
# =========================
@st.cache_resource(show_spinner=False)
def ensure_bq_objects():
    """Create dataset/table if missing. Cached: runs once per server process, not per rerun."""
    client = get_bq_client()
    dataset_ref = bigquery.Dataset(f"{client.project}.{BQ_DATASET}")
    try:
        client.get_dataset(dataset_ref)
    except NotFound:
        client.create_dataset(dataset_ref)

    schema_configs = [
        bigquery.SchemaField("distributor", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("static_fields", "JSON", mode="REQUIRED"),
        bigquery.SchemaField("mapping", "JSON", mode="REQUIRED"),
        bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("updated_by", "STRING", mode="REQUIRED"),
    ]
    table_configs_id = f"{client.project}.{BQ_DATASET}.{BQ_CONFIGS_TABLE}"
    try:
        client.get_table(table_configs_id)
    except NotFound:
        table = bigquery.Table(table_configs_id, schema=schema_configs)
        client.create_table(table)


# =========================
# BigQuery Helpers
# =========================
@st.cache_data(ttl=600, show_spinner=False)
def list_distributors() -> List[str]:
    client = get_bq_client()
    sql = f"""
    SELECT distributor
    FROM `{client.project}.{BQ_DATASET}.{BQ_CONFIGS_TABLE}`
    ORDER BY distributor
    """
    rows = client.query(sql).result()
    return [r.distributor for r in rows]


@st.cache_data(ttl=300, show_spinner=False)
def get_config(distributor: str) -> Optional[Dict]:
    client = get_bq_client()
    sql = f"""
    SELECT static_fields, mapping
    FROM `{client.project}.{BQ_DATASET}.{BQ_CONFIGS_TABLE}`
    WHERE distributor = @distributor
    LIMIT 1
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("distributor", "STRING", distributor)
        ]
    )
    rows = list(client.query(sql, job_config=job_config).result())
    if not rows:
        return None
    return {
        "static_fields": rows[0].static_fields,
        "mapping": rows[0].mapping,
    }


@st.cache_data(ttl=3600, max_entries=2000, show_spinner=False)
def lookup_branch_info_by_store_prefix(store_code_prefix: str) -> Optional[Dict]:
    """
    Looks up Customer Branch Code and Customer Branch Name from master_distributor
    using the first 6 digits of the Customer Store Code.

    Column mapping in master_distributor:
        distributor_code  → Customer Branch Code
        distributor       → Customer Branch Name

    Results are cached so repeated calls with the same prefix won't
    re-hit BigQuery (most rows in a file share the same branch).
    """
    if not store_code_prefix or store_code_prefix.strip() in ("", "nan"):
        return None

    prefetched = _BRANCH_PREFETCH.get(store_code_prefix)
    if prefetched is not None:
        return dict(prefetched)

    client = get_bq_client()
    sql = f"""
    SELECT
        distributor_code,
        distributor
    FROM `{BQ_MASTER_DISTRIBUTOR_TABLE}`
    WHERE distributor_code = @store_prefix
    LIMIT 1
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("store_prefix", "STRING", store_code_prefix)
        ]
    )
    try:
        rows = list(client.query(sql, job_config=job_config).result())
    except Exception:
        return None

    if not rows:
        return None

    return {
        "Customer Branch Code": rows[0].distributor_code or "",
        "Customer Branch Name": rows[0].distributor or "",
    }


def _prefetch_branch_info(prefixes) -> None:
    """Batch-load master_distributor rows for many store prefixes in one query and
    seed the per-prefix cache used by lookup_branch_info_by_store_prefix.

    Best effort: on any failure the per-prefix lookups still work on their own.
    """
    prefixes = sorted(p for p in prefixes if p)
    if len(prefixes) < 2:
        return
    try:
        client = get_bq_client()
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ArrayQueryParameter("prefixes", "STRING", prefixes)]
        )
        sql = f"""
        SELECT distributor_code, distributor
        FROM `{BQ_MASTER_DISTRIBUTOR_TABLE}`
        WHERE distributor_code IN UNNEST(@prefixes)
        """
        found: Dict[str, Dict] = {}
        for r in client.query(sql, job_config=job_config).result():
            found.setdefault(r.distributor_code, {
                "Customer Branch Code": r.distributor_code or "",
                "Customer Branch Name": r.distributor or "",
            })
    except Exception:
        return
    # Prefixes found here are cheap to serve; misses fall through to the
    # existing per-prefix path so behaviour is unchanged.
    _BRANCH_PREFETCH.update(found)


_BRANCH_PREFETCH: Dict[str, Dict] = {}


# =========================
# 3M Daily ST Cleaning
# =========================
def is_3m_distributor(distributor_name: str) -> bool:
    """Returns True if the distributor should use the 3M cleaning pipeline."""
    return distributor_name.lower().startswith(M3_DISTRIBUTOR_PREFIX)


def clean_3m_daily_st(uploaded_file) -> pd.DataFrame:
    """
    Parse and flatten the 3M Daily ST Upload Template (.xlsx).

    The raw file has a report-style layout where each transaction block starts
    with a header line like:
        "No. Trans : JL/M3-26020183 [ 09-02-2026 ] - ONE MART"
    followed by product rows. Column 7 of that header row carries the
    distributor store ID ("Store Code Suggestion").

    Returns a flat intermediate DataFrame with columns:
        Product Code | Product Name | Kuantitas | No. TRANSAKSI | PO Date |
        ID CUST DISTRIBUTOR | Customer Store Name
    """
    df = _read_excel_as_text(uploaded_file, sheet_name="TEMPLATE", header=None)

    records = []
    current_trans = None
    current_po_date = None
    current_store_id = None
    current_store_name = None

    # Plain numpy rows are far faster than DataFrame.iterrows (no Series per row).
    for row in df.to_numpy(dtype=object):
        cell0 = as_text(row[0])

        # Transaction header
        # Pattern: "No. Trans : JL/M3-26020183 [ 09-02-2026 ] - ONE MART"
        if "No. Trans :" in cell0:
            match = re.match(
                r"No\.\s*Trans\s*:\s*(\S+)\s*\[\s*(\d{2}-\d{2}-\d{4})\s*\]\s*-\s*(.+)",
                cell0,
            )
            if match:
                current_trans = as_text(match.group(1))
                # Convert DD-MM-YYYY → YYYY-MM-DD to align with master schema
                current_po_date = pd.to_datetime(
                    match.group(2), format="%d-%m-%Y"
                ).strftime("%Y-%m-%d")
                current_store_name = as_text(match.group(3))

            col7 = as_text(row[7]) if len(row) > 7 else ""
            # Leave blank for unregistered stores
            current_store_id = "" if col7 in ("Not Registered", "") else col7

        # Product row (col 0 is a numeric barcode ≥ 10 digits)
        elif cell0.isdigit() and len(cell0) >= 10:
            records.append(
                {
                    "Product Code": cell0,  # keep as text; do not int() (strips leading zeros)
                    "Product Name": as_text(row[1]),
                    "Kuantitas": row[2],
                    "No. TRANSAKSI": as_text(current_trans),
                    "PO Date": current_po_date,
                    "ID CUST DISTRIBUTOR": as_text(current_store_id),
                    "Customer Store Name": as_text(current_store_name),
                }
            )

    result = pd.DataFrame(records)
    if not result.empty:
        result["Kuantitas"] = pd.to_numeric(result["Kuantitas"], errors="coerce")
        result = force_text_columns(
            result,
            [
                "Product Code",
                "Product Name",
                "No. TRANSAKSI",
                "ID CUST DISTRIBUTOR",
                "Customer Store Name",
            ],
        )
    return result


def map_3m_to_master(
    cleaned: pd.DataFrame,
    static_fields: Dict[str, str],
    brand_prefix: str,
) -> Tuple[pd.DataFrame, List[str], List[str]]:
    """
    Maps the intermediate 3M cleaned DataFrame to MASTER_SCHEMA.

    Customer Name and Customer Branch Code are resolved by looking up the
    first 6 digits of each row's Customer Store Code in master_distributor.
    Falls back to static_fields values when no BQ match is found.

    Returns (mapped_df, unregistered_stores, bq_lookup_misses).
    """
    out = pd.DataFrame(index=cleaned.index)

    # Fixed columns from static_fields (overridden below where BQ lookup wins)
    for col in FIXED_FIRST_5:
        out[col] = static_fields.get(col, "")

    # Apply brand prefix to Customer Code
    out["Customer Code"] = brand_prefix + static_fields.get("Customer Code", "")

    # Dynamic columns
    out["PO Date"] = cleaned["PO Date"]
    out["PO Number"] = series_as_text(cleaned["No. TRANSAKSI"])
    out["Customer Store Code"] = series_as_text(cleaned["ID CUST DISTRIBUTOR"])
    out["Customer Store Name"] = series_as_text(cleaned["Customer Store Name"])
    out["Customer SKU Code"] = series_as_text(cleaned["Product Code"])
    out["Customer SKU Name"] = series_as_text(cleaned["Product Name"])
    out["Qty"] = cleaned["Kuantitas"]

    # BQ lookup: Customer Name & Customer Branch Code per store prefix
    bq_lookup_misses: List[str] = []

    def enrich_from_bq(store_code: str) -> pd.Series:
        prefix = store_code[:6] if len(store_code) >= 6 else store_code
        # Blank store code → blank Name, Branch Code, and Branch Name
        if not prefix or prefix in ("", "nan"):
            return pd.Series({
                "Customer Name": "",
                "Customer Branch Code": "",
                "Customer Branch Name": "",
            })
        result = lookup_branch_info_by_store_prefix(prefix)
        if result:
            # BQ hit – distributor_code → Branch Code, distributor → Branch Name
            return pd.Series({
                "Customer Name": static_fields.get("Customer Name", ""),
                "Customer Branch Code": result.get("Customer Branch Code", ""),
                "Customer Branch Name": result.get("Customer Branch Name", ""),
            })
        # BQ miss – record prefix for warning and fall back to static_fields
        bq_lookup_misses.append(prefix)
        return pd.Series({
            "Customer Name": static_fields.get("Customer Name", ""),
            "Customer Branch Code": static_fields.get("Customer Branch Code", ""),
            "Customer Branch Name": static_fields.get("Customer Branch Name", ""),
        })

    # Resolve once per unique store code (not once per row, which built a
    # pd.Series per row and was very slow on large files).
    store_codes = out["Customer Store Code"].astype(object)
    # Warm the lookup cache with ONE BigQuery round trip for all prefixes,
    # instead of one query per prefix.
    _prefetch_branch_info(
        {c[:6] for c in store_codes.unique() if c and c[:6] not in ("", "nan")}
    )
    lookup = {code: enrich_from_bq(code) for code in store_codes.unique()}
    for col in ("Customer Name", "Customer Branch Code", "Customer Branch Name"):
        out[col] = store_codes.map(lambda code, c=col: lookup[code][c])

    # Deduplicate miss list
    bq_lookup_misses = list(dict.fromkeys(bq_lookup_misses))

    # Collect unregistered stores
    unregistered = (
        cleaned.loc[cleaned["ID CUST DISTRIBUTOR"] == "", "Customer Store Name"]
        .unique()
        .tolist()
    )

    out = force_text_columns(out[MASTER_SCHEMA])
    return out, unregistered, bq_lookup_misses


# =========================
# Deduplication / Qty Sum
# =========================
def drop_null_qty(df: pd.DataFrame) -> Tuple[pd.DataFrame, int]:
    """Drop rows whose Qty is empty/non-numeric. A Qty of 0 is kept.

    Returns (filtered_df, number_of_rows_dropped).
    """
    qty = pd.to_numeric(df["Qty"], errors="coerce")
    keep = qty.notna()
    return df[keep].reset_index(drop=True), int((~keep).sum())


def drop_blank_po_and_sku(df: pd.DataFrame) -> Tuple[pd.DataFrame, int]:
    """Drop rows with BOTH PO Number and Customer SKU Code empty.

    These are report artefacts such as "TOTAL" / subtotal lines, not real orders.
    Returns (filtered_df, number_of_rows_dropped).
    """
    po = series_as_text(df["PO Number"]).str.strip()
    sku = series_as_text(df["Customer SKU Code"]).str.strip()
    drop = (po == "") & (sku == "")
    return df[~drop].reset_index(drop=True), int(drop.sum())


def deduplicate_and_sum_qty(df: pd.DataFrame) -> pd.DataFrame:
    """
    Groups by all MASTER_SCHEMA columns except Qty and sums Qty for
    duplicate rows (i.e. rows where every non-Qty column is identical).

    Returns a DataFrame with the same column order as MASTER_SCHEMA.
    """
    group_cols = [col for col in MASTER_SCHEMA if col != "Qty"]

    df = df.copy()
    df["Qty"] = pd.to_numeric(df["Qty"], errors="coerce").fillna(0)

    # Identity fields must stay text so groupby does not coerce "00123" -> 123
    df = force_text_columns(df)

    result = (
        df.groupby(group_cols, as_index=False, dropna=False)["Qty"]
        .sum()
    )

    return force_text_columns(result[MASTER_SCHEMA])


# =========================
# Intelligent Mapping
# =========================
def intelligent_mapping(
    df: pd.DataFrame,
    static_fields: Dict[str, str],
    mapping: Dict[str, str],
    brand_prefix: str,
    distributor: str,   # ✅ required
    enable_fuzzy: bool = True,
    fuzzy_cutoff: float = 0.6,
    date_fix_log: Optional[List[Dict]] = None,
    manual_mapping: Optional[Dict[str, str]] = None,
) -> Tuple[pd.DataFrame, Dict[str, str], List[str]]:

    out = pd.DataFrame()
    effective_mapping = {}
    failed_columns = []

    df = df.copy()
    df.columns = uniquify_column_names([norm_col(col) for col in df.columns])
    df = force_text_columns(df)
    mapping_lower = {k: norm_col(v) for k, v in mapping.items()}
    # User-picked columns win over the stored config (and skip fuzzy matching).
    for target_col, source_col in (manual_mapping or {}).items():
        mapping_lower[target_col] = norm_col(source_col)

    for col in FIXED_FIRST_5:
        out[col] = [static_fields.get(col, "")] * len(df)

    # Customer Address is OPTIONAL to map: when a source column is configured (or
    # picked manually) it overrides the static address row by row; blank cells
    # and unmapped files keep the static address.
    address_static = static_fields.get("Customer Address", "")
    address_src = mapping_lower.get("Customer Address", "")
    if address_src and address_src in df.columns:
        address = series_as_text(df[address_src])
        out["Customer Address"] = address.where(address != "", address_static).astype(object)
        effective_mapping["Customer Address"] = address_src

    customer_code_static = static_fields.get("Customer Code", "")
    override = CUSTOMER_CODE_OVERRIDES.get((distributor.strip().upper(), brand_prefix))
    if override:
        out["Customer Code"] = override
    else:
        out["Customer Code"] = brand_prefix + customer_code_static

    # Khusus CV SUKSES SEHATI SELARAS - BAU BAU: store code dibentuk dari store name
    store_name_prefix = (                                              # <-- BARU
        STORE_CODE_FROM_NAME_PREFIX                                    # <-- BARU
        if distributor.strip().upper() == STORE_CODE_FROM_NAME_DIST    # <-- BARU
        else None                                                      # <-- BARU
    )                                                                  # <-- BARU

    head_of_name_mode = (
        distributor.strip().upper() == STORE_CODE_BRANCH_PLUS_NAME_HEAD_DIST
    )

    needed = [c for c in MASTER_SCHEMA if c not in FIXED_FIRST_5]

    for target in needed:
        src = mapping_lower.get(target, "")
        if src and src in df.columns:
            if target == "PO Date":
                out[target] = parse_po_date(df[src], report=date_fix_log)
            else:
                out[target] = df[src]
            effective_mapping[target] = src
        else:
            out[target] = None

    if enable_fuzzy:
        for target in needed:
            if target == "Customer Store Code" and (store_name_prefix or head_of_name_mode):
                continue  # dibentuk dari Customer Store Name         # <-- BARU
            if out[target].isna().all():
                guesses = get_close_matches(
                    target.lower(), df.columns.tolist(), n=1, cutoff=fuzzy_cutoff
                )
                if guesses:
                    src = guesses[0]
                    if target == "PO Date":
                        out[target] = parse_po_date(df[src], report=date_fix_log)
                    else:
                        out[target] = df[src]
                    effective_mapping[target] = src
                else:
                    failed_columns.append(target)

    out = force_text_columns(out)

    if distributor.upper() == "CV SINAR SAKTI":
        po = series_as_text(out["PO Number"])
        out["PO Number"] = po.map(
            lambda x: x if (not x or x.startswith("SS")) else "SS" + x
        )

    if store_name_prefix:                                             #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS
        names = series_as_text(out["Customer Store Name"])            #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS
        out["Customer Store Code"] = names.map(                       #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS
            lambda x: store_name_prefix + x if x else ""              #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS
        )                                                             #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS
        effective_mapping["Customer Store Code"] = (                  #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS
            f"CONCAT({store_name_prefix}, Customer Store Name)"       #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS
        )                                                             #MODIFIKASI DISTRI CV SUKSES SEHATI SELARAS

    branch_code_prefix = static_fields.get("Customer Branch Code", "")

    if head_of_name_mode:
        names = series_as_text(out["Customer Store Name"])
        out["Customer Store Code"] = names.map(
            lambda x: branch_code_prefix + x.split("-", 1)[0].strip() if x else ""
        )
        effective_mapping["Customer Store Code"] = (
            f"{branch_code_prefix} + text before '-' in Customer Store Name"
        )
        # Customer Store Name = teks setelah "-" ("R3178 - SAGA BEAUTY" -> "SAGA BEAUTY");
        # kalau tidak ada "-", nama dibiarkan apa adanya.
        out["Customer Store Name"] = names.map(
            lambda x: x.split("-", 1)[1].strip() if "-" in x else x
        )

    original_store_code_col = effective_mapping.get("Customer Store Code")

    if not store_name_prefix and not head_of_name_mode and branch_code_prefix and original_store_code_col:  # <-- BARU: not store_name_prefix
        store = series_as_text(out["Customer Store Code"])
        fmt = STORE_CODE_FORMAT_BY_DST.get(branch_code_prefix.strip().upper())
        if fmt:
            # Format khusus per DST, mis. DST227: "DST227" + "MK-" + kode customer 6 digit
            # (2008 -> 002008) = "DST227MK-002008". Kode kosong dibiarkan kosong.
            def _format_store_code(x: str) -> str:
                x = x.replace("'", "").replace("’", "").strip()
                if not x:
                    return ""
                if x.isdigit():
                    x = x.zfill(fmt["pad"])
                return branch_code_prefix + fmt["infix"] + x

            out["Customer Store Code"] = store.map(_format_store_code)
            effective_mapping["Customer Store Code"] = (
                f"{branch_code_prefix}{fmt['infix']} + {original_store_code_col} "
                f"(zero-padded to {fmt['pad']} digits)"
            )
        else:
            out["Customer Store Code"] = store.map(lambda x: branch_code_prefix + x)
            effective_mapping["Customer Store Code"] = (
                f"PREFIXED({branch_code_prefix}){original_store_code_col}"
            )

    # Hapus tanda petik tunggal (') dari Customer Store Code, mis. DST185'0001240 -> DST1850001240
    out["Customer Store Code"] = series_as_text(out["Customer Store Code"]).str.replace(
        "'", "", regex=False
    ).str.replace("’", "", regex=False)

    # Customer SKU Code ditimpa dari akhir Customer SKU Name untuk kode DST yang
    # terdaftar di SKU_CODE_FROM_NAME_BY_DST (mis. DST185 -> "G2G-223").
    store_codes_up = series_as_text(out["Customer Store Code"]).str.upper()
    branch_codes_up = series_as_text(out["Customer Branch Code"]).str.upper()
    codes = series_as_text(out["Customer SKU Code"]).tolist()
    names = series_as_text(out["Customer SKU Name"]).tolist()
    for dst, identifier in SKU_CODE_FROM_NAME_BY_DST.items():
        hit = (
            store_codes_up.str.startswith(dst.upper()) | branch_codes_up.str.startswith(dst.upper())
        ).tolist()
        if not any(hit):
            continue
        ident = identifier.upper()
        for i, is_hit in enumerate(hit):
            if not is_hit:
                continue
            pos = names[i].upper().rfind(ident)
            if pos >= 0:  # 1) identifier ketemu (mis. "G2G-223")
                codes[i] = names[i][pos:].strip()
                continue
            sep = names[i].rfind(SKU_CODE_FALLBACK_SEPARATOR)
            if sep >= 0:  # 2) NXP/BB: teks setelah "/" terakhir (mis. "NJM102001")
                tail = names[i][sep + 1:].strip()
                if tail:
                    codes[i] = tail
            # 3) tidak ada keduanya -> SKU Code lama dibiarkan
    out["Customer SKU Code"] = pd.Series(codes, index=out.index, dtype="string")

    out = force_text_columns(out[MASTER_SCHEMA])
    return out, effective_mapping, failed_columns


# =========================
# Utilities
# =========================
def list_sheet_names(uploaded_file) -> List[str]:
    """Sheet names of a workbook (xlsx/xlsm/xls/ods). Empty for CSV/HTML/unreadable files."""
    kind = sniff_file_kind(uploaded_file)
    try:
        if hasattr(uploaded_file, "seek"):
            uploaded_file.seek(0)
        if kind == "xlsx":
            from openpyxl import load_workbook

            wb = load_workbook(uploaded_file, read_only=True)
            try:
                return [str(n) for n in wb.sheetnames]
            finally:
                wb.close()
        if kind in ("xls", "ods"):
            xl = pd.ExcelFile(uploaded_file, engine="odf" if kind == "ods" else None)
            return [str(n) for n in xl.sheet_names]
    except Exception:
        return []
    finally:
        if hasattr(uploaded_file, "seek"):
            uploaded_file.seek(0)
    return []


def read_any_table(uploaded_file, sheet_name=0) -> pd.DataFrame:
    """Read CSV/Excel with every column as text so leading zeros are not inferred away.

    The format is detected from the file content, so a file with the wrong
    extension (xlsx named .xls, xls named .xlsx, HTML table named .xls, a CSV
    named .xlsx) still loads. ``sheet_name`` (name or index) picks the sheet of
    a multi-sheet workbook; it is ignored for CSV/HTML.
    """
    name = uploaded_file.name.lower()
    kind = sniff_file_kind(uploaded_file)
    if kind == "unknown":
        if name.endswith((".csv", ".xlsx", ".xlsm", ".xls", ".ods")):
            # No Excel signature: most likely a CSV/text export with an Excel extension.
            kind = "csv"
        else:
            st.error("Unsupported file type. Please upload a .csv, .xls, .xlsx, or .ods file.")
            return pd.DataFrame()

    if hasattr(uploaded_file, "seek"):
        uploaded_file.seek(0)

    if kind == "csv":
        raw = uploaded_file.read()
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8-sig", errors="ignore")
        lines = raw.splitlines()
        first_line = lines[0] if lines else ""
        uploaded_file.seek(0)
        sep = max([",", ";", "\t", "|"], key=first_line.count)
        df = pd.read_csv(
            uploaded_file,
            sep=sep,
            dtype=str,
            keep_default_na=False,
            na_filter=False,
            encoding="utf-8-sig",
        )
    elif kind == "ods":
        df = pd.read_excel(
            uploaded_file,
            dtype=str,
            keep_default_na=False,
            engine="odf",
            sheet_name=sheet_name,
        )
    else:  # xlsx / xls / html
        df = _read_excel_as_text(uploaded_file, sheet_name=sheet_name, header=0)

    # Sanitize every column: preserve leading-zero strings, turn NaN into "".
    df.columns = uniquify_column_names(df.columns)
    df = df.apply(lambda col: col.map(as_text))
    df = force_text_columns(df)
    return df


def output_file_name(dist: str, brand_label: str) -> str:
    """<distributor>_<BRAND>_<YYYYMMDD_HHMMSS>.xlsx"""
    base = re.sub(r"[^A-Za-z0-9]+", "_", dist).strip("_") or "converted"
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return f"{base}_{brand_label}_{stamp}.xlsx"


@st.cache_data(show_spinner=False, max_entries=8)
def to_excel_bytes(df: pd.DataFrame, sheet_name: str = "Data") -> bytes:
    """Serialize a DataFrame to Excel, writing identity fields as true Excel text.

    Cached: download buttons are rebuilt on every rerun, and writing the workbook
    cell by cell is slow, so identical frames are serialized only once.
    """
    buf = io.BytesIO()
    df = force_text_columns(df)
    with pd.ExcelWriter(buf, engine="xlsxwriter") as writer:
        # pandas styles its own header row (bold, centred, bordered). Write the data
        # without a header and add a plain, unstyled header row ourselves.
        df.to_excel(writer, index=False, header=False, startrow=2, sheet_name=sheet_name)
        workbook = writer.book
        worksheet = writer.sheets[sheet_name]
        worksheet.write_row(1, 0, [str(c) for c in df.columns])  # header, row 2 in Excel
        text_fmt = workbook.add_format({"num_format": "@"})
        # header at row 1, data from row 2 (0-indexed) - same layout as before
        data_start_row = 2
        for col_idx, col_name in enumerate(df.columns):
            if not is_text_field(col_name):
                continue
            worksheet.set_column(col_idx, col_idx, None, text_fmt)
            for row_idx, value in enumerate(df[col_name].tolist()):
                worksheet.write_string(
                    data_start_row + row_idx,
                    col_idx,
                    as_text(value),
                    text_fmt,
                )
    buf.seek(0)
    return buf.getvalue()


_XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

# Customer SKU Code first character -> output file label.
#   G (e.g. "G2G-42")        -> G2G
#   anything else (e.g. "NJM102001", B...) -> NXP_BB (NEXTPRIME + BODIBREZE)
#   blank SKU                -> stays with the brand chosen in the UI
def _sku_label(code: str, default_label: str) -> str:
    code = code.strip().upper()
    if not code:
        return default_label
    return "G2G" if code[0] == "G" else "NXP_BB"


# Output label -> brand prefix used to rebuild Customer Code for the split rows.
_LABEL_BRAND_PREFIX = {"G2G": BRAND_PREFIXES["G2G"], "NXP_BB": BRAND_PREFIXES["NEXTPRIME"]}


def split_by_sku_prefix(df: pd.DataFrame, default_label: str) -> Dict[str, pd.DataFrame]:
    """Split rows by the first character of Customer SKU Code (see _sku_label).

    Blank SKU rows stay under ``default_label``. If every row ends up there,
    the result is just ``{default_label: df}`` (old behaviour).
    """
    codes = series_as_text(df["Customer SKU Code"]).tolist()
    names = series_as_text(df["Customer SKU Name"]).tolist()
    stores = series_as_text(df["Customer Store Code"]).str.upper().tolist()
    branches = series_as_text(df["Customer Branch Code"]).str.upper().tolist()
    labels = pd.Series(
        [
            # DST di SKU_LABEL_FROM_NAME_DST: huruf pertama Customer SKU Name yang
            # menentukan brand (G -> G2G, selain itu NEXTPRIME/NXP_BB).
            _sku_label(
                name if any(s.startswith(d) or b.startswith(d) for d in SKU_LABEL_FROM_NAME_DST) else code,
                default_label,
            )
            for code, name, s, b in zip(codes, names, stores, branches)
        ],
        index=df.index, dtype=object,
    )
    if (labels == default_label).all():
        return {default_label: df}
    groups: Dict[str, pd.DataFrame] = {}
    for label in dict.fromkeys(labels):  # keep first-seen order
        groups[label] = force_text_columns(df[labels == label].reset_index(drop=True))
    return groups


def apply_split_customer_code(
    frame: pd.DataFrame, label: str, dist: str, static_code: str
) -> pd.DataFrame:
    """Rebuild Customer Code for a split group, same rules as intelligent_mapping
    (CUSTOMER_CODE_OVERRIDES first, else brand prefix + static Customer Code)."""
    brand_prefix = _LABEL_BRAND_PREFIX.get(label)
    if brand_prefix is None:  # the originally selected brand: leave as is
        return frame
    frame = frame.copy()
    override = CUSTOMER_CODE_OVERRIDES.get((dist.strip().upper(), brand_prefix))
    frame["Customer Code"] = override or (brand_prefix + static_code)
    return frame


# Brand sheets whose rows are re-labelled by SKU prefix (G -> G2G, others -> NXP_BB).
# Other brands (SKINTIFIC, TIMEPHORIA, FACERINNA) keep the brand picked by the user.
_SKU_SPLIT_BRANDS = ("G2G", "NEXTPRIME", "BODIBREZE")


def split_job_frames(
    job: Dict, dist: str, static_code: str
) -> List[Tuple[str, pd.DataFrame]]:
    """(label, frame) list for one converted brand/sheet job. G2G/NEXTPRIME/BODIBREZE
    sheets are split by Customer SKU Code prefix; any other brand stays as picked."""
    if job["brand"] not in _SKU_SPLIT_BRANDS:
        return [(job["brand"], job["mapped"])]
    groups = split_by_sku_prefix(job["mapped"], job["brand"])
    out: List[Tuple[str, pd.DataFrame]] = []
    for label, frame in groups.items():
        if len(groups) > 1:
            frame = apply_split_customer_code(frame, label, dist, static_code)
        out.append((label, frame))
    return out


def render_split_downloads(
    df: pd.DataFrame, dist: str, brand: str, key_prefix: str, static_code: str = ""
) -> None:
    """Download button(s) for a converted frame, split by Customer SKU Code prefix."""
    groups = split_by_sku_prefix(df, brand)
    if len(groups) == 1:
        label = next(iter(groups))
        st.download_button(
            "📥 Download Converted Excel",
            data=to_excel_bytes(df, "MappedData"),
            file_name=output_file_name(dist, label),
            mime=_XLSX_MIME,
            key=f"{key_prefix}|single",
        )
        return
    st.write("Customer SKU Code prefix detected — output is split per brand:")
    for label, frame in groups.items():
        frame = apply_split_customer_code(frame, label, dist, static_code)
        st.download_button(
            f"📥 Download {label} ({len(frame)} rows)",
            data=to_excel_bytes(frame, "MappedData"),
            file_name=output_file_name(dist, label),
            mime=_XLSX_MIME,
            key=f"{key_prefix}|{label}",
        )


# =========================
# UI – 3M pipeline section
# =========================
def render_3m_pipeline(dist: str, brand: str, brand_prefix: str):
    """Handles upload + conversion for CV MITRA MAKMUR MANDIRI distributors."""
    st.info(
        "ℹ️ This distributor uses the **3M Daily ST** format. "
        "Please upload the raw *3M Daily ST Upload Template* Excel file."
    )

    uploaded = st.file_uploader(
        "Upload 3M Daily ST File (.xlsx)", type=["xlsx", "xlsm", "xls"], key="m3_uploader"
    )
    if not uploaded:
        return

    # Fetch distributor config
    cfg = get_config(dist)
    if not cfg:
        st.error(
            "Configuration for the selected distributor was not found. "
            "Please contact an administrator."
        )
        return

    # Parse raw report layout
    with st.spinner("Parsing 3M report layout…"):
        try:
            cleaned = clean_3m_daily_st(uploaded)
        except Exception as e:
            st.error(f"Error parsing 3M file: {e}")
            return

    if cleaned.empty:
        st.warning("No product rows were found in the uploaded file.")
        return

    # Map to MASTER_SCHEMA (includes BQ lookup for Name & Branch Code)
    with st.spinner("Looking up Customer Name & Branch Code from master_distributor…"):
        try:
            mapped, unregistered, bq_misses = map_3m_to_master(
                cleaned, cfg["static_fields"], brand_prefix
            )
        except Exception as e:
            st.error(f"Error mapping to master schema: {e}")
            return

    # Deduplicate rows and sum Qty
    mapped, blank_dropped = drop_blank_po_and_sku(mapped)
    if blank_dropped:
        st.info(
            f"ℹ️ **{blank_dropped} row(s)** with an empty PO Number and "
            "Customer SKU Code were excluded."
        )
    mapped, qty_dropped = drop_null_qty(mapped)
    if qty_dropped:
        st.info(f"ℹ️ **{qty_dropped} row(s)** with an empty Qty were removed (Qty 0 is kept).")
    rows_before = len(mapped)
    mapped = deduplicate_and_sum_qty(mapped)
    mapped = force_text_columns(mapped)
    rows_after = len(mapped)
    rows_merged = rows_before - rows_after
    if rows_merged > 0:
        st.info(
            f"ℹ️ **{rows_merged} duplicate row(s)** were merged and their Qty summed "
            f"({rows_before} → {rows_after} rows)."
        )

    st.success("Mapped to master schema.")
    st.write("Converted sample:")
    st.dataframe(mapped.head())

    # Mapping log
    st.subheader("Mapping Log")
    st.write("✅ **Successful Mappings:**")
    mapping_log = [
        {
            "Target Column": "Customer Code",
            "Source Column": f"PREFIXED({brand_prefix}){cfg['static_fields'].get('Customer Code', '')}",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer Name",
            "Source Column": "BQ lookup → master_distributor (first 6 digits of Store Code)",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer Branch Code",
            "Source Column": "BQ lookup → master_distributor WHERE distributor_code = first 6 chars of Store Code",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer Branch Name",
            "Source Column": "BQ lookup → master_distributor WHERE distributor_code = first 6 chars of Store Code",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer Address",
            "Source Column": cfg["static_fields"].get("Customer Address", ""),
            "Status": "Mapped",
        },
        {
            "Target Column": "PO Date",
            "Source Column": "Parsed from transaction header [DD-MM-YYYY]",
            "Status": "Mapped",
        },
        {
            "Target Column": "PO Number",
            "Source Column": "No. TRANSAKSI (transaction header)",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer Store Code",
            "Source Column": "Store Code Suggestion (col 7)",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer Store Name",
            "Source Column": "Parsed from transaction header",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer SKU Code",
            "Source Column": "BARCODE (col 0)",
            "Status": "Mapped",
        },
        {
            "Target Column": "Customer SKU Name",
            "Source Column": "NAMA PRODUK (col 1)",
            "Status": "Mapped",
        },
        {
            "Target Column": "Qty",
            "Source Column": "QTY (col 2) — summed for duplicate rows",
            "Status": "Mapped",
        },
    ]
    st.table(pd.DataFrame(mapping_log))

    # BQ lookup miss warning
    if bq_misses:
        st.warning(
            f"⚠️ **{len(bq_misses)} store prefix(es)** were not found in "
            "`master_distributor`. Fell back to static config values for "
            "Customer Name & Customer Branch Code:"
        )
        st.write(", ".join(sorted(bq_misses)))

    # Unregistered stores warning
    if unregistered:
        st.warning(
            f"⚠️ **{len(unregistered)} store(s)** are marked *Not Registered* "
            "and will have an empty Customer Store Code:"
        )
        st.write(", ".join(sorted(unregistered)))

    # Download
    try:
        render_split_downloads(
            mapped, dist, brand, key_prefix="dl3m",
            static_code=cfg["static_fields"].get("Customer Code", ""),
        )
    except Exception as e:
        st.error(f"Error generating download file: {e}")


# =========================
# UI – Standard pipeline
# =========================
_NOT_MAPPED = "— not mapped —"
_SKIP_SHEET = "— skip —"
_ADDRESS_COL = "Customer Address"  # optional mapping; falls back to the static address


def _default_sheet_for_brand(brand: str, sheets: List[str], selected_brand: str) -> Optional[str]:
    """Pre-select a sheet for a brand: a sheet named after the brand, else the first
    sheet for the brand chosen in 'Select Brand' (the old single-sheet behaviour)."""
    b = re.sub(r"[^A-Z0-9]", "", brand.upper())
    for sheet in sheets:
        n = re.sub(r"[^A-Z0-9]", "", sheet.upper())
        if len(n) >= 3 and (b in n or n in b):
            return sheet
    return sheets[0] if brand == selected_brand else None


def promote_header_row(df: pd.DataFrame, excel_row: int) -> pd.DataFrame:
    """Use sheet row ``excel_row`` (1 = the row already used as header) as the header.

    ``df`` was read with the sheet's first row as header, so its row 0 is Excel
    row 2. Rows above the chosen one (report titles, blank lines) are dropped.
    """
    if excel_row <= 1:
        return df
    idx = excel_row - 2
    if idx >= len(df):
        return df.iloc[0:0]
    names = [
        as_text(v).lower() or f"unnamed: {i}"
        for i, v in enumerate(df.iloc[idx].tolist())
    ]
    out = df.iloc[idx + 1:].reset_index(drop=True)
    out.columns = uniquify_column_names(names)
    return out


def detect_header_row(df: pd.DataFrame, mapping: Dict[str, str], scan_rows: int = 30) -> int:
    """Guess the Excel row holding the real header (1 = keep the first row).

    A row scores one point per cell equal to a column name the distributor config
    (or the master schema) expects. The first row with the top score wins; the
    current header is kept unless another row clearly beats it.
    """
    known = {str(v).strip().lower() for v in mapping.values() if v}
    known |= {c.lower() for c in MASTER_SCHEMA}

    def score(cells) -> int:
        return sum(1 for c in cells if as_text(c).lower() in known)

    best_row, best = 1, score(df.columns)
    for i in range(min(scan_rows, len(df))):
        sc = score(df.iloc[i].tolist())
        if sc > best:
            best_row, best = i + 2, sc
    if best >= 2:
        return best_row

    # Fallback (config names not found): title rows are sparse, so take the first
    # row whose filled-cell count is close to the widest row in the scan window.
    def filled(cells) -> int:
        return sum(
            1 for c in cells
            if as_text(c) and not as_text(c).lower().startswith("unnamed:")
        )

    counts = [filled(df.columns)] + [
        filled(df.iloc[i].tolist()) for i in range(min(scan_rows, len(df)))
    ]
    widest = max(counts)
    if widest < 2:
        return 1
    threshold = max(2, 0.8 * widest)
    for pos, n in enumerate(counts):
        if n >= threshold:
            return pos + 1  # counts[0] is Excel row 1, counts[1] is row 2, ...
    return 1


def merge_split_header(df: pd.DataFrame, mapping: Dict[str, str]) -> pd.DataFrame:
    """Handle two-row headers: some names sit in the header row, others one row below.

    Columns named ``unnamed: N`` are renamed from the first data row, but only
    when that cell equals a source column the distributor config expects. If
    anything was renamed, that first data row is consumed (dropped).
    """
    if df.empty:
        return df
    expected = {norm_col(v) for v in mapping.values() if v}
    existing = {norm_col(c) for c in df.columns}
    first = df.iloc[0].tolist()
    new_cols = list(df.columns)
    renamed = False
    for i, col in enumerate(df.columns):
        if not norm_col(col).startswith("unnamed:"):
            continue
        cand = norm_col(as_text(first[i]))
        if cand and cand in expected and cand not in existing:
            new_cols[i] = cand
            existing.add(cand)
            renamed = True
    if not renamed:
        return df
    out = df.iloc[1:].reset_index(drop=True)
    out.columns = uniquify_column_names(new_cols)
    return out


def _load_sheet_df(
    uploaded, file_key: str, sheet: Optional[str], header_row: int = 1
) -> pd.DataFrame:
    """Read one sheet (lower-cased headers), cached per uploaded file across reruns.

    ``header_row`` is the Excel row number that holds the column names.
    """
    # One cache entry per uploaded file, so several files can be open at once.
    all_caches = st.session_state.setdefault("_sheet_df_cache", {})
    cache = all_caches.setdefault(file_key, {"dfs": {}})
    raw_key = (sheet, 1)
    if raw_key not in cache["dfs"]:
        df = read_any_table(uploaded, sheet_name=sheet if sheet is not None else 0)
        df.columns = uniquify_column_names([str(col).lower() for col in df.columns])
        cache["dfs"][raw_key] = df
    key = (sheet, header_row)
    if key not in cache["dfs"]:
        cache["dfs"][key] = promote_header_row(cache["dfs"][raw_key], header_row)
    return cache["dfs"][key].copy()


# Bump when the mapping/cleaning logic changes: invalidates jobs cached in a
# running session (a hot-reloaded app would otherwise keep serving old results).
_JOB_LOGIC_VERSION = 10


def _pick_scope(job_key: str) -> str:
    """Manual picks are shared by every file when several files are uploaded."""
    return "shared" if st.session_state.get("_shared_picks") else job_key


def _compute_standard_job(
    dist: str, brand: str, brand_prefix: str, sheet: Optional[str],
    df: pd.DataFrame, cfg: Dict, file_key: str,
) -> Dict:
    """Memoised wrapper: every widget click reruns the script, and the mapping
    (date parsing, groupby, two mapping passes) is the expensive part. Reuse the
    last result while file, sheet, brand, config and manual picks are unchanged."""
    job_key = f"{file_key}|{brand}|{sheet or ''}"
    picks_prefix = f"manual_map|{_pick_scope(job_key)}|"
    picks = tuple(sorted(
        (k, str(v)) for k, v in st.session_state.items()
        if isinstance(k, str) and k.startswith(picks_prefix)
    ))
    sig = (_JOB_LOGIC_VERSION, job_key, brand_prefix, repr(cfg), picks, tuple(df.columns), len(df))
    cache = st.session_state.setdefault("_job_cache", {})
    hit = cache.get(job_key)
    if hit is not None and hit[0] == sig:
        return hit[1]
    job = _compute_standard_job_uncached(dist, brand, brand_prefix, sheet, df, cfg, file_key)
    cache[job_key] = (sig, job)
    return job


def _compute_standard_job_uncached(
    dist: str, brand: str, brand_prefix: str, sheet: Optional[str],
    df: pd.DataFrame, cfg: Dict, file_key: str,
) -> Dict:
    """Map one brand's sheet to the master schema (no UI)."""
    job_key = f"{file_key}|{brand}|{sheet or ''}"

    # First pass: config only. Tells us which target columns could not be matched.
    _, _, base_failed = intelligent_mapping(
        df, cfg["static_fields"], cfg["mapping"], brand_prefix, distributor=dist,
    )

    # Manual picks come from the selectboxes rendered at the bottom of the page.
    # Streamlit stores a widget's value in session_state before the rerun, so the
    # choice is already available here even though the widget is drawn later.
    manual_mapping: Dict[str, str] = {}
    for target in base_failed:
        choice = st.session_state.get(f"manual_map|{_pick_scope(job_key)}|{target}", _NOT_MAPPED)
        if choice != _NOT_MAPPED and choice in df.columns:
            manual_mapping[target] = choice

    addr_choice = st.session_state.get(f"manual_map|{_pick_scope(job_key)}|{_ADDRESS_COL}", _NOT_MAPPED)
    if addr_choice != _NOT_MAPPED and addr_choice in df.columns:
        manual_mapping[_ADDRESS_COL] = addr_choice

    date_fixes: List[Dict] = []
    mapped, effective_map, failed_columns = intelligent_mapping(
        df, cfg["static_fields"], cfg["mapping"], brand_prefix, distributor=dist,
        date_fix_log=date_fixes, manual_mapping=manual_mapping,
    )

    mapped, blank_dropped = drop_blank_po_and_sku(mapped)
    mapped, qty_dropped = drop_null_qty(mapped)
    rows_before = len(mapped)
    mapped = deduplicate_and_sum_qty(mapped)
    mapped = force_text_columns(mapped)

    return {
        "blank_dropped": blank_dropped,
        "qty_dropped": qty_dropped,
        "brand": brand, "sheet": sheet, "job_key": job_key, "df": df,
        "base_failed": base_failed, "manual_mapping": manual_mapping,
        "mapped": mapped, "effective_map": effective_map,
        "failed_columns": failed_columns, "date_fixes": date_fixes,
        "rows_before": rows_before, "rows_after": len(mapped),
    }


def _render_standard_job(job: Dict, cfg: Dict) -> None:
    """Show preview, result sample and mapping log for one computed job."""
    mapped = job["mapped"]
    if job.get("blank_dropped"):
        st.info(
            f"ℹ️ **{job['blank_dropped']} row(s)** with an empty PO Number and "
            "Customer SKU Code (e.g. TOTAL lines) were excluded."
        )
    if job.get("qty_dropped"):
        st.info(
            f"ℹ️ **{job['qty_dropped']} row(s)** with an empty Qty were removed (Qty 0 is kept)."
        )
    rows_merged = job["rows_before"] - job["rows_after"]
    if rows_merged > 0:
        st.info(
            f"ℹ️ **{rows_merged} duplicate row(s)** were merged and their Qty summed "
            f"({job['rows_before']} → {job['rows_after']} rows)."
        )

    st.success("Mapped to master schema.")
    date_fixes = job["date_fixes"]
    if date_fixes:
        fixes_df = pd.DataFrame(date_fixes).value_counts().reset_index(name="Rows")
        st.warning(
            f"⚠️ **{len(date_fixes)} PO Date value(s)** looked like day/month were "
            "swapped (month was a minority in the file) and were auto-corrected. "
            "Please verify:"
        )
        st.dataframe(fixes_df, hide_index=True)
    st.write("Converted sample:")
    st.dataframe(mapped.head())

    st.subheader("Mapping Log")

    if job["effective_map"]:
        st.write("✅ **Successful Mappings:**")
        successful_log = [
            {
                "Target Column": target,
                "Source Column": source,
                "Status": (
                    "Manual"
                    if target in job["manual_mapping"]
                    else "Mapped"
                    if target in cfg["mapping"] and norm_col(cfg["mapping"][target]) == source
                    else "Fuzzy Match"
                ),
            }
            for target, source in job["effective_map"].items()
        ]
        st.table(pd.DataFrame(successful_log))

    if job["failed_columns"]:
        st.write("❌ **Failed Mappings (Columns not found in the uploaded file):**")
        failed_log = [
            {
                "Target Column": target,
                "Expected Source Column (from config)": cfg["mapping"].get(target, "N/A"),
            }
            for target in job["failed_columns"]
        ]
        st.table(pd.DataFrame(failed_log))


def _render_manual_picker(job: Dict, cfg: Dict) -> None:
    """Selectboxes to pick the source column for each target the config missed."""
    options = [_NOT_MAPPED] + list(job["df"].columns)
    cols_ui = st.columns(2)
    for i, target in enumerate(job["base_failed"]):
        expected = cfg["mapping"].get(target, "N/A")
        cols_ui[i % 2].selectbox(
            f"{target}  (config expects: {expected})",
            options,
            key=f"manual_map|{_pick_scope(job['job_key'])}|{target}",
        )


def _render_address_pickers(jobs: List[Dict], cfg: Dict, multi: bool) -> None:
    """Optional Customer Address pickers, shown just above the download button(s)."""
    for j in jobs:
        _render_address_picker(j, cfg, label_suffix=f" - {j['brand']}" if multi else "")


def _render_address_picker(job: Dict, cfg: Dict, label_suffix: str = "") -> None:
    """Optional selectbox: map Customer Address from a column instead of the static value."""
    options = [_NOT_MAPPED] + list(job["df"].columns)
    configured = cfg["mapping"].get(_ADDRESS_COL, "")
    st.selectbox(
        f"{_ADDRESS_COL} (optional){label_suffix}"
        + (f"  (config expects: {configured})" if configured else ""),
        options,
        key=f"manual_map|{_pick_scope(job['job_key'])}|{_ADDRESS_COL}",
        help="Leave as 'not mapped' to use the static address from the config.",
    )


def render_standard_pipeline(dist: str):
    """Upload one or more distributor files; each file is converted in its own tab
    (with its own brand selection) when several are uploaded."""
    uploaded_files = st.file_uploader(
        "Upload Distributor File(s) (.xlsx/.csv)",
        type=["xlsx", "xlsm", "xls", "csv", "ods"],
        accept_multiple_files=True,
    )
    if not uploaded_files:
        return

    shared = len(uploaded_files) > 1
    st.session_state["_shared_picks"] = shared
    if not shared:
        _render_standard_file(dist, uploaded_files[0])
        return

    # Several files: one tab per file, but ONE column mapping (below the tabs)
    # that applies to all of them.
    all_jobs: List[Dict] = []
    metas: List[Dict] = []
    file_tabs = st.tabs([f"📄 {f.name}" for f in uploaded_files])
    for f, tab in zip(uploaded_files, file_tabs):
        with tab:
            jobs, meta = _render_standard_file(dist, f, shared_picks=True)
        all_jobs.extend(jobs)
        if meta:
            metas.append(meta)
    cfg = get_config(dist)
    if cfg and all_jobs:
        _render_shared_pickers(all_jobs, cfg)
    if cfg and metas:
        st.divider()
        _render_shared_outputs(dist, cfg, metas)


# Labels whose rows are combined into ONE file, also across different files.
_MERGE_LABELS = ("NEXTPRIME", "BODIBREZE", "NXP_BB")


def _collect_output_frames(dist: str, cfg: Dict, metas: List[Dict]) -> List[Tuple[str, str, pd.DataFrame]]:
    """(file name, brand label, frame) for every converted brand of every file."""
    static_code = cfg["static_fields"].get("Customer Code", "")
    items: List[Tuple[str, str, pd.DataFrame]] = []
    for m in metas:
        if m["single"]:
            job = m["jobs"][0]
            groups = split_by_sku_prefix(job["mapped"], job["brand"])
            for label, frame in groups.items():
                if len(groups) > 1:
                    frame = apply_split_customer_code(frame, label, dist, static_code)
                items.append((m["name"], label, frame))
        else:
            for j in m["jobs"]:
                for label, frame in split_job_frames(j, dist, static_code):
                    items.append((m["name"], label, frame))
    return items


def _render_shared_outputs(dist: str, cfg: Dict, metas: List[Dict]) -> None:
    """One Generate for all files. BODIBREZE / NEXTPRIME results from any file are
    merged into a single download; every other brand stays one download per file."""
    sig = tuple(m["file_key"] for m in metas)
    ss = st.session_state

    def _generate() -> None:
        ss["_shared_error"] = None
        try:
            items = _collect_output_frames(dist, cfg, metas)
            merge = [it for it in items if it[1] in _MERGE_LABELS]
            rest = [it for it in items if it[1] not in _MERGE_LABELS]
            outs: List[Dict] = []
            if len(merge) > 1:
                labels = list(dict.fromkeys(l for _, l, _ in merge))
                label = "_".join(labels)
                outs.append({
                    "row": " + ".join(labels) + f" (merged, {len({n for n, _, _ in merge})} file)",
                    "label": label,
                    "frame": force_text_columns(
                        pd.concat([f for _, _, f in merge], ignore_index=True)
                    ),
                })
            else:
                rest = merge + rest
            for name, label, frame in rest:
                outs.append({"row": f"{name} → {label}", "label": label, "frame": frame})
            ss["_shared_outputs"] = {
                "sig": sig,
                "items": [
                    {
                        "row": o["row"],
                        "label": o["label"],
                        "data": to_excel_bytes(o["frame"], "MappedData"),
                        "name": output_file_name(dist, o["label"]),
                    }
                    for o in outs
                ],
            }
        except Exception as e:
            ss["_shared_error"] = f"Error generating download file: {e}"

    st.button("⚙️ Generate all", type="primary", on_click=_generate, key="generate_all")
    if ss.get("_shared_error"):
        st.error(ss["_shared_error"])
    result = ss.get("_shared_outputs")
    if not result or result["sig"] != sig:
        return
    for i, item in enumerate(result["items"]):
        c_name, c_dl = st.columns([5, 2], vertical_alignment="center")
        c_name.markdown(f"**📄 {item['row']}**")
        c_dl.download_button(
            f"📥 {item['label']}",
            data=item["data"],
            file_name=item["name"],
            mime=_XLSX_MIME,
            key=f"dl_all|{i}|{item['name']}",
            help=item["name"],
        )


def _render_shared_pickers(jobs: List[Dict], cfg: Dict) -> None:
    """One Customer Address + manual column mapping section for all uploaded files.

    Targets/columns are the union over files; a pick is applied to every file that
    has a column with that name (files without it keep the config result)."""
    columns = list(dict.fromkeys(c for j in jobs for c in j["df"].columns))
    options = [_NOT_MAPPED] + columns
    st.divider()
    st.subheader("Column Mapping (applies to all files)")
    configured = cfg["mapping"].get(_ADDRESS_COL, "")
    st.selectbox(
        f"{_ADDRESS_COL} (optional)"
        + (f"  (config expects: {configured})" if configured else ""),
        options,
        key=f"manual_map|shared|{_ADDRESS_COL}",
        help="Leave as 'not mapped' to use the static address from the config.",
    )
    targets = list(dict.fromkeys(t for j in jobs for t in j["base_failed"]))
    if not targets:
        return
    st.warning(
        "⚠️ Some columns in the config were not found in one or more files. "
        "Pick the matching column below; it is used for every file that has it "
        "(leave as *not mapped* to keep it empty). Press Generate again to refresh downloads."
    )
    cols_ui = st.columns(2)
    for i, target in enumerate(targets):
        cols_ui[i % 2].selectbox(
            f"{target}  (config expects: {cfg['mapping'].get(target, 'N/A')})",
            options,
            key=f"manual_map|shared|{target}",
        )


def _render_standard_file(dist: str, uploaded, shared_picks: bool = False) -> Tuple[List[Dict], Optional[object]]:
    """Conversion UI for ONE uploaded file.

    A workbook with several sheets lets the user choose, per brand, which sheet
    holds that brand's data; every chosen brand is converted with its own brand
    prefix and the results are combined into one download.
    """
    file_key = (
        f"{dist}|{getattr(uploaded, 'name', '')}|{getattr(uploaded, 'size', '')}"
        f"|{getattr(uploaded, 'file_id', '')}"
    )

    # Which sheet belongs to which brand?
    sheets = list_sheet_names(uploaded)

    # Converter state lives in session_state so it survives reruns; reset per file.
    ss = st.session_state
    # Per-file state, so several uploaded files don't overwrite each other.
    state = ss.setdefault("_conv_state", {}).setdefault(
        file_key,
        # "generated": {brand: {"data": bytes, "name": str}}
        {"rows": [0], "next_id": 1, "generated": {}},
    )

    assignments: List[Tuple[str, Optional[str]]] = []
    if len(sheets) > 1:
        st.subheader("Sheet Converter")
        st.caption(
            f"This file has {len(sheets)} sheets. Pick a brand and its sheet, "
            "then use *Add Sheet Converter* to convert another brand. "
            "A brand already used by another converter is not offered again."
        )
        rows: List[int] = state["rows"]
        max_rows = min(len(sheets), len(BRAND_OPTIONS))
        brand_key = lambda rid: f"conv_brand|{file_key}|{rid}"  # noqa: E731

        for pos, rid in enumerate(rows):
            c_brand, c_sheet = st.columns(2)  # brand first, then sheet
            taken = {ss.get(brand_key(other)) for other in rows if other != rid}
            opts = [b for b in BRAND_OPTIONS if b not in taken]
            if ss.get(brand_key(rid)) not in opts:
                ss.pop(brand_key(rid), None)  # unset or now used by another converter
            chosen = c_brand.selectbox(
                f"Brand (converter {pos + 1})", opts, key=brand_key(rid)
            )
            sheet = c_sheet.selectbox(
                f"Sheet (converter {pos + 1})", sheets, key=f"conv_sheet|{file_key}|{rid}"
            )
            assignments.append((chosen, sheet))

        def _add_converter():
            state["rows"].append(state["next_id"])
            state["next_id"] += 1

        def _remove_converter():
            if len(state["rows"]) > 1:
                state["rows"].pop()

        b_add, b_remove, _ = st.columns([1, 1, 4])
        b_add.button(
            "➕ Add Sheet Converter", on_click=_add_converter,
            disabled=len(rows) >= max_rows, key=f"add_conv|{file_key}",
        )
        b_remove.button(
            "➖ Remove last", on_click=_remove_converter, disabled=len(rows) <= 1,
            key=f"rm_conv|{file_key}",
        )
    else:
        brand = st.selectbox("Select Brand", BRAND_OPTIONS, key=f"single_brand|{file_key}")
        assignments = [(brand, None)]

    cfg = get_config(dist)
    if not cfg:
        st.error(
            "Configuration for the selected distributor was not found. "
            "Please contact an administrator."
        )
        return [], None

    # Convert every (brand, sheet) pair
    multi = len(assignments) > 1
    if multi:
        panes = st.tabs([f"{b} ← {sh}" for b, sh in assignments])
    else:
        panes = [st.container()]

    jobs: List[Dict] = []
    for (b, sheet), pane in zip(assignments, panes):
        with pane:
            st.write("Preview of uploaded data:")
            try:
                raw = _load_sheet_df(uploaded, file_key, sheet, 1)
                hdr_row = st.number_input(
                    "Header row (Excel row number)",
                    min_value=1, max_value=len(raw) + 1,
                    value=min(detect_header_row(raw, cfg["mapping"]), len(raw) + 1),
                    step=1, key=f"hdr_row|{file_key}|{sheet or ''}",
                    help="Row that holds the column names. Auto-detected; "
                         "change it if the file has title rows above the header.",
                )
                df = merge_split_header(
                    _load_sheet_df(uploaded, file_key, sheet, int(hdr_row)), cfg["mapping"]
                )
            except Exception as e:
                st.error(f"Error reading the uploaded file: {e}")
                continue
            if df.empty:
                st.warning("No data found in this sheet.")
                continue
            st.dataframe(df.head())

            try:
                job = _compute_standard_job(
                    dist, b, BRAND_PREFIXES.get(b, ""), sheet, df, cfg, file_key
                )
            except Exception as e:
                st.error(f"Error during data mapping: {e}")
                continue
            _render_standard_job(job, cfg)
            jobs.append(job)

    if not jobs:
        return [], None

    single_sheet = len(sheets) <= 1

    def pickers_section() -> None:
        _render_address_pickers(jobs, cfg, multi)
        _render_manual_pickers(jobs, cfg, multi, regenerate_hint=not single_sheet)

    def output_section(title: Optional[str] = None, slots: int = 1) -> None:
        """Generate button + downloads (drawn below the column mapping).

        With ``title`` (several files) everything sits in ONE compact row:
        file name | Generate | download buttons side by side."""
        # Single-sheet file: original behaviour, one direct download
        if single_sheet:
            if title:
                st.markdown(f"**📄 {title}**")
            try:
                render_split_downloads(
                    jobs[0]["mapped"], dist, jobs[0]["brand"], key_prefix=f"dl1|{file_key}",
                    static_code=cfg["static_fields"].get("Customer Code", ""),
                )
            except Exception as e:
                st.error(f"Error generating download file: {e}")
            return

        def _generate() -> None:
            # Runs as a button callback, before the rerun draws the row, so the
            # new downloads show up immediately. File names get their timestamp
            # at click time.
            state["error"] = None
            try:
                # Every sheet is split by Customer SKU Code prefix (G -> G2G, N/B ->
                # NXP_BB); NEXTPRIME / BODIBREZE / NXP_BB rows go into ONE file and
                # frames with the same label (e.g. G2G from two sheets) are combined.
                static_code = cfg["static_fields"].get("Customer Code", "")
                parts: Dict[str, List[pd.DataFrame]] = {}
                for j in jobs:
                    for label, frame in split_job_frames(j, dist, static_code):
                        parts.setdefault(label, []).append(frame)
                merged = [l for l in parts if l in _MERGE_LABELS]
                outputs: Dict[str, pd.DataFrame] = {}
                for label, frames in parts.items():
                    if label in merged:
                        continue
                    outputs[label] = force_text_columns(pd.concat(frames, ignore_index=True))
                if merged:
                    outputs[" + ".join(merged)] = force_text_columns(
                        pd.concat([f for l in merged for f in parts[l]], ignore_index=True)
                    )
                # Every Generate replaces ALL earlier results: brands the user has
                # since switched away from (e.g. SKINTIFIC before G2G was picked)
                # or that are now merged must not linger as downloads.
                state["generated"].clear()
                for label, frame in outputs.items():
                    fname = label.replace(" + ", "_")
                    state["generated"][label] = {
                        "data": to_excel_bytes(frame, "MappedData"),
                        "name": output_file_name(dist, fname),
                    }
            except Exception as e:
                state["error"] = f"Error generating download file: {e}"

        generated = state["generated"]
        mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        if title:
            # Same number of columns in every row, so the rows line up.
            cols = st.columns([4, 1.2] + [1.6] * max(slots, len(generated)), vertical_alignment="center")
            cols[0].markdown(f"**📄 {title}**")
            gen_col, dl_cols = cols[1], cols[2:]
        else:
            gen_col, dl_cols = st, [st] * len(generated)
        gen_col.button(
            "⚙️ Generate", type="primary", key=f"generate|{file_key}",
            on_click=_generate,
        )
        for col, (b, item) in zip(dl_cols, generated.items()):
            col.download_button(
                f"📥 {b}",
                data=item["data"],
                file_name=item["name"],
                mime=mime,
                key=f"dl|{file_key}|{b}",
                help=item["name"],
            )
        if state.get("error"):
            st.error(state["error"])

    if shared_picks:
        # The caller draws one shared column mapping, then one Generate for all files.
        return jobs, {
            "name": getattr(uploaded, "name", file_key),
            "jobs": jobs,
            "single": single_sheet,
            "file_key": file_key,
        }
    st.divider()
    pickers_section()
    st.divider()
    output_section()
    return jobs, None


def _render_manual_pickers(
    jobs: List[Dict], cfg: Dict, multi: bool, regenerate_hint: bool = False
) -> None:
    """Manual column picker section (bottom of page)."""
    needs_picker = [j for j in jobs if j["base_failed"]]
    if not needs_picker:
        return
    st.divider()
    st.subheader("Manual Column Mapping")
    hint = (
        "The preview updates automatically; press Generate again to refresh the download."
        if regenerate_hint
        else "The result above updates automatically."
    )
    st.warning(
        "⚠️ Some columns in the config were not found in this file. "
        "Pick the matching column from the uploaded file below "
        f"(leave as *not mapped* to keep it empty). {hint}"
    )
    for j in needs_picker:
        if multi:
            st.markdown(f"**{j['brand']}** ← sheet `{j['sheet']}`")
        _render_manual_picker(j, cfg)


# =========================
# Main
# =========================
def main():
    st.set_page_config(
        page_title="Distributor Converter", page_icon="📦", layout="wide"
    )
    st.header("📂 Distributor Data Converter")
    st.markdown(
        "Upload your distributor's data file and it will be converted to the standard template."
    )

    try:
        ensure_bq_objects()
    except Exception as e:
        st.error(f"BigQuery setup error: {e}")
        st.stop()

    def _refresh_config():
        # Only the config-related caches; the BQ client and branch lookups stay warm.
        list_distributors.clear()
        get_config.clear()
        lookup_branch_info_by_store_prefix.clear()
        _BRANCH_PREFETCH.clear()

    st.button(
        "🔄 Refresh config",
        on_click=_refresh_config,
        help="Reload distributor list and config from BigQuery (cached up to 5-10 minutes otherwise).",
    )

    distributors = list_distributors()
    if not distributors:
        st.info(
            "No distributors configured yet. "
            "Please configure at least one in BigQuery directly."
        )
        return

    dist = st.selectbox("Select Distributor", distributors)
    # Route to the correct pipeline
    if is_3m_distributor(dist):
        brand = st.selectbox("Select Brand", BRAND_OPTIONS)
        render_3m_pipeline(dist, brand, BRAND_PREFIXES.get(brand, ""))
    else:
        render_standard_pipeline(dist)


if __name__ == "__main__":
    main()
