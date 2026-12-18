"""PJP "Update PJP" logic: periods, baseline template rows, previews, scope rules and the
atomic replace of the current month's snapshot.

salesman_pjp.py runs Streamlit code at import time, so everything here that can be decided
without a screen lives in this module and is unit-tested directly (tests/test_pjp_period.py).
Nothing here imports Streamlit.

Periods
-------
The PJP table keeps one snapshot per month in `snapshot_month` ('YYYY-MM'). The app has always
derived the current month from the server clock (`datetime.now()`), so the previous month is
derived the same way, from the same clock, in one place (`current_snapshot_month` /
`previous_snapshot_month`). Both take an optional `now` so tests do not depend on today's date.

The two paths
-------------
The page asks "did this month's PJP change?". Each answer leads to one path, and the choice is
locked until the update is saved:

* "Tidak berubah": the previous month's rows of EVERY salesman are copied into the current month
  after being validated against TODAY's roster and store master.
* "Berubah": the previous month's rows become the baseline of the downloadable template
  (`stored_rows_to_template_frame`); the edited file, which holds every salesman, replaces the
  current month. (A path for "only some salesmen changed" existed and was removed on request: the
  supervisors never used it.)

Both write the whole distributor's current month in one go, and both look for NOO stores (new,
Active, never mapped): see the NOO section below.

Replace = ONE BigQuery transaction
----------------------------------
The old flow was `DELETE` followed by a separate load job: a failure between the two left the
current month empty for that scope. `replace_snapshot` deletes the scope's rows of the target
month and inserts the new ones in a single scripted transaction, checks the inserted row count,
and rolls everything back on any error. It also refuses rows outside the requested scope
(another distributor, another salesman, another month), so a hole in the screen's validation
still cannot write outside the scope. History (every other month) is never touched.
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

import pandas as pd
from google.cloud import bigquery

import pjp_hari_minggu as M

ANSWER_SAME = "Tidak berubah"
ANSWER_CHANGED = "Berubah"

PATH_SAME = "Tidak berubah"
PATH_ALL = "Berubah - seluruh PJP"


def path_of(answer: str | None) -> str | None:
    """The path an answer leads to; None while the question is not answered."""
    return {ANSWER_SAME: PATH_SAME, ANSWER_CHANGED: PATH_ALL}.get(answer)


#: Column that read_template_sheet stamps with the row's line number (kept in sync by a test).
ROW_COL = "__excel_row__"
#: Largest payload we are willing to send in one query request (BigQuery's limit is 10 MB).
MAX_REQUEST_BYTES = 8_000_000

_MONTHS_ID = ["Januari", "Februari", "Maret", "April", "Mei", "Juni", "Juli", "Agustus",
              "September", "Oktober", "November", "Desember"]


# ─── Periods ────────────────────────────────────────────────────────────────────────────

def current_snapshot_month(now: datetime | None = None) -> str:
    return (now or datetime.now()).strftime("%Y-%m")


def previous_snapshot_month(now: datetime | None = None) -> str:
    """The calendar month before `now` ('2027-01' -> '2026-12'), however long this month is."""
    first_of_month = (now or datetime.now()).replace(day=1)
    return (first_of_month - timedelta(days=1)).strftime("%Y-%m")


def month_label(snapshot_month: str) -> str:
    """'2026-12' -> 'Desember 2026 (2026-12)'; anything unparseable is returned unchanged."""
    m = re.fullmatch(r"(\d{4})-(\d{2})", str(snapshot_month or "").strip())
    if not m or not 1 <= int(m.group(2)) <= 12:
        return str(snapshot_month)
    return f"{_MONTHS_ID[int(m.group(2)) - 1]} {m.group(1)} ({snapshot_month})"


# ─── Small helpers ──────────────────────────────────────────────────────────────────────

def _text(value) -> str:
    """A cell as clean text; Excel's 3.0 -> '3'; NaN/None -> ''."""
    if value is None:
        return ""
    if isinstance(value, float):
        if pd.isna(value):
            return ""
        if value.is_integer():
            return str(int(value))
    if value is pd.NA or value is pd.NaT:
        return ""
    return str(value).strip()


def _upper(value) -> str:
    return _text(value).upper()


def file_slug(text: str, limit: int = 40) -> str:
    """A safe file-name fragment: letters, digits, '-' and '_' only."""
    slug = re.sub(r"[^A-Za-z0-9_-]+", "_", _text(text)).strip("_")
    return slug[:limit] or "x"


def template_file_name(dist_code, source_month, target_month) -> str:
    return f"PJP_Update_{file_slug(dist_code)}_DISTRIBUTOR_{source_month}_ke_{target_month}.xlsx"


def signature_of(*parts) -> str:
    """A short stable fingerprint of any mix of values (cache keys, widget keys)."""
    return hashlib.sha1("|".join(str(p) for p in parts).encode("utf-8", "replace")).hexdigest()[:16]


def bytes_digest(data: bytes) -> str:
    """Fingerprint of raw bytes (an uploaded workbook) without building a huge repr of them."""
    return hashlib.sha1(data).hexdigest()[:16]


def df_digest(df: pd.DataFrame, columns=None) -> str:
    """A short stable fingerprint of a frame's content (used for cache keys / double-submit)."""
    if df is None or len(df) == 0:
        return "empty"
    cols = [c for c in (columns or df.columns) if c in df.columns]
    body = df[cols].astype(str).to_csv(index=False)
    return hashlib.sha1(body.encode("utf-8", "replace")).hexdigest()[:16]


# ─── Previous month -> template rows ────────────────────────────────────────────────────

TEMPLATE_INPUT_COLUMNS = ["Salesman ID", "Kode Toko", "Frekuensi", "Hari", M.MINGGU_COL, M.KET_MINGGU_COL]

_LABEL_BY_PATTERN = {v: k for k, v in M.MINGGU_PATTERN_BY_LABEL.items()}


def _stored_minggu_label(minggu_pattern, callcycle) -> str:
    """Column K for a stored row: its own stored pattern first, else derived from callcycle."""
    pattern = _text(minggu_pattern)
    if pattern in _LABEL_BY_PATTERN:                      # 'Ganjil + Genap' -> 'Minggu Ganjil + Genap'
        return _LABEL_BY_PATTERN[pattern]
    canon = M.to_minggu_pattern(pattern)                  # tolerate 'Minggu Genap', casing, spacing
    if canon in _LABEL_BY_PATTERN:
        return _LABEL_BY_PATTERN[canon]
    return M.derive_minggu_from_callcycle(callcycle) or ""


def stored_rows_to_template_frame(rows: pd.DataFrame | None) -> pd.DataFrame:
    """Stored PJP rows (the DB columns) -> the six INPUT columns of the template.

    Only the columns the user fills in are produced; Nama Salesman / Nama Toko / Region / ASM /
    Nama Distributor / Kode Distributor are formulas in the workbook and are re-derived from the
    CURRENT masters when the file is read back, so a renamed store never carries its old name.
    Legacy week phrases in `callcycle` are migrated to their week numbers; a value that cannot be
    interpreted is left as stored, so validation reports it rather than this function guessing.
    """
    if rows is None or len(rows) == 0:
        return pd.DataFrame(columns=TEMPLATE_INPUT_COLUMNS)

    def col(name):
        return rows[name] if name in rows.columns else pd.Series([""] * len(rows), index=rows.index)

    out = pd.DataFrame(index=rows.index)
    out["Salesman ID"] = col("salesman_id").map(_text)
    out["Kode Toko"] = col("kode_toko").map(_text)
    out["Frekuensi"] = col("frekuensi").map(_upper)

    def _hari(row_hari, freq):
        raw = _text(row_hari)
        normalized, _err = M.normalize_hari(raw, frekuensi=freq if freq in M.FREKUENSI_OPTIONS else None)
        return normalized if normalized is not None else raw

    out["Hari"] = [_hari(h, f) for h, f in zip(col("hari"), out["Frekuensi"])]

    def _ket(callcycle):
        raw = _text(callcycle)
        return M.migrate_legacy_minggu(raw) or raw

    out[M.KET_MINGGU_COL] = col("callcycle").map(_ket)
    out[M.MINGGU_COL] = [_stored_minggu_label(p, c) for p, c in zip(col("minggu"), out[M.KET_MINGGU_COL])]

    out = out[TEMPLATE_INPUT_COLUMNS]
    # Deterministic order: the same previous month always yields the same template.
    return out.sort_values(["Salesman ID", "Kode Toko", "Hari"], kind="mergesort").reset_index(drop=True)


# ─── Saved data: the read-only "Lihat PJP tersimpan" section ────────────────────────────

VIEW_MONTHS = 6
#: the CSV keeps the columns, and their names, that the former "Lihat PJP" tab exported
CSV_COLUMNS = ["salesman_id", "nama_salesman", "kode_toko", "nama_toko", "frekuensi", "hari", "minggu_kategori",
               "callcycle", "minggu", "kode_distributor", "snapshot_month"]


def recent_months(month: str, count: int = VIEW_MONTHS) -> list[str]:
    """`month` and the months before it, newest first."""
    year, number = (int(part) for part in month.split("-"))
    index = year * 12 + number - 1
    return [f"{(index - back) // 12:04d}-{(index - back) % 12 + 1:02d}" for back in range(count)]


def snapshot_view(rows: pd.DataFrame) -> pd.DataFrame:
    """Stored rows under the column names the preview table and its filters use."""
    out = pd.DataFrame(index=rows.index)
    for name, source in (("salesman_id", "salesman_id"), ("Nama Salesman", "nama_salesman"),
                         ("kode_toko", "kode_toko"), ("Nama Toko", "nama_toko"), ("Hari", "hari"),
                         (M.KET_MINGGU_COL, "callcycle"), ("Kode Distributor", "kode_distributor"),
                         ("Nama Distributor", "nama_distributor")):
        out[name] = rows[source].map(_text)
    out["Frekuensi"] = rows["frekuensi"].map(_upper)
    out[M.MINGGU_COL] = [_stored_minggu_label(p, c) for p, c in zip(rows["minggu"], rows["callcycle"])]
    return out.reset_index(drop=True)


def snapshot_csv(rows: pd.DataFrame) -> bytes:
    out = rows.copy()
    out["minggu_kategori"] = out["callcycle"].map(M.derive_minggu_from_callcycle)
    return out[[c for c in CSV_COLUMNS if c in out.columns]].to_csv(index=False).encode("utf-8")


# ─── NOO: new stores that no salesman visits yet ────────────────────────────────────────
#
# Both flows start from the previous month's PJP, so a store that was added to the master since
# then is in neither the template nor the copy, and nothing would ever ask for it to be mapped.
# THE DEFINITION (change it here): a NOO store is a store of the distributor that is Active in
# the store master, was entered (`input_date`) NOO_LOOKBACK_MONTHS calendar months before the
# target month or later, and appears in none of the distributor's PJP months BEFORE the target
# month. With 1 month: registered last month (read by this month's PJP) or already this month.
# The target month itself does not count as "mapped": a store mapped earlier this month is still
# NOO, so that running the update again carries its mapping instead of dropping it.
#
# A NOO store the salesmen will not visit is left out by DELETING its row. A row that is still
# there but empty is not a decision, so in the distributor scope it is refused.

NOO_LOOKBACK_MONTHS = 1
NOO_COLUMNS = ["store_code", "store_name", "input_date"]
_NOO_INPUT_COLUMNS = ["salesman_id", "Frekuensi", "Hari", M.MINGGU_COL, M.KET_MINGGU_COL]


def _codes(values) -> list[str]:
    """Any iterable of store codes (list, set, Series, None) as upper-case text."""
    return [] if values is None else [_upper(v) for v in values]


def noo_since(target_month: str, months: int = NOO_LOOKBACK_MONTHS) -> date:
    """First day of the month `months` before the target: ('2027-01', 1) -> 2026-12-01."""
    year, month = (int(part) for part in target_month.split("-"))
    index = year * 12 + (month - 1) - months
    return date(index // 12, index % 12 + 1, 1)


def build_noo_query(pjp_table: str, store_table: str) -> str:
    return f"""
WITH mapped AS (
  SELECT DISTINCT UPPER(TRIM(kode_toko)) AS store_code
  FROM `{_check_table(pjp_table)}`
  WHERE UPPER(kode_distributor) = UPPER(@kode) AND snapshot_month < @target_month
)
SELECT UPPER(TRIM(s.cust_id)) AS store_code, UPPER(TRIM(s.store_name)) AS store_name, s.input_date
FROM `{_check_table(store_table)}` AS s
LEFT JOIN mapped AS m ON m.store_code = UPPER(TRIM(s.cust_id))
WHERE UPPER(TRIM(s.dst_id_g2g)) = UPPER(@kode)
  AND UPPER(TRIM(s.customer_status)) = 'ACTIVE'
  AND s.input_date >= @since
  AND TRIM(IFNULL(s.cust_id, '')) != ''
  AND m.store_code IS NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(s.cust_id)) ORDER BY s.input_date DESC) = 1
ORDER BY input_date DESC, store_code
""".strip()


def fetch_noo_stores(client, pjp_table, store_table, dist_code, target_month) -> pd.DataFrame:
    """The distributor's NOO stores, newest first. RAISES on failure: "could not check" must
    never look like "there are none"."""
    if not _text(dist_code):
        raise ValueError("distributor_code is required")
    params = [bigquery.ScalarQueryParameter("kode", "STRING", dist_code),
              bigquery.ScalarQueryParameter("target_month", "STRING", target_month),
              bigquery.ScalarQueryParameter("since", "DATE", noo_since(target_month))]
    job = client.query(build_noo_query(pjp_table, store_table),
                       job_config=bigquery.QueryJobConfig(query_parameters=params))
    found = job.to_dataframe() if hasattr(job, "to_dataframe") else job.result().to_dataframe()
    return found.reindex(columns=NOO_COLUMNS).reset_index(drop=True)


def split_usable(candidates: pd.DataFrame, store_df: pd.DataFrame, dist_code: str):
    """(mappable, not mappable). An upload is validated against the app's store master, so a
    store it cannot resolve under this distributor (no name, duplicate code) would be rejected:
    it must not be made mandatory, or the distributor could never submit."""
    if candidates is None or len(candidates) == 0:
        empty = pd.DataFrame(columns=NOO_COLUMNS)
        return empty, empty
    known = set()
    if store_df is not None and len(store_df):
        mine = store_df[store_df["distributor_code"].map(_upper) == _upper(dist_code)]
        known = set(mine["store_code"].map(_upper))
    ok = candidates["store_code"].map(_upper).isin(known)
    return candidates[ok].reset_index(drop=True), candidates[~ok].reset_index(drop=True)


@dataclass
class NooState:
    """The NOO stores of one distributor, seen from the current month."""
    stores: pd.DataFrame      # every mappable NOO store (NOO_COLUMNS)
    pending: pd.DataFrame     # not mapped to anyone in the target month yet
    carried: pd.DataFrame     # template rows of NOO stores already mapped this month
    unmappable: int = 0       # new stores the store master cannot resolve (left out)

    @property
    def codes(self) -> list[str]:
        return [_upper(c) for c in self.stores["store_code"]]

    @property
    def pending_codes(self) -> list[str]:
        return [_upper(c) for c in self.pending["store_code"]]


def noo_state(stores: pd.DataFrame, target_rows: pd.DataFrame | None, unmappable: int = 0) -> NooState:
    """Split the NOO stores by what the target month already holds (`target_rows` are its stored
    rows for the whole distributor)."""
    carried = pd.DataFrame(columns=TEMPLATE_INPUT_COLUMNS)
    pending = stores
    if len(stores) and target_rows is not None and len(target_rows):
        codes = stores["store_code"].map(_upper)
        mapped = target_rows[target_rows["kode_toko"].map(_upper).isin(set(codes))]
        pending = stores[~codes.isin(set(mapped["kode_toko"].map(_upper)))]
        carried = stored_rows_to_template_frame(mapped)
    return NooState(stores.reset_index(drop=True), pending.reset_index(drop=True), carried, unmappable)


def noo_blank_rows(stores: pd.DataFrame) -> pd.DataFrame:
    """Template rows with only Kode Toko filled; the user completes the rest."""
    out = pd.DataFrame("", index=range(len(stores)), columns=TEMPLATE_INPUT_COLUMNS)
    out["Kode Toko"] = [_upper(c) for c in stores["store_code"]]
    return out


def split_untouched_noo(parsed: pd.DataFrame, noo_codes) -> tuple[pd.DataFrame, list[str]]:
    """(`parsed` without the pre-filled NOO rows nobody typed into, the NOO stores whose ONLY
    rows are such empty ones). A store with a filled row elsewhere is not in the second list."""
    codes = set(_codes(noo_codes))
    if parsed is None or len(parsed) == 0 or not codes or "kode_toko" not in parsed.columns:
        return parsed, []
    untouched = parsed["kode_toko"].map(_upper).isin(codes)
    for column in _NOO_INPUT_COLUMNS:
        if column in parsed.columns:
            untouched &= parsed[column].map(_text) == ""
    kept = parsed[~untouched].reset_index(drop=True)
    empty = list(dict.fromkeys(parsed.loc[untouched, "kode_toko"].map(_upper)))
    return kept, uncovered_stores(kept, empty)


def uncovered_stores(data: pd.DataFrame | None, codes) -> list[str]:
    """The codes (upper-cased, order kept) that no row of `data` visits."""
    have = set()
    if data is not None and len(data) and "kode_toko" in data.columns:
        have = set(data["kode_toko"].map(_upper))
    return [c for c in _codes(codes) if c not in have]


def rows_outside_stores(parsed: pd.DataFrame, codes) -> list[str]:
    """Blocking messages for rows of a NOO-only upload that name some other store."""
    allowed = set(_codes(codes))
    errors = []
    for pos, row in parsed.iterrows():
        code = _upper(row.get("kode_toko", ""))
        if code in allowed:
            continue
        n = row.get(ROW_COL)
        n = int(n) if n is not None and not pd.isna(n) else int(pos) + 1
        errors.append(f"Baris {n}: Kode Toko '{code or '(kosong)'}' bukan toko NOO yang perlu di-mapping — file ini "
                      "khusus toko NOO. Hapus baris tersebut.")
    return errors


def _named_stores(codes, stores: pd.DataFrame, limit: int) -> str:
    """'C1 (NAMA), C2 (NAMA), dan 3 toko lainnya'."""
    names = {_upper(c): _text(n) for c, n in zip(stores["store_code"], stores["store_name"])}
    shown = ", ".join(f"{c} ({names.get(_upper(c)) or '-'})" for c in list(codes)[:limit])
    return shown + (f", dan {len(codes) - limit:,} toko lainnya" if len(codes) > limit else "")


def noo_blank_message(codes, stores: pd.DataFrame, limit: int = 10) -> str:
    """Blocking: NOO rows that are still in the file but empty."""
    return (f"{len(codes):,} toko NOO barisnya masih kosong: {_named_stores(codes, stores, limit)}. Isi Salesman ID, "
            "Frekuensi, Hari, Minggu, dan Ket. Minggu — atau hapus barisnya bila toko tidak dikunjungi.")


def noo_skipped_message(codes, stores: pd.DataFrame, limit: int = 10) -> str:
    """Not blocking: NOO stores the file no longer lists."""
    return (f"{len(codes):,} toko NOO tidak ada di file (barisnya dihapus), jadi tidak di-mapping ke salesman dan "
            f"tidak disimpan: {_named_stores(codes, stores, limit)}.")


def noo_unseen_message(codes, stores: pd.DataFrame, limit: int = 10) -> str:
    """Blocking at write time: NOO stores that appeared after the preview the user confirmed."""
    return (f"{len(codes):,} toko NOO baru muncul setelah preview ini dibuat: {_named_stores(codes, stores, limit)}. "
            "Tutup dialog, muat ulang halaman, lalu ulangi agar toko tersebut bisa diisi atau dihapus.")


def noo_table(stores: pd.DataFrame) -> pd.DataFrame:
    """The NOO list as shown to the user."""
    return pd.DataFrame({
        "Kode Toko": [_upper(v) for v in stores["store_code"]],
        "Nama Toko": [_text(v) for v in stores["store_name"]],
        "Tanggal Masuk Master": [_text(v)[:10] for v in stores["input_date"]],
    })


def noo_template_file_name(dist_code, target_month) -> str:
    return f"PJP_Toko_NOO_{file_slug(dist_code)}_{target_month}.xlsx"


def mark_noo(status: pd.Series | None, parsed: pd.DataFrame, codes) -> pd.Series | None:
    """The preview's Status column with NOO rows labelled "NOO" (unchanged if there are none)."""
    wanted = set(_codes(codes))
    if not wanted or parsed is None or len(parsed) == 0 or "kode_toko" not in parsed.columns:
        return status
    is_noo = parsed["kode_toko"].map(_upper).isin(wanted)
    if not is_noo.any():
        return status
    out = (pd.Series("", index=parsed.index, dtype=object) if status is None else status.copy())
    out[is_noo] = "NOO"
    return out


def combine_rows(*frames) -> pd.DataFrame:
    """Parsed frames stacked into one, renumbered 1..n so "Baris N" stays unambiguous."""
    kept = [f for f in frames if f is not None and len(f)]
    if not kept:
        return pd.DataFrame(columns=[ROW_COL, "salesman_id", "kode_toko"])
    out = pd.concat(kept, ignore_index=True)
    out[ROW_COL] = range(1, len(out) + 1)
    return out


# ─── Scope rules ────────────────────────────────────────────────────────────────────────

def scope_violations(df: pd.DataFrame, dist_code: str) -> list[str]:
    """Blocking messages for rows that belong to another distributor than the one being updated."""
    errors: list[str] = []
    want_dist = _upper(dist_code)
    for pos, row in df.iterrows():
        n = row.get(ROW_COL)
        n = int(n) if n is not None and not pd.isna(n) else int(pos) + 1
        row_dist = _upper(row.get("kode_distributor", row.get("Kode Distributor", "")))
        if want_dist and row_dist and row_dist != want_dist:
            errors.append(f"Baris {n}: distributor '{row_dist}' di luar scope — hanya distributor '{want_dist}' yang boleh diupdate.")
    return errors


# ─── Saved rows a copy of last month would overwrite ────────────────────────────────────

def salesman_pairs(rows: pd.DataFrame | None) -> list[tuple[str, str]]:
    """The distinct (Salesman ID, stored name) of stored rows, in order; '' where one is missing
    (real data holds rows without a Salesman ID)."""
    if rows is None or len(rows) == 0:
        return []
    return list(dict.fromkeys(zip(rows["salesman_id"].map(_upper), rows["nama_salesman"].map(_text))))


def overwritten_salesmen(saved: pd.DataFrame | None, data: pd.DataFrame | None) -> list[str]:
    """Salesman IDs whose rows SAVED for the target month would be changed or removed by writing
    `data`. `saved` is a template frame."""
    if saved is None or len(saved) == 0:
        return []
    new_ids = data["salesman_id"].map(_upper) if data is not None and len(data) else None
    out = []
    for sid, rows in saved.groupby(saved["Salesman ID"].map(_upper), sort=True):
        counts = change_counts(None if new_ids is None else data[new_ids == sid], rows)
        if counts["berubah"] or counts["dihapus"]:
            out.append(sid)
    return out


def overwritten_message(who) -> str:
    """The warning of the confirmation dialog."""
    return (f"PJP bulan ini yang SUDAH tersimpan untuk {', '.join(who)} berbeda dari bulan lalu dan akan diganti "
            "dengan data bulan lalu. Bila perubahan itu masih dipakai, klik Batal.")


_BARIS = re.compile(r"^\s*Baris\s+(\d+)\b")


def rows_with_errors(messages) -> set[int]:
    """Row numbers named by 'Baris N: ...' messages (messages without a row number are ignored)."""
    out = set()
    for message in messages or []:
        m = _BARIS.match(str(message))
        if m:
            out.add(int(m.group(1)))
    return out


def drop_rows(df: pd.DataFrame, row_numbers) -> pd.DataFrame:
    """`df` without the rows whose stamped row number is in `row_numbers`."""
    bad = set(row_numbers or ())
    if not bad or ROW_COL not in df.columns:
        return df
    return df[~df[ROW_COL].isin(bad)].reset_index(drop=True)


def non_row_errors(messages) -> list[str]:
    """Messages that are about the file/scope as a whole, not about one row."""
    return [m for m in messages or [] if not _BARIS.match(str(m))]


def duplicate_warnings(df: pd.DataFrame, limit: int = 8) -> list[str]:
    """Non-blocking notes about repeated salesman + store pairs.

    Real data already contains such repeats (about 1.5% of keys in recent months), so they are a
    warning, never an error: exact copies double-count a visit and conflicting schedules need a
    human decision, but neither makes a copy or an upload unsafe.
    """
    if df is None or len(df) == 0 or "salesman_id" not in df.columns or "kode_toko" not in df.columns:
        return []
    def col(name):
        return df[name].map(_upper) if name in df.columns else pd.Series([""] * len(df), index=df.index)

    keyed = pd.DataFrame({
        "k": col("salesman_id") + "|" + col("kode_toko"),
        "sched": col("Frekuensi") + "|" + col("Hari") + "|" + col(M.MINGGU_COL) + "|" + col(M.KET_MINGGU_COL),
    })
    keyed = keyed[keyed["k"] != "|"]
    groups = keyed.groupby("k")["sched"].agg(["size", "nunique"])
    repeated = groups[groups["size"] > 1]
    if repeated.empty:
        return []
    exact = repeated[repeated["nunique"] == 1]
    conflict = repeated[repeated["nunique"] > 1]
    notes = []
    if len(exact):
        notes.append(
            f"{len(exact)} pasangan Salesman + Toko muncul lebih dari sekali dengan jadwal yang SAMA persis "
            f"({int(exact['size'].sum())} baris). Kunjungan bisa terhitung ganda — periksa bila tidak disengaja."
        )
    if len(conflict):
        notes.append(
            f"{len(conflict)} pasangan Salesman + Toko muncul lebih dari sekali dengan jadwal BERBEDA "
            f"({int(conflict['size'].sum())} baris). Pastikan memang disengaja."
        )
        for key in list(conflict.index)[:limit]:
            sal, toko = key.split("|", 1)
            notes.append(f"  • Salesman {sal} · Toko {toko}")
    return notes


# ─── Summary, change counts, filters ────────────────────────────────────────────────────

def summarize(df: pd.DataFrame | None) -> dict:
    if df is None or len(df) == 0:
        return {"rows": 0, "salesmen": 0, "stores": 0, "distributors": 0}

    def uniq(column):
        if column not in df.columns:
            return 0
        values = df[column].map(_upper)
        return int(values[values != ""].nunique())

    return {
        "rows": int(len(df)),
        "salesmen": uniq("salesman_id"),
        "stores": uniq("kode_toko"),
        "distributors": uniq("kode_distributor") or uniq("Kode Distributor"),
    }


STATUS_NEW = "Baru"
STATUS_CHANGED = "Berubah"
STATUS_SAME = "Sama"


def _schedule_key(row) -> tuple:
    return (_upper(row.get("Frekuensi")), _upper(row.get("Hari")),
            _upper(row.get(M.MINGGU_COL)), _upper(row.get(M.KET_MINGGU_COL)))


def annotate_changes(new_df: pd.DataFrame, base_template: pd.DataFrame | None) -> pd.Series:
    """Per row of `new_df`: Baru / Berubah / Sama compared with the baseline rows.

    The comparison key is Salesman ID + Kode Toko; a row is 'Sama' when its schedule (Frekuensi,
    Hari, Minggu, Ket. Minggu) equals one of the baseline schedules of that pair.
    """
    if new_df is None or len(new_df) == 0:
        return pd.Series([], dtype=object)
    base: dict[tuple, set] = {}
    if base_template is not None and len(base_template):
        for _, r in base_template.iterrows():
            base.setdefault((_upper(r.get("Salesman ID")), _upper(r.get("Kode Toko"))), set()).add(_schedule_key(r))
    labels = []
    for _, r in new_df.iterrows():
        key = (_upper(r.get("salesman_id", r.get("Salesman ID"))), _upper(r.get("kode_toko", r.get("Kode Toko"))))
        if key not in base:
            labels.append(STATUS_NEW)
        elif _schedule_key(r) in base[key]:
            labels.append(STATUS_SAME)
        else:
            labels.append(STATUS_CHANGED)
    return pd.Series(labels, index=new_df.index, dtype=object)


def change_counts(new_df: pd.DataFrame, base_template: pd.DataFrame | None) -> dict:
    """{'baru','berubah','sama','dihapus'} against the baseline; 'dihapus' = baseline rows whose
    Salesman + Toko pair is gone from the new data."""
    labels = annotate_changes(new_df, base_template)
    counts = {"baru": int((labels == STATUS_NEW).sum()), "berubah": int((labels == STATUS_CHANGED).sum()),
              "sama": int((labels == STATUS_SAME).sum()), "dihapus": 0}
    if base_template is not None and len(base_template):
        new_keys = set()
        if new_df is not None and len(new_df):
            sid = new_df["salesman_id"] if "salesman_id" in new_df.columns else new_df.get("Salesman ID")
            toko = new_df["kode_toko"] if "kode_toko" in new_df.columns else new_df.get("Kode Toko")
            new_keys = set(zip(sid.map(_upper), toko.map(_upper)))
        base_keys = list(zip(base_template["Salesman ID"].map(_upper), base_template["Kode Toko"].map(_upper)))
        counts["dihapus"] = sum(1 for k in base_keys if k not in new_keys)
    return counts


def _days(value) -> set[str]:
    return {d.strip() for d in re.split(r"[/,]", _upper(value)) if d.strip()}


def filter_rows(df: pd.DataFrame, *, salesman=None, salesman_id="", kode_toko="", nama_toko="",
                hari=None, frekuensi=None, distributor=None, status=None) -> pd.DataFrame:
    """Display filters for the preview table (they never change what is submitted).

    Lists (salesman, hari, frekuensi, distributor, status) are 'any of'; text boxes are
    case-insensitive 'contains'; Hari matches when ANY chosen day is one of the row's days.
    Empty / None means 'no filter'.
    """
    if df is None or len(df) == 0:
        return df
    mask = pd.Series(True, index=df.index)

    def text_contains(column, needle):
        needle = _upper(needle)
        if needle and column in df.columns:
            return df[column].map(_upper).str.contains(re.escape(needle), regex=True)
        return pd.Series(True, index=df.index)

    def in_list(column, chosen, upper=True):
        chosen = [_upper(c) if upper else c for c in (chosen or [])]
        if chosen and column in df.columns:
            return df[column].map(_upper if upper else _text).isin(chosen)
        return pd.Series(True, index=df.index)

    mask &= in_list("Nama Salesman", salesman)
    mask &= text_contains("salesman_id", salesman_id)
    mask &= text_contains("kode_toko", kode_toko)
    mask &= text_contains("Nama Toko", nama_toko)
    mask &= in_list("Frekuensi", frekuensi)
    mask &= in_list("Kode Distributor", distributor)
    mask &= in_list("Status", status, upper=False)
    wanted_days = {_upper(d) for d in (hari or [])}
    if wanted_days and "Hari" in df.columns:
        mask &= df["Hari"].map(lambda v: bool(_days(v) & wanted_days))
    return df[mask]


#: (header shown to the user, column of the parsed frame) for the preview table.
PREVIEW_COLUMNS = [
    ("Baris", ROW_COL), ("Status", "Status"), ("Validasi", "Validasi"),
    ("Salesman ID", "salesman_id"), ("Nama Salesman", "Nama Salesman"),
    ("Kode Toko", "kode_toko"), ("Nama Toko", "Nama Toko"),
    ("Frekuensi", "Frekuensi"), ("Hari", "Hari"),
    ("Minggu", M.MINGGU_COL), ("Ket. Minggu", M.KET_MINGGU_COL),
    ("Kode Distributor", "Kode Distributor"), ("Nama Distributor", "Nama Distributor"),
]


def with_flags(parsed: pd.DataFrame, status: pd.Series | None = None, bad_rows=None) -> pd.DataFrame:
    """A copy of the parsed frame with the two display-only columns the filters use:
    `Status` (Baru / Berubah / Sama, when a baseline exists) and `Validasi` (OK / Error)."""
    out = parsed.copy()
    if status is not None and len(status) == len(out):
        out["Status"] = status.reindex(out.index)
    bad = set(bad_rows or ())
    if ROW_COL in out.columns:
        out["Validasi"] = out[ROW_COL].map(lambda n: "❌ Error" if n in bad else "OK")
    else:
        out["Validasi"] = "OK"
    return out


def preview_view(flagged: pd.DataFrame) -> pd.DataFrame:
    """The columns the user sees in the preview, under their display headers."""
    cols = [(header, src) for header, src in PREVIEW_COLUMNS if src in flagged.columns]
    out = flagged[[src for _, src in cols]].copy()
    out.columns = [header for header, _ in cols]
    return out.reset_index(drop=True)


# ─── The plan shown in the confirmation dialog ──────────────────────────────────────────

@dataclass
class UpdatePlan:
    mode: str                                # PATH_*
    source_month: str
    target_month: str
    dist_code: str
    dist_name: str
    data: pd.DataFrame                       # parsed frame; exactly what will be written
    existing_target_rows: int | None = None  # rows the replace will remove (None = unknown)
    skipped_rows: int = 0                    # previous-month rows left out because they failed validation
    source_note: str = ""
    change: dict = field(default_factory=dict)
    change_basis: str = "periode sumber"     # what `change` was counted against
    noo_mapped: int = 0                      # NOO stores that `data` gives a salesman
    noo_unmapped: int = 0                    # NOO stores offered to the user but left out
    noo_seen: tuple = ()                     # every NOO store known when the preview was built
    notices: tuple = ()                      # warnings to read before confirming

    @property
    def summary(self) -> dict:
        return summarize(self.data)

    @property
    def signature(self) -> str:
        """Identical plan -> identical signature (used to refuse a double submit)."""
        raw = "|".join([self.mode, self.source_month, self.target_month,
                        _upper(self.dist_code), df_digest(self.data)])
        return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:20]


def plan_summary(plan: UpdatePlan) -> list[tuple[str, str]]:
    """The label/value lines of the confirmation dialog, in display order."""
    s = plan.summary
    lines = [
        ("Jenis proses", plan.mode),
        ("Periode sumber", month_label(plan.source_month) + (f" — {plan.source_note}" if plan.source_note else "")),
        ("Periode target", month_label(plan.target_month)),
        ("Distributor", f"{plan.dist_name} ({plan.dist_code})"),
    ]
    lines += [
        ("Total baris PJP", f"{s['rows']:,}"),
        ("Salesman unik", f"{s['salesmen']:,}"),
        ("Toko unik", f"{s['stores']:,}"),
        ("Distributor unik", f"{s['distributors']:,}"),
    ]
    if plan.change:
        c = plan.change
        lines.append((f"Dibanding {plan.change_basis}",
                      f"{c.get('baru', 0):,} baru · {c.get('berubah', 0):,} berubah · "
                      f"{c.get('sama', 0):,} sama · {c.get('dihapus', 0):,} dihapus"))
    if plan.noo_mapped:
        lines.append(("Toko NOO", f"{plan.noo_mapped:,} toko baru ikut di-mapping"))
    if plan.noo_unmapped:
        lines.append(("Toko NOO tidak di-mapping", f"{plan.noo_unmapped:,} toko — TIDAK ikut disimpan"))
    if plan.skipped_rows:
        lines.append(("Baris dilewati", f"{plan.skipped_rows:,} baris periode sumber tidak lolos validasi dan TIDAK disalin"))
    lines.append(("Data yang diganti",
                  (f"{plan.existing_target_rows:,} baris PJP {plan.target_month} yang ada saat ini"
                   if plan.existing_target_rows is not None else f"PJP {plan.target_month} yang ada saat ini (jumlah tidak diketahui)")))
    return lines


# ─── BigQuery: read a snapshot ──────────────────────────────────────────────────────────

SNAPSHOT_READ_COLUMNS = ["salesman_id", "nama_salesman", "kode_toko", "nama_toko", "frekuensi", "hari",
                         "minggu", "callcycle", "kode_distributor", "nama_distributor", "region", "asm",
                         "snapshot_month"]


def _check_table(table: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_.\-]+", table or ""):
        raise ValueError(f"unsafe table name: {table!r}")
    return table


def _scope_sql(with_salesman: bool) -> str:
    sql = "snapshot_month = @snapshot_month AND UPPER(kode_distributor) = UPPER(@kode)"
    if with_salesman:
        sql += " AND UPPER(TRIM(nama_salesman)) = UPPER(TRIM(@salesman))"
    return sql


def _scope_params(snapshot_month, dist_code, salesman_name):
    params = [bigquery.ScalarQueryParameter("snapshot_month", "STRING", snapshot_month),
              bigquery.ScalarQueryParameter("kode", "STRING", dist_code)]
    if salesman_name:
        params.append(bigquery.ScalarQueryParameter("salesman", "STRING", salesman_name))
    return params


def build_snapshot_query(table: str, with_salesman: bool) -> str:
    cols = ", ".join(SNAPSHOT_READ_COLUMNS)
    return (f"SELECT {cols}\nFROM `{_check_table(table)}`\nWHERE {_scope_sql(with_salesman)}\n"
            "ORDER BY nama_salesman, salesman_id, kode_toko")


def fetch_snapshot(client, table, snapshot_month, dist_code, salesman_name=None) -> pd.DataFrame:
    """One month of one scope. RAISES on failure: an unreadable snapshot must never look empty."""
    if not _text(dist_code):
        raise ValueError("distributor_code is required")
    sql = build_snapshot_query(table, bool(salesman_name))
    job = client.query(sql, job_config=bigquery.QueryJobConfig(
        query_parameters=_scope_params(snapshot_month, dist_code, salesman_name or None)))
    return job.to_dataframe() if hasattr(job, "to_dataframe") else job.result().to_dataframe()


# ─── BigQuery: replace the current month, atomically ────────────────────────────────────

@dataclass
class ReplaceResult:
    ok: bool
    message: str
    deleted: int = 0
    inserted: int = 0


def build_write_rows(df: pd.DataFrame, col_map: dict, snapshot_month: str, uploaded_at: str) -> tuple[list[str], list[dict]]:
    """(db column names, rows as dicts of text) for the parsed frame, in `col_map` order."""
    present = {src: dst for src, dst in col_map.items() if src in df.columns and dst != "snapshot_month"}
    # The month is always the explicit target, never whatever the frame happens to carry.
    columns = list(present.values()) + ["snapshot_month", "uploaded_at"]
    rows = []
    for _, r in df.iterrows():
        row = {dst: (_text(r[src]) or None) for src, dst in present.items()}
        row["snapshot_month"] = snapshot_month
        row["uploaded_at"] = uploaded_at
        rows.append(row)
    return columns, rows


def check_rows_in_scope(df: pd.DataFrame, dist_code: str, salesman_name: str | None, snapshot_month: str) -> None:
    """Raise ValueError unless EVERY row belongs to the scope that is about to be replaced."""
    if len(df) == 0:
        raise ValueError("Tidak ada baris untuk ditulis.")
    if not _text(dist_code):
        raise ValueError("Distributor scope kosong.")
    dists = {_upper(v) for v in df.get("kode_distributor", df.get("Kode Distributor", pd.Series([""] * len(df))))}
    if dists != {_upper(dist_code)}:
        stray = sorted((d or "(kosong)") for d in dists if d != _upper(dist_code))
        raise ValueError(f"Baris di luar scope distributor: {', '.join(stray)}.")
    if salesman_name:
        sals = {_upper(v) for v in df.get("Nama Salesman", pd.Series([""] * len(df)))}
        if sals != {_upper(salesman_name)}:
            raise ValueError("Ada baris milik salesman lain di luar scope salesman yang dipilih.")
    if "snapshot_month" in df.columns:
        months = {_text(v) for v in df["snapshot_month"]}
        if months != {snapshot_month}:
            raise ValueError(f"Baris bertanda periode lain: {sorted(months)}.")


def build_replace_script(table: str, columns: list[str], with_salesman: bool) -> str:
    """Delete the scope's rows of the target month, insert the new ones, verify, commit."""
    _check_table(table)
    for c in columns:
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", c):
            raise ValueError(f"unsafe column name: {c!r}")
    col_list = ", ".join(columns)
    select_list = ", ".join(f"r.{c}" for c in columns)
    return f"""
DECLARE deleted_rows INT64 DEFAULT 0;
BEGIN
  BEGIN TRANSACTION;
  DELETE FROM `{table}`
  WHERE {_scope_sql(with_salesman)};
  SET deleted_rows = @@row_count;
  INSERT INTO `{table}` ({col_list})
  SELECT {select_list} FROM UNNEST(@rows) AS r;
  IF @@row_count != @expected THEN
    RAISE USING MESSAGE = 'INSERT_COUNT_MISMATCH';
  END IF;
  COMMIT TRANSACTION;
  SELECT deleted_rows AS deleted_rows, @expected AS inserted_rows;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
""".strip()


def build_replace_params(columns, rows, snapshot_month, dist_code, salesman_name):
    struct_type = bigquery.StructQueryParameterType(
        *[bigquery.ScalarQueryParameterType("STRING", name=c) for c in columns])
    structs = [bigquery.StructQueryParameter(
        None, *[bigquery.ScalarQueryParameter(c, "STRING", row.get(c)) for c in columns]) for row in rows]
    return _scope_params(snapshot_month, dist_code, salesman_name or None) + [
        bigquery.ScalarQueryParameter("expected", "INT64", len(rows)),
        bigquery.ArrayQueryParameter("rows", struct_type, structs),
    ]


def estimated_payload_bytes(columns, rows) -> int:
    return sum(len(v or "") for row in rows for v in row.values()) + 40 * len(columns) * len(rows)


def _explain(exc: Exception) -> str:
    text = str(exc)
    if "INSERT_COUNT_MISMATCH" in text:
        return "jumlah baris yang tersimpan tidak sama dengan yang dikirim; transaksi dibatalkan"
    return text.splitlines()[0][:300] if text else exc.__class__.__name__


def replace_snapshot(client, df: pd.DataFrame, table: str, col_map: dict, snapshot_month: str,
                     dist_code: str, salesman_name: str | None = None, now: datetime | None = None) -> ReplaceResult:
    """Replace `snapshot_month` of the scope with `df` in ONE transaction.

    Every failure path leaves the table exactly as it was (the transaction rolls back); the only
    ambiguous case - the connection dropped after the request was sent - is resolved by looking
    for rows carrying this write's own `uploaded_at` stamp instead of guessing.
    """
    try:
        check_rows_in_scope(df, dist_code, salesman_name, snapshot_month)
    except ValueError as exc:
        return ReplaceResult(False, f"{exc} Tidak ada data yang diubah.")

    stamp = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%d %H:%M:%S")
    columns, rows = build_write_rows(df, col_map, snapshot_month, stamp)
    if estimated_payload_bytes(columns, rows) > MAX_REQUEST_BYTES:
        return ReplaceResult(False, f"Data terlalu besar untuk satu kali proses ({len(rows):,} baris). "
                                    "Pecah per salesman. Tidak ada data yang diubah.")
    script = build_replace_script(table, columns, bool(salesman_name))
    params = build_replace_params(columns, rows, snapshot_month, dist_code, salesman_name)
    try:
        result = list(client.query(script, job_config=bigquery.QueryJobConfig(query_parameters=params)).result())
        deleted = int(result[0]["deleted_rows"]) if result else 0
        return ReplaceResult(True, "", deleted=deleted, inserted=len(rows))
    except Exception as exc:  # noqa: BLE001
        reason = _explain(exc)
        try:
            stamped = _count_stamped(client, table, snapshot_month, dist_code, salesman_name, stamp)
        except Exception:  # noqa: BLE001
            return ReplaceResult(False, f"Hasil penyimpanan tidak dapat dipastikan ({reason}). Periksa data PJP "
                                        "sebelum mengulang.")
        if stamped == len(rows):
            return ReplaceResult(True, "Koneksi terputus setelah data dikirim, tetapi data SUDAH tersimpan "
                                       "lengkap. Jangan diulang.", inserted=stamped)
        return ReplaceResult(False, f"Gagal menyimpan: {reason}. Transaksi dibatalkan — data PJP "
                                    f"{snapshot_month} tetap seperti sebelumnya.")


def _count_stamped(client, table, snapshot_month, dist_code, salesman_name, stamp) -> int:
    sql = (f"SELECT COUNT(*) AS n FROM `{_check_table(table)}` WHERE {_scope_sql(bool(salesman_name))} "
           "AND uploaded_at = @stamp")
    params = _scope_params(snapshot_month, dist_code, salesman_name or None) + [
        bigquery.ScalarQueryParameter("stamp", "STRING", stamp)]
    rows = list(client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params)).result())
    return int(rows[0]["n"]) if rows else 0
