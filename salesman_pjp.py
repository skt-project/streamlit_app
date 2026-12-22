import streamlit as st
import pandas as pd
from io import BytesIO
from datetime import datetime
from pathlib import Path
import re
import sys
import time
import unicodedata
from google.oauth2 import service_account
from google.cloud import bigquery
from openpyxl import Workbook
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side, Protection
from openpyxl.utils import get_column_letter
from openpyxl.workbook.defined_name import DefinedName
from openpyxl.formatting.rule import FormulaRule

# ─── Page config (must be first) ──────────────────────────────────────────────

st.set_page_config(page_title="Salesman & PJP Template", page_icon="📋", layout="wide")

# ─── Authentication & distributor accounts ────────────────────────────────────
# Distributor credentials, account status and the input deadline all live in
# BigQuery (gt_schema.sfa_pjp_distributor_accounts), managed from the Admin
# dashboard in this app. They used to be a hard-coded DISTRIBUTOR_PASSWORDS
# dict and a single global INPUT_DEADLINE constant here; both are gone, and
# neither is an alternative login path any more.
#
#   pjp_auth      - pure rules (hashing, deadline, scope, session). No network.
#   pjp_accounts  - BigQuery reads/writes for the account table. Never cached.
#
# See docs/distributor-account-management.md.

import pjp_accounts  # noqa: E402
import pjp_auth  # noqa: E402
import pjp_period  # noqa: E402
import salesman_lifecycle  # noqa: E402
import sandbox_distributors  # noqa: E402
import salesman_transfer  # noqa: E402


# ─── BigQuery credentials ─────────────────────────────────────────────────────


def get_credentials():
    try:
        gcp_secrets = st.secrets["connections"]["bigquery"]
        private_key = gcp_secrets["private_key"].replace("\\n", "\n")
        credentials = service_account.Credentials.from_service_account_info(
            {
                "type": gcp_secrets["type"],
                "project_id": gcp_secrets["project_id"],
                "private_key_id": gcp_secrets["private_key_id"],
                "private_key": private_key,
                "client_email": gcp_secrets["client_email"],
                "client_id": gcp_secrets["client_id"],
                "auth_uri": gcp_secrets["auth_uri"],
                "token_uri": gcp_secrets["token_uri"],
                "auth_provider_x509_cert_url": gcp_secrets[
                    "auth_provider_x509_cert_url"
                ],
                "client_x509_cert_url": gcp_secrets["client_x509_cert_url"],
            }
        )
        project_id = gcp_secrets["project_id"]
    except Exception:
        SERVICE_ACCOUNT_FILE = r"C:\Users\Bella Chelsea\Documents\skintific-data-warehouse-ea77119e2e7a.json"
        credentials = service_account.Credentials.from_service_account_file(
            SERVICE_ACCOUNT_FILE
        )
        project_id = "skintific-data-warehouse"
    return credentials, project_id


# ─── Account service ──────────────────────────────────────────────────────────
# Deliberately NOT decorated with @st.cache_data. Every other BigQuery read in
# this file is cached, but an account row must not be: when an admin disables
# an account or pulls a deadline in, it has to bite on the distributor's very
# next action, including one already in flight. A cached credential is a
# credential that keeps working after it has been revoked.


def _account_ctx():
    credentials, project_id = get_credentials()
    dataset = st.secrets.get("bigquery", {}).get("dataset",
                                                 pjp_accounts.DEFAULT_DATASET)
    return credentials, project_id, dataset


def fetch_account(dist_code):
    """Read one account fresh from BigQuery. None if it does not exist.

    Errors are swallowed into None on purpose: the caller treats None as "no
    access", so a BigQuery outage fails closed instead of opening the gate, and
    the user never sees a SQL error or a service-account path.
    """
    try:
        credentials, project_id, dataset = _account_ctx()
        return pjp_accounts.load_account(credentials, project_id, dist_code,
                                         dataset)
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-auth] account lookup failed for "
              f"{pjp_auth.norm_code(dist_code)}: {exc}", file=sys.stderr)
        return None


@st.cache_data(ttl=30, show_spinner=False)
def _fetch_account_for_gate(dist_code):
    """Page-gate read, cached for 30s so ordinary widget interactions do not
    each cost a BigQuery round trip.

    Deliberately *not* used to authorize a write — `assert_distributor_write_access`
    always reads fresh. The worst this cache can do is let a just-disabled
    account keep browsing read-only screens for up to 30 seconds; it can never
    let one write. The password hash is stripped before it enters the cache,
    since Streamlit's cache outlives the request that filled it.
    """
    return pjp_auth.scrub(fetch_account(dist_code) or {}) or None


def _admin_config():
    """The `[admin]` block from deployment secrets, or {} when absent.

    Admin credentials are never in this file. Without the secret configured,
    `verify_admin_credentials` finds no users and every admin login fails.
    """
    try:
        return st.secrets["admin"]
    except Exception:  # noqa: BLE001 - a missing section is not an error
        return {}


def _current_admin() -> str:
    return st.session_state.get("admin_username", "") or "admin"


def _audit(dist_code, action, changed_fields, actor=None):
    """Best-effort audit write. A failed audit never blocks the change.

    `actor` defaults to the signed-in admin; distributor-facing actions pass their own.
    """
    try:
        credentials, project_id, dataset = _account_ctx()
        pjp_accounts.write_audit(credentials, project_id, dist_code, action,
                                 changed_fields, actor or _current_admin(), dataset)
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-auth] audit write failed ({action} {dist_code}): {exc}",
              file=sys.stderr)


# ─── Authorization guards ─────────────────────────────────────────────────────


def _render_locked(icon, title, body, note=""):
    st.markdown(
        f"""
        <div style='
            display: flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            padding: 5rem 2rem;
            text-align: center;
        '>
            <div style='font-size: 4rem; line-height: 1; margin-bottom: 1.5rem;'>{icon}</div>
            <h2 style='margin: 0 0 0.75rem 0; font-size: 1.75rem; font-weight: 600;'>
                {title}
            </h2>
            <p style='color: #888; margin: 0 0 0.5rem 0; font-size: 1rem; max-width: 460px;'>
                {body}
            </p>
            <p style='color: #aaa; margin: 0; font-size: 0.9rem;'>{note}</p>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _render_access_denied(access):
    """The blocked-access screens. No table names, no hashes, no stack traces."""
    if access.reason == pjp_auth.ACCESS_EXPIRED:
        deadline = pjp_auth.coerce_date(access.deadline)
        when = deadline.strftime("%d %B %Y") if deadline else "-"
        _render_locked(
            "🔒", "Periode Input Sudah Ditutup",
            f"Batas akhir pengisian: <b>{when}</b>.<br>"
            "Akses input PJP untuk distributor ini sudah ditutup.",
            "Hubungi administrator jika membutuhkan perubahan deadline.")
    elif access.reason == pjp_auth.ACCESS_INACTIVE:
        _render_locked(
            "🔒", "Akun Tidak Aktif",
            "Akun distributor ini saat ini tidak aktif.",
            "Silakan hubungi administrator.")
    else:
        _render_locked("🔒", "Akses Ditolak", access.message)


def assert_distributor_write_access(dist_code):
    """Authorize a distributor-facing BigQuery write, at the moment of writing.

    Re-reads the account from BigQuery and re-checks session, scope, existence,
    active status and deadline. Passing the login gate earlier means nothing
    here: an admin may have disabled the account or moved the deadline while
    the user sat on the confirmation screen, and the DELETE half of the PJP
    replace is not something to run on a stale authorization.

    Returns True when the write may proceed; otherwise renders the reason and
    returns False. Callers must not write unless this returned True.
    """
    session_code = pjp_auth.session_distributor_code(st.session_state)
    account = fetch_account(session_code) if session_code else None
    access = pjp_auth.validate_distributor_access(
        account, session_code, dist_code, datetime.now().date())
    if not access.ok:
        _render_access_denied(access)
    return access.ok


def require_admin() -> bool:
    """Guard every admin write. UI visibility is never the control."""
    if pjp_auth.is_admin_authenticated(st.session_state):
        return True
    st.error("⛔ Akses admin diperlukan.")
    return False


# ─── BigQuery loaders ─────────────────────────────────────────────────────────


# ─── Canonical distributor identity ────────────────────────────────────────
# A distributor IS its distributor_code; the name is a label looked up from
# master_distributor by that code. See distributor_naming.py for why (the
# DST351 "ANUGERAH"/"ANUGRAH" duplicate) and for the pure, unit-tested
# implementation of the same normalization this module mirrors in SQL.
from distributor_naming import (  # noqa: E402
    build_master_by_code,
    canonical_dist_cte,
    canonical_name_by_code,
    find_cross_code_collisions,
    find_name_variants,
    norm_name_sql,
    normalize_distributor_name,
)


@st.cache_data(show_spinner="Memuat data distributor dari BigQuery...")
def load_distributor_data() -> pd.DataFrame:
    credentials, project_id = get_credentials()
    client = bigquery.Client(credentials=credentials, project=project_id)
    # Region is region_g2g — the CURRENT org mapping. master_distributor also
    # has a plain `region` column holding the OLD one (it still reads
    # "Southern Sumatera 2" for DST351/DST352, which moved to Southern
    # Sumatera 1 in September 2026); reading that column is the bug this
    # query must not have. The name comes from the shared canonical CTE, so
    # the dropdown shows one formatting-normalized label per code.
    query = f"""
        SELECT
            distributor_name,
            region_g2g   AS region,
            distributor_code,
            asm_g2g      AS asm
        FROM ({canonical_dist_cte()})
        WHERE distributor_code IN (
            SELECT UPPER(TRIM(distributor_code))
            FROM `gt_schema.master_distributor`
            WHERE status = 'Active'
        )
    """
    df = client.query(query).to_dataframe()
    df["distributor_code"] = df["distributor_code"].astype(str).str.strip()
    df = df.drop_duplicates(subset=["distributor_code"]).reset_index(drop=True)
    return df


@st.cache_data(show_spinner="Memuat data toko dari Database...")
def load_store_master() -> pd.DataFrame:
    """
    Loads store master data from master_store_database_basis and resolves
    Region from gt_schema.master_distributor.region_g2g (the single Region
    source of truth). The store→distributor link is:

      1. dst_id_g2g = master_distributor.distributor_code
      2. fallback: distributor_g2g = master_distributor.distributor

    Store.region_g2g is NOT used. Nama Toko / ASM / Kode Distributor still
    come from the store row; Region AND Nama Distributor are inherited from
    master_distributor so PJP Excel / upload always match Kelola Salesman.

    Nama Distributor is resolved BY CODE, not from the store's own
    distributor_g2g text. That column is a second denormalized copy of the
    name and can drift from the master exactly the way gt_master_salesman
    did (DST351 carrying both "ANUGERAH" and "ANUGRAH" spellings); taking it
    by code means a master rename propagates everywhere instead of forking
    into a second apparent distributor. The store's own text survives only
    as a last-resort fallback for codes the master does not carry yet.

    The name-based fallback join is matched on the NORMALIZED name, so a
    pure formatting difference ("MANDIRI- BELITUNG" vs "MANDIRI - BELITUNG")
    still resolves instead of silently falling through to a NULL region.
    """
    credentials, project_id = get_credentials()
    client = bigquery.Client(credentials=credentials, project=project_id)
    query = f"""
        WITH dist AS ({canonical_dist_cte()}),
        dist_by_name AS (
            SELECT * FROM dist
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY distributor_name_norm
                ORDER BY distributor_code
            ) = 1
        )
        SELECT
            UPPER(s.cust_id)          AS store_code,
            UPPER(s.store_name)       AS store_name,
            COALESCE(d_code.distributor_name,
                     d_name.distributor_name,
                     UPPER(TRIM(s.distributor_g2g))) AS distributor_name,
            UPPER(s.dst_id_g2g)       AS distributor_code,
            COALESCE(d_code.region_g2g, d_name.region_g2g) AS region,
            UPPER(s.asm_g2g)          AS asm
        FROM `gt_schema.master_store_database_basis` s
        LEFT JOIN dist d_code
            ON d_code.distributor_code = UPPER(TRIM(s.dst_id_g2g))
        LEFT JOIN dist_by_name d_name
            ON d_name.distributor_name_norm = {norm_name_sql("s.distributor_g2g")}
        WHERE s.cust_id IS NOT NULL AND s.cust_id != ''
    """
    df = client.query(query).to_dataframe()
    df = df.dropna(subset=["store_code", "store_name", "distributor_code"])
    for c in ["store_code", "store_name", "distributor_name", "distributor_code", "region", "asm"]:
        df[c] = df[c].fillna("").astype(str).str.strip()
        df.loc[df[c].isin(["NAN", "NONE", "<NA>"]), c] = ""
    # Dropdown now shows the bare store code only (no "Kode - Nama" combo).
    df["store_label"] = df["store_code"]
    df = df.drop_duplicates(subset=["store_code"]).reset_index(drop=True)
    return df


# Backwards-compatible alias — older code referenced load_store_data().
load_store_data = load_store_master


@st.cache_data(show_spinner="Memuat daftar salesman aktif...")
def load_salesman_mapping(distributor_code: str) -> pd.DataFrame:
    """
    Loads the ACTIVE salesman roster for a given distributor straight from
    gt_salesman_mapping — the source of truth for salesman identity. Used
    to validate uploaded PJP files (salesman_id must belong to the selected
    distributor). NOTE: this distributor-scoped roster is no longer used to
    populate the Excel template's Salesman ID dropdown — see
    load_all_salesman_mapping() for that.
    """
    credentials, project_id = get_credentials()
    client = bigquery.Client(credentials=credentials, project=project_id)
    query = f"""
        SELECT
            salesman_id,
            salesman_type,
            UPPER(TRIM(distributor_code)) AS distributor_code,
            UPPER(TRIM(salesman))         AS salesman,
            is_active
        FROM `{MAPPING_TABLE}`
        WHERE UPPER(TRIM(distributor_code)) = UPPER(@kode)
          AND is_active = TRUE
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY salesman_id ORDER BY updated_at DESC
        ) = 1
        ORDER BY salesman
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("kode", "STRING", distributor_code)
        ]
    )
    df = client.query(query, job_config=job_config).to_dataframe()
    df["salesman_id"] = df["salesman_id"].astype(str).str.strip()
    df["salesman"] = df["salesman"].astype(str).str.strip()
    # Dropdown now shows the bare Salesman ID only (no "ID - Nama" combo).
    df["salesman_label"] = df["salesman_id"]
    df = df.drop_duplicates(subset=["salesman_id"]).reset_index(drop=True)
    return df


@st.cache_data(show_spinner="Memuat seluruh Salesman ID aktif (semua distributor)...")
def load_all_salesman_mapping() -> pd.DataFrame:
    """
    Loads the ACTIVE salesman roster across ALL distributors from
    gt_salesman_mapping (no distributor filter). Used to populate the
    Salesman ID dropdown in the PJP Excel template so users can search and
    select any active Salesman ID regardless of which distributor it
    belongs to. Distributor ownership of the chosen Salesman ID is still
    enforced separately, at upload time, by validate_pjp_df() (using the
    distributor-scoped roster from load_salesman_mapping()).
    """
    credentials, project_id = get_credentials()
    client = bigquery.Client(credentials=credentials, project=project_id)
    query = f"""
        SELECT
            salesman_id,
            salesman_type,
            UPPER(TRIM(distributor_code)) AS distributor_code,
            UPPER(TRIM(salesman))         AS salesman,
            is_active
        FROM `{MAPPING_TABLE}`
        WHERE is_active = TRUE
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY salesman_id ORDER BY updated_at DESC
        ) = 1
        ORDER BY salesman
    """
    df = client.query(query).to_dataframe()
    df["salesman_id"] = df["salesman_id"].astype(str).str.strip()
    df["salesman"] = df["salesman"].astype(str).str.strip()
    # Dropdown now shows the bare Salesman ID only (no "ID - Nama" combo).
    df["salesman_label"] = df["salesman_id"]
    df = df.drop_duplicates(subset=["salesman_id"]).reset_index(drop=True)
    return df


def build_salesman_lookup(mapping_df: pd.DataFrame) -> dict:
    """{salesman_id: salesman_name}"""
    if mapping_df is None or mapping_df.empty:
        return {}
    return dict(zip(mapping_df["salesman_id"], mapping_df["salesman"]))


def build_store_lookup(store_df: pd.DataFrame) -> dict:
    """
    {store_code: {"store_name", "region", "asm", "nama_distributor", "kode_distributor"}}
    """
    if store_df is None or store_df.empty:
        return {}
    lookup = {}
    for _, r in store_df.iterrows():
        lookup[r["store_code"]] = {
            "store_name": r["store_name"],
            "region": r["region"],
            "asm": r["asm"],
            "nama_distributor": r["distributor_name"],
            "kode_distributor": r["distributor_code"],
        }
    return lookup


def build_lookup_tables(dist_df: pd.DataFrame):
    distributor_map = dict(zip(dist_df["distributor_code"], dist_df["distributor_name"]))
    asm_options = sorted(dist_df["asm"].dropna().unique().tolist())
    region_options = sorted(dist_df["region"].dropna().unique().tolist())
    return distributor_map, asm_options, region_options


# ─── Salesman Mapping table helpers ──────────────────────────────────────────

MAPPING_TABLE = "skintific-data-warehouse.gt_schema.gt_salesman_mapping"
# WRITES go to the base table; READS go to the view.
#
# gt_master_salesman is an append-only snapshot store: its
# nama_distributor / region were frozen at insert time and still hold
# retired spellings ("PT ANUGERAH ...") and the pre-September region
# ("SOUTHERN SUMATERA 2"). gt_master_salesman_v resolves both from
# master_distributor by distributor_code, so every read of a salesman
# snapshot sees the CURRENT canonical values without a single
# historical row being rewritten.
SALESMAN_TABLE = "skintific-data-warehouse.gt_schema.gt_master_salesman"
SALESMAN_VIEW = "skintific-data-warehouse.gt_schema.gt_master_salesman_v"
PJP_TABLE = "skintific-data-warehouse.gt_schema.gt_master_salesman_pjp"

SALESMAN_TYPES = ["GTI", "MIX", "MTI"]


@st.cache_data(show_spinner=False)
def get_salesman_list(distributor_code: str) -> pd.DataFrame:
    """
    Kelola Salesman roster — the "SE Database" for one distributor.

    Region AND distributor name both come from master_distributor, resolved
    by `distributor_code`, NOT from the gt_master_salesman snapshot whose
    `region` / `nama_distributor` are free text frozen at insert time. That
    snapshot is what produced the DST351 duplicate (two spellings of
    "ANUGRAH SUKSES MANDIRI - BANGKA") and the stale "SOUTHERN SUMATERA 2":
    the table is append-only, so every name the master ever carried survives
    as its own row. Joining on the stable code collapses them to one current
    answer without rewriting a single historical row.
    """
    try:
        credentials, project_id = get_credentials()
        client = bigquery.Client(credentials=credentials, project=project_id)
        # id_rank / id_active_rows are computed over the WHOLE mapping table (before the
        # distributor filter) so a row can tell whether it is the newest row of its ID
        # and whether the ID is active anywhere. Kelola Salesman uses them to offer
        # "Aktifkan Kembali" only where it cannot create a second active owner
        # (salesman_lifecycle.row_actions).
        query = f"""
            WITH mapping_ranked AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY UPPER(TRIM(salesman_id))
                        ORDER BY created_at DESC, updated_at DESC
                    ) AS id_rank,
                    COUNTIF(is_active) OVER (
                        PARTITION BY UPPER(TRIM(salesman_id))
                    ) AS id_active_rows
                FROM `{MAPPING_TABLE}`
            ),
            ranked_salesman AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY
                            UPPER(TRIM(nama_salesman)),
                            UPPER(TRIM(kode_distributor))
                        ORDER BY uploaded_at DESC
                    ) AS rn
                FROM `{SALESMAN_VIEW}`
            )
            SELECT
                m.salesman_id,
                m.salesman_type,
                m.distributor_code,
                m.salesman,
                m.is_active,
                m.created_at,
                m.updated_at,
                m.id_rank,
                m.id_active_rows,
                s.nama_salesman,
                s.no_hp,
                s.status_salesman,
                d.region_g2g AS region,
                d.distributor_name AS nama_distributor,
                s.asm
            FROM mapping_ranked m
            LEFT JOIN ranked_salesman s
                ON  UPPER(TRIM(m.salesman))        = UPPER(TRIM(s.nama_salesman))
                AND UPPER(TRIM(m.distributor_code)) = UPPER(TRIM(s.kode_distributor))
                AND s.rn = 1
            LEFT JOIN ({canonical_dist_cte()}) d
                ON d.distributor_code = UPPER(TRIM(m.distributor_code))
            WHERE UPPER(m.distributor_code) = UPPER(@kode)
            ORDER BY m.salesman_id, m.created_at DESC
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("kode", "STRING", distributor_code)
            ]
        )
        df = client.query(query, job_config=job_config).to_dataframe()
        return df
    except Exception as e:
        st.error(f"Gagal memuat daftar salesman: {e}")
        return pd.DataFrame()


def get_latest_running_number(distributor_code: str, salesman_type: str) -> int:
    # Deliberately NOT wrapped in try/except: a BigQuery failure used to come back
    # as 0, which made the next ID "...001" and could duplicate an existing code.
    # Callers must treat an exception as "no ID could be issued".
    credentials, project_id = get_credentials()
    client = bigquery.Client(credentials=credentials, project=project_id)
    prefix = f"{salesman_type}{distributor_code}"
    query = f"""
        SELECT MAX(CAST(SUBSTR(salesman_id, {len(prefix) + 1}) AS INT64)) AS max_num
        FROM `{MAPPING_TABLE}`
        WHERE UPPER(distributor_code) = UPPER(@kode)
          AND UPPER(salesman_type)    = UPPER(@stype)
          AND STARTS_WITH(salesman_id, @prefix)
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("kode", "STRING", distributor_code),
            bigquery.ScalarQueryParameter("stype", "STRING", salesman_type),
            bigquery.ScalarQueryParameter("prefix", "STRING", prefix),
        ]
    )
    result = client.query(query, job_config=job_config).to_dataframe()
    max_num = result["max_num"].iloc[0]
    return int(max_num) if pd.notna(max_num) else 0


def generate_salesman_id(distributor_code: str, salesman_type: str) -> str:
    latest = get_latest_running_number(distributor_code, salesman_type)
    next_num = latest + 1
    return f"{salesman_type}{distributor_code}{str(next_num).zfill(3)}"


def insert_salesman_record(salesman_data: dict) -> tuple[bool, str]:
    try:
        credentials, project_id = get_credentials()
        client = bigquery.Client(credentials=credentials, project=project_id)

        row = {**salesman_data, "uploaded_at": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")}
        bq_df = pd.DataFrame([row])

        for col in ["tanggal_lahir", "tanggal_join_g2g"]:
            if col in bq_df.columns:
                bq_df[col] = pd.to_datetime(bq_df[col], errors="coerce").dt.tz_localize("UTC")

        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", autodetect=True)
        client.load_table_from_dataframe(bq_df, SALESMAN_TABLE, job_config=job_config).result()
        return True, ""
    except Exception as e:
        return False, str(e)


def insert_mapping_record(
    salesman_id: str,
    distributor_code: str,
    salesman_type: str,
    nama_salesman: str = "",
) -> tuple[bool, str]:
    try:
        credentials, project_id = get_credentials()
        client = bigquery.Client(credentials=credentials, project=project_id)
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        row = {
            "salesman_id": salesman_id,
            "salesman_type": salesman_type,
            "distributor_code": distributor_code,
            "salesman": sanitize_salesman_name(nama_salesman) if nama_salesman else "",
            "is_active": True,
            "created_at": now,
            "updated_at": now,
        }
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", autodetect=True)
        client.load_table_from_dataframe(
            pd.DataFrame([row]), MAPPING_TABLE, job_config=job_config
        ).result()
        return True, ""
    except Exception as e:
        return False, str(e)


def update_salesman_record(
    nama_salesman: str, distributor_code: str, updated_fields: dict
) -> tuple[bool, str]:
    try:
        credentials, project_id = get_credentials()
        client = bigquery.Client(credentials=credentials, project=project_id)

        allowed = {
            "nama_salesman": "STRING",
            "nama_spv_external": "STRING",
            "nama_spv_internal": "STRING",
            "nama_spv_internal_2": "STRING",
            "status_salesman": "STRING",
            "total_outlet_coverage_pjp": "INT64",
            "gaji_pokok": "INT64",
            "tunjangan_dan_insentif": "INT64",
            "tanggal_lahir": "TIMESTAMP",
            "jenis_kelamin": "STRING",
            "pendidikan_terakhir": "STRING",
            "pengalaman_bulan": "INT64",
            "principal_lain": "STRING",
            "no_hp": "STRING",
            "tanggal_join_g2g": "TIMESTAMP",
        }

        set_clauses = []
        params = [
            bigquery.ScalarQueryParameter("target_nama", "STRING", nama_salesman),
            bigquery.ScalarQueryParameter("target_dist", "STRING", distributor_code),
        ]

        for field, value in updated_fields.items():
            if field not in allowed:
                continue
            param_name = f"p_{field}"
            bq_type = allowed[field]

            if bq_type == "INT64":
                try:
                    value = int(value) if value is not None and not (isinstance(value, float) and (pd.isna(value) or value != value)) else 0
                except (TypeError, ValueError):
                    value = 0

            elif bq_type == "FLOAT64":
                try:
                    value = float(value) if value is not None and not (isinstance(value, float) and (pd.isna(value) or value != value)) else 0.0
                except (TypeError, ValueError):
                    value = 0.0

            elif bq_type == "TIMESTAMP" and value is not None:
                try:
                    value = pd.to_datetime(value).strftime("%Y-%m-%dT00:00:00")
                except Exception:
                    pass

            elif bq_type == "STRING":
                if value is None:
                    pass
                else:
                    try:
                        if pd.isna(value):
                            value = None
                    except (TypeError, ValueError):
                        pass

            set_clauses.append(f"{field} = @{param_name}")
            params.append(bigquery.ScalarQueryParameter(param_name, bq_type, value))

        if not set_clauses:
            return False, "Tidak ada field yang diupdate."

        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        params.append(bigquery.ScalarQueryParameter("updated_at", "STRING", now))

        query = f"""
            UPDATE `{SALESMAN_TABLE}`
            SET {", ".join(set_clauses)},
                uploaded_at = @updated_at
            WHERE UPPER(TRIM(nama_salesman))     = UPPER(TRIM(@target_nama))
              AND UPPER(TRIM(kode_distributor))  = UPPER(TRIM(@target_dist))
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        client.query(query, job_config=job_config).result()
        return True, ""
    except Exception as e:
        return False, str(e)


def deactivate_previous_mapping(salesman_id: str) -> tuple[bool, str]:
    try:
        credentials, project_id = get_credentials()
        client = bigquery.Client(credentials=credentials, project=project_id)
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        query = f"""
            UPDATE `{MAPPING_TABLE}`
            SET is_active  = FALSE,
                updated_at = @updated_at
            WHERE salesman_id = @sid
              AND is_active   = TRUE
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("sid", "STRING", salesman_id),
                bigquery.ScalarQueryParameter("updated_at", "STRING", now),
            ]
        )
        client.query(query, job_config=job_config).result()
        return True, ""
    except Exception as e:
        return False, str(e)


def deactivate_salesman_mapping(salesman_id: str) -> tuple[bool, str]:
    return deactivate_previous_mapping(salesman_id)


def add_salesman_with_mapping(
    sal_data: dict,
    salesman_id: str,
    distributor_code: str,
    salesman_type: str,
    nama_salesman: str,
) -> tuple[bool, str]:
    """
    Create a salesman as two writes that must never end up out of step.

    salesman_id exists ONLY in gt_salesman_mapping; the HR row in
    gt_master_salesman is joined to it by name + distributor. The old order
    (HR first, mapping second, no rollback) left an HR row with no ID whenever
    the second write failed or the session was cut between them (ANDI / DST358,
    2026-10-09). Such a row is invisible in Kelola Salesman and absent from the
    PJP-upload Salesman ID dropdown, so nobody could see or repair it.

    Mapping goes first, so a failure at either step now leaves nothing or a row
    the roster can show, and a failed HR write cancels the just-created mapping.
    """
    ok_map, err_map = insert_mapping_record(
        salesman_id, distributor_code, salesman_type, nama_salesman=nama_salesman
    )
    if not ok_map:
        return False, f"Gagal membuat mapping salesman. Tidak ada data yang tersimpan: {err_map}"

    ok_hr, err_hr = insert_salesman_record(sal_data)
    if ok_hr:
        return True, ""

    ok_undo, err_undo = deactivate_previous_mapping(salesman_id)
    if ok_undo:
        return False, (
            f"Gagal menyimpan data salesman, ID `{salesman_id}` dibatalkan. "
            f"Silakan coba lagi: {err_hr}"
        )
    return False, (
        f"Gagal menyimpan data salesman: {err_hr}. ID `{salesman_id}` sudah terbuat "
        f"tetapi gagal dibatalkan ({err_undo}). Mohon hubungi admin data."
    )


def _invalidate_salesman_caches():
    """Forget every cached salesman roster after a reactivation / replacement.

    `st.cache_data.clear()` drops the shared caches (both mapping loaders and the PJP
    Excel template that embeds the Salesman ID dropdown); the session keys are the copies
    this session took at login, which feed the dropdown, the upload ownership check and
    the "Update PJP" salesman list. Both must go, or the ID that was just switched on
    would stay invisible to PJP until the user pressed Refresh by hand.
    """
    st.cache_data.clear()
    for key in ("salesman_df", "_cached_dist", "pjp_salesman_df",
                "_pjp_cached_dist", "pjp_salesman_all_df"):
        st.session_state.pop(key, None)
    st.session_state.action_mode = None


def _flash(kind, text):
    """Keep a message across the st.rerun() that follows a successful write (a bare
    st.success() before st.rerun() is wiped before anyone can read it)."""
    st.session_state["_salesman_flash"] = (kind, text)


def _show_flash():
    kind, text = st.session_state.pop("_salesman_flash", (None, None))
    if text:
        {"success": st.success, "warning": st.warning,
         "error": st.error}.get(kind, st.info)(text)


# ─── Static option lists ──────────────────────────────────────────────────────

STATUS_OPTIONS = ["Mix", "Eksklusif"]
GENDER_OPTIONS = ["Male", "Female"]
EDUCATION_OPTIONS = ["SD", "SMP", "SMA", "S1", "S2"]

# ─── Frekuensi (Column I) / Hari (Column J) / Hari Minggu (Column K) /
# Nomor Minggu (Column L, -> DB `callcycle`) ────────────────────────────────
# Pure logic lives in pjp_hari_minggu.py (no Streamlit/BigQuery dependency)
# so it can be unit tested directly — see tests/test_pjp_hari_minggu.py.
# Frekuensi DRIVES both Hari's allowed day-count and callcycle's allowed
# values — see that module's docstring for the full rule table. Hari is
# SENIN..SABTU only ("MINGGU"/Sunday is never valid for this template).
_APP_DIR = Path(__file__).resolve().parent
if str(_APP_DIR) not in sys.path:
    sys.path.insert(0, str(_APP_DIR))
from pjp_hari_minggu import (  # noqa: E402
    FREKUENSI_OPTIONS,
    FREKUENSI_RANGE_SUFFIX,
    HARI_CANONICAL_ORDER,
    HARI_COMBOS_BY_FREKUENSI,
    HARI_SEPARATOR,
    MINGGU_COL,
    MINGGU_COL_ALIASES,
    MINGGU_GANJIL,
    MINGGU_GANJIL_GENAP,
    MINGGU_GENAP,
    MINGGU_OPTIONS_BY_FREKUENSI,
    MINGGU_RANGE_SUFFIX,
    KET_MINGGU_COL,
    KET_MINGGU_COL_ALIASES,
    KET_OPTIONS_BY_FREKUENSI_MINGGU,
    LEGACY_MINGGU_MAP,
    auto_callcycle,
    derive_minggu_from_callcycle,
    hari_options_for_frekuensi,
    ket_minggu_options,
    migrate_legacy_minggu,
    minggu_options_for_frekuensi,
    to_minggu_pattern,
    normalize_callcycle,
    normalize_hari,
    normalize_minggu,
)

DAY_OPTIONS = HARI_CANONICAL_ORDER   # name kept for backward-compat call sites
FREQUENCY_OPTIONS = FREKUENSI_OPTIONS  # name kept for backward-compat call sites

SALESMAN_COLS = [
    ("Nama Salesman", True, "text"),
    ("Nama SPV External", False, "text"),
    ("Nama SPV Internal", True, "text"),
    ("Nama SPV Internal 2", False, "text"),
    ("ASM", True, "cascade"),
    ("Region", True, "cascade"),
    ("Nama Distributor", True, "cascade"),
    ("Kode Distributor", True, "auto"),
    ("Status Salesman", True, "dropdown"),
    ("Total Outlet Coverage PJP", True, "numeric"),
    ("Gaji Pokok", True, "numeric"),
    ("Tunjangan dan insentif", True, "numeric"),
    ("Tanggal Lahir", True, "date"),
    ("Jenis Kelamin", True, "dropdown"),
    ("Pendidikan Terakhir", True, "dropdown"),
    ("Pengalaman di Perusahaan Sebelumnya (Dalam Bulan)", True, "numeric"),
    ("Principal Lain yang Ditanggungjawabi", False, "text"),
    ("No. HP", True, "text"),
    ("Tanggal Join di G2G", True, "date"),
]

# ─── PJP columns: Salesman-ID-first flow ──────────────────────────────────────
# ASM / Region / Nama Distributor / Kode Distributor are constant for the
# whole file (1 file = 1 distributor, enforced by scoping the Salesman ID /
# Kode Toko dropdowns to `selected_dist_code`), so they're pre-filled
# directly from the selected distributor rather than looked up per row.
# Step 1: user picks Salesman ID -> Step 2: Nama Salesman auto-fills (read-only)
# Step 3: user picks Kode Toko   -> Step 4: Nama Toko auto-fills (read-only)
# Step 5: user picks Frekuensi (I) -> drives which Hari (J) and Minggu (K)
#         options are offered; Minggu (K) then drives Ket. Minggu (L),
#         which is what gets stored as `callcycle`.
PJP_COLS = [
    ("ASM", False, "auto"),
    ("Region", False, "auto"),
    ("Nama Distributor", False, "auto"),
    ("Kode Distributor", False, "auto"),
    ("Salesman ID", True, "salesman_dropdown"),
    ("Nama Salesman", False, "auto"),
    ("Kode Toko", True, "store_dropdown"),
    ("Nama Toko", False, "auto"),
    ("Frekuensi", True, "dropdown"),
    ("Hari", True, "dependent_dropdown"),
    (MINGGU_COL, True, "dependent_dropdown"),
    (KET_MINGGU_COL, True, "dependent_dropdown"),
]

SALESMAN_REQUIRED = [c for c, r, _ in SALESMAN_COLS if r]
PJP_REQUIRED = [c for c, r, _ in PJP_COLS if r]


# ─── Named-range key sanitiser ────────────────────────────────────────────────


def _safe_name(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text)
    ascii_s = nfkd.encode("ascii", "ignore").decode("ascii")
    cleaned = re.sub(r"[^A-Za-z0-9]", "_", ascii_s)
    if not cleaned or cleaned[0].isdigit():
        cleaned = "_" + cleaned
    return ("NR_" + cleaned)[:255]


def _indirect_clean(cell_ref: str) -> str:
    special = [" ", "-", "/", "(", ")", "+", "&", ".", "'"]
    expr = cell_ref
    for ch in special:
        expr = f'SUBSTITUTE({expr},"{ch}","_")'
    return expr


# ─── Style helpers ────────────────────────────────────────────────────────────


def _thin_border():
    s = Side(style="thin", color="BFBFBF")
    return Border(left=s, right=s, top=s, bottom=s)


def _fill(hex_color):
    return PatternFill("solid", fgColor=hex_color)


def _cf_fill(hex_color):
    """
    Fill for a CONDITIONAL format (differential format / dxf).

    _fill() sets only fgColor, which is right for an ordinary cell but
    wrong here: Excel paints a dxf's visible background from bgColor, so a
    fgColor-only dxf renders with the wrong colour or none at all — the
    status cues would silently not appear. Setting both is what openpyxl's
    own conditional-formatting examples do.
    """
    return PatternFill(start_color=hex_color, end_color=hex_color, fill_type="solid")


def _header_font():
    return Font(bold=True, color="FFFFFF", size=10, name="Calibri")


def _note_font():
    return Font(italic=True, color="808080", size=9, name="Calibri")


def _req_font():
    return Font(bold=True, color="C00000", size=9, name="Calibri")


def _center():
    return Alignment(horizontal="center", vertical="center", wrap_text=True)


def _vcenter(wrap=False):
    return Alignment(vertical="center", wrap_text=wrap)


# ─── Build Lookup sheet + named ranges (PJP: Salesman ID + Kode Toko driven) ──

# Legacy separator kept only so _extract_combo_key() can still gracefully
# parse older uploaded files that used the "KEY - Label" combo format. New
# templates write the bare key (Salesman ID / Kode Toko) directly, with no
# separator, so this is a fallback path only.
_COMBO_SEP = " - "

# Internal helper column carrying each row's TRUE Excel row number.
# read_template_sheet() stamps it before any row is dropped, so error
# messages stay accurate after callers filter blanks and reset_index().
_EXCEL_ROW_COL = "__excel_row__"


def _build_lookup_and_named_ranges(wb, salesman_df, store_df):
    """
    Builds a hidden 'Lookup' sheet containing:
      - NR_SALESMAN_COMBO : list of bare salesman_id values for the
                             Salesman ID dropdown. `salesman_df` is expected
                             to be the FULL active roster across ALL
                             distributors (see load_all_salesman_mapping()) —
                             this is no longer scoped to a single
                             distributor, so users can search/select any
                             active Salesman ID from any distributor.
      - NR_SALESMAN_LOOKUP: 2-col table (salesman_id, salesman) for VLOOKUP.
      - NR_STORE_COMBO     : list of bare cust_id (store code) values for the
                              Kode Toko dropdown. `store_df` is expected to
                              be the FULL store master across ALL
                              distributors, likewise unscoped.
      - NR_STORE_LOOKUP    : 6-col table (cust_id, store_name, region, asm,
                              nama_distributor, kode_distributor) for VLOOKUP.

    NOTE: Distributor ownership of whatever Salesman ID / Kode Toko the user
    ends up choosing is enforced separately at upload time by
    validate_pjp_df(), not here.
    """
    LK = "Lookup"
    lk = wb.create_sheet(LK)
    lk.sheet_state = "hidden"

    # ── Salesman combo list ────────────────────────────────────────────────
    sal_df = salesman_df.sort_values("salesman") if salesman_df is not None and not salesman_df.empty else pd.DataFrame(columns=["salesman_id", "salesman", "salesman_label"])

    combo_col = 1
    lk.cell(row=1, column=combo_col, value="__SALESMAN_COMBO__")
    for i, label in enumerate(sal_df["salesman_label"].tolist(), start=2):
        lk.cell(row=i, column=combo_col, value=label)
    c = get_column_letter(combo_col)
    last_row = max(2, 1 + len(sal_df))
    wb.defined_names["NR_SALESMAN_COMBO"] = DefinedName(
        "NR_SALESMAN_COMBO", attr_text=f"'{LK}'!${c}$2:${c}${last_row}"
    )

    id_col = combo_col + 1
    name_col = combo_col + 2
    lk.cell(row=1, column=id_col, value="__SALESMAN_ID__")
    lk.cell(row=1, column=name_col, value="__SALESMAN_NAME__")
    for i, r in enumerate(sal_df.itertuples(index=False), start=2):
        lk.cell(row=i, column=id_col, value=r.salesman_id)
        lk.cell(row=i, column=name_col, value=r.salesman)
    ic = get_column_letter(id_col)
    nc = get_column_letter(name_col)
    last_row = max(2, 1 + len(sal_df))
    wb.defined_names["NR_SALESMAN_LOOKUP"] = DefinedName(
        "NR_SALESMAN_LOOKUP", attr_text=f"'{LK}'!${ic}$2:${nc}${last_row}"
    )

    # ── Store combo list + multi-column lookup table ───────────────────────
    st_df = store_df.sort_values("store_code") if store_df is not None and not store_df.empty else pd.DataFrame(
        columns=["store_code", "store_name", "region", "asm", "distributor_name", "distributor_code", "store_label"]
    )

    store_combo_col = name_col + 1
    lk.cell(row=1, column=store_combo_col, value="__STORE_COMBO__")
    for i, label in enumerate(st_df["store_label"].tolist(), start=2):
        lk.cell(row=i, column=store_combo_col, value=label)
    sc = get_column_letter(store_combo_col)
    last_row = max(2, 1 + len(st_df))
    wb.defined_names["NR_STORE_COMBO"] = DefinedName(
        "NR_STORE_COMBO", attr_text=f"'{LK}'!${sc}$2:${sc}${last_row}"
    )

    lut_start = store_combo_col + 1  # cust_id
    cols_order = ["store_code", "store_name", "region", "asm", "distributor_name", "distributor_code"]
    headers = ["__STORE_ID__", "__STORE_NAME__", "__STORE_REGION__", "__STORE_ASM__", "__STORE_DIST__", "__STORE_DISTCODE__"]
    for offset, (col_key, header) in enumerate(zip(cols_order, headers)):
        col_idx = lut_start + offset
        lk.cell(row=1, column=col_idx, value=header)
        for i, val in enumerate(st_df[col_key].tolist(), start=2):
            lk.cell(row=i, column=col_idx, value=val)
    lut_first_letter = get_column_letter(lut_start)
    lut_last_letter = get_column_letter(lut_start + len(cols_order) - 1)
    last_row = max(2, 1 + len(st_df))
    wb.defined_names["NR_STORE_LOOKUP"] = DefinedName(
        "NR_STORE_LOOKUP", attr_text=f"'{LK}'!${lut_first_letter}$2:${lut_last_letter}${last_row}"
    )

    # ── Frekuensi-dependent Hari / Nomor Minggu (callcycle) dropdowns ───────
    # Column J (Hari) and Column L (Nomor Minggu) are DEPENDENT dropdowns
    # keyed off Column I (Frekuensi) — see FREKUENSI_RANGE_SUFFIX below and
    # the INDIRECT("NR_HARI_"&...) / INDIRECT("NR_KET_"&...) formulas built
    # in create_pjp_excel(). Every valid combination for each Frekuensi is
    # pre-rendered here in canonical form, so picking from the dropdown
    # always yields an already-correctly-formatted, Frekuensi-consistent
    # value — for F4/F4+ the "dropdown" has exactly one option (the fixed
    # callcycle), which is the native-Excel (no VBA) way to make that field
    # effectively non-editable while keeping every row's DV mechanism
    # uniform (see module docstring in pjp_hari_minggu.py for the F4/F4+
    # "no manual choice" rule).
    next_col = lut_start + len(cols_order)

    def _write_combo_column(values, tag):
        nonlocal next_col
        col_idx = next_col
        next_col += 1
        lk.cell(row=1, column=col_idx, value=tag)
        for i, val in enumerate(values, start=2):
            lk.cell(row=i, column=col_idx, value=val)
        letter = get_column_letter(col_idx)
        last = max(2, 1 + len(values))
        return f"'{LK}'!${letter}$2:${letter}${last}"

    wb.defined_names["NR_FREKUENSI_COMBO"] = DefinedName(
        "NR_FREKUENSI_COMBO", attr_text=_write_combo_column(FREKUENSI_OPTIONS, "__FREKUENSI_COMBO__")
    )
    # Column J — one day-combination list per Frekuensi.
    for freq, suffix in FREKUENSI_RANGE_SUFFIX.items():
        name = f"NR_HARI_{suffix}"
        wb.defined_names[name] = DefinedName(
            name, attr_text=_write_combo_column(HARI_COMBOS_BY_FREKUENSI[freq], f"__HARI_{suffix}__")
        )
    # Column K — one Minggu (week-parity) list per Frekuensi. F1 offers
    # Ganjil/Genap; F2 adds "Minggu Ganjil + Genap" for its mixed-parity
    # week pairs; F4/F4+ offer only "Minggu Ganjil + Genap" (a one-entry
    # list is how "automatic + locked" is expressed without VBA).
    for freq, suffix in FREKUENSI_RANGE_SUFFIX.items():
        name = f"NR_MINGGU_{suffix}"
        wb.defined_names[name] = DefinedName(
            name, attr_text=_write_combo_column(MINGGU_OPTIONS_BY_FREKUENSI[freq], f"__MINGGU_{suffix}__")
        )
    # Column L — one Ket. Minggu list per (Frekuensi, Minggu) pair. F1 gets
    # a real 2-option choice (Ganjil -> 1|3, Genap -> 2|4); F2/F4/F4+ get a
    # single automatic value.
    for (freq, minggu), options in KET_OPTIONS_BY_FREKUENSI_MINGGU.items():
        suffix = f"{FREKUENSI_RANGE_SUFFIX[freq]}_{MINGGU_RANGE_SUFFIX[minggu]}"
        name = f"NR_KET_{suffix}"
        wb.defined_names[name] = DefinedName(
            name, attr_text=_write_combo_column(options, f"__KET_{suffix}__")
        )


# ─── Attach Salesman ID / Kode Toko dropdown DVs ──────────────────────────────


def _attach_pjp_dvs(ws, col_names, first_data, last_data):
    def cl(name):
        return get_column_letter(col_names.index(name) + 1)

    def sqref(name):
        c = cl(name)
        return f"{c}{first_data}:{c}{last_data}"

    dv_sal = DataValidation(
        type="list",
        formula1="NR_SALESMAN_COMBO",
        allow_blank=True,
        showInputMessage=True,
        promptTitle="Langkah 1 - Salesman ID",
        prompt="Pilih Salesman ID dari daftar (seluruh distributor). Nama Salesman akan terisi otomatis. Kepemilikan distributor akan divalidasi saat upload.",
        showErrorMessage=True,
        errorTitle="Input Tidak Valid",
        error="Pilih Salesman ID dari daftar dropdown.",
    )
    ws.add_data_validation(dv_sal)
    dv_sal.sqref = sqref("Salesman ID")

    dv_store = DataValidation(
        type="list",
        formula1="NR_STORE_COMBO",
        allow_blank=True,
        showInputMessage=True,
        promptTitle="Langkah 2 - Kode Toko",
        prompt="Pilih Kode Toko dari daftar (seluruh distributor). Nama Toko, Region, ASM, dan Distributor akan terisi otomatis. Kepemilikan distributor akan divalidasi saat upload.",
        showErrorMessage=True,
        errorTitle="Input Tidak Valid",
        error="Pilih Kode Toko dari daftar dropdown.",
    )
    ws.add_data_validation(dv_store)
    dv_store.sqref = sqref("Kode Toko")


# ─── PJP Excel ────────────────────────────────────────────────────────────────

# Auto (formula-driven, protected, read-only) columns and which NR_..._LOOKUP
# column index (1-based, within the lookup table) each one pulls from, keyed
# by which driving/input column it depends on.
_AUTO_FROM_SALESMAN = {
    "Nama Salesman": 2,  # NR_SALESMAN_LOOKUP col 2 = salesman name
}
_AUTO_FROM_STORE = {
    "Nama Toko": 2,  # NR_STORE_LOOKUP col 2 = store_name
    "Region": 3,  # NR_STORE_LOOKUP col 3 = region
    "ASM": 4,  # NR_STORE_LOOKUP col 4 = asm
    "Nama Distributor": 5,  # NR_STORE_LOOKUP col 5 = distributor_name
    "Kode Distributor": 6,  # NR_STORE_LOOKUP col 6 = distributor_code
}
# Kept for backwards-compat readability in a couple of comments/docstrings
# below; ASM / Region / Nama Distributor / Kode Distributor are now looked
# up per-row via VLOOKUP off Kode Toko (see _AUTO_FROM_STORE above) instead
# of being written once as static values.
_DIST_CONST_COLS = []


def _extract_key_formula(cell_ref: str) -> str:
    """
    The Salesman ID / Kode Toko cell now holds the bare key value directly
    (e.g. "GTIDST171001" or "ST00123") — no "KEY - Label" combo string — so
    the VLOOKUP key is just the trimmed cell value itself.
    """
    return f"TRIM({cell_ref})"


def create_pjp_excel(
    df,
    salesman_df,
    store_df,
    selected_dist_code,
    selected_dist_name,
    selected_dist_asm,
    selected_dist_region,
    highlight_store_codes=(),
    spare_rows: int = None,
) -> BytesIO:
    """
    Builds the PJP Template workbook.

    `highlight_store_codes` paints the pre-filled rows of those stores yellow (new "NOO"
    stores that still need a salesman). `spare_rows` shortens the sheet to the data plus that
    many empty rows instead of 30,000, for the small NOO-only template.

    Column order:
    ASM
    Region
    Nama Distributor
    Kode Distributor
    Salesman ID
    Nama Salesman
    Kode Toko
    Nama Toko
    Frekuensi       (I) drives J, K, L
    Hari            (J) day count set by Frekuensi
    Minggu          (K) week parity; options set by Frekuensi
    Ket. Minggu     (L) -> DB `callcycle`; options set by (I, K)

    Flow implemented in the sheet:
      Step 1 — user picks "Salesman ID" from a dropdown of bare salesman_id
               values sourced from the FULL active gt_salesman_mapping
               roster across ALL distributors (`salesman_df` is expected to
               be unscoped — see load_all_salesman_mapping()). The chosen
               Salesman ID is NOT restricted to `selected_dist_code` here;
               ownership is enforced later at upload-validation time.
      Step 2 — "Nama Salesman" auto-fills (read-only) via VLOOKUP.
      Step 3 — user picks "Kode Toko" from a dropdown of bare cust_id
               (store code) values sourced from the FULL store master
               across ALL distributors (`store_df` is expected to be
               unscoped). Likewise not restricted to `selected_dist_code`
               here.
      Step 4 — "Nama Toko" (and Region / ASM / Nama Distributor / Kode
               Distributor) auto-fill (read-only) via VLOOKUP based on
               whichever store was picked. Region in that lookup is
               master_distributor.region_g2g (joined via the store's
               dst_id_g2g / distributor_g2g), not the store's own region_g2g.

    `selected_dist_code` / `selected_dist_name` / `selected_dist_asm` /
    `selected_dist_region` are kept as parameters for context/labeling
    purposes only — they no longer filter `salesman_df` / `store_df`, which
    the caller is expected to pass in as the FULL, unfiltered datasets.
    Distributor ownership of the row's actual Salesman ID / Kode Toko is
    validated separately at upload time (see validate_pjp_df()).
    """
    wb = Workbook()
    wb.remove(wb.active)
    _build_lookup_and_named_ranges(wb, salesman_df, store_df)

    col_names = [c for c, _, _ in PJP_COLS]
    col_req = {c: r for c, r, _ in PJP_COLS}

    FIRST_DATA = 4
    LAST_DATA = 30003
    if spare_rows is not None:
        LAST_DATA = FIRST_DATA + len(df) + spare_rows - 1

    AUTO_COLS = set(_AUTO_FROM_SALESMAN) | set(_AUTO_FROM_STORE) | set(_DIST_CONST_COLS)
    DROPDOWN_COLS = {"Salesman ID", "Kode Toko", "Frekuensi", "Hari", MINGGU_COL, KET_MINGGU_COL}

    notes_pjp = {
        "ASM": "Otomatis terisi dari Kode Toko",
        "Region": "Otomatis terisi dari Kode Toko",
        "Nama Distributor": "Otomatis terisi dari Kode Toko",
        "Kode Distributor": "Otomatis terisi dari Kode Toko",
        "Salesman ID": "Langkah 1 - Pilih Salesman ID (dari seluruh distributor). Kepemilikan distributor divalidasi saat upload.",
        "Nama Salesman": "Otomatis terisi dari Salesman ID",
        "Kode Toko": "Langkah 2 - Pilih Kode Toko (dari seluruh distributor). Kepemilikan distributor divalidasi saat upload.",
        "Nama Toko": "Otomatis terisi dari Kode Toko",
        "Frekuensi": (
            "Langkah 3 - Pilih Frekuensi terlebih dahulu: F1 = 1x/bulan | "
            "F2 = 2x/bulan | F4 = setiap minggu (tanpa minggu ke-5) | "
            "F4+ = setiap minggu (+ minggu ke-5 bila ada). Menentukan pilihan "
            "Hari dan Nomor Minggu di kolom berikutnya."
        ),
        "Hari": (
            "Langkah 4 - Pilih Frekuensi (kolom I) dahulu. Jumlah hari yang "
            "boleh dipilih: F1=1 hari, F2=1-2 hari, F4=1-4 hari, F4+=1-5 hari. "
            "SENIN-SABTU saja (hari Minggu/Sunday tidak berlaku)."
        ),
        MINGGU_COL: (
            "Langkah 5 - Pilih Frekuensi (kolom I) dahulu. F1: Minggu Ganjil "
            "atau Minggu Genap. F2: Minggu Ganjil (1,3), Minggu Genap (2,4), "
            "atau Minggu Ganjil + Genap untuk kombinasi campuran "
            "(1,2 / 1,4 / 2,3 / 3,4). F4/F4+: hanya ada 1 pilihan, "
            "Minggu Ganjil + Genap."
        ),
        KET_MINGGU_COL: (
            "Langkah 6 - Minggu ke berapa PJP dijalankan. F1 pilih 1 minggu, "
            "F2 pilih 2 minggu (1,2 / 1,3 / 1,4 / 2,3 / 2,4 / 3,4). Sebagian "
            "terisi otomatis berdasarkan Frekuensi + Minggu. "
            "F1 Ganjil: pilih 1 atau 3. F1 Genap: pilih 2 atau 4. "
            "F2 Ganjil: 1,3 dan F2 Genap: 2,4 (otomatis). "
            "F2 Ganjil + Genap: pilih 1,2 / 1,4 / 2,3 / 3,4. "
            "F4/F4+: hanya ada 1 pilihan (otomatis). Nilai ini yang "
            "disimpan sebagai callcycle."
        ),
    }

    ws = wb.create_sheet("PJP Template")

    for ci, cn in enumerate(col_names, 1):
        cell = ws.cell(row=1, column=ci, value=notes_pjp.get(cn, ""))
        cell.font = _note_font()
        cell.alignment = _vcenter(wrap=True)

    for ci, cn in enumerate(col_names, 1):
        if col_req.get(cn):
            cell = ws.cell(row=2, column=ci, value="Wajib Diisi")
            cell.font = _req_font()
            cell.alignment = _center()

    for ci, cn in enumerate(col_names, 1):
        cell = ws.cell(row=3, column=ci, value=cn)
        cell.font = _header_font()
        cell.fill = _fill("1A7A6E" if (cn in DROPDOWN_COLS or cn in AUTO_COLS) else "ED7D31")
        cell.alignment = _center()
        cell.border = _thin_border()

    ws.row_dimensions[1].height = 42
    ws.row_dimensions[2].height = 16
    ws.row_dimensions[3].height = 44
    ws.freeze_panes = "A4"

    widths = [18, 18, 28, 18, 20, 30, 18, 30, 12, 28, 22, 16]
    for ci, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(ci)].width = w

    def col_letter(name):
        return get_column_letter(col_names.index(name) + 1)

    def dr(name):
        return f"{col_letter(name)}{FIRST_DATA}:{col_letter(name)}{LAST_DATA}"

    _attach_pjp_dvs(ws, col_names, FIRST_DATA, LAST_DATA)

    freq_cl = col_letter("Frekuensi")
    freq_anchor = f"${freq_cl}{FIRST_DATA}"  # column fixed, row relative — see below

    # Frekuensi (Column I) is the DRIVER: a plain, closed dropdown with
    # exactly the 4 allowed values. Hari (J) and Nomor Minggu (L) are
    # DEPENDENT dropdowns keyed off whatever Frekuensi the row's own I cell
    # holds — errorStyle="stop" (blocking) here, unlike Hari/Minggu in the
    # rest of this sheet, because Frekuensi has a small closed vocabulary
    # with no legitimate free-text variant to tolerate.
    frekuensi_dv = DataValidation(
        type="list",
        formula1="NR_FREKUENSI_COMBO",
        allow_blank=True,
        showInputMessage=True,
        promptTitle="Langkah 3 - Frekuensi",
        prompt=(
            # Excel refuses to open the whole file when an input message passes 255 characters.
            "Pilih Frekuensi dulu — menentukan pilihan Hari dan Minggu.\n"
            "  F1  = 1x per bulan\n"
            "  F2  = 2x per bulan\n"
            "  F4  = setiap minggu (minggu 1-4, tanpa minggu ke-5)\n"
            "  F4+ = setiap minggu (+ minggu ke-5 bila ada)"
        ),
        showErrorMessage=True,
        errorTitle="Input Tidak Valid",
        error="Pilih F1, F2, F4, atau F4+ dari daftar dropdown.",
    )
    ws.add_data_validation(frekuensi_dv)
    frekuensi_dv.sqref = dr("Frekuensi")

    # Hari (Column J): the dropdown source range switches with Frekuensi via
    # INDIRECT("NR_HARI_"&...) — NR_HARI_F1/F2/F4/F4PLUS each hold every
    # valid day-combination for that Frekuensi (see _build_lookup_and_named_
    # ranges()), so picking from the list always yields a Frekuensi-
    # consistent value. "+" isn't valid inside an Excel name, hence the
    # SUBSTITUTE("+","PLUS") to match the FREKUENSI_RANGE_SUFFIX mapping.
    # errorStyle="warning" (not "stop") so a manually-typed variant isn't
    # hard-blocked client-side; validate_pjp_df() on upload is the
    # authoritative gate.
    hari_dv = DataValidation(
        type="list",
        formula1=f'INDIRECT("NR_HARI_"&SUBSTITUTE({freq_anchor},"+","PLUS"))',
        allow_blank=True,
        showInputMessage=True,
        promptTitle="Langkah 4 - Hari (tergantung Frekuensi)",
        prompt=(
            "Pilih Frekuensi (kolom I) terlebih dahulu. Jumlah hari: "
            "F1=1, F2=1-2, F4=1-4, F4+=1-5. Hanya SENIN-SABTU, dipisah slash "
            "atau koma — contoh: SENIN/SELASA. Tidak boleh duplikat."
        ),
        showErrorMessage=True,
        errorStyle="warning",
        errorTitle="Format Hari Tidak Standar",
        error=(
            "Invalid Hari untuk Frekuensi ini. Gunakan SENIN-SABTU (bukan "
            "MINGGU) sesuai jumlah hari yang diizinkan Frekuensi. Nilai akan "
            "divalidasi ulang saat upload."
        ),
    )
    ws.add_data_validation(hari_dv)
    hari_dv.sqref = dr("Hari")

    # Minggu (Column K): dependent on Frekuensi via the same INDIRECT
    # cascade. NR_MINGGU_F1/F2 hold {Ganjil, Genap}; NR_MINGGU_F4/F4PLUS
    # hold only {Ganjil + Genap} — a one-entry list, which is how
    # "automatically set + locked" is expressed with native Excel Data
    # Validation and no VBA (the spec's §24 explicitly prefers this over
    # introducing VBA). errorStyle="stop": the vocabulary is closed, there
    # is no legitimate free-text variant to tolerate.
    minggu_cl = col_letter(MINGGU_COL)
    minggu_anchor = f"${minggu_cl}{FIRST_DATA}"
    minggu_dv = DataValidation(
        type="list",
        formula1=f'INDIRECT("NR_MINGGU_"&SUBSTITUTE({freq_anchor},"+","PLUS"))',
        allow_blank=True,
        showInputMessage=True,
        promptTitle="Langkah 5 - Minggu (tergantung Frekuensi)",
        prompt=(
            "Pilih Frekuensi (kolom I) dahulu. Menentukan pilihan di kolom L.\n"
            "  F1: Ganjil atau Genap\n"
            "  F2: Ganjil (1,3), Genap (2,4), atau\n"
            "      Ganjil + Genap (1,2 / 1,4 / 2,3 / 3,4)\n"
            "  F4 / F4+: hanya Ganjil + Genap (otomatis)"
        ),
        showErrorMessage=True,
        errorStyle="stop",
        errorTitle="Input Tidak Valid",
        error="Pilih Minggu dari daftar dropdown yang sesuai dengan Frekuensi.",
    )
    ws.add_data_validation(minggu_dv)
    minggu_dv.sqref = dr(MINGGU_COL)

    # Ket. Minggu (Column L) -> DB `callcycle`. Depends on BOTH Frekuensi
    # and Minggu: the range name is NR_KET_<FREQ>_<MINGGU>, e.g.
    # NR_KET_F1_GANJIL = {1,3}, NR_KET_F1_GENAP = {2,4},
    # NR_KET_F2_GANJIL = {1,3} (single, automatic),
    # NR_KET_F2_GENAP = {2,4} (single, automatic),
    # NR_KET_F2_GANJILGENAP = {1,2 | 1,4 | 2,3 | 3,4} (a real choice),
    # NR_KET_F4_GANJILGENAP = {1,2,3,4}, NR_KET_F4PLUS_GANJILGENAP =
    # {1,2,3,4,5}. The nested SUBSTITUTEs turn the Minggu cell's text into
    # that suffix: "Minggu Ganjil + Genap" -> strip "Minggu " -> drop "+"
    # -> drop spaces -> upper -> "GANJILGENAP". This is what makes the
    # invalid F1 combinations (Ganjil+2, Ganjil+4, Genap+1, Genap+3) not
    # merely rejected but literally unselectable.
    ket_source = (
        f'INDIRECT("NR_KET_"&SUBSTITUTE({freq_anchor},"+","PLUS")&"_"'
        f'&UPPER(SUBSTITUTE(SUBSTITUTE(SUBSTITUTE({minggu_anchor},"Minggu ",""),"+","")," ","")))'
    )
    ket_dv = DataValidation(
        type="list",
        formula1=ket_source,
        allow_blank=True,
        showInputMessage=True,
        promptTitle="Langkah 6 - Ket. Minggu (tergantung Frekuensi + Minggu)",
        prompt=(
            "Minggu ke berapa PJP dijalankan (isi kolom I dan K dulu).\n"
            "F1 Ganjil: 1 atau 3\n"
            "F1 Genap: 2 atau 4\n"
            "F2 Ganjil: 1,3 (otomatis)\n"
            "F2 Genap: 2,4 (otomatis)\n"
            "F2 Ganjil+Genap: 1,2 / 1,4 / 2,3 / 3,4\n"
            "F4: 1,2,3,4 (otomatis)\n"
            "F4+: 1,2,3,4,5 (otomatis)"
        ),
        showErrorMessage=True,
        errorStyle="stop",
        errorTitle="Input Tidak Valid",
        error="Pilih Ket. Minggu dari daftar dropdown (tergantung Frekuensi dan Minggu).",
    )
    ws.add_data_validation(ket_dv)
    ket_dv.sqref = dr(KET_MINGGU_COL)

    # ── Conditional formatting ────────────────────────────────────────────
    # Reuses the template's existing palette: FFF3CD = warning/required
    # (same amber already used elsewhere), D6E4F0 = the informational blue
    # used by the auto-filled columns. No new colours introduced.
    amber_fill = _cf_fill("FFF3CD")
    info_fill = _cf_fill("D6E4F0")
    hari_cl = col_letter("Hari")
    ket_cl = col_letter(KET_MINGGU_COL)

    # Advisory: a filled Hari cell that isn't an exact match for one of its
    # own Frekuensi's canonical combinations (e.g. "selasa/senin" — still
    # accepted and auto-normalized on upload, just not canonical yet).
    ws.conditional_formatting.add(
        dr("Hari"),
        FormulaRule(
            formula=[
                f'AND({hari_cl}{FIRST_DATA}<>"",'
                f'IFERROR(COUNTIF(INDIRECT("NR_HARI_"&SUBSTITUTE({freq_anchor},"+","PLUS")),{hari_cl}{FIRST_DATA}),0)=0)'
            ],
            fill=amber_fill,
        ),
    )

    # Ket. Minggu status model (spec §16):
    #   State 1 REQUIRED — Frekuensi chosen, Minggu still empty, L empty.
    #   State 2 READY    — Frekuensi + Minggu chosen, L still empty.
    #   State 3 VALID    — L filled: no rule fires, normal cell styling.
    ws.conditional_formatting.add(
        dr(KET_MINGGU_COL),
        FormulaRule(
            formula=[
                f'AND({ket_cl}{FIRST_DATA}="",{freq_anchor}<>"",{minggu_anchor}="")'
            ],
            fill=amber_fill,
        ),
    )
    ws.conditional_formatting.add(
        dr(KET_MINGGU_COL),
        FormulaRule(
            formula=[
                f'AND({ket_cl}{FIRST_DATA}="",{freq_anchor}<>"",{minggu_anchor}<>"")'
            ],
            fill=info_fill,
        ),
    )
    # Minggu itself gets the same REQUIRED cue while Frekuensi is set but
    # Minggu is still blank, so the chain reads left-to-right.
    ws.conditional_formatting.add(
        dr(MINGGU_COL),
        FormulaRule(
            formula=[f'AND({minggu_cl}{FIRST_DATA}="",{freq_anchor}<>"")'],
            fill=amber_fill,
        ),
    )

    # STALE-VALUE cue (spec §21/§6): changing Frekuensi cannot clear an
    # already-filled Minggu / Ket. Minggu — native Excel Data Validation
    # only constrains NEW entries, it never rewrites existing cells, and
    # without VBA nothing can. So e.g. F2 + "Minggu Ganjil" + "1,3" that is
    # switched to F4 leaves both cells holding values that are no longer
    # selectable. Those rows ARE rejected on upload by validate_pjp_df(),
    # but they would otherwise look fine on screen. These two rules flag
    # them immediately, in the same amber warning colour, so the user fixes
    # them in the sheet rather than discovering it at upload time.
    #   - The Ket. Minggu rule wraps COUNTIF in IFERROR because an invalid
    #     (Frekuensi, Minggu) pair makes INDIRECT resolve to a named range
    #     that does not exist (e.g. NR_KET_F4_GANJIL) -> #REF!; IFERROR
    #     turns that into 0 so the cell is still flagged rather than the
    #     rule silently not firing.
    ws.conditional_formatting.add(
        dr(MINGGU_COL),
        FormulaRule(
            formula=[
                f'AND({minggu_cl}{FIRST_DATA}<>"",{freq_anchor}<>"",'
                f'IFERROR(COUNTIF(INDIRECT("NR_MINGGU_"&SUBSTITUTE({freq_anchor},"+","PLUS")),{minggu_cl}{FIRST_DATA}),0)=0)'
            ],
            fill=amber_fill,
        ),
    )
    ws.conditional_formatting.add(
        dr(KET_MINGGU_COL),
        FormulaRule(
            formula=[
                f'AND({ket_cl}{FIRST_DATA}<>"",{freq_anchor}<>"",{minggu_anchor}<>"",'
                f'IFERROR(COUNTIF({ket_source},{ket_cl}{FIRST_DATA}),0)=0)'
            ],
            fill=amber_fill,
        ),
    )

    sal_id_cl = col_letter("Salesman ID")
    kode_toko_cl = col_letter("Kode Toko")
    df_reindexed = df.reindex(columns=col_names)
    highlighted = {str(c).strip().upper() for c in highlight_store_codes or ()}

    for excel_row in range(FIRST_DATA, LAST_DATA + 1):
        dfi = excel_row - FIRST_DATA
        has_data = dfi < len(df_reindexed)

        for ci, cn in enumerate(col_names, 1):
            cell = ws.cell(row=excel_row, column=ci)

            if cn in _AUTO_FROM_SALESMAN:
                key_formula = _extract_key_formula(f"{sal_id_cl}{excel_row}")
                lut_col = _AUTO_FROM_SALESMAN[cn]
                cell.value = f'=IFERROR(VLOOKUP({key_formula},NR_SALESMAN_LOOKUP,{lut_col},0),"")'
                cell.fill = _fill("D6E4F0")
                cell.font = Font(italic=True, color="1A7A6E", size=10, name="Calibri")
                cell.alignment = _vcenter()
                cell.border = _thin_border()
                cell.number_format = "@"
                cell.protection = Protection(locked=not has_data)
                continue

            if cn in _AUTO_FROM_STORE:
                key_formula = _extract_key_formula(f"{kode_toko_cl}{excel_row}")
                lut_col = _AUTO_FROM_STORE[cn]
                cell.value = f'=IFERROR(VLOOKUP({key_formula},NR_STORE_LOOKUP,{lut_col},0),"")'
                cell.fill = _fill("D6E4F0")
                cell.font = Font(italic=True, color="1A7A6E", size=10, name="Calibri")
                cell.alignment = _vcenter()
                cell.border = _thin_border()
                cell.number_format = "@"
                cell.protection = Protection(locked=not has_data)
                continue

            cell.number_format = "@"
            if has_data:
                val = df_reindexed.iloc[dfi].get(cn, "")
                cell.value = "" if pd.isna(val) else (str(val) if val != "" else "")

            cell.alignment = _vcenter()
            cell.border = _thin_border()
            cell.protection = Protection(locked=False)

        if has_data and highlighted and str(df_reindexed.iloc[dfi]["Kode Toko"]).strip().upper() in highlighted:
            for ci in range(1, len(col_names) + 1):
                ws.cell(row=excel_row, column=ci).fill = _fill("FFE699")

        if has_data:
            # A pre-filled row must be deletable ("store not visited"). Excel only deletes a row
            # of a protected sheet when EVERY cell in it is unlocked: the formula columns above
            # and, through the row style, the cells beyond the table. Nothing is lost by that,
            # the upload re-derives the formula columns from the masters.
            ws.row_dimensions[excel_row].protection = Protection(locked=False)

    ws.protection.sheet = True
    ws.protection.password = "skintific"
    ws.protection.selectLockedCells = False
    ws.protection.selectUnlockedCells = False
    ws.protection.deleteRows = False          # False = deleting rows is allowed

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    return output


# ─── Helpers ──────────────────────────────────────────────────────────────────


def normalize_phone_id(phone) -> str:
    if phone is None:
        return ""
    hp = str(phone).strip().replace(" ", "").replace("-", "").rstrip(".0")
    if hp.startswith("+62+62"):
        hp = hp[3:]
    if hp.startswith("+62"):
        digits_after = hp[3:]
        if digits_after.isdigit() and 8 <= len(digits_after) <= 13:
            return hp
        return hp
    if hp.startswith("62"):
        if hp[2:].isdigit() and 8 <= len(hp[2:]) <= 13:
            return "+" + hp
        return hp
    if hp.startswith("0"):
        if hp[1:].isdigit() and 8 <= len(hp[1:]) <= 13:
            return "+62" + hp[1:]
        return hp
    if hp.isdigit():
        if 8 <= len(hp) <= 13:
            return "+62" + hp
        return hp
    return hp


def sanitize_salesman_name(name: str) -> str:
    return re.sub(r"\s+", " ", str(name).strip().upper())


def _is_empty(val) -> bool:
    return pd.isna(val) or str(val).strip() == ""


def _get_unique_distributors(df, col="Kode Distributor") -> list:
    if col not in df.columns:
        return []
    return (
        df[col]
        .dropna()
        .astype(str)
        .str.strip()
        .replace("", pd.NA)
        .dropna()
        .unique()
        .tolist()
    )


def _show(val) -> str:
    """
    Render a cell value for an error message. Excel stores a single-digit
    entry as a number, so the raw value arrives as 2.0 — showing that back
    to the user is confusing when they typed 2.
    """
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return "(kosong)"
    if isinstance(val, bool):
        return str(val)
    if isinstance(val, float) and float(val).is_integer():
        return str(int(val))
    text = str(val).strip()
    return text if text else "(kosong)"


def _excel_row_of(row, fallback_index) -> int:
    """
    The row's real Excel line number for "Baris N" messages. Prefers the
    value stamped by read_template_sheet() before any filtering; falls
    back to the positional index for callers that build a DataFrame
    directly (tests, ad-hoc frames).
    """
    val = row.get(_EXCEL_ROW_COL) if hasattr(row, "get") else None
    if val is not None and not pd.isna(val):
        try:
            return int(val)
        except (TypeError, ValueError):
            pass
    return fallback_index + 4


def validate_row_completeness(df, required_cols, sheet_label) -> list:
    errors = []
    for i, row in df.iterrows():
        n = _excel_row_of(row, i)
        values = {c: row.get(c, "") for c in required_cols}
        non_empty = [c for c, v in values.items() if not _is_empty(v)]
        empty = [c for c, v in values.items() if _is_empty(v)]
        if non_empty and empty:
            errors.append(f"Baris {n}: kolom wajib belum terisi — {', '.join(empty)}")
    return errors


def validate_pjp_df(df, distributor_map, store_df=None, salesman_df=None, selected_dist_code=None):
    """
    Validates an uploaded/parsed PJP dataframe (after read_template_sheet has
    already extracted 'salesman_id' and 'kode_toko' from the combo strings).

    Rules enforced:
      - salesman_id must exist in gt_salesman_mapping AND be active
        (checked against the FULL active roster across all distributors —
        salesman_df should be load_all_salesman_mapping()'s output, NOT the
        distributor-scoped load_salesman_mapping()).
      - salesman_id's distributor_code must match selected_dist_code,
        otherwise: "Salesman ID '<id>' bukan milik distributor yang dipilih."
      - kode_toko must exist in master_store_database_basis (checked
        against the FULL store master — store_df should be the full,
        unscoped dataset, not pre-filtered to one distributor).
      - kode_toko's distributor_code must equal selected_dist_code,
        otherwise: "Store does not belong to selected distributor."
      - Frekuensi must be one of F1/F2/F4/F4+.
      - Hari (SENIN..SABTU, never MINGGU) must satisfy the row's Frekuensi
        day-count rule (F1=1, F2=1-2, F4=1-4, F4+=1-5) — see normalize_hari().
        Skipped if Frekuensi itself is invalid/missing (nothing to check
        the count against).
      - Nomor Minggu / callcycle must satisfy the row's Frekuensi rule
        (F1: 1 of 1-4; F2: 2 unique of 1-4; F4: fixed "1,2,3,4"; F4+: fixed
        "1,2,3,4,5") — see normalize_callcycle(). Legacy values ("Minggu
        Ganjil" etc.) are rejected here with a hint pointing at their new
        equivalent; use migrate_legacy_minggu() to fix already-stored
        historical rows. Skipped if Frekuensi itself is invalid/missing.

    IMPORTANT: callers MUST pass the FULL, unscoped salesman_df/store_df
    here (covering all distributors), NOT a subset pre-filtered to
    selected_dist_code. Pre-filtering before this function runs would
    conflate "doesn't exist at all" with "exists, but under a different
    distributor" — a store/salesman that's real but has any distributor_code
    formatting mismatch would then wrongly disappear from the pre-filtered
    subset and get reported as "not found" instead of the more accurate
    "belongs to a different distributor". Passing the full dataset here and
    letting this function do the selected_dist_code comparison itself keeps
    the two failure modes distinguishable.
    """
    errors, warnings = [], []
    missing = [c for c in PJP_REQUIRED if c not in df.columns]
    if missing:
        errors.append(f"Kolom wajib tidak ditemukan: {', '.join(missing)}")
        return errors, warnings

    # ── Outdated-template detection ────────────────────────────────────────
    # The column layout changed (Frekuensi moved K->I, Hari I->J, and the
    # single old "Minggu Ganjil/Minggu Genap/Minggu Ganjil + Genap" column
    # became Minggu (K) + Ket. Minggu (L)). A workbook saved before that
    # change still imports field-for-field correctly — read_template_sheet()
    # matches on HEADER TEXT, never on column position, so the swapped
    # Frekuensi/Hari positions do not corrupt anything — but it cannot
    # supply Column K, so every row would otherwise fail with several
    # confusing per-row errors that never say what actually went wrong.
    # Detect it once and give one actionable instruction instead.
    if KET_MINGGU_COL in df.columns:
        filled_ket = [v for v in df[KET_MINGGU_COL] if pd.notna(v) and str(v).strip()]
        legacy_ket = [v for v in filled_ket if migrate_legacy_minggu(v)]
        # ANY legacy value is enough. Requiring ALL of them missed the two
        # commonest real cases: a workbook someone part-corrected by hand,
        # and an old workbook whose week column was left blank for the SPV
        # to fill (filled_ket empty) — both fell through to the confusing
        # per-row errors this check exists to replace. A current-format
        # workbook can never trip it: migrate_legacy_minggu() only matches
        # the three retired phrases, never "1,3" / "1,2,3,4" / etc.
        if legacy_ket:
            errors.append(
                "Template lama terdeteksi — kolom 'Ket. Minggu' masih berisi nilai "
                "format lama (mis. 'Minggu Ganjil'). Struktur template sudah berubah: "
                "sekarang ada kolom I Frekuensi, J Hari, K Minggu, dan L Ket. Minggu. "
                "Silakan download ulang template terbaru dari menu 'Update PJP' "
                "(langkah Download Template), isi ulang, lalu upload kembali."
            )
            return errors, warnings

    errors += validate_row_completeness(df, PJP_REQUIRED, "PJP")

    unique_dist = _get_unique_distributors(df, col="kode_distributor")
    if len(unique_dist) > 1:
        errors.append(
            f"Sheet PJP Template hanya boleh berisi 1 kode distributor per file. "
            f"Ditemukan {len(unique_dist)} kode: {', '.join(unique_dist)}"
        )
        return errors, warnings

    valid_salesman_ids = set()
    if salesman_df is not None and not salesman_df.empty:
        valid_salesman_ids = set(salesman_df["salesman_id"].dropna().astype(str).str.strip().tolist())

    store_lookup = build_store_lookup(store_df) if store_df is not None else {}

    for i, row in df.iterrows():
        n = _excel_row_of(row, i)

        # ── Salesman ID validation ──────────────────────────────────────────
        sal_id = str(row.get("salesman_id", "")).strip()
        if sal_id:
            if valid_salesman_ids and sal_id not in valid_salesman_ids:
                errors.append(
                    f"Baris {n}: Salesman ID '{sal_id}' tidak ditemukan atau tidak aktif."
                )
            elif selected_dist_code and salesman_df is not None and not salesman_df.empty:
                match = salesman_df.loc[salesman_df["salesman_id"] == sal_id]
                if not match.empty and str(match.iloc[0]["distributor_code"]).strip().upper() != str(selected_dist_code).strip().upper():
                    actual_dist = match.iloc[0]["distributor_code"]
                    errors.append(
                        f"Baris {n}: Salesman ID '{sal_id}' bukan milik distributor yang dipilih "
                        f"(terdaftar untuk distributor '{actual_dist}', bukan '{selected_dist_code}')."
                    )

        # ── Kode Toko validation ────────────────────────────────────────────
        kode_toko = str(row.get("kode_toko", "")).strip()
        if kode_toko:
            store_info = store_lookup.get(kode_toko)
            if store_info is None:
                errors.append(f"Baris {n}: Kode Toko '{kode_toko}' tidak ditemukan di master store.")
            elif selected_dist_code and str(store_info["kode_distributor"]).strip().upper() != str(selected_dist_code).strip().upper():
                actual_dist = store_info["kode_distributor"]
                errors.append(
                    f"Baris {n}: Store does not belong to selected distributor "
                    f"(Kode Toko '{kode_toko}' terdaftar untuk distributor '{actual_dist}', "
                    f"bukan '{selected_dist_code}')."
                )

        # ── Frekuensi validation (Column I — drives Hari & callcycle) ──────
        freq_val = row.get("Frekuensi", "")
        freq_str = str(freq_val).strip().upper() if pd.notna(freq_val) else ""
        freq_present_and_valid = bool(freq_str) and freq_str in FREKUENSI_OPTIONS
        if freq_str and not freq_present_and_valid:
            errors.append(f"Baris {n}: 'Frekuensi' nilai tidak valid (harus F1, F2, F4, atau F4+)")

        # ── Hari validation (Column J — count depends on Frekuensi) ────────
        hari_val = row.get("Hari", "")
        if pd.notna(hari_val) and str(hari_val).strip():
            _, hari_err = normalize_hari(hari_val, frekuensi=freq_str if freq_present_and_valid else None)
            if hari_err:
                errors.append(
                    f"Baris {n}: Invalid Hari. Gunakan SENIN-SABTU (bukan MINGGU) "
                    f"dipisahkan dengan slash atau koma, sesuai jumlah hari yang "
                    f"diizinkan Frekuensi (F1=1, F2=1-2, F4=1-4, F4+=1-5). "
                    f"(nilai: '{_show(hari_val)}', Frekuensi: '{_show(freq_val)}')"
                )

        # ── Minggu validation (Column K — options depend on Frekuensi) ─────
        minggu_val = row.get(MINGGU_COL, "")
        minggu_ok = None
        if pd.notna(minggu_val) and str(minggu_val).strip():
            if not freq_present_and_valid:
                errors.append(
                    f"Baris {n}: Minggu tidak dapat divalidasi tanpa Frekuensi yang valid "
                    f"(nilai Frekuensi: '{freq_val}')."
                )
            else:
                minggu_ok, mg_err = normalize_minggu(minggu_val, freq_str)
                if mg_err:
                    allowed = ", ".join(minggu_options_for_frekuensi(freq_str))
                    errors.append(
                        f"Baris {n}: Invalid Minggu untuk Frekuensi {freq_str}. "
                        f"Pilihan yang valid: {allowed}. (nilai: '{_show(minggu_val)}')"
                    )

        # ── Ket. Minggu / callcycle validation (Column L) ───────────────────
        # Depends on BOTH Frekuensi and Minggu — this is what rejects the
        # F1 mismatches (Ganjil+2, Ganjil+4, Genap+1, Genap+3) that the
        # Excel dependent dropdown already makes unselectable.
        ket_val = row.get(KET_MINGGU_COL, "")
        if pd.notna(ket_val) and str(ket_val).strip():
            if not freq_present_and_valid:
                errors.append(
                    f"Baris {n}: Ket. Minggu tidak dapat divalidasi tanpa Frekuensi yang valid "
                    f"(nilai Frekuensi: '{freq_val}')."
                )
            elif minggu_ok is None:
                # Show "(kosong)" rather than letting pandas' NaN reach the
                # user as the literal string 'nan'.
                shown = "(kosong)" if (pd.isna(minggu_val) or not str(minggu_val).strip()) else f"'{minggu_val}'"
                errors.append(
                    f"Baris {n}: Ket. Minggu tidak dapat divalidasi tanpa Minggu yang valid "
                    f"(kolom K Minggu: {shown}). Isi kolom Minggu terlebih dahulu."
                )
            else:
                _, ket_err = normalize_callcycle(ket_val, freq_str, minggu_ok)
                if ket_err:
                    allowed = ", ".join(ket_minggu_options(freq_str, minggu_ok))
                    legacy_equiv = migrate_legacy_minggu(ket_val)
                    hint = f" Nilai lama terdeteksi — gunakan '{legacy_equiv}'." if legacy_equiv else ""
                    auto = auto_callcycle(freq_str, minggu_ok)
                    auto_note = (
                        f" Untuk {freq_str} nilai ini terisi otomatis dan tidak boleh diubah manual."
                        if auto else ""
                    )
                    errors.append(
                        f"Baris {n}: Invalid Ket. Minggu untuk {freq_str} + {minggu_ok}. "
                        f"Pilihan yang valid: {allowed}.{auto_note}{hint} (nilai: '{_show(ket_val)}')"
                    )

    return errors, warnings


def _extract_combo_key(val) -> str:
    """Returns the trimmed key value chosen via the Excel dropdown
    (Salesman ID / Kode Toko). Templates now write the bare key directly,
    so this is normally just a trim; the old 'KEY - Label' combo format is
    still handled as a fallback for backward-compat with older uploads."""
    if pd.isna(val):
        return ""
    s = str(val).strip()
    if _COMBO_SEP in s:
        return s.split(_COMBO_SEP, 1)[0].strip()
    return s


def read_template_sheet(
    uploaded_file, sheet_name, header_row, salesman_df=None, store_df=None
):
    """
    Reads an uploaded PJP Template sheet and re-derives every auto column
    in Python (rather than trusting Excel's cached formula values, which are
    not guaranteed to be present since the template is generated by
    openpyxl, not by Excel itself).

    `salesman_df` MUST be a DataFrame with 'salesman_id' / 'salesman'
    columns (e.g. the output of load_salesman_mapping(distributor_code)) —
    not a {code: name} distributor map — otherwise the Nama Salesman
    auto-fill and downstream validation will be silently wrong/broken.

    Adds extra lowercase helper columns used by validate_pjp_df /
    replace_snapshot (pjp_period):
      - salesman_id      : extracted from the "Salesman ID" combo column
      - kode_toko         : extracted from the "Kode Toko" combo column
      - kode_distributor  : mirror of "Kode Distributor" for convenience
      - minggu            : week pattern for DB (Ganjil / Genap /
                            Ganjil + Genap), derived from Column K

    Frekuensi is normalized first (trimmed/uppercased) since it DRIVES the
    Hari day-count rule, the Minggu options, and (with Minggu) the Ket.
    Minggu rule. Hari / Minggu / Ket. Minggu are each re-derived through
    their normalize_*() function rather than a blunt .str.title() — this
    canonicalises well-formed cells (order, separator, spacing, casing) and
    leaves malformed cells untouched (raw) so validate_pjp_df() re-derives
    the same error and reports it with the exact offending text.

    Header back-compat: Minggu is matched by MINGGU_COL_ALIASES and Ket.
    Minggu by KET_MINGGU_COL_ALIASES, so workbooks downloaded under any
    earlier revision's headers still import; both are renamed to the
    current headers on the way out.

    Ket. Minggu is AUTO-FILLED where it is deterministic — for F2/F4/F4+ a
    valid (Frekuensi, Minggu) pair has exactly one legal value, so a blank
    cell is populated rather than reported as missing. F1 is never
    auto-filled: its two candidate weeks are a genuine user choice.
    Conversely, if Minggu is blank but Ket. Minggu is present, Minggu is
    back-derived from it so legacy/partial workbooks still validate.
    """
    df = pd.read_excel(uploaded_file, sheet_name=sheet_name, header=header_row)
    return parse_template_frame(df, salesman_df, store_df, header_row)


def parse_template_frame(df, salesman_df=None, store_df=None, header_row=2):
    """Everything read_template_sheet() does AFTER pd.read_excel(), on a frame the
    caller already holds.

    Split out so the copy of last month ("Tidak berubah") can push the previous
    month's stored rows through EXACTLY the same normalisation and auto-fill as an
    uploaded workbook (one code path, so the two flows cannot disagree about what a
    valid row is). `header_row` only sets the row numbers stamped in __excel_row__:
    pass 2 for a sheet whose header is on Excel row 3, or -1 for a frame whose first
    row is simply "row 1" (index 0 -> row header_row + 2).
    """
    df = df.copy()  # never mutate the caller's frame

    # Record the TRUE Excel row number before any row is dropped. Callers
    # filter blank rows and then reset_index(), so a positional index can
    # no longer be turned back into a sheet row — every "Baris N" message
    # would point at the wrong line. header_row is 0-indexed and data
    # starts on the line after it, so pandas index 0 == Excel row
    # header_row + 2.
    df[_EXCEL_ROW_COL] = df.index + header_row + 2

    df = df.dropna(how="all")

    if "Frekuensi" in df.columns:
        # Guard NaN BEFORE astype(str): on pandas >= 3 astype(str) leaves a
        # real NaN in place rather than the string "NAN", so a post-hoc
        # == "NAN" comparison never matches and the literal 'nan' leaks
        # into user-facing messages.
        df["Frekuensi"] = (
            df["Frekuensi"].where(df["Frekuensi"].notna(), "")
            .astype(str).str.strip().str.upper()
        )
        df.loc[df["Frekuensi"].isin(["NAN", "NONE", "NAT"]), "Frekuensi"] = ""

    def _row_freq(row):
        f = row.get("Frekuensi") if hasattr(row, "get") else None
        return f if f in FREKUENSI_OPTIONS else None

    if "Hari" in df.columns:
        def _norm_hari_row(row):
            v = row["Hari"]
            normalized, _err = normalize_hari(v, frekuensi=_row_freq(row))
            return normalized if normalized is not None else v
        df["Hari"] = df.apply(_norm_hari_row, axis=1)

    minggu_col_found = next((c for c in MINGGU_COL_ALIASES if c in df.columns), None)
    if minggu_col_found and minggu_col_found != MINGGU_COL:
        df = df.rename(columns={minggu_col_found: MINGGU_COL})
        minggu_col_found = MINGGU_COL

    ket_col_found = next((c for c in KET_MINGGU_COL_ALIASES if c in df.columns), None)
    if ket_col_found and ket_col_found != KET_MINGGU_COL:
        df = df.rename(columns={ket_col_found: KET_MINGGU_COL})
        ket_col_found = KET_MINGGU_COL

    # Back-derive a missing Minggu from an existing Ket. Minggu so partial
    # or older workbooks (which had no Minggu column at all) still resolve.
    if ket_col_found and MINGGU_COL not in df.columns:
        df[MINGGU_COL] = df[KET_MINGGU_COL].apply(derive_minggu_from_callcycle)
    elif ket_col_found and MINGGU_COL in df.columns:
        def _fill_minggu(row):
            cur = row.get(MINGGU_COL)
            if pd.notna(cur) and str(cur).strip():
                return cur
            return derive_minggu_from_callcycle(row.get(KET_MINGGU_COL))
        df[MINGGU_COL] = df.apply(_fill_minggu, axis=1)

    if MINGGU_COL in df.columns:
        def _norm_minggu_row(row):
            v = row[MINGGU_COL]
            freq = _row_freq(row)
            if freq is None:
                return v
            # AUTO-FILL: for F4/F4+ there is exactly one legal Minggu
            # ("Minggu Ganjil + Genap"), so it is fully determined by
            # Frekuensi — the same "one legal value, fill it" rule
            # auto_callcycle() applies to Ket. Minggu. The template's own
            # prompts describe K and L as automatic for F4/F4+; without
            # this, leaving both blank (exactly what "automatic" invites)
            # fails as "kolom wajib belum terisi", and because the Ket.
            # Minggu auto-fill needs a resolved Minggu it fails too.
            # F1 (2 options) and F2 (3, since its mixed-parity pairs make
            # "Ganjil + Genap" reachable) are real choices, never auto-filled.
            if pd.isna(v) or not str(v).strip():
                options = minggu_options_for_frekuensi(freq)
                return options[0] if len(options) == 1 else v
            normalized, _err = normalize_minggu(v, freq)
            return normalized if normalized is not None else v
        df[MINGGU_COL] = df.apply(_norm_minggu_row, axis=1)

    if MINGGU_COL in df.columns:
        if KET_MINGGU_COL not in df.columns:
            df[KET_MINGGU_COL] = ""

        def _norm_ket_row(row):
            v = row[KET_MINGGU_COL]
            freq = _row_freq(row)
            minggu = row.get(MINGGU_COL)
            if freq is None or pd.isna(minggu) or not str(minggu).strip():
                return v
            blank = pd.isna(v) or str(v).strip() == ""
            if blank:
                # Deterministic for F2/F4/F4+; None for F1 (user must pick).
                return auto_callcycle(freq, minggu) or v
            normalized, _err = normalize_callcycle(v, freq, minggu)
            return normalized if normalized is not None else v
        df[KET_MINGGU_COL] = df.apply(_norm_ket_row, axis=1)

    salesman_lookup = build_salesman_lookup(salesman_df) if salesman_df is not None else {}
    store_lookup = build_store_lookup(store_df) if store_df is not None else {}

    if "Salesman ID" in df.columns:
        df["salesman_id"] = df["Salesman ID"].apply(_extract_combo_key)
        df["Nama Salesman"] = df["salesman_id"].apply(lambda k: salesman_lookup.get(k, ""))

    if "Kode Toko" in df.columns:
        df["kode_toko"] = df["Kode Toko"].apply(_extract_combo_key)
        df["Nama Toko"] = df["kode_toko"].apply(lambda k: store_lookup.get(k, {}).get("store_name", ""))
        df["Region"] = df["kode_toko"].apply(lambda k: store_lookup.get(k, {}).get("region", ""))
        df["ASM"] = df["kode_toko"].apply(lambda k: store_lookup.get(k, {}).get("asm", ""))
        df["Nama Distributor"] = df["kode_toko"].apply(lambda k: store_lookup.get(k, {}).get("nama_distributor", ""))
        df["Kode Distributor"] = df["kode_toko"].apply(lambda k: store_lookup.get(k, {}).get("kode_distributor", ""))
        df["kode_distributor"] = df["Kode Distributor"]

    if MINGGU_COL in df.columns:
        # DB `minggu` is the week pattern (Ganjil / Genap / Ganjil + Genap),
        # taken from the user's Column K selection — not a hard-coded default.
        df["minggu"] = df[MINGGU_COL].apply(to_minggu_pattern)

    if "No. HP" in df.columns:
        df["No. HP"] = df["No. HP"].apply(normalize_phone_id)

    return df


# ─── BigQuery writer ──────────────────────────────────────────────────────────

_SAL_COL_MAP = {
    "Nama Salesman": "nama_salesman",
    "Nama SPV External": "nama_spv_external",
    "Nama SPV Internal": "nama_spv_internal",
    "Nama SPV Internal 2": "nama_spv_internal_2",
    "ASM": "asm",
    "Region": "region",
    "Nama Distributor": "nama_distributor",
    "Kode Distributor": "kode_distributor",
    "Status Salesman": "status_salesman",
    "Total Outlet Coverage PJP": "total_outlet_coverage_pjp",
    "Gaji Pokok": "gaji_pokok",
    "Tunjangan dan insentif": "tunjangan_dan_insentif",
    "Tanggal Lahir": "tanggal_lahir",
    "Jenis Kelamin": "jenis_kelamin",
    "Pendidikan Terakhir": "pendidikan_terakhir",
    "Pengalaman di Perusahaan Sebelumnya (Dalam Bulan)": "pengalaman_bulan",
    "Principal Lain yang Ditanggungjawabi": "principal_lain",
    "No. HP": "no_hp",
    "Tanggal Join di G2G": "tanggal_join_g2g",
}

# NOTE: "salesman_id" and "snapshot_month" are derived lowercase helper
# columns added by read_template_sheet() / the upload flow (not literal
# Excel headers), included here so they get persisted going forward.
# The map is applied by pjp_period.replace_snapshot(), which writes the
# rows in the same transaction that deletes the month being replaced.
# Requires the BigQuery migrations:
#   ALTER TABLE gt_master_salesman_pjp ADD COLUMN salesman_id STRING;
#   ALTER TABLE gt_master_salesman_pjp ADD COLUMN snapshot_month STRING;
#   ALTER TABLE gt_master_salesman_pjp ADD COLUMN callcycle STRING;
# `callcycle` holds the week NUMBERS from Column L (Ket. Minggu).
# `minggu` holds the week PATTERN from Column K: Ganjil / Genap /
# Ganjil + Genap. Both are written. Omitting `minggu` from this map is
# what made new uploads store NULL in the existing BigQuery column.
_PJP_COL_MAP = {
    "salesman_id": "salesman_id",
    "ASM": "asm",
    "Region": "region",
    "Nama Distributor": "nama_distributor",
    "Kode Distributor": "kode_distributor",
    "Nama Salesman": "nama_salesman",
    "Kode Toko": "kode_toko",
    "Nama Toko": "nama_toko",
    "Frekuensi": "frekuensi",
    "Hari": "hari",
    "minggu": "minggu",
    KET_MINGGU_COL: "callcycle",
    "snapshot_month": "snapshot_month",
}


# ─── Shared salesman form fields ──────────────────────────────────────────────


def _render_salesman_form_fields(key_prefix: str):
    c1, c2 = st.columns(2)
    with c1:
        nama = st.text_input("Nama Salesman *", key=f"{key_prefix}_nama")
        spv_ext = st.text_input("Nama SPV External", key=f"{key_prefix}_spv_ext")
        spv_int = st.text_input("Nama SPV Internal *", key=f"{key_prefix}_spv_int")
        spv_int2 = st.text_input("Nama SPV Internal 2", key=f"{key_prefix}_spv_int2")
        status_sal = st.selectbox(
            "Status Salesman *", STATUS_OPTIONS, key=f"{key_prefix}_status"
        )
        outlet_cov = st.number_input(
            "Total Outlet Coverage PJP *", min_value=0, step=1, key=f"{key_prefix}_outlet"
        )
        gaji = st.number_input(
            "Gaji Pokok (Rp) *", min_value=0, step=1000, key=f"{key_prefix}_gaji"
        )
        tunjangan = st.number_input(
            "Tunjangan dan Insentif (Rp) *",
            min_value=0,
            step=1000,
            key=f"{key_prefix}_tunj",
        )
    with c2:
        tgl_lahir = st.date_input(
            "Tanggal Lahir *",
            min_value=datetime(1945, 1, 1).date(),
            key=f"{key_prefix}_lahir",
        )
        gender = st.selectbox(
            "Jenis Kelamin *", GENDER_OPTIONS, key=f"{key_prefix}_gender"
        )
        pendidikan = st.selectbox(
            "Pendidikan Terakhir *", EDUCATION_OPTIONS, key=f"{key_prefix}_pendidikan"
        )
        pengalaman = st.number_input(
            "Pengalaman Sebelumnya (bulan) *",
            min_value=0,
            step=1,
            key=f"{key_prefix}_exp",
        )
        principal = st.text_input(
            "Principal Lain (opsional)", key=f"{key_prefix}_principal"
        )
        no_hp = st.text_input(
            "No. HP *", placeholder="08123456789", key=f"{key_prefix}_hp"
        )
        tgl_join = st.date_input("Tanggal Join di G2G *", key=f"{key_prefix}_join")
    return {
        "nama": nama,
        "spv_ext": spv_ext,
        "spv_int": spv_int,
        "spv_int2": spv_int2,
        "status_sal": status_sal,
        "outlet_cov": outlet_cov,
        "gaji": gaji,
        "tunjangan": tunjangan,
        "tgl_lahir": tgl_lahir,
        "gender": gender,
        "pendidikan": pendidikan,
        "pengalaman": pengalaman,
        "principal": principal,
        "no_hp": no_hp,
        "tgl_join": tgl_join,
    }


def _build_salesman_data(
    fields, dist_df, selected_dist_code, selected_dist_name
) -> dict:
    hp_norm = normalize_phone_id(fields["no_hp"])
    spv_int2_val = fields.get("spv_int2", "")
    return {
        "nama_salesman": sanitize_salesman_name(fields["nama"]),
        "nama_spv_external": fields["spv_ext"].strip().upper() if fields["spv_ext"].strip() else None,
        "nama_spv_internal": fields["spv_int"].strip().upper(),
        "nama_spv_internal_2": spv_int2_val.strip().upper() if spv_int2_val.strip() else None,
        "asm": dist_df.loc[dist_df["distributor_code"] == selected_dist_code, "asm"].iloc[0],
        "region": dist_df.loc[dist_df["distributor_code"] == selected_dist_code, "region"].iloc[0],
        "nama_distributor": selected_dist_name,
        "kode_distributor": selected_dist_code,
        "status_salesman": fields["status_sal"],
        "total_outlet_coverage_pjp": int(fields["outlet_cov"]),
        "gaji_pokok": float(fields["gaji"]),
        "tunjangan_dan_insentif": float(fields["tunjangan"]),
        "tanggal_lahir": fields["tgl_lahir"],
        "jenis_kelamin": fields["gender"],
        "pendidikan_terakhir": fields["pendidikan"],
        "pengalaman_bulan": int(fields["pengalaman"]),
        "principal_lain": fields["principal"].strip() if fields["principal"].strip() else None,
        "no_hp": hp_norm,
        "tanggal_join_g2g": fields["tgl_join"],
    }


def _validate_salesman_fields(fields) -> list:
    errors = []
    if not fields["nama"].strip():
        errors.append("Nama Salesman wajib diisi.")
    if not fields["spv_int"].strip():
        errors.append("Nama SPV Internal wajib diisi.")
    if not fields["no_hp"].strip():
        errors.append("No. HP wajib diisi.")
    return errors


# ══════════════════════════════════════════════════════════════════════════════
# AUTHENTICATION
# ══════════════════════════════════════════════════════════════════════════════
# The distributor master is loaded before the gate because the login screen's
# distributor list comes from it — gt_schema.master_distributor stays the single
# source of truth for which distributors exist and which are Active. The account
# table only says who may log in, until when, and with what password.

try:
    dist_df = load_distributor_data()
except Exception as e:  # noqa: BLE001
    print(f"[pjp] distributor master load failed: {e}", file=sys.stderr)
    st.error("Gagal memuat data distributor dari Database. "
             "Silakan muat ulang halaman atau hubungi administrator.")
    st.stop()

# DST999, a hard-coded trial distributor, only while PJP_TEST_DISTRIBUTORS is switched on
# (nothing is written to master_distributor; see sandbox_distributors.py). Applied HERE, after
# the cached loader, so the flag is read on every run: inside the @st.cache_data function a list
# cached before the flag was set would keep hiding DST999 until the process restarted.
try:
    _sandbox_secrets = st.secrets
except Exception:  # noqa: BLE001
    _sandbox_secrets = None
dist_df = sandbox_distributors.with_sandbox_distributors(
    dist_df, sandbox_distributors.enabled(_sandbox_secrets))

_DIST_SORTED = dist_df.sort_values("distributor_name")
DIST_LABELS = [
    f"{row['distributor_code']} — {row['distributor_name']}"
    for _, row in _DIST_SORTED.iterrows()
]
DIST_CODE_FROM_LABEL = {
    f"{row['distributor_code']} — {row['distributor_name']}": row["distributor_code"]
    for _, row in dist_df.iterrows()
}
DIST_NAME_BY_CODE = dict(zip(dist_df["distributor_code"],
                             dist_df["distributor_name"]))
DIST_REGION_BY_CODE = dict(zip(dist_df["distributor_code"],
                               dist_df["region"]))


@st.cache_data(ttl=15, show_spinner="Memuat daftar akun distributor...")
def _load_accounts_for_admin():
    """The admin account list. Short TTL, and cleared after every change.

    Safe to cache because it is a *display* list and carries no password hash —
    `pjp_accounts.load_all_accounts` does not select that column. The
    authorization path (`fetch_account`) is never cached.
    """
    credentials, project_id, dataset = _account_ctx()
    return pjp_accounts.load_all_accounts(credentials, project_id, dataset)


def _refresh_accounts():
    """Invalidate every cached view of account configuration.

    Streamlit's cache_data is process-wide, not per-session, so clearing the
    page-gate cache here is what makes an admin's change to a password,
    deadline or status visible to a distributor session that is already open.
    """
    _load_accounts_for_admin.clear()
    _fetch_account_for_gate.clear()


# ─── Distributor login ────────────────────────────────────────────────────────


def _render_distributor_login():
    st.markdown(
        "<p style='color:#888;margin:0 0 1rem 0;'>"
        "Pilih distributor Anda, lalu masuk dengan username dan password "
        "yang diberikan administrator.</p>",
        unsafe_allow_html=True,
    )
    selected_label = st.selectbox(
        "Distributor",
        ["— Pilih distributor —"] + DIST_LABELS,
        key="login_dist_selector",
    )
    if selected_label == "— Pilih distributor —":
        st.info("👆 Pilih distributor untuk melanjutkan.")
        return

    dist_code = DIST_CODE_FROM_LABEL[selected_label]

    with st.form("distributor_login_form"):
        username = st.text_input("Username", value=dist_code,
                                 key="login_dist_username")
        password = st.text_input("Password", type="password",
                                 placeholder="••••••••",
                                 key="login_dist_password")
        submitted = st.form_submit_button("🔓 Masuk", type="primary",
                                          use_container_width=True)
    st.caption("Username default adalah kode distributor. "
               "Hubungi administrator jika password Anda tidak diketahui.")

    if not submitted:
        return

    # Read fresh — never from cache, never from session. See fetch_account().
    account = fetch_account(dist_code)
    result = pjp_auth.evaluate_distributor_login(
        account, password, username=username, today=datetime.now().date())

    if result.ok:
        pjp_auth.establish_distributor_session(st.session_state, account)
        _fetch_account_for_gate.clear()
        try:
            credentials, project_id, dataset = _account_ctx()
            pjp_accounts.touch_last_login(credentials, project_id, dist_code,
                                          dataset)
        except Exception as exc:  # noqa: BLE001 - never blocks a valid login
            print(f"[pjp-auth] last_login stamp failed for {dist_code}: {exc}",
                  file=sys.stderr)
        st.rerun()
    elif result.reason == pjp_auth.LOGIN_INACTIVE:
        st.error("🔒 **Akun Tidak Aktif**\n\n"
                 "Akun distributor ini saat ini tidak aktif. "
                 "Silakan hubungi administrator.")
    elif result.reason == pjp_auth.LOGIN_EXPIRED:
        deadline = pjp_auth.coerce_date(result.deadline)
        when = deadline.strftime("%d %B %Y") if deadline else "-"
        st.error(f"🔒 **Periode Input Sudah Ditutup**\n\n"
                 f"Batas akhir pengisian: **{when}**\n\n"
                 "Akses input PJP untuk distributor ini sudah ditutup. "
                 "Hubungi administrator jika membutuhkan perubahan deadline.")
    else:
        st.error(pjp_auth.MSG_INVALID)


# ─── Admin login ──────────────────────────────────────────────────────────────


def _render_admin_login():
    st.markdown(
        "<p style='color:#888;margin:0 0 1rem 0;'>"
        "Area administrator — pengelolaan akun distributor dan deadline input."
        "</p>",
        unsafe_allow_html=True,
    )
    with st.form("admin_login_form"):
        username = st.text_input("Username", key="login_admin_username")
        password = st.text_input("Password", type="password",
                                 placeholder="••••••••",
                                 key="login_admin_password")
        submitted = st.form_submit_button("🔐 Login Admin", type="primary",
                                          use_container_width=True)
    if not submitted:
        return

    config = _admin_config()
    if not pjp_auth.admin_users_from_config(config):
        # No [admin] secret deployed. Say so without hinting at the shape of it.
        st.error("Akses admin belum dikonfigurasi pada deployment ini.")
        print("[pjp-auth] admin login attempted but no [admin] secret is set",
              file=sys.stderr)
        return

    if pjp_auth.verify_admin_credentials(username, password, config):
        pjp_auth.establish_admin_session(st.session_state, username)
        st.rerun()
    else:
        st.error("Username atau password admin salah.")


def render_login_page():
    st.title("📋 Salesman & PJP Template Manager")
    st.caption("G2G · Salesman & PJP")
    tab_dist, tab_admin = st.tabs(["🏢 Login Distributor", "🔐 Login Admin"])
    with tab_dist:
        _render_distributor_login()
    with tab_admin:
        _render_admin_login()


# ══════════════════════════════════════════════════════════════════════════════
# ADMIN DASHBOARD
# ══════════════════════════════════════════════════════════════════════════════


def _accounts_view(accounts_df):
    """The admin table. Builds only display columns — no hash ever reaches it."""
    today = datetime.now().date()
    rows = []
    for _, row in accounts_df.iterrows():
        account = {
            "distributor_code": row["distributor_code"],
            "is_active": bool(row["is_active"]),
            "input_deadline": row["input_deadline"],
        }
        left = pjp_auth.days_remaining(row["input_deadline"], today)
        deadline = pjp_auth.coerce_date(row["input_deadline"])
        rows.append({
            "Distributor Code": row["distributor_code"],
            "Distributor Name": row["distributor_name"] or DIST_NAME_BY_CODE.get(
                row["distributor_code"], ""),
            "Username": row["username"],
            "Status": "Active" if account["is_active"] else "Inactive",
            "Deadline": deadline.isoformat() if deadline else "—",
            "Deadline Status": pjp_auth.deadline_status(account, today),
            "Days Remaining": "—" if left is None else left,
            "Last Login": ("—" if pd.isna(row["last_login_at"])
                           else pd.to_datetime(row["last_login_at"]).strftime(
                               "%Y-%m-%d %H:%M")),
        })
    return pd.DataFrame(rows)


def _render_account_list():
    try:
        accounts_df = _load_accounts_for_admin()
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] account list load failed: {exc}", file=sys.stderr)
        st.error("Gagal memuat daftar akun. Silakan coba lagi.")
        return

    if accounts_df.empty:
        st.info("Belum ada akun distributor. Tambahkan lewat tab "
                "**➕ Tambah Distributor**.")
        return

    view = _accounts_view(accounts_df)
    today = datetime.now().date()

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Akun", len(view))
    c2.metric("Aktif", int((view["Status"] == "Active").sum()))
    c3.metric("Deadline Terlewat",
              int((view["Deadline Status"] == pjp_auth.STATUS_EXPIRED).sum()))
    c4.metric("Segera Berakhir",
              int((view["Deadline Status"] == pjp_auth.STATUS_EXPIRING).sum()))

    col_search, col_status = st.columns([3, 2])
    with col_search:
        query = st.text_input("🔍 Cari kode / nama distributor",
                              key="admin_acct_search")
    with col_status:
        status_filter = st.selectbox(
            "Filter status",
            ["Semua", pjp_auth.STATUS_ACTIVE, pjp_auth.STATUS_EXPIRING,
             pjp_auth.STATUS_EXPIRED, pjp_auth.STATUS_INACTIVE,
             pjp_auth.STATUS_NO_DEADLINE],
            key="admin_acct_status_filter")

    filtered = view
    if query:
        needle = query.strip().upper()
        filtered = filtered[
            filtered["Distributor Code"].str.upper().str.contains(needle, na=False)
            | filtered["Distributor Name"].str.upper().str.contains(needle, na=False)
        ]
    if status_filter != "Semua":
        filtered = filtered[filtered["Deadline Status"] == status_filter]

    st.caption(f"Menampilkan {len(filtered)} dari {len(view)} akun · "
               f"tanggal sistem {today.isoformat()}")
    st.dataframe(filtered, use_container_width=True, hide_index=True)
    if st.button("🔄 Muat ulang", key="admin_acct_refresh"):
        _refresh_accounts()
        st.rerun()


def _render_add_account():
    if not require_admin():
        return
    try:
        existing = set(_load_accounts_for_admin()["distributor_code"])
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] account list load failed: {exc}", file=sys.stderr)
        st.error("Gagal memuat daftar akun. Silakan coba lagi.")
        return

    # Only distributors that are Active in master_distributor AND do not
    # already have an account — this is what prevents a duplicate account row
    # for one distributor, alongside the MERGE key in BigQuery.
    available = [label for label in DIST_LABELS
                 if DIST_CODE_FROM_LABEL[label] not in existing]
    if not available:
        st.success("Semua distributor aktif sudah memiliki akun.")
        return

    st.caption(f"{len(available)} distributor aktif belum memiliki akun.")

    # The distributor picker sits OUTSIDE the form on purpose: widgets inside a
    # st.form do not rerun until submit, so a picker inside it would leave the
    # username default pinned to whichever distributor happened to be first.
    label = st.selectbox("Distributor *", available, key="admin_add_dist")
    dist_code = DIST_CODE_FROM_LABEL[label]

    with st.form("admin_add_account"):
        username = st.text_input("Username *", value=dist_code)
        c1, c2 = st.columns(2)
        password = c1.text_input("Password *", type="password")
        confirm = c2.text_input("Konfirmasi Password *", type="password")
        c3, c4 = st.columns(2)
        deadline = c3.date_input("Input Deadline *",
                                 value=datetime.now().date())
        is_active = c4.checkbox("Aktif", value=True)
        submitted = st.form_submit_button("➕ Buat Akun", type="primary")

    if not submitted:
        return
    if not require_admin():
        return

    if dist_code in existing:
        st.error("Distributor ini sudah memiliki akun.")
        return
    if not str(username).strip():
        st.error("Username wajib diisi.")
        return
    check = pjp_auth.validate_new_password(password, confirm)
    if not check.ok:
        st.error(check.message)
        return

    try:
        credentials, project_id, dataset = _account_ctx()
        pjp_accounts.upsert_account(
            credentials, project_id,
            distributor_code=dist_code,
            distributor_name=DIST_NAME_BY_CODE.get(dist_code, ""),
            username=str(username).strip(),
            password_hash=pjp_auth.hash_password(password),
            is_active=bool(is_active),
            input_deadline=deadline,
            actor=_current_admin(),
            dataset=dataset,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] create account failed for {dist_code}: {exc}",
              file=sys.stderr)
        st.error("Gagal membuat akun. Silakan coba lagi.")
        return

    _audit(dist_code, pjp_accounts.ACTION_CREATE,
           f"username={str(username).strip()}; deadline={deadline}; "
           f"is_active={bool(is_active)}")
    _refresh_accounts()
    st.success(f"✅ Akun **{dist_code}** berhasil dibuat.")
    st.rerun()


def _render_edit_account():
    if not require_admin():
        return
    try:
        accounts_df = _load_accounts_for_admin()
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] account list load failed: {exc}", file=sys.stderr)
        st.error("Gagal memuat daftar akun. Silakan coba lagi.")
        return
    if accounts_df.empty:
        st.info("Belum ada akun untuk diubah.")
        return

    options = {
        f"{r['distributor_code']} — "
        f"{r['distributor_name'] or DIST_NAME_BY_CODE.get(r['distributor_code'], '')}":
        r["distributor_code"]
        for _, r in accounts_df.sort_values("distributor_code").iterrows()
    }
    chosen = st.selectbox("Distributor", list(options.keys()),
                          key="admin_edit_pick")
    dist_code = options[chosen]
    row = accounts_df[accounts_df["distributor_code"] == dist_code].iloc[0]

    current_deadline = pjp_auth.coerce_date(row["input_deadline"])
    status = pjp_auth.deadline_status(
        {"is_active": bool(row["is_active"]),
         "input_deadline": row["input_deadline"]},
        datetime.now().date())
    left = pjp_auth.days_remaining(row["input_deadline"], datetime.now().date())

    m1, m2, m3 = st.columns(3)
    m1.metric("Status Akun", "Active" if bool(row["is_active"]) else "Inactive")
    m2.metric("Status Deadline", status)
    m3.metric("Sisa Hari", "—" if left is None else f"{left} hari")

    with st.form("admin_edit_account"):
        st.markdown(f"**Distributor:** `{dist_code}`")
        username = st.text_input("Username", value=row["username"] or dist_code)
        c1, c2 = st.columns(2)
        deadline = c1.date_input(
            "Deadline",
            value=current_deadline or datetime.now().date())
        is_active = c2.checkbox("Aktif", value=bool(row["is_active"]))

        st.markdown("###### Ubah Password (kosongkan jika tidak diubah)")
        p1, p2 = st.columns(2)
        new_password = p1.text_input("Password Baru", type="password",
                                     key="admin_edit_pw")
        confirm = p2.text_input("Konfirmasi Password Baru", type="password",
                                key="admin_edit_pw2")
        submitted = st.form_submit_button("💾 Simpan Perubahan", type="primary")

    if not submitted:
        return
    if not require_admin():
        return
    if not str(username).strip():
        st.error("Username wajib diisi.")
        return

    # A password change is opt-in: leaving both boxes empty edits the deadline
    # and status only, and leaves the stored hash untouched.
    password_hash = None
    if new_password or confirm:
        check = pjp_auth.validate_new_password(new_password, confirm)
        if not check.ok:
            st.error(check.message)
            return
        password_hash = pjp_auth.hash_password(new_password)

    changes = []
    if str(username).strip() != str(row["username"] or "").strip():
        changes.append((pjp_accounts.ACTION_CHANGE_USERNAME,
                        f"username: {row['username']} -> {str(username).strip()}"))
    if deadline != current_deadline:
        changes.append((pjp_accounts.ACTION_CHANGE_DEADLINE,
                        f"input_deadline: {current_deadline} -> {deadline}"))
    if bool(is_active) != bool(row["is_active"]):
        changes.append((pjp_accounts.ACTION_ACTIVATE if is_active
                        else pjp_accounts.ACTION_DEACTIVATE,
                        f"is_active: {bool(row['is_active'])} -> {bool(is_active)}"))
    if password_hash:
        changes.append((pjp_accounts.ACTION_CHANGE_PASSWORD,
                        "password diubah oleh admin"))

    if not changes:
        st.info("Tidak ada perubahan.")
        return

    try:
        credentials, project_id, dataset = _account_ctx()
        pjp_accounts.upsert_account(
            credentials, project_id,
            distributor_code=dist_code,
            distributor_name=row["distributor_name"]
            or DIST_NAME_BY_CODE.get(dist_code, ""),
            username=str(username).strip(),
            password_hash=password_hash,   # None = keep the stored hash
            is_active=bool(is_active),
            input_deadline=deadline,
            actor=_current_admin(),
            dataset=dataset,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] update account failed for {dist_code}: {exc}",
              file=sys.stderr)
        st.error("Gagal menyimpan perubahan. Silakan coba lagi.")
        return

    for action, summary in changes:
        _audit(dist_code, action, summary)
    _refresh_accounts()
    st.success(f"✅ Perubahan untuk **{dist_code}** tersimpan: "
               + "; ".join(s for _, s in changes))
    st.rerun()


def _render_deactivate_account():
    if not require_admin():
        return
    st.caption("Akun tidak pernah dihapus permanen — menonaktifkan akun "
               "memblokir login dan seluruh penulisan PJP, tetapi menjaga "
               "jejak audit tetap utuh.")
    try:
        accounts_df = _load_accounts_for_admin()
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] account list load failed: {exc}", file=sys.stderr)
        st.error("Gagal memuat daftar akun. Silakan coba lagi.")
        return
    if accounts_df.empty:
        st.info("Belum ada akun.")
        return

    active = accounts_df[accounts_df["is_active"].astype(bool)]
    inactive = accounts_df[~accounts_df["is_active"].astype(bool)]

    col_off, col_on = st.columns(2)
    with col_off:
        st.markdown("##### 🔴 Nonaktifkan Akun")
        if active.empty:
            st.caption("Tidak ada akun aktif.")
        else:
            code = st.selectbox("Akun aktif",
                                sorted(active["distributor_code"]),
                                key="admin_deactivate_pick")
            confirmed = st.checkbox(
                f"Saya yakin ingin menonaktifkan **{code}**.",
                key="admin_deactivate_confirm")
            if st.button("🔴 Nonaktifkan", key="admin_deactivate_btn",
                         disabled=not confirmed):
                _set_account_active(code, False)
    with col_on:
        st.markdown("##### 🟢 Aktifkan Kembali")
        if inactive.empty:
            st.caption("Tidak ada akun nonaktif.")
        else:
            code = st.selectbox("Akun nonaktif",
                                sorted(inactive["distributor_code"]),
                                key="admin_activate_pick")
            if st.button("🟢 Aktifkan", key="admin_activate_btn"):
                _set_account_active(code, True)


def _set_account_active(dist_code, is_active):
    if not require_admin():
        return
    try:
        credentials, project_id, dataset = _account_ctx()
        pjp_accounts.set_active(credentials, project_id, dist_code, is_active,
                                _current_admin(), dataset)
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] set_active failed for {dist_code}: {exc}",
              file=sys.stderr)
        st.error("Gagal mengubah status akun. Silakan coba lagi.")
        return
    _audit(dist_code,
           pjp_accounts.ACTION_ACTIVATE if is_active
           else pjp_accounts.ACTION_DEACTIVATE,
           f"is_active -> {bool(is_active)}")
    _refresh_accounts()
    st.success(f"✅ Akun **{dist_code}** "
               f"{'diaktifkan' if is_active else 'dinonaktifkan'}.")
    st.rerun()


def _render_bulk_deadline():
    """Move the input deadline on many accounts at once.

    Extending the input period is a daily operational act. Before the account
    migration it meant editing a global constant and pushing a commit; after it,
    without this, it would mean opening 128 accounts one at a time.
    """
    if not require_admin():
        return
    try:
        accounts_df = _load_accounts_for_admin()
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] bulk: account list load failed: {exc}", file=sys.stderr)
        st.error("Gagal memuat daftar akun. Silakan coba lagi.")
        return
    if accounts_df.empty:
        st.info("Belum ada akun distributor.")
        return

    accounts = accounts_df.to_dict("records")
    active = [a for a in accounts if bool(a["is_active"])]
    st.caption(f"{len(active)} akun aktif dari {len(accounts)} total. "
               "Operasi ini hanya menyentuh kolom deadline.")

    target = st.radio(
        "Target",
        ["Semua Akun Aktif", "Pilih Distributor", "Per Region"],
        horizontal=True, key="bulk_target_mode")

    if target == "Semua Akun Aktif":
        codes = [a["distributor_code"] for a in active]
        st.info(f"Target: **seluruh {len(codes)} akun aktif**.")
    elif target == "Pilih Distributor":
        labels = {
            f"{a['distributor_code']} - "
            f"{a['distributor_name'] or DIST_NAME_BY_CODE.get(a['distributor_code'], '')}":
            a["distributor_code"]
            for a in sorted(active, key=lambda r: r["distributor_code"])}
        c1, c2 = st.columns(2)
        if c1.button("Pilih semua yang aktif", key="bulk_select_all",
                     use_container_width=True):
            st.session_state["bulk_pick_codes"] = list(labels.keys())
            st.rerun()
        if c2.button("Kosongkan pilihan", key="bulk_clear",
                     use_container_width=True):
            st.session_state["bulk_pick_codes"] = []
            st.rerun()
        picked = st.multiselect(
            "Distributor (ketik untuk mencari)", list(labels.keys()),
            key="bulk_pick_codes")
        codes = [labels[x] for x in picked]
    else:
        # region_g2g is the org grouping the whole app already uses
        # (dist_df.region). Nothing new is invented here.
        by_region = {}
        for a in active:
            region = str(DIST_REGION_BY_CODE.get(a["distributor_code"], "")).strip()
            by_region.setdefault(region or "(tanpa region)", []).append(
                a["distributor_code"])
        chosen = st.multiselect(
            "Region", sorted(by_region), key="bulk_pick_regions",
            format_func=lambda r: f"{r} ({len(by_region[r])} akun)")
        codes = [c for r in chosen for c in by_region[r]]

    col_d, col_r = st.columns([1, 2])
    new_deadline = col_d.date_input(
        "Deadline Baru *", value=None, key="bulk_new_deadline",
        help="Wajib dipilih. Tidak ada nilai default.")
    reason = col_r.text_input(
        "Alasan / Catatan (opsional)", key="bulk_reason",
        placeholder="mis. Perpanjangan periode input PJP September")

    plan = pjp_auth.plan_bulk_deadline(accounts, codes, new_deadline)
    st.markdown("---")
    st.markdown("#### Pratinjau")
    if not plan.ok:
        st.info(plan.message)
        return

    m1, m2, m3 = st.columns(3)
    m1.metric("Akun terdampak", plan.affected)
    m2.metric("Akan berubah", len(plan.changing))
    m3.metric("Sudah sesuai", len(plan.unchanged))

    st.markdown("**Deadline saat ini:**")
    st.dataframe(
        pd.DataFrame([{"Deadline Saat Ini": d, "Jumlah Akun": n}
                      for d, n in plan.current_distribution]),
        use_container_width=True, hide_index=True)
    st.markdown(f"**Deadline baru:** `{plan.deadline.isoformat()}`")
    if plan.skipped_inactive:
        st.warning(f"{len(plan.skipped_inactive)} akun nonaktif dilewati: "
                   f"{', '.join(plan.skipped_inactive[:8])}"
                   f"{'...' if len(plan.skipped_inactive) > 8 else ''}")

    if plan.is_noop:
        st.success(f"Tidak ada perubahan - {len(plan.unchanged)} akun sudah "
                   f"memiliki deadline **{plan.deadline.isoformat()}**.")
        return

    with st.expander(f"Lihat {len(plan.changing)} akun yang akan berubah"):
        st.dataframe(pd.DataFrame({"Distributor": list(plan.changing)}),
                     use_container_width=True, hide_index=True)

    st.markdown("---")
    confirmed = st.checkbox(
        f"Saya memahami ini akan mengubah deadline {len(plan.changing)} akun "
        f"menjadi {plan.deadline.isoformat()}.",
        key="bulk_confirm")
    if not st.button("Jalankan Update Deadline", type="primary",
                     disabled=not confirmed, key="bulk_execute"):
        return

    # Re-checked at submit, not merely by the tab being visible.
    if not require_admin():
        return
    _execute_bulk_deadline(plan, reason)


def _execute_bulk_deadline(plan, reason):
    """Write, then verify against BigQuery before claiming success."""
    codes = list(plan.changing)
    try:
        credentials, project_id, dataset = _account_ctx()
        before = pjp_accounts.load_accounts_snapshot(credentials, project_id,
                                                     codes, dataset)
        with st.spinner(f"Memperbarui {len(codes)} akun..."):
            affected = pjp_accounts.bulk_set_deadline(
                credentials, project_id, codes, plan.deadline,
                _current_admin(), dataset)
        after = pjp_accounts.load_accounts_snapshot(credentials, project_id,
                                                    codes, dataset)
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] bulk deadline failed: {exc}", file=sys.stderr)
        st.error("Gagal memperbarui deadline. Tidak ada yang dilaporkan "
                 "berhasil - silakan periksa dan coba lagi.")
        return

    ok, problems = pjp_auth.verify_bulk_result(before, after, plan.deadline, codes)
    if not ok or affected != len(codes):
        print(f"[pjp-admin] bulk verification failed: affected={affected} "
              f"expected={len(codes)} problems={problems[:5]}", file=sys.stderr)
        st.error(f"Update TIDAK dapat dipastikan berhasil. {affected} dari "
                 f"{len(codes)} baris dilaporkan berubah. Jangan anggap selesai "
                 "- periksa Daftar Akun dan hubungi tim data.")
        _refresh_accounts()
        return

    # Audit only what actually changed - a no-op account gets no row.
    note = f"; reason: {str(reason).strip()}" if str(reason or "").strip() else ""
    try:
        pjp_accounts.bulk_write_audit(
            credentials, project_id,
            [(code, pjp_accounts.ACTION_CHANGE_DEADLINE,
              f"input_deadline: "
              f"{pjp_auth.coerce_date(before[code]['input_deadline'])} -> "
              f"{plan.deadline}; bulk_action: true; batch_size: {len(codes)}{note}")
             for code in codes],
            _current_admin(), dataset)
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] bulk audit write failed: {exc}", file=sys.stderr)
        st.warning("Deadline diperbarui, tetapi pencatatan audit gagal. "
                   "Laporkan ke tim data.")

    _refresh_accounts()
    st.success(
        f"{len(codes)} akun diperbarui ke {plan.deadline.isoformat()} dan "
        f"terverifikasi di database"
        + (f" ({len(plan.unchanged)} sudah sesuai, dilewati)."
           if plan.unchanged else "."))
    st.rerun()


def _render_audit_log():
    if not require_admin():
        return
    try:
        credentials, project_id, dataset = _account_ctx()
        audit_df = pjp_accounts.load_audit(credentials, project_id,
                                           limit=300, dataset=dataset)
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] audit load failed: {exc}", file=sys.stderr)
        st.error("Gagal memuat jejak audit.")
        return
    if audit_df.empty:
        st.info("Belum ada aktivitas tercatat.")
        return
    st.caption("300 aktivitas terakhir. Tidak pernah memuat password "
               "maupun hash.")
    st.dataframe(audit_df, use_container_width=True, hide_index=True)


# ─── Admin: move a salesman to another distributor, keeping the ID ────────────


def _transfer_destinations() -> dict:
    """{CODE: {name, region, asm}} for every Active distributor — the only valid
    destinations (same source as the login list and `_build_salesman_data`)."""
    return {
        str(r["distributor_code"]).strip().upper(): {
            "name": r["distributor_name"], "region": r["region"], "asm": r["asm"]}
        for _, r in dist_df.iterrows()
    }


def _render_transfer_salesman():
    """Move an ACTIVE salesman to another distributor KEEPING the salesman_id.

    Admin-only on purpose. A distributor account is scoped to its own code, and a
    transfer reads and writes TWO distributors; offering it to a distributor user
    would let one branch take over another branch's active salesman.

    The ID is the salesman's identity, not the distributor's (see
    salesman_transfer.py). Nothing here generates an ID, deletes a row or touches
    PJP: the old mapping row is deactivated and kept as history, a new active row is
    written for the destination, and the HR snapshot is copied — all in one
    BigQuery transaction.
    """
    if not require_admin():
        return
    st.caption(
        "Pindahkan salesman aktif ke distributor lain **dengan mempertahankan Salesman ID**. "
        "Baris mapping lama dinonaktifkan (tidak dihapus) sehingga riwayat tetap ada; PJP yang "
        "sudah tersimpan tidak diubah. Untuk salesman yang benar-benar baru, gunakan "
        "**Tambah Salesman Baru** di akun distributor. Hanya salesman **aktif** yang bisa "
        "dipindahkan: bila ID-nya nonaktif, minta distributor asal menekan **♻️ Aktifkan** dulu. "
        "Mengganti pemegang ID dengan orang baru di distributor yang sama = **🔄 Ganti** "
        "(akun distributor), bukan pemindahan.")

    try:
        roster = load_all_salesman_mapping()
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] salesman roster load failed: {exc}", file=sys.stderr)
        st.error("Gagal memuat daftar salesman aktif. Silakan coba lagi.")
        return
    if roster.empty:
        st.info("Belum ada salesman aktif.")
        return

    query = st.text_input("🔍 Cari salesman (ID atau nama)", key="transfer_search",
                          placeholder="mis. MIXDST358003 atau ANDI").strip().upper()
    if not query:
        st.info("Ketik ID atau nama salesman untuk mencari.")
        return
    hits = roster[
        roster["salesman_id"].str.upper().str.contains(query, regex=False)
        | roster["salesman"].str.upper().str.contains(query, regex=False)
    ].head(50)
    if hits.empty:
        st.warning("Tidak ada salesman aktif yang cocok.")
        return

    labels = {
        r.salesman_id: f"{r.salesman_id} — {r.salesman} ({r.distributor_code} · {r.salesman_type})"
        for r in hits.itertuples()
    }
    sid = st.selectbox("Salesman", list(labels), format_func=labels.get,
                       key="transfer_pick")
    src_code = str(hits.loc[hits["salesman_id"] == sid, "distributor_code"].iloc[0]).strip().upper()

    destinations = _transfer_destinations()
    dest_codes = sorted((c for c in destinations if c != src_code),
                        key=lambda c: str(destinations[c]["name"]))
    NONE = "— Pilih distributor tujuan —"
    to_code = st.selectbox(
        "Distributor tujuan", [NONE] + dest_codes,
        format_func=lambda c: c if c == NONE else f"{c} — {destinations[c]['name']}",
        key="transfer_dest")
    if to_code == NONE:
        return

    # Everything below is read fresh — the cached roster above only fills the picker.
    try:
        credentials, project_id = get_credentials()
        client = bigquery.Client(credentials=credentials, project=project_id)
        rows, hr_row = salesman_transfer.load_plan_inputs(
            client, MAPPING_TABLE, SALESMAN_TABLE, sid, to_code)
        plan = salesman_transfer.plan_transfer(sid, to_code, rows, hr_row, destinations)
    except salesman_transfer.TransferError as err:
        st.error(err.message)
        return
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] transfer review failed for {sid}: {exc}", file=sys.stderr)
        st.error("Gagal memuat data untuk pemindahan. Tidak ada data yang diubah.")
        return

    st.markdown("#### Tinjau pemindahan")
    col_from, col_to = st.columns(2)
    col_from.markdown(f"**Dari (akan dinonaktifkan)**\n\n`{plan.from_distributor}`")
    col_to.markdown(
        f"**Ke (akan aktif)**\n\n`{plan.to_distributor}` — {plan.to_distributor_name}")
    st.info(
        f"Salesman ID tetap **`{plan.salesman_id}`** ({plan.salesman_name} · tipe "
        f"{plan.salesman_type}). Tidak ada ID baru yang dibuat; awalan ID tidak perlu "
        "sama dengan distributor tujuan.")
    try:
        pjp_n = salesman_transfer.count_pjp_rows(
            client, PJP_TABLE, plan.salesman_id, plan.from_distributor,
            datetime.now().strftime("%Y-%m"))
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp-admin] pjp count failed for {sid}: {exc}", file=sys.stderr)
        pjp_n = None
    if pjp_n:
        st.warning(
            f"Ada **{pjp_n} baris PJP bulan ini** untuk `{plan.salesman_id}` di "
            f"{plan.from_distributor}. Baris itu **tidak dipindahkan** dan tetap menjadi "
            f"riwayat {plan.from_distributor}; PJP untuk {plan.to_distributor} harus "
            "diunggah oleh distributor tujuan.")
    elif pjp_n is None:
        st.caption("Jumlah PJP bulan ini di distributor asal tidak dapat dihitung.")

    suffix = f"{plan.salesman_id}_{plan.to_distributor}"
    with st.form("form_transfer_salesman"):
        st.markdown("**SPV di distributor tujuan** — terisi dari data lama; "
                    "kosongkan SPV External / Internal 2 untuk memakai nilai lama.")
        c1, c2, c3 = st.columns(3)
        spv_int = c1.text_input("Nama SPV Internal *",
                                value=plan.spv["nama_spv_internal"] or "",
                                key=f"transfer_spv_int_{suffix}")
        spv_ext = c2.text_input("Nama SPV External",
                                value=plan.spv["nama_spv_external"] or "",
                                key=f"transfer_spv_ext_{suffix}")
        spv_int2 = c3.text_input("Nama SPV Internal 2",
                                 value=plan.spv["nama_spv_internal_2"] or "",
                                 key=f"transfer_spv_int2_{suffix}")
        confirmed = st.checkbox(
            f"Saya konfirmasi memindahkan `{plan.salesman_id}` dari "
            f"{plan.from_distributor} ke {plan.to_distributor}.",
            key=f"transfer_confirm_{suffix}")
        submitted = st.form_submit_button("🔀 Pindahkan Salesman", type="primary")

    if not submitted:
        return
    if not confirmed:
        st.error("Centang konfirmasi terlebih dahulu.")
        return
    if not require_admin():
        return
    try:
        final = salesman_transfer.plan_transfer(
            sid, to_code, rows, hr_row, destinations,
            spv_overrides={"nama_spv_internal": spv_int, "nama_spv_external": spv_ext,
                           "nama_spv_internal_2": spv_int2})
    except salesman_transfer.TransferError as err:
        st.error(err.message)
        return

    with st.spinner("Memindahkan salesman..."):
        ok, msg = salesman_transfer.execute_transfer(
            client, final, MAPPING_TABLE, SALESMAN_TABLE)
    if not ok:
        st.error(msg)
        return

    note = (f"{final.salesman_id} {final.salesman_name}: "
            f"{final.from_distributor} -> {final.to_distributor}")
    _audit(final.from_distributor, pjp_accounts.ACTION_TRANSFER_SALESMAN_OUT, note)
    _audit(final.to_distributor, pjp_accounts.ACTION_TRANSFER_SALESMAN_IN, note)
    st.cache_data.clear()
    st.success(
        f"✅ **{final.salesman_name}** dipindahkan ke **{final.to_distributor}** dengan "
        f"Salesman ID tetap **`{final.salesman_id}`**.")
    if msg:
        st.info(msg)
    st.caption("Sesi distributor yang sedang terbuka perlu menekan 🔄 Refresh atau login ulang "
               "untuk melihat perubahan.")


# ─── Distributor: reactivate / replace a salesman, KEEPING the ID ──────────────
# Pure rules and the atomic BigQuery writes live in salesman_lifecycle.py. These two
# panels only collect input, show the review and call it. Neither generates an ID,
# deletes a row or touches PJP. Both are guarded by assert_distributor_write_access
# AND by salesman_lifecycle's own ownership check against a fresh read: a distributor
# can only act on an ID that is registered to its own code.


def _distributor_actor(dist_code) -> str:
    return f"distributor:{pjp_auth.norm_code(dist_code)}"


def _pjp_rows_this_month(client, plan) -> int | None:
    """PJP rows of the ID this month (None = could not be counted). Shown to the user,
    never changed."""
    try:
        return salesman_transfer.count_pjp_rows(
            client, PJP_TABLE, plan.salesman_id, plan.distributor,
            datetime.now().strftime("%Y-%m"))
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp] pjp count failed for {plan.salesman_id}: {exc}", file=sys.stderr)
        return None


def _render_reactivate_panel(row, dist_code):
    """♻️ Aktifkan Kembali: switch a deactivated salesman back on, same Salesman ID."""
    sal_id = str(row["salesman_id"]).strip()
    with st.container(border=True):
        st.markdown(f"#### ♻️ Aktifkan Kembali — `{sal_id}`")
        try:
            credentials, project_id = get_credentials()
            client = bigquery.Client(credentials=credentials, project=project_id)
            plan = salesman_lifecycle.load_reactivation_plan(
                client, MAPPING_TABLE, SALESMAN_TABLE, sal_id, dist_code)
        except salesman_lifecycle.LifecycleError as err:
            st.error(err.message)
            return
        except Exception as exc:  # noqa: BLE001
            print(f"[pjp] reactivation review failed for {sal_id}: {exc}", file=sys.stderr)
            st.error("Gagal memuat data untuk pengaktifan. Tidak ada data yang diubah.")
            return

        st.info(
            f"**{plan.salesman_name}** akan diaktifkan kembali dengan Salesman ID yang sama, "
            f"**`{plan.salesman_id}`** (tipe {plan.salesman_type} · {plan.distributor}). "
            "**Tidak ada ID baru.** Nama, tipe, dan distributor mengikuti data lama; PJP yang "
            "sudah tersimpan tidak diubah.")
        for warning in plan.warnings:
            st.warning(warning)
        pjp_n = _pjp_rows_this_month(client, plan)
        if pjp_n:
            st.caption(f"Ada {pjp_n} baris PJP bulan ini untuk ID ini; tetap seperti adanya.")
        st.caption("Setelah aktif, ID ini langsung muncul di dropdown template PJP dan lolos "
                   "validasi upload untuk distributor ini.")

        confirmed = st.checkbox(
            f"Saya konfirmasi mengaktifkan kembali `{plan.salesman_id}` ({plan.salesman_name}).",
            key=f"confirm_react_{sal_id}")
        if not st.button("♻️ Aktifkan Kembali", key=f"do_react_{sal_id}", type="primary",
                         disabled=not confirmed):
            return
        if not assert_distributor_write_access(dist_code):
            st.stop()
        with st.spinner("Mengaktifkan salesman..."):
            ok, msg = salesman_lifecycle.execute_reactivation(client, plan, MAPPING_TABLE)
        if not ok:
            st.error(msg)
            return
        _audit(dist_code, pjp_accounts.ACTION_REACTIVATE_SALESMAN,
               f"{plan.salesman_id} {plan.salesman_name}: aktif kembali (ID tetap)",
               actor=_distributor_actor(dist_code))
        _invalidate_salesman_caches()
        _flash("success",
               f"✅ **{plan.salesman_name}** aktif kembali dengan Salesman ID yang sama, "
               f"**`{plan.salesman_id}`**. Tidak ada ID baru; ID ini kini ada di daftar aktif, "
               "dropdown template PJP, dan validasi upload." + (f"\n\n{msg}" if msg else ""))
        st.rerun()


# fields dict key (see _render_salesman_form_fields) -> suffix of that widget's session key.
# Streamlit drops the state of a widget that is not drawn, so the replace form's values are
# parked in the pending review and put back when the user goes back to edit them.
_REPLACE_FIELD_KEYS = {
    "nama": "nama", "spv_ext": "spv_ext", "spv_int": "spv_int", "spv_int2": "spv_int2",
    "status_sal": "status", "outlet_cov": "outlet", "gaji": "gaji", "tunjangan": "tunj",
    "tgl_lahir": "lahir", "gender": "gender", "pendidikan": "pendidikan",
    "pengalaman": "exp", "principal": "principal", "no_hp": "hp", "tgl_join": "join",
}


def _render_replace_panel(row, dist_code, dist_name):
    """🔄 Ganti: a NEW person takes over an existing Salesman ID (the holder resigned).

    Two steps so the user sees exactly what will happen before anything is written:
    the form builds a plan from a fresh read (which also refuses an unsafe replacement),
    and only the review screen's confirm button writes.
    """
    sal_id = str(row["salesman_id"]).strip()
    pending_key = f"replace_pending_{sal_id}"
    pending = st.session_state.get(pending_key)
    holder_active = bool(row.get("is_active"))
    holder = row.get("salesman") if not pd.isna(row.get("salesman")) else row.get("nama_salesman")

    with st.container(border=True):
        st.markdown(f"#### 🔄 Ganti Salesman — `{sal_id}`")
        if pending is None:
            st.info(
                f"Memberikan Salesman ID **`{sal_id}`** kepada **orang baru** (mis. pemegang lama "
                f"**{holder}** resign). **ID tidak berubah dan tidak ada ID baru**: mapping lama "
                f"{'dinonaktifkan dan disimpan sebagai riwayat' if holder_active else 'tetap nonaktif sebagai riwayat'}, "
                "lalu mapping baru atas nama pengganti diaktifkan dengan ID yang sama. PJP yang "
                "sudah tersimpan tidak dihapus dan tidak dipindahkan.\n\n"
                "Orang yang **sama** kembali bekerja? Gunakan ♻️ **Aktifkan Kembali**, bukan Ganti.")
            with st.form(f"form_replace_{sal_id}"):
                st.markdown("**Data Salesman Pengganti**")
                fields_r = _render_salesman_form_fields(f"rep_{sal_id}")
                submitted = st.form_submit_button("🔍 Tinjau Penggantian", type="primary")
            if not submitted:
                return
            errs = _validate_salesman_fields(fields_r)
            if errs:
                for e in errs:
                    st.error(e)
                return
            try:
                credentials, project_id = get_credentials()
                client = bigquery.Client(credentials=credentials, project=project_id)
                plan = salesman_lifecycle.load_replacement_plan(
                    client, MAPPING_TABLE, sal_id, dist_code, fields_r["nama"])
            except salesman_lifecycle.LifecycleError as err:
                st.error(err.message)
                return
            except Exception as exc:  # noqa: BLE001
                print(f"[pjp] replacement review failed for {sal_id}: {exc}", file=sys.stderr)
                st.error("Gagal memuat data untuk penggantian. Tidak ada data yang diubah.")
                return
            st.session_state[pending_key] = {
                "plan": plan,
                "fields": dict(fields_r),
                "sal_data": _build_salesman_data(fields_r, dist_df, dist_code, dist_name),
            }
            st.rerun()
            return

        plan, sal_data = pending["plan"], pending["sal_data"]
        st.markdown("##### Tinjau penggantian")
        col_old, col_new = st.columns(2)
        col_old.markdown(
            f"**Pemegang ID sekarang**\n\n{plan.old_name}\n\n"
            f"_{'aktif → akan dinonaktifkan' if plan.was_active else 'sudah nonaktif'}_")
        col_new.markdown(f"**Pemegang ID baru**\n\n{plan.new_name}\n\n_akan aktif_")
        st.info(
            f"Salesman ID tetap **`{plan.salesman_id}`** (tipe {plan.salesman_type} · "
            f"{plan.distributor}). Tidak ada ID baru yang dibuat.")
        for warning in plan.warnings:
            st.warning(warning)
        try:
            credentials, project_id = get_credentials()
            client = bigquery.Client(credentials=credentials, project=project_id)
        except Exception as exc:  # noqa: BLE001
            print(f"[pjp] replacement client failed for {sal_id}: {exc}", file=sys.stderr)
            st.error("Gagal terhubung ke database. Tidak ada data yang diubah.")
            return
        pjp_n = _pjp_rows_this_month(client, plan)
        if pjp_n:
            st.warning(
                f"Ada **{pjp_n} baris PJP bulan ini** untuk `{plan.salesman_id}` atas nama "
                f"{plan.old_name}. Baris itu **tidak dihapus dan tidak dipindahkan** (tetap menjadi "
                "riwayat). Untuk memakainya bagi pengganti, unggah PJP baru lewat Update PJP "
                "dengan scope **Distributor**.")
        st.caption("PJP bulan-bulan sebelumnya tidak pernah diubah oleh penggantian ini.")

        confirmed = st.checkbox(
            f"Saya konfirmasi: `{plan.salesman_id}` dipegang **{plan.new_name}** "
            f"menggantikan {plan.old_name}.", key=f"confirm_rep_{sal_id}")
        c_save, c_back = st.columns(2)
        if c_back.button("↩️ Ubah data", key=f"back_rep_{sal_id}", use_container_width=True):
            for field, suffix in _REPLACE_FIELD_KEYS.items():
                if field in pending.get("fields", {}):
                    st.session_state[f"rep_{sal_id}_{suffix}"] = pending["fields"][field]
            st.session_state.pop(pending_key, None)
            st.rerun()
        if not c_save.button("✅ Simpan Penggantian", key=f"do_rep_{sal_id}", type="primary",
                             disabled=not confirmed, use_container_width=True):
            return
        if not assert_distributor_write_access(dist_code):
            st.stop()
        with st.spinner("Menyimpan penggantian..."):
            ok, msg = salesman_lifecycle.replace_with_new_person(
                client, plan, lambda: insert_salesman_record(sal_data), MAPPING_TABLE)
        if not ok:
            st.error(msg)
            return
        _audit(dist_code, pjp_accounts.ACTION_REPLACE_SALESMAN,
               f"{plan.salesman_id}: {plan.old_name} -> {plan.new_name} (ID tetap)",
               actor=_distributor_actor(dist_code))
        st.session_state.pop(pending_key, None)
        _invalidate_salesman_caches()
        _flash("success",
               f"✅ Salesman ID **`{plan.salesman_id}`** kini dipegang **{plan.new_name}** "
               f"(sebelumnya {plan.old_name}). Tidak ada ID baru; PJP yang tersimpan tidak diubah."
               + (f"\n\n{msg}" if msg else ""))
        st.rerun()


def render_admin_dashboard():
    with st.sidebar:
        st.title("🔐 Admin")
        st.markdown("---")
        st.success(f"Login sebagai **{_current_admin()}**")
        if st.button("🚪 Logout", use_container_width=True,
                     key="admin_logout"):
            pjp_auth.clear_session(st.session_state)
            st.rerun()
        st.markdown("---")
        st.caption("Salesman & PJP Template Manager · G2G")

    st.title("🔐 Admin Dashboard")
    st.markdown("### 🏢 Distributor Account Management")
    st.caption("Kelola akun, password, status, dan deadline input per "
               "distributor. Perubahan langsung berlaku pada percobaan "
               "login dan penulisan data berikutnya.")

    (tab_list, tab_add, tab_edit, tab_bulk, tab_status, tab_transfer,
     tab_audit) = st.tabs([
        "📋 Daftar Akun", "➕ Tambah Distributor", "✏️ Edit Akun",
        "🗓️ Setting Deadline", "🔁 Aktif/Nonaktif", "🔀 Pindah Salesman",
        "🧾 Audit",
    ])
    with tab_list:
        _render_account_list()
    with tab_add:
        _render_add_account()
    with tab_edit:
        _render_edit_account()
    with tab_bulk:
        _render_bulk_deadline()
    with tab_status:
        _render_deactivate_account()
    with tab_transfer:
        _render_transfer_salesman()
    with tab_audit:
        _render_audit_log()


# ══════════════════════════════════════════════════════════════════════════════
# ROUTING — nothing below this point runs for an unauthenticated visitor
# ══════════════════════════════════════════════════════════════════════════════

_role = pjp_auth.current_role(st.session_state)

if _role is None:
    render_login_page()
    st.stop()

if _role == pjp_auth.ROLE_ADMIN:
    render_admin_dashboard()
    st.stop()

# ─── Distributor session ──────────────────────────────────────────────────────
# The authenticated code is the scope. There is no distributor selector for a
# distributor user: the old sidebar dropdown let a logged-in DST171 switch to
# DST157 and keep working, because authorization was a per-code session flag.

selected_dist_code = pjp_auth.session_distributor_code(st.session_state)

with st.sidebar:
    st.title("📋 G2G Template Manager")
    st.markdown("---")
    st.markdown("**🏢 Distributor**")
    st.success(f"**{st.session_state.get('authenticated_distributor_name', '')}**"
               f"\n\n`{selected_dist_code}`")
    if st.button("🚪 Logout", use_container_width=True, key="dist_logout"):
        pjp_auth.clear_session(st.session_state)
        for _key in ("salesman_df", "_cached_dist", "pjp_salesman_df",
                     "_pjp_cached_dist",
                     "_pjp_path", "_pjp_pending_plan"):   # a logout ends the PJP path
            st.session_state.pop(_key, None)
        st.rerun()
    st.markdown("---")

# Re-checked on every rerun, against a fresh row — an account disabled or a
# deadline pulled in mid-session takes effect on the next interaction, not at
# the next login.
_account = _fetch_account_for_gate(selected_dist_code)
_access = pjp_auth.validate_distributor_access(
    _account, selected_dist_code, selected_dist_code, datetime.now().date())
if not _access.ok:
    _render_access_denied(_access)
    st.stop()

if selected_dist_code not in DIST_NAME_BY_CODE:
    # Has an account, but is no longer Active in master_distributor. The old
    # app expressed this by simply not listing the distributor; make it explicit
    # rather than crashing on an empty .iloc[0] lookup below.
    _render_locked("🔒", "Distributor Tidak Aktif",
                   "Distributor ini tidak lagi terdaftar aktif pada master data.",
                   "Silakan hubungi administrator.")
    st.stop()

selected_dist_name = DIST_NAME_BY_CODE[selected_dist_code]
selected_dist_asm = dist_df.loc[
    dist_df["distributor_code"] == selected_dist_code, "asm"
].iloc[0]
selected_dist_region = dist_df.loc[
    dist_df["distributor_code"] == selected_dist_code, "region"
].iloc[0]

# ─── Deadline banner ──────────────────────────────────────────────────────────

_days_left = pjp_auth.days_remaining(_access.deadline, datetime.now().date())
_deadline_text = (pjp_auth.coerce_date(_access.deadline).strftime("%d %B %Y")
                  if _access.deadline else "-")
with st.sidebar:
    if _days_left is not None and _days_left <= pjp_auth.EXPIRY_WARNING_DAYS:
        st.warning(f"⏳ Batas input: **{_deadline_text}**\n\n"
                   f"Sisa **{_days_left} hari**.")
    else:
        st.info(f"📅 Batas input: **{_deadline_text}**")

# ══════════════════════════════════════════════════════════════════════════════
# NAVIGATION
# ══════════════════════════════════════════════════════════════════════════════

PAGES = {
    "👥 Kelola Salesman": "salesman",
    "🗓️ Update PJP": "pjp_template",
}

with st.sidebar:
    selected_page = st.radio(
        "Navigasi",
        list(PAGES.keys()),
        label_visibility="collapsed",
    )
    st.markdown("---")
    st.caption("Salesman & PJP Template Manager · G2G")

# ─── Load shared data ─────────────────────────────────────────────────────────

try:
    store_df = load_store_data()
    distributor_map, asm_options, region_options = build_lookup_tables(dist_df)
except Exception as e:
    st.error(f"Gagal memuat data dari Database: {e}")
    st.stop()

# ─── Load salesman data globally (shared across ALL pages) ────────────────────
# This is the "Kelola Salesman" roster (joined with gt_master_salesman for
# extra display fields like no_hp / status_salesman), used by the "Kelola
# Salesman" page and as the scope-selection dropdown in "Update PJP".

if (
    "salesman_df" not in st.session_state
    or st.session_state.get("_cached_dist") != selected_dist_code
):
    with st.spinner("Memuat daftar salesman..."):
        st.session_state.salesman_df = get_salesman_list(selected_dist_code)
        st.session_state._cached_dist = selected_dist_code

# ─── Load ACTIVE salesman-mapping roster for the new PJP flow ─────────────────
# This is the source-of-truth roster (gt_salesman_mapping, is_active=TRUE)
# used to VALIDATE uploaded PJP files (salesman_id must exist & be active &
# belong to selected_dist_code). It is distributor-scoped on purpose,
# because it drives ownership enforcement — it is NOT used anymore to build
# the Excel template's Salesman ID dropdown (that now uses
# pjp_salesman_all_df, loaded below).

if (
    "pjp_salesman_df" not in st.session_state
    or st.session_state.get("_pjp_cached_dist") != selected_dist_code
):
    with st.spinner("Memuat daftar Salesman ID aktif..."):
        st.session_state.pjp_salesman_df = load_salesman_mapping(selected_dist_code)
        st.session_state._pjp_cached_dist = selected_dist_code

# ─── Load FULL (all-distributor) active salesman roster for Excel dropdown ────
# Not distributor-scoped — this is what populates the Salesman ID dropdown
# in the downloaded Excel template, so users can search/select any active
# salesman from any distributor. Distributor ownership is still enforced
# at upload time using pjp_salesman_df (above), not this dataset.

if "pjp_salesman_all_df" not in st.session_state:
    with st.spinner("Memuat seluruh Salesman ID aktif..."):
        st.session_state.pjp_salesman_all_df = load_all_salesman_mapping()


# ══════════════════════════════════════════════════════════════════════════════
# UPDATE PJP — the Streamlit side of pjp_period.py
# ══════════════════════════════════════════════════════════════════════════════
# Everything that can be decided without a screen (periods, baseline rows, scope rules,
# change counts, the atomic replace) lives in pjp_period.py and is unit-tested there.
# What follows is the glue: cached reads, the template download, the preview, the
# confirmation dialog and the guarded write.

_PJP_DONE_WINDOW_SECONDS = 120   # an identical update that was just saved is refused for this long
_PJP_XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _pjp_bq_client():
    credentials, project_id = get_credentials()
    return bigquery.Client(credentials=credentials, project=project_id)


@st.cache_data(ttl=120, show_spinner=False)
def load_pjp_snapshot(distributor_code: str, snapshot_month: str, salesman_name: str = None):
    """One month of one scope from the PJP table (the source of the baseline / of the copy).

    Raises when BigQuery cannot be read. st.cache_data never stores an exception, so a failed
    read is retried on the next run and is never mistaken for "no data for that month".
    """
    return pjp_period.fetch_snapshot(
        _pjp_bq_client(), PJP_TABLE, snapshot_month, distributor_code, salesman_name
    )


@st.cache_data(show_spinner="Menyiapkan template Excel...", max_entries=40)
def _cached_baseline_excel(
    _salesman_df, _store_df, _baseline_df, cache_key,
    dist_code, dist_name, dist_asm, dist_region,
    highlight_store_codes=(), spare_rows=None,
):
    """Template bytes. `cache_key` stands in for the underscore-prefixed frames (Streamlit does
    not hash those): it must change whenever the baseline rows or the dropdown sources do."""
    return create_pjp_excel(
        _baseline_df, _salesman_df, _store_df, dist_code, dist_name, dist_asm, dist_region,
        highlight_store_codes, spare_rows,
    ).getvalue()


_PJP_STORE_TABLE = "skintific-data-warehouse.gt_schema.master_store_database_basis"
#: empty rows offered under the stores in the NOO-only template (the sheet is protected, so
#: rows cannot be inserted; one store may need a row for more than one salesman)
_PJP_NOO_SPARE_ROWS = 200


@st.cache_data(ttl=300, show_spinner="Memeriksa toko NOO...")
def load_pjp_noo_stores(distributor_code: str, target_month: str):
    """New Active stores of the distributor that no month before `target_month` visits.

    Raises when BigQuery cannot be read: "could not check" must never look like "none".
    """
    return pjp_period.fetch_noo_stores(
        _pjp_bq_client(), PJP_TABLE, _PJP_STORE_TABLE, distributor_code, target_month
    )


def _pjp_noo_candidates(dist_code, target_month):
    """(NOO stores this app can map, how many it cannot). Raises when they cannot be read."""
    global store_df
    found = load_pjp_noo_stores(dist_code, target_month)
    usable, unusable = pjp_period.split_usable(found, store_df, dist_code)
    if len(unusable):
        # Most likely added to the master after this process cached it: without a reload an
        # upload would answer "tidak ditemukan di master store". Reload once per set of codes.
        stamp = pjp_period.signature_of(*unusable["store_code"])
        if st.session_state.get("_pjp_store_reloaded_for") != stamp:
            st.session_state["_pjp_store_reloaded_for"] = stamp
            load_store_master.clear()
            store_df = load_store_master()
            usable, unusable = pjp_period.split_usable(found, store_df, dist_code)
    return usable, len(unusable)


def _pjp_noo_state(target_month):
    """(pjp_period.NooState, None) or (None, user-facing reason)."""
    try:
        stores, unmappable = _pjp_noo_candidates(selected_dist_code, target_month)
        # what the current month already holds: those mappings must be carried, not lost
        target_rows = load_pjp_snapshot(selected_dist_code, target_month, None) if len(stores) else None
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp] checking NOO stores failed: {exc}", file=sys.stderr)
        return None, ("Gagal memeriksa toko NOO dari Database. "
                      "Muat ulang halaman atau coba lagi sebentar lagi.")
    return pjp_period.noo_state(stores, target_rows, unmappable), None


def _pjp_noo_rule(target_month) -> str:
    return (f"toko Active distributor ini yang masuk master sejak "
            f"**{pjp_period.noo_since(target_month):%d-%m-%Y}** dan belum pernah ada di PJP bulan mana pun "
            f"sebelum {pjp_period.month_label(target_month)}")


def _pjp_render_noo_list(stores):
    with st.expander(f"📋 Daftar toko NOO ({len(stores):,})", expanded=len(stores) <= 15):
        st.dataframe(pjp_period.noo_table(stores), use_container_width=True, hide_index=True)


def _pjp_noo_unmappable_note(noo):
    if noo.unmappable:
        st.caption(f"{noo.unmappable:,} toko baru tidak diikutkan karena data master tokonya belum lengkap "
                   "(misalnya nama toko kosong). Hubungi tim data.")


def _pjp_roster_stamp(roster) -> str:
    if roster is None or roster.empty:
        return "empty"
    return pjp_period.signature_of(
        len(roster), pjp_period.df_digest(roster, ["salesman_id", "distributor_code"])
    )


def _pjp_store_stamp(stores) -> str:
    # The store master is large; its size and first/last code are enough to notice a reload.
    if stores is None or stores.empty:
        return "empty"
    codes = stores["store_code"]
    return pjp_period.signature_of(len(stores), codes.iloc[0], codes.iloc[-1])


def _pjp_cached(slot, signature, build):
    """Compute once per `signature` and keep it in the session. Streamlit re-runs the whole page
    on every filter click, and parsing + validating a file is the slow part."""
    held = st.session_state.get(slot)
    if held is not None and held[0] == signature:
        return held[1]
    value = build()
    st.session_state[slot] = (signature, value)
    return value


def _pjp_clean_rows(df):
    """Drop template rows with no Kode Toko (the 30,000 pre-formatted blank lines)."""
    key = "kode_toko" if "kode_toko" in df.columns else "Kode Toko"
    keep = df[key].notna() & (df[key].astype(str).str.strip() != "")
    return df[keep].reset_index(drop=True)


def _pjp_parse_upload(data, roster, target_month):
    """Uploaded workbook -> (parsed frame, None) or (None, reason)."""
    try:
        workbook = pd.ExcelFile(BytesIO(data))
    except Exception as exc:  # noqa: BLE001
        return None, f"Gagal membaca file: {exc}"
    if "PJP Template" not in workbook.sheet_names:
        return None, "Sheet 'PJP Template' tidak ditemukan. Gunakan template resmi."
    try:
        # The FULL (all-distributor) roster and store master are used for the lookups, and the
        # ownership check happens afterwards in validate_pjp_df — see the note on that function.
        parsed = _pjp_clean_rows(read_template_sheet(workbook, "PJP Template", 2, roster, store_df))
    except Exception as exc:  # noqa: BLE001
        return None, f"Gagal membaca sheet: {exc}"
    parsed["snapshot_month"] = target_month
    return parsed, None


def _pjp_validate_candidate(parsed, dist_code, roster):
    """(errors, warnings) for a parsed frame that is about to replace `dist_code`'s month.

    The existing validate_pjp_df rules, plus the scope rule and the duplicate note. Rows of another
    distributor are named one by one and set aside BEFORE validate_pjp_df runs: for a mixed-
    distributor sheet it answers with one summary error and stops, which would hide every other
    row's problem.
    """
    scope_errors = pjp_period.scope_violations(parsed, dist_code)
    checkable = pjp_period.drop_rows(parsed, pjp_period.rows_with_errors(scope_errors))
    errors, warnings = validate_pjp_df(
        checkable,
        distributor_map,
        store_df=store_df,
        salesman_df=roster,
        selected_dist_code=dist_code,
    )
    return scope_errors + list(errors), list(warnings) + pjp_period.duplicate_warnings(parsed)


def _pjp_load_snapshot_safely(snapshot_month):
    """(rows, None) or (None, user-facing reason). An unreadable month is never shown as empty."""
    try:
        return load_pjp_snapshot(selected_dist_code, snapshot_month, None), None
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp] loading {snapshot_month} failed: {exc}", file=sys.stderr)
        return None, ("Gagal memuat data PJP periode sebelumnya dari Database. "
                      "Muat ulang halaman atau coba lagi sebentar lagi.")


def _pjp_read_target_rows(target_month):
    """The rows the replace is about to remove, read fresh (never from the cache); None if unreadable."""
    try:
        return pjp_period.fetch_snapshot(_pjp_bq_client(), PJP_TABLE, target_month, selected_dist_code)
    except Exception as exc:  # noqa: BLE001
        print(f"[pjp] reading {target_month} before the replace failed: {exc}", file=sys.stderr)
        return None


def _pjp_success_text(plan, result) -> str:
    text = (
        f"✅ Update PJP berhasil: **{result.inserted:,} baris** disimpan ke periode "
        f"**{pjp_period.month_label(plan.target_month)}** untuk distributor **{plan.dist_name}** "
        f"(jalur: {plan.mode}). "
        f"{result.deleted:,} baris lama pada periode itu diganti. Data periode lain tidak berubah."
    )
    return f"{text} {result.message}" if result.message else text


def _pjp_execute_plan(plan):
    """Run one confirmed plan. Returns a ReplaceResult; nothing is written unless every check passes.

    Authorization is re-established HERE, not inherited from the login gate: the replace deletes
    the distributor's target month, and the admin may have disabled the account or moved the
    deadline while the user sat on the confirmation dialog. The salesman roster is re-read for
    the same reason: an ID moved to another distributor (Pindah Salesman) or deactivated since the
    file was validated must not be written under the wrong distributor. Both fail closed.
    """
    state = st.session_state
    signature = plan.signature
    if state.get("_pjp_inflight") == signature:
        return pjp_period.ReplaceResult(False, "Proses yang sama masih berjalan. Tunggu sampai selesai.")
    done = state.get("_pjp_done")
    if done and done[0] == signature and time.monotonic() - done[1] < _PJP_DONE_WINDOW_SECONDS:
        return pjp_period.ReplaceResult(
            False, "Update yang sama baru saja berhasil disimpan, jadi tidak dijalankan ulang."
        )

    state["_pjp_inflight"] = signature
    try:
        if plan.target_month != pjp_period.current_snapshot_month():
            return pjp_period.ReplaceResult(
                False, "Bulan berganti saat dialog ini terbuka. Tidak ada data yang diubah — "
                       "muat ulang halaman, lalu ulangi dari awal.")
        if not assert_distributor_write_access(plan.dist_code):
            return pjp_period.ReplaceResult(False, "Akses ditolak. Tidak ada data yang diubah.")

        try:
            load_all_salesman_mapping.clear()
            fresh_roster = load_all_salesman_mapping()
        except Exception as exc:  # noqa: BLE001
            print(f"[pjp] ownership re-check failed: {exc}", file=sys.stderr)
            return pjp_period.ReplaceResult(
                False, "Gagal memverifikasi kepemilikan Salesman ID. "
                       "Tidak ada data yang diubah. Silakan coba lagi.")

        errors, _ = _pjp_validate_candidate(plan.data, plan.dist_code, fresh_roster)
        if errors:
            state.pjp_salesman_all_df = fresh_roster
            shown = "\n".join(f"- {e}" for e in errors[:10])
            return pjp_period.ReplaceResult(
                False, f"Data salesman berubah sejak validasi — {len(errors)} ERROR. "
                       f"Tidak ada data yang diubah.\n\n{shown}")

        # Looked up again: a store can have been added since the preview was built. Stores the
        # user already saw and left out are their decision; new ones are not.
        try:
            load_pjp_noo_stores.clear()
            noo_stores, _ = _pjp_noo_candidates(plan.dist_code, plan.target_month)
        except Exception as exc:  # noqa: BLE001
            print(f"[pjp] NOO re-check failed: {exc}", file=sys.stderr)
            return pjp_period.ReplaceResult(
                False, "Gagal memeriksa toko NOO. Tidak ada data yang diubah. Silakan coba lagi.")
        seen = set(plan.noo_seen)
        unseen = [c for c in pjp_period.uncovered_stores(plan.data, noo_stores["store_code"]) if c not in seen]
        if unseen:
            return pjp_period.ReplaceResult(
                False, f"{pjp_period.noo_unseen_message(unseen, noo_stores)} Tidak ada data yang diubah.")

        with st.spinner(f"Menyimpan data PJP periode {plan.target_month}..."):
            result = pjp_period.replace_snapshot(
                _pjp_bq_client(), plan.data, PJP_TABLE, _PJP_COL_MAP, plan.target_month, plan.dist_code,
            )
        if result.ok:
            state["_pjp_done"] = (signature, time.monotonic())
        return result
    finally:
        state.pop("_pjp_inflight", None)


def _pjp_clear_pending():
    st.session_state.pop("_pjp_pending_plan", None)


def _pjp_unlock():
    """Back to the first question: after a save, or when the chosen path cannot be finished."""
    for key in ("_pjp_path", "pjp_q_changed", "_pjp_upload_result", "_pjp_noo_result", "_pjp_noo_checked"):
        st.session_state.pop(key, None)


def _pjp_back_to_start(key):
    """Only offered where the locked path can NOT be completed, so nobody is left stuck in it."""
    if st.button("↩️ Kembali ke pertanyaan awal", key=key):
        _pjp_unlock()
        st.rerun()


@st.dialog("Konfirmasi Update PJP", width="large", on_dismiss=_pjp_clear_pending)
def _pjp_confirm_dialog(plan):
    """Summary + Batal / Konfirmasi dan Submit. Nothing is written before the second button.

    The plan being confirmed is held in session state (`_pjp_pending_plan`) and the dialog is drawn
    from it at the end of every page run, until Batal, a successful save or the dialog's own close
    button clears it. Opening it straight from the submit button would tie its life to that one
    button press: any full re-run would silently drop the dialog, and a click inside it could not
    be told apart from a stale press.
    """
    for label, value in pjp_period.plan_summary(plan):
        st.markdown(f"**{label}:** {value}")
    for notice in plan.notices:
        st.error(notice)
    st.warning(
        f"Data PJP periode **{pjp_period.month_label(plan.target_month)}** untuk semua salesman distributor "
        f"**{plan.dist_name}** akan **diganti** dengan data di atas. "
        f"Data periode lain, termasuk riwayat {pjp_period.month_label(plan.source_month)}, "
        "tetap tersimpan dan tidak diubah."
    )
    left, right = st.columns(2)
    cancel = left.button("Batal", key="pjp_dlg_cancel", use_container_width=True)
    confirm = right.button(
        "Konfirmasi dan Submit", key="pjp_dlg_confirm", type="primary", use_container_width=True
    )
    if cancel:
        _pjp_clear_pending()
        st.rerun()
    if not confirm:
        return

    result = _pjp_execute_plan(plan)
    if not result.ok:
        # Stay open: the preview underneath is untouched, so the user can retry or close.
        st.error(result.message)
        return

    _pjp_clear_pending()
    _flash("success", _pjp_success_text(plan, result))
    st.session_state["_pjp_upload_nonce"] = st.session_state.get("_pjp_upload_nonce", 0) + 1
    _pjp_unlock()                        # the path is finished: the next update starts at the questions
    load_pjp_snapshot.clear()
    load_pjp_noo_stores.clear()
    st.rerun()


def _pjp_render_guide():
    with st.expander("📖 Panduan Pengisian", expanded=False):
        st.markdown(f"""
            ### ⚡ ATURAN DASAR:
            - **1 file = 1 distributor** (tidak boleh campur)
            - **Semua kolom "Wajib Diisi" harus terisi**
            - **Jangan edit kolom hasil auto-fill** (Nama Salesman, Nama Toko, Region, ASM, Nama Distributor, Kode Distributor)
            - **Template yang Anda download sudah berisi data PJP periode sebelumnya** sebagai baseline
              yang bisa diedit — ubah, tambah, atau hapus baris sesuai kebutuhan. Jika belum ada data
              periode sebelumnya, template kosong.

            ### 🔄 URUTAN PENGISIAN (WAJIB!):
            1. **Salesman ID** (pilih dari dropdown — daftar berisi seluruh salesman aktif dari semua distributor, cari dengan mengetik ID-nya) → Nama Salesman otomatis terisi
            2. **Kode Toko** (pilih dari dropdown — daftar berisi seluruh toko dari semua distributor, cari dengan mengetik kode tokonya) → Nama Toko, Region, ASM, Nama Distributor, Kode Distributor otomatis terisi

            ### ⚠️ VALIDASI KEPEMILIKAN DISTRIBUTOR:
            Walaupun dropdown menampilkan seluruh Salesman ID dan Kode Toko dari semua distributor,
            saat file diupload sistem akan tetap memvalidasi bahwa Salesman ID dan Kode Toko yang
            dipilih benar-benar **milik distributor `{selected_dist_code}`**. Baris yang tidak sesuai
            akan ditolak saat upload.

            ### ✅ FORMAT DATA YANG BENAR:
            - **Frekuensi PJP**: F4+ / F4 / F2 / F1
            - **Hari**: Pilih dari dropdown
            - **Minggu (kolom K)**: kelompok minggu — Ganjil / Genap / Ganjil+Genap
              (F1 hanya Ganjil atau Genap; F4/F4+ hanya Ganjil+Genap)
            - **Ket. Minggu (kolom L)**: minggu ke berapa PJP dijalankan
                - F1 = 1 minggu → 1 / 2 / 3 / 4
                - F2 = 2 minggu → 1,2 / 1,3 / 1,4 / 2,3 / 2,4 / 3,4.
                  Ganjil→1,3 dan Genap→2,4 terisi otomatis; untuk kombinasi
                  campuran (1,2 / 1,4 / 2,3 / 3,4) pilih Minggu Ganjil+Genap di kolom K
                - F4 = 1,2,3,4 dan F4+ = 1,2,3,4,5 (otomatis)

            ### 🔁 YANG TERJADI SAAT SUBMIT:
            Submit **mengganti data PJP periode target (bulan berjalan)** distributor ini dengan isi file,
            jadi file harus memuat PJP **semua salesman** distributor ini.

            Data bulan-bulan sebelumnya tidak pernah dihapus.

            ### 🆕 TOKO NOO (toko baru)
            Toko yang masuk master bulan lalu atau bulan ini dan belum punya salesman otomatis ada di
            **baris paling atas** template (berwarna kuning). Isi salesman untuk toko yang dikunjungi;
            **toko yang tidak dikunjungi, hapus barisnya** (klik kanan nomor baris → *Delete*).
            Baris NOO yang dibiarkan kosong ditolak.

            ### 📞 BUTUH BANTUAN?
            Hubungi tim support G2G
            """)


def _pjp_render_metrics(frame):
    summary = pjp_period.summarize(frame)
    columns = st.columns(4)
    for column, (label, key) in zip(columns, [
        ("Total baris", "rows"), ("Salesman unik", "salesmen"),
        ("Toko unik", "stores"), ("Distributor unik", "distributors"),
    ]):
        column.metric(label, f"{summary[key]:,}")


def _pjp_list_messages(items, limit=15):
    for item in items[:limit]:
        st.markdown(f"- {item}")
    if len(items) > limit:
        with st.expander(f"Tampilkan {len(items) - limit} lainnya"):
            for item in items[limit:]:
                st.markdown(f"- {item}")


def _pjp_render_messages(errors, warnings):
    if errors:
        st.error(f"**❌ {len(errors)} ERROR** — perbaiki dulu sebelum submit:")
        _pjp_list_messages(errors)
    if warnings:
        st.warning(f"**⚠️ {len(warnings)} PERINGATAN** — tidak memblokir submit:")
        _pjp_list_messages(warnings)
    if not errors:
        st.success("✅ Validasi berhasil — tidak ada error.")


def _pjp_render_preview(flagged, key_prefix, submits=True):
    """Filters + table. The filters only change what is SHOWN; a submit always uses every row."""
    def options(column):
        if column not in flagged.columns:
            return []
        values = flagged[column].dropna().astype(str).str.strip()
        return sorted(v for v in values.unique() if v)

    with st.expander("🔎 Filter tampilan", expanded=True):
        a1, a2, a3, a4 = st.columns(4)
        salesman = a1.multiselect("Salesman", options("Nama Salesman"), key=f"{key_prefix}_salesman")
        salesman_id = a2.text_input("Salesman ID", key=f"{key_prefix}_salesman_id")
        kode_toko = a3.text_input("Kode Toko", key=f"{key_prefix}_kode_toko")
        nama_toko = a4.text_input("Nama Toko", key=f"{key_prefix}_nama_toko")
        b1, b2, b3, b4 = st.columns(4)
        hari = b1.multiselect("Hari", DAY_OPTIONS, key=f"{key_prefix}_hari")
        frekuensi = b2.multiselect("Frekuensi", FREQUENCY_OPTIONS, key=f"{key_prefix}_frekuensi")
        distributor_options = options("Kode Distributor")
        distributor = (
            b3.multiselect("Distributor", distributor_options, key=f"{key_prefix}_distributor")
            if len(distributor_options) > 1 else []
        )
        status = (
            b4.multiselect("Status", options("Status"), key=f"{key_prefix}_status")
            if "Status" in flagged.columns else []
        )

    shown = pjp_period.filter_rows(
        flagged, salesman=salesman, salesman_id=salesman_id, kode_toko=kode_toko,
        nama_toko=nama_toko, hari=hari, frekuensi=frekuensi, distributor=distributor, status=status,
    )
    st.caption(
        f"Menampilkan **{len(shown):,}** dari **{len(flagged):,}** baris."
        + (f" Filter hanya mengubah tampilan — submit memakai seluruh {len(flagged):,} baris." if submits else "")
    )
    st.dataframe(pjp_period.preview_view(shown), use_container_width=True, hide_index=True)


def _pjp_view_saved(target_month):
    """Read-only: what is stored for this distributor in any of the last months (the former
    "Lihat PJP" tab). A toggle, not an expander: an expander runs its query even while closed."""
    if not st.toggle("📋 Lihat PJP tersimpan", key="pjp_view_on"):
        return
    with st.container(border=True):
        left, right = st.columns([3, 1])
        month = left.selectbox("Snapshot Bulan", pjp_period.recent_months(target_month),
                               format_func=pjp_period.month_label, key="pjp_view_month")
        if right.button("🔄 Refresh", key="pjp_view_refresh", use_container_width=True):
            load_pjp_snapshot.clear()
        try:
            rows = load_pjp_snapshot(selected_dist_code, month, None)
        except Exception as exc:  # noqa: BLE001
            print(f"[pjp] viewing {month} failed: {exc}", file=sys.stderr)
            st.error("Gagal memuat data PJP dari Database. Klik Refresh sebentar lagi.")
            return
        if rows is None or rows.empty:
            st.info(f"Tidak ada data PJP untuk distributor **{selected_dist_name}** pada bulan "
                    f"**{pjp_period.month_label(month)}**.")
            return
        view = pjp_period.snapshot_view(rows)
        _pjp_render_metrics(view)
        _pjp_render_preview(view, "pjp_view", submits=False)
        st.download_button(
            "⬇️ Download CSV",
            data=pjp_period.snapshot_csv(rows),
            file_name=f"PJP_{selected_dist_code}_{month}.csv",
            mime="text/csv",
            key="pjp_view_csv",
        )


# ── The question ─────────────────────────────────────────────────────────────

_PJP_PATH_TEXT = {
    pjp_period.PATH_SAME: "Seluruh PJP bulan lalu **disalin otomatis** ke bulan ini untuk semua salesman, lalu "
                          "toko NOO (bila ada) dipetakan ke salesman dan jadwalnya.",
    pjp_period.PATH_ALL: "Anda **mengunggah seluruh PJP**. File baru menggantikan PJP semua salesman.",
}


def _pjp_choose_path(source_month, target_month):
    """The locked path, or None while the question is not confirmed.

    The two answers are exclusive: once confirmed there is no way to the other one until the update
    is saved (a new login starts over, nothing having been written).
    """
    held = st.session_state.get("_pjp_path")
    if held and held[0] == (selected_dist_code, target_month):
        st.success(f"🔒 **Jalur dipilih: {held[1]}.** Jalur tidak bisa diganti sampai data disimpan.")
        return held[1]

    previous, load_error = _pjp_load_snapshot_safely(source_month)
    can_copy = previous is not None and not previous.empty     # "Tidak berubah" copies last month
    st.markdown("### 1️⃣ Apakah PJP bulan ini berubah?")
    if load_error:
        st.error(f"{load_error} Sementara ini hanya upload seluruh PJP yang bisa dipilih.")
    elif not can_copy:
        st.info(f"Belum ada data PJP periode **{pjp_period.month_label(source_month)}**, jadi tidak ada yang "
                "bisa disalin: unggah seluruh PJP.")
    answer = st.radio(
        "Apakah PJP bulan ini berubah?",
        [pjp_period.ANSWER_SAME, pjp_period.ANSWER_CHANGED] if can_copy else [pjp_period.ANSWER_CHANGED],
        index=None, key="pjp_q_changed", horizontal=True, label_visibility="collapsed",
    )
    path = pjp_period.path_of(answer)
    if path:
        st.info(_PJP_PATH_TEXT[path])
    st.caption("Pilih satu jalur. Setelah dikonfirmasi, jalur tidak bisa diganti sampai data disimpan.")
    if st.button("✅ Pilih jalur ini", key="pjp_path_confirm", type="primary", disabled=path is None):
        st.session_state["_pjp_path"] = ((selected_dist_code, target_month), path)
        st.rerun()
    return None


# ── Shared pieces of the paths ───────────────────────────────────────────────

def _pjp_noo_template_rows(noo):
    """The NOO rows that go on top of a downloaded template: mapped this month (filled) + the rest."""
    parts = [p for p in (noo.carried, pjp_period.noo_blank_rows(noo.pending)) if len(p)]
    return (pd.concat(parts, ignore_index=True) if parts
            else pd.DataFrame(columns=pjp_period.TEMPLATE_INPUT_COLUMNS))


def _pjp_offer_template(baseline, noo_rows, file_name):
    """The download of the official template with the NOO rows on top of the baseline."""
    roster = st.session_state.pjp_salesman_all_df
    offered = tuple(noo_rows["Kode Toko"])
    rows = baseline if baseline is not None else pd.DataFrame(columns=pjp_period.TEMPLATE_INPUT_COLUMNS)
    if len(noo_rows):
        rows = pd.concat([noo_rows, rows], ignore_index=True) if len(rows) else noo_rows
    template_key = pjp_period.signature_of(
        selected_dist_code, file_name, offered,
        pjp_period.df_digest(rows), _pjp_roster_stamp(roster), _pjp_store_stamp(store_df),
    )
    template_args = (
        roster, store_df, rows, template_key,
        selected_dist_code, selected_dist_name, selected_dist_asm, selected_dist_region,
        offered,
    )
    # The workbook holds 30,000 formatted, formula-driven rows and takes tens of seconds to build.
    # It is built on request, not on every visit: every salesman or period is a different workbook,
    # and building each one while the page loads would freeze the upload and preview below it.
    prepared = st.session_state.setdefault("_pjp_template_ready", set())
    if template_key in prepared:
        st.download_button(
            "⬇️ Download Template PJP",
            data=_cached_baseline_excel(*template_args),
            file_name=file_name,
            mime=_PJP_XLSX_MIME,
            use_container_width=True,
            type="primary",
            key="pjp_download",
        )
    else:
        st.caption(
            "Template berisi 30.000 baris berformat dan berumus, jadi pembuatannya butuh waktu "
            "(sekitar satu menit). Klik tombol di bawah, lalu tombol download akan muncul."
        )
        if st.button("⚙️ Siapkan Template untuk Diunduh", key="pjp_prepare",
                     type="primary", use_container_width=True):
            _cached_baseline_excel(*template_args)
            prepared.add(template_key)
            st.rerun()


def _pjp_uploader():
    """The edited template; -> its bytes, or None while there is no file."""
    st.warning(
        "File yang diupload **harus menggunakan template resmi**. "
        "Sistem akan memvalidasi bahwa setiap Salesman ID dan Kode Toko yang dipilih "
        "benar-benar milik distributor ini — baris yang bukan milik distributor ini akan ditolak."
    )
    uploaded = st.file_uploader(
        "Pilih file Excel PJP (.xlsx)",
        type=["xlsx"],
        key=f"pjp_update_uploader_{st.session_state.get('_pjp_upload_nonce', 0)}",
    )
    if uploaded is None:
        st.caption("Belum ada file. Preview dan filter muncul setelah file diupload.")
        return None
    return uploaded.getvalue()


def _pjp_check_upload(data, target_month, baseline, noo, noo_error, noo_rows):
    """Parse and validate an uploaded PJP file (cached per content).

    The file is the whole distributor, so every NOO row left in it must be filled in or deleted.
    """
    roster = st.session_state.pjp_salesman_all_df
    noo_codes = [] if noo is None else noo.codes
    offered = list(dict.fromkeys(str(c).upper() for c in noo_rows["Kode Toko"]))
    signature = pjp_period.signature_of(
        selected_dist_code, pjp_period.bytes_digest(data), target_month,
        _pjp_roster_stamp(roster), _pjp_store_stamp(store_df),
        "nobase" if baseline is None else pjp_period.df_digest(baseline),
        "unchecked" if noo is None else (noo.codes, noo.pending_codes, offered),
    )

    def build():
        parsed, problem = _pjp_parse_upload(data, roster, target_month)
        blank = []                              # NOO stores whose row is still there but empty
        if not problem and parsed is not None:
            parsed, blank = pjp_period.split_untouched_noo(parsed, noo_codes)
        if problem or parsed is None or parsed.empty:
            return {"parsed": parsed, "problem": problem, "errors": [], "warnings": []}
        errors, warnings = _pjp_validate_candidate(parsed, selected_dist_code, roster)
        deleted = [c for c in pjp_period.uncovered_stores(parsed, offered) if c not in blank]
        if noo_error:
            errors.append("Pemeriksaan toko NOO gagal, jadi submit dikunci. Muat ulang halaman atau coba lagi.")
        elif blank:
            errors.append(pjp_period.noo_blank_message(blank, noo.stores))
        if deleted:
            warnings.append(pjp_period.noo_skipped_message(deleted, noo.stores))
        status = pjp_period.annotate_changes(parsed, baseline) if baseline is not None else None
        return {
            "parsed": parsed, "problem": None, "errors": errors, "warnings": warnings,
            "status": pjp_period.mark_noo(status, parsed, noo_codes),
            "change": pjp_period.change_counts(parsed, baseline) if baseline is not None else {},
        }

    result = dict(_pjp_cached("_pjp_upload_result", signature, build))
    result["signature"] = signature
    return result


def _pjp_show_upload(result, source_month) -> bool:
    """Preview of the uploaded file; -> False when there is nothing in it to submit."""
    parsed = result["parsed"]
    if result["problem"]:
        st.error(result["problem"])
        return False
    if parsed is None or parsed.empty:
        st.warning("Tidak ada data di file yang diupload.")
        return False
    _pjp_render_metrics(parsed)
    if result["change"]:
        c = result["change"]
        st.caption(
            f"Dibanding periode {source_month}: **{c['baru']:,}** baris baru · **{c['berubah']:,}** berubah · "
            f"**{c['sama']:,}** sama · **{c['dihapus']:,}** dihapus."
        )
    _pjp_render_messages(result["errors"], result["warnings"])
    flagged = pjp_period.with_flags(parsed, result.get("status"), pjp_period.rows_with_errors(result["errors"]))
    _pjp_render_preview(flagged, f"pjp_up_{result['signature'][:8]}")
    return True


def _pjp_check_copy(slot, template, target_month):
    """Last month's rows re-validated against TODAY's masters -> (parsed, errors, warnings, signature)."""
    roster = st.session_state.pjp_salesman_all_df
    signature = pjp_period.signature_of(
        pjp_period.df_digest(template), target_month, _pjp_roster_stamp(roster), _pjp_store_stamp(store_df),
    )

    def build():
        # Same normalisation and auto-fill as an uploaded workbook; row numbers are 1-based
        # positions in the table below. Rows are NOT dropped here: a stored row with no store
        # code must surface as an error, not vanish.
        parsed = parse_template_frame(template, roster, store_df, header_row=-1)
        parsed["snapshot_month"] = target_month
        errors, warnings = _pjp_validate_candidate(parsed, selected_dist_code, roster)
        return parsed, errors, warnings

    parsed, errors, warnings = _pjp_cached(slot, signature, build)
    return parsed, errors, warnings, signature


def _pjp_render_copy(slot, template, target_month):
    """Show what will be copied -> the rows to copy, or None while they block the submit.

    Rows that no longer pass today's masters are never copied silently: the user fixes the master
    data, or explicitly chooses to copy only the rows that are still valid.
    """
    parsed, errors, warnings, signature = _pjp_check_copy(slot, template, target_month)
    _pjp_render_metrics(parsed)
    _pjp_render_messages(errors, warnings)
    bad_rows = pjp_period.rows_with_errors(errors)
    _pjp_render_preview(pjp_period.with_flags(parsed, None, bad_rows), f"{slot}_{signature[:8]}")
    if not errors:
        return parsed
    if pjp_period.non_row_errors(errors):
        st.error("Ada masalah yang berlaku untuk seluruh data, jadi penyalinan tidak dapat dilakukan.")
        _pjp_back_to_start(f"pjp_back_{slot}")
        return None
    if st.checkbox(
        f"Salin hanya baris yang valid dan lewati {len(bad_rows):,} baris bermasalah",
        key=f"pjp_skip_{signature[:8]}",
        help="Baris yang dilewati tidak ditulis ke periode target. Bila baris itu masih diperlukan, perbaiki "
             "data masternya dulu (misalnya aktifkan kembali salesman-nya di Kelola Salesman).",
    ):
        return pjp_period.drop_rows(parsed, bad_rows)
    st.caption("Tombol submit aktif bila semua baris valid, atau bila opsi 'salin hanya baris yang valid' dipilih.")
    return None


def _pjp_carried_rows(template, target_month):
    """NOO rows mapped earlier this month -> (the still valid ones or None, codes of the broken stores)."""
    if template is None or not len(template):
        return None, []
    parsed, errors, _, _ = _pjp_check_copy("_pjp_noo_carried", template, target_month)
    if not errors:
        return parsed, []
    bad = pjp_period.rows_with_errors(errors) or set(parsed[pjp_period.ROW_COL])
    codes = parsed["kode_toko"].astype(str).str.upper()
    broken = sorted(set(codes[parsed[pjp_period.ROW_COL].isin(bad)]))     # every row of such a store
    return parsed[~codes.isin(broken)].reset_index(drop=True), broken


def _pjp_carried_notes(carried, broken):
    if broken:
        st.warning(f"{len(broken):,} toko NOO yang sudah di-mapping bulan ini tidak lagi lolos validasi "
                   "(misalnya salesman-nya sudah nonaktif), jadi perlu di-mapping ulang.")
    stores = 0 if carried is None else int(carried["kode_toko"].nunique())
    if stores:
        st.info(f"**{stores:,} toko NOO** sudah di-mapping pada bulan ini — mapping tersebut ikut dibawa.")


def _pjp_noo_mapping(noo, pending, target_month):
    """The list of `pending` NOO stores, their small template and its upload.

    The file is required: it is where "not visited" is decided.
    -> (may the submit go ahead, parsed NOO rows or None)
    """
    roster = st.session_state.pjp_salesman_all_df
    codes = [str(c).upper() for c in pending["store_code"]]
    st.warning(
        f"🆕 **{len(codes):,} toko NOO belum di-mapping**: {_pjp_noo_rule(target_month)}. "
        "**Download template di bawah, isi salesman untuk toko yang dikunjungi, hapus baris toko yang "
        "tidak dikunjungi, lalu upload.**"
    )
    _pjp_render_noo_list(pending)

    own_stores = store_df[store_df["distributor_code"] == selected_dist_code]
    template_key = pjp_period.signature_of(
        "noo", selected_dist_code, target_month, codes, _pjp_roster_stamp(roster), _pjp_store_stamp(own_stores))
    st.download_button(
        "⬇️ Download Template Toko NOO",
        data=_cached_baseline_excel(
            roster, own_stores, pjp_period.noo_blank_rows(pending), template_key, selected_dist_code,
            selected_dist_name, selected_dist_asm, selected_dist_region, (), _PJP_NOO_SPARE_ROWS),
        file_name=pjp_period.noo_template_file_name(selected_dist_code, target_month),
        mime=_PJP_XLSX_MIME,
        use_container_width=True,
        key="pjp_noo_download",
    )
    uploaded = st.file_uploader(
        "Upload mapping toko NOO (.xlsx)",
        type=["xlsx"],
        key=f"pjp_noo_uploader_{st.session_state.get('_pjp_upload_nonce', 0)}",
    )
    if uploaded is None:
        return False, None

    data = uploaded.getvalue()

    def build_upload():
        parsed, problem = _pjp_parse_upload(data, roster, target_month)
        if problem:
            return None, [problem], [], []
        parsed, empty = pjp_period.split_untouched_noo(parsed, noo.codes)
        if parsed.empty:                      # every row deleted (or left empty)
            return None, [], [], empty
        found, notes = _pjp_validate_candidate(parsed, selected_dist_code, roster)
        found += pjp_period.rows_outside_stores(parsed, noo.codes)
        return parsed, found, notes, empty

    rows, errors, warnings, blank = _pjp_cached(
        "_pjp_noo_result",
        pjp_period.signature_of(target_month, pjp_period.bytes_digest(data), codes, noo.codes,
                                _pjp_roster_stamp(roster), _pjp_store_stamp(store_df)),
        build_upload,
    )
    errors, warnings = list(errors), list(warnings)      # the cached lists stay untouched
    deleted = [c for c in pjp_period.uncovered_stores(rows, codes) if c not in blank]
    if blank:
        errors.append(pjp_period.noo_blank_message(blank, noo.stores))
    if deleted:
        warnings.append(pjp_period.noo_skipped_message(deleted, noo.stores))
    _pjp_render_messages(errors, warnings)
    if rows is not None:
        flagged = pjp_period.with_flags(
            rows, pjp_period.mark_noo(None, rows, noo.codes), pjp_period.rows_with_errors(errors))
        st.dataframe(pjp_period.preview_view(flagged), use_container_width=True, hide_index=True)
    return not errors, rows


def _pjp_noo_counts(data, noo_codes):
    """(NOO stores that `data` visits, NOO stores it leaves out)."""
    left_out = len(pjp_period.uncovered_stores(data, noo_codes))
    return len(noo_codes) - left_out, left_out


def _pjp_queue_plan(path, source_month, target_month, data, noo_codes, **details):
    """Read the current month once more, say what of it would be lost, and open the confirmation."""
    existing = _pjp_read_target_rows(target_month)
    saved = None if existing is None else pjp_period.stored_rows_to_template_frame(existing)
    notices = ()
    if path == pjp_period.PATH_SAME:
        details.update(change={} if saved is None else pjp_period.change_counts(data, saved),
                       change_basis=f"data {target_month} saat ini")
    if path != pjp_period.PATH_ALL:          # a full upload replaces everything by intention
        if saved is None:
            notices = ("PJP bulan ini tidak dapat dibaca, jadi tidak bisa diperiksa apakah ada perubahan "
                       "yang sudah tersimpan yang akan tertimpa.",)
        else:
            lost = pjp_period.overwritten_salesmen(saved, data)
            if lost:
                pairs = pjp_period.salesman_pairs(existing)
                who = [f"{' / '.join(n for i, n in pairs if i == sid and n) or '-'} ({sid or 'tanpa ID'})"
                       for sid in lost]
                notices = (pjp_period.overwritten_message(who),)
    mapped, unmapped = _pjp_noo_counts(data, noo_codes)
    st.session_state["_pjp_pending_plan"] = pjp_period.UpdatePlan(
        mode=path,
        source_month=source_month,
        target_month=target_month,
        dist_code=selected_dist_code,
        dist_name=selected_dist_name,
        data=data,
        existing_target_rows=None if existing is None else len(existing),
        noo_mapped=mapped,
        noo_unmapped=unmapped,
        noo_seen=tuple(noo_codes),
        notices=notices,
        **details,
    )


# ── The three paths ──────────────────────────────────────────────────────────

def _pjp_path_same(source_month, target_month):
    """Tidak berubah: copy last month for every salesman, then the NOO stores."""
    previous, load_error = _pjp_load_snapshot_safely(source_month)
    if load_error or previous is None or previous.empty:
        st.error(load_error or f"Tidak ada data PJP periode {pjp_period.month_label(source_month)} untuk disalin.")
        _pjp_back_to_start("pjp_back_same")
        return

    st.markdown("### 2️⃣ Salin Seluruh PJP Bulan Lalu")
    st.info(
        f"Data PJP periode **{pjp_period.month_label(source_month)}** untuk semua salesman disalin apa adanya "
        f"ke periode **{pjp_period.month_label(target_month)}** — tanpa download atau upload Excel. "
        "Sebelum disalin, setiap baris diperiksa ulang terhadap master salesman dan toko saat ini."
    )
    template = pjp_period.stored_rows_to_template_frame(previous)
    to_copy = _pjp_render_copy("_pjp_same_result", template, target_month)

    st.markdown("### 3️⃣ Cek Mapping Toko NOO")
    noo_ok, extra, noo_codes = _pjp_noo_check_step(target_month)

    st.markdown("### 4️⃣ Salin")
    ready = noo_ok and to_copy is not None and len(to_copy) > 0
    added = 0 if extra is None else len(extra)
    if ready and added:
        st.caption(f"Akan disimpan: **{len(to_copy):,}** baris bulan lalu + **{added:,}** baris toko NOO.")
    if st.button("🚀 Salin ke periode ini", key="pjp_submit", type="primary", disabled=not ready):
        _pjp_queue_plan(
            pjp_period.PATH_SAME, source_month, target_month,
            pjp_period.combine_rows(to_copy, extra) if added else to_copy, noo_codes,
            skipped_rows=len(template) - len(to_copy),
            source_note=f"{len(to_copy):,} baris disalin apa adanya" + (
                f" + {added:,} baris toko NOO" if added else ""),
        )


def _pjp_noo_check_step(target_month):
    """The "Cek Mapping Toko NOO" step of the full copy -> (may go ahead, rows to add, NOO codes)."""
    st.caption("Penyalinan hanya membawa toko bulan lalu. Periksa dulu apakah ada toko baru yang belum punya salesman.")
    check = pjp_period.signature_of(selected_dist_code, target_month)
    if st.button("🔍 Cek Mapping Toko NOO", key="pjp_noo_check", use_container_width=True):
        st.session_state["_pjp_noo_checked"] = check
        load_pjp_noo_stores.clear()      # an explicit check always looks again
        load_pjp_snapshot.clear()
    if st.session_state.get("_pjp_noo_checked") != check:
        st.info("Klik **Cek Mapping Toko NOO** dahulu. Tombol salin aktif setelah pengecekan.")
        return False, None, []

    noo, error = _pjp_noo_state(target_month)
    if error:
        st.error(f"{error} Penyalinan dikunci sampai pemeriksaan berhasil.")
        return False, None, []
    _pjp_noo_unmappable_note(noo)

    # NOO stores mapped earlier this month come along with their mapping, if it is still valid.
    carried, broken = _pjp_carried_rows(noo.carried, target_month)
    _pjp_carried_notes(carried, broken)
    pending = noo.pending
    if broken:
        again = noo.stores[noo.stores["store_code"].str.upper().isin(broken)]
        pending = pd.concat([pending, again], ignore_index=True)
    if not len(pending):
        st.success("✅ Semua toko NOO sudah punya salesman." if len(noo.codes)
                   else "✅ Tidak ada toko NOO yang perlu di-mapping.")
        return True, carried, noo.codes

    ok, rows = _pjp_noo_mapping(noo, pending, target_month)
    if not ok:
        st.caption("Tombol salin aktif setelah file toko NOO di-upload tanpa ERROR.")
        return False, None, noo.codes
    extra = pjp_period.combine_rows(carried, rows)
    return True, extra if len(extra) else None, noo.codes


def _pjp_template_stage_notes():
    """Informational only: the dropdowns list every distributor; ownership is checked on upload."""
    if st.session_state.pjp_salesman_df.empty:
        st.warning(
            "⚠️ Tidak ada Salesman ID aktif yang tercatat untuk distributor ini. "
            "Dropdown Salesman ID pada template tetap menampilkan seluruh salesman aktif dari semua "
            "distributor, namun baris dengan Salesman ID yang bukan milik distributor ini akan ditolak saat upload."
        )
    if store_df[store_df["distributor_code"] == selected_dist_code].empty:
        st.warning(
            "⚠️ Tidak ada data toko yang tercatat untuk distributor ini. "
            "Dropdown Kode Toko pada template tetap menampilkan seluruh toko dari semua distributor, "
            "namun baris dengan Kode Toko yang bukan milik distributor ini akan ditolak saat upload."
        )


def _pjp_path_all(source_month, target_month):
    """Berubah, seluruh PJP: template of last month, upload, preview, replace."""
    _pjp_render_guide()
    _pjp_template_stage_notes()

    st.markdown("### 2️⃣ Download Template (berisi PJP periode sebelumnya)")
    previous, load_error = _pjp_load_snapshot_safely(source_month)
    baseline = None if previous is None else pjp_period.stored_rows_to_template_frame(previous)
    if load_error:
        st.error(f"{load_error} Template kosong tetap bisa diunduh, tetapi tidak berisi data periode sebelumnya.")
    elif len(baseline):
        st.success(
            f"✅ Template berisi **{len(baseline):,} baris** PJP periode "
            f"**{pjp_period.month_label(source_month)}** semua salesman sebagai baseline. "
            "Semua baris bisa diedit: ubah, tambah, atau hapus."
        )
    else:
        st.info(f"Belum ada data PJP periode **{pjp_period.month_label(source_month)}**. "
                "Template yang diunduh kosong — isi dari awal.")

    # NOO stores go on top of the sheet, already filled in if they were mapped earlier this month.
    noo, noo_error = _pjp_noo_state(target_month)
    noo_rows = (pd.DataFrame(columns=pjp_period.TEMPLATE_INPUT_COLUMNS) if noo is None
                else _pjp_noo_template_rows(noo))
    if noo_error:
        st.error(f"{noo_error} Submit dikunci sampai pemeriksaan berhasil.")
    elif len(noo_rows):
        st.warning(
            f"🆕 **{len(set(noo_rows['Kode Toko'])):,} toko NOO** ikut dimasukkan di **baris paling atas** "
            f"template (berwarna kuning): {_pjp_noo_rule(target_month)}. "
            "**Isi salesman-nya, atau hapus barisnya bila toko tidak dikunjungi.** Baris yang dibiarkan "
            "kosong ditolak."
        )
        _pjp_render_noo_list(noo.stores[noo.stores["store_code"].isin(set(noo_rows["Kode Toko"]))])
    if noo is not None:
        _pjp_noo_unmappable_note(noo)
    _pjp_offer_template(baseline, noo_rows, pjp_period.template_file_name(
        selected_dist_code, source_month, target_month))

    st.markdown("### 3️⃣ Upload File yang Sudah Diedit")
    data = _pjp_uploader()
    if data is None:
        return
    result = _pjp_check_upload(data, target_month, baseline, noo, noo_error, noo_rows)

    st.markdown("### 4️⃣ Preview & Submit")
    if not _pjp_show_upload(result, source_month):
        return
    if result["errors"]:
        st.caption("Tombol submit aktif setelah semua ERROR diperbaiki dan file diupload ulang.")
    if st.button("🚀 Submit Update PJP", key="pjp_submit", type="primary", disabled=bool(result["errors"])):
        _pjp_queue_plan(
            pjp_period.PATH_ALL, source_month, target_month, result["parsed"],
            [] if noo is None else noo.codes,
            source_note=(f"{len(baseline):,} baris dipakai sebagai baseline template"
                         if baseline is not None else "data periode sebelumnya tidak dapat dimuat"),
            change=result["change"],
            change_basis="periode sumber (baseline template)",
        )


def render_pjp_update_page():
    st.title("🗓️ Update PJP")
    st.caption(f"Distributor: **{selected_dist_name}** ({selected_dist_code})")
    _show_flash()

    target_month = pjp_period.current_snapshot_month()
    source_month = pjp_period.previous_snapshot_month()
    st.info(
        f"📅 **Periode target:** {pjp_period.month_label(target_month)} — bulan berjalan, ditentukan otomatis "
        f"dari tanggal sistem. **Periode sumber:** {pjp_period.month_label(source_month)} — bulan sebelumnya. "
        "Update mengganti data periode target distributor ini; "
        "**data bulan-bulan sebelumnya tidak pernah dihapus** dan tetap tersimpan sebagai riwayat."
    )

    _pjp_view_saved(target_month)

    path = _pjp_choose_path(source_month, target_month)
    if path == pjp_period.PATH_SAME:
        _pjp_path_same(source_month, target_month)
    elif path == pjp_period.PATH_ALL:
        _pjp_path_all(source_month, target_month)

    # Drawn last, from session state, so it survives full re-runs (see _pjp_confirm_dialog).
    pending = st.session_state.get("_pjp_pending_plan")
    if pending is not None:
        _pjp_confirm_dialog(pending)


# ══════════════════════════════════════════════════════════════════════════════
# PAGE: KELOLA SALESMAN
# ══════════════════════════════════════════════════════════════════════════════

if PAGES[selected_page] == "salesman":
    st.title("👥 Kelola Salesman")
    st.caption(f"Distributor: **{selected_dist_name}** ({selected_dist_code})")
    _show_flash()

    with st.expander("ℹ️ Aktifkan Kembali, Ganti, Pindah, atau Tambah Baru — pilih yang tepat"):
        st.markdown(
            "**Prinsip:** satu orang = satu Salesman ID. ID lama dipakai terus supaya riwayat PJP "
            "tetap menyambung; ID baru hanya untuk orang yang belum pernah punya ID.\n\n"
            "- ♻️ **Aktifkan** (baris 🔴 nonaktif) — **orang yang sama** aktif kembali atau salah "
            "dinonaktifkan. ID lama aktif lagi; data tidak berubah.\n"
            "- 🔄 **Ganti** — salesman **resign dan digantikan orang baru**. Orang baru memakai ID "
            "lama; mapping lama disimpan sebagai riwayat. Bisa dipakai juga pada ID yang sudah nonaktif.\n"
            "- 🔀 **Pindah Salesman** — salesman **pindah ke distributor lain**. ID tetap sama. "
            "Dilakukan administrator (Admin → Pindah Salesman).\n"
            "- ➕ **Tambah Salesman Baru** — hanya untuk orang yang **benar-benar baru** dan belum pernah "
            "punya ID di distributor mana pun.\n\n"
            "Baris 📜 *riwayat* adalah catatan lama dari ID yang sudah punya pemegang lain; tidak ada aksi."
        )

    if "action_mode" not in st.session_state:
        st.session_state.action_mode = None

    salesman_df = st.session_state.salesman_df

    col_search, col_filter, col_refresh = st.columns([3, 2, 1])
    with col_search:
        search_query = st.text_input(
            "🔍 Cari salesman:",
            key="search_salesman",
            placeholder="Nama atau ID salesman...",
        )
    with col_filter:
        filter_status = st.selectbox(
            "Filter status:", ["Semua", "Aktif", "Tidak Aktif"], key="filter_status"
        )
    with col_refresh:
        st.write("")
        if st.button("🔄 Refresh", use_container_width=True):
            st.cache_data.clear()
            st.session_state.pop("salesman_df", None)
            st.session_state.pop("_cached_dist", None)
            st.session_state.pop("pjp_salesman_df", None)
            st.session_state.pop("_pjp_cached_dist", None)
            st.session_state.pop("pjp_salesman_all_df", None)
            st.session_state.action_mode = None
            st.rerun()

    if not salesman_df.empty:
        display_df = salesman_df.copy()

        if search_query.strip():
            q = search_query.strip().upper()
            mask = display_df["salesman_id"].astype(str).str.upper().str.contains(
                q, na=False
            ) | display_df["nama_salesman"].astype(str).str.upper().str.contains(
                q, na=False
            )
            display_df = display_df[mask]

        if filter_status == "Aktif" and "is_active" in display_df.columns:
            display_df = display_df[display_df["is_active"] == True]
        elif filter_status == "Tidak Aktif" and "is_active" in display_df.columns:
            display_df = display_df[display_df["is_active"] == False]

        st.caption(f"Menampilkan **{len(display_df)}** salesman.")

        hcols = st.columns([1.2, 2.2, 1.2, 1.4, 1.2, 1.2, 0.8, 0.8, 0.8])
        headers = ["ID Salesman", "Nama", "Tipe", "No. HP", "Region", "ASM", "", "", ""]
        for hc, ht in zip(hcols, headers):
            hc.markdown(f"**{ht}**")
        st.divider()

        for _, row in display_df.iterrows():
            sal_id = row["salesman_id"]
            is_active = row.get("is_active", True)
            # Which buttons this row gets. An ID can have several rows (history); only
            # the row that owns the ID's current state may act, otherwise the same panel
            # would be drawn once per row (duplicate widget keys) and "Aktifkan" could
            # be offered on a history row of an ID that is already active.
            actions = salesman_lifecycle.row_actions(
                is_active, row.get("id_rank", 1), row.get("id_active_rows", 0))

            rcols = st.columns([1.2, 2.2, 1.2, 1.4, 1.2, 1.2, 0.8, 0.8, 0.8])
            id_label = f"🟢 {sal_id}" if is_active else f"🔴 {sal_id}"
            rcols[0].markdown(id_label)
            # HR name, falling back to the mapping name when the HR join found nothing.
            rcols[1].markdown(
                row.get("nama_salesman") if not pd.isna(row.get("nama_salesman"))
                else row.get("salesman", "-"))
            rcols[2].markdown(f"`{row.get('salesman_type', '-')}`")
            rcols[3].markdown(row.get("no_hp", "-") or "-")
            rcols[4].markdown(row.get("region", "-") or "-")
            rcols[5].markdown(row.get("asm", "-") or "-")

            if salesman_lifecycle.ACTION_EDIT in actions:
                if rcols[6].button("✏️ Edit", key=f"edit_{sal_id}", use_container_width=True):
                    st.session_state.action_mode = (
                        None
                        if st.session_state.action_mode == ("edit", sal_id)
                        else ("edit", sal_id)
                    )
                    st.rerun()
                if rcols[7].button(
                    "🔄 Ganti", key=f"rep_{sal_id}", use_container_width=True,
                    help="Salesman resign dan digantikan orang baru — Salesman ID lama dipakai orang baru.",
                ):
                    st.session_state.action_mode = (
                        None
                        if st.session_state.action_mode == ("replace", sal_id)
                        else ("replace", sal_id)
                    )
                    st.rerun()
                if rcols[8].button(
                    "❌ Nonaktif", key=f"deact_{sal_id}", use_container_width=True
                ):
                    st.session_state.action_mode = (
                        None
                        if st.session_state.action_mode == ("deactivate", sal_id)
                        else ("deactivate", sal_id)
                    )
                    st.rerun()
            elif salesman_lifecycle.ACTION_REACTIVATE in actions:
                # A deactivated salesman used to be a dead end: no button at all.
                if rcols[6].button(
                    "♻️ Aktifkan", key=f"react_{sal_id}", use_container_width=True,
                    help="Orang yang sama aktif kembali — Salesman ID lama dipakai lagi, tanpa ID baru.",
                ):
                    st.session_state.action_mode = (
                        None
                        if st.session_state.action_mode == ("reactivate", sal_id)
                        else ("reactivate", sal_id)
                    )
                    st.rerun()
                if rcols[7].button(
                    "🔄 Ganti", key=f"rep_{sal_id}", use_container_width=True,
                    help="Salesman resign dan digantikan orang baru — Salesman ID lama dipakai orang baru.",
                ):
                    st.session_state.action_mode = (
                        None
                        if st.session_state.action_mode == ("replace", sal_id)
                        else ("replace", sal_id)
                    )
                    st.rerun()
                rcols[8].markdown("—")
            else:
                rcols[6].markdown("📜 riwayat")
                rcols[7].markdown("—")
                rcols[8].markdown("—")

            # ── Inline Edit Panel ─────────────────────────────────────────────
            if (salesman_lifecycle.ACTION_EDIT in actions
                    and st.session_state.action_mode == ("edit", sal_id)):
                with st.container(border=True):
                    st.markdown(f"#### ✏️ Edit Info Salesman — `{sal_id}`")
                    st.info(
                        "Edit informasi salesman ini. Hanya field yang diubah yang akan diperbarui di database. "
                        "Untuk mengganti salesman sepenuhnya, gunakan tombol **🔄 Ganti**."
                    )

                    cur_nama = row.get("nama_salesman", "") or ""
                    cur_hp = row.get("no_hp", "") or ""
                    cur_dist_code = row.get("distributor_code", selected_dist_code) or selected_dist_code

                    @st.cache_data(show_spinner=False)
                    def _fetch_salesman_detail(nama: str, dist_code: str) -> dict:
                        try:
                            creds, proj = get_credentials()
                            c = bigquery.Client(credentials=creds, project=proj)
                            q = f"""
                                SELECT * FROM `{SALESMAN_VIEW}`
                                WHERE UPPER(TRIM(nama_salesman))    = UPPER(TRIM(@nama))
                                  AND UPPER(TRIM(kode_distributor)) = UPPER(TRIM(@dist_code))
                                ORDER BY uploaded_at DESC LIMIT 1
                            """
                            jc = bigquery.QueryJobConfig(
                                query_parameters=[
                                    bigquery.ScalarQueryParameter("nama", "STRING", nama),
                                    bigquery.ScalarQueryParameter("dist_code", "STRING", dist_code),
                                ]
                            )
                            rows = list(c.query(q, job_config=jc).result())
                            return dict(rows[0]) if rows else {}
                        except Exception:
                            return {}

                    detail = _fetch_salesman_detail(cur_nama, cur_dist_code)

                    def _s(key, fallback=""):
                        v = detail.get(key, fallback)
                        return "" if v is None else str(v)

                    def _d(key):
                        v = detail.get(key)
                        if v is None:
                            return datetime.today().date()
                        try:
                            return pd.to_datetime(v).date()
                        except Exception:
                            return datetime.today().date()

                    def _n(key, fallback=0):
                        v = detail.get(key, fallback)
                        try:
                            return float(v) if v is not None else fallback
                        except Exception:
                            return fallback

                    with st.form(f"form_edit_{sal_id}"):
                        st.markdown("**Informasi Dasar**")
                        ec1, ec2 = st.columns(2)
                        with ec1:
                            e_nama = st.text_input(
                                "Nama Salesman *", value=cur_nama, key=f"e_nama_{sal_id}"
                            )
                            e_spv_ext = st.text_input(
                                "Nama SPV External",
                                value=_s("nama_spv_external"),
                                key=f"e_spvext_{sal_id}",
                            )
                            e_spv_int = st.text_input(
                                "Nama SPV Internal *",
                                value=_s("nama_spv_internal"),
                                key=f"e_spvint_{sal_id}",
                            )
                            e_spv_int2 = st.text_input(
                                "Nama SPV Internal 2",
                                value=_s("nama_spv_internal_2"),
                                key=f"e_spvint2_{sal_id}",
                            )
                            e_hp = st.text_input(
                                "No. HP *",
                                value=cur_hp,
                                key=f"e_hp_{sal_id}",
                                placeholder="08123456789",
                            )
                            e_status = st.selectbox(
                                "Status Salesman *",
                                STATUS_OPTIONS,
                                index=(
                                    STATUS_OPTIONS.index(_s("status_salesman"))
                                    if _s("status_salesman") in STATUS_OPTIONS
                                    else 0
                                ),
                                key=f"e_status_{sal_id}",
                            )
                            e_outlet = st.number_input(
                                "Total Outlet Coverage PJP *",
                                min_value=0,
                                step=1,
                                value=int(_n("total_outlet_coverage_pjp")),
                                key=f"e_outlet_{sal_id}",
                            )
                            e_gaji = st.number_input(
                                "Gaji Pokok (Rp) *",
                                min_value=0,
                                step=1000,
                                value=int(_n("gaji_pokok")),
                                key=f"e_gaji_{sal_id}",
                            )
                            e_tunj = st.number_input(
                                "Tunjangan dan Insentif (Rp) *",
                                min_value=0,
                                step=1000,
                                value=int(_n("tunjangan_dan_insentif")),
                                key=f"e_tunj_{sal_id}",
                            )
                        with ec2:
                            e_lahir = st.date_input(
                                "Tanggal Lahir *",
                                value=_d("tanggal_lahir"),
                                min_value=datetime(1950, 1, 1).date(),
                                key=f"e_lahir_{sal_id}",
                            )
                            e_gender = st.selectbox(
                                "Jenis Kelamin *",
                                GENDER_OPTIONS,
                                index=(
                                    GENDER_OPTIONS.index(_s("jenis_kelamin"))
                                    if _s("jenis_kelamin") in GENDER_OPTIONS
                                    else 0
                                ),
                                key=f"e_gender_{sal_id}",
                            )
                            e_pendidikan = st.selectbox(
                                "Pendidikan Terakhir *",
                                EDUCATION_OPTIONS,
                                index=(
                                    EDUCATION_OPTIONS.index(_s("pendidikan_terakhir"))
                                    if _s("pendidikan_terakhir") in EDUCATION_OPTIONS
                                    else 0
                                ),
                                key=f"e_pend_{sal_id}",
                            )
                            e_exp = st.number_input(
                                "Pengalaman Sebelumnya (bulan) *",
                                min_value=0,
                                step=1,
                                value=int(_n("pengalaman_bulan")),
                                key=f"e_exp_{sal_id}",
                            )
                            e_principal = st.text_input(
                                "Principal Lain (opsional)",
                                value=_s("principal_lain"),
                                key=f"e_principal_{sal_id}",
                            )
                            e_join = st.date_input(
                                "Tanggal Join di G2G *",
                                value=_d("tanggal_join_g2g"),
                                key=f"e_join_{sal_id}",
                            )

                        submitted_edit = st.form_submit_button(
                            "💾 Simpan Perubahan", type="primary"
                        )

                    if submitted_edit:
                        edit_errors = []
                        if not e_nama.strip():
                            edit_errors.append("Nama Salesman wajib diisi.")
                        if not e_spv_int.strip():
                            edit_errors.append("Nama SPV Internal wajib diisi.")
                        if not e_hp.strip():
                            edit_errors.append("No. HP wajib diisi.")

                        if edit_errors:
                            for err in edit_errors:
                                st.error(err)
                        else:
                            updated = {
                                "nama_salesman": sanitize_salesman_name(e_nama),
                                "nama_spv_external": e_spv_ext.strip().upper() if e_spv_ext.strip() else None,
                                "nama_spv_internal": e_spv_int.strip().upper(),
                                "nama_spv_internal_2": e_spv_int2.strip().upper() if e_spv_int2.strip() else None,
                                "no_hp": normalize_phone_id(e_hp),
                                "status_salesman": e_status,
                                "total_outlet_coverage_pjp": int(e_outlet),
                                "gaji_pokok": float(e_gaji),
                                "tunjangan_dan_insentif": float(e_tunj),
                                "tanggal_lahir": e_lahir,
                                "jenis_kelamin": e_gender,
                                "pendidikan_terakhir": e_pendidikan,
                                "pengalaman_bulan": int(e_exp),
                                "principal_lain": e_principal.strip() if e_principal.strip() else None,
                                "tanggal_join_g2g": e_join,
                            }

                            if not assert_distributor_write_access(cur_dist_code):
                                st.stop()

                            with st.spinner("Menyimpan perubahan..."):
                                ok_e, err_e = update_salesman_record(
                                    cur_nama, cur_dist_code, updated
                                )

                            if not ok_e:
                                st.error(f"Gagal menyimpan perubahan: {err_e}")
                            else:
                                new_nama = sanitize_salesman_name(e_nama)
                                if new_nama != cur_nama:
                                    try:
                                        creds2, proj2 = get_credentials()
                                        c2 = bigquery.Client(
                                            credentials=creds2, project=proj2
                                        )
                                        upd_map_q = f"""
                                            UPDATE `{MAPPING_TABLE}`
                                            SET salesman   = @new_nama,
                                                updated_at = @ts
                                            WHERE salesman_id      = @sid
                                              AND is_active         = TRUE
                                              AND UPPER(TRIM(distributor_code)) = UPPER(TRIM(@dist_code))
                                        """
                                        jc2 = bigquery.QueryJobConfig(
                                            query_parameters=[
                                                bigquery.ScalarQueryParameter("new_nama", "STRING", new_nama),
                                                bigquery.ScalarQueryParameter("ts", "STRING", datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")),
                                                bigquery.ScalarQueryParameter("sid", "STRING", sal_id),
                                                bigquery.ScalarQueryParameter("dist_code", "STRING", cur_dist_code),
                                            ]
                                        )
                                        c2.query(upd_map_q, job_config=jc2).result()
                                    except Exception:
                                        pass

                                st.success(
                                    f"✅ Info salesman **{new_nama}** (`{sal_id}`) berhasil diperbarui."
                                )
                                st.session_state.action_mode = None
                                _fetch_salesman_detail.clear()
                                st.cache_data.clear()
                                st.session_state.pop("salesman_df", None)
                                st.session_state.pop("_cached_dist", None)
                                st.session_state.pop("pjp_salesman_df", None)
                                st.session_state.pop("_pjp_cached_dist", None)
                                st.session_state.pop("pjp_salesman_all_df", None)
                                st.rerun()

            # ── Inline Reactivate / Replace Panels ────────────────────────────
            # Both keep the existing Salesman ID (salesman_lifecycle.py): the first puts
            # the same person back, the second hands the ID to a new person. Admin-only
            # "Pindah Salesman" is the third, separate action (different distributor).
            if (salesman_lifecycle.ACTION_REACTIVATE in actions
                    and st.session_state.action_mode == ("reactivate", sal_id)):
                _render_reactivate_panel(row, selected_dist_code)

            if (salesman_lifecycle.ACTION_REPLACE in actions
                    and st.session_state.action_mode == ("replace", sal_id)):
                _render_replace_panel(row, selected_dist_code, selected_dist_name)
            elif st.session_state.action_mode != ("replace", sal_id):
                # Leaving the panel drops its unconfirmed review, so reopening it starts
                # from a fresh read instead of a stale plan.
                st.session_state.pop(f"replace_pending_{sal_id}", None)

            # ── Inline Deactivate Panel ───────────────────────────────────────
            if (salesman_lifecycle.ACTION_DEACTIVATE in actions
                    and st.session_state.action_mode == ("deactivate", sal_id)):
                with st.container(border=True):
                    st.markdown(f"#### ❌ Non-Aktifkan — `{sal_id}`")
                    st.warning(
                        f"Anda akan menonaktifkan **{row.get('nama_salesman', sal_id)}**. "
                        "Tindakan ini akan menandai mapping sebagai tidak aktif."
                    )
                    dcols = st.columns([3, 1])
                    confirm = dcols[0].checkbox(
                        f"Saya konfirmasi ingin menonaktifkan salesman ini",
                        key=f"confirm_deact_{sal_id}",
                    )
                    if dcols[1].button(
                        "❌ Non-Aktifkan",
                        key=f"do_deact_{sal_id}",
                        type="primary",
                        disabled=not confirm,
                        use_container_width=True,
                    ):
                        if not assert_distributor_write_access(selected_dist_code):
                            st.stop()

                        with st.spinner("Menonaktifkan salesman..."):
                            ok_d, err_d = deactivate_salesman_mapping(sal_id)
                        if ok_d:
                            st.success(
                                f"✅ Salesman **{row.get('nama_salesman', sal_id)}** (`{sal_id}`) berhasil dinonaktifkan."
                            )
                            st.session_state.action_mode = None
                            st.cache_data.clear()
                            st.session_state.pop("salesman_df", None)
                            st.session_state.pop("_cached_dist", None)
                            st.session_state.pop("pjp_salesman_df", None)
                            st.session_state.pop("_pjp_cached_dist", None)
                            st.session_state.pop("pjp_salesman_all_df", None)
                            st.rerun()
                        else:
                            st.error(f"Gagal menonaktifkan salesman: {err_d}")

            st.divider()

    else:
        st.info("Belum ada data salesman untuk distributor ini.")

    # ── Add New Salesman ───────────────────────────────────────────────────────
    st.markdown("---")
    if "show_add_form" not in st.session_state:
        st.session_state.show_add_form = False

    add_btn_label = (
        "➕ Tambah Salesman Baru"
        if not st.session_state.show_add_form
        else "✖ Tutup Form Tambah"
    )
    if st.button(add_btn_label, type="primary", use_container_width=True):
        st.session_state.show_add_form = not st.session_state.show_add_form
        st.session_state.action_mode = None
        st.rerun()

    if st.session_state.show_add_form:
        with st.container(border=True):
            st.subheader("➕ Tambah Salesman Baru")
            st.info(
                "Sistem akan otomatis membuat **Salesman ID** baru berdasarkan:\n"
                "`Tipe Salesman + Kode Distributor + Nomor Urut`"
            )
            st.warning(
                "**Salesman pindahan dari distributor lain?** Jangan ditambahkan sebagai "
                "salesman baru — itu akan membuat ID baru dan membuat satu orang punya dua ID. "
                "Minta administrator memindahkannya lewat Admin → **🔀 Pindah Salesman** "
                "agar Salesman ID lama tetap dipakai.\n\n"
                "**Menggantikan salesman yang resign, atau orang lama kembali?** Jangan tambah "
                "baru — pakai **🔄 Ganti** (orang baru memakai ID lama) atau **♻️ Aktifkan** "
                "(orang yang sama) pada ID-nya di daftar di atas."
            )
            salesman_type_add = st.selectbox(
                "Tipe Salesman *", SALESMAN_TYPES, key="add_type_bottom"
            )
            try:
                preview_id = generate_salesman_id(selected_dist_code, salesman_type_add)
            except Exception as e:
                st.error(
                    f"Gagal membuat nomor ID salesman dari BigQuery: {e}\n\n"
                    "Tidak ada data yang disimpan. Silakan muat ulang halaman dan coba lagi."
                )
                st.stop()
            st.info(f"ID yang akan dibuat: **`{preview_id}`**")

            with st.form("form_add_salesman_bottom"):
                st.markdown("**Data Salesman**")
                fields_add = _render_salesman_form_fields("add_bottom")
                submitted_add = st.form_submit_button(
                    "✅ Simpan Salesman Baru", type="primary"
                )

            if submitted_add:
                errs = _validate_salesman_fields(fields_add)
                # The same name already on this distributor's roster as a DEACTIVATED
                # ID: adding it would mint a second ID for one person. Send the user to
                # Aktifkan Kembali instead (the roster is the session copy; the write
                # itself re-checks against fresh data).
                reusable_ids = salesman_lifecycle.find_reusable_inactive_ids(
                    st.session_state.salesman_df.to_dict("records"),
                    fields_add["nama"], selected_dist_code)
                if errs:
                    for e in errs:
                        st.error(e)
                elif reusable_ids:
                    st.error(
                        f"**{sanitize_salesman_name(fields_add['nama'])}** sudah terdaftar di "
                        f"distributor ini dengan ID nonaktif: {', '.join(f'`{i}`' for i in reusable_ids)}. "
                        "Jangan membuat ID baru — tekan **♻️ Aktifkan** pada ID tersebut di daftar "
                        "di atas (atau **🔄 Ganti** bila orangnya berbeda)."
                    )
                else:
                    sal_data_add = _build_salesman_data(
                        fields_add, dist_df, selected_dist_code, selected_dist_name
                    )
                    try:
                        salesman_id_new = generate_salesman_id(
                            selected_dist_code, salesman_type_add
                        )
                    except Exception as e:
                        st.error(
                            f"Gagal membuat nomor ID salesman dari BigQuery: {e}\n\n"
                            "Tidak ada data yang disimpan. Silakan coba lagi."
                        )
                        st.stop()
                    if not assert_distributor_write_access(selected_dist_code):
                        st.stop()

                    with st.spinner("Menyimpan data salesman..."):
                        ok_add, err_add = add_salesman_with_mapping(
                            sal_data_add,
                            salesman_id_new,
                            selected_dist_code,
                            salesman_type_add,
                            nama_salesman=sanitize_salesman_name(fields_add["nama"]),
                        )
                    if not ok_add:
                        st.error(err_add)
                    else:
                        st.success(
                            f"✅ Salesman baru berhasil ditambahkan!\n\n**ID Salesman: `{salesman_id_new}`**"
                        )
                        st.session_state.show_add_form = False
                        for key in [
                            "add_bottom_status",
                            "add_bottom_nama",
                            "add_bottom_hp",
                        ]:
                            st.session_state.pop(key, None)
                        st.cache_data.clear()
                        st.session_state.pop("salesman_df", None)
                        st.session_state.pop("_cached_dist", None)
                        st.session_state.pop("pjp_salesman_df", None)
                        st.session_state.pop("_pjp_cached_dist", None)
                        st.session_state.pop("pjp_salesman_all_df", None)
                        st.rerun()


# ══════════════════════════════════════════════════════════════════════════════
# PAGE: UPDATE PJP
# ══════════════════════════════════════════════════════════════════════════════

elif PAGES[selected_page] == "pjp_template":
    render_pjp_update_page()
