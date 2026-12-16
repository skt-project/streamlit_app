"""Kredensial + client Google. Key dibaca dari Secrets atau environment variable, tidak pernah dari kode."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import google.auth
import gspread
from google.auth import compute_engine
from google.auth.exceptions import DefaultCredentialsError, RefreshError, TransportError
from google.auth.transport.requests import Request
from google.cloud import storage
from google.oauth2 import service_account

from config import AppConfig, load_config
from errors import ConfigError, GoogleConnectionError
from evidence import GcsEvidence
from master_data import MasterData, load_master
from responses import ResponseSheet
from service import Submitter

log = logging.getLogger("facerinna_war.clients")

SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets"
STORAGE_SCOPE = "https://www.googleapis.com/auth/devstorage.read_write"
ENV_JSON = "GOOGLE_SERVICE_ACCOUNT_JSON"
HTTP_TIMEOUT_SECONDS = 60


def _from_json(raw: str, where: str) -> dict:
    try:
        # strict=False: newline asli di dalam private_key (akibat kutip TOML) tetap diterima
        info = json.loads(raw, strict=False)
    except ValueError:
        # `from None`: exception asli menyimpan seluruh isi JSON (termasuk private key)
        raise ConfigError(f"{where} bukan JSON yang valid.") from None
    if not isinstance(info, dict):
        raise ConfigError(f"{where} harus berisi objek JSON service account.")
    return info


def service_account_info(secrets: Mapping[str, Any], env: Mapping[str, str]) -> dict | None:
    """Urutan: [google] service_account_json -> [gcp_service_account] -> env. None = pakai ADC."""
    google_section = secrets.get("google") or {}
    raw = google_section.get("service_account_json")
    table = secrets.get("gcp_service_account")
    if raw and str(raw).strip():
        info, where = _from_json(str(raw).strip(), "[google] service_account_json"), "[google] service_account_json"
    elif table:  # blok yang tidak lengkap dilaporkan, bukan dilewati diam-diam
        info, where = dict(table), "[gcp_service_account]"
    elif env.get(ENV_JSON):
        info, where = _from_json(env[ENV_JSON], f"Environment {ENV_JSON}"), f"Environment {ENV_JSON}"
    else:
        return None
    missing = [k for k in ("client_email", "private_key", "token_uri") if not info.get(k)]
    if missing:
        raise ConfigError(f"{where} tidak lengkap: {', '.join(missing)}.")
    info["private_key"] = str(info["private_key"]).replace("\\n", "\n")
    # Aplikasi ini hanya memakai Google Cloud publik (URL gspread pun tetap googleapis.com). Nilai
    # universe_domain yang salah ketik lolos untuk Sheets tetapi membuat client Storage gagal dibuat.
    info.pop("universe_domain", None)
    return info


def load_credentials(secrets: Mapping[str, Any], env: Mapping[str, str], scopes: list[str]):
    """Kembalikan (credentials, project_id, email)."""
    info = service_account_info(secrets, env)
    if info:
        try:
            creds = service_account.Credentials.from_service_account_info(info, scopes=scopes)
        except Exception as exc:
            log.error("Key service account ditolak parser: %s", exc.__class__.__name__)
            raise ConfigError("Key service account tidak valid (periksa private_key di Secrets).") from None
        return creds, info.get("project_id"), info["client_email"]
    try:
        creds, project = google.auth.default(scopes=scopes)
        if isinstance(creds, compute_engine.Credentials):
            # Akun bawaan server. Di hosting yang akunnya tidak bisa dipakai (mis. Streamlit Cloud) ini
            # baru gagal belakangan dengan error yang menyesatkan, jadi dicoba sekarang.
            creds.refresh(Request())
            _ = creds.universe_domain
    except (DefaultCredentialsError, RefreshError, TransportError):
        sections = ", ".join(sorted(secrets)) or "tidak ada"  # hanya nama bagian, tidak pernah isinya
        raise ConfigError(
            "Credential Google belum dikonfigurasi: key service account tidak ditemukan (email saja tidak "
            f"cukup). Bagian yang terbaca di Secrets: {sections}. Isi [google] service_account_json atau "
            f"tambahkan blok [gcp_service_account], lalu Reboot app. Di server sendiri bisa juga memakai "
            f"environment {ENV_JSON} / GOOGLE_APPLICATION_CREDENTIALS."
        ) from None
    return creds, project, getattr(creds, "service_account_email", "")


@dataclass
class Backends:
    config: AppConfig
    gc: Any
    responses: ResponseSheet
    submitter: Submitter
    load_master: Callable[[], MasterData]  # baca tab master langsung (tanpa cache)
    account: str = ""  # email service account, untuk petunjuk "share ke ..."
    storage_problem: str = ""  # terisi bila foto tidak bisa disimpan

    @property
    def photo_available(self) -> bool:
        return self.submitter.evidence is not None


class _OpenOnce:
    """Buka tiap spreadsheet sekali saja (menghemat kuota baca Sheets API)."""

    def __init__(self, gc: Any):
        self._gc = gc
        self._books: dict[str, Any] = {}

    def open_by_key(self, key: str) -> Any:
        if key not in self._books:
            self._books[key] = self._gc.open_by_key(key)
        return self._books[key]


def build_services(
    cfg: AppConfig, gc: Any, storage_client: Any = None, account: str = "", storage_error: str = ""
) -> Backends:
    """Rangkai layanan dari client yang sudah jadi (dipakai aplikasi dan test)."""
    account = account or cfg.service_account_email
    responses = ResponseSheet(
        lambda: gc.open_by_key(cfg.output_sheet_id),
        cfg.output_worksheet,
        cfg.columns,
        create_missing=cfg.create_output_worksheet,
        link_paths=cfg.storage.link_path,
        account=account,
    )
    evidence = None
    problem = cfg.storage.problem()
    if not problem and storage_client is not None:
        evidence = GcsEvidence(storage_client, cfg.storage.bucket, cfg.storage.prefix)
    elif not problem:
        problem = f"client Storage gagal dibuat ({storage_error or 'penyebab tidak diketahui'})"

    master_books = _OpenOnce(gc)

    def fetch_master() -> MasterData:
        return load_master(
            master_books,
            cfg.master_sheet_id,
            cfg.master_fields,
            gid=cfg.master_worksheet_gid,
            worksheet=cfg.master_worksheet,
            eligibility_column=cfg.eligibility_column,
            account=account,
        )

    submitter = Submitter(responses, evidence, config=cfg, load_master=fetch_master)
    return Backends(
        config=cfg,
        gc=gc,
        responses=responses,
        submitter=submitter,
        load_master=fetch_master,
        account=account,
        storage_problem=problem,
    )


def build_backends(secrets: Mapping[str, Any], env: Mapping[str, str] | None = None) -> Backends:
    env = os.environ if env is None else env
    cfg = load_config(secrets)  # dulu: pesan konfigurasi tanpa butuh key
    use_storage = not cfg.storage.problem()
    scopes = [SHEETS_SCOPE] + ([STORAGE_SCOPE] if use_storage else [])
    creds, project, email = load_credentials(secrets, env, scopes)
    if cfg.service_account_email and email and email != cfg.service_account_email and email != "default":
        log.warning("Key yang dipakai milik akun lain daripada [google] service_account_email")
    try:
        gc = gspread.authorize(creds)
        gc.set_timeout(HTTP_TIMEOUT_SECONDS)
    except Exception as exc:
        log.error("Client Sheets gagal dibuat: %s", exc.__class__.__name__)
        raise GoogleConnectionError("Tidak bisa membuat koneksi ke Google Sheets.") from None
    storage_client, storage_error = None, ""
    if use_storage:
        try:
            storage_client = storage.Client(project=project or None, credentials=creds)
        except Exception as exc:  # aplikasi akan menampilkan nama errornya
            storage_error = exc.__class__.__name__  # hanya nama: isi pesan bisa memuat potongan secret
            log.error("Client Storage gagal dibuat: %s", storage_error)
    account = email if email and email != "default" else ""
    return build_services(cfg, gc, storage_client, account, storage_error)
