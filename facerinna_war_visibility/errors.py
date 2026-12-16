"""Jenis error aplikasi. Pesan semua kelas di sini AMAN ditampilkan ke user.

Detail teknis (traceback, pesan asli Google) hanya masuk log server.
"""

from __future__ import annotations

import requests
from google.auth.exceptions import RefreshError, TransportError
from gspread.exceptions import SpreadsheetNotFound


class AppError(Exception):
    """Dasar semua error aplikasi."""


class ConfigError(AppError):
    """Secrets / konfigurasi belum lengkap atau tidak valid."""


class GoogleConnectionError(AppError):
    """Client Google tidak bisa dibuat."""


class SubmitRejected(AppError):
    """Input tidak valid; tidak ada yang disimpan."""


class StoreNotAllowed(SubmitRejected):
    """Toko tidak boleh disubmit menurut data master saat ini (daftar di layar perlu dimuat ulang)."""


class MasterDataError(AppError):
    """Spreadsheet master tidak bisa dibaca atau strukturnya tidak sesuai."""


class SheetError(AppError):
    """Masalah pada spreadsheet hasil."""


class SheetReadError(SheetError):
    """Tab hasil tidak bisa dibuka / dibaca."""


class SheetHeaderError(SheetError):
    """Header tab hasil tidak sesuai; tidak ada data yang ditulis."""


class SheetWriteError(SheetError):
    """Gagal menambah baris ke tab hasil."""


class StorageError(AppError):
    """Upload foto gagal."""


class SubmitFailed(AppError):
    """Submit gagal di tengah jalan. `photo_saved` = foto sudah tersimpan tetapi baris belum tercatat."""

    def __init__(self, message: str, photo_saved: bool = False):
        super().__init__(message)
        self.photo_saved = photo_saved


def explain_google_error(exc: BaseException, account: str = "", role: str = "Viewer") -> str:
    """Ubah exception Google menjadi kalimat yang aman untuk user (pesan asli tidak diteruskan)."""
    if isinstance(exc, RefreshError):
        return "Credential service account ditolak Google (periksa key di Secrets)."
    if isinstance(exc, (TransportError, requests.ConnectionError, requests.Timeout, ConnectionError, TimeoutError)):
        return "Koneksi ke Google bermasalah. Coba lagi sebentar."
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if status == 429:
        return "Google sedang membatasi jumlah permintaan. Tunggu 1 menit lalu coba lagi."
    if isinstance(exc, (PermissionError, SpreadsheetNotFound)) or status in (403, 404):
        target = f" {account}" if account else ""
        return f"Spreadsheet tidak ditemukan atau belum di-share ke service account{target} sebagai {role}."
    return f"Layanan Google mengembalikan error ({exc.__class__.__name__})."
