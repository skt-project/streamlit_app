"""Fake Google Sheets / GCS + data contoh. Tidak ada akses jaringan; semua nama & kode toko FIKTIF."""

from __future__ import annotations

import io
import socket
from datetime import UTC, datetime
from fractions import Fraction
from types import SimpleNamespace

import pytest
from google.api_core.exceptions import PreconditionFailed
from gspread.exceptions import WorksheetNotFound
from gspread.utils import a1_to_rowcol
from PIL import Image

from clients import build_services
from config import load_config

AT = datetime(2026, 12, 16, 3, 5, 9, tzinfo=UTC)  # 10:05:09 WIB

MASTER_GID = 301118018
JPEG_TYPE = "image/jpeg"


def master_row(code, name, asm, spv, target, region="Region Satu"):
    """Susunan kolom seperti tracker: A Region, C Kode, D Nama, G ASM, H SPV, T (indeks 19) sisa target."""
    row = [region, "Distributor Contoh", code, name, "", "GT", asm, spv]
    return row + [1] * 11 + [target, "-"]


# Seperti tracker: baris 1 judul + SUBTOTAL, header di baris 2, data mulai baris 3.
MASTER_HEADER = [
    "Region",
    "Distributor",
    "Kode Toko",
    "Nama Toko",
    "Grade Historical ",
    "Channel",
    "ASM",
    "SPV",
    *[f"Kolom {letter}" for letter in "IJKLMNOPQRS"],
    "Sisa Target Dec",
    "Status Eligible Reward",
]
MASTER_VALUES = [
    ["TRACKER CONTOH", "", 123456],
    MASTER_HEADER,
    master_row("ST001", "Toko Satu", "Asep Contoh", "Sari Spv", 0),
    master_row("st002", "Toko Dua", "Asep Contoh", "", 0.0),
    master_row("ST003", "Toko Tiga", " asep  contoh ", "Sari Spv", "0"),
    master_row("ST004", "Toko Empat", "Budi Contoh", "Rina Spv", 0, "Region Dua"),
    master_row("ST005", "Toko Lima", "NONE", "Rina Spv", 0, "Region Dua"),
    master_row("ST006", "", "Budi Contoh", "Rina Spv", 0, "Region Dua"),
    master_row("ST007", "Toko Tujuh", "Asep Contoh", "Sari Spv", 5000),
    master_row("ST008", "Toko Delapan", "Asep Contoh", "Sari Spv", ""),
    master_row("ST009", "Toko Sembilan", "Asep Contoh", "Sari Spv", "-"),
    master_row("ST010", "Toko Sepuluh", "Asep Contoh", "Sari Spv", False),
    master_row("ST011", "Toko Sebelas", "Asep Contoh", "Sari Spv", 0.4),
    master_row("ST012", "Toko Dua Belas", "Cici Contoh", "Tono Spv", 100),
    master_row("ST001", "Toko Satu Dobel", "Asep Contoh", "Sari Spv", 0),
    [""],
]


@pytest.fixture(autouse=True)
def no_real_google(monkeypatch):
    """Gagalkan test yang mencoba keluar jaringan; kredensial mesin developer juga disembunyikan."""
    real_connect = socket.socket.connect

    def guarded(sock, address):
        if isinstance(address, tuple) and address[0] not in ("127.0.0.1", "::1", "localhost"):
            raise RuntimeError(f"Test tidak boleh mengakses jaringan: {address[0]}")
        return real_connect(sock, address)

    monkeypatch.setattr(socket.socket, "connect", guarded)
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.delenv("GOOGLE_SERVICE_ACCOUNT_JSON", raising=False)


class FakeWorksheet:
    _next_id = 100

    def __init__(self, title, values=None, col_count=26):
        self.title = title
        self.values = [list(r) for r in (values or [])]
        self.col_count = col_count
        self.calls = []
        self.fail_read = None  # exception yang dilempar saat membaca
        self.fail_append = None  # exception sebelum baris ditulis
        self.fail_after_append = None  # baris tertulis tetapi respons gagal (mis. timeout)
        self.fail_link = False
        FakeWorksheet._next_id += 1
        self.id = FakeWorksheet._next_id

    def _check_read(self):
        if self.fail_read:
            raise self.fail_read

    def get_all_values(self, value_render_option=None):
        self._check_read()
        self.calls.append(("get_all_values", value_render_option))
        return [list(r) for r in self.values]

    def get(self, range_name):
        self._check_read()
        self.calls.append(("get", range_name))
        return [list(r) for r in self.values]

    def row_values(self, n):
        self._check_read()
        return list(self.values[n - 1]) if len(self.values) >= n else []

    def add_cols(self, n):
        self.col_count += n

    def update(self, range_name, values, value_input_option=None):
        """Tulis grid nilai mulai dari sel kiri-atas range (A1 / I5 / A1:L1)."""
        self.calls.append(("update", range_name, value_input_option))
        if value_input_option == "USER_ENTERED" and self.fail_link:
            raise RuntimeError("link gagal")
        row, col = a1_to_rowcol(range_name.split(":")[0])
        for r_off, vals in enumerate(values):
            assert col - 1 + len(vals) <= self.col_count, "melebihi lebar grid"
            while len(self.values) < row + r_off:
                self.values.append([])
            target = self.values[row + r_off - 1]
            for c_off, v in enumerate(vals):
                while len(target) < col + c_off:
                    target.append("")
                target[col + c_off - 1] = v

    def append_rows(self, rows, value_input_option=None, insert_data_option=None, table_range=None):
        self.calls.append(("append", value_input_option, insert_data_option, table_range))
        if self.fail_append:
            raise self.fail_append
        first = len(self.values) + 1
        self.values.extend(list(r) for r in rows)
        if self.fail_after_append:
            raise self.fail_after_append
        return {"updates": {"updatedRange": f"'{self.title}'!A{first}:L{len(self.values)}"}}


class FakeSpreadsheet:
    def __init__(self, sheets=None):
        self.sheets = {ws.title: ws for ws in (sheets or [])}
        self.fail_format = False
        self.batch_requests = []

    def batch_update(self, body):
        if self.fail_format:
            raise RuntimeError("format gagal")
        self.batch_requests.extend(body["requests"])

    def worksheet(self, title):
        if title not in self.sheets:
            raise WorksheetNotFound(title)
        return self.sheets[title]

    def get_worksheet_by_id(self, gid):
        found = next((ws for ws in self.sheets.values() if ws.id == gid), None)
        if found is None:
            raise WorksheetNotFound(f"id {gid} not found")
        return found

    def add_worksheet(self, title, rows, cols):
        ws = FakeWorksheet(title, col_count=cols)
        self.sheets[title] = ws
        return ws


class FakeGC:
    def __init__(self, books):
        self.books = books
        self.fail = None

    def open_by_key(self, key):
        if self.fail:
            raise self.fail
        if key not in self.books:
            raise PermissionError(key)
        return self.books[key]


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket = bucket
        self.name = name
        self.metadata = None

    def upload_from_string(self, data, content_type=None, if_generation_match=None):
        if self.bucket.fail:
            raise self.bucket.fail
        if if_generation_match == 0 and self.name in self.bucket.objects:
            raise PreconditionFailed("exists")
        self.bucket.objects[self.name] = {
            "data": data,
            "content_type": content_type,
            "metadata": self.metadata,
            "if_generation_match": if_generation_match,
        }


class FakeBucket:
    def __init__(self):
        self.objects = {}
        self.fail = None

    def blob(self, name):
        return FakeBlob(self, name)


class FakeStorageClient:
    def __init__(self):
        self.buckets = {}

    def bucket(self, name):
        return self.buckets.setdefault(name, FakeBucket())


def make_jpeg(size=(320, 200), gps=None, taken=None, fmt="JPEG") -> bytes:
    img = Image.new("RGB", size, (30, 120, 200))
    buf = io.BytesIO()
    kwargs = {}
    if gps or taken:
        exif = Image.Exif()
        if taken:
            exif.get_ifd(0x8769)[36867] = taken
        if gps:
            lat, lon = gps

            def dms(v):
                v = abs(v)
                d = int(v)
                m = int((v - d) * 60)
                s = Fraction(round(((v - d) * 60 - m) * 60 * 1000), 1000)
                return (Fraction(d), Fraction(m), s)

            exif.get_ifd(0x8825).update(
                {1: "S" if lat < 0 else "N", 2: dms(lat), 3: "W" if lon < 0 else "E", 4: dms(lon)}
            )
        kwargs["exif"] = exif.tobytes()
    img.save(buf, format=fmt, **kwargs)
    return buf.getvalue()


def make_secrets(storage=True, **app):
    secrets = {"app": {"output_sheet_id": "out", "master_sheet_id": "master", **app}}
    if storage:
        secrets["storage"] = {"enabled": True, "bucket": "bkt", "prefix": "uploads"}
    return secrets


def make_world(secrets=None, master_values=None):
    """Aplikasi lengkap di atas Google palsu."""
    cfg = load_config(secrets or make_secrets())
    master_ws = FakeWorksheet("Pencapaian", [list(r) for r in master_values or MASTER_VALUES])
    master_ws.id = MASTER_GID
    out = FakeSpreadsheet()
    gc = FakeGC({"master": FakeSpreadsheet([master_ws]), "out": out})
    storage = FakeStorageClient()
    backends = build_services(cfg, gc, storage, "sa@test.invalid")
    backends.submitter.clock = lambda: AT
    return SimpleNamespace(
        backends=backends, config=cfg, gc=gc, out=out, master_ws=master_ws, bucket=storage.bucket("bkt")
    )


@pytest.fixture
def world():
    return make_world()


@pytest.fixture
def master_values():
    return [list(r) for r in MASTER_VALUES]
