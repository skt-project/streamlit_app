"""SATU tempat untuk mengatur field: kolom master, isian form, dan kolom spreadsheet hasil.

- Kolom master baru  : tambah 1 entri di MASTER_FIELDS.
- Isian form baru    : tambah 1 entri di INPUT_FIELDS, lalu 1 entri di OUTPUT_FIELDS (paling BAWAH,
                       supaya data lama di spreadsheet tetap sejajar), lalu tulis judul kolom barunya
                       di baris 1 tab hasil. Format tab hasil saat ini sudah ditetapkan (6 kolom).

Modul lain membaca daftar ini lewat AppConfig. Nama kolom tidak ditulis di tempat lain.
Judul kolom dan label bisa diganti lewat Secrets ([fields], [output_headers], [labels]) tanpa ubah kode.
"""

from __future__ import annotations

from dataclasses import dataclass

# Field inti: aplikasi tidak bisa bekerja tanpa keduanya (dipakai untuk dropdown).
ASM = "asm"
STORE_CODE = "store_code"
CORE_MASTER_KEYS = (ASM, STORE_CODE)


@dataclass(frozen=True)
class MasterField:
    key: str
    header: str  # judul kolom default di spreadsheet master
    label: str  # label di layar
    aliases: tuple[str, ...] = ()  # hanya dipakai bila judul tidak diisi di Secrets
    required_column: bool = True  # kolomnya wajib ada di master
    required_value: bool = False  # isinya wajib ada agar toko bisa disubmit


MASTER_FIELDS: tuple[MasterField, ...] = (
    MasterField(ASM, "ASM", "Nama ASM", aliases=("Nama ASM", "ASM Name"), required_value=True),
    MasterField(
        STORE_CODE, "Kode Toko", "Kode Toko", aliases=("Kode ST Toko", "Store Code", "Cust ID"), required_value=True
    ),
    MasterField("store_name", "Nama Toko", "Nama Toko", aliases=("Store Name", "Customer Name"), required_value=True),
    MasterField("spv", "SPV", "Nama SPV", aliases=("Nama SPV", "SPV Name")),
    MasterField("region", "Region", "Region", aliases=("Nama Region",), required_column=False),
)

INPUT_KINDS = ("text", "textarea", "number", "select")


@dataclass(frozen=True)
class InputField:
    key: str
    label: str
    kind: str = "text"  # salah satu INPUT_KINDS
    required: bool = False
    max_len: int = 100
    prefill: str = ""  # key MASTER_FIELDS untuk nilai awal (boleh diubah user)
    options: tuple[str, ...] = ()  # pilihan untuk kind="select"
    placeholder: str = ""


INPUT_FIELDS: tuple[InputField, ...] = (
    InputField("spv", "Nama SPV", required=True, max_len=80, prefill="spv", placeholder="Nama SPV toko ini"),
    # Contoh isian baru (lihat catatan di atas):
    # InputField("catatan", "Catatan", kind="textarea", max_len=300),
)


@dataclass(frozen=True)
class OutputColumn:
    key: str
    header: str  # judul kolom di spreadsheet hasil
    source: str  # "store.<key>", "input.<key>", "meta.<nama>", "photo.<nama>"
    width: int = 150  # lebar kolom saat tab dibuat
    note: str = ""  # catatan di sel header saat tab dibuat


META_SOURCES = ("timestamp", "submission_id")
PHOTO_SOURCES = ("file_name", "gs_uri", "taken_at", "gps")

# Format tab hasil: 6 kolom ini, berurutan.
OUTPUT_FIELDS: tuple[OutputColumn, ...] = (
    OutputColumn("timestamp", "Timestamp", "meta.timestamp", 150, "Waktu submit (WIB), diisi otomatis."),
    OutputColumn("asm", "Nama ASM", "store.asm", 170, "ASM yang dipilih, sesuai data master."),
    OutputColumn("store_code", "KODE ST TOKO", "store.store_code", 125, "Kode toko dari data master."),
    OutputColumn("store_name", "NAMA TOKO", "store.store_name", 230, "Nama toko dari data master."),
    OutputColumn("spv", "NAMA SPV", "input.spv", 160, "Terisi dari master, boleh diubah user."),
    OutputColumn("gcs_path", "GCS Path", "photo.gs_uri", 420, "Lokasi foto gs://bucket/..."),
)
