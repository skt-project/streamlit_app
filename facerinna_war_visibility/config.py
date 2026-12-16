"""Baca dan validasi konfigurasi dari Streamlit Secrets. Tidak ada ID spreadsheet atau kredensial di kode."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Any

import fields
from errors import ConfigError

DEFAULT_TITLE = "Form Submission Visibility Facerinna War Q4"
DEFAULT_OUTPUT_WORKSHEET = "INPUT_LOG"
DEFAULT_STORAGE_PREFIX = "facerinna_war_visibility"
# Tab master di tracker Facerinna War ("Pencapaian Toko FR War Q4"). ID spreadsheet TIDAK ditulis di kode.
DEFAULT_MASTER_WORKSHEET_GID = 301118018
# Toko hanya boleh dipilih bila kolom ini (berdasarkan POSISI, bukan judul) bernilai 0.
DEFAULT_ELIGIBILITY_COLUMN = "T"

_SHEET_URL_RE = re.compile(r"/spreadsheets/(?:u/\d+/)?d/(?!e/)([A-Za-z0-9_-]+)")
_SHEET_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_COLUMN_RE = re.compile(r"^[A-Z]{1,3}$")
_HEADER_SUFFIX = "_header"
_APP_KEYS = frozenset(
    {
        "output_sheet_id",
        "output_worksheet",
        "create_output_worksheet",
        "master_sheet_id",
        "master_worksheet",
        "master_worksheet_gid",
        "eligibility_column",
        "title",
        "max_photo_mb",
        "master_cache_ttl",
        "status_cache_ttl",
        "duplicate_window_seconds",
        "required_inputs",
    }
)


@dataclass(frozen=True)
class StorageConfig:
    enabled: bool = False
    bucket: str = ""
    prefix: str = DEFAULT_STORAGE_PREFIX
    link_path: bool = True  # sel path foto dibuat link yang bisa diklik

    def problem(self) -> str:
        """Alasan storage tidak bisa dipakai, atau "" bila konfigurasinya lengkap."""
        if not self.enabled:
            return "[storage] enabled = false"
        if not self.bucket:
            return "[storage] bucket belum diisi"
        if not _BUCKET_RE.match(self.bucket):
            return "[storage] bucket bukan nama bucket GCS yang valid"
        return ""


@dataclass(frozen=True)
class AppConfig:
    output_sheet_id: str
    master_sheet_id: str
    output_worksheet: str = DEFAULT_OUTPUT_WORKSHEET
    master_worksheet_gid: int | None = DEFAULT_MASTER_WORKSHEET_GID  # None = tab dipilih dari namanya
    master_worksheet: str = ""  # nama tab master (alternatif dari gid)
    eligibility_column: str = DEFAULT_ELIGIBILITY_COLUMN
    create_output_worksheet: bool = True
    title: str = DEFAULT_TITLE
    max_photo_mb: int = 10
    master_cache_ttl: int = 300
    status_cache_ttl: int = 60
    duplicate_window_seconds: int = 600
    service_account_email: str = ""
    storage: StorageConfig = field(default_factory=StorageConfig)
    master_fields: tuple[fields.MasterField, ...] = ()
    input_fields: tuple[fields.InputField, ...] = ()
    columns: tuple[fields.OutputColumn, ...] = ()

    def label(self, master_key: str) -> str:
        return next((f.label for f in self.master_fields if f.key == master_key), master_key)


def extract_sheet_id(value: str, name: str = "sheet_id") -> str:
    """Terima ID polos atau URL Google Sheets lengkap, kembalikan ID-nya ("" bila kosong)."""
    value = str(value or "").strip()
    if not value:
        return ""
    match = _SHEET_URL_RE.search(value)
    if match:
        return match.group(1)
    if _SHEET_ID_RE.match(value):
        return value
    raise ConfigError(
        f"{name} harus berupa ID spreadsheet atau URL Google Sheets (https://docs.google.com/spreadsheets/d/<ID>/...)."
    )


def _section(secrets: Mapping[str, Any], name: str) -> dict:
    value = secrets.get(name) or {}
    if not hasattr(value, "items"):
        raise ConfigError(f"Secrets [{name}] harus berupa tabel.")
    return dict(value)


def _flag(value: Any, label: str) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "1", "yes"):
        return True
    if text in ("false", "0", "no", ""):
        return False
    raise ConfigError(f"{label} harus true atau false.")


def _int(value: Any, label: str, minimum: int, maximum: int) -> int:
    try:
        number = int(str(value).strip())
    except ValueError:
        raise ConfigError(f"{label} harus berupa angka bulat.") from None
    if not minimum <= number <= maximum:
        raise ConfigError(f"{label} harus antara {minimum} dan {maximum}.")
    return number


def _master_tab(app: Mapping[str, Any]) -> tuple[int | None, str]:
    """(gid, nama). Salah satu saja; bila keduanya kosong dipakai gid default."""
    name = str(app.get("master_worksheet") or "").strip()
    raw = app.get("master_worksheet_gid")
    gid = None if raw is None or str(raw).strip() == "" else _int(raw, "master_worksheet_gid", 0, 2**31 - 1)
    if gid is not None and name:
        raise ConfigError("Isi salah satu saja: [app] master_worksheet_gid atau master_worksheet.")
    if gid is None and not name:
        gid = DEFAULT_MASTER_WORKSHEET_GID
    return gid, name


def _column_letter(value: Any) -> str:
    letter = str(value or DEFAULT_ELIGIBILITY_COLUMN).strip().upper()
    if not _COLUMN_RE.match(letter):
        raise ConfigError("eligibility_column harus huruf kolom spreadsheet, misalnya T.")
    return letter


def _names(value: Any, label: str, valid: tuple[str, ...]) -> list[str]:
    """Daftar key dari list TOML atau teks "a, b"."""
    items = value.split(",") if isinstance(value, str) else list(value or [])
    out = [str(v).strip() for v in items if str(v).strip()]
    unknown = [v for v in out if v not in valid]
    if unknown:
        raise ConfigError(f"{label} berisi field tidak dikenal: {', '.join(unknown)}. Pilihan: {', '.join(valid)}.")
    return out


def _reject_unknown(section: Mapping[str, Any], valid, label: str) -> None:
    unknown = sorted(set(section) - set(valid))
    if unknown:
        raise ConfigError(
            f"Secrets {label} berisi key tidak dikenal: {', '.join(unknown)}. Pilihan: {', '.join(sorted(valid))}."
        )


def _master_fields(overrides: dict, labels: dict) -> tuple[fields.MasterField, ...]:
    keys = tuple(f.key for f in fields.MASTER_FIELDS)
    _reject_unknown(overrides, {f"{k}{_HEADER_SUFFIX}" for k in keys} | {"optional"}, "[fields]")
    optional = _names(
        overrides.get("optional"), "[fields] optional", tuple(k for k in keys if k not in fields.CORE_MASTER_KEYS)
    )
    out = []
    for f in fields.MASTER_FIELDS:
        header = str(overrides.get(f.key + _HEADER_SUFFIX) or "").strip()
        if header:
            f = replace(f, header=header, aliases=())  # judul diisi sendiri -> tidak menebak alias
        if f.key in optional:
            f = replace(f, required_column=False)
        out.append(replace(f, label=str(labels.get(f.key) or f.label)))
    return tuple(out)


def _input_fields(required: Any, labels: dict) -> tuple[fields.InputField, ...]:
    keys = tuple(f.key for f in fields.INPUT_FIELDS)
    wanted = None if required is None else _names(required, "[app] required_inputs", keys)
    out = []
    for f in fields.INPUT_FIELDS:
        if wanted is not None:
            f = replace(f, required=f.key in wanted)
        out.append(replace(f, label=str(labels.get(f.key) or f.label)))
    return tuple(out)


def _columns(headers: dict) -> tuple[fields.OutputColumn, ...]:
    _reject_unknown(headers, {c.key for c in fields.OUTPUT_FIELDS}, "[output_headers]")
    return tuple(replace(c, header=" ".join(str(headers.get(c.key) or c.header).split())) for c in fields.OUTPUT_FIELDS)


def check_field_definitions(master_fields, input_fields, columns) -> None:
    """Tangkap salah ketik di fields.py / Secrets sebelum ada data yang ditulis."""
    for label, keys in (
        ("MASTER_FIELDS", [f.key for f in master_fields]),
        ("INPUT_FIELDS", [f.key for f in input_fields]),
        ("OUTPUT_FIELDS", [c.key for c in columns]),
    ):
        if len(keys) != len(set(keys)):
            raise ConfigError(f"{label} punya key ganda.")
    headers = [c.header.casefold() for c in columns]
    if len(headers) != len(set(headers)) or not all(headers):
        raise ConfigError("Judul kolom hasil tidak boleh kosong atau ganda (cek [output_headers]).")
    master_keys = {f.key for f in master_fields}
    for f in input_fields:
        if f.kind not in fields.INPUT_KINDS:
            raise ConfigError(f"Isian '{f.key}': kind '{f.kind}' tidak dikenal.")
        if f.kind == "select" and not f.options:
            raise ConfigError(f"Isian '{f.key}': kind select butuh options.")
        if f.prefill and f.prefill not in master_keys:
            raise ConfigError(f"Isian '{f.key}': prefill '{f.prefill}' tidak ada di MASTER_FIELDS.")
    valid = {
        "store": master_keys,
        "input": {f.key for f in input_fields},
        "meta": set(fields.META_SOURCES),
        "photo": set(fields.PHOTO_SOURCES),
    }
    for c in columns:
        space, _, key = c.source.partition(".")
        if key not in valid.get(space, set()):
            raise ConfigError(f"Kolom hasil '{c.key}': source '{c.source}' tidak dikenal.")


def load_config(secrets: Mapping[str, Any]) -> AppConfig:
    app = _section(secrets, "app")
    google = _section(secrets, "google")
    storage = _section(secrets, "storage")
    labels = _section(secrets, "labels")
    _reject_unknown(app, _APP_KEYS, "[app]")
    _reject_unknown(storage, {"enabled", "bucket", "prefix", "link_path"}, "[storage]")

    def text(key: str, default: str = "") -> str:
        return str(app.get(key, default) or default).strip()

    master_fields = _master_fields(_section(secrets, "fields"), labels)
    input_fields = _input_fields(app.get("required_inputs"), labels)
    _reject_unknown(labels, {f.key for f in master_fields} | {f.key for f in input_fields}, "[labels]")
    columns = _columns(_section(secrets, "output_headers"))
    check_field_definitions(master_fields, input_fields, columns)

    gid, tab_name = _master_tab(app)
    cfg = AppConfig(
        output_sheet_id=extract_sheet_id(text("output_sheet_id"), "output_sheet_id"),
        master_sheet_id=extract_sheet_id(text("master_sheet_id"), "master_sheet_id"),
        output_worksheet=text("output_worksheet", DEFAULT_OUTPUT_WORKSHEET),
        master_worksheet_gid=gid,
        master_worksheet=tab_name,
        eligibility_column=_column_letter(app.get("eligibility_column")),
        create_output_worksheet=_flag(app.get("create_output_worksheet", True), "create_output_worksheet"),
        title=text("title", DEFAULT_TITLE),
        max_photo_mb=_int(app.get("max_photo_mb", 10), "max_photo_mb", 1, 200),
        master_cache_ttl=_int(app.get("master_cache_ttl", 300), "master_cache_ttl", 10, 86400),
        status_cache_ttl=_int(app.get("status_cache_ttl", 60), "status_cache_ttl", 5, 86400),
        duplicate_window_seconds=_int(app.get("duplicate_window_seconds", 600), "duplicate_window_seconds", 0, 86400),
        service_account_email=str(google.get("service_account_email") or "").strip(),
        storage=StorageConfig(
            enabled=_flag(storage.get("enabled", False), "[storage] enabled"),
            bucket=str(storage.get("bucket") or "").strip(),
            prefix=str(storage.get("prefix") or DEFAULT_STORAGE_PREFIX).strip(),
            link_path=_flag(storage.get("link_path", True), "[storage] link_path"),
        ),
        master_fields=master_fields,
        input_fields=input_fields,
        columns=columns,
    )
    missing = [k for k in ("output_sheet_id", "master_sheet_id") if not getattr(cfg, k)]
    if missing:
        raise ConfigError(
            f"{' dan '.join(missing)} belum dikonfigurasi. Isi di bagian [app] pada Secrets "
            "(lihat .streamlit/secrets.toml.example)."
        )
    if len(cfg.output_worksheet) > 100:
        raise ConfigError("output_worksheet maksimal 100 karakter.")
    if cfg.output_sheet_id == cfg.master_sheet_id:
        raise ConfigError("output_sheet_id dan master_sheet_id harus spreadsheet yang berbeda (cek tidak tertukar).")
    return cfg
