"""Baca dan parsing tab master (satu baris per toko).

Baris header dicari di beberapa baris pertama (di tracker: baris 2; baris 1 berisi judul dan SUBTOTAL).
Judul kolom dibandingkan tanpa memperhatikan huruf besar/kecil dan spasi.

Kelayakan toko ditentukan oleh POSISI kolom (default T), bukan judulnya: hanya angka 0 yang lolos.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from gspread.exceptions import WorksheetNotFound
from gspread.utils import ValueRenderOption, a1_to_rowcol

import fields
from errors import MasterDataError, explain_google_error

log = logging.getLogger("facerinna_war.master")

HEADER_SCAN_ROWS = 15
# Isian kolom ASM yang berarti "belum ada ASM"; toko seperti ini tidak muncul di pilihan.
PLACEHOLDER_NAMES = frozenset({"none", "-", "--", "n/a", "na", "#n/a", "null", "#ref!", "#value!", "0"})
_INVISIBLE = ("​", "﻿")
_ZERO_TEXT = re.compile(r"[+-]?0+([.,]0+)?")
_NUMBER_TEXT = re.compile(r"[+-]?\d+([.,]\d+)*")


def clean(value: Any) -> str:
    """Rapikan spasi (termasuk non-breaking space) dan buang karakter tak terlihat."""
    text = str(value if value is not None else "")
    for ch in _INVISIBLE:
        text = text.replace(ch, "")
    return " ".join(text.split())


def norm(value: Any) -> str:
    return clean(value).casefold()


def cell_text(value: Any) -> str:
    """Nilai sel mentah (UNFORMATTED_VALUE) menjadi teks; angka bulat tanpa ".0"."""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return clean(value)


def is_zero(value: Any) -> bool:
    """True hanya untuk angka nol (0, 0.0, "0", "0,0"). Kosong, teks, dan FALSE bukan nol."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int | float):
        return value == 0
    return bool(_ZERO_TEXT.fullmatch(clean(value)))


def _is_number(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    return isinstance(value, int | float) or bool(_NUMBER_TEXT.fullmatch(clean(value)))


@dataclass(frozen=True)
class Store:
    values: Mapping[str, str]  # key MASTER_FIELDS -> nilai bersih
    sheet_row: int = 0
    eligible: bool = False  # kolom kelayakan bernilai 0

    def get(self, key: str) -> str:
        return self.values.get(key, "")

    @property
    def code(self) -> str:
        return self.get(fields.STORE_CODE)

    @property
    def asm(self) -> str:
        return self.get(fields.ASM)

    @property
    def name(self) -> str:
        return self.get("store_name")

    @property
    def label(self) -> str:
        return f"{self.code} · {self.name}" if self.name else self.code


@dataclass
class MasterData:
    stores: dict[str, Store]  # key = kode toko (huruf besar)
    worksheet: str = ""
    columns: dict[str, str] = field(default_factory=dict)  # key field -> judul kolom yang dipakai
    diagnostics: list[str] = field(default_factory=list)
    eligibility_column: str = ""  # huruf kolom kelayakan
    eligibility_header: str = ""  # judulnya (hanya untuk ditampilkan)

    @property
    def eligibility_rule(self) -> str:
        name = self.eligibility_header or f"kolom {self.eligibility_column}"
        return f"{name} = 0"

    def asm_names(self) -> list[str]:
        seen: dict[str, str] = {}
        for s in self.stores.values():
            if s.asm:
                seen.setdefault(s.asm.casefold(), s.asm)
        return sorted(seen.values(), key=str.casefold)

    def match_asm(self, value: str) -> str | None:
        key = norm(value)
        return next((n for n in self.asm_names() if n.casefold() == key), None)

    def stores_for(self, asm: str) -> list[Store]:
        key = norm(asm)
        if not key:
            return []
        return sorted(
            (s for s in self.stores.values() if s.asm.casefold() == key), key=lambda s: (s.name.casefold(), s.code)
        )

    def eligible_for(self, asm: str) -> list[Store]:
        """Toko yang boleh dipilih untuk ASM ini."""
        return [s for s in self.stores_for(asm) if s.eligible]

    def get(self, code: str) -> Store | None:
        return self.stores.get(clean(code).upper())


def match_header(row: Sequence[Any], master_fields: Sequence[fields.MasterField]) -> dict[str, int]:
    """{key field: indeks kolom} untuk judul yang ditemukan di satu baris."""
    cells = [norm(c) for c in row]
    used: set[int] = set()
    found: dict[str, int] = {}
    for f in master_fields:
        for name in (f.header, *f.aliases):
            idx = next((i for i, c in enumerate(cells) if c == norm(name) and i not in used), None)
            if idx is not None:
                found[f.key] = idx
                used.add(idx)
                break
    return found


def find_header(
    values: Sequence[Sequence[Any]], master_fields: Sequence[fields.MasterField]
) -> tuple[int, dict[str, int]] | None:
    """Baris dengan judul paling cocok di HEADER_SCAN_ROWS pertama, atau None bila tidak ada yang cocok."""
    best: tuple[int, dict[str, int]] | None = None
    for r, row in enumerate(values[:HEADER_SCAN_ROWS]):
        found = match_header(row, master_fields)
        if not any(k in found for k in fields.CORE_MASTER_KEYS):
            continue
        if best is None or len(found) > len(best[1]):
            best = (r, found)
    return best


def _missing(found: Mapping[str, int], master_fields: Sequence[fields.MasterField]) -> list[fields.MasterField]:
    return [f for f in master_fields if f.key not in found and f.required_column]


def _header_error(missing: Sequence[fields.MasterField], worksheet: str, row: Sequence[Any] | None) -> MasterDataError:
    wanted = "; ".join(f"'{f.header}' (ubah lewat [fields] {f.key}_header)" for f in missing)
    seen = [clean(c) for c in (row or []) if clean(c)]
    tail = f" Judul yang terbaca: {' | '.join(seen[:20])}." if seen else ""
    return MasterDataError(
        f"Kolom wajib tidak ditemukan di tab '{worksheet}': {wanted}. Samakan judul kolom di "
        f"spreadsheet master, atau ganti namanya di Secrets.{tail}"
    )


def parse_master(
    values: Sequence[Sequence[Any]],
    master_fields: Sequence[fields.MasterField],
    worksheet: str = "",
    eligibility_column: str = "T",
) -> MasterData:
    found = find_header(values, master_fields)
    if found is None:
        raise _header_error(_missing({}, master_fields), worksheet, None)
    header_index, pos = found
    header_row = values[header_index]
    missing = _missing(pos, master_fields)
    if missing:
        raise _header_error(missing, worksheet, header_row)

    check_at = a1_to_rowcol(f"{eligibility_column}1")[1] - 1
    if max(len(row) for row in values) <= check_at:
        raise MasterDataError(
            f"Kolom {eligibility_column} tidak ada di tab '{worksheet}', jadi kelayakan toko tidak bisa "
            "diperiksa. Cek tab master dan [app] eligibility_column."
        )

    def cell(row: Sequence[Any], i: int) -> Any:
        return row[i] if i < len(row) else ""

    stores: dict[str, Store] = {}
    duplicates = without_asm = numbers = 0
    for row_number, row in enumerate(values[header_index + 1 :], start=header_index + 2):
        record = {f.key: cell_text(cell(row, pos[f.key])) if f.key in pos else "" for f in master_fields}
        record[fields.STORE_CODE] = code = record[fields.STORE_CODE].upper()
        if not code:
            continue
        check = cell(row, check_at)
        numbers += _is_number(check)
        if code in stores:
            duplicates += 1
            if not is_zero(check):  # kode ganda: lolos hanya bila semua barisnya 0
                stores[code] = replace(stores[code], eligible=False)
            continue
        if record[fields.ASM].casefold() in PLACEHOLDER_NAMES:
            record[fields.ASM] = ""
        if not record[fields.ASM]:
            without_asm += 1
        stores[code] = Store(values=record, sheet_row=row_number, eligible=is_zero(check))

    if stores and not numbers:
        raise MasterDataError(
            f"Kolom {eligibility_column} di tab '{worksheet}' tidak berisi angka sama sekali (rumus rusak atau "
            "kolom bergeser?), jadi kelayakan toko tidak bisa diperiksa."
        )

    data = MasterData(
        stores=stores,
        worksheet=worksheet,
        columns={k: clean(header_row[i]) for k, i in pos.items()},
        eligibility_column=eligibility_column,
        eligibility_header=cell_text(cell(header_row, check_at)),
    )
    data.diagnostics.append(
        f"Tab '{worksheet}', header di baris {header_index + 1}. Kolom dipakai: "
        + ", ".join(f"{k}='{h}'" for k, h in data.columns.items())
        + "."
    )
    data.diagnostics.append(
        f"Filter toko: kolom {eligibility_column} ('{data.eligibility_header}') = 0 -> "
        f"{sum(s.eligible for s in stores.values())} dari {len(stores)} toko memenuhi syarat."
    )
    data.diagnostics.append(f"ASM: {len(data.asm_names())}.")
    if without_asm:
        data.diagnostics.append(f"{without_asm} toko tanpa nama ASM (tidak bisa dipilih).")
    if duplicates:
        data.diagnostics.append(f"{duplicates} baris kode toko ganda (data baris pertama dipakai).")
    return data


def load_master(
    gc: Any,
    sheet_id: str,
    master_fields: Sequence[fields.MasterField],
    *,
    gid: int | None = None,
    worksheet: str = "",
    eligibility_column: str = "T",
    account: str = "",
) -> MasterData:
    """Baca tab master berdasarkan `gid` (atau nama `worksheet` bila gid None)."""
    try:
        spreadsheet = gc.open_by_key(sheet_id)
        try:
            ws = spreadsheet.get_worksheet_by_id(gid) if gid is not None else spreadsheet.worksheet(worksheet)
        except WorksheetNotFound:
            which, setting = (
                (f"dengan gid {gid}", "master_worksheet_gid")
                if gid is not None
                else (f"'{worksheet}'", "master_worksheet")
            )
            raise MasterDataError(
                f"Tab {which} tidak ada di spreadsheet master. Cek [app] {setting} dan master_sheet_id."
            ) from None
        # nilai mentah: angka 0,4 yang tampil "0" karena format tidak boleh dianggap nol
        values = ws.get_all_values(value_render_option=ValueRenderOption.unformatted)
        return parse_master(values, master_fields, ws.title, eligibility_column)
    except MasterDataError:
        raise
    except Exception as exc:
        log.error("Gagal membaca spreadsheet master: %s", exc.__class__.__name__, exc_info=True)
        raise MasterDataError(
            "Gagal membaca spreadsheet master. " + explain_google_error(exc, account, "Viewer")
        ) from exc
