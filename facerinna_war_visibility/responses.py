"""Tab hasil: satu baris baru per submit. Baris lama tidak pernah diubah atau dihapus.

Judul kolom diambil dari konfigurasi (fields.OUTPUT_FIELDS). Sebelum menulis, baris 1 harus sama persis
urutannya (huruf besar/kecil dan spasi diabaikan). Kolom tambahan di kanan boleh ada dan tidak disentuh.
Semua nilai ditulis RAW sehingga isian user tidak pernah dijalankan sebagai formula.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from gspread.exceptions import WorksheetNotFound
from gspread.utils import a1_to_rowcol, rowcol_to_a1

import fields
from errors import SheetError, SheetHeaderError, SheetReadError, SheetWriteError, explain_google_error
from evidence import id_tag_in_path, object_url
from master_data import norm

log = logging.getLogger("facerinna_war.responses")

NEW_SHEET_ROWS = 1000
HEADER_BG = {"red": 0.851, "green": 0.851, "blue": 0.851}


@dataclass
class StoreStatus:
    count: int = 0
    last_at: str = ""


@dataclass
class SubmitIndex:
    stores: dict[str, StoreStatus] = field(default_factory=dict)  # KODE TOKO -> status
    # potongan Submission ID (dari nama file foto) -> {source kolom: nilai}
    rows_by_tag: dict[str, dict[str, str]] = field(default_factory=dict)


def hyperlink_formula(gs_uri: str) -> str | None:
    """gs://bucket/objek -> =HYPERLINK("https://storage.cloud.google.com/...","gs://bucket/objek")."""
    text = str(gs_uri or "").strip()
    if not text.startswith("gs://") or "/" not in text[5:]:
        return None
    bucket, _, name = text[5:].partition("/")
    if not bucket or not name:
        return None
    url = object_url(bucket, name).replace('"', '""')
    return f'=HYPERLINK("{url}","{text.replace(chr(34), chr(34) * 2)}")'


def first_appended_row(response: Any) -> int | None:
    """Baris pertama yang ditulis append_rows ("'Tab'!A3:L3" -> 3), atau None."""
    try:
        updated = response["updates"]["updatedRange"]
        return a1_to_rowcol(updated.split("!")[-1].split(":")[0])[0]
    except Exception:
        return None


def column_letter(number: int) -> str:
    """1 -> A, 12 -> L, 27 -> AA."""
    return rowcol_to_a1(1, number)[:-1]


class ResponseSheet:
    def __init__(
        self,
        spreadsheet: Any | Callable[[], Any],
        worksheet_name: str,
        columns: Sequence[fields.OutputColumn],
        *,
        create_missing: bool = True,
        link_paths: bool = True,
        account: str = "",
    ):
        """`spreadsheet`: objek gspread Spreadsheet, atau fungsi yang membukanya (lazy)."""
        self._spreadsheet = spreadsheet
        self.worksheet_name = worksheet_name
        self.columns = tuple(columns)
        self.create_missing = create_missing
        self.link_paths = link_paths
        self.account = account
        self._ws = None  # dibuka sekali; dilepas lagi bila ada error

    @property
    def headers(self) -> list[str]:
        return [c.header for c in self.columns]

    @property
    def last_column(self) -> str:
        return column_letter(len(self.columns))

    def _open(self):
        if callable(self._spreadsheet):
            self._spreadsheet = self._spreadsheet()
        return self._spreadsheet

    def _write_header(self, ws) -> None:
        missing = len(self.columns) - ws.col_count
        if missing > 0:
            ws.add_cols(missing)
        ws.update(range_name=f"A1:{self.last_column}1", values=[self.headers], value_input_option="RAW")
        try:
            self._open().batch_update({"requests": self._format_requests(ws.id)})
        except Exception:  # tampilan saja; data tetap aman
            log.warning("Gagal memformat header tab hasil", exc_info=True)

    def _format_requests(self, sheet_id: int) -> list[dict]:
        n = len(self.columns)
        requests: list[dict] = [
            {
                "repeatCell": {
                    "range": {
                        "sheetId": sheet_id,
                        "startRowIndex": 0,
                        "endRowIndex": 1,
                        "startColumnIndex": 0,
                        "endColumnIndex": n,
                    },
                    "cell": {
                        "userEnteredFormat": {
                            "backgroundColor": HEADER_BG,
                            "textFormat": {"bold": True},
                            "verticalAlignment": "MIDDLE",
                            "wrapStrategy": "WRAP",
                        }
                    },
                    "fields": "userEnteredFormat(backgroundColor,textFormat,verticalAlignment,wrapStrategy)",
                }
            },
            {
                "updateSheetProperties": {
                    "properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 1}},
                    "fields": "gridProperties.frozenRowCount",
                }
            },
            {
                "updateCells": {
                    "start": {"sheetId": sheet_id, "rowIndex": 0, "columnIndex": 0},
                    "rows": [{"values": [{"note": c.note} for c in self.columns]}],
                    "fields": "note",
                }
            },
        ]
        for i, column in enumerate(self.columns):
            requests.append(
                {
                    "updateDimensionProperties": {
                        "range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": i, "endIndex": i + 1},
                        "properties": {"pixelSize": column.width},
                        "fields": "pixelSize",
                    }
                }
            )
        return requests

    def _check_header(self, header: Sequence[Any]) -> None:
        for i, expected in enumerate(self.headers):
            actual = header[i] if i < len(header) else ""
            if norm(actual) != norm(expected):
                raise SheetHeaderError(
                    f"Header tab '{self.worksheet_name}' tidak sesuai; tidak ada data yang ditulis. Kolom "
                    f"{column_letter(i + 1)} seharusnya '{expected}' tetapi terbaca '{actual}'. Urutan kolom "
                    f"A-{self.last_column}: {' | '.join(self.headers)}"
                )

    def _find_tab(self, for_write: bool):
        """(tab, baru_dibuat). Tab None bila belum ada dan hanya untuk dibaca."""
        if self._ws is not None:
            return self._ws, False
        spreadsheet = self._open()
        try:
            self._ws = spreadsheet.worksheet(self.worksheet_name)
        except WorksheetNotFound:
            if not for_write:
                return None, False
            if not self.create_missing:
                raise SheetHeaderError(
                    f"Tab '{self.worksheet_name}' belum ada di spreadsheet hasil dan "
                    "create_output_worksheet = false. Buat tabnya dulu."
                ) from None
            ws = spreadsheet.add_worksheet(title=self.worksheet_name, rows=NEW_SHEET_ROWS, cols=len(self.columns))
            self._write_header(ws)
            self._ws = ws
            return ws, True
        return self._ws, False

    def _worksheet(self, for_write: bool, span: str):
        """(tab, isi `span`) dengan header sudah divalidasi. Bila belum siap: None (baca) atau dibuat (tulis).

        `span` harus mulai dari baris 1, supaya header dan data dibaca dalam satu permintaan.
        """
        ws, created = self._find_tab(for_write)
        if ws is None:
            return None, []
        if created:
            return ws, [self.headers]
        values = ws.get(span) or []
        header = values[0] if values else []
        if any(str(h).strip() for h in header):
            self._check_header(header)
            return ws, values
        if any(str(c).strip() for row in ws.get_all_values() for c in row):
            raise SheetHeaderError(
                f"Tab '{self.worksheet_name}' berisi data tetapi baris 1 kosong. Isi header di "
                "baris 1 atau pakai tab lain; tidak ada data yang ditulis."
            )
        if not for_write:
            return None, []
        if not self.create_missing:
            raise SheetHeaderError(
                f"Tab '{self.worksheet_name}' belum punya header dan create_output_worksheet = false."
            )
        self._write_header(ws)
        return ws, [self.headers]

    def submit_index(self, *, for_write: bool = False) -> SubmitIndex:
        """Status submit sebelumnya. `for_write=True` sekaligus memastikan tab siap ditulis."""
        try:
            _, values = self._worksheet(for_write, f"A:{self.last_column}")
            return self._build_index(values)
        except SheetError:
            self._ws = None
            raise
        except Exception as exc:
            self._ws = None
            log.error("Gagal membaca tab hasil: %s", exc.__class__.__name__, exc_info=True)
            raise SheetReadError(
                "Gagal membaca spreadsheet hasil. " + explain_google_error(exc, self.account, "Editor")
            ) from exc

    def _build_index(self, values: Sequence[Sequence[Any]]) -> SubmitIndex:
        by_source = {c.source: i for i, c in enumerate(self.columns)}
        code_at = by_source.get("store.store_code")
        time_at = by_source.get("meta.timestamp")
        photo_at = by_source.get("photo.gs_uri")

        def cell(row: Sequence[Any], i: int | None) -> str:
            return str(row[i]).strip() if i is not None and i < len(row) else ""

        index = SubmitIndex()
        for row in values[1:]:
            code = cell(row, code_at).upper()
            if code:
                status = index.stores.setdefault(code, StoreStatus())
                status.count += 1
                status.last_at = max(status.last_at, cell(row, time_at))
            tag = id_tag_in_path(cell(row, photo_at))
            if tag:
                index.rows_by_tag[tag] = {c.source: cell(row, i) for i, c in enumerate(self.columns)}
        return index

    def append(self, record: Mapping[str, Any]) -> None:
        """Tambah satu baris. `record` = {key kolom: nilai}."""
        row = ["" if record.get(c.key) is None else str(record.get(c.key)) for c in self.columns]
        header_range = f"A1:{self.last_column}1"
        try:
            ws, _ = self._worksheet(True, header_range)  # header dicek lagi tepat sebelum menulis
            response = ws.append_rows(
                [row], value_input_option="RAW", insert_data_option="INSERT_ROWS", table_range=header_range
            )
        except SheetError:
            self._ws = None
            raise
        except Exception as exc:
            self._ws = None
            log.error("Gagal menulis tab hasil: %s", exc.__class__.__name__, exc_info=True)
            raise SheetWriteError(
                "Gagal menulis ke spreadsheet hasil. " + explain_google_error(exc, self.account, "Editor")
            ) from exc
        if self.link_paths:
            self._link_paths(ws, response, row)

    def _link_paths(self, ws, response: Any, row: list[str]) -> None:
        """Sel path foto di baris baru -> =HYPERLINK(...). Bila gagal, sel tetap berisi teks gs://."""
        sheet_row = first_appended_row(response)
        for i, column in enumerate(self.columns):
            formula = hyperlink_formula(row[i]) if column.source == "photo.gs_uri" else None
            if not formula or not sheet_row:
                continue
            try:
                ws.update(
                    range_name=rowcol_to_a1(sheet_row, i + 1), values=[[formula]], value_input_option="USER_ENTERED"
                )
            except Exception as exc:
                log.warning("Path foto tidak bisa dijadikan link: %s", exc.__class__.__name__)
