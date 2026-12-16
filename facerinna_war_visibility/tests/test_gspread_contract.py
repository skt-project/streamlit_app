"""Objek gspread ASLI di atas HTTP palsu: menangkap salah panggil API yang tidak terlihat oleh fake biasa."""

import re
from urllib.parse import unquote

import gspread
import pytest
from conftest import MASTER_GID, FakeStorageClient, make_jpeg, make_secrets
from gspread.utils import a1_to_rowcol

from clients import build_services
from config import load_config
from errors import StoreNotAllowed

_BASE = "https://sheets.googleapis.com/v4/spreadsheets/"


class _Response:
    ok = True
    status_code = 200

    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload


class _SheetsApi:
    """Peniru kecil Sheets API v4: metadata, baca/tulis nilai, append, batchUpdate."""

    def __init__(self, books):
        self.books = books  # id -> {judul tab: {"id", "cols", "values"}}
        self.requests = []
        self.reads = []  # valueRenderOption tiap baca tab master
        self.gets = []  # semua permintaan baca

    def request(self, method, url, json=None, params=None, **_):
        method = method.lower()
        path = unquote(url.removeprefix(_BASE))
        if method == "get":
            self.gets.append(path)
        book_id, _, rest = path.partition("/")
        if book_id.endswith(":batchUpdate"):
            return _Response(self._batch(self.books[book_id.removesuffix(":batchUpdate")], json))
        book = self.books[book_id]
        if not rest:
            return _Response({"properties": {"title": book_id}, "sheets": [self._meta(t, s) for t, s in book.items()]})
        target = rest.removeprefix("values/")
        append = target.endswith(":append")
        title, _, cells = target.removesuffix(":append").partition("!")
        tab = book[title.strip("'")]
        if method == "get":
            if book_id == "master":
                self.reads.append((params or {}).get("valueRenderOption"))
            digits = [int(d) for d in re.findall(r"\d+", cells)]
            rows = tab["values"][digits[0] - 1 : digits[-1]] if digits else tab["values"]
            return _Response({"range": target, "majorDimension": "ROWS", "values": [list(r) for r in rows]})
        self.requests.append((method, "append" if append else "update", params))
        if append:
            first = len(tab["values"]) + 1
            tab["values"].extend(json["values"])
            return _Response({"updates": {"updatedRange": f"'{title.strip(chr(39))}'!A{first}:L{first}"}})
        row, col = a1_to_rowcol(cells.split(":")[0])
        for offset, values in enumerate(json["values"]):
            while len(tab["values"]) < row + offset:
                tab["values"].append([])
            line = tab["values"][row + offset - 1]
            line.extend([""] * (col - 1 + len(values) - len(line)))
            line[col - 1 : col - 1 + len(values)] = values
        return _Response({})

    @staticmethod
    def _meta(title, tab):
        grid = {"rowCount": 1000, "columnCount": tab["cols"]}
        return {"properties": {"sheetId": tab["id"], "title": title, "index": 0, "gridProperties": grid}}

    def _batch(self, book, body):
        replies = []
        for request in body["requests"]:
            if "addSheet" in request:
                props = request["addSheet"]["properties"]
                tab = {"id": 77, "cols": props["gridProperties"]["columnCount"], "values": []}
                book[props["title"]] = tab
                replies.append({"addSheet": self._meta(props["title"], tab)})
            elif "columnCount" in str(request.get("updateSheetProperties", {}).get("fields", "")):
                props = request["updateSheetProperties"]["properties"]
                tab = next(t for t in book.values() if t["id"] == props["sheetId"])
                tab["cols"] = props["gridProperties"]["columnCount"]
                replies.append({})
            else:
                replies.append({})
        return {"replies": replies}


def _world(output_tabs, target=0):
    row = ["R", "D", "A1", "Toko", "", "GT", "Asep", "S", *[1] * 11, target]
    header = ["Region", "Distributor", "Kode Toko", "Nama Toko", "Grade", "Channel", "ASM", "SPV", *["-"] * 11, "Sisa"]
    master = {"Lain": {"id": 0, "cols": 3, "values": []}, "Pencapaian": {"id": MASTER_GID, "cols": 20, "values": []}}
    master["Pencapaian"]["values"] = [["BANNER"], header, row]
    api = _SheetsApi({"master": master, "out": output_tabs})
    cfg = load_config(make_secrets())
    return api, cfg, build_services(cfg, gspread.Client(auth=None, session=api), FakeStorageClient())


def _submit(be):
    return be.submitter.submit(asm="Asep", store_code="A1", inputs={"spv": "=1+1"}, photo=make_jpeg())


def test_master_is_read_by_gid_with_raw_values():
    api, _, be = _world({})
    data = be.load_master()
    assert data.worksheet == "Pencapaian" and data.get("A1").eligible
    assert api.reads == ["UNFORMATTED_VALUE"]


def test_not_eligible_store_is_rejected_through_real_gspread():
    api, _, be = _world({}, target=12500)
    with pytest.raises(StoreNotAllowed):
        _submit(be)
    assert api.books["out"] == {} and api.requests == []


def test_creates_tab_then_appends_raw_rows():
    api, cfg, be = _world({"Sheet1": {"id": 0, "cols": 26, "values": []}})
    _submit(be)
    _submit(be)
    values = api.books["out"]["INPUT_LOG"]["values"]
    assert values[0] == [c.header for c in cfg.columns] and len(values) == 3
    assert values[1][4] == "=1+1" and values[1][5].startswith('=HYPERLINK("https://storage.cloud.google.com/bkt/')
    assert api.books["out"]["Sheet1"]["values"] == []
    appends = [params for _, kind, params in api.requests if kind == "append"]
    assert [(p["valueInputOption"], p["insertDataOption"]) for p in appends] == [("RAW", "INSERT_ROWS")] * 2
    assert be.responses.submit_index().stores["A1"].count == 2


def test_empty_narrow_tab_is_widened_and_gets_header():
    api, cfg, be = _world({"INPUT_LOG": {"id": 5, "cols": 3, "values": []}})
    _submit(be)
    tab = api.books["out"]["INPUT_LOG"]
    assert tab["cols"] == len(cfg.columns) and tab["values"][0] == [c.header for c in cfg.columns]
    assert len(tab["values"]) == 2


def test_read_requests_per_submit_stay_low():
    """Kuota Sheets API: 60 permintaan baca per menit per service account."""
    api, _, be = _world({})
    _submit(be)
    api.gets.clear()
    _submit(be)
    # master: metadata (gid -> tab) + nilai; hasil: header+data, lalu header sebelum menulis
    assert len(api.gets) == 4, api.gets
