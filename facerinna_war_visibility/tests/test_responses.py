import pytest
from conftest import FakeSpreadsheet, FakeWorksheet, make_secrets

from config import load_config
from errors import SheetHeaderError, SheetReadError, SheetWriteError
from fields import OutputColumn
from responses import ResponseSheet, column_letter, first_appended_row, hyperlink_formula

COLUMNS = load_config(make_secrets()).columns
HEADERS = [c.header for c in COLUMNS]
KEYS = [c.key for c in COLUMNS]
TAB = "INPUT_LOG"
RECORD = {
    "timestamp": "2026-12-16 10:00:00",
    "asm": "Asep",
    "store_code": "ST001",
    "spv": "=HACK()",
}


def row(**values):
    return [values.get(key, "") for key in KEYS]


def sheet_with(values, **kw):
    ws = FakeWorksheet(TAB, values)
    return ws, ResponseSheet(FakeSpreadsheet([ws]), TAB, COLUMNS, **kw)


def test_creates_tab_with_header_and_appends_one_raw_row():
    spreadsheet = FakeSpreadsheet()
    ResponseSheet(lambda: spreadsheet, TAB, COLUMNS).append(RECORD)
    ws = spreadsheet.sheets[TAB]
    assert ws.values[0] == HEADERS and len(ws.values) == 2
    assert ws.values[1] == row(**RECORD)  # "=HACK()" tetap teks
    assert ("append", "RAW", "INSERT_ROWS", "A1:F1") in ws.calls
    kinds = {next(iter(r)) for r in spreadsheet.batch_requests}
    assert kinds == {"repeatCell", "updateSheetProperties", "updateCells", "updateDimensionProperties"}


def test_header_format_failure_still_writes():
    spreadsheet = FakeSpreadsheet()
    spreadsheet.fail_format = True
    ResponseSheet(spreadsheet, TAB, COLUMNS).append(RECORD)
    assert len(spreadsheet.sheets[TAB].values) == 2


def test_old_rows_are_never_touched():
    old = row(store_code="ST009", asm="Lama")
    ws, sheet = sheet_with([HEADERS, list(old)])
    sheet.append(RECORD)
    sheet.append(RECORD)
    assert ws.values[1] == old and len(ws.values) == 4
    assert not [c for c in ws.calls if c[0] == "update"]


def test_extra_user_columns_on_the_right_are_kept():
    ws, sheet = sheet_with([HEADERS + ["Cek Admin"], row(store_code="ST009") + ["OK"]])
    sheet.append(RECORD)
    assert ws.values[0][-1] == "Cek Admin" and ws.values[1][-1] == "OK" and len(ws.values[2]) == len(HEADERS)


def test_header_compared_without_case_or_extra_spaces():
    ws, sheet = sheet_with([[f"  {h.upper()} " for h in HEADERS]])
    sheet.append(RECORD)
    assert len(ws.values) == 2


@pytest.mark.parametrize(
    "header",
    [
        HEADERS[:-1],  # kurang satu kolom
        [HEADERS[1], HEADERS[0], *HEADERS[2:]],  # tertukar
        ["Waktu", *HEADERS[1:]],  # diganti
        ["Sisipan", *HEADERS],  # disisipi kolom di kiri
    ],
)
def test_wrong_header_blocks_writing(header):
    ws, sheet = sheet_with([header])
    with pytest.raises(SheetHeaderError, match="tidak ada data yang ditulis"):
        sheet.append(RECORD)
    assert ws.values == [header] and not [c for c in ws.calls if c[0] in ("append", "update")]


def test_empty_tab_receives_header():
    ws, sheet = sheet_with([])
    sheet.append(RECORD)
    assert ws.values[0] == HEADERS and len(ws.values) == 2


def test_tab_with_data_but_no_header_is_not_touched():
    ws, sheet = sheet_with([[], ["catatan lama"]])
    with pytest.raises(SheetHeaderError, match="berisi data"):
        sheet.append(RECORD)
    assert ws.values == [[], ["catatan lama"]]


@pytest.mark.parametrize("existing", [None, []])
def test_auto_create_can_be_disabled(existing):
    spreadsheet = FakeSpreadsheet([] if existing is None else [FakeWorksheet(TAB, existing)])
    sheet = ResponseSheet(spreadsheet, TAB, COLUMNS, create_missing=False)
    with pytest.raises(SheetHeaderError, match="create_output_worksheet"):
        sheet.submit_index(for_write=True)
    assert sheet.submit_index().stores == {}
    assert spreadsheet.sheets == {} or spreadsheet.sheets[TAB].values == []


def test_narrow_tab_gets_more_columns():
    ws = FakeWorksheet(TAB, [], col_count=3)
    ResponseSheet(FakeSpreadsheet([ws]), TAB, COLUMNS).append(RECORD)
    assert ws.col_count == len(HEADERS) and ws.values[0] == HEADERS


def test_more_than_26_columns():
    assert (column_letter(1), column_letter(26), column_letter(27)) == ("A", "Z", "AA")
    wide = (*COLUMNS, *(OutputColumn(f"x{i}", f"X{i}", "meta.timestamp") for i in range(26)))
    spreadsheet = FakeSpreadsheet()
    ResponseSheet(spreadsheet, TAB, wide).append(RECORD)
    assert ("append", "RAW", "INSERT_ROWS", "A1:AF1") in spreadsheet.sheets[TAB].calls


def test_submit_index():
    _, sheet = sheet_with(
        [
            HEADERS,
            row(timestamp="2026-12-16 09:00:00", store_code="st001", gcs_path="gs://b/p/a_0000000a.jpg"),
            row(timestamp="2026-12-16 11:00:00", store_code="ST001", gcs_path="gs://b/p/a_0000000b.png"),
            row(timestamp="2026-12-15 08:00:00", store_code="ST002"),
            ["", ""],
        ]
    )
    index = sheet.submit_index()
    assert index.stores["ST001"].count == 2 and index.stores["ST001"].last_at == "2026-12-16 11:00:00"
    assert set(index.stores) == {"ST001", "ST002"} and set(index.rows_by_tag) == {"0000000a", "0000000b"}


def test_reading_status_never_creates_the_tab():
    spreadsheet = FakeSpreadsheet()
    assert ResponseSheet(spreadsheet, TAB, COLUMNS).submit_index().stores == {}
    assert spreadsheet.sheets == {}


def test_open_failure_is_explained_safely():
    def boom():
        raise PermissionError("detail-internal")

    with pytest.raises(SheetReadError, match="Editor") as caught:
        ResponseSheet(boom, TAB, COLUMNS, account="sa@test.invalid").submit_index()
    assert "sa@test.invalid" in str(caught.value) and "detail-internal" not in str(caught.value)


def test_write_failure_raises_write_error():
    ws, sheet = sheet_with([HEADERS])
    ws.fail_append = RuntimeError("detail-internal")
    with pytest.raises(SheetWriteError) as caught:
        sheet.append(RECORD)
    assert "Gagal menulis" in str(caught.value) and "detail-internal" not in str(caught.value)


def test_photo_path_becomes_link_only_in_new_row():
    ws, sheet = sheet_with([HEADERS, row(store_code="ST009")])
    sheet.append({**RECORD, "gcs_path": 'gs://bkt/a b/Toko "A".jpg'})
    col = KEYS.index("gcs_path")
    assert ("update", "F3", "USER_ENTERED") in ws.calls
    assert ws.values[2][col] == (
        '=HYPERLINK("https://storage.cloud.google.com/bkt/a%20b/Toko%20%22A%22.jpg","gs://bkt/a b/Toko ""A"".jpg")'
    )
    assert ws.values[1][col] == ""


@pytest.mark.parametrize("link_paths,fail_link", [(False, False), (True, True)])
def test_link_disabled_or_failing_keeps_plain_path(link_paths, fail_link):
    ws, sheet = sheet_with([HEADERS], link_paths=link_paths)
    ws.fail_link = fail_link
    sheet.append({**RECORD, "gcs_path": "gs://b/x.jpg"})
    assert ws.values[1][KEYS.index("gcs_path")] == "gs://b/x.jpg"


@pytest.mark.parametrize("value", ["", "https://x/y", "gs://", "gs://bucket", "gs://bucket/"])
def test_hyperlink_formula_ignores_non_gcs(value):
    assert hyperlink_formula(value) is None


def test_first_appended_row():
    assert first_appended_row({"updates": {"updatedRange": "'Log'!A7:L7"}}) == 7
    assert first_appended_row({}) is None and first_appended_row(None) is None
