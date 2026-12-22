"""Unit tests for pjp_period.py - the logic behind the "Update PJP" page.

Hermetic: no network, no Streamlit. BigQuery is replaced by a recording fake; the parsing and
validation are the REAL functions of salesman_pjp.py, loaded the way the other PJP tests load them.
What the transaction itself does in BigQuery is proven separately by tests/test_pjp_period_live.py.
"""
from __future__ import annotations

import sys
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "tests"))

import pjp_hari_minggu as M  # noqa: E402
import pjp_period as P  # noqa: E402
from test_pjp_import import SP  # noqa: E402

TABLE = "proj.ds.pjp"
SOURCE, TARGET = "2026-11", "2026-12"
DST, OTHER_DST = "DST171", "DST172"

ROSTER = pd.DataFrame({
    "salesman_id": ["GTIDST171001", "GTIDST171002", "GTIDST172001"],
    "salesman": ["BUDI", "ANDI", "CICI"],
    "salesman_label": ["GTIDST171001", "GTIDST171002", "GTIDST172001"],
    "distributor_code": [DST, DST, OTHER_DST],
})
STORES = pd.DataFrame({
    "store_code": ["ST1", "ST2", "ST3", "ST9"],
    "store_name": ["TOKO A", "TOKO B", "TOKO C", "TOKO LAIN"],
    "region": ["R"] * 4, "asm": ["ASM1"] * 4,
    "distributor_name": ["DIST", "DIST", "DIST", "LAIN"],
    "distributor_code": [DST, DST, DST, OTHER_DST],
    "store_label": ["ST1", "ST2", "ST3", "ST9"],
})


def stored(sid, name, toko, freq, hari, minggu, callcycle, dist=DST, month=SOURCE):
    """One row as it sits in the PJP table."""
    return {"salesman_id": sid, "nama_salesman": name, "kode_toko": toko, "nama_toko": "x",
            "frekuensi": freq, "hari": hari, "minggu": minggu, "callcycle": callcycle,
            "kode_distributor": dist, "nama_distributor": "DIST", "region": "R", "asm": "ASM1",
            "snapshot_month": month}


PREVIOUS = pd.DataFrame([
    stored("GTIDST171001", "BUDI", "ST1", "F1", "SENIN", "Ganjil", "1"),
    stored("GTIDST171001", "BUDI", "ST2", "F4", "SENIN/RABU/JUMAT/SABTU", "Ganjil + Genap", "1,2,3,4"),
    stored("GTIDST171002", "ANDI", "ST3", "F2", "KAMIS", "Genap", "2,4"),
])


def parse(rows: pd.DataFrame, roster=ROSTER, stores=STORES) -> pd.DataFrame:
    """Stored rows -> the parsed frame the page validates and writes (the copy route)."""
    parsed = SP["parse_template_frame"](
        P.stored_rows_to_template_frame(rows), roster, stores, header_row=-1)
    parsed["snapshot_month"] = TARGET
    return parsed


def validate(parsed):
    scope_errors = P.scope_violations(parsed, DST)
    checkable = P.drop_rows(parsed, P.rows_with_errors(scope_errors))
    errors, warnings = SP["validate_pjp_df"](
        checkable, {DST: "DIST"}, store_df=STORES, salesman_df=ROSTER, selected_dist_code=DST)
    return scope_errors + errors, warnings


# ─── Periods ────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("now,previous", [
    (datetime(2026, 12, 14), "2026-11"),
    (datetime(2027, 1, 31), "2026-12"),      # year boundary
    (datetime(2026, 3, 31), "2026-02"),      # short previous month, long current month
    (datetime(2026, 12, 1), "2026-11"),
])
def test_previous_month_is_the_calendar_month_before(now, previous):
    assert P.previous_snapshot_month(now) == previous
    assert P.current_snapshot_month(now) == now.strftime("%Y-%m")


def test_month_label_is_readable_and_tolerates_junk():
    assert P.month_label("2026-12") == "Desember 2026 (2026-12)"
    assert P.month_label("2027-01") == "Januari 2027 (2027-01)"
    assert P.month_label("garbage") == "garbage"
    assert P.month_label("2026-13") == "2026-13"
    assert P.month_label(None) == "None"


@pytest.mark.parametrize("answer,path", [
    (None, None),
    (P.ANSWER_SAME, P.PATH_SAME),
    (P.ANSWER_CHANGED, P.PATH_ALL),
    ("Hanya salesman tertentu", None),                  # the removed branch is not an answer any more
])
def test_each_answer_leads_to_exactly_one_path(answer, path):
    assert P.path_of(answer) == path


def test_template_file_name_names_the_distributor_and_both_periods():
    assert P.template_file_name("DST171", SOURCE, TARGET) == "PJP_Update_DST171_DISTRIBUTOR_2026-11_ke_2026-12.xlsx"
    name = P.template_file_name("DST 17/1", SOURCE, TARGET)
    assert "/" not in name and " " not in name


# ─── Previous month -> template rows ────────────────────────────────────────────────────

def test_template_frame_has_exactly_the_six_input_columns_in_template_order():
    out = P.stored_rows_to_template_frame(PREVIOUS)
    assert list(out.columns) == ["Salesman ID", "Kode Toko", "Frekuensi", "Hari", M.MINGGU_COL, M.KET_MINGGU_COL]
    assert len(out) == 3


def test_template_frame_maps_stored_pattern_to_the_column_k_label():
    out = P.stored_rows_to_template_frame(PREVIOUS).set_index("Kode Toko")
    assert out.loc["ST1", M.MINGGU_COL] == M.MINGGU_GANJIL
    assert out.loc["ST2", M.MINGGU_COL] == M.MINGGU_GANJIL_GENAP
    assert out.loc["ST3", M.MINGGU_COL] == M.MINGGU_GENAP
    assert out.loc["ST3", M.KET_MINGGU_COL] == "2,4"


def test_template_frame_derives_minggu_when_the_pattern_column_is_empty():
    rows = pd.DataFrame([stored("GTIDST171001", "BUDI", "ST1", "F2", "SENIN", None, "1,3")])
    assert P.stored_rows_to_template_frame(rows)[M.MINGGU_COL][0] == M.MINGGU_GANJIL


def test_template_frame_migrates_legacy_week_phrases_to_week_numbers():
    rows = pd.DataFrame([stored("GTIDST171001", "BUDI", "ST1", "F1", "SENIN", None, "Minggu Genap")])
    out = P.stored_rows_to_template_frame(rows)
    assert out[M.KET_MINGGU_COL][0] == "2,4"
    assert out[M.MINGGU_COL][0] == M.MINGGU_GENAP


def test_template_frame_is_deterministic_and_sorted():
    shuffled = PREVIOUS.sample(frac=1, random_state=3).reset_index(drop=True)
    pd.testing.assert_frame_equal(P.stored_rows_to_template_frame(shuffled), P.stored_rows_to_template_frame(PREVIOUS))
    ids = list(P.stored_rows_to_template_frame(PREVIOUS)["Salesman ID"])
    assert ids == sorted(ids)


def test_template_frame_of_nothing_is_an_empty_template_not_an_error():
    for empty in (None, pd.DataFrame()):
        out = P.stored_rows_to_template_frame(empty)
        assert len(out) == 0 and "Salesman ID" in out.columns


def test_template_frame_normalises_messy_stored_text():
    rows = pd.DataFrame([stored(" GTIDST171001 ", "BUDI", "ST1", " f1 ", "senin", "Ganjil", "1")])
    out = P.stored_rows_to_template_frame(rows)
    assert out["Salesman ID"][0] == "GTIDST171001"
    assert out["Frekuensi"][0] == "F1"
    assert out["Hari"][0] == "SENIN"


def test_baseline_survives_the_real_upload_parser_and_validates():
    parsed = parse(PREVIOUS)
    errors, warnings = validate(parsed)
    assert errors == [] and warnings == []
    assert list(parsed["Nama Salesman"]) == ["BUDI", "BUDI", "ANDI"]
    assert list(P.stored_rows_to_template_frame(PREVIOUS)["Salesman ID"]) == list(parsed["salesman_id"])
    assert list(parsed[P.ROW_COL]) == [1, 2, 3]                     # 1-based positions in the table


def _extract_namespace(*roots, shrink_template_to=None):
    """Top-level definitions of salesman_pjp.py that `roots` need (transitively), executed on their own.

    The module runs Streamlit code on import, so it cannot be imported; this pulls out just the
    functions and constants a pure function depends on, the way test_pjp_import does for validation.
    `shrink_template_to` swaps create_pjp_excel's 30,000 pre-formatted rows for a few, so a test of
    what lands in the cells does not spend a minute formatting rows nobody reads.
    """
    import ast
    tree = ast.parse((REPO / "salesman_pjp.py").read_text(encoding="utf-8"))
    defs, imports = {}, []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            defs[node.name] = node
        elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            defs[node.targets[0].id] = node
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            module = getattr(node, "module", None) or node.names[0].name
            if module.split(".")[0] in {"openpyxl", "io", "pandas", "re", "unicodedata", "pjp_hari_minggu"}:
                imports.append(node)
    needed, queue = set(), list(roots)
    while queue:
        name = queue.pop()
        if name in needed or name not in defs:
            continue
        needed.add(name)
        queue.extend(n.id for n in ast.walk(defs[name]) if isinstance(n, ast.Name))
    body = imports + sorted((defs[n] for n in needed), key=lambda n: n.lineno)
    if shrink_template_to:
        shrunk = 0
        for fn in body:
            for node in ast.walk(fn):
                if (isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                        and node.targets[0].id == "LAST_DATA" and isinstance(node.value, ast.Constant)):
                    assert node.value.value == 30003, "the template length changed; revisit this test"
                    node.value = ast.Constant(value=3 + shrink_template_to)
                    shrunk += 1
        assert shrunk == 1
    module = ast.Module(body=body, type_ignores=[])
    ast.fix_missing_locations(module)
    namespace = {"pd": pd}
    exec(compile(module, "salesman_pjp.py", "exec"), namespace)
    return namespace


def test_template_workbook_is_prefilled_with_the_baseline_rows():
    """The real create_pjp_excel writes the baseline into the editable cells of the sheet."""
    from io import BytesIO
    from openpyxl import load_workbook
    from test_pjp_import import COLS

    create = _extract_namespace("create_pjp_excel", shrink_template_to=20)["create_pjp_excel"]
    baseline = P.stored_rows_to_template_frame(PREVIOUS)
    book = load_workbook(BytesIO(create(baseline, ROSTER, STORES, DST, "DIST", "ASM1", "R").getvalue()))
    sheet = book["PJP Template"]
    column_of = {name: i + 1 for i, name in enumerate(COLS)}
    for offset, (_, row) in enumerate(baseline.iterrows()):
        for column in P.TEMPLATE_INPUT_COLUMNS:
            assert str(sheet.cell(row=4 + offset, column=column_of[column]).value or "") == str(row[column]), column
    assert not sheet.cell(row=4 + len(baseline), column=column_of["Salesman ID"]).value   # next row stays blank


def test_template_workbook_without_a_baseline_is_empty():
    from io import BytesIO
    from openpyxl import load_workbook
    from test_pjp_import import COLS

    create = _extract_namespace("create_pjp_excel", shrink_template_to=20)["create_pjp_excel"]
    empty = pd.DataFrame(columns=P.TEMPLATE_INPUT_COLUMNS)
    sheet = load_workbook(BytesIO(create(empty, ROSTER, STORES, DST, "DIST", "ASM1", "R").getvalue()))["PJP Template"]
    assert not sheet.cell(row=4, column=COLS.index("Salesman ID") + 1).value


# ─── Scope rules ────────────────────────────────────────────────────────────────────────

def test_distributor_scope_accepts_rows_of_that_distributor_only():
    parsed = parse(PREVIOUS)
    assert P.scope_violations(parsed, DST) == []
    assert P.scope_violations(parsed, OTHER_DST)                      # all three rows are DST171's


def test_a_store_that_moved_to_another_distributor_is_named_by_its_row():
    moved = STORES.copy()
    moved.loc[moved["store_code"] == "ST2", "distributor_code"] = OTHER_DST
    errors = P.scope_violations(parse(PREVIOUS, stores=moved), DST)
    assert len(errors) == 1 and errors[0].startswith("Baris 2:") and OTHER_DST in errors[0]


def test_salesman_pairs_never_turn_a_missing_id_into_text():
    rows = pd.DataFrame([stored(None, "BAYU", "ST1", "F1", "SENIN", "Ganjil", "1"),
                         stored("GTIDST171001", "BUDI", "ST2", "F1", "SENIN", "Ganjil", "1"),
                         stored("GTIDST171001", "BUDI", "ST3", "F1", "SENIN", "Ganjil", "1"),
                         stored(float("nan"), None, "ST3", "F1", "SENIN", "Ganjil", "1")])
    assert P.salesman_pairs(rows) == [("", "BAYU"), ("GTIDST171001", "BUDI"), ("", "")]
    assert P.salesman_pairs(None) == [] and P.salesman_pairs(rows.iloc[0:0]) == []


def test_saved_changes_of_this_month_that_would_be_lost_are_found():
    previous = P.stored_rows_to_template_frame(PREVIOUS)
    assert P.overwritten_salesmen(None, parse(PREVIOUS)) == []
    assert P.overwritten_salesmen(previous, parse(PREVIOUS)) == []      # the same data: nothing is lost
    saved = previous.copy()
    saved.loc[saved["Kode Toko"] == "ST3", "Hari"] = "SELASA"           # ANDI's saved schedule differs
    assert P.overwritten_salesmen(saved, parse(PREVIOUS)) == ["GTIDST171002"]
    extra = pd.concat([previous, P.stored_rows_to_template_frame(pd.DataFrame(
        [stored("GTIDST171001", "BUDI", "ST3", "F1", "RABU", "Ganjil", "1")]))], ignore_index=True)
    assert P.overwritten_salesmen(extra, parse(PREVIOUS)) == ["GTIDST171001"]         # a saved store would vanish
    assert P.overwritten_salesmen(previous.iloc[:2], parse(PREVIOUS)) == []           # only adding rows loses nothing
    assert P.overwritten_salesmen(previous, parse(PREVIOUS).iloc[0:0]) == ["GTIDST171001", "GTIDST171002"]


def test_the_overwrite_warning_names_them_and_tells_how_to_keep_them():
    message = P.overwritten_message(["ANDI (X)", "BUDI (Y)"])
    assert "ANDI (X), BUDI (Y)" in message and "klik Batal" in message


def test_rows_with_errors_reads_the_baris_prefix_only():
    messages = ["Baris 4: x", "Baris 12: y", "  Baris 7: z", "Sheet berisi 2 distributor", "Kolom Baris 9 salah"]
    assert P.rows_with_errors(messages) == {4, 12, 7}
    assert P.non_row_errors(messages) == ["Sheet berisi 2 distributor", "Kolom Baris 9 salah"]
    assert P.rows_with_errors(None) == set() and P.non_row_errors(None) == []


def test_drop_rows_removes_by_stamped_row_number_and_keeps_the_stamp():
    parsed = parse(PREVIOUS)
    kept = P.drop_rows(parsed, {2})
    assert list(kept[P.ROW_COL]) == [1, 3] and list(kept.index) == [0, 1]
    assert P.drop_rows(parsed, set()) is parsed
    assert len(P.drop_rows(parsed.drop(columns=[P.ROW_COL]), {1})) == 3     # nothing to match on -> unchanged


def test_row_stamp_name_matches_the_one_read_template_sheet_uses():
    assert P.ROW_COL == SP["_EXCEL_ROW_COL"]


# ─── Duplicates are a warning, never a blocker ──────────────────────────────────────────

def test_exact_repeat_and_conflicting_repeat_are_warned_about_separately():
    rows = pd.DataFrame([
        stored("GTIDST171001", "BUDI", "ST1", "F1", "SENIN", "Ganjil", "1"),
        stored("GTIDST171001", "BUDI", "ST1", "F1", "SENIN", "Ganjil", "1"),      # exact copy
        stored("GTIDST171002", "ANDI", "ST2", "F1", "SENIN", "Ganjil", "1"),
        stored("GTIDST171002", "ANDI", "ST2", "F1", "RABU", "Ganjil", "1"),       # different schedule
    ])
    notes = P.duplicate_warnings(parse(rows))
    assert any("SAMA persis" in n for n in notes) and any("BERBEDA" in n for n in notes)
    assert any("GTIDST171002" in n and "ST2" in n for n in notes)
    assert validate(parse(rows))[0] == []                                  # not an error


def test_no_duplicate_note_for_clean_data_or_missing_columns():
    assert P.duplicate_warnings(parse(PREVIOUS)) == []
    assert P.duplicate_warnings(pd.DataFrame({"x": [1]})) == []
    assert P.duplicate_warnings(None) == []


# ─── Summary, change counts, filters ────────────────────────────────────────────────────

def test_summary_counts_rows_and_distinct_salesmen_stores_distributors():
    assert P.summarize(parse(PREVIOUS)) == {"rows": 3, "salesmen": 2, "stores": 3, "distributors": 1}
    assert P.summarize(None) == P.summarize(pd.DataFrame()) == {"rows": 0, "salesmen": 0, "stores": 0, "distributors": 0}


def _edited():
    """BUDI's ST1 unchanged, ST2 rescheduled, ANDI's ST3 gone, a brand-new ST1 row for ANDI."""
    rows = pd.DataFrame([
        stored("GTIDST171001", "BUDI", "ST1", "F1", "SENIN", "Ganjil", "1"),
        stored("GTIDST171001", "BUDI", "ST2", "F4", "SENIN/RABU/JUMAT", "Ganjil + Genap", "1,2,3,4"),
        stored("GTIDST171002", "ANDI", "ST1", "F1", "SELASA", "Genap", "2"),
    ])
    return parse(rows)


def test_each_row_is_marked_new_changed_or_same_against_the_baseline():
    baseline = P.stored_rows_to_template_frame(PREVIOUS)
    labels = list(P.annotate_changes(_edited(), baseline))
    assert labels == [P.STATUS_SAME, P.STATUS_CHANGED, P.STATUS_NEW]


def test_change_counts_include_rows_that_disappeared():
    counts = P.change_counts(_edited(), P.stored_rows_to_template_frame(PREVIOUS))
    assert counts == {"baru": 1, "berubah": 1, "sama": 1, "dihapus": 1}


def test_everything_is_new_when_there_is_no_baseline():
    assert P.change_counts(parse(PREVIOUS), None) == {"baru": 3, "berubah": 0, "sama": 0, "dihapus": 0}
    assert P.change_counts(parse(PREVIOUS), P.stored_rows_to_template_frame(None))["baru"] == 3


def test_an_identical_copy_changes_nothing():
    counts = P.change_counts(parse(PREVIOUS), P.stored_rows_to_template_frame(PREVIOUS))
    assert counts == {"baru": 0, "berubah": 0, "sama": 3, "dihapus": 0}


def _flagged():
    parsed = parse(PREVIOUS)
    return P.with_flags(parsed, P.annotate_changes(parsed, None), {2})


def test_filters_match_on_each_dimension():
    f = _flagged()
    assert len(P.filter_rows(f)) == 3
    assert list(P.filter_rows(f, salesman=["andi"])["kode_toko"]) == ["ST3"]
    assert list(P.filter_rows(f, salesman_id="171002")["kode_toko"]) == ["ST3"]
    assert list(P.filter_rows(f, kode_toko="st2")["kode_toko"]) == ["ST2"]
    assert list(P.filter_rows(f, nama_toko="toko c")["kode_toko"]) == ["ST3"]
    assert list(P.filter_rows(f, frekuensi=["F4"])["kode_toko"]) == ["ST2"]
    assert list(P.filter_rows(f, distributor=[DST.lower()])["kode_toko"]) == ["ST1", "ST2", "ST3"]
    assert P.filter_rows(f, distributor=[OTHER_DST]).empty
    assert list(P.filter_rows(f, status=[P.STATUS_NEW])["kode_toko"]) == ["ST1", "ST2", "ST3"]


def test_hari_filter_matches_any_of_the_rows_days():
    f = _flagged()
    assert list(P.filter_rows(f, hari=["RABU"])["kode_toko"]) == ["ST2"]          # ST2 = SENIN/RABU/JUMAT/SABTU
    assert sorted(P.filter_rows(f, hari=["KAMIS", "SENIN"])["kode_toko"]) == ["ST1", "ST2", "ST3"]
    assert P.filter_rows(f, hari=["SELASA"]).empty


def test_filters_combine_with_and_and_text_is_not_a_regex():
    f = _flagged()
    assert list(P.filter_rows(f, salesman=["BUDI"], frekuensi=["F1"])["kode_toko"]) == ["ST1"]
    assert P.filter_rows(f, kode_toko=".*").empty                                 # literal, not a wildcard


def test_filtering_never_touches_the_source_frame():
    f = _flagged()
    before = f.copy()
    P.filter_rows(f, salesman=["BUDI"])
    pd.testing.assert_frame_equal(f, before)


def test_preview_view_shows_the_user_columns_under_readable_headers():
    view = P.preview_view(_flagged())
    assert list(view.columns[:3]) == ["Baris", "Status", "Validasi"]
    for header in ("Salesman ID", "Nama Salesman", "Kode Toko", "Nama Toko", "Frekuensi", "Hari",
                   "Minggu", "Ket. Minggu", "Kode Distributor"):
        assert header in view.columns
    assert list(view["Validasi"]) == ["OK", "❌ Error", "OK"]


# ─── The summary shown before submit ────────────────────────────────────────────────────

def _plan(**over):
    data = over.pop("data", parse(PREVIOUS))
    base = dict(mode=P.PATH_SAME, source_month=SOURCE, target_month=TARGET,
                dist_code=DST, dist_name="DIST", data=data, existing_target_rows=5,
                change={"baru": 1, "berubah": 2, "sama": 0, "dihapus": 3}, change_basis="data 2026-12 saat ini")
    base.update(over)
    return P.UpdatePlan(**base)


def test_pre_submit_summary_has_every_line_the_user_must_see():
    lines = dict(P.plan_summary(_plan()))
    assert lines["Jenis proses"] == P.PATH_SAME
    assert "2026-11" in lines["Periode sumber"] and "Desember" not in lines["Periode sumber"]
    assert "2026-12" in lines["Periode target"]
    assert lines["Distributor"] == "DIST (DST171)"
    assert lines["Total baris PJP"] == "3"
    assert lines["Salesman unik"] == "2" and lines["Toko unik"] == "3" and lines["Distributor unik"] == "1"
    assert lines["Dibanding data 2026-12 saat ini"] == "1 baru · 2 berubah · 0 sama · 3 dihapus"
    assert "5 baris PJP 2026-12" in lines["Data yang diganti"]
    assert "Baris dilewati" not in lines


def test_summary_admits_what_it_does_not_know_and_what_it_skipped():
    lines = dict(P.plan_summary(_plan(existing_target_rows=None, skipped_rows=4, change={})))
    assert "tidak diketahui" in lines["Data yang diganti"]
    assert "4 baris" in lines["Baris dilewati"]
    assert not any(label.startswith("Dibanding") for label in lines)


def test_plan_signature_is_stable_for_the_same_plan_and_differs_when_anything_changes():
    a = _plan()
    assert a.signature == _plan().signature
    assert a.signature != _plan(target_month="2027-01").signature
    assert a.signature != _plan(mode=P.PATH_ALL).signature
    assert a.signature != _plan(data=P.drop_rows(parse(PREVIOUS), {1})).signature


# ─── BigQuery: reading a snapshot ───────────────────────────────────────────────────────

class FakeJob:
    def __init__(self, rows=None, frame=None, error=None):
        self._rows, self._frame, self._error = rows or [], frame, error

    def result(self):
        if self._error:
            raise self._error
        return self._rows

    def to_dataframe(self):
        if self._error:
            raise self._error
        return self._frame


class FakeClient:
    def __init__(self, handler):
        self.handler, self.calls = handler, []

    def query(self, sql, job_config=None):
        params = {p.name: p for p in (job_config.query_parameters if job_config else [])}
        self.calls.append((sql, params))
        return self.handler(sql, params)


def scalar(params, name):
    return params[name].value


def test_distributor_snapshot_query_has_no_salesman_filter_and_binds_every_value():
    client = FakeClient(lambda sql, params: FakeJob(frame=PREVIOUS))
    out = P.fetch_snapshot(client, TABLE, SOURCE, DST)
    sql, params = client.calls[0]
    assert out is PREVIOUS
    assert "snapshot_month = @snapshot_month" in sql and "UPPER(kode_distributor) = UPPER(@kode)" in sql
    assert "@salesman" not in sql and "DST171" not in sql and "2026-11" not in sql        # values are bound, not pasted
    assert (scalar(params, "snapshot_month"), scalar(params, "kode")) == (SOURCE, DST) and "salesman" not in params


def test_salesman_snapshot_query_matches_the_name_like_the_delete_does():
    client = FakeClient(lambda sql, params: FakeJob(frame=PREVIOUS))
    P.fetch_snapshot(client, TABLE, SOURCE, DST, "Andi")
    sql, params = client.calls[0]
    assert "UPPER(TRIM(nama_salesman)) = UPPER(TRIM(@salesman))" in sql
    assert scalar(params, "salesman") == "Andi" and "Andi" not in sql


def test_an_unreadable_snapshot_raises_instead_of_looking_empty():
    client = FakeClient(lambda sql, params: FakeJob(error=RuntimeError("quota")))
    with pytest.raises(RuntimeError):
        P.fetch_snapshot(client, TABLE, SOURCE, DST)


def test_snapshot_needs_a_distributor_and_a_safe_table_name():
    client = FakeClient(lambda sql, params: FakeJob(frame=PREVIOUS))
    with pytest.raises(ValueError):
        P.fetch_snapshot(client, TABLE, SOURCE, "  ")
    with pytest.raises(ValueError):
        P.fetch_snapshot(client, "t`; DROP TABLE x; --", SOURCE, DST)
    assert client.calls == []


# ─── BigQuery: the replace (copy previous -> current, upload -> current) ───────────────

NOW = datetime(2026, 12, 14, 9, 30, 5)
STAMP = "2026-12-14 09:30:05"


def ok_handler(deleted=7):
    def handler(sql, params):
        return FakeJob(rows=[{"deleted_rows": deleted, "inserted_rows": scalar(params, "expected")}])
    return handler


def written_rows(params):
    return [dict(s.struct_values) for s in params["rows"].values]


def row_values(struct):
    return {k: v.value if hasattr(v, "value") else v for k, v in struct.items()}


def test_copy_previous_to_current_writes_the_previous_rows_under_the_target_month():
    parsed = parse(PREVIOUS)
    client = FakeClient(ok_handler(deleted=5))
    result = P.replace_snapshot(client, parsed, TABLE, SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)

    assert result.ok and (result.inserted, result.deleted) == (3, 5)
    assert len(client.calls) == 1                                           # ONE statement: delete + insert together
    sql, params = client.calls[0]
    assert sql.count("BEGIN TRANSACTION") == 1 and "COMMIT TRANSACTION" in sql and "ROLLBACK TRANSACTION" in sql
    assert sql.index("DELETE FROM") < sql.index("INSERT INTO")
    assert scalar(params, "snapshot_month") == TARGET and scalar(params, "kode") == DST
    assert "salesman" not in params and scalar(params, "expected") == 3

    rows = [row_values(r) for r in written_rows(params)]
    assert {r["snapshot_month"] for r in rows} == {TARGET}                  # never the source month
    assert {r["uploaded_at"] for r in rows} == {STAMP}
    assert {r["kode_distributor"] for r in rows} == {DST}
    by_store = {r["kode_toko"]: r for r in rows}
    assert by_store["ST1"]["minggu"] == "Ganjil" and by_store["ST1"]["callcycle"] == "1"
    assert by_store["ST2"]["frekuensi"] == "F4" and by_store["ST2"]["hari"] == "SENIN/RABU/JUMAT/SABTU"
    assert by_store["ST3"]["nama_salesman"] == "ANDI" and by_store["ST3"]["salesman_id"] == "GTIDST171002"
    assert SOURCE not in {v for r in rows for v in r.values()}              # the previous month is only read


def test_distributor_scope_delete_is_limited_to_the_target_month_and_distributor():
    client = FakeClient(ok_handler())
    P.replace_snapshot(client, parse(PREVIOUS), TABLE, SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)
    sql, _ = client.calls[0]
    delete_clause = sql.split("DELETE FROM", 1)[1].split("SET deleted_rows", 1)[0]
    assert "snapshot_month = @snapshot_month" in delete_clause and "UPPER(kode_distributor) = UPPER(@kode)" in delete_clause
    assert "nama_salesman" not in delete_clause


def test_salesman_scope_delete_is_limited_to_that_salesman():
    only_andi = P.drop_rows(parse(PREVIOUS), {1, 2})
    client = FakeClient(ok_handler(deleted=2))
    result = P.replace_snapshot(client, only_andi, TABLE, SP["_PJP_COL_MAP"], TARGET, DST, "andi", now=NOW)
    assert result.ok and result.inserted == 1
    sql, params = client.calls[0]
    delete_clause = sql.split("DELETE FROM", 1)[1].split("SET deleted_rows", 1)[0]
    assert "UPPER(TRIM(nama_salesman)) = UPPER(TRIM(@salesman))" in delete_clause
    assert scalar(params, "salesman") == "andi"


@pytest.mark.parametrize("name,frame_fn,dist,salesman,fragment", [
    ("another distributor's row", lambda: parse(PREVIOUS), OTHER_DST, None, "di luar scope distributor"),
    ("another salesman's row", lambda: parse(PREVIOUS), DST, "ANDI", "salesman lain"),
    ("another month's row", lambda: parse(PREVIOUS).assign(snapshot_month=SOURCE), DST, None, "periode lain"),
    ("no rows", lambda: parse(PREVIOUS).iloc[0:0], DST, None, "Tidak ada baris"),
    ("no distributor", lambda: parse(PREVIOUS), "", None, "scope kosong"),
])
def test_rows_outside_the_scope_are_refused_before_anything_is_sent(name, frame_fn, dist, salesman, fragment):
    client = FakeClient(ok_handler())
    result = P.replace_snapshot(client, frame_fn(), TABLE, SP["_PJP_COL_MAP"], TARGET, dist, salesman, now=NOW)
    assert not result.ok and fragment in result.message, name
    assert "Tidak ada data yang diubah" in result.message
    assert client.calls == []                                                # no delete, no insert, no read


def test_a_failed_write_leaves_the_data_as_it_was_and_says_so():
    def handler(sql, params):
        if "uploaded_at = @stamp" in sql:
            return FakeJob(rows=[{"n": 0}])                                   # nothing carries our stamp
        return FakeJob(error=RuntimeError("Exceeded rate limits\nsecond line"))
    result = P.replace_snapshot(FakeClient(handler), parse(PREVIOUS), TABLE, SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)
    assert not result.ok
    assert "Exceeded rate limits" in result.message and "second line" not in result.message
    assert "tetap seperti sebelumnya" in result.message


def test_a_count_mismatch_is_reported_in_plain_words():
    def handler(sql, params):
        if "uploaded_at = @stamp" in sql:
            return FakeJob(rows=[{"n": 0}])
        return FakeJob(error=RuntimeError("INSERT_COUNT_MISMATCH"))
    result = P.replace_snapshot(FakeClient(handler), parse(PREVIOUS), TABLE, SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)
    assert not result.ok and "dibatalkan" in result.message and "INSERT_COUNT_MISMATCH" not in result.message


def test_a_dropped_connection_after_a_committed_write_is_recognised_by_its_stamp():
    def handler(sql, params):
        if "uploaded_at = @stamp" in sql:
            assert scalar(params, "stamp") == STAMP
            return FakeJob(rows=[{"n": 3}])
        return FakeJob(error=ConnectionError("reset by peer"))
    result = P.replace_snapshot(FakeClient(handler), parse(PREVIOUS), TABLE, SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)
    assert result.ok and result.inserted == 3 and "SUDAH tersimpan" in result.message


def test_a_partial_stamp_count_is_treated_as_failure_not_success():
    def handler(sql, params):
        if "uploaded_at = @stamp" in sql:
            return FakeJob(rows=[{"n": 2}])
        return FakeJob(error=ConnectionError("reset"))
    result = P.replace_snapshot(FakeClient(handler), parse(PREVIOUS), TABLE, SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)
    assert not result.ok


def test_when_even_the_follow_up_check_fails_the_user_is_told_it_is_unknown():
    result = P.replace_snapshot(FakeClient(lambda s, p: FakeJob(error=RuntimeError("down"))), parse(PREVIOUS), TABLE,
                                SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)
    assert not result.ok and "tidak dapat dipastikan" in result.message


def test_an_oversized_payload_is_refused_up_front(monkeypatch):
    monkeypatch.setattr(P, "MAX_REQUEST_BYTES", 100)
    client = FakeClient(ok_handler())
    result = P.replace_snapshot(client, parse(PREVIOUS), TABLE, SP["_PJP_COL_MAP"], TARGET, DST, None, now=NOW)
    assert not result.ok and "terlalu besar" in result.message and client.calls == []


def test_script_builder_rejects_unsafe_identifiers():
    with pytest.raises(ValueError):
        P.build_replace_script("t; DROP", ["a"], False)
    with pytest.raises(ValueError):
        P.build_replace_script(TABLE, ["a b"], False)
    with pytest.raises(ValueError):
        P.build_replace_script(TABLE, ["a;--"], True)


def test_script_verifies_the_inserted_row_count_before_it_commits():
    sql = P.build_replace_script(TABLE, ["salesman_id", "snapshot_month"], False)
    assert sql.index("@@row_count != @expected") < sql.index("COMMIT TRANSACTION")
    assert "RAISE USING MESSAGE = 'INSERT_COUNT_MISMATCH'" in sql


def test_write_rows_use_the_db_column_names_and_blank_cells_become_null():
    frame = parse(PREVIOUS)
    frame.loc[0, "Nama Toko"] = ""
    columns, rows = P.build_write_rows(frame, SP["_PJP_COL_MAP"], TARGET, STAMP)
    assert columns[-2:] == ["snapshot_month", "uploaded_at"]
    assert {"salesman_id", "kode_toko", "frekuensi", "hari", "minggu", "callcycle", "nama_salesman"} <= set(columns)
    assert rows[0]["nama_toko"] is None
    assert all(r["snapshot_month"] == TARGET for r in rows)


def test_write_rows_ignore_a_stale_snapshot_month_carried_by_the_frame():
    frame = parse(PREVIOUS).assign(snapshot_month="1999-01")
    _, rows = P.build_write_rows(frame, SP["_PJP_COL_MAP"], TARGET, STAMP)
    assert {r["snapshot_month"] for r in rows} == {TARGET}


# ─── NOO: new stores nobody visits yet ──────────────────────────────────────────────────

def noo(*codes):
    return pd.DataFrame({"store_code": list(codes), "store_name": [f"TOKO {c}" for c in codes],
                         "input_date": [date(2026, 11, 20)] * len(codes)})


@pytest.mark.parametrize("target,since", [
    ("2026-12", date(2026, 11, 1)),
    ("2027-01", date(2026, 12, 1)),      # across the year
    ("2027-02", date(2027, 1, 1)),
])
def test_noo_window_starts_one_month_before_the_target(target, since):
    assert P.noo_since(target) == since


def test_noo_query_binds_every_value_and_states_the_definition():
    client = FakeClient(lambda sql, params: FakeJob(frame=noo("ST1").assign(extra="x")))
    out = P.fetch_noo_stores(client, TABLE, "proj.ds.store", DST, TARGET)
    sql, params = client.calls[0]
    assert list(out.columns) == P.NOO_COLUMNS and list(out["store_code"]) == ["ST1"]
    assert (scalar(params, "kode"), scalar(params, "target_month"), scalar(params, "since")) == (DST, TARGET, date(2026, 11, 1))
    assert params["since"].type_ == "DATE"
    assert DST not in sql and TARGET not in sql
    for rule in ("snapshot_month < @target_month", "UPPER(kode_distributor) = UPPER(@kode)",
                 "UPPER(TRIM(s.dst_id_g2g)) = UPPER(@kode)", "customer_status)) = 'ACTIVE'",
                 "s.input_date >= @since", "m.store_code IS NULL", "`proj.ds.store`", f"`{TABLE}`"):
        assert rule in sql, rule


def test_noo_query_needs_a_distributor_and_never_hides_a_failure():
    client = FakeClient(lambda sql, params: FakeJob(error=RuntimeError("down")))
    with pytest.raises(ValueError):
        P.fetch_noo_stores(client, TABLE, "proj.ds.store", " ", TARGET)
    with pytest.raises(RuntimeError):
        P.fetch_noo_stores(client, TABLE, "proj.ds.store", DST, TARGET)
    with pytest.raises(ValueError):
        P.build_noo_query(TABLE, "x`; DROP TABLE y")


def test_a_new_store_the_master_cannot_resolve_is_set_aside():
    ok, unusable = P.split_usable(noo("ST1", "st2", "ST9", "ST77"), STORES, DST)
    assert list(ok["store_code"]) == ["ST1", "st2"]
    assert list(unusable["store_code"]) == ["ST9", "ST77"]        # another distributor / not there at all
    ok, unusable = P.split_usable(noo(), STORES, DST)
    assert len(ok) == 0 and len(unusable) == 0


def test_noo_state_separates_pending_from_what_this_month_already_holds():
    this_month = pd.DataFrame([
        stored("GTIDST171001", "BUDI", "ST1", "F1", "SENIN", "Ganjil", "1", month=TARGET),
        stored("GTIDST171002", "ANDI", "ST2", "F1", "RABU", "Ganjil", "1", month=TARGET),
        stored("GTIDST171002", "ANDI", "ST9", "F1", "RABU", "Ganjil", "1", month=TARGET),      # not a NOO store
    ])
    whole = P.noo_state(noo("ST1", "ST2", "ST3"), this_month)
    assert whole.pending_codes == ["ST3"] and whole.codes == ["ST1", "ST2", "ST3"]
    assert list(whole.carried["Kode Toko"]) == ["ST1", "ST2"]


@pytest.mark.parametrize("this_month", [None, pd.DataFrame(columns=P.SNAPSHOT_READ_COLUMNS)])
def test_noo_state_with_nothing_in_the_current_month_leaves_everything_pending(this_month):
    state = P.noo_state(noo("ST1", "ST2"), this_month)
    assert state.pending_codes == ["ST1", "ST2"] and len(state.carried) == 0


def test_blank_noo_rows_carry_only_the_store_code():
    rows = P.noo_blank_rows(noo("st1", "ST2"))
    assert list(rows.columns) == P.TEMPLATE_INPUT_COLUMNS
    assert list(rows["Kode Toko"]) == ["ST1", "ST2"]
    assert (rows.drop(columns="Kode Toko") == "").all().all()
    assert len(P.noo_blank_rows(noo())) == 0


def test_only_completely_untouched_noo_rows_are_dropped():
    frame = P.noo_blank_rows(noo("ST1", "ST2"))
    frame.loc[1, "Hari"] = "SENIN"                                       # half filled: must be reported, not dropped
    not_noo = pd.DataFrame([{**dict.fromkeys(P.TEMPLATE_INPUT_COLUMNS, ""), "Kode Toko": "ST3"}])
    parsed = SP["parse_template_frame"](pd.concat([frame, not_noo], ignore_index=True), ROSTER, STORES)
    kept, empty = P.split_untouched_noo(parsed, pd.Series(["ST1", "ST2"]))
    assert list(kept["kode_toko"]) == ["ST2", "ST3"] and empty == ["ST1"]
    same, none = P.split_untouched_noo(parsed, [])
    assert len(same) == 3 and none == []


def test_an_empty_noo_row_is_not_reported_when_the_store_has_a_filled_row_too():
    frame = P.noo_blank_rows(noo("ST1", "ST1"))
    frame.loc[1, "Salesman ID"] = "GTIDST171001"
    kept, empty = P.split_untouched_noo(SP["parse_template_frame"](frame, ROSTER, STORES), ["ST1"])
    assert len(kept) == 1 and empty == []


def test_uncovered_stores_and_the_three_messages_about_them():
    data = pd.DataFrame({"kode_toko": ["st1"]})
    assert P.uncovered_stores(data, pd.Series(["ST1", "ST2"])) == ["ST2"]
    assert P.uncovered_stores(None, ["st2"]) == ["ST2"] and P.uncovered_stores(data, None) == []
    stores = noo("ST1", "ST2", "ST3")
    for build, start in ((P.noo_blank_message, "2 toko NOO barisnya masih kosong"),
                         (P.noo_skipped_message, "2 toko NOO tidak ada di file"),
                         (P.noo_unseen_message, "2 toko NOO baru muncul")):
        message = build(["ST2", "ST3"], stores, limit=1)
        assert message.startswith(start) and "ST2 (TOKO ST2)" in message, message
        assert "ST3 (" not in message and "1 toko lainnya" in message
        assert P.rows_with_errors([message]) == set()                    # not a "Baris N" message
    assert "hapus barisnya" in P.noo_blank_message(["ST2"], stores)


def test_a_noo_only_upload_may_not_name_other_stores():
    parsed = SP["parse_template_frame"](P.noo_blank_rows(noo("ST1", "ST3")), ROSTER, STORES)
    errors = P.rows_outside_stores(parsed, ["ST1"])
    assert len(errors) == 1 and errors[0].startswith("Baris 5:") and "ST3" in errors[0]


def test_noo_rows_are_labelled_in_the_preview_and_combined_rows_are_renumbered():
    parsed = parse(PREVIOUS)
    status = P.mark_noo(None, parsed, ["st3"])
    assert list(status) == ["", "", "NOO"]
    assert P.mark_noo(None, parsed, []) is None and P.mark_noo(None, parsed, ["ZZ"]) is None
    both = P.combine_rows(parsed, None, parsed.iloc[0:0], parsed)
    assert list(both[P.ROW_COL]) == [1, 2, 3, 4, 5, 6]
    assert len(P.combine_rows(None, None)) == 0


def test_confirmation_lines_name_the_noo_stores_only_when_there_are_some():
    def lines(**kwargs):
        plan = P.UpdatePlan(mode=P.PATH_SAME, source_month=SOURCE, target_month=TARGET,
                            dist_code=DST, dist_name="D", data=parse(PREVIOUS), **kwargs)
        return dict(P.plan_summary(plan))

    assert not [k for k in lines() if "NOO" in k]
    assert lines(noo_mapped=2)["Toko NOO"] == "2 toko baru ikut di-mapping"
    assert "TIDAK ikut disimpan" in lines(noo_unmapped=1)["Toko NOO tidak di-mapping"]


def test_template_workbook_paints_the_noo_rows_and_can_be_short():
    from io import BytesIO
    from openpyxl import load_workbook
    from test_pjp_import import COLS

    create = _extract_namespace("create_pjp_excel")["create_pjp_excel"]
    rows = pd.concat([P.noo_blank_rows(noo("ST2")), P.stored_rows_to_template_frame(PREVIOUS)], ignore_index=True)
    book = load_workbook(BytesIO(create(rows, ROSTER, STORES, DST, "DIST", "ASM1", "R",
                                        highlight_store_codes=("st2",), spare_rows=5).getvalue()))
    sheet = book["PJP Template"]
    toko = COLS.index("Kode Toko") + 1
    assert sheet.max_row == 3 + len(rows) + 5
    painted = [r for r in range(4, sheet.max_row + 1) if sheet.cell(row=r, column=toko).fill.fgColor.rgb.endswith("FFE699")]
    # both rows of ST2 (the new blank one and, in this fixture, last month's) and no other
    assert [sheet.cell(row=r, column=toko).value for r in painted] == ["ST2", "ST2"]
    assert all(sheet.cell(row=painted[0], column=c).fill.fgColor.rgb.endswith("FFE699") for c in range(1, len(COLS) + 1))


def test_prefilled_rows_can_be_deleted_and_excel_can_open_the_template():
    """"Store not visited" = delete its row. On a protected sheet Excel only allows that when
    every cell of the row is unlocked. And Excel refuses the whole file when a dropdown's input
    message passes 255 characters."""
    from io import BytesIO
    from openpyxl import load_workbook
    from test_pjp_import import COLS

    create = _extract_namespace("create_pjp_excel")["create_pjp_excel"]
    rows = pd.concat([P.noo_blank_rows(noo("ST2")), P.stored_rows_to_template_frame(PREVIOUS)], ignore_index=True)
    sheet = load_workbook(BytesIO(create(rows, ROSTER, STORES, DST, "DIST", "ASM1", "R",
                                         spare_rows=5).getvalue()))["PJP Template"]
    assert sheet.protection.sheet and sheet.protection.deleteRows is False          # False = allowed
    last_filled = 3 + len(rows)
    for r in range(4, last_filled + 1):
        assert sheet.row_dimensions[r].protection.locked is False, r                # beyond the table
        assert not any(sheet.cell(row=r, column=c).protection.locked for c in range(1, len(COLS) + 1)), r
    # the empty rows keep their formula columns locked, as before
    assert sheet.cell(row=last_filled + 1, column=COLS.index("Nama Toko") + 1).protection.locked
    assert sheet.data_validations.dataValidation
    for dv in sheet.data_validations.dataValidation:
        assert len(dv.prompt or "") <= 255, (dv.promptTitle, len(dv.prompt))
        assert len(dv.error or "") <= 225, (dv.errorTitle, len(dv.error))


def test_recent_months_go_back_across_the_year():
    assert P.recent_months("2027-02", 4) == ["2027-02", "2027-01", "2026-12", "2026-11"]
    assert len(P.recent_months("2026-12")) == P.VIEW_MONTHS == 6


def test_saved_rows_keep_the_csv_of_the_old_view_and_get_readable_table_columns():
    csv = P.snapshot_csv(PREVIOUS).decode("utf-8").splitlines()
    assert csv[0] == ",".join(P.CSV_COLUMNS) and len(csv) == 1 + len(PREVIOUS)
    view = P.snapshot_view(PREVIOUS)
    shown = P.preview_view(view)
    assert list(shown.columns) == ["Salesman ID", "Nama Salesman", "Kode Toko", "Nama Toko", "Frekuensi", "Hari",
                                   "Minggu", "Ket. Minggu", "Kode Distributor", "Nama Distributor"]
    assert len(shown) == len(PREVIOUS) and all(str(v).startswith("Minggu ") for v in shown["Minggu"])
    assert P.summarize(view)["rows"] == len(PREVIOUS) and P.summarize(view)["distributors"] == 1
