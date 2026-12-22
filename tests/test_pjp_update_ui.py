"""Run the REAL "Update PJP" page against an in-memory BigQuery.

test_pjp_period.py pins the rules and test_pjp_period_live.py proves the transaction in real
BigQuery. This suite executes salesman_pjp.py itself with Streamlit's AppTest, so the question,
the locked paths, the template step, the upload preview, the filters, the confirmation dialog, the
guarded write and the success / failure messages are exercised the way a distributor meets them -
including widget-key collisions and NameErrors that unit tests cannot see.

BigQuery is replaced by `FakeBQ`, a stateful in-memory PJP table that applies the replace script
with the same scope rules as the SQL. Nothing leaves the process; people, stores and distributors
are synthetic. Skipped automatically when Streamlit cannot be imported.

Run: pytest tests/test_pjp_update_ui.py -q
"""
from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

try:
    from streamlit.testing.v1 import AppTest
except Exception as exc:  # noqa: BLE001  pragma: no cover - environment dependent
    pytest.skip(f"streamlit AppTest unavailable here: {exc}", allow_module_level=True)

REPO = Path(__file__).resolve().parents[1]
for p in (REPO, REPO / "tests"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import pjp_period  # noqa: E402
from test_pjp_import import COLS, _row as sheet_row, _workbook  # noqa: E402

SRC = REPO / "salesman_pjp.py"
DIST, OTHER = "DST901", "DST902"
SOURCE, TARGET = "2026-11", "2026-12"
PAGE = "🗓️ Update PJP"

MAPPING = [
    {"salesman_id": "GTIDST901001", "salesman_type": "GTI", "distributor_code": DIST, "salesman": "BUDI",
     "is_active": True, "created_at": "2026-10-01 00:00:00", "updated_at": "2026-10-01 00:00:00"},
    {"salesman_id": "GTIDST901004", "salesman_type": "GTI", "distributor_code": DIST, "salesman": "CITRA",
     "is_active": True, "created_at": "2026-11-05 08:21:46", "updated_at": "2026-11-05 08:21:46"},
    {"salesman_id": "GTIDST902001", "salesman_type": "GTI", "distributor_code": OTHER, "salesman": "DEWI",
     "is_active": True, "created_at": "2026-10-01 00:00:00", "updated_at": "2026-10-01 00:00:00"},
]
STORES = [("ST00001", "TOKO A", DIST), ("ST00002", "TOKO B", DIST), ("ST00003", "TOKO C", DIST),
          ("ST00009", "TOKO LAIN", OTHER)]


def pjp_row(month, dist, sid, name, toko, freq, hari, minggu, callcycle):
    return {"salesman_id": sid, "nama_salesman": name, "kode_toko": toko, "nama_toko": "x", "frekuensi": freq,
            "hari": hari, "minggu": minggu, "callcycle": callcycle, "kode_distributor": dist,
            "nama_distributor": "DIST", "region": "R1", "asm": "ASM A", "snapshot_month": month,
            "uploaded_at": "2026-01-01 00:00:00"}


PJP_SEED = [
    # previous month (the baseline / the copy source)
    pjp_row(SOURCE, DIST, "GTIDST901001", "BUDI", "ST00001", "F1", "SENIN", "Ganjil", "1"),
    pjp_row(SOURCE, DIST, "GTIDST901001", "BUDI", "ST00002", "F2", "RABU", "Genap", "2,4"),
    pjp_row(SOURCE, DIST, "GTIDST901004", "CITRA", "ST00003", "F4", "SENIN/SELASA/RABU/KAMIS",
            "Ganjil + Genap", "1,2,3,4"),
    # current month, as it is now (what a replace removes)
    pjp_row(TARGET, DIST, "GTIDST901001", "BUDI", "ST00001", "F1", "JUMAT", "Ganjil", "1"),
    pjp_row(TARGET, DIST, "GTIDST901004", "CITRA", "ST00003", "F1", "SABTU", "Genap", "2"),
    # another distributor: must never be touched
    pjp_row(SOURCE, OTHER, "GTIDST902001", "DEWI", "ST00009", "F1", "SENIN", "Ganjil", "1"),
    pjp_row(TARGET, OTHER, "GTIDST902001", "DEWI", "ST00009", "F1", "SELASA", "Genap", "2"),
]


class _Job:
    def __init__(self, rows=None, df=None):
        self._rows, self._df = rows or [], df

    def result(self):
        return self._rows

    def to_dataframe(self):
        return self._df if self._df is not None else pd.DataFrame(self._rows)


def _params(job_config):
    out = {}
    for q in (getattr(job_config, "query_parameters", None) or []):
        if hasattr(q, "values"):                                     # ArrayQueryParameter of structs
            out[q.name] = [dict(s.struct_values) for s in q.values]
        else:
            out[q.name] = q.value
    return out


class FakeBQ:
    """Stateful stand-in for the BigQuery client. Unknown SQL fails loudly."""

    def __init__(self, pjp=None):
        self.pjp = [dict(r) for r in (PJP_SEED if pjp is None else pjp)]
        self.mapping = [dict(r) for r in MAPPING]
        self.stores = list(STORES)
        self.account_active = True
        self.fail_script = None            # message -> the replace script raises it (after the delete, like a real failure)
        self.scripts, self.reads, self.writes = [], [], []
        self.new_stores = {}               # code -> (added_on, name, dist): Active stores new to the master
        self.fail_noo = False
        self.master_lag = 0                # this many store-master reads do not have the new stores yet

    # -- helpers --------------------------------------------------------------
    def rows(self, month, dist, salesman=None):
        return [r for r in self.pjp if r["snapshot_month"] == month and r["kode_distributor"].upper() == dist.upper()
                and (salesman is None or r["nama_salesman"].strip().upper() == salesman.strip().upper())]

    def add_new_store(self, code, name, dist=DIST, added=date(2026, 11, 20), in_master=True):
        self.new_stores[code] = (added, name, dist)
        if in_master:
            self.stores.append((code, name, dist))

    # -- the client API the app uses -----------------------------------------
    def query(self, sql, job_config=None):
        p = _params(job_config)
        if "BEGIN TRANSACTION" in sql and "gt_master_salesman_pjp" in sql:
            return self._replace(sql, p)
        if "ORDER BY nama_salesman, salesman_id, kode_toko" in sql:                 # pjp_period.fetch_snapshot
            self.reads.append((p["snapshot_month"], p["kode"], p.get("salesman")))
            found = self.rows(p["snapshot_month"], p["kode"], p.get("salesman"))
            return _Job(df=pd.DataFrame(found, columns=pjp_period.SNAPSHOT_READ_COLUMNS))
        if "uploaded_at = @stamp" in sql:                                           # replace_snapshot's recovery check
            n = len([r for r in self.rows(p["snapshot_month"], p["kode"], p.get("salesman")) if r["uploaded_at"] == p["stamp"]])
            return _Job(rows=[{"n": n}])
        if "region_g2g   AS region" in sql:                                         # load_distributor_data
            return _Job(df=pd.DataFrame({
                "distributor_name": ["DIST ONE", "DIST TWO"], "region": ["R1", "R1"],
                "distributor_code": [DIST, OTHER], "asm": ["ASM A", "ASM B"]}))
        if "WITH mapped AS" in sql:                                                 # pjp_period.fetch_noo_stores
            if self.fail_noo:
                raise RuntimeError("backend exploded")
            visited = {r["kode_toko"] for r in self.pjp
                       if r["kode_distributor"] == p["kode"] and r["snapshot_month"] < p["target_month"]}
            found = [{"store_code": code, "store_name": name, "input_date": added}
                     for code, (added, name, dist) in self.new_stores.items()
                     if dist == p["kode"] and added >= p["since"] and code not in visited]
            return _Job(df=pd.DataFrame(found, columns=pjp_period.NOO_COLUMNS))
        if "master_store_database_basis" in sql:                                    # load_store_master
            stores = self.stores
            if self.master_lag:
                self.master_lag -= 1
                stores = [s for s in stores if s[0] not in self.new_stores]
            return _Job(df=pd.DataFrame({
                "store_code": [s[0] for s in stores], "store_name": [s[1] for s in stores],
                "distributor_name": ["DIST ONE" if s[2] == DIST else "DIST TWO" for s in stores],
                "distributor_code": [s[2] for s in stores], "region": ["R1"] * len(stores),
                "asm": ["ASM A"] * len(stores)}))
        if "sfa_pjp_distributor_accounts" in sql:                                   # login gate / write guard
            return _Job(rows=[{
                "distributor_code": p.get("code", DIST), "distributor_name": "DIST ONE", "username": "dist901",
                "is_active": self.account_active, "input_deadline": date(2099, 1, 1), "created_at": None,
                "updated_at": None, "created_by": "t", "updated_by": "t", "last_login_at": None,
                "password_changed_at": None, "password_hash": ""}])
        if "mapping_ranked" in sql:                                                 # get_salesman_list (Kelola roster)
            rows = [r for r in self.mapping if r["distributor_code"].upper() == p["kode"].upper()]
            return _Job(df=pd.DataFrame([{
                **r, "id_rank": 1, "id_active_rows": 1, "nama_salesman": r["salesman"], "no_hp": "+620000",
                "status_salesman": "Eksklusif", "region": "R1", "nama_distributor": "DIST ONE",
                "asm": "ASM A"} for r in rows]))
        cols = ["salesman_id", "salesman_type", "distributor_code", "salesman", "is_active"]
        if "AND is_active = TRUE\n        QUALIFY" in sql and "@kode" in sql:         # load_salesman_mapping
            rows = [r for r in self.mapping if r["is_active"] and r["distributor_code"].upper() == p["kode"].upper()]
            return _Job(df=pd.DataFrame(rows, columns=cols))
        if "WHERE is_active = TRUE\n        QUALIFY" in sql:                        # load_all_salesman_mapping
            return _Job(df=pd.DataFrame([r for r in self.mapping if r["is_active"]], columns=cols))
        raise AssertionError(f"unrouted SQL in the UI test:\n{sql[:400]}")

    def _replace(self, sql, p):
        self.scripts.append(sql)
        month, dist, salesman = p["snapshot_month"], p["kode"], p.get("salesman")
        removed = self.rows(month, dist, salesman)
        new = [dict(r) for r in p["rows"]]
        assert len(new) == p["expected"], "INSERT_COUNT_MISMATCH"
        if self.fail_script:
            raise RuntimeError(self.fail_script)                    # the transaction rolls back: nothing changed
        self.pjp = [r for r in self.pjp if r not in removed] + new
        self.writes.append({"month": month, "dist": dist, "salesman": salesman, "rows": new, "deleted": len(removed)})
        return _Job(rows=[{"deleted_rows": len(removed), "inserted_rows": len(new)}])


@pytest.fixture
def bq(monkeypatch):
    import google.cloud.bigquery as gbq
    from google.oauth2 import service_account
    import streamlit as st

    fake = FakeBQ()
    monkeypatch.setattr(gbq, "Client", lambda *a, **k: fake)
    for ctor in ("from_service_account_file", "from_service_account_info"):
        monkeypatch.setattr(service_account.Credentials, ctor, classmethod(lambda cls, *a, **k: object()))
    # a fixed calendar: today is in December 2026, so the source is November
    monkeypatch.setattr(pjp_period, "current_snapshot_month", lambda now=None: TARGET)
    monkeypatch.setattr(pjp_period, "previous_snapshot_month", lambda now=None: SOURCE)
    st.cache_data.clear()
    yield fake
    st.cache_data.clear()


def _open(page=PAGE, source=None):
    at = (AppTest.from_string(source, default_timeout=120) if source
          else AppTest.from_file(str(SRC), default_timeout=120))
    at.secrets["bigquery"] = {"dataset": "gt_schema"}
    at.session_state["auth_role"] = "distributor"
    at.session_state["distributor_authenticated"] = True
    at.session_state["authenticated_distributor_code"] = DIST
    at.session_state["authenticated_distributor_name"] = "DIST ONE"
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    if page:
        at.sidebar.radio[0].set_value(page).run()
        assert not at.exception, [e.value for e in at.exception]
    return at


# ─── helpers ──────────────────────────────────────────────────────────────────

XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def xlsx(*rows):
    """A workbook in the official layout: header on row 3, data from row 4."""
    return _workbook([sheet_row(**r) for r in rows]).getvalue()


def line(sid, toko, freq, hari, minggu="", ket=""):
    return {"Salesman ID": sid, "Kode Toko": toko, "Frekuensi": freq, "Hari": hari, "Minggu": minggu, "Ket. Minggu": ket}


# BUDI's ST00001 unchanged, ST00002 moved to KAMIS, CITRA's ST00003 dropped, a new CITRA / ST00001 row
EDITED = [
    line("GTIDST901001", "ST00001", "F1", "SENIN", "Minggu Ganjil", "1"),
    line("GTIDST901001", "ST00002", "F2", "KAMIS", "Minggu Genap", "2,4"),
    line("GTIDST901004", "ST00001", "F1", "SELASA", "Minggu Genap", "2"),
]


def _button(at, key):
    return next(b for b in at.button if b.key == key)


def _has(at, key):
    return any(b.key == key for b in at.button)


def _texts(at):
    out = []
    for kind in (at.success, at.error, at.warning, at.info, at.markdown, at.caption):
        out += [str(e.value) for e in kind]
    return "\n".join(out)


def _ok(at):
    assert not at.exception, [e.value for e in at.exception]
    return at


def _choose(at, answer):
    """Answer the question and lock the path."""
    at.radio(key="pjp_q_changed").set_value(answer).run()
    _button(at, "pjp_path_confirm").click().run()
    at.run()      # AppTest keeps what was drawn before st.rerun(); one more run shows the page as a browser does
    return _ok(at)


def _after_save(at):
    """The page as the browser shows it after a save. AppTest cannot run again while the elements
    drawn before st.rerun() still hold widgets that are gone, so the session is carried over."""
    fresh = _open(page=None)
    for key in ("_pjp_done", "_pjp_upload_nonce"):
        if key in at.session_state:
            fresh.session_state[key] = at.session_state[key]
    fresh.sidebar.radio[0].set_value(PAGE).run()
    return _ok(fresh)


def _same(at):
    return _choose(at, pjp_period.ANSWER_SAME)


def _all(at):
    return _choose(at, pjp_period.ANSWER_CHANGED)


def _field(at, label):
    return next(w for w in list(at.text_input) + list(at.multiselect) if w.label == label)


def _upload(at, *rows):
    at.file_uploader(key=f"pjp_update_uploader_{at.session_state['_pjp_upload_nonce'] if '_pjp_upload_nonce' in at.session_state else 0}") \
        .set_value(("pjp.xlsx", xlsx(*rows), XLSX)).run()
    return _ok(at)


def _submit(at):
    _button(at, "pjp_submit").click().run()
    return _ok(at)


def _confirm(at, key="pjp_dlg_confirm"):
    _button(at, key).click().run()
    return _ok(at)


def _check_noo(at):
    _button(at, "pjp_noo_check").click().run()
    return _ok(at)


def _tuples(rows):
    return {(r["salesman_id"], r["kode_toko"], r["frekuensi"], r["hari"], r["minggu"], r["callcycle"]) for r in rows}


def _untouched(bq, before):
    """Everything outside the replaced scope is exactly as it was."""
    for month, dist in ((SOURCE, DIST), (SOURCE, OTHER), (TARGET, OTHER)):
        assert bq.rows(month, dist) == [r for r in before if r["snapshot_month"] == month and r["kode_distributor"] == dist]


def _locked(at):
    return "Jalur dipilih" in _texts(at) and not any(r.key == "pjp_q_changed" for r in at.radio)


# ─── one menu, one question, exclusive paths ────────────────────────────────

def test_the_page_is_a_single_menu_that_asks_first_whether_pjp_changed(bq):
    at = _ok(_open())
    assert at.sidebar.radio[0].options == ["👥 Kelola Salesman", PAGE]              # the old menu name is gone
    assert len(at.tabs) == 0                                                        # no Download Template / Lihat PJP tabs
    assert at.toggle(key="pjp_view_on").label == "📋 Lihat PJP tersimpan"       # viewing is part of the one page
    question = at.radio(key="pjp_q_changed")
    assert question.options == ["Tidak berubah", "Berubah"] and question.value is None     # nothing preselected
    assert _button(at, "pjp_path_confirm").disabled
    assert not at.file_uploader and not _has(at, "pjp_submit") and not _has(at, "pjp_prepare")


def test_changed_means_a_full_upload_and_there_is_no_second_question(bq):
    at = _ok(_open())
    at.radio(key="pjp_q_changed").set_value("Berubah").run()
    assert [r.key for r in at.radio if r.key and r.key.startswith("pjp_q")] == ["pjp_q_changed"]       # nothing more to answer
    assert not at.multiselect and "salesman tertentu" not in _texts(_ok(at))                  # the per-salesman branch is gone
    assert not _button(at, "pjp_path_confirm").disabled and "mengunggah seluruh PJP" in _texts(at)
    at.radio(key="pjp_q_changed").set_value("Tidak berubah").run()                          # still free to change the answer
    assert "disalin otomatis" in _texts(_ok(at))


@pytest.mark.parametrize("choose", [_same, _all])
def test_a_confirmed_path_is_locked_and_offers_no_way_to_another_branch(bq, choose):
    at = choose(_ok(_open()))
    assert _locked(at) and not _has(at, "pjp_path_confirm")
    assert not any("Kembali ke pertanyaan awal" in b.label for b in at.button)


def test_the_lock_survives_a_visit_to_the_other_menu(bq):
    at = _all(_ok(_open()))
    at.sidebar.radio[0].set_value("👥 Kelola Salesman").run()
    at.sidebar.radio[0].set_value(PAGE).run()
    assert _locked(_ok(at)) and _has(at, "pjp_prepare")


def test_a_logout_ends_the_path(bq):
    at = _all(_ok(_open()))
    at.sidebar.button(key="dist_logout").click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert not [k for k in ("_pjp_path", "_pjp_pending_plan") if k in at.session_state]


def test_a_new_month_starts_at_the_questions_again(bq, monkeypatch):
    at = _same(_ok(_open()))
    monkeypatch.setattr(pjp_period, "current_snapshot_month", lambda now=None: "2027-01")
    monkeypatch.setattr(pjp_period, "previous_snapshot_month", lambda now=None: TARGET)
    at.run()
    assert not _locked(_ok(at)) and at.radio(key="pjp_q_changed").value is None


def test_a_save_finishes_the_path_and_the_questions_come_back(bq):
    at = _check_noo(_same(_ok(_open())))
    _confirm(_submit(at))
    assert "_pjp_path" not in at.session_state and at.radio(key="pjp_q_changed").value is None
    again = _after_save(at)
    assert not _locked(again) and again.radio(key="pjp_q_changed").value is None


def test_without_last_months_data_only_a_full_upload_is_offered(bq):
    bq.pjp = [r for r in bq.pjp if r["snapshot_month"] != SOURCE]
    at = _ok(_open())
    assert at.radio(key="pjp_q_changed").options == ["Berubah"] and "tidak ada yang bisa disalin" in _texts(at)
    at.radio(key="pjp_q_changed").set_value("Berubah").run()
    _button(at, "pjp_path_confirm").click().run()
    assert "Template yang diunduh kosong" in _texts(_ok(at))
    assert _has(at, "pjp_prepare") and not _button(at, "pjp_prepare").disabled


def test_an_unreadable_last_month_is_an_error_not_an_empty_one(bq):
    real = bq.query

    def failing(sql, job_config=None):
        if "ORDER BY nama_salesman, salesman_id, kode_toko" in sql:
            raise RuntimeError("quota exceeded")
        return real(sql, job_config)

    bq.query = failing
    at = _ok(_open())
    assert "Gagal memuat data PJP periode sebelumnya" in _texts(at) and "quota exceeded" not in _texts(at)
    assert "Belum ada data PJP periode" not in _texts(at)
    assert at.radio(key="pjp_q_changed").options == ["Berubah"]


def test_only_a_path_that_cannot_be_finished_offers_the_way_back(bq):
    import streamlit as st
    at = _same(_ok(_open()))
    bq.pjp = [r for r in bq.pjp if r["snapshot_month"] != SOURCE]                   # last month disappears
    st.cache_data.clear()
    at.run()
    back = next(b for b in _ok(at).button if "Kembali ke pertanyaan awal" in b.label)
    back.click().run()
    assert not _locked(_ok(at)) and at.radio(key="pjp_q_changed").options == ["Berubah"]


def test_the_guide_mentions_the_baseline_and_names_the_real_distributor(bq):
    guide = next(e for e in _all(_ok(_open())).expander if e.label == "📖 Panduan Pengisian")
    text = "\n".join(str(m.value) for m in guide.markdown)
    assert "baseline" in text and "periode sebelumnya" in text
    assert "milik distributor `DST901`" in text and "{selected_dist_code}" not in text      # the f-string bug is fixed
    assert "salesman tertentu" not in text and "semua salesman" in text                      # one way to change, no branch
    for rule in ("1 file = 1 distributor", "Jangan edit kolom hasil auto-fill", "Hari", "F4+", "mengganti data PJP periode target"):
        assert rule in text


def test_the_periods_are_shown_to_the_user(bq):
    text = _texts(_open())
    assert "Desember 2026 (2026-12)" in text and "November 2026 (2026-11)" in text


# ─── path: Berubah, seluruh PJP ──────────────────────────────────────────────

def test_all_baseline_is_the_previous_month_of_the_whole_distributor(bq):
    at = _all(_ok(_open()))
    assert "Template berisi **3 baris**" in _texts(at) and "November 2026" in _texts(at)
    assert (SOURCE, DIST, None) in bq.reads and (TARGET, DIST, None) not in bq.reads    # only the source is read
    assert bq.scripts == []


def test_all_template_is_built_on_request_and_then_downloadable(bq):
    # the real builder formats 30,000 rows (about a minute); the test uses a short sheet
    source = SRC.read_text(encoding="utf-8")
    assert source.count("LAST_DATA = 30003") == 1
    at = _all(_ok(_open(source=source.replace("LAST_DATA = 30003", "LAST_DATA = 25"))))
    assert not at.get("download_button") and _has(at, "pjp_prepare")
    _button(at, "pjp_prepare").click().run()
    _ok(at)
    downloads = at.get("download_button")
    assert len(downloads) == 1 and "Download Template PJP" in downloads[0].proto.label
    assert not _has(at, "pjp_prepare")


def test_all_upload_shows_summary_status_and_validation_straight_away(bq):
    at = _upload(_all(_ok(_open())), *EDITED)
    assert {m.label: m.value for m in at.metric} == {
        "Total baris": "3", "Salesman unik": "2", "Toko unik": "2", "Distributor unik": "1"}
    assert "Validasi berhasil" in _texts(at)
    assert "**1** baris baru · **1** berubah · **1** sama · **1** dihapus" in _texts(at)
    table = at.dataframe[0].value
    assert list(table["Status"]) == [pjp_period.STATUS_SAME, pjp_period.STATUS_CHANGED, pjp_period.STATUS_NEW]
    assert {"Baris", "Salesman ID", "Nama Salesman", "Kode Toko", "Nama Toko", "Frekuensi", "Hari", "Minggu",
            "Ket. Minggu", "Kode Distributor"} <= set(table.columns)
    assert not _button(at, "pjp_submit").disabled
    assert bq.scripts == []                                                               # nothing written yet


def test_all_filters_change_the_table_but_not_what_is_submitted(bq):
    at = _upload(_all(_ok(_open())), *EDITED)
    _field(at, "Kode Toko").set_value("ST00002").run()
    _ok(at)
    assert len(at.dataframe[0].value) == 1 and list(at.dataframe[0].value["Kode Toko"]) == ["ST00002"]
    assert "Menampilkan **1** dari **3** baris" in _texts(at)
    _field(at, "Salesman").set_value(["CITRA"]).run()
    _ok(at)
    assert len(at.dataframe[0].value) == 0                                                # CITRA has no ST00002
    _field(at, "Kode Toko").set_value("").run()
    _field(at, "Hari").set_value(["SELASA"]).run()
    _ok(at)
    assert list(at.dataframe[0].value["Kode Toko"]) == ["ST00001"]
    assert {m.label: m.value for m in at.metric}["Total baris"] == "3"                    # the summary is the whole file


def test_all_submit_opens_the_confirmation_and_writes_nothing_yet(bq):
    at = _submit(_upload(_all(_ok(_open())), *EDITED))
    assert _has(at, "pjp_dlg_confirm") and _has(at, "pjp_dlg_cancel")
    dialog = _texts(at)
    for needle in ("Jenis proses:** Berubah - seluruh PJP", "Periode sumber:** November 2026", "Periode target:** Desember 2026",
                   "Distributor:** DIST ONE (DST901)", "Total baris PJP:** 3", "Salesman unik:** 2", "Toko unik:** 2",
                   "Distributor unik:** 1", "1 baru · 1 berubah · 1 sama · 1 dihapus", "2 baris PJP 2026-12",
                   "tetap tersimpan"):
        assert needle in dialog, needle
    assert "SUDAH tersimpan" not in dialog               # a full upload replaces everything on purpose
    assert bq.scripts == [] and bq.writes == []


def test_all_confirm_replaces_the_current_month_of_the_distributor_and_nothing_else(bq):
    before = [dict(r) for r in bq.pjp]
    at = _confirm(_submit(_upload(_all(_ok(_open())), *EDITED)))
    assert len(bq.scripts) == 1 and len(bq.writes) == 1                                   # one atomic statement
    write = bq.writes[0]
    assert (write["month"], write["dist"], write["salesman"], write["deleted"]) == (TARGET, DIST, None, 2)
    assert _tuples(bq.rows(TARGET, DIST)) == {
        ("GTIDST901001", "ST00001", "F1", "SENIN", "Ganjil", "1"),
        ("GTIDST901001", "ST00002", "F2", "KAMIS", "Genap", "2,4"),
        ("GTIDST901004", "ST00001", "F1", "SELASA", "Genap", "2")}
    _untouched(bq, before)                                                                # history + other distributors intact
    assert "Update PJP berhasil" in _texts(at) and "3 baris" in _texts(at) and "Desember 2026" in _texts(at)
    # (AppTest keeps the pre-st.rerun() elements on screen, so the closed dialog is checked through state)
    assert "_pjp_pending_plan" not in at.session_state and "_pjp_inflight" not in at.session_state
    assert at.session_state["_pjp_upload_nonce"] == 1                                    # the uploader is reset for the next file


def test_all_cancel_writes_nothing_and_keeps_the_preview(bq):
    at = _submit(_upload(_all(_ok(_open())), *EDITED))
    _confirm(at, "pjp_dlg_cancel")
    assert bq.scripts == [] and "_pjp_pending_plan" not in at.session_state
    assert len(at.dataframe) == 1 and _locked(at)                                        # preview and path still there


def test_all_errors_block_the_submit_and_name_the_rows(bq):
    at = _upload(_all(_ok(_open())),
                 line("GTIDST901001", "ST00001", "F1", "SENIN", "Minggu Ganjil", "1"),
                 line("GTIDST901001", "ST00009", "F1", "SENIN", "Minggu Ganjil", "1"),    # another distributor's store
                 line("GTIDST999999", "ST00002", "F1", "SENIN", "Minggu Ganjil", "1"))    # unknown salesman id
    text = _texts(at)
    assert "ERROR" in text and "Baris 5" in text and "Baris 6" in text
    assert _button(at, "pjp_submit").disabled
    assert bq.scripts == [] and bq.writes == []
    assert at.dataframe[0].value["Validasi"].tolist().count("❌ Error") >= 2


def test_all_rejects_a_file_that_is_not_the_template(bq):
    at = _all(_ok(_open()))
    at.file_uploader(key="pjp_update_uploader_0").set_value(("x.xlsx", b"not an excel file", XLSX)).run()
    _ok(at)
    assert "Gagal membaca file" in _texts(at) and not _has(at, "pjp_submit")


# ─── path: Tidak berubah ─────────────────────────────────────────────────────

def test_same_shows_the_previous_month_directly_without_any_excel(bq):
    at = _same(_ok(_open()))
    assert _button(at, "pjp_submit").disabled and "Cek Mapping Toko NOO" in _texts(at)   # check first
    _check_noo(at)
    assert not at.file_uploader and not at.get("download_button") and not _has(at, "pjp_prepare")
    assert {m.label: m.value for m in at.metric} == {
        "Total baris": "3", "Salesman unik": "2", "Toko unik": "3", "Distributor unik": "1"}
    table = at.dataframe[0].value
    assert sorted(table["Kode Toko"]) == ["ST00001", "ST00002", "ST00003"] and "Status" not in table.columns
    assert not _button(at, "pjp_submit").disabled
    assert bq.scripts == []


def test_same_has_the_same_filters_as_an_upload(bq):
    at = _same(_ok(_open()))
    assert {"Salesman", "Hari", "Frekuensi"} <= {m.label for m in at.multiselect}
    assert {"Salesman ID", "Kode Toko", "Nama Toko"} <= {t.label for t in at.text_input}
    _field(at, "Frekuensi").set_value(["F4"]).run()
    _ok(at)
    assert list(at.dataframe[0].value["Kode Toko"]) == ["ST00003"]


def test_same_copies_the_previous_month_of_every_salesman(bq):
    before = [dict(r) for r in bq.pjp]
    at = _submit(_check_noo(_same(_ok(_open()))))
    dialog = _texts(at)
    for needle in ("Jenis proses:** Tidak berubah", "Periode sumber:** November 2026",
                   "Periode target:** Desember 2026", "Distributor:** DIST ONE (DST901)", "Total baris PJP:** 3",
                   "2 baris PJP 2026-12", "riwayat November 2026",
                   # December was already edited for both: the copy says it will undo that
                   "BUDI (GTIDST901001), CITRA (GTIDST901004) berbeda dari bulan lalu"):
        assert needle in dialog, needle
    assert bq.scripts == []
    _confirm(at)
    assert [(w["month"], w["dist"], w["salesman"], w["deleted"], len(w["rows"])) for w in bq.writes] == [(TARGET, DIST, None, 2, 3)]
    assert _tuples(bq.rows(TARGET, DIST)) == _tuples(bq.rows(SOURCE, DIST))                # an exact copy
    assert {r["snapshot_month"] for r in bq.rows(TARGET, DIST)} == {TARGET}
    _untouched(bq, before)
    assert "Update PJP berhasil" in _texts(at) and "3 baris" in _texts(at)


def test_same_into_an_empty_month_warns_about_nothing(bq):
    bq.pjp = [r for r in bq.pjp if not (r["snapshot_month"] == TARGET and r["kode_distributor"] == DIST)]
    at = _submit(_check_noo(_same(_ok(_open()))))
    assert "0 baris PJP 2026-12" in _texts(at) and "SUDAH tersimpan" not in _texts(at)


def test_same_rows_that_no_longer_pass_todays_masters_are_not_copied_silently(bq):
    # ST00002 now belongs to another distributor: its November row is no longer valid for this one
    bq.stores = [(c, n, OTHER if c == "ST00002" else d) for c, n, d in bq.stores]
    before = [dict(r) for r in bq.pjp]
    at = _check_noo(_same(_ok(_open())))
    assert "ERROR" in _texts(at) and "Baris 2" in _texts(at)
    assert _button(at, "pjp_submit").disabled                                             # blocked by default
    assert at.dataframe[0].value["Validasi"].tolist() == ["OK", "❌ Error", "OK"]
    skip = next(c for c in at.checkbox if c.label.startswith("Salin hanya baris yang valid"))
    skip.check().run()
    _ok(at)
    assert not _button(at, "pjp_submit").disabled
    assert "Baris dilewati:** 1 baris" in _texts(_submit(at))
    _confirm(at)
    assert _tuples(bq.rows(TARGET, DIST)) == {t for t in _tuples(bq.rows(SOURCE, DIST)) if t[1] != "ST00002"}
    _untouched(bq, before)


def test_a_second_identical_copy_right_after_the_first_is_refused(bq):
    at = _confirm(_submit(_check_noo(_same(_ok(_open())))))
    assert len(bq.writes) == 1
    # the path was finished: it has to be chosen (and NOO checked) again, and the plan is the same one
    again = _after_save(at)
    _confirm(_submit(_check_noo(_same(again))))
    assert len(bq.writes) == 1 and "baru saja berhasil disimpan" in _texts(again)


# ─── a stored row without a Salesman ID ──────────────────────────────────────

def test_same_a_stored_row_without_salesman_id_is_listed_as_such_and_can_be_skipped(bq):
    bq.pjp.append(pjp_row(SOURCE, DIST, None, "BAYU", "ST00002", "F1", "JUMAT", "Ganjil", "1"))
    bq.pjp.append(pjp_row(TARGET, DIST, None, "BAYU", "ST00002", "F1", "SABTU", "Ganjil", "1"))
    at = _check_noo(_same(_ok(_open())))
    assert _button(at, "pjp_submit").disabled                              # that row cannot be copied as it is
    next(c for c in at.checkbox if c.label.startswith("Salin hanya baris yang valid")).check().run()
    dialog = _texts(_submit(at))
    assert "BAYU (tanpa ID)" in dialog and "(NONE)" not in dialog


# ─── the guarded write (all paths share it) ──────────────────────────────────

def test_a_failed_write_keeps_the_data_the_dialog_and_the_preview_and_can_be_retried(bq):
    before = [dict(r) for r in bq.pjp]
    bq.fail_script = "backendError: try again"
    at = _confirm(_submit(_upload(_all(_ok(_open())), *EDITED)))
    assert bq.pjp == before and bq.writes == []                                           # rolled back: not half-updated
    assert "Gagal menyimpan" in _texts(at) and "tetap seperti sebelumnya" in _texts(at)
    assert _has(at, "pjp_dlg_confirm") and "_pjp_pending_plan" in at.session_state        # still open for a retry
    assert len(at.dataframe) == 1 and _locked(at)                                          # preview and path intact
    assert "_pjp_done" not in at.session_state and "_pjp_inflight" not in at.session_state
    bq.fail_script = None
    _confirm(at)                                                                           # retry
    assert len(bq.writes) == 1 and "Update PJP berhasil" in _texts(at)


def test_access_revoked_while_the_dialog_was_open_stops_the_write(bq):
    at = _submit(_upload(_all(_ok(_open())), *EDITED))
    bq.account_active = False                                                              # an admin disables the account
    _confirm(at)
    assert bq.scripts == [] and "Akses ditolak" in _texts(at)
    assert "Akun Tidak Aktif" in _texts(at) or "Akses" in _texts(at)


def test_a_salesman_moved_after_validation_is_caught_before_anything_is_written(bq):
    at = _submit(_upload(_all(_ok(_open())), *EDITED))
    for r in bq.mapping:                                                                   # Pindah Salesman: BUDI -> DST902
        if r["salesman"] == "BUDI":
            r["distributor_code"] = OTHER
    _confirm(at)
    assert bq.scripts == []
    assert "Data salesman berubah sejak validasi" in _texts(at) and "Tidak ada data yang diubah" in _texts(at)


def test_a_new_month_starting_while_the_dialog_was_open_stops_the_write(bq, monkeypatch):
    at = _submit(_upload(_all(_ok(_open())), *EDITED))
    monkeypatch.setattr(pjp_period, "current_snapshot_month", lambda now=None: "2027-01")
    _confirm(at)
    assert bq.scripts == [] and "Bulan berganti" in _texts(at)


def test_an_inflight_identical_submit_is_refused(bq):
    at = _submit(_upload(_all(_ok(_open())), *EDITED))
    at.session_state["_pjp_inflight"] = at.session_state["_pjp_pending_plan"].signature    # the first click is still running
    _confirm(at)
    assert bq.scripts == [] and "masih berjalan" in _texts(at)


# ─── NOO: new stores nobody visits yet ────────────────────────────────────────

NEW = "ST00004"


def _noo_uploader(at):
    return next(f for f in at.file_uploader if f.key.startswith("pjp_noo_uploader_"))


def _noo_uploaders(at):
    return [f for f in at.file_uploader if f.key.startswith("pjp_noo_uploader_")]


def _upload_noo(at, *rows):
    _noo_uploader(at).set_value(("noo.xlsx", xlsx(*rows), XLSX)).run()
    return _ok(at)


def _noo_line(sid="GTIDST901001", toko=NEW):
    return line(sid, toko, "F1", "KAMIS", "Minggu Genap", "2")


def _blank_noo(toko=NEW):
    return line("", toko, "", "")


@pytest.fixture
def workbooks(monkeypatch):
    """The openpyxl workbooks the page saves, so the downloadable template can be read back."""
    from openpyxl import Workbook
    saved, real = [], Workbook.save

    def keep(self, target):
        saved.append(self)
        return real(self, target)

    monkeypatch.setattr(Workbook, "save", keep)
    return saved


def _sheet_rows(book, count):
    sheet = book["PJP Template"]
    column = {name: i + 1 for i, name in enumerate(COLS)}
    return [(sheet.cell(row=r, column=column["Kode Toko"]).value or "",
             sheet.cell(row=r, column=column["Salesman ID"]).value or "",
             sheet.cell(row=r, column=column["Kode Toko"]).fill.fgColor.rgb) for r in range(4, 4 + count)]


def test_all_template_starts_with_the_new_stores_painted_yellow(bq, workbooks):
    bq.add_new_store(NEW, "TOKO BARU")
    source = SRC.read_text(encoding="utf-8").replace("LAST_DATA = 30003", "LAST_DATA = 25")
    at = _all(_ok(_open(source=source)))
    assert "1 toko NOO" in _texts(at) and "belum pernah ada di PJP" in _texts(at) and "01-11-2026" in _texts(at)
    assert list(at.dataframe[0].value["Kode Toko"]) == [NEW]
    _button(at, "pjp_prepare").click().run()
    _ok(at)
    rows = _sheet_rows(workbooks[-1], 4)
    assert [r[0] for r in rows] == [NEW, "ST00001", "ST00002", "ST00003"]        # the new store on top
    assert rows[0][1] == "" and rows[1][1] == "GTIDST901001"                        # to be filled / from last month
    assert rows[0][2].endswith("FFE699") and not rows[1][2].endswith("FFE699")


def test_all_a_deleted_noo_row_means_not_visited_and_is_shown_before_saving(bq):
    bq.add_new_store(NEW, "TOKO BARU")
    at = _upload(_all(_ok(_open())), *EDITED)                                      # the NOO row was deleted
    text = _texts(at)
    assert "1 toko NOO tidak ada di file" in text and f"{NEW} (TOKO BARU)" in text
    assert not _button(at, "pjp_submit").disabled
    assert "Toko NOO tidak di-mapping:** 1 toko" in _texts(_submit(at))
    _confirm(at)
    assert {r["kode_toko"] for r in bq.rows(TARGET, DIST)} == {"ST00001", "ST00002"}


def test_all_refuses_an_empty_or_half_filled_noo_row(bq):
    bq.add_new_store(NEW, "TOKO BARU")
    at = _upload(_all(_ok(_open())), *EDITED, _blank_noo())                        # neither filled nor deleted
    text = _texts(at)
    assert "1 toko NOO barisnya masih kosong" in text and "hapus barisnya" in text and "Baris 7" not in text
    assert _button(at, "pjp_submit").disabled
    _upload(at, *EDITED, line("GTIDST901001", NEW, "F1", ""))                      # half filled
    assert "Baris 7: kolom wajib belum terisi" in _texts(at) and _button(at, "pjp_submit").disabled
    _upload(at, *EDITED, _noo_line())
    assert not _button(at, "pjp_submit").disabled
    assert "NOO" in set(at.dataframe[-1].value["Status"])
    assert "Toko NOO:** 1 toko baru ikut di-mapping" in _texts(_submit(at))
    _confirm(at)
    assert {r["kode_toko"] for r in bq.rows(TARGET, DIST)} == {"ST00001", "ST00002", NEW}


def test_same_with_no_new_store_the_check_says_so_and_the_copy_is_unlocked(bq):
    at = _same(_ok(_open()))
    assert _button(at, "pjp_submit").disabled
    _check_noo(at)
    assert "Tidak ada toko NOO" in _texts(at) and not _button(at, "pjp_submit").disabled
    assert not at.file_uploader and not at.get("download_button")


def test_same_new_stores_must_be_decided_before_the_copy(bq):
    before = [dict(r) for r in bq.pjp]
    bq.add_new_store(NEW, "TOKO BARU")
    at = _check_noo(_same(_ok(_open())))
    assert "1 toko NOO belum di-mapping" in _texts(at)
    assert [list(d.value["Kode Toko"]) for d in at.dataframe][-1] == [NEW]
    assert [d.proto.label for d in at.get("download_button")] == ["⬇️ Download Template Toko NOO"]
    assert _button(at, "pjp_submit").disabled
    _upload_noo(at, _blank_noo())                                                  # left empty: no decision
    assert _button(at, "pjp_submit").disabled and f"{NEW} (TOKO BARU)" in _texts(at)
    assert "barisnya masih kosong" in _texts(at)
    _upload_noo(at, _noo_line())
    assert not _button(at, "pjp_submit").disabled
    dialog = _texts(_submit(at))
    for needle in ("Total baris PJP:** 4", "Toko NOO:** 1 toko baru ikut di-mapping", "3 baris disalin apa adanya + 1 baris toko NOO"):
        assert needle in dialog, needle
    assert bq.scripts == []
    _confirm(at)
    assert _tuples(bq.rows(TARGET, DIST)) == _tuples(bq.rows(SOURCE, DIST)) | {
        ("GTIDST901001", NEW, "F1", "KAMIS", "Genap", "2")}
    _untouched(bq, before)


def test_same_deleted_noo_rows_are_left_out_of_the_copy(bq):
    bq.add_new_store(NEW, "TOKO BARU")
    bq.add_new_store("ST00005", "TOKO BARU DUA")
    at = _check_noo(_same(_ok(_open())))
    _upload_noo(at, _noo_line())                                                   # ST00005's row deleted
    assert not _button(at, "pjp_submit").disabled
    assert "1 toko NOO tidak ada di file" in _texts(at) and "ST00005 (TOKO BARU DUA)" in _texts(at)
    dialog = _texts(_submit(at))
    assert "Toko NOO:** 1 toko baru ikut di-mapping" in dialog and "Toko NOO tidak di-mapping:** 1 toko" in dialog
    _confirm(at)
    assert {r["kode_toko"] for r in bq.rows(TARGET, DIST)} == {"ST00001", "ST00002", "ST00003", NEW}


def test_same_every_noo_row_deleted_still_allows_the_copy(bq):
    bq.add_new_store(NEW, "TOKO BARU")
    at = _check_noo(_same(_ok(_open())))
    assert _button(at, "pjp_submit").disabled                                      # the file is where it is decided
    _upload_noo(at)                                                                # header only
    assert not _button(at, "pjp_submit").disabled and "1 toko NOO tidak ada di file" in _texts(at)
    assert "Toko NOO tidak di-mapping:** 1 toko" in _texts(_submit(at))
    _confirm(at)
    assert _tuples(bq.rows(TARGET, DIST)) == _tuples(bq.rows(SOURCE, DIST))


def test_same_the_noo_template_holds_only_the_new_stores(bq, workbooks):
    bq.add_new_store(NEW, "TOKO BARU")
    _check_noo(_same(_ok(_open())))
    rows = _sheet_rows(workbooks[-1], 2)
    assert rows[0][0] == NEW and rows[0][1] == "" and rows[1][0] == ""
    assert workbooks[-1]["PJP Template"].max_row == 4 + 1 + 200 - 1                  # not 30,000 rows


def test_same_noo_upload_is_only_for_new_stores(bq):
    bq.add_new_store(NEW, "TOKO BARU")
    at = _check_noo(_same(_ok(_open())))
    _upload_noo(at, _noo_line(), line("GTIDST901001", "ST00001", "F1", "SENIN", "Minggu Ganjil", "1"))
    assert "bukan toko NOO" in _texts(at) and _button(at, "pjp_submit").disabled
    assert bq.scripts == []


def test_same_a_new_store_mapped_earlier_this_month_is_carried_not_lost(bq):
    bq.add_new_store(NEW, "TOKO BARU")
    bq.pjp.append(pjp_row(TARGET, DIST, "GTIDST901001", "BUDI", NEW, "F1", "KAMIS", "Genap", "2"))
    at = _check_noo(_same(_ok(_open())))
    assert "sudah di-mapping pada bulan ini" in _texts(at) and not _noo_uploaders(at)
    _confirm(_submit(at))
    assert ("GTIDST901001", NEW, "F1", "KAMIS", "Genap", "2") in _tuples(bq.rows(TARGET, DIST))
    assert len(bq.rows(TARGET, DIST)) == 4


@pytest.mark.parametrize("choose", [_same, _all])
def test_when_new_stores_cannot_be_checked_nothing_can_be_submitted(bq, choose):
    bq.fail_noo = True
    at = choose(_ok(_open()))
    if choose is _same:
        _check_noo(at)
    else:
        _upload(at, *EDITED)
    assert "Gagal memeriksa toko NOO" in _texts(at) and "backend exploded" not in _texts(at)
    assert _button(at, "pjp_submit").disabled and bq.scripts == []


def test_a_new_store_added_while_the_dialog_was_open_stops_the_write(bq):
    at = _submit(_upload(_all(_ok(_open())), *EDITED))
    bq.add_new_store(NEW, "TOKO BARU")
    _confirm(at)
    assert bq.scripts == [] and "1 toko NOO baru muncul setelah preview ini dibuat" in _texts(at)


def test_a_new_store_the_cached_master_does_not_have_yet_is_reloaded(bq):
    bq.add_new_store(NEW, "TOKO BARU")
    bq.master_lag = 1                                                              # cached before the store existed
    at = _upload(_all(_ok(_open())), *EDITED, _noo_line())
    assert "1 toko NOO" in _texts(at) and "belum lengkap" not in _texts(at)
    assert not _button(at, "pjp_submit").disabled


def test_a_new_store_the_master_cannot_resolve_is_reported_and_not_forced(bq):
    bq.add_new_store(NEW, "TOKO BARU", in_master=False)                            # e.g. no store name
    at = _upload(_all(_ok(_open())), *EDITED)
    assert "1 toko baru tidak diikutkan" in _texts(at) and not _button(at, "pjp_submit").disabled


# ─── viewing what is saved (the former "Lihat PJP" tab) ───────────────────────

def _view_saved(at):
    at.toggle(key="pjp_view_on").set_value(True).run()
    return _ok(at)


def test_saved_pjp_is_not_read_until_asked_for(bq):
    at = _ok(_open())
    assert at.toggle(key="pjp_view_on").value is False
    assert (TARGET, DIST, None) not in bq.reads and not at.get("download_button")


def test_saved_pjp_shows_this_month_of_the_own_distributor_with_filters_and_csv(bq):
    at = _view_saved(_ok(_open()))
    month = at.selectbox(key="pjp_view_month")
    assert month.value == TARGET and len(month.options) == 6 and month.options[0].startswith("Desember 2026")
    table = at.dataframe[0].value
    assert sorted(table["Kode Toko"]) == ["ST00001", "ST00003"] and set(table["Kode Distributor"]) == {DIST}
    assert {"Salesman ID", "Nama Salesman", "Nama Toko", "Frekuensi", "Hari", "Minggu", "Ket. Minggu"} <= set(table.columns)
    assert {m.label: m.value for m in at.metric}["Total baris"] == "2"
    assert "submit memakai" not in _texts(at)
    assert ["Download CSV" in d.proto.label for d in at.get("download_button")] == [True]
    _field(at, "Kode Toko").set_value("ST00003").run()
    assert list(_ok(at).dataframe[0].value["Kode Toko"]) == ["ST00003"]
    assert bq.scripts == []


def test_saved_pjp_looks_back_and_says_when_a_month_is_empty(bq):
    at = _view_saved(_ok(_open()))
    at.selectbox(key="pjp_view_month").set_value(SOURCE).run()
    assert len(_ok(at).dataframe[0].value) == 3
    at.selectbox(key="pjp_view_month").set_value("2026-08").run()
    assert "Tidak ada data PJP untuk distributor" in _texts(_ok(at)) and not at.dataframe


def test_saved_pjp_that_cannot_be_read_is_an_error_not_an_empty_month(bq):
    real = bq.query

    def failing(sql, job_config=None):
        if "ORDER BY nama_salesman, salesman_id, kode_toko" in sql:
            raise RuntimeError("quota exceeded")
        return real(sql, job_config)

    bq.query = failing
    at = _view_saved(_ok(_open()))
    assert "Gagal memuat data PJP dari Database" in _texts(at) and "quota exceeded" not in _texts(at)
    assert "Tidak ada data PJP untuk distributor" not in _texts(at)


def test_saved_pjp_shows_the_new_rows_right_after_a_save(bq):
    at = _view_saved(_ok(_open()))
    assert len(at.dataframe[0].value) == 2
    _confirm(_submit(_check_noo(_same(at))))
    again = _view_saved(_after_save(at))           # the cache is process-wide: a stale read would show here
    assert sorted(again.dataframe[0].value["Kode Toko"]) == ["ST00001", "ST00002", "ST00003"]


def test_kelola_salesman_page_still_renders(bq):
    at = _open(page="👥 Kelola Salesman")
    assert at.title[0].value == "👥 Kelola Salesman"
    assert not _has(at, "pjp_submit") and not _has(at, "pjp_path_confirm")
