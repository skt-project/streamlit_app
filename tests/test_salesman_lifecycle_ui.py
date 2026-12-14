"""Run the REAL Kelola Salesman screen against an in-memory BigQuery.

The other suites pin the rules (test_salesman_lifecycle.py) and prove the SQL
(test_salesman_lifecycle_live.py). This one executes salesman_pjp.py itself with
Streamlit's AppTest, so the new buttons, panels, confirmations, flash message and cache
refresh are exercised the way a distributor user meets them -- including widget-key
collisions and NameErrors that AST checks cannot see.

BigQuery is replaced by `FakeBQ`: a stateful in-memory gt_salesman_mapping that applies
the two lifecycle scripts with the same guards the SQL has (the SQL itself is proven in
the live suite). Nothing leaves the process; people, IDs and distributors are synthetic.

Skipped automatically when Streamlit cannot be imported (e.g. a starlette mismatch).

Run: pytest tests/test_salesman_lifecycle_ui.py -q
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
    # A broken install fails twice in two different ways: ImportError on the first
    # attempt, RuntimeError("DeltaGeneratorSingleton instance already exists") on the next.
    pytest.skip(f"streamlit AppTest unavailable here: {exc}", allow_module_level=True)

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

SRC = REPO / "salesman_pjp.py"
DIST = "DST901"


def _row(sid, name, active, created, dist=DIST, stype="GTI", updated=None):
    return {"salesman_id": sid, "salesman_type": stype, "distributor_code": dist,
            "salesman": name, "is_active": active, "created_at": created,
            "updated_at": updated or created}


START = [
    _row("GTIDST901001", "BUDI", True, "2026-10-01 00:00:00"),
    _row("GTIDST901002", "SARI", False, "2026-07-02 03:17:47", updated="2026-11-05 08:22:22"),
    _row("GTIDST901004", "CITRA", True, "2026-11-05 08:21:46"),
    # an ID that was replaced once: old holder = history, new holder = the live row
    _row("GTIDST901005", "OLD HOLDER", False, "2026-08-01 00:00:00", updated="2026-09-01 00:00:00"),
    _row("GTIDST901005", "NEW HOLDER", True, "2026-09-01 00:00:00"),
]


class _Job:
    def __init__(self, rows=None, df=None):
        self._rows, self._df = rows or [], df

    def result(self):
        return self._rows

    def to_dataframe(self):
        return self._df if self._df is not None else pd.DataFrame(self._rows)


class FakeBQ:
    """Stateful stand-in for the BigQuery client. Unknown SQL fails loudly."""

    def __init__(self, rows):
        self.rows = [dict(r) for r in rows]
        self.hr = {("BUDI", DIST), ("SARI", DIST), ("CITRA", DIST),
                   ("OLD HOLDER", DIST), ("NEW HOLDER", DIST)}
        self.hr_inserts, self.audit, self.scripts, self.sql = [], [], [], []
        self.pjp_rows = 0

    # -- helpers --------------------------------------------------------------
    def _keyed(self, sid):
        return [r for r in self.rows if r["salesman_id"].upper() == sid.upper()]

    def _active(self, sid=None):
        return [r for r in self.rows if r["is_active"] and (sid is None or r["salesman_id"].upper() == sid.upper())]

    def _ranked(self):
        out = []
        for r in self.rows:
            same = sorted(self._keyed(r["salesman_id"]), key=lambda x: (x["created_at"], x["updated_at"]), reverse=True)
            out.append({**r, "id_rank": same.index(r) + 1, "id_active_rows": len(self._active(r["salesman_id"]))})
        return out

    # -- the client API the app uses -----------------------------------------
    def query(self, sql, job_config=None):
        self.sql.append(sql)
        p = {q.name: q.value for q in (getattr(job_config, "query_parameters", None) or [])}
        if "BEGIN TRANSACTION" in sql:
            return self._script(sql, p)
        if "region_g2g   AS region" in sql:                       # load_distributor_data
            return _Job(df=pd.DataFrame({
                "distributor_name": ["DIST ONE", "DIST TWO"], "region": ["R1", "R1"],
                "distributor_code": [DIST, "DST902"], "asm": ["ASM A", "ASM B"]}))
        if "master_store_database_basis" in sql:                  # load_store_master
            return _Job(df=pd.DataFrame({
                "store_code": ["ST00001"], "store_name": ["TOKO A"], "distributor_name": ["DIST ONE"],
                "distributor_code": [DIST], "region": ["R1"], "asm": ["ASM A"]}))
        if "sfa_pjp_distributor_accounts" in sql:                 # login gate / write guard
            return _Job(rows=[{
                "distributor_code": p.get("code", DIST), "distributor_name": "DIST ONE", "username": "dist901",
                "is_active": True, "input_deadline": date(2099, 1, 1), "created_at": None,
                "updated_at": None, "created_by": "t", "updated_by": "t", "last_login_at": None,
                "password_changed_at": None, "password_hash": ""}])
        if "sfa_pjp_distributor_account_audit" in sql and "INSERT" in sql:
            self.audit.append({"action": p.get("action"), "distributor_code": p.get("code"),
                               "fields": p.get("fields"), "actor": p.get("actor")})
            return _Job()
        if "mapping_ranked" in sql:                               # get_salesman_list
            rows = [r for r in self._ranked() if r["distributor_code"].upper() == p["kode"].upper()]
            rows.sort(key=lambda r: (r["salesman_id"], r["created_at"]), reverse=False)
            df = pd.DataFrame([{
                **r, "nama_salesman": r["salesman"] if (r["salesman"], r["distributor_code"]) in self.hr else None,
                "no_hp": "+620000", "status_salesman": "Eksklusif", "region": "R1",
                "nama_distributor": "DIST ONE", "asm": "ASM A"} for r in rows])
            return _Job(df=df)
        if "AND is_active = TRUE\n        QUALIFY" in sql and "@kode" in sql:   # load_salesman_mapping
            rows = [r for r in self._active() if r["distributor_code"].upper() == p["kode"].upper()]
            return _Job(df=pd.DataFrame(rows, columns=["salesman_id", "salesman_type", "distributor_code",
                                                       "salesman", "is_active"]))
        if "WHERE is_active = TRUE\n        QUALIFY" in sql:              # load_all_salesman_mapping
            return _Job(df=pd.DataFrame(self._active(), columns=["salesman_id", "salesman_type",
                                                                 "distributor_code", "salesman", "is_active"]))
        if "UPPER(TRIM(salesman_id)) = @sid OR is_active = TRUE" in sql:     # lifecycle.fetch_mapping_rows
            return _Job(rows=[r for r in self.rows if r["salesman_id"].upper() == p["sid"] or r["is_active"]])
        if "SELECT 1 AS present" in sql:                                      # lifecycle.hr_row_exists
            return _Job(rows=[{"present": 1}] if (p["name"], p["dist"]) in self.hr else [])
        if "UPPER(TRIM(salesman)) AS salesman" in sql and "is_active = TRUE" in sql:   # fetch_active_rows
            return _Job(rows=[{"distributor_code": r["distributor_code"].upper(), "salesman": r["salesman"].upper()}
                              for r in self._active(p["sid"])])
        if "COUNT(*) AS n" in sql:                                            # transfer.count_pjp_rows
            return _Job(rows=[{"n": self.pjp_rows}])
        if "MAX(CAST(SUBSTR(" in sql:                                         # generate_salesman_id
            return _Job(df=pd.DataFrame({"max_num": [9]}))
        raise AssertionError(f"unrouted SQL in the UI test:\n{sql[:400]}")

    def load_table_from_dataframe(self, df, table, job_config=None):
        assert table.endswith("gt_master_salesman"), table      # the only load the new flows make
        rec = df.iloc[0].to_dict()
        self.hr_inserts.append(rec)
        self.hr.add((str(rec["nama_salesman"]).upper(), str(rec["kode_distributor"]).upper()))
        return _Job()

    # -- the two scripts, with the same guards as the SQL ----------------------
    def _script(self, sql, p):
        self.scripts.append(sql)
        sid_u, dist, now = p["sid_u"], p["dist"], p["now"]
        if "SET is_active = TRUE, updated_at = @now" in sql:       # reactivation
            assert not self._active(sid_u), "ALREADY_ACTIVE"
            hit = [r for r in self.rows if r["salesman_id"].upper() == sid_u and not r["is_active"]
                   and r["distributor_code"].upper() == dist and r["salesman"].upper() == p["name"]
                   and r["created_at"] == p["created_at"]]
            assert len(hit) == 1, "SOURCE_CHANGED"
            hit[0].update(is_active=True, updated_at=now)
        else:                                                      # replacement
            assert not [r for r in self._active() if r["distributor_code"].upper() == dist
                        and r["salesman"].upper() == p["new_name"] and r["salesman_id"].upper() != sid_u], "NAME_TAKEN"
            hit = [r for r in self._active(sid_u) if r["distributor_code"].upper() == dist
                   and r["salesman"].upper() == p["old_name"]]
            assert len(hit) == int(p["expected_retired"]), "SOURCE_CHANGED"
            for r in hit:
                r.update(is_active=False, updated_at=now)
            self.rows.append(_row(p["sid"], p["new_name"], True, now, dist=dist, stype=p["stype"]))
        assert len(self._active(sid_u)) == 1, "POSTCONDITION"
        return _Job()


@pytest.fixture
def bq(monkeypatch):
    import google.cloud.bigquery as gbq
    from google.oauth2 import service_account
    import streamlit as st

    fake = FakeBQ(START)
    monkeypatch.setattr(gbq, "Client", lambda *a, **k: fake)
    for ctor in ("from_service_account_file", "from_service_account_info"):
        monkeypatch.setattr(service_account.Credentials, ctor, classmethod(lambda cls, *a, **k: object()))
    st.cache_data.clear()
    yield fake
    st.cache_data.clear()


def _open():
    at = AppTest.from_file(str(SRC), default_timeout=90)
    at.secrets["bigquery"] = {"dataset": "gt_schema"}
    at.session_state["auth_role"] = "distributor"
    at.session_state["distributor_authenticated"] = True
    at.session_state["authenticated_distributor_code"] = DIST
    at.session_state["authenticated_distributor_name"] = "DIST ONE"
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def _labels(at):
    return [b.label for b in at.button]


def _keys(at):
    return {b.key for b in at.button if b.key}


def _button(at, key):
    return next(b for b in at.button if b.key == key)


def _submit(at, label):
    return next(b for b in at.button if b.label == label)


def _texts(at):
    out = []
    for kind in (at.success, at.error, at.warning, at.info, at.markdown, at.caption):
        out += [str(e.value) for e in kind]
    return "\n".join(out)


# ─── The roster: a deactivated ID is no longer a dead end ────────────────────

def test_roster_renders_and_inactive_rows_now_have_actions(bq):
    at = _open()
    keys = _keys(at)
    assert {"react_GTIDST901002", "rep_GTIDST901002"} <= keys             # the deactivated ID: Aktifkan + Ganti
    assert not {"edit_GTIDST901002", "deact_GTIDST901002"} & keys        # but not Edit / Nonaktif
    assert {"edit_GTIDST901001", "rep_GTIDST901001", "deact_GTIDST901001"} <= keys   # active rows unchanged
    assert "📜 riwayat" in "\n".join(str(m.value) for m in at.markdown)  # history row: read-only


def test_the_replaced_id_has_exactly_one_set_of_buttons_and_its_panels_do_not_collide(bq):
    """GTIDST901005 has two rows. Opening Edit used to draw the panel (and its form
    keys) once per row, which Streamlit rejects with a duplicate-widget error."""
    at = _open()
    assert [b.key for b in at.button].count("edit_GTIDST901005") == 1
    _button(at, "edit_GTIDST901005").click().run()
    assert not at.exception, [e.value for e in at.exception]
    for key in ("react_GTIDST901005", "react_GTIDST901001"):
        assert key not in _keys(at)                                       # never offered on an active ID


# ─── Aktifkan Kembali ────────────────────────────────────────────────────────

def test_reactivation_end_to_end_keeps_the_id_and_refreshes_the_roster(bq):
    at = _open()
    before_rows, before_ids = len(bq.rows), {r["salesman_id"] for r in bq.rows}
    _button(at, "react_GTIDST901002").click().run()
    assert not at.exception, [e.value for e in at.exception]
    text = _texts(at)
    assert "Aktifkan Kembali" in text and "Tidak ada ID baru" in text and "GTIDST901002" in text

    confirm = next(c for c in at.checkbox if c.key == "confirm_react_GTIDST901002")
    go = _button(at, "do_react_GTIDST901002")
    assert go.disabled                                                    # nothing happens without the confirmation
    confirm.check().run()
    _button(at, "do_react_GTIDST901002").click().run()
    assert not at.exception, [e.value for e in at.exception]

    sari = next(r for r in bq.rows if r["salesman_id"] == "GTIDST901002")
    assert sari["is_active"] is True and sari["salesman"] == "SARI" and sari["distributor_code"] == DIST
    assert len(bq.rows) == before_rows and {r["salesman_id"] for r in bq.rows} == before_ids   # no new row, no new ID
    assert len(bq.scripts) == 1 and bq.hr_inserts == []
    assert [a["action"] for a in bq.audit] == ["REACTIVATE_SALESMAN"]
    assert bq.audit[0]["actor"] == f"distributor:{DIST}" and bq.audit[0]["distributor_code"] == DIST

    assert "react_GTIDST901002" not in _keys(at)                          # now an active row
    assert "edit_GTIDST901002" in _keys(at)
    assert any("aktif kembali" in str(s.value) for s in at.success)       # the message survives the rerun
    # the ID is selectable in PJP again: both session copies were rebuilt from fresh data
    assert "GTIDST901002" in set(at.session_state["pjp_salesman_all_df"]["salesman_id"])
    assert "GTIDST901002" in set(at.session_state["pjp_salesman_df"]["salesman_id"])
    assert at.session_state["action_mode"] is None


def test_reactivation_is_refused_when_the_data_changed_under_the_screen(bq):
    at = _open()
    _button(at, "react_GTIDST901002").click().run()
    next(c for c in at.checkbox if c.key == "confirm_react_GTIDST901002").check().run()
    # an admin transfers the ID elsewhere while the panel is open
    bq.rows.append(_row("GTIDST901002", "SARI", True, "2026-12-01 00:00:00", dist="DST902"))
    _button(at, "do_react_GTIDST901002").click().run()
    assert not at.exception
    assert bq.scripts == [] and bq.audit == []                            # refused before any write
    assert any("DST902" in str(e.value) or "aktif" in str(e.value) for e in at.error)


# ─── Ganti: a new person takes the old ID ────────────────────────────────────

def _settle(at):
    """AppTest keeps a form's widgets in its element tree after st.rerun() has replaced the
    form with the review screen (a browser drops them), and then cannot serialise state that
    Streamlit already discarded. Pin those values so the next interaction can run."""
    def stale(widget):
        return widget.key not in at.session_state

    for w in at.date_input:
        if stale(w):
            w.set_value(date(2026, 1, 1))
    for w in at.selectbox:
        if stale(w):
            w.select_index(0)
    for w in at.number_input:
        if stale(w):
            w.set_value(0)
    for w in at.text_input:
        if stale(w):
            w.input("")


def _fill_replace_form(at, sid, name):
    at.text_input(key=f"rep_{sid}_nama").input(name)
    at.text_input(key=f"rep_{sid}_spv_int").input("SPV CONTOH")
    at.text_input(key=f"rep_{sid}_hp").input("08123456789")
    _submit(at, "🔍 Tinjau Penggantian").click().run()
    _settle(at)


def test_replacing_a_deactivated_id_with_a_new_person_end_to_end(bq):
    at = _open()
    before_ids = {r["salesman_id"] for r in bq.rows}
    _button(at, "rep_GTIDST901002").click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert "ID tidak berubah dan tidak ada ID baru" in _texts(at)

    _fill_replace_form(at, "GTIDST901002", "dewi  lestari")
    assert not at.exception, [e.value for e in at.exception]
    assert bq.hr_inserts == [] and bq.scripts == []                       # the form alone writes NOTHING
    review = _texts(at)
    assert "Tinjau penggantian" in review and "DEWI LESTARI" in review and "SARI" in review
    assert "`GTIDST901002`" in review

    assert _button(at, "do_rep_GTIDST901002").disabled
    next(c for c in at.checkbox if c.key == "confirm_rep_GTIDST901002").check().run()
    _button(at, "do_rep_GTIDST901002").click().run()
    assert not at.exception, [e.value for e in at.exception]

    assert [h["nama_salesman"] for h in bq.hr_inserts] == ["DEWI LESTARI"]   # HR first ...
    assert len(bq.scripts) == 1                                              # ... then ONE atomic mapping script
    mine = [r for r in bq.rows if r["salesman_id"] == "GTIDST901002"]
    assert sorted((r["salesman"], r["is_active"]) for r in mine) == [("DEWI LESTARI", True), ("SARI", False)]
    assert {r["salesman_id"] for r in bq.rows} == before_ids                 # no new ID anywhere
    assert [a["action"] for a in bq.audit] == ["REPLACE_SALESMAN"]
    assert any("dipegang" in str(s.value) and "DEWI LESTARI" in str(s.value) for s in at.success)
    assert "GTIDST901002" in set(at.session_state["pjp_salesman_all_df"]["salesman_id"])


def test_replacing_an_active_id_retires_the_old_holder_as_history(bq):
    at = _open()
    _button(at, "rep_GTIDST901001").click().run()
    _fill_replace_form(at, "GTIDST901001", "Eka")
    next(c for c in at.checkbox if c.key == "confirm_rep_GTIDST901001").check().run()
    _button(at, "do_rep_GTIDST901001").click().run()
    assert not at.exception, [e.value for e in at.exception]
    mine = [r for r in bq.rows if r["salesman_id"] == "GTIDST901001"]
    assert sorted((r["salesman"], r["is_active"]) for r in mine) == [("BUDI", False), ("EKA", True)]
    assert len(bq.active_rows if hasattr(bq, "active_rows") else bq._active("GTIDST901001")) == 1


def test_replacing_with_a_name_another_active_id_holds_is_refused_before_any_write(bq):
    at = _open()
    _button(at, "rep_GTIDST901002").click().run()
    _fill_replace_form(at, "GTIDST901002", "Citra")
    assert not at.exception
    assert any("GTIDST901004" in str(e.value) for e in at.error)
    assert bq.hr_inserts == [] and bq.scripts == [] and bq.audit == []


def test_the_review_can_be_backed_out_without_writing(bq):
    at = _open()
    _button(at, "rep_GTIDST901002").click().run()
    _fill_replace_form(at, "GTIDST901002", "Dewi")
    _button(at, "back_rep_GTIDST901002").click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert any(b.label == "🔍 Tinjau Penggantian" for b in at.button)       # back at the form
    assert at.text_input(key="rep_GTIDST901002_nama").value == "Dewi"       # what was typed is not lost
    assert at.text_input(key="rep_GTIDST901002_spv_int").value == "SPV CONTOH"
    assert at.text_input(key="rep_GTIDST901002_hp").value == "08123456789"
    assert bq.hr_inserts == [] and bq.scripts == []


# ─── Tambah Salesman Baru can no longer mint a second ID for the same person ──

def test_adding_a_name_that_is_already_a_deactivated_id_is_stopped(bq):
    at = _open()
    next(b for b in at.button if "Tambah Salesman Baru" in b.label).click().run()
    assert not at.exception, [e.value for e in at.exception]
    at.text_input(key="add_bottom_nama").input("sari")
    at.text_input(key="add_bottom_spv_int").input("SPV CONTOH")
    at.text_input(key="add_bottom_hp").input("08123456789")
    _submit(at, "✅ Simpan Salesman Baru").click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert any("GTIDST901002" in str(e.value) and "Aktifkan" in str(e.value) for e in at.error)
    assert bq.hr_inserts == [] and bq.scripts == []                         # nothing minted, nothing written


def test_the_guidance_expander_names_the_three_actions(bq):
    at = _open()
    text = "\n".join(str(m.value) for m in at.markdown)
    for needle in ("Aktifkan", "Ganti", "Pindah Salesman", "Tambah Salesman Baru", "satu orang = satu Salesman ID"):
        assert needle in text


# ─── DST999: the hard-coded trial distributor (sandbox_distributors.py) ───────

def _login_options(flag):
    at = AppTest.from_file(str(SRC), default_timeout=90)
    at.secrets["bigquery"] = {"dataset": "gt_schema"}
    if flag:
        at.secrets["PJP_TEST_DISTRIBUTORS"] = "1"
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return [str(o) for sb in at.selectbox for o in sb.options]


def test_dst999_is_not_offered_to_real_distributors_by_default(bq):
    options = _login_options(flag=False)
    assert any("DST901" in o for o in options)                   # the login list itself works
    assert not any("DST999" in o for o in options)


def test_dst999_appears_in_the_login_list_only_when_the_flag_is_on(bq):
    options = _login_options(flag=True)
    assert any("DST999" in o and "TEST DISTRIBUTOR" in o for o in options)
    assert any("DST901" in o for o in options)                   # real distributors are untouched


def test_switching_the_flag_on_works_with_a_warm_cache_and_off_again_without_a_restart(bq):
    """The reported bug: the app had already cached the master list, the flag was then added to
    the secrets, and DST999 never appeared. The flag must be read on every run."""
    at = AppTest.from_file(str(SRC), default_timeout=90)
    at.secrets["bigquery"] = {"dataset": "gt_schema"}
    at.run()                                                      # cache warm, flag absent
    assert not at.exception, [e.value for e in at.exception]
    assert not any("DST999" in str(o) for sb in at.selectbox for o in sb.options)
    at.secrets["PJP_TEST_DISTRIBUTORS"] = "1"
    at.run()                                                      # same process, same cache
    assert any("DST999" in str(o) for sb in at.selectbox for o in sb.options)
    del at.secrets["PJP_TEST_DISTRIBUTORS"]
    at.run()
    assert not any("DST999" in str(o) for sb in at.selectbox for o in sb.options)


def test_a_flag_pasted_inside_a_secrets_table_still_works(bq):
    at = AppTest.from_file(str(SRC), default_timeout=90)
    at.secrets["bigquery"] = {"dataset": "gt_schema", "PJP_TEST_DISTRIBUTORS": "1"}
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert any("DST999" in str(o) for sb in at.selectbox for o in sb.options)


def test_a_dst999_session_reaches_kelola_salesman_with_an_empty_roster(bq):
    """The trial distributor has no mapping rows yet: the screen must open, not crash, and
    nothing may be written to BigQuery just by opening it."""
    at = AppTest.from_file(str(SRC), default_timeout=90)
    at.secrets["bigquery"] = {"dataset": "gt_schema"}
    at.secrets["PJP_TEST_DISTRIBUTORS"] = "1"
    at.session_state["auth_role"] = "distributor"
    at.session_state["distributor_authenticated"] = True
    at.session_state["authenticated_distributor_code"] = "DST999"
    at.session_state["authenticated_distributor_name"] = "TEST DISTRIBUTOR (UJI COBA)"
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert any("Kelola Salesman" in str(t.value) for t in at.title)
    assert any(b.label and "Tambah Salesman Baru" in b.label for b in at.button)
    assert bq.scripts == [] and bq.hr_inserts == [] and bq.audit == []
