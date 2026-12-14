"""Reactivating a salesman, or giving a resigned salesman's ID to a new person --
always KEEPING the salesman_id.

Business case: a deactivated Salesman ID was a dead end. Kelola Salesman only offered
Edit / Ganti / Nonaktif on ACTIVE rows, so the only way to put someone back, or to
replace a resigned salesman, was "Tambah Salesman Baru", which mints a new ID and leaves
one person with two IDs and a split PJP history. salesman_lifecycle.py reactivates /
replaces on the EXISTING id instead.

These tests are hermetic (fake BigQuery client, no credentials) and use synthetic
people. The SQL itself -- transaction, rollback, double-submit, "never two active rows"
-- is proven against real BigQuery by tests/test_salesman_lifecycle_live.py (opt-in,
TEMP tables, synthetic rows).

Run: pytest tests/test_salesman_lifecycle.py -q
"""
from __future__ import annotations

import ast
import inspect
import re
import sys
import types
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[1]
TESTS_DIR = Path(__file__).resolve().parent
for _p in (str(REPO), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import salesman_lifecycle as L  # noqa: E402
import salesman_transfer as T  # noqa: E402
from test_pjp_import import SP, _row, _workbook  # noqa: E402

SRC = REPO / "salesman_pjp.py"
MAPPING = "proj.gt_schema.gt_salesman_mapping"
HR = "proj.gt_schema.gt_master_salesman"


def _map(sid, dist, name, active=True, stype="GTI", created="2026-10-01 00:00:00", updated=None):
    return {"salesman_id": sid, "salesman_type": stype, "distributor_code": dist,
            "salesman": name, "is_active": active,
            "created_at": created, "updated_at": updated or created}


# DST901: SARI left (ID deactivated); CITRA was added with a NEW id as her replacement.
SARI_OFF = _map("GTIDST901002", "DST901", "SARI", active=False,
                created="2026-07-02 03:17:47", updated="2026-11-05 08:22:22")
BUDI = _map("GTIDST901001", "DST901", "BUDI")
CITRA = _map("GTIDST901004", "DST901", "CITRA", created="2026-11-05 08:21:46")
ROSTER = [SARI_OFF, BUDI, CITRA]          # fetch_mapping_rows: the ID's rows + every active row


def _react(rows=None, sid="GTIDST901002", acting="DST901", **kw):
    return L.plan_reactivation(sid, acting, rows if rows is not None else ROSTER, **kw)


def _repl(new="DEWI", rows=None, sid="GTIDST901002", acting="DST901"):
    return L.plan_replacement(sid, acting, new, rows if rows is not None else ROSTER)


def _refused(fn, code):
    with pytest.raises(L.LifecycleError) as exc:
        fn()
    assert exc.value.code == code
    return exc.value.message


# ─── 1. Reactivation: same ID, same data, nothing generated ──────────────────

def test_reactivation_keeps_the_existing_id_type_name_and_distributor():
    plan = _react()
    assert (plan.salesman_id, plan.salesman_type, plan.salesman_name, plan.distributor) == \
        ("GTIDST901002", "GTI", "SARI", "DST901")
    assert plan.created_at == "2026-07-02 03:17:47"        # identifies the exact row to flip


def test_reactivation_has_no_way_to_rename_retype_or_rehome():
    """The caller supplies the ID and who is acting -- nothing else. Name, type and
    distributor can only come from the ID's own row."""
    params = set(inspect.signature(L.plan_reactivation).parameters)
    assert params == {"salesman_id", "acting_distributor", "mapping_rows", "hr_exists"}


def test_input_is_normalized_but_the_stored_id_is_kept():
    plan = _react(sid="  gtidst901002 ")
    assert plan.salesman_id == "GTIDST901002"


def test_the_newest_row_of_an_id_with_history_is_the_one_reactivated():
    older = _map("GTIDST901002", "DST901", "OLD HOLDER", active=False, created="2026-01-01 00:00:00")
    plan = _react(rows=[older, SARI_OFF, BUDI])
    assert plan.salesman_name == "SARI" and plan.created_at == "2026-07-02 03:17:47"


def test_an_already_active_id_is_refused_not_activated_twice():
    msg = _refused(lambda: _react(sid="GTIDST901001"), L.ALREADY_ACTIVE)
    assert "sudah aktif" in msg


def test_an_id_active_at_another_distributor_is_refused():
    moved_old = _map("GTIDST901003", "DST901", "RIO", active=False, created="2026-09-01 00:00:00")
    moved_new = _map("GTIDST901003", "DST902", "RIO", created="2026-10-01 00:00:00")
    msg = _refused(lambda: _react(rows=[moved_old, moved_new], sid="GTIDST901003"), L.ACTIVE_ELSEWHERE)
    assert "DST902" in msg


def test_an_id_active_twice_is_refused_never_auto_repaired():
    twin = _map("GTIDST901002", "DST903", "SARI")
    flip = _map("GTIDST901002", "DST901", "SARI")
    _refused(lambda: _react(rows=[flip, twin]), L.AMBIGUOUS_OWNER)


def test_a_distributor_cannot_reactivate_another_distributors_id():
    msg = _refused(lambda: _react(acting="DST902"), L.WRONG_DISTRIBUTOR)
    assert "DST901" in msg and "DST902" in msg


def test_missing_acting_distributor_is_refused_rather_than_trusted():
    _refused(lambda: _react(acting=""), L.NO_ACTING_DISTRIBUTOR)
    _refused(lambda: _react(acting=None), L.NO_ACTING_DISTRIBUTOR)


def test_unknown_and_empty_ids_are_refused():
    _refused(lambda: _react(sid="GTIDST999999"), L.NOT_FOUND)
    _refused(lambda: _react(sid="  "), L.EMPTY_ID)


def test_reactivating_a_name_an_active_id_already_holds_is_refused():
    """Roster and HR join by name + distributor: two active IDs with one name swap data.
    It is also exactly 'one person, two IDs'."""
    dupe = _map("GTIDST901009", "DST901", "SARI", created="2026-11-20 00:00:00")
    msg = _refused(lambda: _react(rows=ROSTER + [dupe]), L.NAME_TAKEN)
    assert "GTIDST901009" in msg


def test_an_inactive_namesake_does_not_block():
    other_off = _map("GTIDST901008", "DST901", "SARI", active=False, created="2026-01-01 00:00:00")
    assert _react(rows=ROSTER + [other_off]).salesman_name == "SARI"


def test_the_same_name_active_at_another_distributor_is_a_warning_not_a_refusal():
    elsewhere = _map("GTIDST902005", "DST902", "SARI")
    plan = _react(rows=ROSTER + [elsewhere])
    assert len(plan.warnings) == 1 and "GTIDST902005" in plan.warnings[0]
    assert "satu orang tidak boleh punya dua ID" in plan.warnings[0]


def test_missing_hr_row_is_a_warning_and_the_id_is_still_usable():
    plan = _react(hr_exists=False)
    assert any("HR" in w for w in plan.warnings)


def test_a_row_without_a_name_or_type_is_refused():
    _refused(lambda: _react(rows=[_map("GTIDST901002", "DST901", "  ", active=False)]), L.MISSING_NAME)
    _refused(lambda: _react(rows=[_map("GTIDST901002", "DST901", "SARI", active=False, stype="")]),
             L.MISSING_TYPE)


def test_nan_values_from_pandas_are_treated_as_blank_not_as_text():
    row = _map("GTIDST901002", "DST901", float("nan"), active=False)
    _refused(lambda: _react(rows=[row]), L.MISSING_NAME)


# ─── 2. Replacement: a new person takes the SAME id ──────────────────────────

def test_replacement_of_an_inactive_id_keeps_id_and_type_and_needs_no_retire():
    plan = _repl("DEWI")
    assert (plan.salesman_id, plan.salesman_type, plan.old_name, plan.new_name,
            plan.distributor, plan.was_active) == ("GTIDST901002", "GTI", "SARI", "DEWI", "DST901", False)


def test_replacement_of_an_active_id_retires_the_current_holder():
    plan = _repl("DEWI", sid="GTIDST901001")
    assert plan.was_active is True and plan.old_name == "BUDI" and plan.new_name == "DEWI"
    assert plan.salesman_id == "GTIDST901001"


def test_the_new_name_is_cleaned_the_same_way_names_are_stored():
    assert _repl("  dewi   lestari ").new_name == "DEWI LESTARI"


def test_replacement_cannot_change_the_id_type_or_distributor():
    params = set(inspect.signature(L.plan_replacement).parameters)
    assert params == {"salesman_id", "acting_distributor", "new_name", "mapping_rows"}


def test_replacing_a_holder_with_the_same_name_is_pointed_to_the_right_action():
    assert "Edit" in _refused(lambda: _repl("budi", sid="GTIDST901001"), L.SAME_NAME)
    assert "Aktifkan Kembali" in _refused(lambda: _repl("Sari"), L.SAME_NAME)


def test_a_replacement_name_an_active_id_already_holds_is_refused():
    msg = _refused(lambda: _repl("CITRA"), L.NAME_TAKEN)
    assert "GTIDST901004" in msg


def test_a_distributor_cannot_replace_on_another_distributors_id():
    _refused(lambda: _repl("DEWI", acting="DST902"), L.WRONG_DISTRIBUTOR)
    # the ID that is ACTIVE at DST901 is not DST902's either
    _refused(lambda: _repl("DEWI", sid="GTIDST901001", acting="DST902"), L.WRONG_DISTRIBUTOR)


def test_replacement_input_errors():
    _refused(lambda: _repl("   "), L.MISSING_NAME)
    _refused(lambda: _repl("DEWI", sid="GTIDST999999"), L.NOT_FOUND)
    _refused(lambda: _repl("DEWI", sid=""), L.EMPTY_ID)
    _refused(lambda: _repl("DEWI", acting=""), L.NO_ACTING_DISTRIBUTOR)


def test_replacing_an_id_active_in_two_places_is_refused():
    twin = _map("GTIDST901001", "DST903", "BUDI")
    _refused(lambda: _repl("DEWI", rows=ROSTER + [twin], sid="GTIDST901001"), L.AMBIGUOUS_OWNER)


def test_the_same_person_under_another_id_is_warned_about():
    elsewhere = _map("GTIDST902005", "DST902", "DEWI")
    plan = _repl("DEWI", rows=ROSTER + [elsewhere])
    assert "GTIDST902005" in plan.warnings[0]


# ─── 3. Transfer and reactivation do not step on each other ──────────────────

DEST_ONE = {"name": "DIST ONE", "region": "R1", "asm": "ASM A"}
DEST_TWO = {"name": "DIST TWO", "region": "R1", "asm": "ASM B"}


def test_after_a_transfer_neither_distributor_can_resurrect_the_old_owner_row():
    """Transfer = old row inactive + same ID active at the destination. The origin must
    not be able to switch its dead row back on (two owners), and the destination has
    nothing to reactivate."""
    old = _map("GTIDST901003", "DST901", "RIO", active=False, created="2026-09-01 00:00:00",
               updated="2026-11-10 11:00:00")
    new = _map("GTIDST901003", "DST902", "RIO", created="2026-11-10 11:00:00")
    _refused(lambda: _react(rows=[old, new], sid="GTIDST901003", acting="DST901"), L.ACTIVE_ELSEWHERE)
    _refused(lambda: _react(rows=[old, new], sid="GTIDST901003", acting="DST902"), L.ALREADY_ACTIVE)


def test_transfer_still_keeps_the_id_and_refuses_an_inactive_one():
    """Unchanged behaviour of the existing feature (salesman_transfer.py is untouched)."""
    rio = _map("GTIDST901003", "DST358", "RIO")
    plan = T.plan_transfer("GTIDST901003", "DST902", [rio],
                           {"nama_spv_internal": "SPV CONTOH"}, {"DST358": DEST_ONE, "DST902": DEST_TWO})
    assert plan.salesman_id == "GTIDST901003" and plan.to_distributor == "DST902"
    with pytest.raises(T.TransferError) as exc:
        T.plan_transfer("GTIDST901002", "DST902", [SARI_OFF],
                        {"nama_spv_internal": "SPV CONTOH"}, {"DST901": DEST_ONE, "DST902": DEST_TWO})
    assert exc.value.code == T.INACTIVE


# ─── 4. Which rows get which buttons ─────────────────────────────────────────

@pytest.mark.parametrize("is_active,rank,active_rows,expected", [
    (True, 1, 1, ("edit", "replace", "deactivate")),
    (True, 2, 1, ("edit", "replace", "deactivate")),      # active is always actionable
    (False, 1, 0, ("reactivate", "replace")),             # a deactivated ID: no longer a dead end
    (False, 2, 0, ()),                                     # an older row of an ID: history
    (False, 1, 1, ()),                                     # ID is active elsewhere: history
    (False, 2, 1, ()),                                     # replaced ID's old row: history
    (False, 1.0, 0.0, ("reactivate", "replace")),         # pandas hands back floats / numpy ints
    (False, float("nan"), float("nan"), ("reactivate", "replace")),  # columns missing -> server re-checks
    (None, 1, 0, ("reactivate", "replace")),
])
def test_row_actions(is_active, rank, active_rows, expected):
    assert L.row_actions(is_active, rank, active_rows) == expected


def test_at_most_one_row_per_id_is_ever_actionable():
    """Duplicate buttons / panels for one ID would crash Streamlit (duplicate widget keys)
    and offer 'Aktifkan' on a history row. Whatever the history, one row owns the ID."""
    rows = [
        {"sid": "A", "is_active": False, "rank": 3, "active_rows": 1},
        {"sid": "A", "is_active": False, "rank": 2, "active_rows": 1},
        {"sid": "A", "is_active": True, "rank": 1, "active_rows": 1},
        {"sid": "B", "is_active": False, "rank": 2, "active_rows": 0},
        {"sid": "B", "is_active": False, "rank": 1, "active_rows": 0},
    ]
    actionable = [r["sid"] for r in rows if L.row_actions(r["is_active"], r["rank"], r["active_rows"])]
    assert sorted(actionable) == ["A", "B"]


def _roster_row(sid, name, active, rank=1, active_rows=0, dist="DST901"):
    return {"salesman_id": sid, "salesman": name, "nama_salesman": name, "is_active": active,
            "id_rank": rank, "id_active_rows": active_rows, "distributor_code": dist}


def test_adding_a_name_that_is_already_a_deactivated_id_is_caught():
    roster = [_roster_row("GTIDST901002", "SARI", False), _roster_row("GTIDST901001", "BUDI", True, 1, 1)]
    assert L.find_reusable_inactive_ids(roster, " sari ", "DST901") == ["GTIDST901002"]


def test_adding_is_not_blocked_for_active_history_other_names_or_other_distributors():
    roster = [
        _roster_row("GTIDST901002", "SARI", False, rank=2, active_rows=1),   # history of an active ID
        _roster_row("GTIDST901001", "BUDI", True, 1, 1),                     # active: a different problem
        _roster_row("GTIDST902001", "SARI", False, dist="DST902"),           # someone else's roster
    ]
    assert L.find_reusable_inactive_ids(roster, "SARI", "DST901") == []
    assert L.find_reusable_inactive_ids(roster, "NEW PERSON", "DST901") == []
    assert L.find_reusable_inactive_ids(roster, "", "DST901") == []


# ─── 5. The writes are ONE transactional script each ─────────────────────────

REACT = L.build_reactivation_script(MAPPING)
REPLACE = L.build_replacement_script(MAPPING)


def _code(script):
    """What the engine executes: comments are explanation, not behaviour."""
    return "\n".join(line.split("--")[0] for line in script.splitlines())


@pytest.mark.parametrize("script", [REACT, REPLACE], ids=["reactivate", "replace"])
def test_script_is_a_single_transaction_with_rollback_on_any_error(script):
    assert script.count("BEGIN TRANSACTION") == 1 and script.count("COMMIT TRANSACTION") == 1
    assert "EXCEPTION WHEN ERROR THEN" in script
    assert script.index("ROLLBACK TRANSACTION") > script.index("EXCEPTION WHEN ERROR")
    assert script.index("BEGIN TRANSACTION") < script.index("UPDATE") < script.index("COMMIT TRANSACTION")


@pytest.mark.parametrize("script", [REACT, REPLACE], ids=["reactivate", "replace"])
def test_script_never_generates_an_id_deletes_a_row_or_touches_pjp(script):
    low = _code(script).lower()
    assert "generate" not in low
    assert "delete" not in low and "truncate" not in low and "drop " not in low
    assert "pjp" not in low and "master_salesman`" not in low   # HR + PJP tables are not in here


@pytest.mark.parametrize("script", [REACT, REPLACE], ids=["reactivate", "replace"])
def test_script_ends_by_asserting_exactly_one_active_row_at_the_distributor(script):
    asserts = re.findall(r"ASSERT\s*\((.*?)\)\s*=\s*(\d)\s*AS\s*'([^']*)'", _code(script), flags=re.S)
    post = [a for a in asserts if a[2].startswith("POSTCONDITION")]
    assert len(post) == 2 and all(a[1] == "1" for a in post)
    anywhere, at_dist = post
    assert "salesman_id)) = @sid_u" in anywhere[0] and "is_active = TRUE" in anywhere[0]
    assert "@dist" not in anywhere[0]                          # exactly one active row, wherever it is
    assert "UPPER(TRIM(distributor_code)) = @dist" in at_dist[0]


def test_reactivation_flips_one_row_in_place_and_adds_nothing():
    code = _code(REACT)
    assert "INSERT" not in code                                 # no new row, so no new ID
    update = code[code.index("UPDATE"):code.index("IF @@row_count")]
    assert "SET is_active = TRUE, updated_at = @now" in update
    for guard in ("@sid_u", "@dist", "@name", "@created_at"):    # exactly the row the user was shown
        assert guard in update
    assert "IF @@row_count != 1 THEN" in code and "SOURCE_CHANGED" in code
    assert "salesman_type" not in update and "salesman =" not in update.split("WHERE")[0]


def test_reactivation_refuses_an_id_that_is_already_active_or_a_taken_name_before_writing():
    code = _code(REACT)
    first_asserts = code[:code.index("UPDATE")]
    assert "ALREADY_ACTIVE" in first_asserts and "NAME_TAKEN" in first_asserts


def test_replacement_retires_the_holder_by_id_distributor_and_name_then_inserts_the_same_id():
    code = _code(REPLACE)
    update = code[code.index("UPDATE"):code.index("IF @@row_count")]
    assert "is_active = FALSE" in update and "is_active = TRUE" in update
    assert "UPPER(TRIM(salesman)) = @old_name" in update       # a double submit cannot retire the new holder
    assert "IF @@row_count != @expected_retired THEN" in code
    insert = code[code.index("INSERT INTO"):code.index("ASSERT", code.index("INSERT INTO"))]
    assert "VALUES (@sid, @stype, @dist, @new_name, TRUE, @now, @now)" in insert
    assert code.index("NAME_TAKEN") < code.index("UPDATE") < code.index("INSERT INTO")


@pytest.mark.parametrize("script", [REACT, REPLACE], ids=["reactivate", "replace"])
def test_values_are_parameters_only_never_interpolated(script):
    assert "GTIDST901002" not in script and "SARI" not in script and "DST901" not in script


@pytest.mark.parametrize("builder", [L.build_reactivation_script, L.build_replacement_script])
@pytest.mark.parametrize("bad", ["x`; DROP TABLE y; --", "a b", "", "t;t"])
def test_unsafe_table_names_are_rejected(builder, bad):
    with pytest.raises(ValueError):
        builder(bad)


def _used_params(script):
    return set(re.findall(r"@([a-z_0-9]+)", script)) - {"error", "row_count"}


def test_every_script_parameter_is_supplied_and_nothing_else():
    now = "2026-12-07 10:00:00"
    assert {p.name for p in L.build_reactivation_params(_react(), now)} == _used_params(REACT)
    assert {p.name for p in L.build_replacement_params(_repl(), now)} == _used_params(REPLACE)


def test_replacement_params_carry_the_existing_id_type_and_retire_count():
    values = {p.name: p.value for p in L.build_replacement_params(_repl(), "2026-12-07 10:00:00")}
    assert values["sid"] == "GTIDST901002" and values["stype"] == "GTI" and values["new_name"] == "DEWI"
    assert values["expected_retired"] == 0
    values = {p.name: p.value for p in L.build_replacement_params(_repl(sid="GTIDST901001"), "x")}
    assert values["expected_retired"] == 1 and values["old_name"] == "BUDI"


# ─── 6. Execution and partial failure ────────────────────────────────────────

class _Job:
    def __init__(self, rows=None, error=None):
        self._rows, self._error = rows or [], error

    def result(self):
        if self._error:
            raise self._error
        return self._rows


class _Client:
    """Routes by SQL text and records everything. The script is the only write."""

    def __init__(self, script_error=None, active=(), active_error=None):
        self.queries = []
        self.script_error, self.active, self.active_error = script_error, list(active), active_error

    def query(self, sql, job_config=None):
        self.queries.append(sql)
        if "BEGIN TRANSACTION" in sql:
            return _Job(error=self.script_error)
        if self.active_error:
            return _Job(error=self.active_error)
        return _Job(rows=[{"distributor_code": d, "salesman": n} for d, n in self.active])

    @property
    def writes(self):
        return [q for q in self.queries if "BEGIN TRANSACTION" in q]


def test_reactivation_success_is_one_job_and_nothing_else():
    client = _Client()
    assert L.execute_reactivation(client, _react(), MAPPING, now="2026-12-07 10:00:00") == (True, "")
    assert len(client.queries) == 1       # no separate update / insert jobs that could half-apply


def test_reactivation_failure_says_nothing_changed_and_the_id_stays_inactive():
    client = _Client(script_error=RuntimeError("ALREADY_ACTIVE"), active=[])
    ok, msg = L.execute_reactivation(client, _react(), MAPPING)
    assert ok is False and "dibatalkan" in msg and "tetap nonaktif" in msg
    assert len(client.writes) == 1        # no retry, no compensating write


def test_reactivation_dropped_connection_after_commit_is_recognised_as_done():
    client = _Client(script_error=ConnectionError("reset"), active=[("DST901", "SARI")])
    ok, msg = L.execute_reactivation(client, _react(), MAPPING)
    assert ok is True and "SUDAH aktif" in msg and "Jangan diulang" in msg


def test_reactivation_double_submit_is_reported_from_the_data_not_the_engine():
    """Second click: the engine says ALREADY_ACTIVE, but the data shows the ID is active
    under the same name at the same distributor -- that is 'done', not an error."""
    client = _Client(script_error=RuntimeError("ALREADY_ACTIVE"), active=[("DST901", "SARI")])
    ok, msg = L.execute_reactivation(client, _react(), MAPPING)
    assert ok is True and "Jangan diulang" in msg


def test_reactivation_never_reports_two_active_owners_as_fine():
    client = _Client(script_error=RuntimeError("boom"), active=[("DST901", "SARI"), ("DST902", "SARI")])
    ok, msg = L.execute_reactivation(client, _react(), MAPPING)
    assert ok is False and "PERHATIAN" in msg and "DST901 / SARI" in msg and "DST902 / SARI" in msg


def test_reactivation_unknown_outcome_is_said_plainly():
    client = _Client(script_error=ConnectionError("reset"), active_error=ConnectionError("down"))
    ok, msg = L.execute_reactivation(client, _react(), MAPPING)
    assert ok is False and "tidak dapat dipastikan" in msg


def test_replacement_success_is_one_job():
    client = _Client()
    assert L.execute_replacement(client, _repl(), MAPPING, now="2026-12-07 10:00:00") == (True, "")
    assert len(client.queries) == 1


def test_replacement_failure_names_the_unchanged_holder():
    client = _Client(script_error=RuntimeError("NAME_TAKEN"), active=[("DST901", "BUDI")])
    ok, msg = L.execute_replacement(client, _repl(sid="GTIDST901001"), MAPPING)
    assert ok is False and "tetap aktif atas nama BUDI" in msg

    client = _Client(script_error=RuntimeError("NAME_TAKEN"), active=[])
    ok, msg = L.execute_replacement(client, _repl(), MAPPING)
    assert ok is False and "tetap nonaktif" in msg


def test_replacement_double_submit_or_dropped_connection_is_recognised_as_done():
    client = _Client(script_error=ConnectionError("reset"), active=[("DST901", "DEWI")])
    ok, msg = L.execute_replacement(client, _repl("DEWI"), MAPPING)
    assert ok is True and "SUDAH dipegang DEWI" in msg


def test_replacement_never_leaves_the_id_without_a_holder_in_what_it_reports():
    client = _Client(script_error=RuntimeError("boom"), active=[("DST901", "SOMEONE")])
    ok, msg = L.execute_replacement(client, _repl(), MAPPING)
    assert ok is False and "PERHATIAN" in msg and "SOMEONE" in msg


def test_raw_engine_text_is_trimmed_to_one_line():
    err = RuntimeError("first line\nsecond line with the query text SELECT secrets")
    ok, msg = L.execute_reactivation(_Client(script_error=err, active=[]), _react(), MAPPING)
    assert "first line" in msg and "second line" not in msg and "secrets" not in msg


# ─── 7. Replacement: HR first, then the atomic mapping change ────────────────

def test_replacement_writes_hr_first_then_the_mapping_script():
    client, calls = _Client(), []
    ok, msg = L.replace_with_new_person(
        client, _repl(), lambda: (calls.append("hr"), (True, ""))[1], MAPPING, now="2026-12-07 10:00:00")
    assert (ok, msg) == (True, "") and calls == ["hr"] and len(client.writes) == 1


def test_a_failed_hr_write_leaves_everything_untouched():
    client = _Client()
    ok, msg = L.replace_with_new_person(client, _repl(), lambda: (False, "hr down"), MAPPING)
    assert ok is False and client.queries == []                 # the mapping script never ran
    assert "hr down" in msg and "tidak ada yang berubah" in msg.lower() and "GTIDST901002" in msg


def test_a_failed_mapping_script_after_the_hr_write_is_reported_as_safe_to_retry():
    client = _Client(script_error=RuntimeError("SOURCE_CHANGED"), active=[])
    ok, msg = L.replace_with_new_person(client, _repl(), lambda: (True, ""), MAPPING)
    assert ok is False and "aman untuk mengulang" in msg and "DEWI" in msg


# ─── 8. Fresh reads feeding the plans ────────────────────────────────────────

class _ReadClient:
    def __init__(self, mapping, hr_rows):
        self.mapping, self.hr_rows, self.sql = mapping, hr_rows, []

    def query(self, sql, job_config=None):
        self.sql.append(sql)
        return _Job(rows=self.hr_rows if "nama_salesman" in sql else self.mapping)


def test_load_reactivation_plan_reads_fresh_and_attaches_the_hr_warning():
    client = _ReadClient(ROSTER, hr_rows=[{"present": 1}])
    plan = L.load_reactivation_plan(client, MAPPING, HR, "GTIDST901002", "DST901")
    assert plan.warnings == () and len(client.sql) == 2
    client = _ReadClient(ROSTER, hr_rows=[])
    assert any("HR" in w for w in L.load_reactivation_plan(client, MAPPING, HR, "GTIDST901002", "DST901").warnings)


def test_an_unreadable_hr_table_does_not_block_reactivation():
    class Boom(_ReadClient):
        def query(self, sql, job_config=None):
            if "nama_salesman" in sql:
                raise RuntimeError("hr table down")
            return super().query(sql, job_config)

    plan = L.load_reactivation_plan(Boom(ROSTER, []), MAPPING, HR, "GTIDST901002", "DST901")
    assert plan.salesman_id == "GTIDST901002" and plan.warnings == ()


def test_the_mapping_read_is_a_plain_select_over_one_id_plus_the_active_rows():
    client = _ReadClient(ROSTER, [])
    L.fetch_mapping_rows(client, MAPPING, "gtidst901002 ")
    sql = client.sql[0]
    assert sql.lstrip().upper().startswith("SELECT")
    assert "UPPER(TRIM(salesman_id)) = @sid OR is_active = TRUE" in sql


def test_the_hr_check_reads_existence_only_no_pay_or_phone_columns():
    client = _ReadClient([], [{"present": 1}])
    assert L.hr_row_exists(client, HR, "SARI", "DST901") is True
    sql = client.sql[0].lower()
    assert "gaji" not in sql and "no_hp" not in sql and "tunjangan" not in sql


# ─── 9. PJP: the ID is selectable again and ownership stays exclusive ────────

def _roster_df(*rows):
    return pd.DataFrame({
        "salesman_id": [r[0] for r in rows], "salesman": [r[2] for r in rows],
        "salesman_label": [r[0] for r in rows], "distributor_code": [r[1] for r in rows]})


def _stores(dist):
    return pd.DataFrame({
        "store_code": ["ST00001"], "store_name": ["TOKO A"], "region": ["R"], "asm": ["A"],
        "distributor_name": ["D"], "distributor_code": [dist], "store_label": ["ST00001"]})


def _validate(sid, selected, roster):
    stores = _stores(selected)
    df = SP["read_template_sheet"](
        _workbook([_row(**{"Salesman ID": sid, "Kode Toko": "ST00001"}, Frekuensi="F4", Hari="SENIN")]),
        "PJP Template", 2, roster, stores)
    df = df[df["kode_toko"].notna() & (df["kode_toko"].astype(str).str.strip() != "")].reset_index(drop=True)
    return SP["validate_pjp_df"](df, {selected: "D"}, store_df=stores, salesman_df=roster,
                                 selected_dist_code=selected)[0]


# roster = ACTIVE rows (load_all_salesman_mapping), as it looks before / after each action
BEFORE = _roster_df(("GTIDST901001", "DST901", "BUDI"), ("GTIDST901004", "DST901", "CITRA"))
AFTER_REACTIVATE = _roster_df(("GTIDST901001", "DST901", "BUDI"), ("GTIDST901004", "DST901", "CITRA"),
                              ("GTIDST901002", "DST901", "SARI"))
AFTER_REPLACE = _roster_df(("GTIDST901001", "DST901", "BUDI"), ("GTIDST901004", "DST901", "CITRA"),
                           ("GTIDST901002", "DST901", "DEWI"))


def test_a_deactivated_id_is_rejected_by_the_upload_check_until_it_is_reactivated():
    errors = _validate("GTIDST901002", "DST901", BEFORE)
    assert len(errors) == 1 and "tidak ditemukan atau tidak aktif" in errors[0]


def test_a_reactivated_id_validates_for_its_own_distributor_again():
    assert _validate("GTIDST901002", "DST901", AFTER_REACTIVATE) == []


def test_a_reactivated_id_is_still_rejected_for_every_other_distributor():
    errors = _validate("GTIDST901002", "DST902", AFTER_REACTIVATE)
    assert len(errors) == 1 and "bukan milik distributor yang dipilih" in errors[0] and "DST901" in errors[0]


def test_a_replaced_id_validates_for_the_new_holder_with_the_old_prefix():
    assert _validate("GTIDST901002", "DST901", AFTER_REPLACE) == []


def test_neighbours_are_unaffected_by_either_action():
    assert _validate("GTIDST901001", "DST901", AFTER_REACTIVATE) == []
    assert _validate("GTIDST901001", "DST901", AFTER_REPLACE) == []


def _load_lookup_builder():
    """_build_lookup_and_named_ranges: the function that writes the Salesman ID dropdown
    source into the PJP Excel template, extracted from the Streamlit module."""
    from openpyxl.utils import get_column_letter
    from openpyxl.workbook.defined_name import DefinedName
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef)
                and n.name == "_build_lookup_and_named_ranges")
    mod = ast.Module(body=[node], type_ignores=[])
    ast.fix_missing_locations(mod)
    import pjp_hari_minggu as M
    ns = {"pd": pd, "get_column_letter": get_column_letter, "DefinedName": DefinedName,
          "DAY_OPTIONS": M.HARI_CANONICAL_ORDER, "FREQUENCY_OPTIONS": M.FREKUENSI_OPTIONS}
    ns.update({k: getattr(M, k) for k in dir(M) if not k.startswith("__")})
    exec(compile(mod, str(SRC), "exec"), ns)
    return ns["_build_lookup_and_named_ranges"]


def _dropdown_ids(roster):
    from openpyxl import Workbook
    wb = Workbook()
    _load_lookup_builder()(wb, roster, _stores("DST901"))
    lk = wb["Lookup"]
    return {lk.cell(row=i, column=1).value for i in range(2, lk.max_row + 1)} - {None}


def test_the_template_dropdown_lists_the_id_again_only_once_it_is_in_the_active_roster():
    assert "GTIDST901002" not in _dropdown_ids(BEFORE)
    assert "GTIDST901002" in _dropdown_ids(AFTER_REACTIVATE)
    assert {"GTIDST901001", "GTIDST901004"} <= _dropdown_ids(AFTER_REACTIVATE)


# ─── 10. Wiring in the Streamlit module ──────────────────────────────────────

_SRC_TEXT = SRC.read_text(encoding="utf-8")
_TREE = ast.parse(_SRC_TEXT)


def _fn(name):
    return next(n for n in _TREE.body if isinstance(n, ast.FunctionDef) and n.name == name)


def _seg(name):
    return ast.get_source_segment(_SRC_TEXT, _fn(name))


def test_streamlit_module_imports_the_lifecycle_module():
    assert any(isinstance(n, ast.Import) and any(a.name == "salesman_lifecycle" for a in n.names)
               for n in _TREE.body)


@pytest.mark.parametrize("panel", ["_render_reactivate_panel", "_render_replace_panel"])
def test_panels_authorize_the_distributor_then_write_then_refresh_caches(panel):
    seg = _seg(panel)
    assert "assert_distributor_write_access(dist_code)" in seg
    assert "require_admin" not in seg                     # distributor-facing, like Ganti / Nonaktif
    writer = "execute_reactivation" if "reactivate" in panel else "replace_with_new_person"
    assert seg.index("assert_distributor_write_access") < seg.index(writer) < seg.index("_invalidate_salesman_caches()")
    assert seg.index("_invalidate_salesman_caches()") < seg.index("st.rerun()", seg.index(writer))
    assert "ACTION_REACTIVATE_SALESMAN" in seg or "ACTION_REPLACE_SALESMAN" in seg


@pytest.mark.parametrize("panel", ["_render_reactivate_panel", "_render_replace_panel"])
def test_panels_plan_from_the_actors_own_distributor_never_from_the_row_alone(panel):
    seg = _seg(panel)
    planner = "load_reactivation_plan" if "reactivate" in panel else "load_replacement_plan"
    call = seg[seg.index(planner):seg.index(")", seg.index(planner))]
    assert "dist_code" in call                            # ownership is checked against the session's code


@pytest.mark.parametrize("fn", ["_render_reactivate_panel", "_render_replace_panel",
                                "_invalidate_salesman_caches", "_flash", "_show_flash"])
def test_new_screens_never_mint_an_id(fn):
    assert "generate_salesman_id" not in _seg(fn)
    assert "insert_mapping_record" not in _seg(fn)        # the old non-atomic replace steps
    assert "deactivate_previous_mapping" not in _seg(fn)


def test_the_replace_panel_has_a_review_and_confirm_step_before_anything_is_written():
    seg = _seg("_render_replace_panel")
    assert "Tinjau Penggantian" in seg and "Simpan Penggantian" in seg
    assert seg.index("load_replacement_plan") < seg.index("replace_with_new_person")
    assert "disabled=not confirmed" in seg and "Saya konfirmasi" in seg
    # the write is reachable only from the confirm button, never from the first form
    assert seg.count("replace_with_new_person") == 1


def test_the_old_three_step_replace_is_gone_from_the_roster_loop():
    start = _SRC_TEXT.index("# ── Inline Reactivate / Replace Panels")
    end = _SRC_TEXT.index("# ── Inline Deactivate Panel")
    block = _SRC_TEXT[start:end]
    assert "_render_reactivate_panel(" in block and "_render_replace_panel(" in block
    for old in ("insert_salesman_record", "deactivate_previous_mapping", "insert_mapping_record"):
        assert old not in block


def test_panels_open_only_on_the_row_that_owns_the_id():
    text = _SRC_TEXT
    assert "salesman_lifecycle.ACTION_REACTIVATE in actions\r\n                    and" in text.replace("\n", "\r\n") \
        or "salesman_lifecycle.ACTION_REACTIVATE in actions" in text
    for action in ("ACTION_EDIT", "ACTION_DEACTIVATE", "ACTION_REPLACE", "ACTION_REACTIVATE"):
        assert f"salesman_lifecycle.{action} in actions" in text


def test_inactive_rows_get_buttons_instead_of_dashes():
    start = _SRC_TEXT.index("elif salesman_lifecycle.ACTION_REACTIVATE in actions:")
    end = _SRC_TEXT.index("# ── Inline Edit Panel")
    block = _SRC_TEXT[start:end]
    assert "♻️ Aktifkan" in block and "🔄 Ganti" in block and "📜 riwayat" in block


def test_roster_query_ranks_each_id_over_the_whole_table_before_the_distributor_filter():
    query = ast.get_source_segment(_SRC_TEXT, next(
        n for n in ast.walk(_fn("get_salesman_list"))
        if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "query"))
    cte = query[query.index("mapping_ranked AS ("):query.index("ranked_salesman AS (")]
    assert "id_rank" in cte and "id_active_rows" in cte
    assert "WHERE" not in cte                              # windows see EVERY distributor's rows
    assert query.index("FROM mapping_ranked m") < query.index("WHERE UPPER(m.distributor_code)")
    assert "m.id_rank" in query and "m.id_active_rows" in query


def test_add_form_stops_a_second_id_for_a_name_that_is_already_deactivated():
    text = _SRC_TEXT
    anchor = text.index("if submitted_add:")
    check = text.index("find_reusable_inactive_ids", anchor)
    assert check < text.index("salesman_id_new = generate_salesman_id(", anchor)
    assert "elif reusable_ids:" in text[anchor:]


def test_add_form_points_users_at_ganti_and_aktifkan():
    start = _SRC_TEXT.index("Salesman pindahan dari distributor lain?")
    block = _SRC_TEXT[start:start + 1200]
    assert "Ganti" in block and "Aktifkan" in block


# ─── 11. Cache invalidation (behaviour, with a fake Streamlit) ───────────────

class _FakeSt:
    """Just enough Streamlit: a dict-like session_state, cache_data.clear, and message sinks."""

    def __init__(self):
        self.cleared = 0
        self.shown = []
        self.session_state = _State()
        self.cache_data = types.SimpleNamespace(clear=self._clear)
        for kind in ("success", "info", "warning", "error"):
            setattr(self, kind, lambda text, _k=kind: self.shown.append((_k, text)))

    def _clear(self):
        self.cleared += 1


class _State(dict):
    __getattr__ = dict.get

    def __setattr__(self, key, value):
        self[key] = value


def test_invalidation_drops_every_roster_copy_so_the_id_is_selectable_without_a_manual_refresh():
    fake = _FakeSt()
    for key in ("salesman_df", "_cached_dist", "pjp_salesman_df", "_pjp_cached_dist",
                "pjp_salesman_all_df", "unrelated"):
        fake.session_state[key] = "stale"
    fake.session_state["action_mode"] = ("reactivate", "GTIDST901002")
    tree = ast.Module(body=[_fn("_invalidate_salesman_caches")], type_ignores=[])
    ast.fix_missing_locations(tree)
    ns = {"st": fake}
    exec(compile(tree, str(SRC), "exec"), ns)
    ns["_invalidate_salesman_caches"]()
    assert fake.cleared == 1                                 # shared caches, incl. the Excel template
    assert set(fake.session_state) == {"unrelated", "action_mode"}
    assert fake.session_state["action_mode"] is None


def test_flash_survives_the_rerun_and_shows_once():
    fake = _FakeSt()
    tree = ast.Module(body=[_fn("_flash"), _fn("_show_flash")], type_ignores=[])
    ast.fix_missing_locations(tree)
    ns = {"st": fake}
    exec(compile(tree, str(SRC), "exec"), ns)
    ns["_flash"]("success", "done")
    ns["_show_flash"]()
    ns["_show_flash"]()
    assert fake.shown == [("success", "done")]


def test_audit_actions_exist_and_are_distinct():
    import pjp_accounts
    assert pjp_accounts.ACTION_REACTIVATE_SALESMAN == "REACTIVATE_SALESMAN"
    assert pjp_accounts.ACTION_REPLACE_SALESMAN == "REPLACE_SALESMAN"
    assert len({pjp_accounts.ACTION_REACTIVATE_SALESMAN, pjp_accounts.ACTION_REPLACE_SALESMAN,
                pjp_accounts.ACTION_TRANSFER_SALESMAN_IN, pjp_accounts.ACTION_TRANSFER_SALESMAN_OUT}) == 4


def test_the_transfer_screen_is_still_admin_only_and_untouched_by_this_change():
    seg = _seg("_render_transfer_salesman")
    assert "if not require_admin():" in seg and "assert_distributor_write_access" not in seg
    assert "execute_transfer" in seg and "generate_salesman_id" not in seg
    for node in _TREE.body:
        if isinstance(node, ast.FunctionDef) and node.name in ("_render_transfer_salesman",
                                                                "render_admin_dashboard"):
            continue
        assert "_render_transfer_salesman" not in (ast.get_source_segment(_SRC_TEXT, node) or "")
