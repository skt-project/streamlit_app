"""Proof that the reactivate / replace SQL really is atomic -- against real BigQuery.

The hermetic suite (test_salesman_lifecycle.py) pins the SHAPE of the scripts. A fake
client cannot prove that BigQuery rolls a half-done transaction back, refuses a double
submit, or never leaves an ID with two active rows, so this module runs the real
`build_reactivation_script()` / `build_replacement_script()` output on TEMP tables.

Safe by construction:
  * OPT-IN. Skipped unless SALESMAN_LIFECYCLE_LIVE=1 and the `bq` CLI is on PATH and
    logged in (`gcloud auth login`). No key file, no secret is read or stored here.
  * Needs only job-creation rights. Writes NO production table: the mapping table is a
    TEMP table that exists only for the duration of one script job.
  * Uses synthetic ids / names only. Reads no production data.

Run: SALESMAN_LIFECYCLE_LIVE=1 pytest tests/test_salesman_lifecycle_live.py -q
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

import salesman_lifecycle as L  # noqa: E402

BQ = shutil.which("bq.cmd") or shutil.which("bq")
pytestmark = pytest.mark.skipif(
    not (os.environ.get("SALESMAN_LIFECYCLE_LIVE") == "1" and BQ),
    reason="live BigQuery proof is opt-in: set SALESMAN_LIFECYCLE_LIVE=1 (needs a logged-in bq CLI)")

PROJECT = os.environ.get("SALESMAN_LIFECYCLE_LIVE_PROJECT", "skintific-data-warehouse")
NOW = "2026-12-07 10:00:00"

SETUP = """
DECLARE err STRING DEFAULT '';
CREATE TEMP TABLE m (salesman_id STRING, salesman_type STRING, distributor_code STRING,
                     salesman STRING, is_active BOOL, created_at STRING, updated_at STRING);
INSERT INTO m VALUES
  ('TSTDST901001', 'GTI', 'DST901', 'TEST ONE',   FALSE, '2026-10-01 00:00:00', '2026-10-05 00:00:00'),
  ('TSTDST901002', 'GTI', 'DST901', 'TEST TWO',   TRUE,  '2026-10-01 00:00:00', '2026-10-01 00:00:00'),
  ('TSTDST901003', 'GTI', 'DST901', 'OLD PERSON', FALSE, '2026-09-01 00:00:00', '2026-10-01 00:00:00'),
  ('TSTDST901003', 'GTI', 'DST901', 'MID PERSON', FALSE, '2026-10-01 00:00:00', '2026-10-20 00:00:00'),
  ('TSTDST901004', 'GTI', 'DST901', 'MOVER',      FALSE, '2026-09-01 00:00:00', '2026-10-01 00:00:00'),
  ('TSTDST901004', 'GTI', 'DST902', 'MOVER',      TRUE,  '2026-10-01 00:00:00', '2026-10-01 00:00:00'),
  ('TSTDST901005', 'GTI', 'DST901', 'DUPE NAME',  FALSE, '2026-09-01 00:00:00', '2026-10-01 00:00:00'),
  ('TSTDST901006', 'GTI', 'DST901', 'DUPE NAME',  TRUE,  '2026-10-02 00:00:00', '2026-10-02 00:00:00'),
  ('TSTDST901007', 'MIX', 'DST901', 'RESIGNED',   TRUE,  '2026-08-01 00:00:00', '2026-08-01 00:00:00');
"""
STATE = """
SELECT salesman_id AS k, distributor_code AS d, salesman AS n, CAST(is_active AS STRING) AS a,
       created_at AS c, updated_at AS u, '' AS e FROM m
UNION ALL SELECT 'ERR', '', '', '', '', '', err
ORDER BY k, c, d
"""
R, P = L.build_reactivation_script("m"), L.build_replacement_script("m")


def _run(*blocks, extra=""):
    """Run each (script, params) in turn inside ONE script job, then read the state back.
    All blocks of one case share one parameter set."""
    params = blocks[0][1] if blocks else []
    body = "".join(
        f"BEGIN\n{script}\nEXCEPTION WHEN ERROR THEN SET err = CONCAT(err, '|', @@error.message);\nEND;\n"
        for script, _ in blocks)
    args = [BQ, f"--project_id={PROJECT}", "--location=US", "query", "--use_legacy_sql=false",
            "--format=json", "--max_rows=100"]
    args += [f"--parameter={p.name}:{p.type_}:{p.value}" for p in params]
    out = subprocess.run(args, input=SETUP + extra + body + STATE, capture_output=True,
                         text=True, encoding="utf-8")
    assert out.returncode == 0, out.stderr[-1500:]
    rows = json.loads(out.stdout)[-1]
    err = next(r["e"] for r in rows if r["k"] == "ERR")
    return err, [r for r in rows if r["k"] != "ERR"]


def _active(rows, sid):
    return sorted((r["d"], r["n"]) for r in rows if r["k"] == sid and r["a"] == "true")


def _snap(rows):
    return sorted((r["k"], r["d"], r["n"], r["a"], r["c"], r["u"]) for r in rows)


def _react(sid, dist, name, created, stype="GTI"):
    return L.ReactivationPlan(sid, stype, name, dist, created)


def _repl(sid, dist, old, new, was_active, stype="GTI"):
    return L.ReplacementPlan(sid, stype, old, new, dist, was_active)


@pytest.fixture(scope="module")
def base():
    return _snap(_run()[1])


# ── reactivation ─────────────────────────────────────────────────────────────

def test_reactivation_flips_the_row_in_place_and_touches_nothing_else(base):
    err, rows = _run((R, L.build_reactivation_params(
        _react("TSTDST901001", "DST901", "TEST ONE", "2026-10-01 00:00:00"), NOW)))
    row = next(r for r in rows if r["k"] == "TSTDST901001")
    assert err == "" and row["a"] == "true"
    assert (row["c"], row["n"], row["d"], row["u"]) == ("2026-10-01 00:00:00", "TEST ONE", "DST901", NOW)
    assert len(rows) == len(base)                                    # no row added: no new ID
    assert _snap([r for r in rows if r["k"] != "TSTDST901001"]) == \
        sorted(t for t in base if t[0] != "TSTDST901001")


def test_reactivation_double_submit_is_refused_and_leaves_one_active_row():
    plan = _react("TSTDST901001", "DST901", "TEST ONE", "2026-10-01 00:00:00")
    block = (R, L.build_reactivation_params(plan, NOW))
    err, rows = _run(block, block)
    assert "ALREADY_ACTIVE" in err
    assert _active(rows, "TSTDST901001") == [("DST901", "TEST ONE")]


@pytest.mark.parametrize("sid,dist,name,created,code", [
    ("TSTDST901004", "DST901", "MOVER", "2026-09-01 00:00:00", "ALREADY_ACTIVE"),   # active at another distributor
    ("TSTDST901005", "DST901", "DUPE NAME", "2026-09-01 00:00:00", "NAME_TAKEN"),    # name held by another active ID
    ("TSTDST901001", "DST901", "TEST ONE", "2099-01-01 00:00:00", "SOURCE_CHANGED"),  # row changed since it was shown
    ("TSTDST901001", "DST999", "TEST ONE", "2026-10-01 00:00:00", "SOURCE_CHANGED"),  # wrong distributor
])
def test_reactivation_refusals_change_nothing(base, sid, dist, name, created, code):
    err, rows = _run((R, L.build_reactivation_params(_react(sid, dist, name, created), NOW)))
    assert code in err
    assert _snap(rows) == base


def test_only_the_newest_row_of_an_id_with_history_is_flipped():
    err, rows = _run((R, L.build_reactivation_params(
        _react("TSTDST901003", "DST901", "MID PERSON", "2026-10-01 00:00:00"), NOW)))
    old = next(r for r in rows if r["k"] == "TSTDST901003" and r["n"] == "OLD PERSON")
    assert err == "" and old["a"] == "false" and old["u"] == "2026-10-01 00:00:00"
    assert _active(rows, "TSTDST901003") == [("DST901", "MID PERSON")]


def test_an_id_already_active_elsewhere_never_becomes_active_twice():
    extra = ("INSERT INTO m VALUES ('TSTDST901001', 'GTI', 'DST903', 'TEST ONE', TRUE, "
             "'2026-11-01 00:00:00', '2026-11-01 00:00:00');\n")
    err, rows = _run((R, L.build_reactivation_params(
        _react("TSTDST901001", "DST901", "TEST ONE", "2026-10-01 00:00:00"), NOW)), extra=extra)
    assert "ALREADY_ACTIVE" in err
    assert _active(rows, "TSTDST901001") == [("DST903", "TEST ONE")]


# ── replacement ──────────────────────────────────────────────────────────────

def test_replacing_an_active_id_retires_the_holder_and_keeps_id_and_type(base):
    err, rows = _run((P, L.build_replacement_params(
        _repl("TSTDST901007", "DST901", "RESIGNED", "NEW HIRE", True, "MIX"), NOW)))
    old = next(r for r in rows if r["k"] == "TSTDST901007" and r["n"] == "RESIGNED")
    new = next(r for r in rows if r["k"] == "TSTDST901007" and r["n"] == "NEW HIRE")
    assert err == "" and old["a"] == "false" and new["a"] == "true"
    assert old["c"] == "2026-08-01 00:00:00" and new["c"] == NOW          # history kept, new row stamped now
    assert _active(rows, "TSTDST901007") == [("DST901", "NEW HIRE")]
    assert len(rows) == len(base) + 1 and {r["k"] for r in rows} == {t[0] for t in base}   # no new ID
    assert _snap([r for r in rows if r["k"] != "TSTDST901007"]) == \
        sorted(t for t in base if t[0] != "TSTDST901007")


def test_replacing_an_already_inactive_id_works_and_leaves_the_old_row_untouched():
    err, rows = _run((P, L.build_replacement_params(
        _repl("TSTDST901001", "DST901", "TEST ONE", "RETURNING STAFF", False), NOW)))
    old = next(r for r in rows if r["k"] == "TSTDST901001" and r["n"] == "TEST ONE")
    assert err == "" and _active(rows, "TSTDST901001") == [("DST901", "RETURNING STAFF")]
    assert old["a"] == "false" and old["u"] == "2026-10-05 00:00:00"


@pytest.mark.parametrize("plan,code", [
    (_repl("TSTDST901007", "DST901", "RESIGNED", "NEW HIRE", False, "MIX"), "SOURCE_CHANGED"),   # stale: it WAS active
    (_repl("TSTDST901007", "DST901", "RESIGNED", "DUPE NAME", True, "MIX"), "NAME_TAKEN"),
    (_repl("TSTDST901007", "DST902", "RESIGNED", "NEW HIRE", True, "MIX"), "SOURCE_CHANGED"),    # wrong distributor
])
def test_replacement_refusals_roll_back_and_change_nothing(base, plan, code):
    err, rows = _run((P, L.build_replacement_params(plan, NOW)))
    assert code in err
    assert _snap(rows) == base


def test_double_submit_cannot_retire_the_person_who_was_just_put_in():
    plan = _repl("TSTDST901007", "DST901", "RESIGNED", "NEW HIRE", True, "MIX")
    block = (P, L.build_replacement_params(plan, NOW))
    err, rows = _run(block, block)
    assert "SOURCE_CHANGED" in err
    assert _active(rows, "TSTDST901007") == [("DST901", "NEW HIRE")]


def test_double_submit_on_an_inactive_id_cannot_create_a_second_active_row():
    plan = _repl("TSTDST901001", "DST901", "TEST ONE", "RETURNING STAFF", False)
    block = (P, L.build_replacement_params(plan, NOW))
    err, rows = _run(block, block)
    assert "POSTCONDITION" in err
    assert _active(rows, "TSTDST901001") == [("DST901", "RETURNING STAFF")]
    assert len([r for r in rows if r["k"] == "TSTDST901001" and r["n"] == "RETURNING STAFF"]) == 1


def test_an_id_active_at_two_distributors_aborts_with_nothing_half_applied():
    extra = ("INSERT INTO m VALUES ('TSTDST901007', 'MIX', 'DST903', 'RESIGNED', TRUE, "
             "'2026-11-01 00:00:00', '2026-11-01 00:00:00');\n")
    err, rows = _run((P, L.build_replacement_params(
        _repl("TSTDST901007", "DST901", "RESIGNED", "NEW HIRE", True, "MIX"), NOW)), extra=extra)
    assert "POSTCONDITION" in err
    assert _active(rows, "TSTDST901007") == [("DST901", "RESIGNED"), ("DST903", "RESIGNED")]
    assert not [r for r in rows if r["n"] == "NEW HIRE"]
