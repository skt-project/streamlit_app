"""Proof, against real BigQuery, that the PJP replace is one atomic transaction scoped correctly.

The hermetic suite (test_pjp_period.py) pins the SHAPE of the script and the Python rules. A fake
client cannot prove that BigQuery really rolls back a half-done replace, so this module runs the
real `build_replace_script()` output on a TEMP table.

Safe by construction:
  * OPT-IN. Skipped unless PJP_PERIOD_LIVE=1 and the `bq` CLI is on PATH and logged in. No key
    file or secret is read or stored here.
  * Needs only job-creation rights. Writes NO production table: the PJP table is a TEMP table
    that exists for the duration of one script job. Synthetic ids / names only.

Run: PJP_PERIOD_LIVE=1 pytest tests/test_pjp_period_live.py -q
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

import pjp_period as P  # noqa: E402

BQ = shutil.which("bq.cmd") or shutil.which("bq")
pytestmark = pytest.mark.skipif(
    not (os.environ.get("PJP_PERIOD_LIVE") == "1" and BQ),
    reason="live BigQuery proof is opt-in: set PJP_PERIOD_LIVE=1 (needs a logged-in bq CLI)")

PROJECT = os.environ.get("PJP_PERIOD_LIVE_PROJECT", "skintific-data-warehouse")
COLS = ["salesman_id", "asm", "region", "nama_distributor", "kode_distributor", "nama_salesman",
        "kode_toko", "nama_toko", "frekuensi", "hari", "callcycle", "snapshot_month", "uploaded_at", "minggu"]
COL_MAP = {"salesman_id": "salesman_id", "ASM": "asm", "Region": "region", "Nama Distributor": "nama_distributor",
           "Kode Distributor": "kode_distributor", "Nama Salesman": "nama_salesman", "Kode Toko": "kode_toko",
           "Nama Toko": "nama_toko", "Frekuensi": "frekuensi", "Hari": "hari", "minggu": "minggu",
           "Ket. Minggu": "callcycle", "snapshot_month": "snapshot_month"}
TARGET = "2026-12"

SETUP = "CREATE TEMP TABLE p (" + ", ".join(f"{c} STRING" for c in COLS) + ");\n" + """
INSERT INTO p (salesman_id, nama_salesman, kode_toko, kode_distributor, snapshot_month, uploaded_at) VALUES
  ('S1', 'ANDI', 'T1', 'DST901', '2026-12', 'old'),
  ('S1', 'ANDI', 'T2', 'DST901', '2026-12', 'old'),
  ('S2', 'BUDI', 'T3', 'DST901', '2026-12', 'old'),
  ('S1', 'ANDI', 'T1', 'DST901', '2026-11', 'hist'),
  ('S2', 'BUDI', 'T3', 'DST901', '2026-11', 'hist'),
  ('S9', 'CICI', 'T9', 'DST902', '2026-12', 'other-dist'),
  ('S9', 'CICI', 'T9', 'DST902', '2026-11', 'other-dist');
"""
STATE = ("SELECT kode_distributor AS d, snapshot_month AS m, nama_salesman AS n, kode_toko AS t, uploaded_at AS u, "
         "'' AS e FROM p UNION ALL SELECT 'ERR', '', '', '', '', err ORDER BY d, m, n, t")


def _new(salesman_rows, dist="DST901"):
    return pd.DataFrame([{
        "salesman_id": sid, "ASM": "A", "Region": "R", "Nama Distributor": "D1", "Kode Distributor": dist,
        "Nama Salesman": name, "Kode Toko": toko, "Nama Toko": f"toko {toko}", "Frekuensi": "F4",
        "Hari": "SENIN", "minggu": "Ganjil + Genap", "Ket. Minggu": "1,2,3,4", "snapshot_month": TARGET,
    } for sid, name, toko in salesman_rows])


def _param(name, ptype, value):
    return f"--parameter={name}:{ptype}:{value}"


def _run(df, dist="DST901", salesman=None, expected_override=None, times=1):
    columns, rows = P.build_write_rows(df, COL_MAP, TARGET, "NEW-STAMP")
    script = P.build_replace_script("p", columns, bool(salesman))
    struct = ", ".join(f"{c} STRING" for c in columns)
    args = [BQ, f"--project_id={PROJECT}", "--location=US", "query", "--use_legacy_sql=false", "--format=json",
            "--max_rows=100",
            _param("snapshot_month", "STRING", TARGET), _param("kode", "STRING", dist)]
    if salesman:
        args.append(_param("salesman", "STRING", salesman))
    args += [_param("expected", "INT64", len(rows) if expected_override is None else expected_override),
             _param("rows", f"ARRAY<STRUCT<{struct}>>", json.dumps(rows))]
    block = f"BEGIN\n{script}\nEXCEPTION WHEN ERROR THEN SET err = @@error.message;\nEND;\n"
    body = f"DECLARE err STRING DEFAULT '';\n{SETUP}" + block * times + STATE
    out = subprocess.run(args, input=body, capture_output=True, text=True, encoding="utf-8")
    assert out.returncode == 0, out.stderr[-1500:]
    rows_out = json.loads(out.stdout)[-1]
    err = next(r["e"] for r in rows_out if r["d"] == "ERR")
    return err, [r for r in rows_out if r["d"] != "ERR"]


def _view(state):
    return sorted((r["d"], r["m"], r["n"], r["t"], r["u"]) for r in state)


BASE = None


@pytest.fixture(scope="module")
def base_state():
    # the untouched seed: run a deliberately failing replace and keep what it left behind
    err, state = _run(_new([("S1", "ANDI", "T1")]), expected_override=99)
    assert "INSERT_COUNT_MISMATCH" in err
    return _view(state)


def test_a_failed_replace_leaves_the_table_exactly_as_it_was(base_state):
    assert len(base_state) == 7
    assert ("DST901", "2026-12", "ANDI", "T1", "old") in base_state


def test_distributor_scope_replaces_only_the_target_month_of_that_distributor(base_state):
    err, state = _run(_new([("S1", "ANDI", "T1"), ("S2", "BUDI", "T3"), ("S2", "BUDI", "T4")]))
    assert err == ""
    after = _view(state)
    new_dec = [r for r in after if r[0] == "DST901" and r[1] == "2026-12"]
    assert sorted((r[2], r[3], r[4]) for r in new_dec) == [("ANDI", "T1", "NEW-STAMP"), ("BUDI", "T3", "NEW-STAMP"),
                                                           ("BUDI", "T4", "NEW-STAMP")]
    # everything outside (history of the same distributor, and the other distributor) is untouched
    untouched = [r for r in base_state if not (r[0] == "DST901" and r[1] == "2026-12")]
    assert [r for r in after if not (r[0] == "DST901" and r[1] == "2026-12")] == untouched


def test_salesman_scope_replaces_only_that_salesmans_rows(base_state):
    err, state = _run(_new([("S1", "ANDI", "T7")]), salesman="andi ")        # same name rule as the delete
    assert err == ""
    after = _view(state)
    assert ("DST901", "2026-12", "ANDI", "T7", "NEW-STAMP") in after
    assert ("DST901", "2026-12", "ANDI", "T1", "old") not in after and ("DST901", "2026-12", "ANDI", "T2", "old") not in after
    assert ("DST901", "2026-12", "BUDI", "T3", "old") in after                # the other salesman is untouched
    assert [r for r in after if r[1] == "2026-11"] == [r for r in base_state if r[1] == "2026-11"]   # history
    assert [r for r in after if r[0] == "DST902"] == [r for r in base_state if r[0] == "DST902"]


def test_a_count_mismatch_after_the_delete_rolls_the_delete_back(base_state):
    """The DELETE has already run inside the transaction when the count check fails."""
    err, state = _run(_new([("S1", "ANDI", "T1"), ("S2", "BUDI", "T3")]), expected_override=3)
    assert "INSERT_COUNT_MISMATCH" in err
    assert _view(state) == base_state


def test_running_the_same_replace_twice_in_a_row_changes_nothing_the_second_time():
    """A double submit: the second run deletes what the first inserted and inserts it again."""
    once = _view(_run(_new([("S1", "ANDI", "T1")]))[1])
    twice_err, twice = _run(_new([("S1", "ANDI", "T1")]), times=2)
    assert twice_err == ""
    assert _view(twice) == once


NOO_SETUP = """
CREATE TEMP TABLE p (kode_toko STRING, kode_distributor STRING, snapshot_month STRING);
CREATE TEMP TABLE s (cust_id STRING, store_name STRING, dst_id_g2g STRING, customer_status STRING, input_date DATE);
INSERT INTO p VALUES
  ('t_before', 'dst901', '2026-09'),
  ('T_NOW',    'DST901', '2026-12'),
  ('T_ELSE',   'DST902', '2026-11');
INSERT INTO s VALUES
  ('T_NEW',    'baru',          'DST901', 'Active',   '2026-11-01'),
  ('T_NOW',    'baru bulan ini','DST901', 'Active',   '2026-12-02'),
  ('T_ELSE',   'pindahan',      'DST901', 'active ',  '2026-11-15'),
  ('T_BEFORE', 'sudah pernah',  'DST901', 'Active',   '2026-11-01'),
  ('T_OLD',    'lama',          'DST901', 'Active',   '2026-10-31'),
  ('T_OFF',    'nonaktif',      'DST901', 'Inactive', '2026-11-01'),
  ('T_NODATE', 'tanpa tanggal', 'DST901', 'Active',   NULL),
  ('T_OTHER',  'distributor lain','DST902','Active',  '2026-11-01'),
  ('T_NEW',    'duplikat',      'DST901', 'Active',   '2026-11-01');
"""


def test_the_noo_rule_as_bigquery_applies_it():
    """The real build_noo_query() on TEMP tables: Active, inside the window, never mapped before the target month."""
    args = [BQ, f"--project_id={PROJECT}", "--location=US", "query", "--use_legacy_sql=false", "--format=json",
            "--max_rows=100", _param("kode", "STRING", "DST901"), _param("target_month", "STRING", TARGET),
            _param("since", "DATE", P.noo_since(TARGET).isoformat())]
    body = NOO_SETUP + P.build_noo_query("p", "s") + ";"
    out = subprocess.run(args, input=body, capture_output=True, text=True, encoding="utf-8")
    assert out.returncode == 0, (out.stderr or out.stdout)[-1500:]
    result = json.loads(out.stdout)
    rows = result[-1] if result and isinstance(result[-1], list) else result
    # T_NOW is mapped only in the target month itself, T_ELSE only under another distributor: both still NOO
    assert [r["store_code"] for r in rows] == ["T_NOW", "T_ELSE", "T_NEW"]
    assert all(set(r) == set(P.NOO_COLUMNS) for r in rows)
