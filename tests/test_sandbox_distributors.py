"""The hard-coded DST999 trial distributor: off by default, no credentials, nothing in master."""
import ast
from pathlib import Path

import pandas as pd
import pytest

import sandbox_distributors as sd

ROOT = Path(__file__).resolve().parents[1]
MASTER = pd.DataFrame({
    "distributor_name": ["DIST ONE", "DIST TWO"], "region": ["R1", "R2"],
    "distributor_code": ["DST901", "DST902"], "asm": ["ASM A", "ASM B"]})


class _Secrets(dict):
    """st.secrets stand-in; `raising` mimics 'no secrets.toml found'."""

    def __init__(self, data=None, raising=False):
        super().__init__(data or {})
        self._raising = raising

    def get(self, key, default=None):
        if self._raising:
            raise FileNotFoundError("No secrets found")
        return super().get(key, default)


# ─── The flag ────────────────────────────────────────────────────────────────

def test_off_by_default():
    assert sd.enabled(secrets=None, environ={}) is False
    assert sd.enabled(secrets=_Secrets(), environ={}) is False


@pytest.mark.parametrize("value", ["1", "true", "TRUE", " yes ", "on"])
def test_on_through_the_environment(value):
    assert sd.enabled(secrets=None, environ={sd.FLAG: value}) is True


@pytest.mark.parametrize("value", ["0", "false", "no", "off", "", "2", "enabled"])
def test_other_values_do_not_switch_it_on(value):
    assert sd.enabled(secrets=None, environ={sd.FLAG: value}) is False


def test_on_through_a_secret():
    assert sd.enabled(secrets=_Secrets({sd.FLAG: "1"}), environ={}) is True
    assert sd.enabled(secrets=_Secrets({sd.FLAG: True}), environ={}) is True


def test_a_missing_secrets_file_is_not_an_error_and_not_a_yes():
    assert sd.enabled(secrets=_Secrets(raising=True), environ={}) is False
    assert sd.enabled(secrets=_Secrets(raising=True), environ={sd.FLAG: "1"}) is True


# ─── The list ────────────────────────────────────────────────────────────────

def test_disabled_returns_the_master_list_untouched():
    out = sd.with_sandbox_distributors(MASTER, False)
    assert out is MASTER
    assert "DST999" not in set(out["distributor_code"])


def test_enabled_appends_dst999_with_the_same_columns():
    out = sd.with_sandbox_distributors(MASTER, True)
    assert list(out.columns) == list(MASTER.columns)
    assert list(out["distributor_code"]) == ["DST901", "DST902", "DST999"]
    row = out[out["distributor_code"] == "DST999"].iloc[0]
    assert row["distributor_name"] == "TEST DISTRIBUTOR (UJI COBA)"
    assert row["region"] == "TEST" and row["asm"] == "TEST"
    assert list(MASTER["distributor_code"]) == ["DST901", "DST902"]      # input not mutated


def test_enabled_never_duplicates_dst999_if_the_master_ever_carries_it():
    with_real = pd.concat([MASTER, pd.DataFrame({
        "distributor_name": ["REAL"], "region": ["R9"], "distributor_code": [" dst999 "], "asm": ["X"]})],
        ignore_index=True)
    out = sd.with_sandbox_distributors(with_real, True)
    assert list(out["distributor_code"]).count("DST999") == 1
    assert out[out["distributor_code"] == "DST999"].iloc[0]["region"] == "TEST"
    assert len(out) == 3


def test_enabled_on_an_empty_master_still_returns_the_expected_columns():
    empty = MASTER.iloc[0:0]
    out = sd.with_sandbox_distributors(empty, True)
    assert list(out.columns) == list(MASTER.columns)
    assert list(out["distributor_code"]) == ["DST999"]


# ─── What the sandbox is not ─────────────────────────────────────────────────

def test_only_dst999_and_no_secret_in_the_module():
    assert sd.SANDBOX_CODES == frozenset({"DST999"})
    text = (ROOT / "sandbox_distributors.py").read_text(encoding="utf-8")
    for forbidden in ("$2b$", "$2a$", "hashpw", "getpass", "password ="):
        assert forbidden not in text


def test_the_app_wires_it_into_the_distributor_loader_and_nothing_writes_master():
    src = (ROOT / "salesman_pjp.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    loader = next(n for n in ast.walk(tree)
                  if isinstance(n, ast.FunctionDef) and n.name == "load_distributor_data")
    body = ast.get_source_segment(src, loader)
    assert "sandbox_distributors.with_sandbox_distributors" in body
    assert "sandbox_distributors.enabled" in body
    # master_distributor is only ever read: no DML against it anywhere in the app
    for verb in ("INSERT INTO `gt_schema.master_distributor", "UPDATE `gt_schema.master_distributor",
                 "DELETE FROM `gt_schema.master_distributor", "MERGE `gt_schema.master_distributor"):
        assert verb not in src
