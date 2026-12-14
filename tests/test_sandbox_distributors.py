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


def test_a_flag_pasted_at_the_end_of_secrets_toml_is_found_inside_its_table():
    """TOML puts a `key = value` line that follows a [table] header INSIDE that table."""
    pasted_last = _Secrets({"connections": {"bigquery": {"type": "service_account", sd.FLAG: "1"}},
                            "admin": {"users": [{"username": "a"}]}})
    assert sd.enabled(secrets=pasted_last, environ={}) is True
    in_admin = _Secrets({"connections": {"bigquery": {"type": "x"}}, "admin": {sd.FLAG: "true"}})
    assert sd.enabled(secrets=in_admin, environ={}) is True


def test_a_nested_flag_obeys_the_same_value_rules_and_junk_is_ignored():
    off = _Secrets({"connections": {"bigquery": {sd.FLAG: "0"}}})
    assert sd.enabled(secrets=off, environ={}) is False
    noisy = _Secrets({"a": "text", "b": ["x", "y"], "c": 3, "d": None, "e": {"f": {"g": "h"}}})
    assert sd.enabled(secrets=noisy, environ={}) is False                  # no flag anywhere, no crash


def test_the_search_is_bounded():
    too_deep = _Secrets({"a": {"b": {"c": {"d": {"e": {sd.FLAG: "1"}}}}}})
    assert sd.enabled(secrets=too_deep, environ={}) is False


def test_a_top_level_flag_wins_over_a_nested_one():
    both = _Secrets({sd.FLAG: "0", "t": {sd.FLAG: "1"}})
    assert sd.enabled(secrets=both, environ={}) is False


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


def test_the_flag_is_read_outside_the_cached_loader_and_nothing_writes_master():
    """Inside the @st.cache_data loader a list cached before the flag was switched on kept
    hiding DST999 until the process restarted; it must be applied after the cached call."""
    src = (ROOT / "salesman_pjp.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    loader = next(n for n in ast.walk(tree)
                  if isinstance(n, ast.FunctionDef) and n.name == "load_distributor_data")
    assert "sandbox_distributors" not in ast.get_source_segment(src, loader)
    call = src.index("dist_df = load_distributor_data()")
    wired = src.index("dist_df = sandbox_distributors.with_sandbox_distributors(")
    assert call < wired < src.index("_DIST_SORTED = dist_df.sort_values")
    assert "sandbox_distributors.enabled(" in src[wired:wired + 200]
    # master_distributor is only ever read: no DML against it anywhere in the app
    for verb in ("INSERT INTO `gt_schema.master_distributor", "UPDATE `gt_schema.master_distributor",
                 "DELETE FROM `gt_schema.master_distributor", "MERGE `gt_schema.master_distributor"):
        assert verb not in src
