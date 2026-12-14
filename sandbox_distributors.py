"""A hard-coded sandbox distributor (DST999) for trying the Salesman/PJP app.

`gt_schema.master_distributor` is the company's distributor master: it is refreshed daily from
a Google Sheet, it feeds every report, and the sync never deletes rows it does not know
(`sync_deletions=False`). A fake distributor written there would therefore sit in shared
reports until someone removed it by hand. So the sandbox distributor lives here, in code,
and is appended to the list the login screen and the admin screens read.

It is **off by default**. A real distributor must never see it in the login list. Turn it on
with the flag `PJP_TEST_DISTRIBUTORS = "1"` (a top-level Streamlit secret or an environment
variable). Without the flag `with_sandbox_distributors` returns the master list untouched.

What it does NOT do: it carries no credentials. A login still needs an account row in
`sfa_pjp_distributor_accounts` with a bcrypt hash, which an admin creates in the admin
dashboard (the distributor list there includes DST999 while the flag is on). Nothing is
written to `master_distributor`.

Clean-up, when the trial is over: remove the flag, then delete the DST999 rows the trial
created (`gt_salesman_mapping`, `gt_master_salesman`, `gt_master_salesman_pjp`,
`sfa_pjp_distributor_accounts` and its audit table) - see docs/salesman-lifecycle.md.
"""
from __future__ import annotations

import os

FLAG = "PJP_TEST_DISTRIBUTORS"
_TRUE = {"1", "true", "yes", "on"}

# Same four columns load_distributor_data() returns. Region / ASM say "TEST" on purpose.
SANDBOX_DISTRIBUTORS = (
    {"distributor_name": "TEST DISTRIBUTOR (UJI COBA)", "region": "TEST",
     "distributor_code": "DST999", "asm": "TEST"},
)
SANDBOX_CODES = frozenset(d["distributor_code"] for d in SANDBOX_DISTRIBUTORS)


def _flag_on(source) -> bool:
    if source is None:
        return False
    try:
        value = source.get(FLAG)
    except Exception:  # noqa: BLE001 - st.secrets raises when no secrets file exists
        return False
    return str(value if value is not None else "").strip().lower() in _TRUE


def enabled(secrets=None, environ=None) -> bool:
    """True only when the flag is explicitly switched on in the secrets or the environment."""
    return _flag_on(secrets) or _flag_on(os.environ if environ is None else environ)


def with_sandbox_distributors(df, is_enabled: bool):
    """`df` (the master list) plus the sandbox rows when enabled; `df` itself otherwise."""
    if not is_enabled:
        return df
    import pandas as pd

    kept = df[~df["distributor_code"].astype(str).str.strip().str.upper().isin(SANDBOX_CODES)]
    extra = pd.DataFrame(list(SANDBOX_DISTRIBUTORS))
    columns = list(df.columns) if len(df.columns) else list(extra.columns)
    out = pd.concat([kept, extra.reindex(columns=columns)], ignore_index=True)
    return out.reset_index(drop=True)
