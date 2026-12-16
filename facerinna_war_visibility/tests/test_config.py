import json
import tomllib
from pathlib import Path

import pytest
from conftest import FakeGC, FakeStorageClient, make_secrets
from google.auth.exceptions import DefaultCredentialsError

import clients
import fields
from config import extract_sheet_id, load_config
from errors import ConfigError

APP_DIR = Path(__file__).resolve().parent.parent
OUTPUT_ID = "1AbCdEfGhIjKlMnOpQrStUvWxYz_0123456789-contoh"
# Key palsu yang jelas bukan key asli; hanya untuk memastikan isinya tidak pernah bocor ke pesan error.
MARKER = "RAHASIA-JANGAN-BOCOR"
INFO = {"client_email": "sa@test.invalid", "private_key": f"{MARKER}\\nbaris2", "token_uri": "https://t.invalid"}


@pytest.mark.parametrize(
    "value",
    [
        f"https://docs.google.com/spreadsheets/d/{OUTPUT_ID}/edit?gid=0#gid=0",
        f"https://docs.google.com/spreadsheets/u/1/d/{OUTPUT_ID}/edit",
        f"  https://docs.google.com/spreadsheets/d/{OUTPUT_ID}  ",
    ],
)
def test_sheet_id_from_full_url(value):
    assert extract_sheet_id(value) == OUTPUT_ID


def test_sheet_id_plain_and_empty():
    assert extract_sheet_id(f" {OUTPUT_ID} ") == OUTPUT_ID
    assert extract_sheet_id("") == "" and extract_sheet_id(None) == ""


@pytest.mark.parametrize(
    "value",
    [
        "https://docs.google.com/document/d/abc/edit",
        "https://docs.google.com/spreadsheets/d/e/2PACX-published/pubhtml",
        "bukan id !",
    ],
)
def test_sheet_id_invalid(value):
    with pytest.raises(ConfigError, match="ID spreadsheet"):
        extract_sheet_id(value)


def test_defaults():
    cfg = load_config(make_secrets(storage=False))
    assert cfg.title == "Form Submission Visibility Facerinna War Q4"
    assert cfg.output_worksheet == "INPUT_LOG" and cfg.create_output_worksheet is True
    assert (cfg.master_worksheet_gid, cfg.master_worksheet, cfg.eligibility_column) == (301118018, "", "T")
    assert cfg.storage.enabled is False and cfg.storage.problem()
    assert [c.header for c in cfg.columns] == [
        "Timestamp",
        "Nama ASM",
        "KODE ST TOKO",
        "NAMA TOKO",
        "NAMA SPV",
        "GCS Path",
    ]
    assert [f.header for f in cfg.master_fields] == ["ASM", "Kode Toko", "Nama Toko", "SPV", "Region"]


def test_master_tab_selection():
    assert load_config(make_secrets(master_worksheet_gid="0")).master_worksheet_gid == 0
    assert load_config(make_secrets(master_worksheet_gid="")).master_worksheet_gid == 301118018
    by_name = load_config(make_secrets(master_worksheet="Data"))
    assert (by_name.master_worksheet_gid, by_name.master_worksheet) == (None, "Data")
    with pytest.raises(ConfigError, match="salah satu"):
        load_config(make_secrets(master_worksheet="Data", master_worksheet_gid=1))


def test_eligibility_column_is_configurable():
    assert load_config(make_secrets(eligibility_column=" u ")).eligibility_column == "U"


def test_output_sheet_id_empty():
    with pytest.raises(ConfigError, match="output_sheet_id"):
        load_config(make_secrets(output_sheet_id=""))


def test_master_sheet_id_not_configured():
    with pytest.raises(ConfigError, match="master_sheet_id belum dikonfigurasi"):
        load_config(make_secrets(master_sheet_id=""))


def test_missing_secrets_entirely():
    with pytest.raises(ConfigError, match="output_sheet_id dan master_sheet_id"):
        load_config({})


def test_tab_names_and_overrides():
    secrets = make_secrets(
        output_worksheet="Hasil Q1",
        master_worksheet="List",
        title="Judul",
        create_output_worksheet="false",
        required_inputs=[],
    )
    secrets["fields"] = {"asm_header": "Area Manager", "optional": "region, spv"}
    secrets["labels"] = {"asm": "Salesman"}
    secrets["output_headers"] = {"asm": "Salesman"}
    cfg = load_config(secrets)
    assert (cfg.output_worksheet, cfg.master_worksheet, cfg.title) == ("Hasil Q1", "List", "Judul")
    assert cfg.create_output_worksheet is False
    asm = cfg.master_fields[0]
    assert (asm.header, asm.aliases, asm.label) == ("Area Manager", (), "Salesman")
    assert [f.required_column for f in cfg.master_fields] == [True, True, True, False, False]
    assert cfg.columns[1].header == "Salesman"
    assert cfg.input_fields[0].required is False


@pytest.mark.parametrize(
    "section,patch,message",
    [
        ("app", {"photo_mode": "off"}, "tidak dikenal"),
        ("app", {"master_worksheet_gid": "abc"}, "master_worksheet_gid"),
        ("app", {"eligibility_column": "20"}, "eligibility_column"),
        ("app", {"master_cache_ttl": "lima"}, "master_cache_ttl"),
        ("app", {"max_photo_mb": 0}, "max_photo_mb"),
        ("app", {"create_output_worksheet": "mungkin"}, "create_output_worksheet"),
        ("app", {"output_workshet": "salah ketik"}, "tidak dikenal"),
        ("app", {"required_inputs": ["sepv"]}, "sepv"),
        ("fields", {"asm_heder": "x"}, "asm_heder"),
        ("fields", {"optional": ["asm"]}, "optional"),
        ("output_headers", {"tidak_ada": "x"}, "tidak_ada"),
        ("output_headers", {"asm": "GCS Path"}, "ganda"),
        ("labels", {"xyz": "x"}, "xyz"),
    ],
)
def test_invalid_configuration(section, patch, message):
    secrets = make_secrets()
    secrets.setdefault(section, {}).update(patch)
    with pytest.raises(ConfigError, match=message):
        load_config(secrets)


def test_output_and_master_must_be_different_spreadsheets():
    with pytest.raises(ConfigError, match="tidak tertukar"):
        load_config(make_secrets(master_sheet_id="out"))


def test_broken_field_definition_is_caught(monkeypatch):
    bad = (*fields.OUTPUT_FIELDS, fields.OutputColumn("x", "X", "input.tidak_ada"))
    monkeypatch.setattr(fields, "OUTPUT_FIELDS", bad)
    with pytest.raises(ConfigError, match="source"):
        load_config(make_secrets())


def test_storage_problems_do_not_block_config():
    secrets = make_secrets()
    secrets["storage"] = {"enabled": True, "bucket": "Bad Bucket"}
    assert "bucket" in load_config(secrets).storage.problem()


def test_example_secrets_file_matches_the_app():
    example = tomllib.loads((APP_DIR / ".streamlit" / "secrets.toml.example").read_text(encoding="utf-8"))
    assert example["google"]["service_account_email"] == (
        "goog-sc-data-warehouse-803@skintific-data-warehouse.iam.gserviceaccount.com"
    )
    assert example["google"]["service_account_json"] == ""
    # ID spreadsheet tidak boleh ikut ter-commit
    assert example["app"]["output_sheet_id"] == "" and example["app"]["master_sheet_id"] == ""
    with pytest.raises(ConfigError, match="output_sheet_id dan master_sheet_id"):
        load_config(example)
    example["app"].update(output_sheet_id="out", master_sheet_id="master")
    cfg = load_config(example)
    assert cfg.output_worksheet == "INPUT_LOG"
    assert cfg.master_worksheet_gid == 301118018 and cfg.eligibility_column == "T"
    assert cfg.title == "Form Submission Visibility Facerinna War Q4"
    assert example["storage"]["bucket"] == "" and cfg.storage.problem()  # nama bucket tidak dikarang


def test_gitignore_protects_secrets():
    rules = (APP_DIR / ".gitignore").read_text(encoding="utf-8").split()
    for rule in (".streamlit/secrets.toml", "*.json", ".env", ".env.*", "__pycache__/", ".pytest_cache/", ".coverage"):
        assert rule in rules


# ---------- kredensial ----------


def test_credential_source_priority():
    env = {"GOOGLE_SERVICE_ACCOUNT_JSON": json.dumps({**INFO, "client_email": "env@test.invalid"})}
    table = {**INFO, "client_email": "table@test.invalid"}
    inline = json.dumps({**INFO, "client_email": "inline@test.invalid"})
    both = {"google": {"service_account_json": inline}, "gcp_service_account": table}
    assert clients.service_account_info(both, env)["client_email"] == "inline@test.invalid"
    assert clients.service_account_info({"gcp_service_account": table}, env)["client_email"] == "table@test.invalid"
    info = clients.service_account_info({"google": {"service_account_json": ""}}, env)
    assert info["client_email"] == "env@test.invalid"
    assert info["private_key"] == f"{MARKER}\nbaris2"
    assert clients.service_account_info({}, {}) is None


def test_json_with_real_newlines_is_accepted():
    """TOML dengan kutip ganda tiga mengubah \\n menjadi newline asli di dalam string JSON."""
    raw = json.dumps(INFO).replace("\\\\n", "\n")
    info = clients.service_account_info({"google": {"service_account_json": raw}}, {})
    assert info["private_key"] == f"{MARKER}\nbaris2"


@pytest.mark.parametrize(
    "raw", [f'{{"private_key": "{MARKER}", ', f'["{MARKER}"]', json.dumps({"private_key": MARKER})]
)
def test_credential_errors_never_show_the_key(raw):
    with pytest.raises(ConfigError) as caught:
        clients.service_account_info({"google": {"service_account_json": raw}}, {})
    assert MARKER not in str(caught.value)
    # exception asli (yang membawa isi JSON) tidak ikut tercetak di traceback
    assert caught.value.__context__ is None or caught.value.__suppress_context__


def test_unusable_key_is_reported_without_content():
    with pytest.raises(ConfigError, match="tidak valid") as caught:
        clients.load_credentials({"gcp_service_account": dict(INFO)}, {}, [clients.SHEETS_SCOPE])
    assert MARKER not in str(caught.value) and caught.value.__suppress_context__


def test_no_credentials_at_all(monkeypatch):
    def missing(**_):
        raise DefaultCredentialsError("none")

    monkeypatch.setattr(clients.google.auth, "default", missing)
    with pytest.raises(ConfigError, match="belum dikonfigurasi"):
        clients.load_credentials({}, {}, [clients.SHEETS_SCOPE])


def _platform_credentials(monkeypatch, refresh):
    """google.auth.default() di server hosting: akun bawaan dari metadata server."""
    creds = clients.compute_engine.Credentials()
    monkeypatch.setattr(clients.google.auth, "default", lambda **_: (creds, None))
    monkeypatch.setattr(clients.compute_engine.Credentials, "refresh", refresh)
    monkeypatch.setattr(clients.compute_engine.Credentials, "universe_domain", property(lambda _: "googleapis.com"))
    return creds


def test_unusable_platform_account_means_key_is_missing(monkeypatch):
    def refused(self, request):
        raise clients.RefreshError("metadata")

    _platform_credentials(monkeypatch, refused)
    secrets = {"google": {"service_account_email": "sa@test.invalid"}, "storage": {"bucket": MARKER}}
    with pytest.raises(ConfigError, match="key service account tidak ditemukan") as caught:
        clients.load_credentials(secrets, {}, [clients.SHEETS_SCOPE])
    assert "google, storage" in str(caught.value) and MARKER not in str(caught.value)


def test_usable_platform_account_is_still_accepted(monkeypatch):
    creds = _platform_credentials(monkeypatch, lambda self, request: None)
    assert clients.load_credentials({}, {}, [clients.SHEETS_SCOPE])[0] is creds


def test_incomplete_key_table_is_reported():
    with pytest.raises(ConfigError, match="tidak lengkap: private_key"):
        clients.service_account_info({"gcp_service_account": {"client_email": "a@b.invalid"}}, {})


@pytest.mark.parametrize("value", ["googleapis.com", "GoogleAPIs.com", "googleapis.com ", "salah"])
def test_universe_domain_in_secrets_is_ignored(value):
    """Nilai salah ketik membuat client Storage gagal; aplikasi ini hanya memakai googleapis.com."""
    info = clients.service_account_info({"gcp_service_account": {**INFO, "universe_domain": value}}, {})
    assert "universe_domain" not in info


def test_storage_client_failure_is_named_without_content(monkeypatch):
    fake_gc = FakeGC({})
    fake_gc.set_timeout = lambda seconds: None

    def broken_storage(**_):
        raise ValueError(MARKER)

    monkeypatch.setattr(clients, "load_credentials", lambda *_: (object(), "proj", "sa@test.invalid"))
    monkeypatch.setattr(clients.gspread, "authorize", lambda creds: fake_gc)
    monkeypatch.setattr(clients.storage, "Client", broken_storage)
    be = clients.build_backends(make_secrets(), env={})
    assert not be.photo_available
    assert be.storage_problem == "client Storage gagal dibuat (ValueError)"


@pytest.mark.parametrize("storage", [True, False])
def test_build_backends_wires_storage_only_when_enabled(monkeypatch, storage):
    seen = {}
    fake_gc = FakeGC({})
    fake_gc.set_timeout = lambda seconds: seen.setdefault("timeout", seconds)

    def fake_credentials(secrets, env, scopes):
        seen["scopes"] = scopes
        return object(), "proj", "sa@test.invalid"

    def fake_storage(**_):
        seen["storage"] = True
        return FakeStorageClient()

    monkeypatch.setattr(clients, "load_credentials", fake_credentials)
    monkeypatch.setattr(clients.gspread, "authorize", lambda creds: fake_gc)
    monkeypatch.setattr(clients.storage, "Client", fake_storage)
    be = clients.build_backends(make_secrets(storage=storage), env={})
    assert be.photo_available is storage and be.account == "sa@test.invalid"
    assert seen.get("storage", False) is storage and seen["timeout"] > 0
    assert (clients.STORAGE_SCOPE in seen["scopes"]) is storage
