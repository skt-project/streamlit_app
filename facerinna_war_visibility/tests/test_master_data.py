import pytest
import requests
from conftest import MASTER_GID, FakeGC, FakeSpreadsheet, FakeWorksheet, make_secrets

from config import load_config
from errors import MasterDataError
from master_data import find_header, is_zero, load_master, parse_master


def master_fields(**section):
    secrets = make_secrets()
    secrets["fields"] = section
    return load_config(secrets).master_fields


def parse(values, **section):
    return parse_master(values, master_fields(**section), "Master")


def load(values, **kw):
    ws = FakeWorksheet("Pencapaian", values)
    ws.id = MASTER_GID
    gc = FakeGC({"m": FakeSpreadsheet([FakeWorksheet("Lain", [["x"]]), ws])})
    kw.setdefault("gid", MASTER_GID)
    return load_master(gc, "m", master_fields(), **kw), ws


def test_header_detected_below_banner(master_values):
    row, positions = find_header(master_values, master_fields())
    assert row == 1
    assert positions == {"asm": 6, "store_code": 2, "store_name": 3, "spv": 7, "region": 0}


def test_header_normalisation_ignores_case_and_whitespace(master_values):
    master_values[1][2:4] = ["KODE   TOKO", "nama\ttoko\ufeff"]
    master_values[1][6] = " asm "
    data = parse(master_values)
    assert data.get("ST001").name == "Toko Satu" and data.get("ST001").get("region") == "Region Satu"


def test_header_override(master_values):
    master_values[1][6] = "Area Sales Manager"
    with pytest.raises(MasterDataError):
        parse(master_values)
    assert "Asep Contoh" in parse(master_values, asm_header="area sales manager").asm_names()


def test_aliases_only_when_header_not_configured(master_values):
    master_values[1][2] = "Store Code"
    assert parse(master_values).get("ST001")
    with pytest.raises(MasterDataError, match="Kode Toko"):
        parse(master_values, store_code_header="Kode Toko")


def test_missing_header_names_column_and_how_to_change_it(master_values):
    master_values[1][7] = "Pengawas"
    with pytest.raises(MasterDataError) as caught:
        parse(master_values)
    message = str(caught.value)
    assert "'SPV'" in message and "[fields] spv_header" in message and "Pengawas" in message
    assert parse(master_values, optional=["spv"]).get("ST001").get("spv") == ""


def test_parsing(master_values):
    data = parse(master_values)
    assert data.get(" st002 ").code == "ST002"  # kode jadi huruf besar
    assert data.get("ST001").name == "Toko Satu"  # duplikat: data baris pertama
    assert data.get("ST001").sheet_row == 3 and data.get("ST005").asm == ""  # "NONE" bukan nama
    assert data.asm_names() == ["Asep Contoh", "Budi Contoh", "Cici Contoh"]
    assert any("ganda" in line for line in data.diagnostics)
    assert any("tanpa nama ASM" in line for line in data.diagnostics)


def test_numeric_store_code_has_no_decimal(master_values):
    master_values[2][2] = 1001.0
    assert parse(master_values).get("1001").name == "Toko Satu"


@pytest.mark.parametrize("value", [0, 0.0, -0.0, "0", "0.0", " 0 ", "0,00"])
def test_zero_values(value):
    assert is_zero(value)


@pytest.mark.parametrize("value", ["", None, " ", "-", "abc", "0 pcs", "#N/A", False, True, 1, -1, 0.4, "0.4", "10"])
def test_values_that_are_not_zero(value):
    assert not is_zero(value)


def test_only_stores_with_zero_in_column_t_are_eligible(master_values):
    data = parse(master_values)
    assert [s.code for s in data.eligible_for("Asep Contoh")] == ["ST002", "ST001", "ST003"]  # urut nama
    assert {s.code for s in data.eligible_for("budi contoh")} == {"ST004", "ST006"}
    assert data.eligible_for("Cici Contoh") == [] and data.eligible_for("") == []
    assert len(data.stores_for("Asep Contoh")) == 8  # yang tidak eligible tetap dikenal
    assert data.eligibility_rule == "Sisa Target Dec = 0"
    assert any("kolom T" in line and "6 dari 12" in line for line in data.diagnostics)


def test_column_t_is_chosen_by_position_not_by_header(master_values):
    master_values[1][19] = "Judul Apa Saja"
    master_values[1][18] = "Sisa Target Dec"  # judul sama di kolom lain tidak dipakai
    data = parse(master_values)
    assert data.eligibility_header == "Judul Apa Saja"
    assert [s.code for s in data.eligible_for("Asep Contoh")] == ["ST002", "ST001", "ST003"]


def test_other_eligibility_column(master_values):
    master_values[2][20] = 7  # kolom U
    data = parse_master([row[:] for row in master_values], master_fields(), "M", eligibility_column="I")
    assert data.eligible_for("Asep Contoh") == []  # kolom I berisi 1


def test_duplicate_code_is_eligible_only_if_every_row_is_zero(master_values):
    master_values[-2][19] = 500  # baris dobel ST001
    assert parse(master_values).get("ST001").eligible is False


def test_column_t_missing_stops(master_values):
    with pytest.raises(MasterDataError, match="Kolom T tidak ada"):
        parse([row[:19] for row in master_values])


def test_column_t_without_any_number_stops(master_values):
    for row in master_values[2:-1]:
        row[19] = "#REF!"
    with pytest.raises(MasterDataError, match="tidak berisi angka"):
        parse(master_values)


def test_all_targets_open_is_not_an_error(master_values):
    for row in master_values[2:-1]:
        row[19] = 10
    assert parse(master_values).eligible_for("Asep Contoh") == []


def test_load_by_gid_reads_raw_values(master_values):
    data, ws = load(master_values)
    assert data.worksheet == "Pencapaian"
    assert ("get_all_values", "UNFORMATTED_VALUE") in ws.calls


def test_load_by_name(master_values):
    data, _ = load(master_values, gid=None, worksheet="Pencapaian")
    assert data.get("ST001")


@pytest.mark.parametrize(
    "kw,message",
    [
        ({"gid": 5}, "gid 5.*master_worksheet_gid"),
        ({"gid": None, "worksheet": "Nope"}, "'Nope'.*master_worksheet"),
    ],
)
def test_load_tab_missing(master_values, kw, message):
    with pytest.raises(MasterDataError, match=message):
        load(master_values, **kw)


def test_load_without_any_header():
    with pytest.raises(MasterDataError, match="'ASM'.*asm_header"):
        load([["a", "b"]])


@pytest.mark.parametrize(
    "error,expected",
    [
        (PermissionError("detail-internal"), "di-share ke service account sa@test.invalid"),
        (requests.ConnectionError("detail-internal"), "Koneksi ke Google"),
        (RuntimeError("detail-internal"), "RuntimeError"),
    ],
)
def test_google_errors_become_safe_messages(error, expected):
    gc = FakeGC({})
    gc.fail = error
    with pytest.raises(MasterDataError) as caught:
        load_master(gc, "m", master_fields(), gid=MASTER_GID, account="sa@test.invalid")
    assert expected in str(caught.value) and "detail-internal" not in str(caught.value)
