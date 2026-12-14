"""Reactivate a salesman, or give a resigned salesman's ID to a new person --
always KEEPING the existing salesman_id.

Why this exists
---------------
Before this module a deactivated ID was a dead end. The Kelola Salesman screen only
offered Edit / Ganti / Nonaktif on ACTIVE rows, so once an ID was switched off nobody
could do anything with it, and the only way to put someone back on the roster was
"Tambah Salesman Baru", which mints a new ID (`generate_salesman_id`). Each such
workaround left one person with two IDs and split their PJP history across both
(a resigned salesman's ID was switched off and the replacement was added under a new one,
so both IDs sat on the same roster).

The ID is the salesman's identity (see salesman_transfer.py); nothing here generates
one, and nothing here deletes a row or touches PJP.

Two actions, both ONE atomic BigQuery transaction
-------------------------------------------------
reactivate   The ID has no active row anywhere. Its latest row (an inactive one, at the
             acting distributor) is flipped back to active IN PLACE -- the mirror of
             `deactivate_previous_mapping`. id / type / distributor / name / created_at
             are untouched and no row is added, so the roster keeps one line per person.

replace      A new person takes over the ID (the previous holder resigned). The current
             active row, if any, is retired and kept as history; a new active row is
             written with the SAME id and type and the new name. Works for an ID that is
             still active and for one that was already deactivated.

Both finish by asserting that the ID has exactly ONE active mapping row, at the acting
distributor; any failing step rolls the whole transaction back.

The HR row (gt_master_salesman) cannot join that transaction (it is written by a load
job), so for `replace` it is written FIRST: if it fails nothing else happens, and if the
mapping transaction then fails the only residue is an HR snapshot for a name that has no
mapping row yet -- invisible in every screen and reused by the retry. The dangerous
states (an ID with no active owner, or with two) cannot be produced.

Pure planning (`plan_*`) is separate from BigQuery I/O so the rules are unit-testable
without credentials. Table names are passed in by the caller so this module does not
duplicate the constants in salesman_pjp.py.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from google.cloud import bigquery

from salesman_transfer import (  # shared normalisers: one definition of "same name / same ID"
    _blank,
    _check_table,
    _is_true,
    _utc_now,
    clean_name,
    norm,
)

# ── Reasons an action is refused (LifecycleError.code) ───────────────────────
EMPTY_ID = "empty_id"
NOT_FOUND = "not_found"
NO_ACTING_DISTRIBUTOR = "no_acting_distributor"
WRONG_DISTRIBUTOR = "wrong_distributor"
ALREADY_ACTIVE = "already_active"
ACTIVE_ELSEWHERE = "active_elsewhere"
AMBIGUOUS_OWNER = "ambiguous_owner"
MISSING_NAME = "missing_name"
MISSING_TYPE = "missing_type"
NAME_TAKEN = "name_taken"
SAME_NAME = "same_name"

# ── Roster actions (what a row's buttons may be) ─────────────────────────────
ACTION_EDIT = "edit"
ACTION_REPLACE = "replace"
ACTION_DEACTIVATE = "deactivate"
ACTION_REACTIVATE = "reactivate"


class LifecycleError(Exception):
    """An action that must not run. `message` is shown to the user as-is."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ReactivationPlan:
    salesman_id: str
    salesman_type: str
    salesman_name: str
    distributor: str
    created_at: str          # identifies the exact row that will be flipped
    warnings: tuple = field(default_factory=tuple)


@dataclass(frozen=True)
class ReplacementPlan:
    salesman_id: str
    salesman_type: str
    old_name: str
    new_name: str
    distributor: str
    was_active: bool         # True: an active row is retired; False: the ID was already inactive
    warnings: tuple = field(default_factory=tuple)


# ── Small helpers ────────────────────────────────────────────────────────────

def _as_int(value, default: int) -> int:
    try:
        if value is None or value != value:  # None / NaN
            return default
        return int(value)
    except (TypeError, ValueError):
        return default


def _text(value) -> str:
    return "" if _blank(value) else str(value).strip()


def _latest_first_key(row: dict):
    """Sort key: newest row first. Same order the roster query uses for `id_rank`."""
    return (_text(row.get("created_at")), _text(row.get("updated_at")))


def _rows_of(mapping_rows, sid: str) -> list:
    return [r for r in mapping_rows if norm(r.get("salesman_id")) == norm(sid)]


def _active_namesakes(mapping_rows, name: str, sid: str, distributor: str | None = None) -> list:
    """Active rows held under `name` by an ID other than `sid`; optionally one distributor."""
    return [r for r in mapping_rows
            if _is_true(r.get("is_active"))
            and clean_name(r.get("salesman")) == name
            and norm(r.get("salesman_id")) != norm(sid)
            and (distributor is None or norm(r.get("distributor_code")) == distributor)]


def _namesake_warning(rows: list, name: str) -> str:
    where = ", ".join(sorted({f"`{r.get('salesman_id')}` ({norm(r.get('distributor_code'))})"
                              for r in rows}))
    return (f"Nama {name} juga tercatat aktif dengan ID lain: {where}. Pastikan ini bukan orang "
            "yang sama — satu orang tidak boleh punya dua ID.")


def row_actions(is_active, id_rank=1, id_active_rows=0) -> tuple:
    """Which buttons a Kelola Salesman row gets.

    An active row keeps its existing actions. An INACTIVE row is actionable only when it
    is the newest row of its ID and the ID has no active row at all; older rows of a
    replaced ID, and rows whose ID now lives at another distributor, are history and
    stay read-only -- offering "Aktifkan" there would create a second active owner.
    (A convenience for the screen only: the plan functions re-check against fresh data.)
    """
    if _is_true(is_active):
        return (ACTION_EDIT, ACTION_REPLACE, ACTION_DEACTIVATE)
    if _as_int(id_rank, 1) == 1 and _as_int(id_active_rows, 0) == 0:
        return (ACTION_REACTIVATE, ACTION_REPLACE)
    return ()


def find_reusable_inactive_ids(roster_rows, name, distributor) -> list:
    """Inactive IDs of this distributor that already belong to `name`.

    Used to stop "Tambah Salesman Baru" from minting a second ID for someone who is
    already on the roster (deactivated), the exact mistake behind this module.
    `roster_rows` are Kelola Salesman rows (dicts) with id_rank / id_active_rows.
    """
    target = clean_name(name)
    if not target:
        return []
    out = []
    for r in roster_rows:
        holder = r.get("salesman") if not _blank(r.get("salesman")) else r.get("nama_salesman")
        if (ACTION_REACTIVATE in row_actions(r.get("is_active"), r.get("id_rank", 1),
                                              r.get("id_active_rows", 0))
                and norm(r.get("distributor_code")) == norm(distributor)
                and clean_name(holder) == target):
            out.append(str(r.get("salesman_id")).strip())
    return out


# ── Planning (pure) ──────────────────────────────────────────────────────────

def _require_inputs(salesman_id, acting_distributor, mapping_rows):
    sid = _text(salesman_id)
    if not sid:
        raise LifecycleError(EMPTY_ID, "Pilih Salesman ID terlebih dahulu.")
    acting = norm(acting_distributor)
    if not acting:
        raise LifecycleError(NO_ACTING_DISTRIBUTOR,
                             "Distributor yang sedang login tidak diketahui. Silakan login ulang.")
    rows = _rows_of(mapping_rows, sid)
    if not rows:
        raise LifecycleError(NOT_FOUND, f"Salesman ID `{sid}` tidak ditemukan.")
    return sid, acting, rows


def plan_reactivation(salesman_id, acting_distributor, mapping_rows, hr_exists=True) -> ReactivationPlan:
    """Decide whether an ID may be reactivated, and exactly which row will be flipped.

    mapping_rows       every gt_salesman_mapping row of the ID, plus all ACTIVE rows (for the
                       name checks) -- see `fetch_mapping_rows`.
    acting_distributor the distributor of the logged-in session. A distributor may only
                       reactivate its own IDs.
    hr_exists          whether an HR snapshot exists for name + distributor (a warning only:
                       the ID is still usable in PJP, the roster just shows blank HR fields).

    The name/type/distributor are NEVER taken from the caller: they come from the ID's
    latest row, so a reactivation cannot rename, retype or re-home anyone.
    """
    sid, acting, rows = _require_inputs(salesman_id, acting_distributor, mapping_rows)

    active = [r for r in rows if _is_true(r.get("is_active"))]
    if len(active) > 1:
        owners = ", ".join(sorted({norm(r.get("distributor_code")) for r in active}))
        raise LifecycleError(
            AMBIGUOUS_OWNER,
            f"Salesman ID `{sid}` tercatat aktif {len(active)}x (distributor: {owners}). "
            "Data tidak konsisten — hubungi admin data.")
    if active:
        where = norm(active[0].get("distributor_code"))
        if where == acting:
            raise LifecycleError(ALREADY_ACTIVE,
                                 f"Salesman ID `{sid}` sudah aktif. Tekan 🔄 Refresh untuk memuat ulang daftar.")
        raise LifecycleError(
            ACTIVE_ELSEWHERE,
            f"Salesman ID `{sid}` saat ini aktif di distributor {where}. Hubungi administrator "
            "bila salesman ini perlu dipindahkan kembali.")

    target = sorted(rows, key=_latest_first_key, reverse=True)[0]
    if norm(target.get("distributor_code")) != acting:
        raise LifecycleError(
            WRONG_DISTRIBUTOR,
            f"Salesman ID `{sid}` terdaftar di distributor {norm(target.get('distributor_code'))}, "
            f"bukan {acting}. Hanya distributor pemilik ID yang dapat mengaktifkannya.")
    name = clean_name(target.get("salesman"))
    if not name:
        raise LifecycleError(MISSING_NAME, f"Baris mapping `{sid}` tidak punya nama salesman.")
    stype = _text(target.get("salesman_type"))
    if not stype:
        raise LifecycleError(MISSING_TYPE, f"Baris mapping `{sid}` tidak punya tipe salesman.")

    taken = _active_namesakes(mapping_rows, name, sid, distributor=acting)
    if taken:
        raise LifecycleError(
            NAME_TAKEN,
            f"Distributor {acting} sudah punya salesman aktif bernama {name} (`{taken[0].get('salesman_id')}`). "
            "Roster dan HR digabung berdasarkan nama + distributor, jadi dua salesman bernama sama "
            "akan tertukar. Nonaktifkan atau ganti salah satunya dulu.")

    warnings = []
    elsewhere = _active_namesakes(mapping_rows, name, sid)
    if elsewhere:
        warnings.append(_namesake_warning(elsewhere, name))
    if not hr_exists:
        warnings.append(f"Data HR untuk {name} di {acting} tidak ditemukan; kolom HR di roster akan kosong. "
                        "Lengkapi lewat ✏️ Edit setelah diaktifkan.")
    return ReactivationPlan(
        salesman_id=_text(target.get("salesman_id")), salesman_type=stype, salesman_name=name,
        distributor=acting, created_at=_text(target.get("created_at")), warnings=tuple(warnings))


def plan_replacement(salesman_id, acting_distributor, new_name, mapping_rows) -> ReplacementPlan:
    """Decide whether `new_name` may take over `salesman_id`. The ID and type never change.

    Works whether the ID is currently active (its row is retired) or already inactive.
    """
    sid, acting, rows = _require_inputs(salesman_id, acting_distributor, mapping_rows)

    active = [r for r in rows if _is_true(r.get("is_active"))]
    if len(active) > 1:
        owners = ", ".join(sorted({norm(r.get("distributor_code")) for r in active}))
        raise LifecycleError(
            AMBIGUOUS_OWNER,
            f"Salesman ID `{sid}` tercatat aktif {len(active)}x (distributor: {owners}). "
            "Data tidak konsisten — hubungi admin data.")
    current = active[0] if active else sorted(rows, key=_latest_first_key, reverse=True)[0]

    if norm(current.get("distributor_code")) != acting:
        raise LifecycleError(
            WRONG_DISTRIBUTOR,
            f"Salesman ID `{sid}` terdaftar di distributor {norm(current.get('distributor_code'))}, "
            f"bukan {acting}. Hanya distributor pemilik ID yang dapat menggantinya.")
    stype = _text(current.get("salesman_type"))
    if not stype:
        raise LifecycleError(MISSING_TYPE, f"Baris mapping `{sid}` tidak punya tipe salesman.")

    new = clean_name(new_name)
    if not new:
        raise LifecycleError(MISSING_NAME, "Nama salesman pengganti wajib diisi.")
    old = clean_name(current.get("salesman"))
    if new == old:
        hint = ("Untuk mengubah data orang yang sama gunakan ✏️ Edit." if active
                else "Untuk mengaktifkan orang yang sama gunakan ♻️ Aktifkan Kembali.")
        raise LifecycleError(SAME_NAME, f"Nama pengganti sama dengan pemegang ID saat ini ({old}). {hint}")

    taken = _active_namesakes(mapping_rows, new, sid, distributor=acting)
    if taken:
        raise LifecycleError(
            NAME_TAKEN,
            f"Distributor {acting} sudah punya salesman aktif bernama {new} (`{taken[0].get('salesman_id')}`). "
            "Roster dan HR digabung berdasarkan nama + distributor, jadi dua salesman bernama sama "
            "akan tertukar. Gunakan ID yang sudah ada untuk orang tersebut.")

    warnings = []
    elsewhere = _active_namesakes(mapping_rows, new, sid)
    if elsewhere:
        warnings.append(_namesake_warning(elsewhere, new))
    return ReplacementPlan(
        salesman_id=_text(current.get("salesman_id")), salesman_type=stype, old_name=old,
        new_name=new, distributor=acting, was_active=bool(active), warnings=tuple(warnings))


# ── The atomic writes ────────────────────────────────────────────────────────

def build_reactivation_script(mapping_table: str) -> str:
    """The single BigQuery script that reactivates an ID. Values are all query
    parameters (see `build_reactivation_params`); only the table name is interpolated,
    and it is validated."""
    mapping = _check_table(mapping_table)
    return f"""
BEGIN
  BEGIN TRANSACTION;

  -- 1. The ID must have NO active row anywhere. Reactivating on top of an active row is
  --    exactly how one ID ends up with two owners (double submit, or an admin transfer
  --    since the screen was drawn).
  ASSERT (SELECT COUNT(*) FROM `{mapping}`
          WHERE UPPER(TRIM(salesman_id)) = @sid_u AND is_active = TRUE) = 0
    AS 'ALREADY_ACTIVE: the ID already has an active mapping row';

  -- 2. Roster and HR are joined by name + distributor: the name must not already be
  --    held by a different active ID at this distributor.
  ASSERT (SELECT COUNT(*) FROM `{mapping}`
          WHERE is_active = TRUE
            AND UPPER(TRIM(distributor_code)) = @dist
            AND UPPER(TRIM(salesman)) = @name
            AND UPPER(TRIM(salesman_id)) != @sid_u) = 0
    AS 'NAME_TAKEN: another active ID at this distributor already has this name';

  -- 3. Flip exactly the row the user was shown (same id, distributor, name and
  --    created_at). Nothing else about it changes; no row is added or deleted.
  UPDATE `{mapping}`
  SET is_active = TRUE, updated_at = @now
  WHERE UPPER(TRIM(salesman_id)) = @sid_u
    AND IFNULL(is_active, FALSE) = FALSE
    AND UPPER(TRIM(distributor_code)) = @dist
    AND UPPER(TRIM(salesman)) = @name
    AND IFNULL(created_at, '') = @created_at;
  IF @@row_count != 1 THEN
    RAISE USING MESSAGE = 'SOURCE_CHANGED';
  END IF;

  -- 4. Post-conditions: one active row for the ID, and it is at the acting distributor.
  ASSERT (SELECT COUNT(*) FROM `{mapping}`
          WHERE UPPER(TRIM(salesman_id)) = @sid_u AND is_active = TRUE) = 1
    AS 'POSTCONDITION: the ID must have exactly one active mapping row';
  ASSERT (SELECT COUNT(*) FROM `{mapping}`
          WHERE UPPER(TRIM(salesman_id)) = @sid_u AND is_active = TRUE
            AND UPPER(TRIM(distributor_code)) = @dist) = 1
    AS 'POSTCONDITION: the active mapping row must be at the acting distributor';

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
"""


def build_reactivation_params(plan: ReactivationPlan, now: str) -> list:
    values = {
        "now": now,
        "sid_u": norm(plan.salesman_id),
        "dist": plan.distributor,
        "name": plan.salesman_name,
        "created_at": plan.created_at,
    }
    return [bigquery.ScalarQueryParameter(k, "STRING", v) for k, v in values.items()]


def build_replacement_script(mapping_table: str) -> str:
    """The single BigQuery script that gives an ID to a new person. Values are all query
    parameters (see `build_replacement_params`); only the table name is interpolated."""
    mapping = _check_table(mapping_table)
    return f"""
BEGIN
  BEGIN TRANSACTION;

  -- 1. The new name must not already be held by a different active ID at this distributor.
  ASSERT (SELECT COUNT(*) FROM `{mapping}`
          WHERE is_active = TRUE
            AND UPPER(TRIM(distributor_code)) = @dist
            AND UPPER(TRIM(salesman)) = @new_name
            AND UPPER(TRIM(salesman_id)) != @sid_u) = 0
    AS 'NAME_TAKEN: another active ID at this distributor already has this name';

  -- 2. Retire the current holder -- one active row if the ID was active when the user
  --    looked, none if it was already inactive. Kept as history, never deleted. The
  --    holder is matched by NAME too, so a double submit cannot retire the person who
  --    was just put in. Anything else means the data moved under us.
  UPDATE `{mapping}`
  SET is_active = FALSE, updated_at = @now
  WHERE UPPER(TRIM(salesman_id)) = @sid_u
    AND is_active = TRUE
    AND UPPER(TRIM(distributor_code)) = @dist
    AND UPPER(TRIM(salesman)) = @old_name;
  IF @@row_count != @expected_retired THEN
    RAISE USING MESSAGE = 'SOURCE_CHANGED';
  END IF;

  -- 3. The new holder. SAME salesman_id and type; never a generated ID.
  INSERT INTO `{mapping}`
    (salesman_id, salesman_type, distributor_code, salesman, is_active, created_at, updated_at)
  VALUES (@sid, @stype, @dist, @new_name, TRUE, @now, @now);

  -- 4. Post-conditions: one active row for the ID, at this distributor, under the new name.
  ASSERT (SELECT COUNT(*) FROM `{mapping}`
          WHERE UPPER(TRIM(salesman_id)) = @sid_u AND is_active = TRUE) = 1
    AS 'POSTCONDITION: the ID must have exactly one active mapping row';
  ASSERT (SELECT COUNT(*) FROM `{mapping}`
          WHERE UPPER(TRIM(salesman_id)) = @sid_u AND is_active = TRUE
            AND UPPER(TRIM(distributor_code)) = @dist
            AND UPPER(TRIM(salesman)) = @new_name) = 1
    AS 'POSTCONDITION: the active mapping row must be at this distributor under the new name';

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
"""


def build_replacement_params(plan: ReplacementPlan, now: str) -> list:
    strings = {
        "now": now,
        "sid": plan.salesman_id,
        "sid_u": norm(plan.salesman_id),
        "stype": plan.salesman_type,
        "dist": plan.distributor,
        "old_name": plan.old_name,
        "new_name": plan.new_name,
    }
    params = [bigquery.ScalarQueryParameter(k, "STRING", v) for k, v in strings.items()]
    params.append(bigquery.ScalarQueryParameter("expected_retired", "INT64", 1 if plan.was_active else 0))
    return params


def _explain(exc: Exception) -> str:
    text = str(exc)
    if "ALREADY_ACTIVE" in text:
        return ("Salesman ID ini sudah aktif — datanya berubah sejak daftar dimuat "
                "(atau tombol ditekan dua kali).")
    if "NAME_TAKEN" in text:
        return "Sudah ada salesman aktif dengan nama yang sama di distributor ini."
    if "SOURCE_CHANGED" in text:
        return ("Data Salesman ID berubah sejak daftar dimuat (atau proses sudah dijalankan). "
                "Tekan 🔄 Refresh lalu periksa daftar.")
    if "POSTCONDITION" in text:
        return "Pemeriksaan akhir gagal: Salesman ID tidak berakhir dengan tepat satu mapping aktif."
    first = text.strip().splitlines()[0] if text.strip() else type(exc).__name__
    return first[:300]


def fetch_active_rows(client, mapping_table: str, salesman_id: str) -> list:
    """(distributor_code, name) of every ACTIVE row of the ID -- read fresh, used to
    report what really happened when a job's outcome is unclear."""
    sql = f"""
        SELECT UPPER(TRIM(distributor_code)) AS distributor_code, UPPER(TRIM(salesman)) AS salesman
        FROM `{_check_table(mapping_table)}`
        WHERE UPPER(TRIM(salesman_id)) = @sid AND is_active = TRUE
        ORDER BY 1, 2
    """
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("sid", "STRING", norm(salesman_id))])
    return [(r["distributor_code"], r["salesman"]) for r in client.query(sql, job_config=cfg).result()]


def _describe(active: list) -> str:
    return ", ".join(f"{d} / {n}" for d, n in active) or "(tidak ada yang aktif)"


def execute_reactivation(client, plan: ReactivationPlan, mapping_table: str,
                         now: str | None = None) -> tuple[bool, str]:
    """Run the reactivation as ONE transactional script. Returns (ok, message).

    On failure BigQuery has already rolled the transaction back. When the client itself
    raises (e.g. the connection dropped after the job was submitted) the outcome is
    re-read from the data instead of guessed.
    """
    script = build_reactivation_script(mapping_table)
    params = build_reactivation_params(plan, now or _utc_now())
    try:
        client.query(script, job_config=bigquery.QueryJobConfig(query_parameters=params)).result()
        return True, ""
    except Exception as exc:  # noqa: BLE001
        reason = _explain(exc)
        try:
            active = fetch_active_rows(client, mapping_table, plan.salesman_id)
        except Exception:  # noqa: BLE001
            active = None
        if active == [(plan.distributor, plan.salesman_name)]:
            return True, ("Koneksi terputus sebelum konfirmasi diterima, tetapi data menunjukkan "
                          f"`{plan.salesman_id}` SUDAH aktif ({plan.salesman_name}). Jangan diulang.")
        if active == []:
            return False, (f"Pengaktifan dibatalkan, tidak ada data yang berubah: {reason} "
                           f"(`{plan.salesman_id}` tetap nonaktif).")
        if active is None:
            return False, (f"Pengaktifan gagal: {reason} Status akhir tidak dapat dipastikan — "
                           "tekan 🔄 Refresh dan periksa daftar sebelum mencoba lagi.")
        return False, (f"PERHATIAN: pengaktifan gagal ({reason}) dan `{plan.salesman_id}` kini aktif "
                       f"sebagai: {_describe(active)}. Hubungi admin data sebelum mengulang.")


def execute_replacement(client, plan: ReplacementPlan, mapping_table: str,
                        now: str | None = None) -> tuple[bool, str]:
    """Run the mapping part of a replacement as ONE transactional script."""
    script = build_replacement_script(mapping_table)
    params = build_replacement_params(plan, now or _utc_now())
    try:
        client.query(script, job_config=bigquery.QueryJobConfig(query_parameters=params)).result()
        return True, ""
    except Exception as exc:  # noqa: BLE001
        reason = _explain(exc)
        try:
            active = fetch_active_rows(client, mapping_table, plan.salesman_id)
        except Exception:  # noqa: BLE001
            active = None
        if active == [(plan.distributor, plan.new_name)]:
            return True, ("Koneksi terputus sebelum konfirmasi diterima, tetapi data menunjukkan "
                          f"`{plan.salesman_id}` SUDAH dipegang {plan.new_name}. Jangan diulang.")
        unchanged = ([(plan.distributor, plan.old_name)] if plan.was_active else [])
        if active == unchanged:
            held = (f"tetap aktif atas nama {plan.old_name}" if plan.was_active else "tetap nonaktif")
            return False, (f"Penggantian dibatalkan, mapping tidak berubah: {reason} "
                           f"(`{plan.salesman_id}` {held}).")
        if active is None:
            return False, (f"Penggantian gagal: {reason} Status akhir tidak dapat dipastikan — "
                           "tekan 🔄 Refresh dan periksa daftar sebelum mencoba lagi.")
        return False, (f"PERHATIAN: penggantian gagal ({reason}) dan `{plan.salesman_id}` kini aktif "
                       f"sebagai: {_describe(active)}. Hubungi admin data sebelum mengulang.")


def replace_with_new_person(client, plan: ReplacementPlan, write_hr, mapping_table: str,
                            now: str | None = None) -> tuple[bool, str]:
    """HR row first, then the atomic mapping change. Returns (ok, message).

    `write_hr` is a zero-argument callable returning (ok, error_text) -- the caller's
    `insert_salesman_record(...)`. If it fails nothing has changed. If the mapping
    transaction then fails, the ID is exactly as it was and the HR snapshot is harmless
    (no mapping row refers to the new name), so retrying is safe.
    """
    ok_hr, err_hr = write_hr()
    if not ok_hr:
        return False, (f"Gagal menyimpan data salesman baru. Tidak ada yang berubah — "
                       f"`{plan.salesman_id}` tetap seperti semula: {err_hr}")
    ok, msg = execute_replacement(client, plan, mapping_table, now=now)
    if ok:
        return True, msg
    return False, (f"{msg} Data HR {plan.new_name} sudah tersimpan; aman untuk mengulang proses "
                   "yang sama.")


# ── Reads used by the screens ────────────────────────────────────────────────

def fetch_mapping_rows(client, mapping_table: str, salesman_id: str) -> list:
    """Every mapping row of the ID plus every ACTIVE row (for the name checks). The table
    is a few hundred rows, so the whole active set is cheaper than a second round trip.
    Fresh read, never cached."""
    sql = f"""
        SELECT salesman_id, salesman_type, UPPER(TRIM(distributor_code)) AS distributor_code,
               TRIM(salesman) AS salesman, is_active, created_at, updated_at
        FROM `{_check_table(mapping_table)}`
        WHERE UPPER(TRIM(salesman_id)) = @sid OR is_active = TRUE
    """
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("sid", "STRING", norm(salesman_id))])
    return [dict(r.items()) for r in client.query(sql, job_config=cfg).result()]


def hr_row_exists(client, hr_table: str, name: str, distributor_code: str) -> bool:
    """Is there an HR snapshot for name + distributor? (Only existence is read.)"""
    sql = f"""
        SELECT 1 AS present
        FROM `{_check_table(hr_table)}`
        WHERE UPPER(TRIM(nama_salesman)) = @name AND UPPER(TRIM(kode_distributor)) = @dist
        LIMIT 1
    """
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("name", "STRING", clean_name(name)),
        bigquery.ScalarQueryParameter("dist", "STRING", norm(distributor_code)),
    ])
    return bool(list(client.query(sql, job_config=cfg).result()))


def load_reactivation_plan(client, mapping_table: str, hr_table: str, salesman_id: str,
                           acting_distributor: str) -> ReactivationPlan:
    """Fresh reads -> `plan_reactivation`. Raises LifecycleError when it must not run."""
    rows = fetch_mapping_rows(client, mapping_table, salesman_id)
    # plan first without the HR check (it needs the name the plan itself resolves), then
    # re-plan with the real answer so the warning is attached.
    plan = plan_reactivation(salesman_id, acting_distributor, rows, hr_exists=True)
    try:
        present = hr_row_exists(client, hr_table, plan.salesman_name, plan.distributor)
    except Exception:  # noqa: BLE001 - an unreadable HR table must not block the action
        present = True
    if present:
        return plan
    return plan_reactivation(salesman_id, acting_distributor, rows, hr_exists=False)


def load_replacement_plan(client, mapping_table: str, salesman_id: str, acting_distributor: str,
                          new_name: str) -> ReplacementPlan:
    """Fresh read -> `plan_replacement`. Raises LifecycleError when it must not run."""
    rows = fetch_mapping_rows(client, mapping_table, salesman_id)
    return plan_replacement(salesman_id, acting_distributor, new_name, rows)
