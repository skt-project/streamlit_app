# Salesman ID lifecycle: reactivate, replace, transfer

Rule of the roster: **one person = one Salesman ID.** The ID is the salesman's identity, not
the distributor's and not the person's current job; its prefix only records who issued it
first. PJP history is keyed by the ID, so a second ID for the same person splits that history
in two. Nothing below ever generates an ID, deletes a mapping row, or touches PJP rows.

| Situation | Action | Who | Where |
|---|---|---|---|
| Same person is active again / deactivated by mistake | **♻️ Aktifkan** | distributor | Kelola Salesman, on the 🔴 row |
| Salesman resigned, a new person takes the job | **🔄 Ganti** (works on active **and** deactivated IDs) | distributor | Kelola Salesman |
| Salesman moves to another distributor | **🔀 Pindah Salesman** | admin | Admin dashboard (`salesman_transfer.py`) |
| A person who has never had an ID | **➕ Tambah Salesman Baru** | distributor | Kelola Salesman |

"Tambah Salesman Baru" refuses a name that is already a deactivated ID at the same distributor
and points at ♻️ Aktifkan instead.

## What each action writes (`gt_salesman_mapping`, one BigQuery transaction)

* **Aktifkan** – flips the ID's newest (inactive) row back to `is_active = TRUE`, `updated_at = now`,
  in place (the mirror of *Nonaktif*). No row is added. Refused when the ID already has an active
  row anywhere, when it is registered to another distributor, or when another active ID at the
  distributor already holds the name (roster and HR are joined by name + distributor).
* **Ganti** – retires the current active row (if any, kept as history) and inserts a new active row
  with the **same `salesman_id` and type** under the new name. The HR snapshot of the new person is
  written first (`gt_master_salesman`, a load job that cannot join the transaction); if the mapping
  transaction then fails the ID is exactly as it was and the HR row is harmless and reused by the retry.
  The screen is two-step: the form only builds a plan; a review screen with a confirmation checkbox is
  the only thing that writes.
* **Pindah** – unchanged; see `salesman_transfer.py`.

Every transaction ends by asserting that the ID has **exactly one** active row, at the acting
distributor, and rolls back otherwise. A double submit is refused by the same guards.

## PJP

PJP rows are never changed. After **Ganti**, this month's rows of the ID stay under the old name; to
give them to the new person upload a new PJP with *Update PJP → Berubah* (the file holds every
salesman of the distributor), see [pjp-update-flow.md](pjp-update-flow.md). After any of the
actions the caches are cleared (`_invalidate_salesman_caches`), so the ID is in the Salesman ID
dropdown of the next template and passes the upload ownership check straight away; the upload also
re-reads ownership before it deletes anything. Other open browser sessions keep their login-time
roster until **🔄 Refresh**.

## Doing it by hand (no app)

Use a transaction with the same guards the app uses; do not `UPDATE` blind. Template for
*reactivate* (placeholders in `<>`; rehearse it on a `CREATE TEMP TABLE ... AS SELECT *` copy first):

```sql
BEGIN
  BEGIN TRANSACTION;
  ASSERT (SELECT COUNT(*) FROM `<mapping>` WHERE UPPER(TRIM(salesman_id)) = '<ID>' AND is_active = TRUE) = 0
    AS 'ALREADY_ACTIVE';
  UPDATE `<mapping>` SET is_active = TRUE, updated_at = FORMAT_TIMESTAMP('%F %T', CURRENT_TIMESTAMP())
  WHERE salesman_id = '<ID>' AND IFNULL(is_active, FALSE) = FALSE
    AND UPPER(TRIM(distributor_code)) = '<DST>' AND UPPER(TRIM(salesman)) = '<NAME>' AND created_at = '<CREATED_AT>';
  IF @@row_count != 1 THEN RAISE USING MESSAGE = 'SOURCE_CHANGED'; END IF;
  ASSERT (SELECT COUNT(*) FROM `<mapping>` WHERE UPPER(TRIM(salesman_id)) = '<ID>' AND is_active = TRUE) = 1
    AS 'POSTCONDITION: exactly one active row';
  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION; RAISE USING MESSAGE = @@error.message;
END;
```

Rollback = the inverse `UPDATE` with the `updated_at` you read before running it.

## Trying it with DST999 (a sandbox distributor, not in the master)

`DST999` is hard-coded in `sandbox_distributors.py`; nothing is written to `gt_schema.master_distributor`
(that table feeds every report and its daily sync never deletes unknown rows). It is **off by default** -
real distributors never see it. To use it:

1. Set the top-level secret `PJP_TEST_DISTRIBUTORS = "1"` (or the environment variable) and let the app restart.
2. Admin dashboard -> create the DST999 account with a password you choose and a deadline.
3. Log in as DST999 and run the whole cycle: *Tambah Salesman Baru* -> *Nonaktif* -> *♻️ Aktifkan* / *🔄 Ganti*.
4. When done: remove the secret, then delete what the trial wrote, all keyed by `DST999`:
   `gt_salesman_mapping.distributor_code`, `gt_master_salesman.kode_distributor`,
   `gt_master_salesman_pjp.kode_distributor`, `sfa_pjp_distributor_accounts` and
   `sfa_pjp_distributor_account_audit` (`distributor_code`).

The flag carries no credentials; the login still needs the account row and its bcrypt hash.

## Tests

* `tests/test_salesman_lifecycle.py` – rules, script shape, partial failure, PJP validation, wiring (hermetic).
* `tests/test_salesman_lifecycle_ui.py` – runs the real screen with Streamlit `AppTest` against an in-memory BigQuery (skipped when Streamlit cannot be imported).
* `tests/test_salesman_lifecycle_live.py` – the SQL on real BigQuery TEMP tables with synthetic rows (opt-in: `SALESMAN_LIFECYCLE_LIVE=1`, needs a logged-in `bq` CLI; writes nothing permanent).
