# Update PJP — one menu, two exclusive paths

The sidebar item **🗓️ Update PJP** (it used to be "PJP Template" with three tabs: Download Template,
Update PJP, Lihat PJP) is a single page. The page first asks whether this month's PJP changed, then
shows only the steps of that path.

| | |
|---|---|
| Target period | the current month, from the server date (`pjp_period.current_snapshot_month`) |
| Source period | the month before it (`pjp_period.previous_snapshot_month`) |
| What a submit does | replaces the logged-in distributor's target month in one transaction; every other month and distributor is untouched |

## The question

```
Apakah PJP bulan ini berubah?
├── Tidak berubah ── copy all of last month, then map NOO stores
└── Berubah ──────── upload the whole PJP
```

The radio starts empty and **Pilih jalur ini** is disabled until an answer is picked.

An earlier design had a second question for *Berubah* ("seluruh PJP" or "hanya salesman tertentu", with
the unchanged salesmen copied automatically). It was removed on the supervisors' request: they never
used a per-salesman update and the extra layer confused them. *Berubah* is always a full upload.

**A confirmed path is locked** (🔒 banner): the other path is not offered again until the update is
saved. A successful save releases the lock, and so does a new month.

* The lock lives in the browser session. Visiting *Kelola Salesman* or pressing the sidebar Refresh
  keeps it; reloading the browser tab or logging out starts over. Nothing has been written at that
  point. Keeping the lock beyond the session would need a new table.
* **Kembali ke pertanyaan awal** appears only when the chosen path cannot be completed (last month
  cannot be read or is empty, or a problem with the data as a whole).
* *Tidak berubah* copies last month. If last month has no data or cannot be read, only *Berubah* is
  offered.

## Lihat PJP tersimpan (read-only)

The former *Lihat PJP* tab is a toggle above the question, available on both paths. It shows what is
stored for the logged-in distributor in any of the last 6 months (the current month by default), with
totals, filters, a **Refresh** button and **Download CSV** (same columns and file name as before).
Nothing is read until the toggle is switched on; a save refreshes it.

## Path 1: Tidak berubah

1. Every salesman's rows of the source month are shown. No Excel for them.
2. Each row is re-validated against **today's** salesman roster and store master (a store may have
   moved, a salesman may be inactive). If some rows fail, submit stays disabled until *Salin hanya
   baris yang valid* is ticked; those rows are then left out and counted in the confirmation. Nothing
   invalid is copied silently.
3. **Cek Mapping Toko NOO** must be pressed. If new stores have no salesman, they are listed with
   **Download Template Toko NOO** and an upload. That file is required: fill in the stores that are
   visited, delete the rows of the others.
4. **Salin ke periode ini** writes the copied rows plus the mapped NOO rows.

## Path 2: Berubah

1. **Siapkan Template → Download Template PJP.** The official template (same columns, dropdowns,
   formulas, hidden lookup sheet, conditional formatting, protection) with the source month's rows of
   all salesmen filled in as a baseline, and the NOO stores on top. No rows in the source month → an
   empty template. The workbook has 30,000 formatted rows, so it takes about a minute to build; it is
   built when the button is pressed, not on every page load.
2. Edit in Excel (change, add, delete rows) and upload.
3. The upload is parsed and validated at once: totals, errors and warnings, a **Status** per row
   against the baseline (*Baru / Berubah / Sama*) and filters. Filters only change what is shown; a
   submit uses every row.
4. **Submit Update PJP** (disabled while there is any error) replaces the month with the file.

## Saved changes that a copy would overwrite

Path 1 copies from **last** month. If this month already holds different rows for a salesman (an
earlier update this month), the confirmation dialog names them in red before anything is written. The
user cancels, or confirms and returns them to last month's version. Path 2 replaces everything by
intention, so it shows no such warning.

## NOO: new stores that have no salesman yet

Copies and templates start from last month, so a store added to the master since then would never
appear and nobody would be asked to map it. The page looks for those stores itself.

**Definition** (one place: `pjp_period.build_noo_query` and `NOO_LOOKBACK_MONTHS = 1`) — a store of
the distributor that is

* `customer_status` = Active in `master_store_database_basis`,
* with an `input_date` in the month before the target month or later, and
* in **none of that distributor's PJP months before the target month**.

The target month itself does not count as "already mapped": a store mapped earlier this month is still
NOO, so running the update again carries its mapping instead of dropping it (if that mapping is no
longer valid, the store is asked for again).

| | Path 1: Tidak berubah | Path 2: Berubah |
|---|---|---|
| Where to map | NOO template, after **Cek Mapping Toko NOO** | top rows of the PJP template (yellow) |
| Is it required | yes, fill in or delete | yes, fill in or delete |
| Row left empty (only Kode Toko) | error | error |
| Row deleted | not saved, warning, counted | not saved, warning, counted |
| Row half filled | error | error |

**A store that will not be visited: delete its row.** It is offered again on the next update for as
long as it is inside the window and still in no earlier month.

The list is read again just before writing. A store that appeared **after** the preview stops the
write (it was never offered to the user). If the list cannot be read, submit is refused rather than
treated as "no NOO". A new store whose master data the app cannot resolve (for example no store name)
is reported and left out, so it can never lock a distributor out.

## The template

* **Pre-filled rows can be deleted.** The sheet is protected; Excel only deletes a row of a protected
  sheet when every cell in it is unlocked, so pre-filled rows are fully unlocked and "delete rows" is
  allowed. Editing their formula columns changes nothing: the upload re-derives them from the masters.
  Empty rows are locked as before. Templates downloaded before this change cannot delete rows.
* **Dropdown help texts stay under 255 characters.** Longer ones make Excel refuse to open the whole
  file, which the previous texts for Frekuensi, Minggu and Ket. Minggu did.

## Confirmation (all paths)

Submit opens a dialog with: the path; source and target period; distributor; total rows; unique
salesmen / stores / distributors; how many rows are new / changed / same / removed; NOO stores mapped
and left out; skipped rows; how many rows of the target month will be replaced; and the overwrite
warning where it applies. Only **Konfirmasi dan Submit**
writes; **Batal** (or closing the dialog) writes nothing. If the write fails the dialog stays open with
a plain message, the preview is kept and the data is exactly as it was, so the user can retry.

## How the replace is made safe

* **One transaction.** `pjp_period.replace_snapshot` sends a single BigQuery script:
  `BEGIN TRANSACTION; DELETE <distributor, target month>; INSERT <new rows>; check inserted = expected;
  COMMIT`, and `ROLLBACK` on any error. The old code deleted first and loaded second, so an insert
  failure left the month empty.
* **Scope is enforced twice.** The page validates it (`scope_violations`), and `replace_snapshot`
  refuses to send anything if a row belongs to another distributor or carries another month.
* **Checked again at the moment of writing** (`_pjp_execute_plan`): the target month is still the
  current month, the distributor account is still active and inside its deadline
  (`assert_distributor_write_access`), and the salesman roster is re-read and the data re-validated
  (an ID moved with *Pindah Salesman* since the file was validated is caught). Any failure → nothing is
  written.
* **No double submit.** An identical plan that is running or was just saved (120 s) is refused.
* **Lost connection after the commit** is resolved by counting the rows that carry this write's own
  `uploaded_at` stamp, instead of guessing.
* Queries are parameterised (month, distributor and every inserted value); table and column names are
  checked against a strict pattern. The payload is capped (8 MB).

## Things worth knowing

* Duplicate Salesman + Toko pairs exist in real data. They are a **warning**, not an error.
* "Month" comes from the server clock (`datetime.now()`, UTC on Streamlit Cloud), as it always did, so
  between 00:00 and 07:00 WIB on the 1st the app is still in the previous month. Previous and current
  month are computed together, so they stay consistent with each other.

## Tests

| File | What it covers |
|---|---|
| `tests/test_pjp_period.py` | months, paths, baseline rows from stored data, the pre-filled template, deletable rows and help-text length, other-distributor rows, overwritten rows, change counts, filters, the pre-submit summary, the replace statement and every refusal/failure path (fake client), and the NOO rules |
| `tests/test_pjp_update_ui.py` | the real page under Streamlit `AppTest` against an in-memory table: the question and the lock, both paths, overwrite warning, preview, filters, confirm / cancel, failed write + retry, revoked access, moved salesman, month rollover, double submit, logout, and NOO per path |
| `tests/test_pjp_period_live.py` | opt-in (`PJP_PERIOD_LIVE=1`, logged-in `bq`): the real transaction on a TEMP table — scope, rollback, idempotence — and the NOO rule as BigQuery applies it |
| `tests/test_salesman_transfer.py` | the replace is reachable only through the guarded executor, after the access check and the roster re-read |

The first live use should be tried with the sandbox distributor (see `sandbox_distributors.py`).
