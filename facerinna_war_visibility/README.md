# Facerinna War — Form Submission Visibility Facerinna War Q4

Aplikasi Streamlit untuk mengirim foto visibility dari lapangan (HP dan desktop). User memilih ASM, lalu toko
milik ASM itu yang memenuhi syarat; nama toko dan SPV terisi dari tracker; user mengunggah foto; tiap Submit
mengunggah foto ke Google Cloud Storage dan menambah **satu baris baru** ke spreadsheet hasil.

Perilakunya mengikuti app `travel_pack_visibility`, tetapi master, spreadsheet hasil, dan bucket-nya terpisah.

## Alur

1. Pilih **Nama ASM**. Link bisa dibagikan per ASM: `https://<app>.streamlit.app/?asm=Nama%20ASM`.
2. Muncul progres "x dari y toko sudah submit" dan daftar toko beserta statusnya.
3. Pilih **Toko** (ketik kode atau nama). Toko yang belum submit tampil di atas, yang sudah bertanda ✅.
4. Nama toko, kode, region, dan **SPV** tampil dari tracker. Nama SPV boleh dikoreksi (dan wajib diisi bila di
   tracker kosong).
5. Isi **foto** (wajib): **Upload file** (default) atau **Kamera langsung**. Ada pratinjau sebelum dikirim.
6. **Submit**. Form direset untuk toko berikutnya, dan Submission ID ditampilkan.

Submit ulang untuk toko yang sama menambah baris baru dan foto baru; data lama tidak diubah.

## Syarat toko tampil (kolom T = 0)

Hanya toko yang **kolom T**-nya bernilai **0** di tab master yang bisa dipilih.

- Kolom ditentukan dari **posisi** (huruf T, kolom ke-20), bukan dari judulnya. Saat ini judulnya
  `Sisa Target Dec`.
- `0` dan `0.0` (juga teks `"0"`) lolos. Kosong, teks seperti `-` atau `#N/A`, checkbox, dan angka bukan nol
  (termasuk `0,4` yang tampil "0" karena format sel) tidak lolos. Nilai dibaca mentah (tanpa format tampilan).
- Kode toko yang muncul di beberapa baris lolos hanya bila **semua** barisnya 0.
- Dicek dua kali: saat menyusun daftar toko, dan lagi saat Submit dengan **membaca ulang tracker** (tanpa cache).
- Bila kolom T tidak ada atau tidak berisi angka sama sekali, aplikasi berhenti dengan pesan yang jelas.

**Perhatian:** karena memakai posisi, menyisipkan atau menghapus kolom di kiri T akan membuat aplikasi membaca
kolom lain. Judul kolom yang sedang dipakai tampil di atas daftar toko ("Hanya toko dengan ... = 0") dan di
sidebar **Info data**; cek di sana setiap kali struktur tracker diubah. Kolom lain bisa dipilih lewat
`[app] eligibility_column`.

## Yang harus disiapkan sebelum bisa dipakai

- [ ] Key JSON service account dimasukkan ke Secrets.
- [ ] Tracker master di-share ke service account sebagai **Viewer**.
- [ ] Spreadsheet hasil di-share ke service account sebagai **Editor**.
- [ ] Bucket GCS tersedia, namanya diisi di `[storage] bucket`, `enabled = true`.
- [ ] Service account diberi role **Storage Object Creator** pada bucket itu.
- [ ] **Google Sheets API** dan **Cloud Storage API** aktif di project.
- [ ] `[app] output_sheet_id` dan `master_sheet_id` diisi.

Selama bucket belum dikonfigurasi, aplikasi hanya menampilkan pesan konfigurasi dan tidak menerima data.

## Struktur

```
facerinna_war_visibility/
  app.py          entry point: page config, cache, menghubungkan UI dengan service
  ui.py           komponen UI (kartu toko, isian, foto, notifikasi, sidebar)
  mobile.py       CSS untuk HP
  fields.py       SATU tempat daftar kolom master, isian form, dan kolom hasil
  config.py       baca + validasi Secrets
  clients.py      kredensial dan client Google
  master_data.py  baca tab master, deteksi header, filter ASM + kolom T
  responses.py    tab hasil: validasi header, buat tab, append, status submit
  service.py      cek foto, baca ulang master, Submission ID, urutan penyimpanan
  photos.py       validasi foto + EXIF
  evidence.py     upload foto ke Google Cloud Storage
  errors.py       jenis error + pesan aman untuk user
  timeutil.py     waktu WIB
  tests/          test dengan Google palsu
```

Urutan saat Submit: cek foto → baca ulang tracker dan validasi ASM/toko/kolom T → cek header tab hasil → upload
foto → tambah baris. Bila salah satu langkah sebelum upload gagal, tidak ada yang tersimpan. Baris hanya ditulis
setelah upload berhasil, jadi `GCS Path` selalu menunjuk file yang ada.

## Install, jalankan, test

Butuh Python 3.11 atau lebih baru (diuji dengan 3.13). Jalankan dari folder `facerinna_war_visibility`, satu per
satu (PowerShell):

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
Copy-Item .streamlit\secrets.toml.example .streamlit\secrets.toml
streamlit run app.py
```

Lewati `Copy-Item` bila `.streamlit\secrets.toml` sudah ada, supaya tidak tertimpa. Test dan lint:

```powershell
pytest -q
ruff check .
ruff format --check .
```

Test tidak memakai akses Google: Sheets dan Storage diganti fake, koneksi ke luar diblokir, dan semua data
contoh fiktif.

## Service account

Akun yang dipakai: `goog-sc-data-warehouse-803@skintific-data-warehouse.iam.gserviceaccount.com`

1. Google Cloud Console → project `skintific-data-warehouse` → aktifkan **Google Sheets API** dan **Cloud
   Storage API**.
2. IAM & Admin → Service Accounts → akun di atas → Keys → Add key → JSON. Simpan file itu di luar repo.
3. Beri akses:

| Sumber | Akses |
|---|---|
| Tracker "[FACERINNA] FACERINNA WAR Tracker H2'26" | **Viewer** |
| Spreadsheet hasil | **Editor** |
| Bucket GCS foto | **Storage Object Creator** |

## Streamlit Secrets

Salin `.streamlit/secrets.toml.example` menjadi `.streamlit/secrets.toml` (lokal), atau tempel isinya di
Streamlit Cloud → App settings → Secrets.

Kredensial dibaca dari salah satu sumber ini, berurutan:

1. `[google] service_account_json` — isi file JSON utuh di antara tiga kutip **tunggal**:
   `service_account_json = '''{ "type": "service_account", ... }'''`
2. Tabel `[gcp_service_account]` (format yang dipakai app lain di repo).
3. Environment variable `GOOGLE_SERVICE_ACCOUNT_JSON`.
4. Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS` atau `gcloud auth`).

Di **Streamlit Cloud** wajib memakai nomor 1 atau 2. Email service account saja tidak cukup; yang dibutuhkan
adalah isi file key JSON-nya. Nomor 4 hanya untuk komputer lokal atau server yang punya akun sendiri.

### Semua pengaturan `[app]`

| Key | Default | Arti |
|---|---|---|
| `output_sheet_id` | wajib | ID atau URL spreadsheet hasil |
| `output_worksheet` | `INPUT_LOG` | nama tab hasil |
| `create_output_worksheet` | `true` | buat tab + header bila belum ada / kosong |
| `master_sheet_id` | wajib | ID atau URL tracker master (harus beda dari spreadsheet hasil) |
| `master_worksheet_gid` | `301118018` | gid tab master |
| `master_worksheet` | kosong | nama tab master, sebagai ganti gid (isi salah satu saja) |
| `eligibility_column` | `T` | huruf kolom yang harus bernilai 0 |
| `title` | `Form Submission Visibility Facerinna War Q4` | judul halaman |
| `max_photo_mb` | `10` | batas ukuran foto |
| `master_cache_ttl` | `300` | detik daftar toko disimpan di cache |
| `status_cache_ttl` | `60` | detik status submit disimpan di cache |
| `duplicate_window_seconds` | `600` | isi yang sama persis ditolak selama ini (per sesi browser) |
| `required_inputs` | `["spv"]` | isian wajib |

Key yang salah ketik ditolak dengan pesan yang menyebut nama key-nya.

## Spreadsheet hasil

Ditentukan lewat `[app] output_sheet_id` di Secrets. Tab `INPUT_LOG` dibuat saat submit pertama, dengan header tebal,
baris pertama dibekukan, lebar kolom, dan catatan di tiap sel header. Tab lain (mis. `Sheet1`) tidak disentuh.

| Kolom | Isi |
|---|---|
| `Timestamp` | waktu submit (WIB) |
| `Nama ASM` | ASM yang dipilih, sesuai tracker |
| `KODE ST TOKO` | kode toko dari tracker |
| `NAMA TOKO` | nama toko dari tracker |
| `NAMA SPV` | dari tracker, atau koreksi user |
| `GCS Path` | `gs://bucket/...` foto yang diunggah, bisa diklik |

Aturan penulisan:

- Header dicek **sebelum** menulis (huruf besar/kecil dan spasi diabaikan). Urutan atau nama yang tidak sesuai
  menghentikan proses; tidak ada data yang ditulis.
- Kolom tambahan Anda di **kanan** `GCS Path` boleh ada dan tidak disentuh. Jangan menyisipkan kolom di tengah.
- Selalu menambah baris; baris lama tidak diubah atau dihapus.
- Nilai ditulis RAW, jadi isian seperti `=1+1` tetap teks. Satu-satunya formula dibuat aplikasi sendiri:
  `=HYPERLINK(...)` di `GCS Path` (matikan dengan `[storage] link_path = false`).
- Tab yang sudah berisi data tetapi baris 1-nya kosong tidak akan ditulisi.

## Spreadsheet master (tracker)

Satu baris per toko. Header boleh berada di salah satu dari 15 baris pertama (saat ini baris 2).

| Field | Judul default | Catatan |
|---|---|---|
| ASM | `ASM` | isian `NONE`, `-`, `#N/A` dianggap kosong |
| Kode toko | `Kode Toko` | dijadikan huruf besar; kode ganda memakai data baris pertama |
| Nama toko | `Nama Toko` | wajib terisi agar toko bisa disubmit |
| SPV | `SPV` | nilai awal isian Nama SPV |
| Region | `Region` | hanya ditampilkan; boleh tidak ada |
| Syarat | kolom **T** | lihat bagian di atas |

Daftar toko disimpan di cache selama `master_cache_ttl`; tombol **Muat ulang data master** membacanya langsung.
Bila tracker tidak bisa dibaca, aplikasi berhenti dengan pesan, tidak memakai data lama.

## Mengganti nama tab, kolom, dan label

Tanpa mengubah kode, cukup di Secrets:

```toml
[app]
output_worksheet = "HASIL_Q1"
master_worksheet_gid = 123456789

[fields]                       # judul kolom di tracker
asm_header = "Area Sales Manager"
store_code_header = "Cust ID"

[output_headers]               # judul kolom di spreadsheet hasil
store_code = "Cust ID"

[labels]                       # label di layar
asm = "Salesman"
```

Bila sebuah `<field>_header` diisi, hanya judul itu yang dicari. Bila tidak diisi, beberapa alias umum juga
dikenali (mis. `Kode ST Toko`, `Nama SPV`).

Mengubah `[output_headers]` pada tab yang sudah berisi data berarti judul di baris 1 juga harus diubah, atau
pakai tab baru.

## Menambah isian baru

Format tab hasil saat ini ditetapkan 6 kolom. Bila kelak ditambah, semuanya di `fields.py`:

```python
INPUT_FIELDS = (
    # ...entri yang sudah ada, lalu:
    InputField("catatan", "Catatan", kind="textarea", max_len=300),
)

OUTPUT_FIELDS = (
    # ...entri yang sudah ada, lalu paling BAWAH:
    OutputColumn("catatan", "Catatan", "input.catatan", 250, "Catatan dari user."),
)
```

Bila tab hasil sudah ada, ketik juga judul `Catatan` di sel sesudah kolom terakhir (mis. `G1`). Bila sel itu
sudah dipakai kolom tambahan Anda, pakai tab baru.

`kind` yang tersedia: `text`, `textarea`, `number`, `select` (butuh `options=(...)`). Kolom master baru
ditambahkan di `MASTER_FIELDS` dan bisa dipakai lewat `source="store.<key>"`.

## Foto dan penyimpanan

Foto wajib untuk setiap submit.

**Kamera langsung** memakai kamera browser (perlu HTTPS dan izin kamera). Di HP kamera depan terbuka dulu; ikon putar kamera
memindahkan ke kamera belakang. Foto dari sini tidak memuat cap lokasi/waktu maupun GPS: bila itu dibutuhkan, jepret
dengan aplikasi GPS camera lalu pakai **Upload file**.

```toml
[storage]
enabled = true
bucket = "isi-nama-bucket"
prefix = "facerinna_war_visibility"
```

- Objek: `<prefix>/<Nama ASM>/<KODE> - <NAMA TOKO> - <YYYYmmdd_HHMMSS>_<id>.jpg`. Selalu objek baru; aplikasi
  tidak punya fungsi hapus atau timpa.
- Format JPG dan PNG, maksimal `max_photo_mb`, disimpan apa adanya (termasuk EXIF bila HP menyertakannya).
- Orang yang perlu membuka foto dari link di spreadsheet butuh **Storage Object Viewer** pada bucket.
- Bila foto sudah tersimpan tetapi baris gagal ditulis, user diberi tahu beserta Submission ID dan diminta submit
  lagi. Aplikasi mengecek dulu apakah baris sebenarnya sudah masuk (dari ID di nama file) sehingga tidak dobel.
  Foto percobaan yang gagal dibiarkan di bucket.

## Deploy ke Streamlit Cloud

1. Commit folder `facerinna_war_visibility/` dan push ke GitHub. Baca **Keamanan** dulu.
2. share.streamlit.io → Create app → pilih repo dan branch, **Main file path**
   `facerinna_war_visibility/app.py`.
3. Advanced settings: Python 3.13, lalu tempel Secrets.
4. Setelah deploy: cek sidebar **Info data** (tab, kolom yang terbaca, jumlah toko eligible), lakukan satu submit
   uji, lalu periksa baris di spreadsheet dan file di bucket.

## Keamanan

- `secrets.toml` dan file `*.json` di-ignore git. Jangan menempel key di kode, issue, atau chat. ID kedua
  spreadsheet juga jangan ditulis di file yang di-commit.
- **Aplikasi tidak punya login.** Siapa pun yang punya link bisa melihat daftar toko eligible dan submit atas
  nama ASM mana pun. Batasi lewat pengaturan sharing app di Streamlit Cloud bila perlu.
- Akun `goog-sc-data-warehouse-803` adalah akun data warehouse. Bila key-nya bocor, dampaknya seluas izin akun
  itu. Lebih aman memakai akun khusus yang hanya di-share ke dua spreadsheet ini dan punya Object Creator pada
  satu bucket.
- Batasi sharing kedua spreadsheet ke orang yang perlu (jangan "Anyone with the link").

## Kuota

Sheets API membatasi permintaan baca per menit per service account (default 60). Satu submit memakai sekitar 5
permintaan baca, jadi kira-kira 10 submit per menit sebelum Google menolak sementara. Bila sering terjadi,
minta kenaikan kuota di Google Cloud Console.

## Troubleshooting

| Pesan / gejala | Penyebab dan perbaikan |
|---|---|
| `... belum dikonfigurasi` | isi `output_sheet_id` / `master_sheet_id` di `[app]` |
| `penyimpanan foto ... belum bisa dipakai` | ikuti pesannya: `[storage] bucket` + `enabled = true`, atau key service account |
| `format TOML salah` | cek tanda kutip; JSON key memakai `'''...'''` |
| `Key service account tidak valid` | `private_key` terpotong; tempel ulang isi file JSON |
| `Credential service account ditolak Google` | key sudah dihapus/diganti; buat key baru |
| `belum di-share ke service account` | share spreadsheet ke email akun (Viewer / Editor) |
| `Layanan Google mengembalikan error (APIError)` | cek Google Sheets API aktif di project; lihat log |
| `Tab dengan gid ... tidak ada` | `master_sheet_id` / `master_worksheet_gid` salah atau tab dihapus |
| `Kolom wajib tidak ditemukan` | samakan judul kolom tracker, atau isi `[fields] <field>_header` |
| `Kolom T tidak ada` / `tidak berisi angka` | struktur tracker berubah atau rumus rusak |
| `Header tab 'INPUT_LOG' tidak sesuai` | kembalikan urutan/judul kolom, atau ganti `output_worksheet` |
| `Upload foto ditolak` | beri Storage Object Creator pada bucket |
| `bucket penyimpanan tidak ditemukan` | nama di `[storage] bucket` salah |
| `Google sedang membatasi jumlah permintaan` | tunggu 1 menit (lihat **Kuota**) |
| Toko tidak muncul | kolom T bukan 0, ASM kosong/`NONE`, atau cache: tekan **Muat ulang data master** |

Detail teknis error hanya ada di log server (Streamlit Cloud: Manage app → Logs).
