import os
import re
import sys
import html
import base64
import calendar
from datetime import date, timedelta, datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.utils import formataddr
from zoneinfo import ZoneInfo

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

# ================= CONFIG =================
TOKEN_PATH = "token.json"          # dibuat sementara saat runtime, hilang setelah job selesai
LAST_SENT_PATH = "last_sent.txt"   # flag anti-duplikat, di-commit balik ke repo

SENDER_EMAIL = "shaltsa.nadyag2g@gmail.com"
SENDER_NAME = "Shaltsa Nadya"
SCOPES = ["https://www.googleapis.com/auth/gmail.send"]

TZ = ZoneInfo("Asia/Jakarta")  # WIB, UTC+7 — sesuaikan ke "Asia/Makassar" (WITA) kalau perlu

BULAN_ID = [
    "Januari", "Februari", "Maret", "April", "Mei", "Juni",
    "Juli", "Agustus", "September", "Oktober", "November", "Desember",
]

# ================= DATA DISTRIBUTOR: (nama, recipient, cc) =================

DISTRIBUTORS = [
    (
        "Firma Agung Ternate",
        "hyan132@gmail.com, oeiyan132@gmail.com, widyamonalisa028@gmail.com, muhnawir@glad2glow.com",
        "leonardodonni@glad2glow.com",
    ),
    (
        "PT Tri Samudra",
        "tual@trisamudra.com, admin@trisamudra.com",
        "chanifaditya@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "CV Setia Tunggal",
        "christin.lengi@setiatunggal.com, Aldy.rambing@gmail.com, Jesica.malonda@setiatunggal.com",
        "ariestacalvin@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "CV FNB Pratama",
        "admin@sintitigroup.com, hellospd@sintitigroup.com",
        "Hellofnb@sintitigroup.com, Irvanangriawan39@gmail.com, kurniawatisamian@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "CV Surya Indo Perkasa - Manokwari",
        "suryaindoperkasa21@gmail.com, admcvsuryaindo25@gmail.com",
        "raynaldisilvanus@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "PT Sentra Sarana Medika",
        "agus.salim@majumakmurgroup.com, brylliant.pirono@majumakmurgroup.com, anissa.haryani@majumakmurgroup.com",
        "ariestacalvin@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "PT Usaha Baru Lestari",
        "hb_ips@yahoo.co.id, finaubl2022@gmail.com, fintka32@gmail.com",
        "kurniawatisamian@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "CV Sinar Sakti Nabire",
        "sinarsakti.nabire@gmail.com",
        "shaltsa.nadya@glad2glow.com, kurniawatisamian@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "CV Sendistar Utama Abadi",
        "sendistarutamaabadi@gmail.com, raynaldisilvanus@glad2glow.com",
        "leonardodonni@glad2glow.com",
    ),
    (
        "PT Kaimano Samalona Jaya",
        "sopian_sainal@kaimanosamalonajaya.com, regieta_ansela@kaimanosamalonajaya.com, melaneodiap@gmail.com",
        "raynaldisilvanus@glad2glow.com, leonardodonni@glad2glow.com",
    ),
    (
        "PT Mitra Makmur Mandiri Sejahtera Kendari & Kolaka",
        "mitramakmurmandiri66@gmail.com, syufriantoanugrah@glad2glow.com, muhammad.yusri@glad2glow.com, mmms.distributor@gmail.com",
        "djody.ramadhan@glad2glow.com",
    ),
    (
        "CV Marketindo - Gorontalo",
        "cvmig_gorontalo@yahoo.com, yuli.baderan@glad2glow.com, dama_dewi@ymail.com",
        "diko.made@glad2glow.com",
    ),
    (
        "CV Sejati Mandiri",
        "sejati.mdr@gmail.com, muchlis@glad2glow.com, rohayanajanuarti.000@gmail.com",
        "djody.ramadhan@glad2glow.com",
    ),
    (
        "PT Alam Sukses Bersama Morowali & Luwuk",
        "tedz_rdm@yahoo.co.id, nining83@gmail.com, kelvin.toumbo@glad2glow.com, adm.spv26@gmail.com",
        "diko.made@glad2glow.com",
    ),
    (
        "CV Mitra Jaya Mandiri Pratama",
        "inimjm@yahoo.co.id, Kelvin.toumbo@glad2glow.com",
        " diko.made@glad2glow.com",
    ),
    (
        "UD Mitra Kencana - Manado",
        "fransiskasetiawati@yahoo.com, daudsteven@skintific.id, yulita.anis@glad2glow.com, maya_taliwongso@yahoo.com",
        "diko.made@glad2glow.com",
    ),
    (
        "PT Koko Pratama",
        "mks_kokopratama@yahoo.co.id, asdar@glad2glow.com, andi.alfian@glad2glow.com",
        "djody.ramadhan@glad2glow.com",
    ),
    (
        "CV Sukses Sehati Selaras - Baubau",
        "s3baubau@gmail.com, muchlis@glad2glow.com, murnisafitri234@gmail.com",
        "djody.ramadhan@glad2glow.com",
    ),
    (
        "PT PRIMA KARSA MITRA NIAGA - POSO",
        "kelvin.toumbo@glad2glow.com, rlpkmn.joni@gmail.com, rlpkmn.marketing@gmail.com",
        "diko.made@glad2glow.com",
    )
]

# ================= VALIDASI & PARSING EMAIL =================
# (dipindah ke atas supaya bisa dipakai saat membangun EMAIL_REMINDER di bawah)

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def is_valid_email(addr: str) -> bool:
    return bool(addr) and bool(EMAIL_RE.match(addr.strip()))


def parse_cc_list(cc_raw: str):
    if not cc_raw:
        return []
    return [item.strip() for item in re.split(r"[,\n;]", cc_raw) if item.strip()]


# ================= EMAIL CLOSING (per distributor, dari CC + tambahan) =================

CLOSING_EXTRA_EMAIL = "erikahening@glad2glow.com, febryakbar@glad2glow.com, rizkymaulhayad@glad2glow.com, h.adijono@glad2glow.com, shaltsa.nadya@glad2glow.com"


def build_email_closing(cc_raw: str, extra_email: str = CLOSING_EXTRA_EMAIL) -> str:
    """Ambil semua email dari CC distributor, tambahkan extra_email (kalau belum ada
    di list-nya), lalu gabungkan jadi satu string dipisah koma. Dipakai untuk mengisi
    placeholder {EMAIL_CLOSING} di body, jadi tiap distributor punya tujuan closing
    yang beda sesuai CC masing-masing."""
    cc_list = parse_cc_list(cc_raw)
    if extra_email and extra_email not in cc_list:
        cc_list.append(extra_email)
    return ", ".join(cc_list)


# ================= TEMPLATE (satu untuk semua distributor) =================

REMINDER_SUBJECT = "REMINDER EMAIL : Laporan Closing Bulanan Periode {periode_bulan_ini} - {distributor}"

REMINDER_BODY = """
Yth. Bapak/Ibu Distributor **{distributor}**,

Melalui email ini, saya ingin mengingatkan bahwa Laporan Closing Periode {periode_bulan_ini} sudah memasuki batas waktu pengiriman. Mohon laporan dapat diupdate/dikirimkan **paling lambat tanggal 1 **{periode}** pukul 10:00 WIB.**

Adapun data yang perlu dikirimkan pada saat Closing:
1. ST Raw Data Penjualan
2. ST Data Template DMS Export & Import
3. Data Stock Closing Akhir Bulan

Harap diikirimkan ke email {EMAIL_CLOSING}

*Jika ada keterlambatan pengiriman, mohon hubungi saya via email/whatsapp*
**Note: Mohon bantuannya untuk tidak melakukan import data DMS lagi setelah data di-upload dan list NOO sudah dibuat di akhir bulan. Data penjualan baru boleh di-upload kembali setelah ada pengumuman dari saya.**
Atas perhatian dan kerjasamanya, saya ucapkan terima kasih.
"""

EMAIL_REMINDER = [
    {
        "distributor": name,
        "recipient": recipient,
        "cc": cc,
        "subject": REMINDER_SUBJECT.replace("{distributor}", name),
        "body": REMINDER_BODY.replace("{distributor}", name),
        "email_closing": build_email_closing(cc),
    }
    for name, recipient, cc in DISTRIBUTORS
]

# ================= LOGIKA TANGGAL TRIGGER =================


def get_trigger_date(today: date) -> date:
    """3 hari sebelum tanggal terakhir bulan berjalan; kalau jatuh hari Minggu,
    digeser ke hari Senin berikutnya."""
    last_day = calendar.monthrange(today.year, today.month)[1]
    trigger = date(today.year, today.month, last_day) - timedelta(days=3)
    if trigger.weekday() == 6:  # Senin=0 ... Minggu=6
        trigger += timedelta(days=1)
    return trigger


def should_send_today(today: date) -> bool:
    return today == get_trigger_date(today)


def already_sent_today(today: date) -> bool:
    if not os.path.exists(LAST_SENT_PATH):
        return False
    with open(LAST_SENT_PATH) as f:
        return f.read().strip() == today.isoformat()


def mark_sent(today: date):
    with open(LAST_SENT_PATH, "w") as f:
        f.write(today.isoformat())


def get_periode_label(d: date) -> str:
    """Bulan SEBELUM bulan d, misal d=Oktober -> 'September 2026'."""
    year, month = d.year, d.month - 1
    if month == 0:
        month = 12
        year -= 1
    return f"{BULAN_ID[month - 1]} {year}"


# Pergantian referensi periode: email dikirim menjelang akhir bulan (tanggal trigger ~25-29) -> periode = bulan berjalan,
# deadline = tanggal 1 bulan depan. Kalau tanggal hari ini sudah masuk BULAN BARU (tanggal <= BATAS_HARI_BULAN_BARU, mis. kirim
# manual / tes / jadwal telat di awal bulan), periode = bulan LALU dan deadline = tanggal 1 bulan ini.
BATAS_HARI_BULAN_BARU = 15


def sudah_ganti_bulan(today: date) -> bool:
    return today.day <= BATAS_HARI_BULAN_BARU


def _label_bulan(year: int, month: int) -> str:
    year += (month - 1) // 12
    month = (month - 1) % 12 + 1
    return f"{BULAN_ID[month - 1]} {year}"


def current_periode(today: date) -> str:
    """Label DEADLINE (bulan tempat tanggal 1 jatuh): bulan depan normalnya; bulan ini kalau sudah ganti bulan."""
    if sudah_ganti_bulan(today):
        return _label_bulan(today.year, today.month)
    return _label_bulan(today.year, today.month + 1)


# ================= FORMAT EMAIL =================

FORMAT_PATTERN = re.compile(r"\[([^\]]+)\]\((https?://[^\s\)]+)\)|\*\*(.+?)\*\*")

SIGNATURE_HTML = (
    '<br><br>'
    '<span style="color:#7f1d1d;">Best Regards,</span><br>'
    '<span style="color:#7f1d1d; font-family:Impact, sans-serif; font-size:20px;">Shaltsa Nadya</span><br>'
    '<span style="color:#091540 ;font-style: italic; text-decoration:underline ;">Regional Sales Analyst Glad2Glow</span><br>'
    '<span style="color:#2F39A9;">Email: '
    '<a href="mailto:shaltsa.nadya@glad2glow.com" style="color:#2F39A9; text-decoration:underline;">'
    'shaltsa.nadya@glad2glow.com</a></span>'
)


def apply_periode_plain(text: str, periode: str, periode_ini: str = None) -> str:
    text = text.replace("{periode}", periode)
    if periode_ini is not None:
        text = text.replace("{periode_bulan_ini}", periode_ini)
    return text


def apply_periode_bold(text: str, periode: str, periode_ini: str = None) -> str:
    text = text.replace("{periode}", f"**{periode}**")
    if periode_ini is not None:
        text = text.replace("{periode_bulan_ini}", f"**{periode_ini}**")
    return text


def apply_email_closing(text: str, email_closing: str) -> str:
    return text.replace("{EMAIL_CLOSING}", email_closing)


def format_text(text: str) -> str:
    parts, last = [], 0
    for m in FORMAT_PATTERN.finditer(text):
        parts.append(html.escape(text[last:m.start()]))
        if m.group(1) is not None:
            label = html.escape(m.group(1))
            url = html.escape(m.group(2), quote=True)
            parts.append(f'<a href="{url}" style="color:#1a73e8; text-decoration:underline;">{label}</a>')
        elif m.group(3) is not None:
            parts.append(f'<strong>{html.escape(m.group(3))}</strong>')
        else:
            parts.append(f'<i>{html.escape(m.group(4))}</i>')
        last = m.end()
    parts.append(html.escape(text[last:]))
    return "".join(parts)


def body_to_html(body_text: str) -> str:
    text_html = format_text(body_text).replace("\n", "<br>")
    return (
        '<div style="font-family: Tahoma, sans-serif; font-size:14px; '
        'color:#222; line-height:1.5;">' + text_html + SIGNATURE_HTML + "</div>"
    )


# ================= GMAIL API =================


def get_credentials() -> Credentials:
    token_b64 = os.environ.get("GMAIL_TOKEN")
    if not token_b64:
        raise RuntimeError("Secret GMAIL_TOKEN tidak ditemukan di environment.")

    with open(TOKEN_PATH, "w") as f:
        f.write(base64.b64decode(token_b64).decode())

    creds = Credentials.from_authorized_user_file(TOKEN_PATH, SCOPES)

    if not creds.valid:
        if creds.expired and creds.refresh_token:
            creds.refresh(Request())
            with open(TOKEN_PATH, "w") as f:
                f.write(creds.to_json())
        else:
            raise RuntimeError(
                "Token Gmail tidak valid & tidak punya refresh_token. "
                "Perlu login ulang manual di lokal lalu update secret GMAIL_TOKEN."
            )
    return creds

def periode_bulan_ini(today: date) -> str:
    """Label PERIODE closing yang dilaporkan: bulan berjalan normalnya (menjelang akhir bulan);
    bulan LALU kalau tanggal hari ini sudah masuk bulan baru."""
    if sudah_ganti_bulan(today):
        return get_periode_label(today)           # bulan sebelum bulan ini
    return _label_bulan(today.year, today.month)


def build_message(recipient, cc_list, subject, html_body):
    msg = MIMEMultipart("alternative")
    msg["From"] = formataddr((SENDER_NAME, SENDER_EMAIL)) if SENDER_NAME else SENDER_EMAIL
    msg["To"] = recipient
    if cc_list:
        msg["Cc"] = ", ".join(cc_list)
    msg["Subject"] = subject
    msg.attach(MIMEText(html_body, "html", "utf-8"))
    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode()
    return {"raw": raw}


def send_all(service, email_configs, periode, periode_ini, test_email=None):
    failures = []
    for idx, cfg in enumerate(email_configs):
        label = f"Email {idx + 1} ({cfg.get('distributor', '?')})"
        if test_email:   # mode test: semua email hanya ke test_email, tanpa CC, ke distributor TIDAK dikirim
            cfg = {**cfg, "recipient": test_email, "cc": "", "subject": "[TEST] " + cfg["subject"]}

        recipient_list = parse_cc_list(cfg["recipient"])
        invalid_to = [r for r in recipient_list if not is_valid_email(r)]
        if not recipient_list or invalid_to:
            failures.append(f"{label}: recipient tidak valid -> {', '.join(invalid_to) or 'kosong'}")
            continue

        cc_list = parse_cc_list(cfg["cc"])
        invalid_cc = [c for c in cc_list if not is_valid_email(c)]
        if invalid_cc:
            failures.append(f"{label}: CC tidak valid -> {', '.join(invalid_cc)}")
            continue

        subject = apply_periode_plain(cfg["subject"], periode, periode_ini)
        body_with_periode = apply_periode_bold(cfg["body"], periode, periode_ini)
        body_with_email = apply_email_closing(body_with_periode, cfg["email_closing"])
        html_body = body_to_html(body_with_email)
        recipient_str = ", ".join(recipient_list)

        try:
            message = build_message(recipient_str, cc_list, subject, html_body)
            service.users().messages().send(userId="me", body=message).execute()
            print(f"✅ {label}: terkirim ke {recipient_str}")
        except HttpError as api_err:
            failures.append(f"{label}: gagal (Gmail API) - {api_err}")
        except Exception as send_err:
            failures.append(f"{label}: gagal - {send_err}")

    return failures

# ================= MAIN =================


def main():
    try:   # console Windows (cp1252) gagal mencetak emoji; jangan sampai print memicu "gagal" padahal email terkirim
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    today = datetime.now(TZ).date()
    force = os.environ.get("FORCE_SEND", "false").strip().lower() == "true"
    trigger = get_trigger_date(today)

    if not force:
        if not should_send_today(today):
            print(f"Hari ini {today} bukan tanggal trigger ({trigger}). Tidak mengirim.")
            return
        if already_sent_today(today):
            print(f"Sudah pernah kirim untuk tanggal {today} (anti-duplikat). Tidak mengirim.")
            return
    else:
        print(f"FORCE_SEND aktif — lewati pengecekan tanggal trigger ({trigger}) & anti-duplikat.")

    periode = current_periode(today)
    periode_ini = periode_bulan_ini(today)
    print(f"Mengirim reminder closing untuk periode: {periode_ini} (deadline {periode}) — {len(EMAIL_REMINDER)} distributor")

    creds = get_credentials()
    service = build("gmail", "v1", credentials=creds)
    test_email = os.environ.get("TEST_EMAIL", "").strip() or None
    if test_email:
        print(f"MODE TEST — semua email hanya dikirim ke {test_email}")
    failures = send_all(service, EMAIL_REMINDER, periode, periode_ini, test_email)

    if not test_email:
        mark_sent(today)

    if failures:
        print(f"\n{len(failures)} email gagal terkirim:")
        for f_ in failures:
            print(" -", f_)
        sys.exit(1)

    print("Semua email berhasil terkirim.")


if __name__ == "__main__":
    main()