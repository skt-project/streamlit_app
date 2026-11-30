"""Chat feedback: BD Support membalas feedback user; balasan tampil di popup Welcome saat user login.
Riwayat chat disimpan di Supabase, tabel `feedback_chat` (SQL setup ada di SQL_SETUP)."""
import datetime
import html as _h
import time

import pandas as pd
import requests
import streamlit as st

import shared as _shared

TABLE_CHAT = "feedback_chat"        # tabel BARU di Supabase (bukan kolom baru di tabel feedback)
PERAN_BALAS = ("BD SUPPORT", "BD_SUPPORT")

SQL_SETUP = """create table if not exists feedback_chat (
  id bigint generated always as identity primary key,
  feedback_id bigint not null,
  user_kode text not null,
  sender text not null check (sender in ('bd','user')),
  sender_name text,
  message text not null,
  read_by_user boolean not null default false,
  read_by_bd boolean not null default false,
  created_at timestamptz not null default now()
);
create index if not exists feedback_chat_fid on feedback_chat(feedback_id);
create index if not exists feedback_chat_user on feedback_chat(user_kode);
alter table feedback_chat add column if not exists read_by_bd boolean not null default false;
alter table feedback_chat disable row level security;"""


def _hdr():
    return {**_shared._SB_HEADERS, "Prefer": ""}


def _url():
    return f"{_shared.SUPABASE_URL}/rest/v1/{TABLE_CHAT}"


def _err(e) -> str:
    try:
        return f"{e} {e.response.text[:200]}"
    except Exception:
        return str(e)


@_shared.swr_cache(ttl=20, salin=False)   # list bersama (bukan salinan) -> kirim() bisa menambah pesan langsung; refresh di latar belakang
def _semua() -> list:
    r = requests.get(_url(), headers=_hdr(), timeout=15,
                     params={"select": "*", "order": "created_at.asc", "limit": 5000})
    r.raise_for_status()
    out = r.json()
    for m in out:
        m["feedback_id"] = str(m["feedback_id"])
    return out


def ambil_thread(fid) -> list:
    return [m for m in _semua() if m["feedback_id"] == str(fid)]


def hitung_balasan() -> dict:
    """{feedback_id(str): jumlah pesan}; kosong kalau tabel belum dibuat."""
    try:
        out = {}
        for m in _semua():
            out[m["feedback_id"]] = out.get(m["feedback_id"], 0) + 1
        return out
    except Exception:
        return {}


def kirim(fid, user_kode: str, sender: str, nama: str, pesan: str) -> str:
    """-> '' kalau sukses, selain itu pesan error."""
    pesan = (pesan or "").strip()
    if not pesan:
        return "Message is empty."
    try:
        r = requests.post(_url(), headers={**_shared._SB_HEADERS, "Prefer": "return=representation"}, timeout=15, json={
            "feedback_id": int(fid), "user_kode": user_kode, "sender": sender, "sender_name": nama,
            "message": pesan, "read_by_user": sender == "user"})
        r.raise_for_status()
        try:
            baru_id = r.json()[0]["id"]
        except Exception:
            baru_id = None
    except Exception as e:
        return _err(e)
    try:                                   # tampilkan langsung: tambahkan ke cache, tidak perlu ambil ulang seluruh tabel
        _semua().append({"id": baru_id, "feedback_id": str(fid), "user_kode": user_kode, "sender": sender,
                         "sender_name": nama, "message": pesan, "read_by_user": sender == "user",
                         "created_at": datetime.datetime.now(datetime.timezone.utc).isoformat()})
    except Exception:
        _semua.clear()
    return ""


def hapus_pesan(ids: list, user_kode: str = "") -> str:
    """Hapus pesan (daftar id) atau, kalau ids kosong dan user_kode diisi, SELURUH chat user itu. -> '' kalau sukses."""
    if not ids and not user_kode:
        return "Nothing to delete."
    params = {"id": f"in.({','.join(str(i) for i in ids)})"} if ids else {"user_kode": f"eq.{user_kode}"}
    try:
        r = requests.delete(_url(), headers={**_hdr(), "Prefer": "return=representation"}, params=params, timeout=15)
        r.raise_for_status()
        hasil = r.json()
        if not hasil:
            return "0 rows deleted (the table may have a DELETE policy / RLS restriction)."
        gone = {str(x["id"]) for x in hasil}
    except Exception as e:
        return _err(e)
    try:                                   # buang dari cache bersama supaya langsung hilang di layar
        data = _semua()
        data[:] = [m for m in data if str(m.get("id")) not in gone]
    except Exception:
        _semua.clear()
    return ""


def _waktu(ts) -> str:
    try:
        w = pd.to_datetime(ts, utc=True).tz_convert(_shared.ZONA_WAKTU)
        return f"{w.strftime('%b')} {w.day} • {w.strftime('%H:%M')}"
    except Exception:
        return ""


CHAT_CSS = """<style>
.cf-wrap{display:flex;flex-direction:column;gap:6px;padding:10px 4px;font-family:inherit}
.cf-row{display:flex;flex-direction:column;max-width:84%}
.cf-row.in{align-self:flex-start;align-items:flex-start}
.cf-row.out{align-self:flex-end;align-items:flex-end}
.cf-who{font-size:10.5px;font-weight:700;color:#8a7a6d;margin:0 8px 2px}
.cf-b{padding:10px 14px;font-size:13.5px;line-height:1.45;word-break:break-word;white-space:pre-wrap;text-align:left}
.cf-row.in .cf-b{background:#eeeefa;color:#2b2540;border-radius:18px 18px 18px 5px}
.cf-row.out .cf-b{background:linear-gradient(135deg,#ff4f8b,#e8202a);color:#fff;border-radius:18px 18px 5px 18px;
  box-shadow:0 6px 14px rgba(232,32,42,.20)}
.cf-t{font-size:10px;color:#a79bb0;margin:2px 8px 0}
.cf-new{display:inline-block;font-size:9.5px;font-weight:800;background:#16a34a;color:#fff;border-radius:99px;padding:1px 7px;margin-left:6px}
.cf-empty{text-align:center;color:#a79bb0;font-size:13px;padding:22px 0}
.cf-ref{margin:2px 0 4px;padding:8px 12px;background:#faf8fc;border-left:3px solid #ff4f8b;border-radius:0 10px 10px 0;font-size:12.5px;color:#4a4458}
.cf-ref b{color:#2b2540}
.cf-card{border:1px solid #f1e6ee;border-radius:18px;background:#fff;padding:12px 12px 6px;margin-bottom:10px;
  box-shadow:0 6px 18px rgba(74,52,38,.06)}
.cf-card.new{border:1.5px solid #ff4f8b;background:linear-gradient(180deg,#fff5f9,#fff);animation:cfGlow 1.8s ease-in-out infinite}
@keyframes cfGlow{0%,100%{box-shadow:0 0 0 0 rgba(255,79,139,.35)}50%{box-shadow:0 0 0 7px rgba(255,79,139,0)}}
.cf-row.in.hl .cf-b{background:#ffe3ec;border:1px solid #ff9db9;color:#5a1030;font-weight:600}
.cf-banner{display:flex;align-items:center;gap:8px;background:#e8202a;color:#fff;border-radius:14px;padding:8px 14px;
  font-size:13px;font-weight:700;margin:4px 0 10px;box-shadow:0 8px 18px rgba(232,32,42,.25)}
.cf-hd{display:flex;align-items:center;gap:8px;font-size:12px;font-weight:800;color:#3b2a1e;margin-bottom:6px}
.cf-hd svg{flex:none}
.cf-title{font-size:15px;font-weight:800;color:#3b2a1e;margin:6px 0 8px;text-align:left}
.cf-title span{font-weight:600;color:#8a7a6d;font-size:12px}
</style>"""


def bubbles_html(msgs: list, viewer: str) -> str:
    """viewer 'bd' = BD Support melihat (pesannya sendiri di kanan); 'user' = user melihat (pesan user di kanan)."""
    if not msgs:
        return '<div class="cf-empty">No messages yet. Start the conversation below.</div>'
    out = ['<div class="cf-wrap">']
    for m in msgs:
        sisi = "out" if m.get("sender") == viewer else "in"
        nama = m.get("sender_name") or ("BD Support" if m.get("sender") == "bd" else m.get("user_kode") or "")
        belum = viewer == "user" and m.get("sender") == "bd" and not m.get("read_by_user")
        baru = ' <span class="cf-new">NEW</span>' if belum else ""
        out.append(f'<div class="cf-row {sisi}{" hl" if belum else ""}"><div class="cf-who">{_h.escape(str(nama))}{baru}</div>'
                   f'<div class="cf-b">{_h.escape(str(m.get("message") or ""))}</div>'
                   f'<div class="cf-t">{_waktu(m.get("created_at"))}</div></div>')
    out.append("</div>")
    return "".join(out)


# ───────────────────────────── sisi BD Support ─────────────────────────────
@st.dialog("Reply to feedback", width="medium")
def dialog_chat_bd(fid, user_kode: str, ringkas: str, rating: int):
    ss = st.session_state
    st.markdown(CHAT_CSS, unsafe_allow_html=True)
    st.markdown(f'<div class="cf-title">{_h.escape(user_kode)} <span>· {"★" * int(rating or 0)}</span></div>'
                f'<div class="cf-ref"><b>Feedback:</b> {_h.escape(ringkas or "(no comment)")}</div>', unsafe_allow_html=True)
    try:
        msgs = ambil_thread(fid)
    except Exception as e:
        st.error("Chat table is not ready. Run this SQL once in Supabase (SQL Editor), then try again.")
        st.code(SQL_SETUP, language="sql")
        st.caption(_err(e)[:200])
        return
    st.markdown(bubbles_html(msgs, "bd"), unsafe_allow_html=True)
    with st.form(f"cf_form_{fid}", clear_on_submit=True, border=False):
        teks = st.text_area("Reply", placeholder="Write a reply to this user…", height=90, label_visibility="collapsed")
        if st.form_submit_button("Send reply  ➤", type="primary", width="stretch"):
            e = kirim(fid, user_kode, "bd", "BD Support", teks)
            if e:
                st.error(f"Failed to send: {e}")
            else:
                st.rerun(scope="fragment")


@st.cache_data(ttl=20, show_spinner=False)
def _semua_feedback() -> list:
    r = requests.get(f"{_shared.SUPABASE_URL}/rest/v1/feedback", headers=_hdr(), timeout=15,
                     params={"select": "id,user,rating,keterangan,other_feedback,created_at",
                             "order": "created_at.asc", "limit": 5000})
    r.raise_for_status()
    return r.json()


def _ts(m):
    """Waktu pesan sebagai Timestamp UTC (bandingkan waktu sebenarnya, bukan teks: Supabase bisa memberi offset +07:00,
    sedangkan pesan yang baru dikirim memakai +00:00)."""
    try:
        return pd.to_datetime(m.get("created_at"), utc=True)
    except Exception:
        return pd.Timestamp.min.tz_localize("UTC")


def _percakapan() -> dict:
    """{user_kode: {'msgs': [...urut waktu...], 'fid': feedback_id terbaru}} — hanya pesan chat, digabung per user."""
    out = {}
    for m in _semua():
        c = out.setdefault(str(m["user_kode"]).strip(), {"msgs": [], "fid": m["feedback_id"]})
        c["msgs"].append(m)
        c["fid"] = m["feedback_id"]
    for c in out.values():
        c["msgs"].sort(key=_ts)
    return out


INBOX_CSS = """<style>
/* daftar kiri: baris HTML + tombol Streamlit transparan di atasnya (klik) */
[class*="st-key-ib_u_"]{position:relative;border-bottom:1px solid #f1f2f4;border-radius:0;transition:background .12s}
[class*="st-key-ib_u_"] > div{gap:0 !important}
[class*="st-key-ib_u_"] [data-testid="stElementContainer"]{margin:0 !important}
[class*="st-key-ib_u_"] [data-testid="stElementContainer"]:has(button){position:absolute !important;inset:0;z-index:3;width:100% !important;height:100% !important}
[class*="st-key-ib_u_"] .stButton,[class*="st-key-ib_u_"] .stButton > button{width:100% !important;height:100% !important;min-height:0 !important;
  opacity:0 !important;cursor:pointer;padding:0 !important}
[class*="st-key-ib_u_"]:hover{background:#f7f8fa}
[class*="st-key-ib_u_sel_"]{background:#f1f2f5}
[class*="st-key-ib_u_new_"]{background:#f3fcf6}
.ib-row{display:flex;align-items:center;gap:12px;padding:12px 16px}
.ib-av{flex:none;width:44px;height:44px;border-radius:50%;color:#fff;font-weight:800;font-size:14px;display:flex;align-items:center;justify-content:center}
.ib-mid{flex:1;min-width:0}
.ib-top{display:flex;justify-content:space-between;align-items:baseline;gap:8px}
.ib-nm{font-size:14.5px;font-weight:700;color:#1f2430;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.ib-tm{flex:none;font-size:11.5px;color:#12b76a;font-weight:600}
.ib-ds{font-size:11.5px;color:#7b8190;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;margin-top:1px}
.ib-pv{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-top:2px}
.ib-pt{font-size:12.5px;color:#7b8190;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.ib-new .ib-pt{color:#1f2430;font-weight:700}
.ib-dot{flex:none;width:10px;height:10px;border-radius:50%;background:#12b76a}
/* kanan: header, bubble, input */
.wa-head{display:flex;align-items:center;gap:12px;padding:6px 4px 12px;border-bottom:1px solid #f1f2f4;margin-bottom:6px}
.wa-nm{font-size:16px;font-weight:700;color:#1f2430}
.wa-sub{font-size:12px;color:#7b8190}
.wb{display:flex;flex-direction:column;gap:10px;padding:10px 4px;min-height:340px;justify-content:flex-end}
.wb-day{display:flex;align-items:center;gap:12px;color:#1f2430;font-size:12px;font-weight:700;margin:6px 0}
.wb-day:before,.wb-day:after{content:"";flex:1;border-top:1px solid #eceef1}
.wb-row{display:flex;gap:8px;max-width:80%}
.wb-row.in{align-self:flex-start}
.wb-row.out{align-self:flex-end;flex-direction:row-reverse}
.wb-row .ib-av{width:30px;height:30px;font-size:11px;margin-top:2px}
.wb-col{display:flex;flex-direction:column;min-width:0}
.wb-row.out .wb-col{align-items:flex-end}
.wb-b{padding:9px 14px;font-size:13.5px;line-height:1.45;color:#1f2430;word-break:break-word;white-space:pre-wrap;text-align:left}
.wb-row.in .wb-b{background:#fde4e6;border-radius:14px 14px 14px 4px}
.wb-row.out .wb-b{background:#ece9fd;border-radius:14px 14px 4px 14px}
.wb-t{font-size:10.5px;color:#9aa0ad;margin:3px 4px 0}
[class*="st-key-ib_form_"] [data-testid="stTextInput"] input{background:#f3f4f6;border:0;border-radius:999px;padding:12px 18px;height:46px}
[class*="st-key-ib_form_"] [data-testid="stTextInput"] > div,[class*="st-key-ib_form_"] [data-baseweb="input"],[class*="st-key-ib_form_"] [data-baseweb="base-input"]{
  border-radius:999px !important;background:#f3f4f6 !important;border:0 !important}
html body [class*="st-key-ib_form_"] button{width:46px !important;height:46px !important;min-height:46px !important;border-radius:50% !important;
  padding:0 !important;background:#12b76a !important;border:0 !important;box-shadow:none !important}
html body [class*="st-key-ib_form_"] button p{color:#fff !important;font-size:16px !important}
</style>"""


_AV_WARNA = ("#f59e0b", "#ec4899", "#8b5cf6", "#0ea5e9", "#10b981", "#ef4444", "#6366f1", "#14b8a6")


def _avatar(u: str) -> str:
    w = _AV_WARNA[sum(map(ord, u)) % len(_AV_WARNA)]
    ini = u[-3:] if u[-3:].isdigit() else u[:2].upper()
    return f'<div class="ib-av" style="background:{w}">{_h.escape(ini)}</div>'


def _dt(ts):
    try:
        return pd.to_datetime(ts, utc=True).tz_convert(_shared.ZONA_WAKTU)
    except Exception:
        return None


def _waktu_pendek(ts) -> str:
    w = _dt(ts)
    if w is None:
        return ""
    return w.strftime("%H:%M") if w.date() == pd.Timestamp.now(tz=_shared.ZONA_WAKTU).date() else w.strftime("%d/%m/%y")


def bubbles_wa(msgs: list, u: str) -> str:
    """Bubble ala chat modern untuk BD Support: pesan BD di kanan (ungu), pesan user di kiri (pink) + pemisah tanggal."""
    out, hari = ['<div class="wb">'], None
    for m in msgs:
        w = _dt(m.get("created_at"))
        if w is not None and w.date() != hari:
            hari = w.date()
            out.append(f'<div class="wb-day">{w.day} {w.strftime("%b %Y")}</div>')
        masuk = m.get("sender") != "bd"
        av = _avatar(u) if masuk else ""
        out.append(f'<div class="wb-row {"in" if masuk else "out"}">{av}<div class="wb-col">'
                   f'<div class="wb-b">{_h.escape(str(m.get("message") or ""))}</div>'
                   f'<div class="wb-t">{w.strftime("%H:%M") if w is not None else ""}</div></div></div>')
    out.append("</div>")
    return "".join(out)


def _distri(kode: str) -> str:
    """Nama distributor dari kode user (mis. dst036) lewat sheet Distributor Mapping; RSA / tidak dikenal -> ''."""
    try:
        return _shared.muat_distri_code_map().get(str(kode).strip().upper(), {}).get("distributor", "")
    except Exception:
        return ""


def _rerun(di_dialog: bool):
    st.rerun(scope="fragment") if di_dialog else st.rerun()


def render_inbox_bd(di_dialog: bool = False):
    """Tampilan ala Telegram untuk BD Support: daftar semua user di kiri, percakapan lengkap di kanan."""
    ss = st.session_state
    st.html(CHAT_CSS + INBOX_CSS)
    try:
        konv = _percakapan()
    except Exception as e:
        st.error("Chat data could not be loaded. If the chat table is missing, run this SQL once in Supabase.")
        st.code(SQL_SETUP, language="sql")
        st.caption(_err(e)[:200])
        return
    if not konv:
        st.info("No chats yet. Reply to a feedback to start one.")
        return
    urut = sorted(konv, key=lambda u: _ts(konv[u]["msgs"][-1]), reverse=True)
    kiri, kanan = st.columns([1, 2], gap="medium")
    with kiri:
        cari = st.text_input("Search user", key="ib_cari", placeholder="Search user…", label_visibility="collapsed")
        if st.button(":material/refresh: Refresh", key="ib_refresh", width="stretch"):
            _semua.clear(); _semua_feedback.clear(); _rerun(di_dialog)
        urut = [u for u in urut if cari.lower() in f"{u} {_distri(u)}".lower()] if cari else urut
        if ss.get("ib_pilih") not in konv and urut:
            ss["ib_pilih"] = urut[0]
        if ss.get("ib_pilih") in konv:                      # chat yang sedang terbuka = sudah dibaca -> badge angka hilang
            _tandai_dibuka_bd(ss["ib_pilih"], konv[ss["ib_pilih"]]["msgs"])
            _sembunyikan_badge("ib_kanan")
        with st.container(height=520, border=False):
            for u in urut:
                last = konv[u]["msgs"][-1]
                pre = str(last.get("message") or "").replace("\n", " ")
                baru = _belum_dibuka(u, last)
                pilih = u == ss.get("ib_pilih")
                with st.container(key=f"ib_u_{'sel_' if pilih else 'new_' if baru else ''}{u}"):
                    st.markdown(
                        f'<div class="ib-row{" ib-new" if baru else ""}">{_avatar(u)}<div class="ib-mid">'
                        f'<div class="ib-top"><div class="ib-nm">{_h.escape(u)}</div><div class="ib-tm">{_waktu_pendek(last.get("created_at"))}</div></div>'
                        f'<div class="ib-ds">{_h.escape(_distri(u) or "-")}</div>'
                        f'<div class="ib-pv"><div class="ib-pt">{"" if baru else "You: "}{_h.escape(pre)}</div>'
                        f'{"<div class=ib-dot></div>" if baru else ""}</div></div></div>', unsafe_allow_html=True)
                    if st.button("open", key=f"ib_b_{u}"):
                        ss["ib_pilih"] = u
                        _rerun(di_dialog)
    with kanan:
        u = ss.get("ib_pilih")
        if u not in konv:
            st.caption("Select a user on the left.")
            return
        c = konv[u]
        st.markdown(f'<div class="wa-head">{_avatar(u)}<div>'
                    f'<div class="wa-nm">{_h.escape(u)}</div><div class="wa-sub">{_h.escape(_distri(u) or "-")} · {len(c["msgs"])} messages</div></div></div>',
                    unsafe_allow_html=True)
        with st.popover(":material/delete: Delete", width="content"):
            opsi = {f"{_waktu_pendek(m.get('created_at'))} · {'BD' if m.get('sender') == 'bd' else 'User'}: "
                    f"{str(m.get('message') or '')[:40]}": m["id"] for m in c["msgs"] if m.get("id") is not None}
            if opsi:
                pil = st.multiselect("Delete selected messages", list(opsi), key=f"ib_del_pilih_{u}")
                if st.button("Delete selected", key=f"ib_del_psn_{u}", disabled=not pil, width="stretch"):
                    e = hapus_pesan([opsi[x] for x in pil])
                    if e:
                        st.error(f"Failed to delete: {e}")
                    else:
                        ss.pop(f"ib_del_pilih_{u}", None)
                        _rerun(di_dialog)
            st.divider()
            yakin = st.checkbox("Delete the whole chat with this user", key=f"ib_del_yakin_{u}")
            if st.button("Delete whole chat", type="primary", key=f"ib_del_all_{u}", disabled=not yakin, width="stretch"):
                e = hapus_pesan([], u)
                if e:
                    st.error(f"Failed to delete: {e}")
                else:
                    ss.pop("ib_pilih", None)
                    _rerun(di_dialog)
        with st.container(height=410, border=False, key="ib_msgs"):
            st.markdown(bubbles_wa(c["msgs"], u), unsafe_allow_html=True)
            # selalu turun ke pesan terakhir (saat buka chat, ganti user, atau setelah kirim)
            st.components.v1.html("""<script>
/*TOKEN*/
(function(){
  var D = window.parent.document, n = 0;
  function turun(){
    var root = D.querySelector('.st-key-ib_msgs'); if (!root) return;
    [root].concat(Array.from(root.querySelectorAll('div'))).forEach(function(el){
      if (el.scrollHeight > el.clientHeight + 4) el.scrollTop = el.scrollHeight; });
    if (++n < 8) setTimeout(turun, 80);
  }
  turun();
})();
</script>""".replace("TOKEN", f"{u}-{len(c['msgs'])}-{time.time()}"), height=0)   # isi beda tiap render -> skrip selalu jalan ulang
        if not c["fid"]:
            return
        with st.form(f"ib_form_{u}", clear_on_submit=True, border=False):
            k1, k2 = st.columns([12, 1], vertical_alignment="center", gap="small")
            teks = k1.text_input("Reply", placeholder="Type a message", label_visibility="collapsed")
            if k2.form_submit_button("➤"):
                e = kirim(c["fid"], u, "bd", "BD Support", teks)
                if e:
                    st.error(f"Failed to send: {e}")
                else:
                    _rerun(di_dialog)


_MEMO_BARU = {}


def _id_pesan(m) -> str:
    return str(m.get("id") or m.get("created_at"))


def _belum_dibuka(u: str, last: dict) -> bool:
    """Pesan terakhir dari user DAN belum dibuka BD Support (di sesi ini, atau kolom read_by_bd di database)."""
    if last.get("sender") != "user":
        return False
    return not last.get("read_by_bd") and st.session_state.get("_bd_seen", {}).get(u) != _id_pesan(last)


def _tandai_dibuka_bd(u: str, msgs: list):
    """Chat user `u` dibuka -> badge angka hilang. Disimpan di sesi + (kalau kolom read_by_bd ada) di database."""
    ss = st.session_state
    last = msgs[-1] if msgs else None
    if not last or not _belum_dibuka(u, last):
        return
    ss.setdefault("_bd_seen", {})[u] = _id_pesan(last)
    try:
        requests.patch(_url(), headers=_hdr(), timeout=10, params={"user_kode": f"eq.{u}", "sender": "eq.user"},
                       json={"read_by_bd": True})
        for m in msgs:
            if m.get("sender") == "user":
                m["read_by_bd"] = True
    except Exception:
        pass


def _sembunyikan_badge(kunci: str):
    """Sembunyikan badge angka tombol (container ber-key `kunci`) seketika, tanpa menunggu rerun (menutup dialog tidak rerun)."""
    st.components.v1.html("""<script>
(function(){ try {
  window.parent.document.querySelectorAll('.st-key-KUNCI .chat-badge').forEach(function(e){ e.style.display='none'; });
} catch(e){} })();
</script>""".replace("KUNCI", kunci), height=0)


def jumlah_chat_baru() -> int:
    """Jumlah user yang pesan terakhirnya dari user dan BELUM dibuka BD Support. Error -> 0.
    Hasil di-memo per isi list chat (dipanggil di setiap rerun halaman; jangan hitung ulang ribuan pesan terus)."""
    try:
        data = _semua()
        seen = tuple(sorted(st.session_state.get("_bd_seen", {}).items()))
        kunci = (id(data), len(data), seen)
        if _MEMO_BARU.get("k") != kunci:
            _MEMO_BARU["k"] = kunci
            _MEMO_BARU["v"] = sum(1 for u, c in _percakapan().items() if c["msgs"] and _belum_dibuka(u, c["msgs"][-1]))
        return _MEMO_BARU["v"]
    except Exception:
        return 0


@st.dialog("Chats", width="large")
def dialog_inbox_bd():
    render_inbox_bd(di_dialog=True)


# ───────────────────────────── sisi User (Welcome) ─────────────────────────────
def _kode_user(user: dict) -> list:
    ss = st.session_state
    kode = [str(user.get("username") or "").strip()]
    if ss.get("fb_nama_rsa"):
        kode.append(ss["fb_nama_rsa"])
    return [k for k in kode if k]


def muat_inbox(user: dict) -> list:
    """Thread feedback milik user yang sudah dibalas BD Support -> [{fb, msgs}], terbaru dulu. Gagal/kosong -> []."""
    kode = _kode_user(user)
    if not kode:
        return []
    try:
        pakai = {k.upper() for k in kode}
        chat = [m for m in _semua() if m["user_kode"].upper() in pakai]
        fids = sorted({m["feedback_id"] for m in chat if m["sender"] == "bd"})
        if not fids:
            return []
        r2 = requests.get(f"{_shared.SUPABASE_URL}/rest/v1/feedback", headers=_hdr(), timeout=10,
                          params={"select": "id,rating,keterangan", "id": f"in.({','.join(fids)})"})
        r2.raise_for_status()
        fb = {str(x["id"]): x for x in r2.json()}
    except Exception:
        return []
    out = []
    for fid in fids:
        msgs = [m for m in chat if m["feedback_id"] == fid]
        out.append({"fid": fid, "fb": fb.get(fid, {}), "msgs": msgs, "last": _ts(msgs[-1])})
    out.sort(key=lambda t: t["last"], reverse=True)
    return out


def _tandai_dibaca(msgs: list):
    ids = [str(m["id"]) for m in msgs if m.get("sender") == "bd" and not m.get("read_by_user") and m.get("id") is not None]
    if not ids:
        return
    try:
        r = requests.patch(_url(), headers=_hdr(), timeout=10, params={"id": f"in.({','.join(ids)})"},
                           json={"read_by_user": True})
        if r.ok:
            for m in msgs:                  # ubah juga di cache bersama: badge langsung 0 tanpa menunggu refresh
                if m.get("id") is not None and str(m["id"]) in ids:
                    m["read_by_user"] = True
    except Exception:
        pass


_ICON_CHAT = ('<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="#e8202a" stroke-width="2" '
              'stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a8 8 0 0 1-11.5 7.2L4 20l1-4.4A8 8 0 1 1 21 12z"/></svg>')


def _turun_ke_bawah(kunci: str, n: int):
    """Gulir container ber-key `kunci` ke pesan terakhir (isi skrip unik tiap render supaya selalu jalan ulang)."""
    st.components.v1.html("""<script>
/*TOKEN*/
(function(){
  var D = window.parent.document, n = 0;
  function turun(){
    var root = D.querySelector('.st-key-KUNCI'); if (!root) return;
    [root].concat(Array.from(root.querySelectorAll('div'))).forEach(function(el){
      if (el.scrollHeight > el.clientHeight + 4) el.scrollTop = el.scrollHeight; });
    if (++n < 8) setTimeout(turun, 80);
  }
  turun();
})();
</script>""".replace("TOKEN", f"{kunci}-{n}-{time.time()}").replace("KUNCI", kunci), height=0)


def render_inbox_welcome(user: dict, kosong_msg: bool = False, tandai_baca: bool = False):
    """Dipanggil di dalam dialog Welcome: tampilkan balasan BD Support (modern chat bubbles) + kotak balas user."""
    ss = st.session_state
    if "_chat_inbox" not in ss:                         # satu kali baca per login; di-refresh setelah user membalas
        ss["_chat_inbox"] = muat_inbox(user)
    inbox = ss["_chat_inbox"]
    if not inbox:
        if kosong_msg:
            st.markdown('<div class="cf-empty">No replies yet.<br>When BD Support replies to your feedback, it will show up here.</div>',
                        unsafe_allow_html=True)
        return
    baru = sum(1 for t in inbox for m in t["msgs"] if m.get("sender") == "bd" and not m.get("read_by_user"))
    st.markdown(CHAT_CSS, unsafe_allow_html=True)
    if baru:
        st.markdown(f'<div class="cf-banner">{_ICON_CHAT.replace("#e8202a", "#fff")} You have {baru} new '
                    f'repl{"y" if baru == 1 else "ies"} from BD Support</div>', unsafe_allow_html=True)
    else:
        st.markdown(f'<div class="cf-title">{_ICON_CHAT} Chat with BD Support</div>', unsafe_allow_html=True)
    for t in inbox[:3]:
        fb = t["fb"]
        ref = str(fb.get("keterangan") or "").strip()
        ref = (ref[:90] + "…") if len(ref) > 90 else ref
        ada_baru = any(m.get("sender") == "bd" and not m.get("read_by_user") for m in t["msgs"])
        st.markdown(f'<div class="cf-card{" new" if ada_baru else ""}"><div class="cf-hd">{"★" * int(fb.get("rating") or 0)}'
                    f'<span style="font-weight:600;color:#7a6a5d">Your feedback</span></div>'
                    f'<div class="cf-ref">{_h.escape(ref or "(no comment)")}</div></div>', unsafe_allow_html=True)
        with st.container(height=360, border=True, key=f"cf_msgs_{t['fid']}"):      # semua pesan, bisa di-scroll
            st.markdown(bubbles_html(t["msgs"], "user"), unsafe_allow_html=True)
            _turun_ke_bawah(f"cf_msgs_{t['fid']}", len(t["msgs"]))
        with st.form(f"cf_user_{t['fid']}", clear_on_submit=True, border=False):
            c1, c2 = st.columns([5, 1], vertical_alignment="center", gap="small")
            teks = c1.text_input("Reply", placeholder="Write a reply…", label_visibility="collapsed")
            if c2.form_submit_button("➤", type="primary", width="stretch"):
                e = kirim(t["fid"], t["msgs"][0].get("user_kode") or _kode_user(user)[0], "user",
                          str(user.get("username") or ""), teks)
                if e:
                    st.error(f"Failed to send: {e}")
                else:
                    ss.pop("_chat_inbox", None)
                    st.rerun(scope="fragment")
    if baru and tandai_baca:          # hanya saat user membuka dialog Chat; Welcome tidak menghapus badge
        for t in inbox:
            _tandai_dibaca(t["msgs"])
        _sembunyikan_badge("chat_kanan")


def jumlah_baru(user: dict) -> int:
    """Jumlah balasan BD Support yang belum dibaca user (badge tombol Chat). Error -> 0."""
    try:
        pakai = {k.upper() for k in _kode_user(user)}
        return sum(1 for m in _semua() if m["sender"] == "bd" and not m.get("read_by_user")
                   and str(m["user_kode"]).upper() in pakai)
    except Exception:
        return 0


@st.dialog("Chat with BD Support", width="medium")
def dialog_chat_user(user: dict):
    st.session_state.pop("_chat_inbox", None)           # selalu muat ulang supaya balasan terbaru terlihat
    render_inbox_welcome(user, kosong_msg=True, tandai_baca=True)
