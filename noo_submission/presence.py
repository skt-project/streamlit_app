"""Siapa saja yang sedang online di app_main (seperti avatar kolaborator di Google Sheets).
Registry disimpan di memori proses Streamlit (st.cache_resource), tanpa tabel Supabase: tiap sesi mengirim heartbeat
tiap HEARTBEAT_DETIK lewat fragment, sesi yang diam lebih dari KADALUARSA_DETIK dianggap sudah keluar.
Batasan: hanya melihat sesi di proses yang sama (cukup untuk 1 instance app_main); hilang kalau app di-restart."""
import html as _h
import threading
import time
import uuid
import zlib

import streamlit as st

from avatar_hewan import _HEWAN_SVG, _HEWAN_URUT

HEARTBEAT_DETIK = 15
KADALUARSA_DETIK = 45
MAKS_AVATAR = 5            # sisanya jadi chip "+N"
_WARNA = ["#0f766e", "#15803d", "#b45309", "#1d4ed8", "#7c3aed", "#be123c", "#0e7490"]


@st.cache_resource
def _registry() -> dict:
    return {"lock": threading.Lock(), "data": {}}


def _nama_tampil(user: dict) -> str:
    ss = st.session_state
    uname = str(user.get("username") or "").strip()
    if str(user.get("tagging") or "").strip().upper() == "RSA" and ss.get("rsa_nama"):
        return f"RSA - {ss['rsa_nama']}"
    return uname or "?"


def _sid() -> str:
    ss = st.session_state
    if "_presence_sid" not in ss:
        ss["_presence_sid"] = uuid.uuid4().hex
    return ss["_presence_sid"]


def leave(sid) -> None:
    if not sid:
        return
    reg = _registry()
    with reg["lock"]:
        reg["data"].pop(sid, None)


def _sentuh(user: dict) -> list:
    """Catat sesi ini + buang yang kadaluarsa -> daftar online (urut stabil: yang paling dulu masuk di kiri)."""
    reg, now, sid = _registry(), time.time(), _sid()
    with reg["lock"]:
        d = reg["data"]
        ada = d.get(sid)
        d[sid] = {"nama": _nama_tampil(user), "peran": str(user.get("tagging") or ""), "seen": now,
                  "since": ada["since"] if ada else now}
        for k in [k for k, v in d.items() if now - v["seen"] > KADALUARSA_DETIK]:
            del d[k]
        return sorted(d.items(), key=lambda kv: kv[1]["since"])


def _avatar(nama: str, sid: str, saya: bool) -> str:
    h = _HEWAN_URUT[zlib.crc32(nama.encode("utf-8")) % len(_HEWAN_URUT)]
    warna = _WARNA[zlib.crc32(nama.encode("utf-8")[::-1]) % len(_WARNA)]
    label = _h.escape(nama + (" (you)" if saya else ""))
    return (f'<span class="pr-av{" pr-me" if saya else ""}" style="background:{warna}" tabindex="0" data-tip="{label}" title="{label}">'
            f'<svg width="22" height="22" viewBox="0 0 64 64" xmlns="http://www.w3.org/2000/svg">{_HEWAN_SVG[h]}</svg></span>')


_CSS = """<style>
.st-key-presence_kanan{ position:fixed !important; top:14px !important; right:450px !important; width:fit-content !important;
  height:30px !important; z-index:1000000 !important; }
.st-key-presence_kanan [data-testid="stElementContainer"]{ margin:0 !important; }
.pr-row{ display:flex; align-items:center; height:30px; }
.pr-av{ width:28px; height:28px; border-radius:50%; display:inline-flex; align-items:center; justify-content:center;
  border:2px solid #fff; margin-left:-7px; box-shadow:0 1px 3px rgba(0,0,0,.18); cursor:default; }
.pr-av:first-child{ margin-left:0; }
.st-key-presence_kanan, .st-key-presence_kanan *{ overflow:visible !important; }
/* tooltip sendiri (title bawaan browser sering tidak muncul di elemen fixed / saat diklik): muncul saat hover ATAU fokus/klik */
.pr-av, .pr-more{ position:relative; outline:none; }
.pr-av:hover::after, .pr-av:focus::after, .pr-more:hover::after, .pr-more:focus::after{
  content:attr(data-tip); position:absolute; top:36px; left:50%; transform:translateX(-50%); z-index:1000001;
  background:#1f2937; color:#fff; font-size:12px; font-weight:600; line-height:1.4; padding:5px 10px; border-radius:8px;
  white-space:pre; box-shadow:0 4px 12px rgba(0,0,0,.25); pointer-events:none; }
.pr-me{ box-shadow:0 0 0 2px #93c5fd; }
.pr-more{ width:28px; height:28px; border-radius:50%; margin-left:-7px; border:2px solid #fff; background:#dbe7ff; color:#1d4ed8;
  font-size:11px; font-weight:700; display:inline-flex; align-items:center; justify-content:center; cursor:default; }
</style>"""


@st.fragment(run_every=HEARTBEAT_DETIK)
def _tampil(user: dict):
    try:
        from login_page import perpanjang_cookie    # heartbeat jalan sebagai fragment: ikut perpanjang cookie login
        perpanjang_cookie()
    except Exception:
        pass
    daftar = _sentuh(user)
    saya = _sid()
    # sesi sendiri selalu paling depan supaya langsung kelihatan
    daftar = sorted(daftar, key=lambda kv: kv[0] != saya)
    tampil, sisa = daftar[:MAKS_AVATAR], daftar[MAKS_AVATAR:]
    html = "".join(_avatar(v["nama"], k, k == saya) for k, v in tampil)
    if sisa:
        tip = _h.escape(chr(10).join(v["nama"] for _, v in sisa))
        html += f'<span class="pr-more" tabindex="0" data-tip="{tip}" title="{tip}">+{len(sisa)}</span>'
    st.markdown(f'<div class="pr-row">{html}</div>', unsafe_allow_html=True)


def render_presence(user: dict) -> None:
    """Panggil sekali per run di app_main (setelah login). Avatar bulat di kanan atas; arahkan kursor untuk melihat username."""
    if not user or not user.get("username"):
        return
    st.markdown(_CSS, unsafe_allow_html=True)
    with st.container(key="presence_kanan"):
        _tampil(user)
