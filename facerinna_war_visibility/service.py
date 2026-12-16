"""Aturan bisnis submit: cek foto -> baca ulang master & validasi -> cek tab hasil -> upload foto ->
tambah 1 baris.

Tidak ada pemanggilan Streamlit di sini, jadi bisa dites dengan Google palsu.
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import fields
from errors import (
    ConfigError,
    MasterDataError,
    SheetError,
    StorageError,
    StoreNotAllowed,
    SubmitFailed,
    SubmitRejected,
)
from evidence import StoredPhoto, id_tag
from master_data import MasterData, Store, clean
from photos import PhotoInfo, inspect_photo
from timeutil import fmt_wib, now_utc

log = logging.getLogger("facerinna_war.service")


@dataclass(frozen=True)
class SubmitResult:
    submission_id: str
    submitted_at: str
    store: Store
    file_name: str = ""
    already_recorded: bool = False  # baris dengan ID ini sudah ada (kirim ulang setelah error)


def clean_value(value: Any, kind: str = "text") -> str:
    """Rapikan isian user. Textarea mempertahankan baris baru."""
    text = "" if value is None else str(value)
    if kind == "textarea":
        return "\n".join(line for line in (clean(part) for part in text.splitlines()) if line)
    return clean(text)


def _check_input(field: fields.InputField, value: str) -> None:
    if not value:
        if field.required:
            raise SubmitRejected(f"{field.label} wajib diisi.")
        return
    if len(value) > field.max_len:
        raise SubmitRejected(f"{field.label} maksimal {field.max_len} karakter.")
    if field.kind == "number":
        try:
            float(value.replace(",", "."))
        except ValueError:
            raise SubmitRejected(f"{field.label} harus berupa angka.") from None
    if field.kind == "select" and value not in field.options:
        raise SubmitRejected(f"{field.label}: pilih dari daftar.")


def validate_submission(
    *,
    master: MasterData,
    master_fields: Sequence[fields.MasterField],
    input_fields: Sequence[fields.InputField],
    asm: str,
    store_code: str,
    inputs: Mapping[str, Any],
) -> tuple[Store, dict[str, str]]:
    """Validasi pilihan dan isian terhadap data master. Kembalikan (toko, isian bersih)."""
    asm = clean(asm)
    if not asm:
        raise SubmitRejected("Pilih nama ASM.")
    if not clean(store_code):
        raise SubmitRejected("Pilih toko.")
    store = master.get(store_code)
    if store is None:
        raise StoreNotAllowed("Toko tidak ada di data master. Muat ulang data master lalu pilih lagi.")
    if store.asm.casefold() != asm.casefold():
        raise StoreNotAllowed(f"Toko {store.code} bukan toko ASM {asm}.")
    if not store.eligible:
        raise StoreNotAllowed(
            f"Toko {store.code} tidak memenuhi syarat ({master.eligibility_rule} tidak terpenuhi). Data tidak "
            "dikirim. Pilih toko lain."
        )
    empty = [f.label for f in master_fields if f.required_value and not store.get(f.key)]
    if empty:
        raise SubmitRejected(
            f"Data master toko {store.code} belum lengkap: {', '.join(empty)} kosong. Lengkapi di spreadsheet master."
        )
    cleaned = {}
    for f in input_fields:
        cleaned[f.key] = clean_value(inputs.get(f.key), f.kind)
        _check_input(f, cleaned[f.key])
    return store, cleaned


def content_digest(asm: str, store_code: str, inputs: Mapping[str, Any], photo: bytes | None) -> str:
    """Sidik isi submit, untuk mengenali kiriman yang sama (tap ganda / coba lagi)."""
    head = json.dumps(
        [clean(asm).casefold(), clean(store_code).upper(), {k: clean_value(v) for k, v in sorted(inputs.items())}],
        ensure_ascii=False,
    )
    return hashlib.sha256(head.encode("utf-8") + b"|" + hashlib.sha256(photo or b"").digest()).hexdigest()


def new_submission_id() -> str:
    return uuid.uuid4().hex


class Submitter:
    def __init__(
        self,
        responses,
        evidence=None,
        *,
        config,
        load_master: Callable[[], MasterData],
        clock: Callable[[], datetime] = now_utc,
        id_factory: Callable[[], str] = new_submission_id,
    ):
        """`load_master` membaca master langsung dari spreadsheet (tanpa cache)."""
        self.responses = responses
        self.evidence = evidence
        self.config = config
        self.load_master = load_master
        self.clock = clock
        self.id_factory = id_factory

    def submit(
        self,
        *,
        asm: str,
        store_code: str,
        inputs: Mapping[str, Any],
        photo: bytes | None,
        submission_id: str | None = None,
    ) -> SubmitResult:
        cfg = self.config
        if self.evidence is None:
            raise ConfigError("Foto wajib, tetapi penyimpanan foto belum dikonfigurasi (cek bagian [storage]).")
        if not photo:
            raise SubmitRejected("Foto wajib diupload.")
        info = inspect_photo(photo, cfg.max_photo_mb * 1024 * 1024)

        # Master dibaca ULANG: kelayakan dicek terhadap data saat ini, bukan daftar yang tampil di layar.
        try:
            master = self.load_master()
        except MasterDataError as exc:
            raise SubmitFailed(f"{exc} Data belum dikirim.") from exc
        store, values = validate_submission(
            master=master,
            master_fields=cfg.master_fields,
            input_fields=cfg.input_fields,
            asm=asm,
            store_code=store_code,
            inputs=inputs,
        )

        # Tab hasil dicek dulu (header) supaya foto tidak terkirim bila sheet tidak bisa ditulis.
        try:
            index = self.responses.submit_index(for_write=True)
        except SheetError as exc:
            raise SubmitFailed(f"{exc} Data belum dikirim.") from exc

        submission_id = submission_id or self.id_factory()
        recorded = index.rows_by_tag.get(id_tag(submission_id))
        if recorded and recorded.get("store.store_code", "").upper() == store.code:
            # kiriman sebelumnya ternyata sudah masuk
            return SubmitResult(
                submission_id=submission_id,
                submitted_at=recorded.get("meta.timestamp", ""),
                store=store,
                file_name=recorded.get("photo.gs_uri", "").rsplit("/", 1)[-1],
                already_recorded=True,
            )
        at = self.clock()

        metadata = {
            **{f"input_{k}": v for k, v in values.items()},
            "asm": store.asm,
            "store_code": store.code,
            "store_name": store.name,
            "submission_id": submission_id,
            "submitted_at": f"{fmt_wib(at)} WIB",
        }
        try:
            stored = self.evidence.upload(
                photo,
                content_type=info.content_type,
                extension=info.extension,
                folder=store.asm,
                stem=" - ".join(p for p in (store.code, store.name) if p),
                metadata=metadata,
                submitted_at=at,
                submission_id=submission_id,
            )
        except StorageError as exc:
            raise SubmitFailed(f"{exc} Data belum dikirim.") from exc

        # Baris hanya ditulis setelah upload berhasil, sehingga GCS Path selalu menunjuk file yang ada.
        record = self._record(store, values, at, submission_id, stored, info)
        try:
            self.responses.append(record)
        except SheetError as exc:
            # Foto dibiarkan di bucket (aplikasi tidak pernah menghapus); dicatat agar bisa dilacak.
            log.error("Foto tersimpan tetapi baris gagal ditulis: %s (ID %s)", stored.gs_uri, submission_id)
            raise SubmitFailed(
                f"{exc} Foto sudah tersimpan, tetapi data belum tercatat; silakan submit lagi. "
                f"ID submit: {submission_id}.",
                photo_saved=True,
            ) from exc
        log.info("Submit OK id=%s toko=%s", submission_id, store.code)
        return SubmitResult(
            submission_id=submission_id,
            submitted_at=fmt_wib(at),
            store=store,
            file_name=stored.file_name,
        )

    def _record(
        self,
        store: Store,
        values: Mapping[str, str],
        at: datetime,
        submission_id: str,
        stored: StoredPhoto,
        info: PhotoInfo,
    ) -> dict[str, str]:
        """Susun {key kolom: nilai} mengikuti `source` tiap kolom di konfigurasi."""
        sources = {
            "store": store.values,
            "input": values,
            "meta": {"timestamp": fmt_wib(at), "submission_id": submission_id},
            "photo": {
                "file_name": stored.file_name,
                "gs_uri": stored.gs_uri,
                "taken_at": info.taken_at,
                "gps": info.gps,
            },
        }
        record = {}
        for column in self.config.columns:
            space, _, key = column.source.partition(".")
            record[column.key] = sources[space].get(key, "")
        return record
