"""Simpan foto ke Google Cloud Storage (bucket privat).

Objek: `<prefix>/<folder>/<nama> - <YYYYmmdd_HHMMSS>_<id>.<jpg|png>`

Setiap submit menjadi objek BARU (waktu + id submit ada di nama, upload memakai if_generation_match=0).
Aplikasi ini tidak punya fungsi hapus atau timpa; service account cukup role Storage Object Creator.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import quote

from google.api_core.exceptions import Forbidden, NotFound, PreconditionFailed

from errors import StorageError
from timeutil import to_wib

log = logging.getLogger("facerinna_war.evidence")

_UNSAFE = re.compile(r"[\\/\x00-\x1f\x7f#?\[\]*]")
ID_TAG_LENGTH = 8
# "..._<8 karakter pertama Submission ID>.jpg" di akhir nama objek
_ID_TAG = re.compile(rf"_([0-9a-f]{{{ID_TAG_LENGTH}}})\.(?:jpg|png)$")


@dataclass(frozen=True)
class StoredPhoto:
    object_name: str
    url: str
    file_name: str
    gs_uri: str


def safe_name(value: str, limit: int = 80) -> str:
    name = _UNSAFE.sub("_", " ".join(str(value).split()))[:limit].strip()
    return name if name.strip(".") else "_"


def safe_prefix(value: str) -> str:
    """Prefix boleh bertingkat ("a/b"); segmen kosong, "." dan ".." dibuang."""
    parts = [safe_name(p, 100) for p in str(value).split("/") if p.strip().strip(".")]
    return "/".join(parts)


def id_tag(submission_id: str) -> str:
    """Potongan Submission ID yang ikut di nama file."""
    return submission_id[:ID_TAG_LENGTH]


def id_tag_in_path(path: str) -> str:
    """Potongan Submission ID dari path foto, atau ""."""
    match = _ID_TAG.search(str(path or ""))
    return match.group(1) if match else ""


def object_url(bucket: str, object_name: str) -> str:
    return f"https://storage.cloud.google.com/{bucket}/{quote(object_name, safe='/')}"


class GcsEvidence:
    def __init__(self, client, bucket_name: str, prefix: str):
        self.bucket_name = bucket_name
        self.prefix = safe_prefix(prefix)
        self.bucket = client.bucket(bucket_name)  # tidak memanggil API

    def object_name_for(
        self, *, folder: str, stem: str, submitted_at: datetime, submission_id: str, extension: str
    ) -> tuple[str, str]:
        stamp = to_wib(submitted_at).strftime("%Y%m%d_%H%M%S")
        file_name = f"{safe_name(stem)} - {stamp}_{id_tag(submission_id)}{extension}"
        parts = [p for p in (self.prefix, safe_name(folder), file_name) if p]
        return "/".join(parts), file_name

    def upload(
        self,
        data: bytes,
        *,
        content_type: str,
        extension: str,
        folder: str,
        stem: str,
        metadata: Mapping[str, str],
        submitted_at: datetime,
        submission_id: str,
    ) -> StoredPhoto:
        object_name, file_name = self.object_name_for(
            folder=folder, stem=stem, submitted_at=submitted_at, submission_id=submission_id, extension=extension
        )
        try:
            blob = self.bucket.blob(object_name)
            blob.metadata = {str(k): str(v) for k, v in metadata.items()}
            blob.upload_from_string(data, content_type=content_type, if_generation_match=0)
        except PreconditionFailed as exc:
            raise StorageError("Nama file foto bentrok dengan file lama; upload dibatalkan. Coba submit lagi.") from exc
        except Forbidden as exc:
            log.error("GCS: akses ditolak (%s)", object_name, exc_info=True)
            raise StorageError("Upload foto ditolak: service account belum punya akses tulis ke bucket.") from exc
        except NotFound as exc:
            raise StorageError("Upload foto gagal: bucket penyimpanan tidak ditemukan.") from exc
        except Exception as exc:
            log.error("GCS: upload gagal (%s)", object_name, exc_info=True)
            raise StorageError(f"Upload foto gagal ({exc.__class__.__name__}). Cek sinyal lalu coba lagi.") from exc
        return StoredPhoto(
            object_name=object_name,
            url=object_url(self.bucket_name, object_name),
            file_name=file_name,
            gs_uri=f"gs://{self.bucket_name}/{object_name}",
        )
