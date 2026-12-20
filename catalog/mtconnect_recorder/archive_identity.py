"""Raw-archive bytes and batch identity: the one implementation (finding M1).

A batch is identified by the SHA-256 of the exact bytes the Agent sent, before any
decoding. Every component that names, plans, finds or verifies a raw archive obtains
the bytes and the identity here:

* storage writes the archive and its manifest (``raw_sha256``);
* the recovery frontier records the identity before the archive is written;
* admission planning sizes and names the files of the transaction;
* replay and the canonical projection verify archived bytes against the manifest;
* Federation publication carries the manifest's ``raw_sha256`` unchanged.

Text decoded from an Agent response (:class:`~.xml_text.ReceivedXml`) computes its
:class:`ArchivePayload` once, from the received bytes, so every component sees the
same identity however the text was decoded. Plain ``str`` documents have no received
bytes; they are archived as UTF-8, which is also how every archive written before M1
was encoded, so those archives keep their identity.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from .model import MtconnectProtocolError


@dataclass(frozen=True, slots=True)
class ArchivePayload:
    """The bytes the raw archive stores for one response, their codec and identity."""

    raw_bytes: bytes
    encoding: str
    sha256: str
    #: "replace" when invalid bytes were decoded as U+FFFD (D1); replay does the same.
    decode_errors: str = "strict"

    @classmethod
    def from_bytes(cls, raw_bytes: bytes, encoding: str, decode_errors: str = "strict") -> ArchivePayload:
        raw = bytes(raw_bytes)
        return cls(raw, encoding, archive_digest(raw), decode_errors)


class RawArchiveDigestMismatch(MtconnectProtocolError):
    """Archived bytes do not match the identity recorded in their manifest."""


class RawArchiveDecodeError(MtconnectProtocolError):
    """Archived bytes cannot be decoded with the encoding recorded at capture."""


def archive_digest(raw_bytes: bytes) -> str:
    """Return the batch identity of ``raw_bytes``: their SHA-256 in lower-case hex."""
    return hashlib.sha256(raw_bytes).hexdigest()


def decoded_text_digest(text: str) -> str:
    """SHA-256 of the text a batch was parsed from, as replay produces it (E7).

    The archive digest proves the bytes; this one proves that the manifest's decoding
    settings still turn those bytes into the same text. Leading byte-order marks and
    surrounding whitespace are removed until nothing changes, so capture and replay,
    which strip a different number of times, agree (N1).
    """
    normalised = str(text)
    while True:
        stripped = normalised.lstrip("\ufeff").strip()
        if stripped == normalised:
            break
        normalised = stripped
    return hashlib.sha256(normalised.encode("utf-8", "surrogatepass")).hexdigest()


def archive_payload(xml_text: str) -> ArchivePayload:
    """Return the archive bytes, codec and identity of ``xml_text``."""
    archive = getattr(xml_text, "archive", None)
    if isinstance(archive, ArchivePayload):
        return archive
    if archive is not None and isinstance(getattr(archive, "raw_bytes", None), bytes):
        # Received text whose class was loaded through the other package name
        # ("mtconnect_recorder" or "catalog.mtconnect_recorder"; both layouts are
        # supported, see catalog/federation/filesystem_storage.py). Its identity is
        # still that of the received bytes, not of the text re-encoded (N2).
        return ArchivePayload.from_bytes(archive.raw_bytes, str(archive.encoding), str(archive.decode_errors))
    return ArchivePayload.from_bytes(str(xml_text).encode("utf-8"), "utf-8")


__all__ = [
    "ArchivePayload",
    "RawArchiveDecodeError",
    "RawArchiveDigestMismatch",
    "archive_digest",
    "archive_payload",
    "decoded_text_digest",
]
