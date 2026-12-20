"""Deterministic decoding of MTConnect XML responses (finding M1).

The decoding follows RFC 7303 and the XML specification, in this order:

1. a byte-order mark (RFC 7303 gives it precedence over the charset parameter);
2. an explicit ``charset`` parameter in the HTTP ``Content-Type`` header;
3. the ``encoding`` attribute of the XML declaration;
4. UTF-8.

The HTTP/1.1 legacy default of ISO-8859-1 for ``text/*`` media types without a
charset is deliberately not applied: RFC 7303 removed it for XML, and cppagent 2.5
and older send ``text/xml`` without a charset while encoding UTF-8.

A response is never refused for its text encoding: a label Python does not know is
skipped in favour of the next source in that order, and bytes that are invalid in the
chosen codec are decoded as U+FFFD. ``decode_errors`` and ``notes`` record either case,
and the exact received bytes are archived regardless (D1).

:class:`ReceivedXml` is the decoded text and keeps the exact received bytes, so the
raw archive can store what the Agent sent rather than a re-encoding of it.
"""

from __future__ import annotations

import codecs
import re
from functools import cached_property
from typing import Self

from .archive_identity import ArchivePayload

_BOMS = (
    (codecs.BOM_UTF32_LE, "utf-32"),
    (codecs.BOM_UTF32_BE, "utf-32"),
    (codecs.BOM_UTF8, "utf-8-sig"),
    (codecs.BOM_UTF16_LE, "utf-16"),
    (codecs.BOM_UTF16_BE, "utf-16"),
)
_DECLARATION = re.compile(rb"""^\s*<\?xml[^>]*?\bencoding\s*=\s*["']([A-Za-z][A-Za-z0-9._-]*)["']""")
_CHARSET = re.compile(r"""(?:^|;)\s*charset\s*=\s*"?([^";\s]+)"?""", re.IGNORECASE)


class ReceivedXml(str):
    """Decoded XML text that remembers the bytes it was decoded from."""

    raw_bytes: bytes
    encoding: str
    encoding_source: str
    decode_errors: str
    notes: tuple[str, ...]

    def __new__(
        cls,
        text: str,
        *,
        raw_bytes: bytes,
        encoding: str,
        encoding_source: str,
        decode_errors: str = "strict",
        notes: tuple[str, ...] = (),
    ) -> Self:
        value = super().__new__(cls, text)
        value.raw_bytes = bytes(raw_bytes)
        value.encoding = encoding
        value.encoding_source = encoding_source
        value.decode_errors = decode_errors
        value.notes = tuple(notes)
        return value

    @cached_property
    def archive(self) -> ArchivePayload:
        """Archive bytes and batch identity, computed once from the received bytes (M1)."""
        return ArchivePayload.from_bytes(self.raw_bytes, self.encoding, self.decode_errors)

    def __reduce__(self) -> tuple:
        # copy.copy() and pickle keep the received bytes instead of failing.
        return (
            _restore_received_xml,
            (str(self), self.raw_bytes, self.encoding, self.encoding_source, self.decode_errors, self.notes),
        )


def _restore_received_xml(
    text: str,
    raw_bytes: bytes,
    encoding: str,
    encoding_source: str,
    decode_errors: str = "strict",
    notes: tuple[str, ...] = (),
) -> ReceivedXml:
    return ReceivedXml(
        text,
        raw_bytes=raw_bytes,
        encoding=encoding,
        encoding_source=encoding_source,
        decode_errors=decode_errors,
        notes=notes,
    )


def charset_from_content_type(content_type: str | None) -> str | None:
    if not content_type:
        return None
    match = _CHARSET.search(content_type)
    return match.group(1).strip().lower() if match else None


def _labels(payload: bytes, content_type: str | None) -> list[tuple[str, str]]:
    """Encoding labels in RFC 7303 order: byte-order mark, charset, declaration, UTF-8."""
    labels = [(name, "byte-order-mark") for bom, name in _BOMS if payload.startswith(bom)][:1]
    charset = charset_from_content_type(content_type)
    if charset:
        labels.append((charset, "http-charset"))
    declared = _DECLARATION.match(payload[:512])
    if declared:
        labels.append((declared.group(1).decode("ascii"), "xml-declaration"))
    labels.append(("utf-8", "default"))
    return labels


def _choose(payload: bytes, content_type: str | None) -> tuple[str, str, list[str]]:
    notes: list[str] = []
    for label, source in _labels(payload, content_type):
        try:
            return codecs.lookup(label).name, source, notes
        except LookupError:
            notes.append(f"unknown {source} label {label!r} skipped")
    raise AssertionError("utf-8 is always known")  # pragma: no cover


def detect_xml_encoding(payload: bytes, content_type: str | None = None) -> tuple[str, str]:
    """Return ``(codec name, source)`` for ``payload`` without decoding it."""
    encoding, source, _notes = _choose(payload, content_type)
    return encoding, source


def decode_xml_payload(payload: bytes, content_type: str | None = None) -> ReceivedXml:
    """Decode ``payload`` without ever refusing it for its text encoding (M1, D1)."""
    encoding, source, notes = _choose(payload, content_type)
    try:
        text = payload.decode(encoding, errors="strict")
        decode_errors = "strict"
    except UnicodeDecodeError:
        text = payload.decode(encoding, errors="replace")
        decode_errors = "replace"
        notes.append(f"invalid {encoding} byte sequences decoded as U+FFFD")
    return ReceivedXml(
        text.lstrip("\ufeff").strip(),
        raw_bytes=payload,
        encoding=encoding,
        encoding_source=source,
        decode_errors=decode_errors,
        notes=tuple(notes),
    )
