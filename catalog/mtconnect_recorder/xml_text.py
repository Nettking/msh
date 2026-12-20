"""Deterministic decoding of MTConnect XML responses (finding M1).

The decoding follows RFC 7303 and the XML specification, in this order:

1. a byte-order mark (RFC 7303 gives it precedence over the charset parameter);
2. an explicit ``charset`` parameter in the HTTP ``Content-Type`` header;
3. the ``encoding`` attribute of the XML declaration;
4. UTF-8.

The HTTP/1.1 legacy default of ISO-8859-1 for ``text/*`` media types without a
charset is deliberately not applied: RFC 7303 removed it for XML, and cppagent 2.5
and older send ``text/xml`` without a charset while encoding UTF-8.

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

    def __new__(cls, text: str, *, raw_bytes: bytes, encoding: str, encoding_source: str) -> Self:
        value = super().__new__(cls, text)
        value.raw_bytes = bytes(raw_bytes)
        value.encoding = encoding
        value.encoding_source = encoding_source
        return value

    @cached_property
    def archive(self) -> ArchivePayload:
        """Archive bytes and batch identity, computed once from the received bytes (M1)."""
        return ArchivePayload.from_bytes(self.raw_bytes, self.encoding)

    def __reduce__(self) -> tuple:
        # copy.copy() and pickle keep the received bytes instead of failing.
        return (
            _restore_received_xml,
            (str(self), self.raw_bytes, self.encoding, self.encoding_source),
        )


def _restore_received_xml(text: str, raw_bytes: bytes, encoding: str, encoding_source: str) -> ReceivedXml:
    return ReceivedXml(text, raw_bytes=raw_bytes, encoding=encoding, encoding_source=encoding_source)


def charset_from_content_type(content_type: str | None) -> str | None:
    if not content_type:
        return None
    match = _CHARSET.search(content_type)
    return match.group(1).strip().lower() if match else None


def detect_xml_encoding(payload: bytes, content_type: str | None = None) -> tuple[str, str]:
    """Return ``(codec name, source)`` for ``payload`` without decoding it."""
    for bom, name in _BOMS:
        if payload.startswith(bom):
            return name, "byte-order-mark"
    charset = charset_from_content_type(content_type)
    if charset:
        return codecs.lookup(charset).name, "http-charset"
    declared = _DECLARATION.match(payload[:512])
    if declared:
        return codecs.lookup(declared.group(1).decode("ascii")).name, "xml-declaration"
    return "utf-8", "default"


def decode_xml_payload(payload: bytes, content_type: str | None = None) -> ReceivedXml:
    """Decode ``payload`` strictly; raise ``LookupError`` or ``UnicodeDecodeError`` on failure."""
    encoding, source = detect_xml_encoding(payload, content_type)
    text = payload.decode(encoding, errors="strict").lstrip("\ufeff").strip()
    return ReceivedXml(text, raw_bytes=payload, encoding=encoding, encoding_source=source)
