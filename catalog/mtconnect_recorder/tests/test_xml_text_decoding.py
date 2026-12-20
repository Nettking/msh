"""Regression tests for M1: response bytes are decoded by RFC 7303 rules and archived verbatim."""

from __future__ import annotations

import contextlib
import gzip
import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from catalog.mtconnect_recorder import parsing
from catalog.mtconnect_recorder import runtime as recorder_runtime
from catalog.mtconnect_recorder.storage import DurableRecorderStore

PROGRAM = "Ø123-blå µm 20°C"


def _streams(declared: str = "UTF-8") -> str:
    return (
        f'<?xml version="1.0" encoding="{declared}"?>\n'
        '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">'
        '<Header instanceId="7" firstSequence="1" lastSequence="1" nextSequence="2"/>'
        '<Streams><DeviceStream name="machine" uuid="machine-1">'
        '<ComponentStream component="Controller" componentId="c">'
        f'<Events><Program dataItemId="p" sequence="1" timestamp="2026-12-01T08:00:00Z">{PROGRAM}</Program></Events>'
        "</ComponentStream></DeviceStream></Streams></MTConnectStreams>\n"
    )


@contextlib.contextmanager
def _agent(body: bytes, content_type: str) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *args: object) -> None:
            del args

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.mark.parametrize("content_type", ["text/xml", "application/xml", "text/xml; charset=UTF-8"])
def test_cppagent_utf8_without_charset_is_not_decoded_as_latin1(content_type: str) -> None:
    body = _streams().encode("utf-8")
    with _agent(body, content_type) as url:
        text = recorder_runtime.MtconnectClient(url, timeout=5).fetch_current()
    assert PROGRAM in text
    assert text.raw_bytes == body


def test_latin1_declared_document_is_decoded_by_its_declaration() -> None:
    body = _streams("ISO-8859-1").replace("µm", "um").encode("iso-8859-1")
    with _agent(body, "text/xml") as url:
        text = recorder_runtime.MtconnectClient(url, timeout=5).fetch_current()
    assert "Ø123-blå um 20°C" in text


def test_raw_archive_keeps_the_received_bytes_and_replays_identically(tmp_path: Path) -> None:
    from catalog.mtconnect_recorder.xml_text import decode_xml_payload

    body = _streams("ISO-8859-1").replace("µm", "um").encode("iso-8859-1")
    received = decode_xml_payload(body, "text/xml")
    batch = parsing.parse_streams(received, source_name="s", probe=None, received_at="2026-12-01T08:00:01Z")
    store = DurableRecorderStore(tmp_path)
    ref = store.store_raw_batch(source_name="s", requested_from=1, xml_text=received, batch=batch)
    assert gzip.decompress(ref.raw_path.read_bytes()) == body
    assert json.loads(ref.manifest_path.read_text(encoding="utf-8"))["raw_encoding"] == "iso8859-1"
    assert store.read_raw_batch(ref) == received


def test_decoding_policy_order() -> None:
    from catalog.mtconnect_recorder.xml_text import detect_xml_encoding

    declared_latin1 = b'<?xml version="1.0" encoding="ISO-8859-1"?><a/>'
    assert detect_xml_encoding(declared_latin1, "text/xml; charset=utf-8") == ("utf-8", "http-charset")
    assert detect_xml_encoding(declared_latin1, "text/xml") == ("iso8859-1", "xml-declaration")
    assert detect_xml_encoding(b"\xef\xbb\xbf<a/>", None) == ("utf-8-sig", "byte-order-mark")
    # RFC 7303: a byte-order mark wins over the charset parameter.
    assert detect_xml_encoding("<a/>".encode("utf-16"), "text/xml; charset=utf-8") == ("utf-16", "byte-order-mark")
    assert detect_xml_encoding(b"<a/>", "text/xml") == ("utf-8", "default")


def test_invalid_bytes_and_unknown_encodings_are_substituted_and_noted() -> None:
    """D1: never refuse a response for its text encoding; record what was substituted."""
    from catalog.mtconnect_recorder.xml_text import decode_xml_payload

    invalid = decode_xml_payload(b"<a>\xff\xfe</a>", "application/xml")
    assert (invalid.decode_errors, str(invalid)) == ("replace", "<a>\ufffd\ufffd</a>")
    unknown = decode_xml_payload(b'<?xml version="1.0" encoding="x-unknown-9"?><a/>', None)
    assert unknown.encoding == "utf-8" and "unknown xml-declaration label" in unknown.notes[0]


def test_received_text_survives_copy_and_pickle() -> None:
    import copy
    import pickle

    from catalog.mtconnect_recorder.xml_text import decode_xml_payload

    original = decode_xml_payload(b"<a>\xc3\x98</a>\n", "text/xml")
    for clone in (copy.copy(original), pickle.loads(pickle.dumps(original))):
        assert clone == original and clone.raw_bytes == original.raw_bytes


def test_tampered_manifest_encoding_is_a_protocol_error(tmp_path) -> None:
    from catalog.mtconnect_recorder.model import MtconnectProtocolError
    from catalog.mtconnect_recorder.xml_text import decode_xml_payload

    received = decode_xml_payload(_streams().encode("utf-8"), "text/xml")
    batch = parsing.parse_streams(received, source_name="s", probe=None, received_at="2026-12-01T08:00:01Z")
    store = DurableRecorderStore(tmp_path)
    ref = store.store_raw_batch(source_name="s", requested_from=1, xml_text=received, batch=batch)
    manifest = json.loads(ref.manifest_path.read_text(encoding="utf-8"))
    manifest["raw_encoding"] = "x-unknown-codec"
    ref.manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(MtconnectProtocolError):
        store.read_raw_batch(ref)
