"""Minimal Snappy raw-block decoder (our own implementation, MIT).

Implements decompression of the Snappy *raw* block format as used by
Parquet page compression, written from the public format specification
(google/snappy doc/format_description.txt). Decode only — blobsql never
compresses Snappy.

Raw block layout:
  - preamble: varint (7 bits per byte, little-endian groups) holding the
    uncompressed length
  - elements, each starting with a tag byte whose low 2 bits select the
    type:
      0 LITERAL:            high 6 bits = length-1 when < 60, else
                            60..63 meaning 1..4 extra little-endian
                            length bytes follow; then the literal bytes
      1 COPY_1_BYTE_OFFSET: length = 4 + ((tag>>2) & 7),
                            offset = ((tag>>5) << 8) | next byte
      2 COPY_2_BYTE_OFFSET: length = 1 + (tag>>2),
                            offset = next 2 bytes little-endian
      3 COPY_4_BYTE_OFFSET: length = 1 + (tag>>2),
                            offset = next 4 bytes little-endian
  Copies reference already-decoded output (offset back from the current
  position) and may overlap (offset < length), replicating with period
  `offset` like LZ77.

The framed/streaming format (stream identifier, CRCs) is deliberately
NOT implemented — Parquet uses raw blocks only.
"""

from __future__ import annotations


class SnappyError(ValueError):
    """Malformed or unsupported Snappy raw block."""


def _read_varint(data: bytes, pos: int) -> tuple[int, int]:
    value = 0
    shift = 0
    while True:
        if pos >= len(data):
            raise SnappyError("truncated varint preamble")
        b = data[pos]
        pos += 1
        value |= (b & 0x7F) << shift
        if not (b & 0x80):
            return value, pos
        shift += 7
        if shift > 28:
            raise SnappyError("varint preamble too long")


def _append_copy(out: bytearray, offset: int, length: int) -> None:
    if offset <= 0 or offset > len(out):
        raise SnappyError(
            f"invalid copy offset {offset} at output position {len(out)}")
    start = len(out) - offset
    if offset >= length:
        out += out[start:start + length]
        return
    # overlapping copy: the pattern repeats with period `offset`
    rep = bytes(out[start:])
    while len(rep) < length:
        rep += rep
    out += rep[:length]


def decompress(data: bytes) -> bytes:
    """Decode one Snappy raw block. Raises SnappyError on malformed input."""
    if not data:
        raise SnappyError("empty input")
    expected, pos = _read_varint(data, 0)
    out = bytearray()
    n = len(data)
    while pos < n:
        tag = data[pos]
        pos += 1
        typ = tag & 0x03
        if typ == 0:  # literal
            ln = tag >> 2
            if ln < 60:
                ln += 1
            else:
                nbytes = ln - 59  # 60->1, 61->2, 62->3, 63->4
                if pos + nbytes > n:
                    raise SnappyError("truncated literal length")
                ln = int.from_bytes(data[pos:pos + nbytes], "little") + 1
                pos += nbytes
            if pos + ln > n:
                raise SnappyError("truncated literal")
            out += data[pos:pos + ln]
            pos += ln
        elif typ == 1:  # copy, 1-byte offset
            if pos >= n:
                raise SnappyError("truncated copy-1")
            ln = 4 + ((tag >> 2) & 0x07)
            offset = ((tag >> 5) << 8) | data[pos]
            pos += 1
            _append_copy(out, offset, ln)
        elif typ == 2:  # copy, 2-byte offset
            if pos + 2 > n:
                raise SnappyError("truncated copy-2")
            ln = 1 + (tag >> 2)
            offset = int.from_bytes(data[pos:pos + 2], "little")
            pos += 2
            _append_copy(out, offset, ln)
        else:  # copy, 4-byte offset
            if pos + 4 > n:
                raise SnappyError("truncated copy-4")
            ln = 1 + (tag >> 2)
            offset = int.from_bytes(data[pos:pos + 4], "little")
            pos += 4
            _append_copy(out, offset, ln)
    if len(out) != expected:
        raise SnappyError(
            f"length mismatch: preamble says {expected}, "
            f"decoded {len(out)}")
    return bytes(out)
