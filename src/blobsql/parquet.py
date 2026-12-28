"""Minimal Apache Parquet writer and reader (our own implementation, MIT).

Implements the subset of Parquet needed for Delta Lake data files, written
from the public format specification (parquet-format thrift IDL):

* physical types INT32, INT64, FLOAT, DOUBLE, BOOLEAN, BYTE_ARRAY
* PLAIN encoding; OPTIONAL columns with RLE/bit-packed-hybrid def levels
* UNCOMPRESSED and GZIP codecs (per-page compression); SNAPPY is
  decoded via our own snappy.py (Spark's default codec)
* Data Page V1; format version 1 file metadata in Thrift compact protocol

Spark/Delta type mapping:
    long -> INT64, integer -> INT32, double -> DOUBLE, float -> FLOAT,
    boolean -> BOOLEAN, string -> BYTE_ARRAY(UTF8), binary -> BYTE_ARRAY
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from typing import Optional, Sequence

# --- parquet.thrift enums ---------------------------------------------------
T_BOOLEAN, T_INT32, T_INT64, T_INT96, T_FLOAT, T_DOUBLE, T_BYTE_ARRAY, T_FIXED = range(8)
REQUIRED, OPTIONAL, REPEATED = 0, 1, 2
CT_UTF8 = 0
CT_INT_32, CT_INT_64 = 17, 18
ENC_PLAIN, ENC_RLE = 0, 3
CODEC_UNCOMPRESSED, CODEC_SNAPPY, CODEC_GZIP = 0, 1, 2
PAGE_DATA = 0

SPARK_TO_PARQUET = {
    "long": (T_INT64, CT_INT_64, ("int", 64, True)),
    "integer": (T_INT32, CT_INT_32, ("int", 32, True)),
    "double": (T_DOUBLE, None, None),
    "float": (T_FLOAT, None, None),
    "boolean": (T_BOOLEAN, None, None),
    "string": (T_BYTE_ARRAY, CT_UTF8, ("string",)),
    "binary": (T_BYTE_ARRAY, None, None),
}

# --- thrift compact protocol --------------------------------------------------
CT_STOP, CT_TRUE, CT_FALSE, CT_BYTE, CT_I16, CT_I32, CT_I64 = 0, 1, 2, 3, 4, 5, 6
CT_DOUBLE, CT_BINARY, CT_LIST, CT_SET, CT_MAP, CT_STRUCT = 7, 8, 9, 10, 11, 12


def _varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _zigzag(n: int, bits: int) -> int:
    return (n << 1) ^ (n >> (bits - 1))


def _unzigzag(n: int) -> int:
    return (n >> 1) ^ -(n & 1)


class TCompact:
    """Thrift compact protocol writer."""

    def __init__(self):
        self.buf = bytearray()
        self._stack: list[int] = []

    def begin_struct(self) -> None:
        self._stack.append(0)

    def end_struct(self) -> None:
        self.buf.append(CT_STOP)
        self._stack.pop()

    def _fid(self, fid: int, ctype: int) -> None:
        delta = fid - self._stack[-1]
        if 1 <= delta <= 15:
            self.buf.append((delta << 4) | ctype)
        else:
            self.buf.append(ctype)
            self.buf += _varint(_zigzag(fid, 16))
        self._stack[-1] = fid

    def i32(self, fid: int, v: int) -> None:
        self._fid(fid, CT_I32)
        self.buf += _varint(_zigzag(v, 32))

    def i64(self, fid: int, v: int) -> None:
        self._fid(fid, CT_I64)
        self.buf += _varint(_zigzag(v, 64))

    def boolean(self, fid: int, v: bool) -> None:
        self._fid(fid, CT_TRUE if v else CT_FALSE)

    def byte(self, fid: int, v: int) -> None:
        self._fid(fid, CT_BYTE)
        self.buf += struct.pack("b", v)

    def binary(self, fid: int, data: bytes) -> None:
        self._fid(fid, CT_BINARY)
        self.buf += _varint(len(data)) + data

    def list_begin(self, fid: int, elem_ctype: int, size: int) -> None:
        self._fid(fid, CT_LIST)
        if size <= 14:
            self.buf.append((size << 4) | elem_ctype)
        else:
            self.buf.append(0xF0 | elem_ctype)
            self.buf += _varint(size)

    def struct_field(self, fid: int) -> None:
        self._fid(fid, CT_STRUCT)
        self._stack.append(0)

    # raw element writers (for list elements, which carry no field header)
    def raw_i32(self, v: int) -> None:
        self.buf += _varint(_zigzag(v, 32))

    def raw_binary(self, data: bytes) -> None:
        self.buf += _varint(len(data)) + data


class TCompactReader:
    """Thrift compact protocol reader: parses a struct into {field_id: value}."""

    def __init__(self, data: bytes, pos: int = 0):
        self.data = data
        self.pos = pos

    def _varint(self) -> int:
        shift = 0
        n = 0
        while True:
            b = self.data[self.pos]
            self.pos += 1
            n |= (b & 0x7F) << shift
            if not (b & 0x80):
                return n
            shift += 7

    def read_struct(self) -> dict:
        result: dict = {}
        last = 0
        while True:
            b = self.data[self.pos]
            self.pos += 1
            if b == CT_STOP:
                return result
            ctype = b & 0x0F
            delta = (b & 0xF0) >> 4
            fid = last + delta if delta else _unzigzag(self._varint())
            last = fid
            result[fid] = self._read_value(ctype)

    def _read_value(self, ctype: int):
        if ctype == CT_TRUE:
            return True
        if ctype == CT_FALSE:
            return False
        if ctype == CT_BYTE:
            v = struct.unpack_from("b", self.data, self.pos)[0]
            self.pos += 1
            return v
        if ctype in (CT_I16, CT_I32, CT_I64):
            return _unzigzag(self._varint())
        if ctype == CT_DOUBLE:
            v = struct.unpack_from("<d", self.data, self.pos)[0]
            self.pos += 8
            return v
        if ctype == CT_BINARY:
            n = self._varint()
            v = self.data[self.pos: self.pos + n]
            self.pos += n
            return bytes(v)
        if ctype in (CT_LIST, CT_SET):
            b = self.data[self.pos]
            self.pos += 1
            size = b >> 4
            etype = b & 0x0F
            if size == 15:
                size = self._varint()
            return [self._read_value(etype) for _ in range(size)]
        if ctype == CT_STRUCT:
            return self.read_struct()
        raise ValueError(f"unsupported compact type {ctype}")


# --- value encoding -------------------------------------------------------------

def _encode_values(values: Sequence, ptype: int) -> bytes:
    if ptype in (T_INT64, T_INT32):
        fmt = "<q" if ptype == T_INT64 else "<i"
        return b"".join(struct.pack(fmt, int(v)) for v in values)
    if ptype == T_DOUBLE:
        return b"".join(struct.pack("<d", float(v)) for v in values)
    if ptype == T_FLOAT:
        return b"".join(struct.pack("<f", float(v)) for v in values)
    if ptype == T_BOOLEAN:
        out = bytearray((len(values) + 7) // 8)
        for i, v in enumerate(values):
            if v:
                out[i >> 3] |= 1 << (i & 7)
        return bytes(out)
    if ptype == T_BYTE_ARRAY:
        out = bytearray()
        for v in values:
            b = v if isinstance(v, (bytes, bytearray)) else str(v).encode("utf-8")
            out += struct.pack("<I", len(b))
            out += b
        return bytes(out)
    raise ValueError(f"unsupported parquet type {ptype}")


def _def_levels_blob(defs: Sequence[int]) -> bytes:
    """RLE/bit-packed-hybrid def levels, bit width 1, RLE runs only."""
    out = bytearray()
    i, n = 0, len(defs)
    while i < n:
        j = i + 1
        while j < n and defs[j] == defs[i]:
            j += 1
        out += _varint((j - i) << 1)  # RLE run header
        out.append(defs[i])          # value in 1 byte (bit width 1)
        i = j
    return bytes(out)


def _build_page(values: Sequence, ptype: int, codec: str):
    defs = [0 if v is None else 1 for v in values]
    encoded = _encode_values([v for v in values if v is not None], ptype)
    dl = _def_levels_blob(defs)
    raw = struct.pack("<I", len(dl)) + dl + encoded
    if codec == "gzip":
        comp = zlib.compress(raw)
        codec_id = CODEC_GZIP
    else:
        comp = raw
        codec_id = CODEC_UNCOMPRESSED
    t = TCompact()
    t.begin_struct()
    t.i32(1, PAGE_DATA)          # type
    t.i32(2, len(raw))           # uncompressed_page_size
    t.i32(3, len(comp))          # compressed_page_size
    t.struct_field(5)            # data_page_header
    t.i32(1, len(values))        # num_values (incl. nulls)
    t.i32(2, ENC_PLAIN)          # encoding
    t.i32(3, ENC_RLE)            # definition_level_encoding
    t.i32(4, ENC_RLE)            # repetition_level_encoding
    t.end_struct()
    t.end_struct()
    return bytes(t.buf) + comp, codec_id, len(raw), len(comp)


# --- public API -------------------------------------------------------------------

@dataclass
class ParquetColumn:
    name: str
    spark_type: str


def write_parquet(columns: Sequence[ParquetColumn], rows: Sequence[tuple],
                  codec: str = "gzip") -> bytes:
    """Write rows (tuples aligned with columns) to a Parquet file image.

    One row group, one data page per column. All columns are OPTIONAL.
    """
    if codec not in ("gzip", "none"):
        raise ValueError(f"unsupported codec: {codec}")
    body = bytearray(b"PAR1")
    chunks = []
    offset = 4
    for idx, col in enumerate(columns):
        ptype, _ctype, _logical = SPARK_TO_PARQUET[col.spark_type]
        values = [row[idx] for row in rows]
        page, codec_id, raw_len, comp_len = _build_page(values, ptype, codec)
        chunks.append({
            "ptype": ptype, "codec": codec_id, "name": col.name,
            "num_values": len(values), "raw": raw_len, "comp": comp_len,
            "offset": offset,
        })
        body += page
        offset += len(page)

    t = TCompact()
    t.begin_struct()  # FileMetaData
    t.i32(1, 1)   # version
    t.list_begin(2, CT_STRUCT, len(columns) + 1)  # schema
    t.begin_struct()  # root SchemaElement
    t.binary(4, b"schema")
    t.i32(5, len(columns))
    t.end_struct()
    for col in columns:
        ptype, ctype, logical = SPARK_TO_PARQUET[col.spark_type]
        t.begin_struct()  # column SchemaElement
        t.i32(1, ptype)
        t.i32(3, OPTIONAL)
        t.binary(4, col.name.encode("utf-8"))
        if ctype is not None:
            t.i32(6, ctype)
        if logical is not None:
            t.struct_field(10)  # logicalType
            if logical[0] == "string":
                t.struct_field(1)  # StringType (empty struct)
                t.end_struct()
            else:  # ("int", bitWidth, is_signed)
                t.struct_field(10)  # IntType
                t.byte(1, logical[1])
                t.boolean(2, logical[2])
                t.end_struct()
            t.end_struct()
        t.end_struct()
    t.i64(3, len(rows))  # num_rows
    t.list_begin(4, CT_STRUCT, 1)  # row_groups
    t.begin_struct()  # RowGroup
    t.list_begin(1, CT_STRUCT, len(columns))  # columns
    for ch in chunks:
        t.begin_struct()  # ColumnChunk
        t.i64(2, ch["offset"])  # file_offset
        t.struct_field(3)       # meta_data
        t.i32(1, ch["ptype"])
        t.list_begin(2, CT_I32, 2)  # encodings
        t.raw_i32(ENC_PLAIN)
        t.raw_i32(ENC_RLE)
        t.list_begin(3, CT_BINARY, 1)  # path_in_schema
        t.raw_binary(ch["name"].encode("utf-8"))
        t.i32(4, ch["codec"])
        t.i64(5, ch["num_values"])
        t.i64(6, ch["raw"])            # total_uncompressed_size
        t.i64(7, ch["comp"])           # total_compressed_size
        t.i64(9, ch["offset"])         # data_page_offset
        t.end_struct()
        t.end_struct()
    t.i64(2, sum(c["comp"] for c in chunks))  # total_byte_size
    t.i64(3, len(rows))  # num_rows
    t.end_struct()
    t.binary(6, b"blobsql parquet writer")
    t.end_struct()
    meta = bytes(t.buf)
    return bytes(body) + meta + struct.pack("<I", len(meta)) + b"PAR1"


def _rle_decode(data: bytes, bitwidth: int, expected: int) -> list[int]:
    out: list[int] = []
    pos = 0
    mask = (1 << bitwidth) - 1
    while len(out) < expected and pos < len(data):
        shift = 0
        header = 0
        while True:
            b = data[pos]
            pos += 1
            header |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        if header & 1:  # bit-packed run
            count = (header >> 1) * 8
            nbytes = (count * bitwidth + 7) // 8
            chunk = data[pos: pos + nbytes]
            pos += nbytes
            for i in range(count):
                bitpos = i * bitwidth
                out.append((chunk[bitpos >> 3] >> (bitpos & 7)) & mask)
        else:  # RLE run
            count = header >> 1
            nbytes = (bitwidth + 7) // 8
            val = int.from_bytes(data[pos: pos + nbytes], "little")
            pos += nbytes
            out.extend([val] * count)
    return out


def _decode_values(buf: bytes, ptype: int, count: int, as_utf8: bool):
    vals: list = []
    pos = 0
    if ptype in (T_INT64, T_INT32):
        fmt, size = ("<q", 8) if ptype == T_INT64 else ("<i", 4)
        for _ in range(count):
            vals.append(struct.unpack_from(fmt, buf, pos)[0])
            pos += size
    elif ptype == T_DOUBLE:
        for _ in range(count):
            vals.append(struct.unpack_from("<d", buf, pos)[0])
            pos += 8
    elif ptype == T_FLOAT:
        for _ in range(count):
            vals.append(struct.unpack_from("<f", buf, pos)[0])
            pos += 4
    elif ptype == T_BOOLEAN:
        for i in range(count):
            vals.append(bool((buf[i >> 3] >> (i & 7)) & 1))
    elif ptype == T_BYTE_ARRAY:
        for _ in range(count):
            n = struct.unpack_from("<I", buf, pos)[0]
            pos += 4
            raw = bytes(buf[pos: pos + n])
            pos += n
            vals.append(raw.decode("utf-8") if as_utf8 else raw)
    else:
        raise ValueError(f"unsupported parquet type {ptype}")
    return vals


def read_parquet(data: bytes) -> tuple[list[ParquetColumn], list[tuple]]:
    """Read back a file written by write_parquet (round-trip/oracle reader)."""
    if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
        raise ValueError("not a parquet file")
    meta_len = struct.unpack_from("<I", data, len(data) - 8)[0]
    meta_start = len(data) - 8 - meta_len
    meta = TCompactReader(data, meta_start).read_struct()

    columns: list[ParquetColumn] = []
    optional: list[bool] = []
    utf8: list[bool] = []
    spark_of = {v[0]: k for k, v in SPARK_TO_PARQUET.items()}
    for el in meta[2][1:]:  # skip root
        ptype = el.get(1)
        name = el[4].decode("utf-8")
        spark = spark_of[ptype]
        if spark == "binary" and el.get(6) == CT_UTF8:
            spark = "string"
        columns.append(ParquetColumn(name, spark))
        optional.append(el.get(3, REQUIRED) == OPTIONAL)
        utf8.append(el.get(6) == CT_UTF8)

    rows: list[tuple] = []
    for rg in meta.get(4, []):
        col_values: list[list] = []
        for ci, chunk in enumerate(rg[1]):
            cmd = chunk[3]
            ptype = cmd[1]
            codec = cmd[4]
            total_comp = cmd[7]
            offset = cmd[9]
            values: list = []
            pos = offset
            end = offset + total_comp
            while pos < end:
                r = TCompactReader(data, pos)
                header = r.read_struct()
                pos = r.pos
                comp_size = header[3]
                page = data[pos: pos + comp_size]
                pos += comp_size
                if codec == CODEC_GZIP:
                    page = zlib.decompress(page)
                elif codec == CODEC_SNAPPY:
                    from .snappy import decompress as _snappy_decompress
                    page = _snappy_decompress(page)
                elif codec != CODEC_UNCOMPRESSED:
                    raise ValueError(
                        f"unsupported parquet compression codec: {codec}")
                if optional[ci]:
                    dl_len = struct.unpack_from("<I", page, 0)[0]
                    defs = _rle_decode(page[4: 4 + dl_len], 1, header[5][1])
                    body = page[4 + dl_len:]
                else:
                    defs = [1] * header[5][1]
                    body = page
                decoded = _decode_values(body, ptype, sum(defs), utf8[ci])
                it = iter(decoded)
                values.extend(next(it) if d else None for d in defs)
            col_values.append(values)
        rows.extend(zip(*col_values))
    return columns, rows
