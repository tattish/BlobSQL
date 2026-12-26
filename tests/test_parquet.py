import struct

import pytest

from blobsql.parquet import ParquetColumn, read_parquet, write_parquet

ALL_COLS = [
    ParquetColumn("id", "long"),
    ParquetColumn("name", "string"),
    ParquetColumn("score", "double"),
    ParquetColumn("ok", "boolean"),
    ParquetColumn("small", "integer"),
    ParquetColumn("ratio", "float"),
    ParquetColumn("blob", "binary"),
]


def _rows(n):
    return [
        (i,
         f"name-{i}" if i % 3 else None,
         i * 1.5 if i % 5 else None,
         i % 2 == 0,
         None if i % 11 == 0 else i % 7,
         i / 3,
         b"\x00\x01" * (i % 17))
        for i in range(n)
    ]


@pytest.mark.parametrize("codec", ["gzip", "none"])
def test_roundtrip_all_types(codec):
    rows = _rows(1000)
    data = write_parquet(ALL_COLS, rows, codec=codec)
    assert data[:4] == b"PAR1" and data[-4:] == b"PAR1"
    cols2, rows2 = read_parquet(data)
    assert [(c.name, c.spark_type) for c in cols2] == [(c.name, c.spark_type) for c in ALL_COLS]
    assert len(rows2) == len(rows)
    for a, b in zip(rows, rows2):
        assert a[:5] == b[:5] and a[6] == b[6]
        # float32 round-trip: compare against the float32-rounded value
        assert struct.unpack("<f", struct.pack("<f", a[5]))[0] == b[5]


def test_roundtrip_empty():
    data = write_parquet(ALL_COLS, [], codec="gzip")
    cols2, rows2 = read_parquet(data)
    assert rows2 == []


def test_roundtrip_all_nulls():
    rows = [(None, None, None, None, None, None, None) for _ in range(10)]
    data = write_parquet(ALL_COLS, rows, codec="gzip")
    _cols, rows2 = read_parquet(data)
    assert rows2 == rows


def test_gzip_actually_compresses():
    rows = [(i, "x" * 100, 1.0, True, 1, 0.5, b"y" * 100) for i in range(2000)]
    gz = write_parquet(ALL_COLS, rows, codec="gzip")
    raw = write_parquet(ALL_COLS, rows, codec="none")
    assert len(gz) < len(raw)


def test_rejects_bad_codec():
    with pytest.raises(ValueError):
        write_parquet(ALL_COLS, [], codec="zstd")


def test_rejects_non_parquet():
    with pytest.raises(ValueError):
        read_parquet(b"not a parquet file at all")
