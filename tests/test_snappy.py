"""Tests for the pure-Python Snappy raw-block decoder (src/blobsql/snappy.py).

Reference fixtures were generated with cramjam (reference implementation) in
the dev environment only - the repo stays stdlib-only. Hand-crafted vectors
were cross-validated three ways: our decoder, cramjam, and the expected
output. Performance snapshot (dev machine): ~54-73 MB/s copy-dense,
~73-100 MB/s literal-dense vs ~500 MB/s for cramjam.
"""

import pytest

from blobsql.snappy import SnappyError, decompress

# -- reference-compressed fixtures (cramjam.snappy.compress_raw) --------------

P2 = b"Hello, World!" * 100
P2_COMP = bytes.fromhex("940a3048656c6c6f2c20576f726c6421fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d00fe0d000d0d")

P3 = bytes(range(256)) * 4
P3_COMP = bytes.fromhex("8008f40501000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff000102030405fe0001fe0001fe0001fe0001fe0001fe0001fe0001fe0001fe0001fe0001fe0001e60001")

P4 = b"the quick brown fox jumps over the lazy dog. " * 50 + bytes(range(256))
P4_COMP = bytes.fromhex("ca137874686520717569636b2062726f776e20666f78206a756d7073206f76657220011f206c617a7920646f672e050efe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00fe2d00622d00f0ff000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")

P5 = b"abc123" * 1000
P5_COMP = bytes.fromhex("f02e14616263313233fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600fe0600a60600")

EMPTY_COMP = bytes.fromhex("00")


@pytest.mark.parametrize("comp,expected", [
    (EMPTY_COMP, b""),
    (P2_COMP, P2),
    (P3_COMP, P3),
    (P4_COMP, P4),
    (P5_COMP, P5),
])
def test_reference_fixtures(comp, expected):
    assert decompress(comp) == expected


# -- hand-crafted vectors (cross-validated against cramjam) -------------------

def _lit(bs):
    assert 1 <= len(bs) <= 60
    return bytes([(len(bs) - 1) << 2]) + bs


HAND_CRAFTED = [
    # copy-4, offset 4, length 8 over literal "abcd"
    (bytes([0x0C]) + _lit(b"abcd") + bytes([0x1F, 0x04, 0x00, 0x00, 0x00]),
     b"abcdabcdabcd"),
    # overlapping copy-2, offset 2, length 10 over literal "ab"
    (bytes([0x0C]) + _lit(b"ab") + bytes([0x26, 0x02, 0x00]),
     b"abababababab"),
    # copy-1 max length 11, offset 8 over literal "abcdefgh"
    (bytes([0x13]) + _lit(b"abcdefgh") + bytes([0x1D, 0x08]),
     b"abcdefghabcdefghabc"),
    # long literal, 1 extra length byte (70 x's)
    (bytes([0x46, 0xF0, 0x45]) + b"x" * 70, b"x" * 70),
    # long literal, 2 extra length bytes (300 y's); varint 300 = AC 02
    (bytes([0xAC, 0x02, 0xF4, 0x2B, 0x01]) + b"y" * 300, b"y" * 300),
    # copy-1 with high offset bits: offset 300 over a 300-byte literal,
    # total output 304 (preamble B0 02)
    (bytes([0xB0, 0x02, 0xF4, 0x2B, 0x01]) + bytes(range(256))
     + bytes(range(44)) + bytes([0x21, 0x2C]),
     bytes(range(256)) + bytes(range(44)) + bytes(range(4))),
]


@pytest.mark.parametrize("raw,expected", HAND_CRAFTED)
def test_hand_crafted(raw, expected):
    assert decompress(raw) == expected


# -- malformed input -----------------------------------------------------------

@pytest.mark.parametrize("raw", [
    b"",                                        # empty input
    bytes([0x80]),                              # truncated varint
    bytes([0x80, 0x80, 0x80, 0x80, 0x80, 0x01]),  # varint too long
    bytes([0x05, 0x08]) + b"ab",                # truncated literal
    bytes([0x05, 0x04]) + b"ab",                # length mismatch (5 vs 2)
    bytes([0x04, 0x0E, 0x0A, 0x00]),            # copy offset beyond output
    bytes([0x04, 0x0E, 0x00, 0x00]),            # zero copy offset
    bytes([0x04, 0x1D]),                        # truncated copy-1
    bytes([0x04, 0x0E, 0x0A]),                  # truncated copy-2
    bytes([0x0C, 0x1F, 0x04, 0x00]),            # truncated copy-4
])
def test_malformed(raw):
    with pytest.raises(SnappyError):
        decompress(raw)


def test_error_is_value_error():
    assert issubclass(SnappyError, ValueError)
