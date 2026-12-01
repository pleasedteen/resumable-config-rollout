"""Content-defined chunking (Buzhash) and the delta manifest wire format.

Why CDC: the new package differs from the old one by at most 4 KiB of
insert/delete operations, but an insertion in the middle shifts every
following byte.  Fixed-size blocks would make the whole remainder look
"different".  Content-defined chunks cut at data-determined boundaries, so
the shift only affects the 1-3 chunks that actually contain the edits; all
other chunks are re-discovered byte-for-byte and need not be transferred.

Wire formats (all binary, compact; hex hashes are 32 bytes raw on the wire)
--------------------------------------------------------------------------
Manifest, request body of ``/api/v1/delta/offer`` (proxy -> publisher):

    magic  = b"CDCOFFER1"  (9 bytes)
    release_id : 16-byte raw
    count      : 4-byte big-endian uint32 (chunks the proxy already has)
    hashes     : count * 32 bytes raw SHA-256

Manifest, response body of ``/api/v1/delta/offer`` (publisher -> proxy):

    magic  = b"CDCMANIF1"  (9 bytes)
    release_id : 16-byte raw
    count      : 4-byte big-endian uint32 (chunks needed to rebuild new pkg)
    repeated count times:
        32-byte raw chunk SHA-256, in *package order* (the full ordered
        chunk list of the target package; the proxy already holds some of
        them and only fetches the rest).  Persisting this list lets the
        proxy register every chunk without ever re-chunkifying a package.

Chunk bodies are fetched individually from ``/api/v1/chunk/<hash>`` and are
raw bytes, one chunk per response.
"""

from __future__ import annotations

import os
import struct

from .common import sha256_hex

# Tuned so the offer manifest for a 2 MiB package stays well under 128 KiB:
# ~2 MiB / 8 KiB average => ~256 chunks * 32 B ~= 8 KiB of hashes.
WINDOW_BITS = 13
WINDOW_SIZE = 1 << WINDOW_BITS          # 8192
MASK = (1 << 32) - 1
MIN_CHUNK = 1536
MAX_CHUNK = 12288
CHUNK_TARGET = WINDOW_SIZE

OFFER_MAGIC = b"CDCOFFER1"
MANIFEST_MAGIC = b"CDCMANIF1"
HASH_LEN = 32


# Deterministic pseudo-random byte -> uint32 table (no randomness at runtime).
def _build_buz_table():
    table = []
    state = 0x12345678
    for _ in range(256):
        # xorshift32
        state ^= (state << 13) & MASK
        state ^= state >> 17
        state ^= (state << 5) & MASK
        state &= MASK
        table.append(state or 0x9E3779B9)
    return table


BUZ = _build_buz_table()


def chunkify(data: bytes):
    """Yield ``(sha256_hex, payload)`` content-defined chunks of *data*."""
    n = len(data)
    if n == 0:
        return
    rolling = 0
    start = 0
    pos = 0
    while pos < n:
        b = data[pos]
        rolling = ((rolling << 1) & MASK) ^ BUZ[b]
        if pos >= WINDOW_SIZE:
            out_byte = data[pos - WINDOW_SIZE]
            rolling ^= _rotl32(BUZ[out_byte], WINDOW_BITS)
        length = pos - start + 1
        if length >= MIN_CHUNK and (
            (rolling & (CHUNK_TARGET - 1)) == 0 or length >= MAX_CHUNK
        ):
            payload = data[start:pos + 1]
            yield sha256_hex(payload), payload
            start = pos + 1
        pos += 1
    if start < n:
        payload = data[start:n]
        yield sha256_hex(payload), payload


def chunk_hashes(data: bytes):
    return [h for h, _ in chunkify(data)]


def _rotl32(value: int, bits: int) -> int:
    bits &= 31
    return ((value << bits) & MASK) | (value >> (32 - bits))


# --------------------------------------------------------------------------- #
# Wire encoding / decoding
# --------------------------------------------------------------------------- #
def encode_offer(release_id: bytes, have_hex_hashes) -> bytes:
    if len(release_id) != 16:
        raise ValueError("release_id must be 16 raw bytes")
    out = [OFFER_MAGIC, release_id, struct.pack(">I", len(have_hex_hashes))]
    for h in have_hex_hashes:
        out.append(bytes.fromhex(h))
    return b"".join(out)


def decode_offer(blob: bytes):
    if len(blob) < 9 + 16 + 4 or blob[:9] != OFFER_MAGIC:
        raise ValueError("bad offer magic")
    release_id = blob[9:25]
    (count,) = struct.unpack(">I", blob[25:29])
    end = 29 + count * HASH_LEN
    if len(blob) != end:
        raise ValueError("bad offer length")
    hashes = [blob[29 + i * HASH_LEN: 29 + (i + 1) * HASH_LEN].hex()
              for i in range(count)]
    return release_id, hashes


def encode_manifest(release_id: bytes, needed_hex_hashes) -> bytes:
    if len(release_id) != 16:
        raise ValueError("release_id must be 16 raw bytes")
    out = [MANIFEST_MAGIC, release_id,
           struct.pack(">I", len(needed_hex_hashes))]
    for h in needed_hex_hashes:
        out.append(bytes.fromhex(h))
    return b"".join(out)


def decode_manifest(blob: bytes):
    if len(blob) < 9 + 16 + 4 or blob[:9] != MANIFEST_MAGIC:
        raise ValueError("bad manifest magic")
    release_id = blob[9:25]
    (count,) = struct.unpack(">I", blob[25:29])
    end = 29 + count * HASH_LEN
    if len(blob) != end:
        raise ValueError("bad manifest length")
    hashes = [blob[29 + i * HASH_LEN: 29 + (i + 1) * HASH_LEN].hex()
              for i in range(count)]
    return release_id, hashes


# --------------------------------------------------------------------------- #
# Ordered chunk-list persistence (one hex hash per line)
# --------------------------------------------------------------------------- #
def write_order_file(path: str, hashes) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="ascii") as fh:
        fh.write("\n".join(hashes))
        fh.write("\n")
    os.replace(tmp, path)


def read_order_file(path: str):
    with open(path, "r", encoding="ascii") as fh:
        return [line.strip() for line in fh if line.strip()]
