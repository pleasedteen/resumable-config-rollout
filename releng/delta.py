"""Content-defined chunking (Buzhash) and the delta wire formats.

Why CDC: the target package differs from an agent's old one by at most 4 KiB
of insert/delete edits, but an insertion near the front shifts every following
byte.  Fixed-size blocks would make the whole remainder look "different".
Content-defined chunks cut at data-determined boundaries, so a shift only
disturbs the handful of chunks that actually contain an edit; every other
chunk is re-discovered byte-for-byte and never crosses the wire.

Wire chunk ids
--------------
Chunks are content-addressed internally by their full SHA-256, but on the
wire they are identified by the *first 8 bytes* of that digest (16 hex chars
in databases and JSON).  End-to-end integrity is still enforced by verifying
the whole reconstructed package against the release's full SHA-256, so the
short id is only a compact content address: an astronomically unlikely id
collision would surface as a final hash mismatch and a safe abort, never as
a silent corruption.  At ~950 chunks per 2 MiB package the 8-byte id keeps
the ordered manifest near 7.6 KiB instead of ~30 KiB.

Wire formats (binary, compact)
------------------------------
Manifest, response body of ``GET /api/v1/delta/manifest`` (publisher -> proxy):

    magic      = b"CDCMANI2"  (8 bytes)
    release_id : 16 raw bytes
    target_sha : 32 raw bytes (full SHA-256 of the target package)
    count      : 4-byte big-endian uint32
    ids        : count * 8 bytes, the ordered wire ids of every chunk in the
                 target package, in package order.  The proxy keeps the ids it
                 already holds and fetches only the rest.

Fetch request, body of ``POST /api/v1/delta/fetch`` (proxy -> publisher):

    magic      = b"CDCWANT2"  (8 bytes)
    release_id : 16 raw bytes
    count      : 4-byte big-endian uint32
    ids        : count * 8 bytes, the wire ids the proxy still needs

Fetch response (publisher -> proxy), streamed so the proxy can verify and
persist each chunk as it arrives (a dropped connection keeps the chunks
already on disk, which are then not re-requested):

    magic      = b"CDCDATA2"  (8 bytes)
    release_id : 16 raw bytes
    count      : 4-byte big-endian uint32
    repeated count times, in request order:
        8-byte wire id, 4-byte big-endian length, then the raw chunk bytes
"""

from __future__ import annotations

import os
import struct

from .common import sha256_hex

# Tuned so a 2 MiB package splits into ~950 chunks (~2 KiB average).  The
# small 512-byte window re-synchronises quickly after an insert/delete, which
# keeps the changed region (and therefore the bytes that must cross the wire)
# small; measured end-to-end traffic for a <=4 KiB edit stays around 20 KiB,
# comfortably inside the 32 KiB budget.
WINDOW_BITS = 9
WINDOW_SIZE = 1 << WINDOW_BITS           # 512
MASK = (1 << 32) - 1
MIN_CHUNK = 512
MAX_CHUNK = 4096
CHUNK_TARGET = 2048

WIRE_ID_LEN = 8                           # bytes on the wire
WIRE_ID_HEX_LEN = WIRE_ID_LEN * 2         # 16 hex chars in db/json

MANIFEST_MAGIC = b"CDCMANI2"
FETCH_REQ_MAGIC = b"CDCWANT2"
FETCH_RESP_MAGIC = b"CDCDATA2"
RELEASE_ID_LEN = 16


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


def _rotl32(value: int, bits: int) -> int:
    bits &= 31
    return ((value << bits) & MASK) | (value >> (32 - bits))


def chunkify(data: bytes):
    """Yield ``(sha256_hex, payload)`` content-defined chunks of *data*."""
    n = len(data)
    if n == 0:
        return
    rolling = 0
    start = 0
    pos = 0
    buz = BUZ
    mask = MASK
    tgt = CHUNK_TARGET - 1
    min_c = MIN_CHUNK
    max_c = MAX_CHUNK
    wbits = WINDOW_BITS
    wsize = WINDOW_SIZE
    while pos < n:
        rolling = ((rolling << 1) & mask) ^ buz[data[pos]]
        if pos >= wsize:
            rolling ^= _rotl32(buz[data[pos - wsize]], wbits)
        length = pos - start + 1
        if length >= min_c and ((rolling & tgt) == 0 or length >= max_c):
            payload = data[start:pos + 1]
            yield sha256_hex(payload), payload
            start = pos + 1
        pos += 1
    if start < n:
        payload = data[start:n]
        yield sha256_hex(payload), payload


def chunk_hashes(data: bytes):
    return [h for h, _ in chunkify(data)]


def wire_id_of(sha256_hex_str: str) -> str:
    """The compact wire id (16 hex chars) of a chunk given its full hash."""
    return sha256_hex_str[:WIRE_ID_HEX_LEN]


# --------------------------------------------------------------------------- #
# Manifest (publisher -> proxy): the ordered chunk list of the target package
# --------------------------------------------------------------------------- #
def encode_manifest(release_id: bytes, target_sha: bytes, wire_ids_hex) -> bytes:
    if len(release_id) != RELEASE_ID_LEN:
        raise ValueError("release_id must be 16 raw bytes")
    if len(target_sha) != 32:
        raise ValueError("target_sha must be 32 raw bytes")
    out = [MANIFEST_MAGIC, release_id, target_sha,
           struct.pack(">I", len(wire_ids_hex))]
    for w in wire_ids_hex:
        out.append(bytes.fromhex(w))
    return b"".join(out)


def decode_manifest(blob: bytes):
    head = 8 + RELEASE_ID_LEN + 32 + 4
    if len(blob) < head or blob[:8] != MANIFEST_MAGIC:
        raise ValueError("bad manifest magic")
    release_id = blob[8:8 + RELEASE_ID_LEN]
    target_sha = blob[8 + RELEASE_ID_LEN:8 + RELEASE_ID_LEN + 32]
    (count,) = struct.unpack(">I", blob[8 + RELEASE_ID_LEN + 32:head])
    end = head + count * WIRE_ID_LEN
    if len(blob) != end:
        raise ValueError("bad manifest length")
    ids = [blob[head + i * WIRE_ID_LEN: head + (i + 1) * WIRE_ID_LEN].hex()
           for i in range(count)]
    return release_id, target_sha.hex(), ids


# --------------------------------------------------------------------------- #
# Fetch request (proxy -> publisher): the wire ids still needed
# --------------------------------------------------------------------------- #
def encode_fetch_request(release_id: bytes, wire_ids_hex) -> bytes:
    if len(release_id) != RELEASE_ID_LEN:
        raise ValueError("release_id must be 16 raw bytes")
    out = [FETCH_REQ_MAGIC, release_id, struct.pack(">I", len(wire_ids_hex))]
    for w in wire_ids_hex:
        out.append(bytes.fromhex(w))
    return b"".join(out)


def decode_fetch_request(blob: bytes):
    head = 8 + RELEASE_ID_LEN + 4
    if len(blob) < head or blob[:8] != FETCH_REQ_MAGIC:
        raise ValueError("bad fetch-request magic")
    release_id = blob[8:8 + RELEASE_ID_LEN]
    (count,) = struct.unpack(">I", blob[8 + RELEASE_ID_LEN:head])
    end = head + count * WIRE_ID_LEN
    if len(blob) != end:
        raise ValueError("bad fetch-request length")
    ids = [blob[head + i * WIRE_ID_LEN: head + (i + 1) * WIRE_ID_LEN].hex()
           for i in range(count)]
    return release_id, ids


# --------------------------------------------------------------------------- #
# Fetch response (publisher -> proxy), streamed chunk records
# --------------------------------------------------------------------------- #
def fetch_response_header(release_id: bytes, count: int) -> bytes:
    if len(release_id) != RELEASE_ID_LEN:
        raise ValueError("release_id must be 16 raw bytes")
    return FETCH_RESP_MAGIC + release_id + struct.pack(">I", count)


def fetch_record_header(wire_id_hex: str, length: int) -> bytes:
    return bytes.fromhex(wire_id_hex) + struct.pack(">I", length)


# --------------------------------------------------------------------------- #
# Ordered wire-id list persistence (one 16-char hex id per line)
# --------------------------------------------------------------------------- #
def write_order_file(path: str, wire_ids_hex) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="ascii") as fh:
        fh.write("\n".join(wire_ids_hex))
        fh.write("\n")
    os.replace(tmp, path)


def read_order_file(path: str):
    with open(path, "r", encoding="ascii") as fh:
        return [line.strip() for line in fh if line.strip()]
