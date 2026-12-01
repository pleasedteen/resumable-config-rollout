"""Generate the ~2 MiB incompressible sample package pair.

Layout
------
* ``old.bin`` / ``new.bin`` -- exactly 2 MiB each, pseudo-random bytes so
  they cannot be meaningfully compressed (a zlib sanity check is printed
  and asserted by the test suite).
* ``meta.json`` -- hashes, sizes and the edit budget proof.

The new package is derived from the old one with two edit regions, one near
the front and one in the middle.  Each region performs an equal number of
inserted and deleted bytes, so total inserted+deleted bytes stay at or under
4096 (the requirement's budget) and the file length is unchanged.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import zlib

# allow ``python -I releng/make_packages.py ...`` from anywhere
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

SIZE = 2 * 1024 * 1024
EDIT_BUDGET = 4096


def incompressible_blob(size: int, seed: bytes) -> bytes:
    """Deterministic high-entropy bytes: SHA-256 chaining."""
    out = bytearray()
    block = seed
    while len(out) < size:
        block = hashlib.sha256(block + len(out).to_bytes(8, "big")).digest()
        out.extend(block)
    return bytes(out[:size])


def splice(data: bytes, offset: int, delete_len: int, insert: bytes):
    assert offset + delete_len <= len(data)
    edited = data[:offset] + insert + data[offset + delete_len:]
    # keep total length constant by construction
    return edited[: len(data)] if len(edited) > len(data) else edited


def main(argv=None):
    ap = argparse.ArgumentParser(prog="releng.make_packages")
    ap.add_argument("--out", required=True, help="output directory")
    ap.add_argument("--edit-total", type=int, default=2048,
                    help="inserted+deleted bytes per edit region "
                         "(default 2048; two regions => 4096 total)")
    ap.add_argument("--seed", default="releng-base-v1-seed",
                    help="base seed; a different seed yields a distinct, "
                         "incompressible package whose chunks are new")
    ap.add_argument("--old-name", default="old.bin")
    ap.add_argument("--new-name", default="new.bin")
    args = ap.parse_args(argv)

    os.makedirs(args.out, exist_ok=True)
    per_region = args.edit_total
    if per_region * 2 > EDIT_BUDGET:
        raise SystemExit("edits would exceed the 4096 byte budget")
    half = per_region // 2  # insert == delete per region

    old = incompressible_blob(SIZE, args.seed.encode())
    # Inserted material is independently random (also incompressible).
    ins1 = incompressible_blob(half, b"releng-insert-front")
    ins2 = incompressible_blob(half, b"releng-insert-middle")

    edited = splice(old, 4096, half, ins1)               # front region
    edited = splice(edited, SIZE // 2, half, ins2)       # middle region
    new = edited
    assert len(new) == SIZE

    old_path = os.path.join(args.out, args.old_name)
    new_path = os.path.join(args.out, args.new_name)
    with open(old_path, "wb") as fh:
        fh.write(old)
    with open(new_path, "wb") as fh:
        fh.write(new)

    # verify / report incompressibility and the edit budget independently
    def ratio(blob):
        comp = zlib.compress(blob, 9)
        return len(comp), len(comp) / len(blob)

    old_comp, old_r = ratio(old)
    new_comp, new_r = ratio(new)
    meta = {
        "old": {
            "file": "old.bin", "version": "v1.0.0",
            "size": SIZE, "sha256": hashlib.sha256(old).hexdigest(),
            "zlib9_size": old_comp, "zlib9_ratio": round(old_r, 4),
        },
        "new": {
            "file": "new.bin", "version": "v2.0.0",
            "size": SIZE, "sha256": hashlib.sha256(new).hexdigest(),
            "zlib9_size": new_comp, "zlib9_ratio": round(new_r, 4),
        },
        "edits": [
            {"offset": 4096, "inserted": half, "deleted": half,
             "region": "front"},
            {"offset": SIZE // 2, "inserted": half, "deleted": half,
             "region": "middle"},
        ],
        "inserted_plus_deleted_bytes": per_region * 2,
        "budget_bytes": EDIT_BUDGET,
        "within_budget": per_region * 2 <= EDIT_BUDGET,
    }
    with open(os.path.join(args.out, "meta.json"), "w") as fh:
        json.dump(meta, fh, indent=2)
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
