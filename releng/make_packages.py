"""Generate the ~2 MiB incompressible sample packages for the acceptance.

Layout
------
* ``target.bin`` -- exactly 2 MiB of pseudo-random bytes (incompressible).
* ``old_a.bin`` / ``old_b.bin`` -- two *different* old packages, each meant to
  be pre-installed on its own agent only.  Reaching the target from either one
  needs exactly one *front insertion* and one *middle deletion* whose
  inserted+deleted bytes total at most 4 KiB.
* ``old_c.bin`` -- an unrelated 2 MiB package that shares no chunks with the
  target, modelling an agent with no usable delta baseline (full delivery).
* ``meta.json`` -- hashes, sizes, incompressibility ratios and the edit
  scripts, so the test can independently replay every edit and verify the
  4 KiB budget.

Construction: ``old_x`` is the target with a 2048-byte front window removed
and 2048 fresh random bytes inserted in the middle.  Going ``old_x -> target``
therefore re-inserts the front window (front insertion) and drops the middle
blob (middle deletion): 2048 + 2048 = 4096 bytes, exactly the 4 KiB budget.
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
FRONT_LEN = 2048          # bytes removed near the front of the target
MID_LEN = 2048            # random bytes inserted in the middle

SEEDS = {
    "target": b"releng-target-v2-seed",
    "old_c": b"releng-oldc-v2-seed",
    "ins_a": b"releng-ins-a-v2",
    "ins_b": b"releng-ins-b-v2",
}

# (old name, front offset removed, middle insert offset, insert seed key)
OLD_SPECS = [
    ("old_a", 4096, SIZE // 2, "ins_a"),
    ("old_b", 8192, 3 * SIZE // 4, "ins_b"),
]


def incompressible_blob(size: int, seed: bytes) -> bytes:
    """Deterministic high-entropy bytes: SHA-256 chaining."""
    out = bytearray()
    block = seed
    while len(out) < size:
        block = hashlib.sha256(block + len(out).to_bytes(8, "big")).digest()
        out.extend(block)
    return bytes(out[:size])


def make_old(target: bytes, front_off: int, mid_off: int, ins: bytes) -> bytes:
    """Target minus a front window, plus a random middle blob."""
    assert front_off + FRONT_LEN <= mid_off < SIZE
    old = (target[:front_off]
           + target[front_off + FRONT_LEN:mid_off]
           + ins
           + target[mid_off:])
    assert len(old) == SIZE
    return old


def ratio(blob: bytes):
    comp = zlib.compress(blob, 9)
    return len(comp), round(len(comp) / len(blob), 4)


def main(argv=None):
    ap = argparse.ArgumentParser(prog="releng.make_packages")
    ap.add_argument("--out", required=True, help="output directory")
    args = ap.parse_args(argv)
    os.makedirs(args.out, exist_ok=True)

    target = incompressible_blob(SIZE, SEEDS["target"])
    old_c = incompressible_blob(SIZE, SEEDS["old_c"])

    def write(name, data):
        path = os.path.join(args.out, name)
        with open(path, "wb") as fh:
            fh.write(data)
        return path

    write("target.bin", target)
    write("old_c.bin", old_c)

    t_comp, t_ratio = ratio(target)
    c_comp, c_ratio = ratio(old_c)
    meta = {
        "size": SIZE,
        "budget_bytes": EDIT_BUDGET,
        "target": {
            "file": "target.bin", "version": "v2.0.0",
            "size": SIZE, "sha256": hashlib.sha256(target).hexdigest(),
            "zlib9_size": t_comp, "zlib9_ratio": t_ratio,
        },
        "olds": {},
    }

    for name, front_off, mid_off, ins_key in OLD_SPECS:
        ins = incompressible_blob(MID_LEN, SEEDS[ins_key])
        old = make_old(target, front_off, mid_off, ins)
        write(name + ".bin", old)
        o_comp, o_ratio = ratio(old)
        # old -> target: re-insert the front window at front_off, delete the
        # middle blob.  Listed in the order a replay must apply them (the
        # deletion sits at a higher offset, so it is applied first).
        meta["olds"][name] = {
            "file": name + ".bin",
            "version": "v1.0.0-" + name[-1],
            "size": SIZE,
            "sha256": hashlib.sha256(old).hexdigest(),
            "zlib9_size": o_comp,
            "zlib9_ratio": o_ratio,
            "baseline": True,
            "edits": [
                {"region": "middle", "op": "delete",
                 "offset": mid_off - FRONT_LEN, "length": MID_LEN},
                {"region": "front", "op": "insert",
                 "offset": front_off, "length": FRONT_LEN},
            ],
            "insert_plus_delete": FRONT_LEN + MID_LEN,
        }

    meta["olds"]["old_c"] = {
        "file": "old_c.bin", "version": "v1.0.0-c",
        "size": SIZE, "sha256": hashlib.sha256(old_c).hexdigest(),
        "zlib9_size": c_comp, "zlib9_ratio": c_ratio,
        "baseline": False,   # no usable delta baseline -> full delivery
        "edits": [],
        "insert_plus_delete": None,
    }

    with open(os.path.join(args.out, "meta.json"), "w") as fh:
        json.dump(meta, fh, indent=2)
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
