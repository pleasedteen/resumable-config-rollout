"""Shared helpers: atomic writes, hashing, JSON envelopes, HTTP helpers.

Everything here only uses the Python standard library so the whole system
can be run with an untrusted interpreter invocation (``python -I``).
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from typing import Any, Optional


# --------------------------------------------------------------------------- #
# Hashing / content addressing
# --------------------------------------------------------------------------- #
def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_file(path: str, buf_size: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            block = fh.read(buf_size)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def digest_size() -> int:
    return 32


# --------------------------------------------------------------------------- #
# Atomic filesystem operations
# --------------------------------------------------------------------------- #
def atomic_write_bytes(path: str, data: bytes) -> None:
    """Write *data* to *path* atomically (temp file + fsync + rename)."""
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".tmp-", suffix=".part")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def atomic_write_text(path: str, text: str) -> None:
    atomic_write_bytes(path, text.encode("utf-8"))


def atomic_write_json(path: str, obj: Any) -> None:
    atomic_write_text(path, json.dumps(obj, indent=2, sort_keys=True))


def fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# --------------------------------------------------------------------------- #
# JSON envelope (small control messages only)
# --------------------------------------------------------------------------- #
def json_dumps(obj: Any) -> bytes:
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


def json_loads(data: bytes) -> Any:
    return json.loads(data.decode("utf-8"))


def read_json_body(handler, max_len: int = 4 * 1024 * 1024) -> Any:
    length = int(handler.headers.get("Content-Length", "0"))
    if length <= 0:
        return None
    if length > max_len:
        raise ValueError("request body too large")
    return json_loads(handler.rfile.read(length))


# --------------------------------------------------------------------------- #
# State machine vocabulary shared by publisher and proxy
# --------------------------------------------------------------------------- #
# Release-level states
REL_PENDING = "PENDING"        # created, not started
REL_ACTIVE = "ACTIVE"          # authorizations may flow (subject to pause)
REL_PAUSED = "PAUSED"          # no *new* authorizations; old tokens valid
REL_ABORTED = "ABORTED"        # a rollback was reported; no new authorizations
REL_DONE = "DONE"              # every proxy confirmed the new version
REL_RECALLING = "RECALLING"    # recall accepted; awaiting proxy confirmations
REL_RECALLED = "RECALLED"      # recall accepted and every proxy reconciled

# Per-proxy (assignment) states
AS_PENDING = "PENDING"
AS_AUTHORIZED = "AUTHORIZED"
AS_CONFIRMED = "CONFIRMED"
AS_ROLLED_BACK = "ROLLED_BACK"
AS_RECALL_PENDING = "RECALL_PENDING"  # recall sent, actual state unconfirmed
AS_RECALLED = "RECALLED"              # proxy confirmed it is back on its config

# Proxy-side deployment states
DEP_IDLE = "IDLE"
DEP_DOWNLOADING = "DOWNLOADING"
DEP_SWITCHED = "SWITCHED"
DEP_ROLLED_BACK = "ROLLED_BACK"
DEP_RECALLED = "RECALLED"


def now_ts() -> float:
    import time
    return time.time()


def get_param(handler, name: str, default: Optional[str] = None) -> Optional[str]:
    parsed = handler.parsed_query
    return parsed.get(name, [default])[0] if parsed else default
