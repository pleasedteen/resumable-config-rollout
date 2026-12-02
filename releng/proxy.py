"""Local proxy agent.

The proxy is independently startable/stoppable and keeps *all* of its state
under one data directory (SQLite + content-addressed files), so:

* a restart resumes an in-progress download from chunks already on disk;
* a rollback works with the publisher offline, because the pre-switch
  package is retained locally and the pointer swap is a local operation;
* business readers always get one complete, fully fsynced configuration --
  a package becomes "current" only by an atomic pointer rename.

Delta delivery is content-defined.  The agent downloads the target package's
ordered chunk manifest, keeps the chunks it already holds (from its old
package), and fetches only the missing ones, so a <=4 KiB edit moves just a
few small chunks.  Application-layer traffic is metered at the socket wrapper
and persisted after every exchange; the metered window runs from the poll
that triggers authorization to the activation-confirmation response, so the
32 KiB budget survives a proxy restart.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import shutil
import sqlite3
import struct
import sys
import threading
import time
from urllib.parse import urlparse

# allow ``python -I releng/proxy.py ...`` from anywhere
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

try:  # package-style invocation
    from . import common, delta
    from .common import (
        DEP_IDLE, DEP_DOWNLOADING, DEP_SWITCHED, DEP_ROLLED_BACK,
        json_dumps, json_loads, sha256_hex,
    )
    from .delta import (
        chunkify, wire_id_of, decode_manifest, encode_fetch_request,
        write_order_file, read_order_file,
    )
except ImportError:  # script-style invocation
    from releng import common, delta
    from releng.common import (
        DEP_IDLE, DEP_DOWNLOADING, DEP_SWITCHED, DEP_ROLLED_BACK,
        json_dumps, json_loads, sha256_hex,
    )
    from releng.delta import (
        chunkify, wire_id_of, decode_manifest, encode_fetch_request,
        write_order_file, read_order_file,
    )

POLL_TIMEOUT = 25.0
CONNECT_BACKOFF = (0.3, 3.0)

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS local_chunks (
    sha256 TEXT PRIMARY KEY,
    wire_id TEXT NOT NULL,
    relpath TEXT NOT NULL,
    size INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_local_wire ON local_chunks(wire_id);
CREATE TABLE IF NOT EXISTS releases (
    rid TEXT PRIMARY KEY,
    stage TEXT NOT NULL,
    target_sha TEXT,
    target_version TEXT,
    token TEXT,
    traffic_bytes INTEGER NOT NULL DEFAULT 0,
    receipt_acked INTEGER NOT NULL DEFAULT 0,
    switched_from_sha TEXT,
    switched_from_version TEXT,
    switched_at REAL,
    rollback_to_sha TEXT,
    rollback_to_version TEXT,
    rollback_at REAL,
    last_poll_ok REAL
);
CREATE TABLE IF NOT EXISTS pending_chunks (
    rid TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    wire_id TEXT NOT NULL,
    relpath TEXT NOT NULL,
    size INTEGER NOT NULL,
    PRIMARY KEY (rid, sha256)
);
CREATE INDEX IF NOT EXISTS idx_pending_wire ON pending_chunks(rid, wire_id);
"""


# --------------------------------------------------------------------------- #
# Metered socket: counts application-layer bytes in both directions
# --------------------------------------------------------------------------- #
class _CountingFile:
    def __init__(self, raw, counter):
        self._raw = raw
        self._counter = counter

    def read(self, *a):
        data = self._raw.read(*a)
        self._counter.add(len(data))
        return data

    def readline(self, *a):
        data = self._raw.readline(*a)
        self._counter.add(len(data))
        return data

    def readinto(self, buf):
        n = self._raw.readinto(buf)
        if n:
            self._counter.add(n)
        return n

    def __getattr__(self, name):
        return getattr(self._raw, name)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._raw.close()


class CountingSocket:
    """Socket decorator metering every byte sent or received."""

    def __init__(self, sock, counter):
        self._sock = sock
        self._counter = counter

    def send(self, data, flags=0):
        n = self._sock.send(data, flags)
        self._counter.add(n)
        return n

    def sendall(self, data, flags=0):
        self._sock.sendall(data, flags)
        self._counter.add(len(data))

    def recv(self, bufsize, flags=0):
        data = self._sock.recv(bufsize, flags)
        self._counter.add(len(data))
        return data

    def makefile(self, *args, **kwargs):
        return _CountingFile(self._sock.makefile(*args, **kwargs),
                             self._counter)

    def __getattr__(self, name):
        return getattr(self._sock, name)

    def close(self):
        self._sock.close()


class CountingHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host, port, counter, timeout=POLL_TIMEOUT):
        super().__init__(host, port, timeout=timeout)
        self._counter = counter

    def connect(self):
        super().connect()
        self.sock = CountingSocket(self.sock, self._counter)


class PersistedCounter:
    """Meters bytes straight into the durable per-release traffic total."""

    def __init__(self, store, rid):
        self.store = store
        self.rid = rid
        self.lock = threading.Lock()

    def add(self, n: int):
        if not n:
            return
        with self.lock:
            self.store.add_traffic(self.rid, n)


class _LocalCounter:
    """Counts a single exchange; folded into the budget only if it is the
    authorization-triggering poll."""

    def __init__(self):
        self.total = 0

    def add(self, n: int):
        self.total += n


# --------------------------------------------------------------------------- #
# Proxy store
# --------------------------------------------------------------------------- #
class ProxyStore:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.versions_dir = os.path.join(self.data_dir, "versions")
        self.chunks_dir = os.path.join(self.data_dir, "chunks")
        self.staging_dir = os.path.join(self.data_dir, "staging")
        os.makedirs(self.versions_dir, exist_ok=True)
        os.makedirs(self.chunks_dir, exist_ok=True)
        os.makedirs(self.staging_dir, exist_ok=True)
        self.db_path = os.path.join(self.data_dir, "proxy.sqlite3")
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.executescript(SCHEMA)
        self.conn.commit()
        self._ensure_meta()

    def close(self):
        self.conn.close()

    def _ensure_meta(self):
        defaults = {
            "proxy_id": "proxy-" + os.path.basename(self.data_dir),
            "current_sha": "",
            "current_version": "",
            "active_release": "",
        }
        for k, v in defaults.items():
            self.conn.execute(
                "INSERT OR IGNORE INTO meta(key,value) VALUES(?,?)", (k, v))
        self.conn.commit()

    # ---- meta ---------------------------------------------------------- #
    def meta_get(self, key):
        row = self.conn.execute(
            "SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def meta_set(self, key, value):
        self.conn.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value))
        self.conn.commit()

    def current(self):
        sha = self.meta_get("current_sha")
        ver = self.meta_get("current_version")
        if not sha:
            return None
        return {"sha256": sha, "version": ver,
                "path": os.path.join(self.versions_dir, sha + ".bin")}

    # ---- packages / chunks -------------------------------------------- #
    def import_local_package(self, src_path: str, version: str):
        with open(src_path, "rb") as fh:
            data = fh.read()
        sha = sha256_hex(data)
        dst = os.path.join(self.versions_dir, sha + ".bin")
        if not os.path.exists(dst):
            common.atomic_write_bytes(dst, data)
        self._store_chunks(data)
        if not self.current():
            self.meta_set("current_sha", sha)
            self.meta_set("current_version", version)
        common.fsync_dir(self.data_dir)
        return {"sha256": sha, "version": version, "size": len(data)}

    def _store_chunks(self, data: bytes):
        for chash, payload in chunkify(data):
            row = self.conn.execute(
                "SELECT 1 FROM local_chunks WHERE sha256=?",
                (chash,)).fetchone()
            if row:
                continue
            rel = os.path.join("chunks", chash + ".bin")
            common.atomic_write_bytes(os.path.join(self.data_dir, rel), payload)
            self.conn.execute(
                "INSERT OR IGNORE INTO local_chunks(sha256,wire_id,relpath,"
                "size) VALUES(?,?,?,?)",
                (chash, wire_id_of(chash), rel, len(payload)))
        self.conn.commit()

    def chunk_path_by_wire(self, rid: str, wire_id: str):
        row = self.conn.execute(
            "SELECT relpath FROM local_chunks WHERE wire_id=?",
            (wire_id,)).fetchone()
        if row:
            return os.path.join(self.data_dir, row["relpath"])
        row = self.conn.execute(
            "SELECT relpath FROM pending_chunks WHERE rid=? AND wire_id=?",
            (rid, wire_id)).fetchone()
        return os.path.join(self.data_dir, row["relpath"]) if row else None

    def held_wire_ids(self, rid: str):
        """Wire ids usable as delta base: every local chunk plus the chunks
        already staged for this release."""
        ids = {r["wire_id"] for r in
               self.conn.execute("SELECT wire_id FROM local_chunks")}
        ids |= {r["wire_id"] for r in
                self.conn.execute(
                    "SELECT wire_id FROM pending_chunks WHERE rid=?", (rid,))}
        return ids

    def save_pending_order(self, rid: str, wire_ids):
        path = os.path.join(self.staging_dir, rid, "order.list")
        write_order_file(path, wire_ids)

    def load_pending_order(self, rid: str):
        path = os.path.join(self.staging_dir, rid, "order.list")
        if not os.path.exists(path):
            return None
        return read_order_file(path)

    def promote_pending_chunks(self, rid: str):
        """Move fully-downloaded staging chunks into the shared chunk store."""
        for row in self.conn.execute(
                "SELECT sha256, wire_id, relpath, size FROM pending_chunks "
                "WHERE rid=?", (rid,)).fetchall():
            if self.conn.execute(
                    "SELECT 1 FROM local_chunks WHERE sha256=?",
                    (row["sha256"],)).fetchone():
                continue
            src = os.path.join(self.data_dir, row["relpath"])
            rel = os.path.join("chunks", row["sha256"] + ".bin")
            dst = os.path.join(self.data_dir, rel)
            with open(src, "rb") as fh:
                common.atomic_write_bytes(dst, fh.read())
            self.conn.execute(
                "INSERT OR IGNORE INTO local_chunks(sha256,wire_id,relpath,"
                "size) VALUES(?,?,?,?)",
                (row["sha256"], row["wire_id"], rel, row["size"]))
        self.conn.commit()

    # ---- release row --------------------------------------------------- #
    def join_release(self, rid: str):
        self.conn.execute(
            "INSERT OR IGNORE INTO releases(rid,stage) VALUES(?,?)",
            (rid, DEP_IDLE))
        self.conn.commit()
        self.meta_set("active_release", rid)

    def get_release(self, rid: str):
        row = self.conn.execute(
            "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
        return dict(row) if row else None

    def begin_authorization(self, msg: dict):
        rid = msg["release_id"]
        self.conn.execute(
            "INSERT INTO releases(rid,stage,target_sha,target_version,token,"
            "traffic_bytes,receipt_acked) VALUES(?,?,?,?,?,0,0) "
            "ON CONFLICT(rid) DO UPDATE SET stage=CASE WHEN releases.stage="
            "'ROLLED_BACK' THEN releases.stage ELSE excluded.stage END, "
            "target_sha=excluded.target_sha, "
            "target_version=excluded.target_version, token=excluded.token",
            (rid, DEP_DOWNLOADING, msg["package_sha256"], msg["version"],
             msg["token"]))
        self.conn.commit()
        self.meta_set("active_release", rid)

    def set_stage(self, rid: str, stage: str):
        self.conn.execute(
            "UPDATE releases SET stage=? WHERE rid=?", (stage, rid))
        self.conn.commit()

    def add_traffic(self, rid: str, n: int):
        self.conn.execute(
            "UPDATE releases SET traffic_bytes=traffic_bytes+? WHERE rid=?",
            (n, rid))
        self.conn.commit()

    def mark_poll_ok(self, rid: str):
        self.conn.execute(
            "UPDATE releases SET last_poll_ok=? WHERE rid=?",
            (time.time(), rid))
        self.conn.commit()

    def add_pending_chunk(self, rid: str, chash: str, wire_id: str,
                          data: bytes):
        rel = os.path.join("staging", rid, chash + ".part")
        full = os.path.join(self.data_dir, rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        common.atomic_write_bytes(full, data)
        self.conn.execute(
            "INSERT OR IGNORE INTO pending_chunks(rid,sha256,wire_id,relpath,"
            "size) VALUES(?,?,?,?,?)",
            (rid, chash, wire_id, rel, len(data)))
        self.conn.commit()

    def record_switch(self, rid: str, from_cur, target_sha: str,
                      target_version: str):
        # chunks of the new package become reusable local content, using the
        # publisher-provided order (no re-chunkifying of 2 MiB required)
        self.promote_pending_chunks(rid)
        self.conn.execute(
            "UPDATE releases SET stage=?, switched_from_sha=?, "
            "switched_from_version=?, switched_at=? WHERE rid=?",
            (DEP_SWITCHED,
             from_cur["sha256"] if from_cur else None,
             from_cur["version"] if from_cur else None,
             time.time(), rid))
        self.conn.commit()
        self.meta_set("current_sha", target_sha)
        self.meta_set("current_version", target_version)

    def mark_receipt_acked(self, rid: str):
        self.conn.execute(
            "UPDATE releases SET receipt_acked=1 WHERE rid=?", (rid,))
        self.conn.commit()

    def record_rollback(self, rid: str, target: dict):
        self.conn.execute(
            "UPDATE releases SET stage=?, rollback_to_sha=?, "
            "rollback_to_version=?, rollback_at=? WHERE rid=?",
            (DEP_ROLLED_BACK, target["sha256"], target["version"],
             time.time(), rid))
        self.conn.commit()
        self.meta_set("current_sha", target["sha256"])
        self.meta_set("current_version", target["version"])


# --------------------------------------------------------------------------- #
# Agent worker
# --------------------------------------------------------------------------- #
class ProxyAgent:
    def __init__(self, store: ProxyStore, publisher_url: str, log):
        self.store = store
        self.log = log
        parsed = urlparse(publisher_url)
        self.host = parsed.hostname
        self.port = parsed.port
        self.proxy_id = store.meta_get("proxy_id")
        self._stop = threading.Event()
        self.backoff = CONNECT_BACKOFF[0]

    def stop(self):
        self._stop.set()

    def _connection(self, counter=None):
        if counter is None:
            return http.client.HTTPConnection(self.host, self.port,
                                              timeout=POLL_TIMEOUT)
        return CountingHTTPConnection(self.host, self.port, counter)

    # ------------------------------------------------------------------ #
    def run(self):
        while not self._stop.is_set():
            rid = self.store.meta_get("active_release")
            if not rid:
                self._stop.wait(0.5)
                continue
            rel = self.store.get_release(rid)
            try:
                if rel["stage"] == DEP_DOWNLOADING:
                    # resume first: a restart may have left chunks on disk
                    self._execute_download(rid, rel)
                else:
                    self._poll(rid, rel)
                self.backoff = CONNECT_BACKOFF[0]
            except (OSError, http.client.HTTPException) as exc:
                self.log("publisher unreachable (%s); keep serving, retry "
                         "in %.1fs" % (exc, self.backoff))
                self._stop.wait(self.backoff)
                self.backoff = min(self.backoff * 2, CONNECT_BACKOFF[1])

    # ------------------------------------------------------------------ #
    def _poll(self, rid: str, rel: dict):
        body = {"release_id": rid, "proxy_id": self.proxy_id,
                "stage": rel["stage"]}
        if rel["stage"] == DEP_SWITCHED and not rel["receipt_acked"]:
            body["receipt"] = {
                "release_id": rid, "proxy_id": self.proxy_id,
                "token": rel["token"], "sha256": rel["target_sha"],
                "version": rel["target_version"], "at": time.time()}
        if rel["stage"] == DEP_ROLLED_BACK:
            body["rollback"] = {
                "from_sha": rel["switched_from_sha"],
                "to_sha": rel["rollback_to_sha"],
                "at": rel["rollback_at"]}
        # Meter this single poll; its bytes join the budget only if it is the
        # one that returns the switch authorization (window start).
        probe = _LocalCounter()
        conn = self._connection(probe)
        conn.request("POST", "/api/v1/poll", body=json_dumps(body),
                     headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        if resp.status >= 400:
            raise OSError("poll HTTP %s" % resp.status)
        msg = json_loads(data)
        self.store.mark_poll_ok(rid)
        if msg.get("type") == "AUTH":
            self.store.add_traffic(rid, probe.total)
            self.log("received switch token for %s -> %s (authorizing poll "
                     "metered %d bytes)" % (rid, msg["version"], probe.total))
            self.store.begin_authorization(msg)
            new_rel = self.store.get_release(rid)
            if new_rel["stage"] == DEP_DOWNLOADING:
                self._execute_download(rid, new_rel)
        else:
            # NOP (release paused/done/aborted, or no token due yet):
            # the server returned promptly, so pace ourselves to avoid a
            # request hot loop while remaining quick to pick up changes
            self._stop.wait(1.0)
            if msg.get("release_state") == "ABORTED":
                self.log("publisher aborted release %s (rollback "
                         "somewhere)" % rid)

    # ------------------------------------------------------------------ #
    @staticmethod
    def _read_exact(resp, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            piece = resp.read(n - len(buf))
            if not piece:
                raise OSError("connection closed mid-fetch (%d/%d bytes)"
                              % (len(buf), n))
            buf += piece
        return bytes(buf)

    def _get_manifest(self, rid: str, rel: dict, counter, headers):
        conn = self._connection(counter)
        conn.request("GET", "/api/v1/delta/manifest", headers=headers)
        resp = conn.getresponse()
        blob = resp.read()
        conn.close()
        if resp.status != 200:
            raise OSError("manifest HTTP %s: %s" % (resp.status, blob[:200]))
        _, target_sha, order = decode_manifest(blob)
        if target_sha != rel["target_sha"]:
            raise OSError("manifest target %s != authorized %s"
                          % (target_sha, rel["target_sha"]))
        self.store.save_pending_order(rid, order)
        return order

    def _fetch_missing(self, rid: str, missing, counter, headers):
        if not missing:
            return
        body = encode_fetch_request(bytes.fromhex(rid), missing)
        conn = self._connection(counter)
        conn.request("POST", "/api/v1/delta/fetch", body=body,
                     headers=dict(headers, **{
                         "Content-Type": "application/octet-stream"}))
        resp = conn.getresponse()
        if resp.status != 200:
            blob = resp.read()
            conn.close()
            raise OSError("fetch HTTP %s: %s" % (resp.status, blob[:200]))
        head = self._read_exact(
            resp, len(delta.FETCH_RESP_MAGIC) + delta.RELEASE_ID_LEN + 4)
        if not head.startswith(delta.FETCH_RESP_MAGIC):
            conn.close()
            raise OSError("bad fetch-response magic")
        (count,) = struct.unpack(">I", head[len(delta.FETCH_RESP_MAGIC)
                                            + delta.RELEASE_ID_LEN:])
        for _ in range(count):
            rec = self._read_exact(resp, delta.WIRE_ID_LEN + 4)
            wire_id = rec[:delta.WIRE_ID_LEN].hex()
            (length,) = struct.unpack(">I", rec[delta.WIRE_ID_LEN:])
            payload = self._read_exact(resp, length)
            chash = sha256_hex(payload)
            if wire_id_of(chash) != wire_id:
                conn.close()
                raise OSError("chunk wire-id mismatch for %s" % wire_id)
            # verified -> durable before the next chunk is read, so a dropped
            # connection never loses already-checked progress
            self.store.add_pending_chunk(rid, chash, wire_id, payload)
        conn.close()

    # ------------------------------------------------------------------ #
    def _execute_download(self, rid: str, rel: dict):
        counter = PersistedCounter(self.store, rid)
        headers = {"X-Release": rid, "X-Proxy": self.proxy_id,
                   "X-Token": rel["token"]}

        # 1) ordered chunk manifest of the target; a restart reuses the one
        #    already on disk instead of re-downloading it
        order = self.store.load_pending_order(rid)
        if order is None:
            order = self._get_manifest(rid, rel, counter, headers)
            self.log("delta: manifest %d chunk(s) for %s" % (len(order), rid))

        # 2) fetch only the chunks not already held locally or staged
        held = self.store.held_wire_ids(rid)
        missing = [w for w in order if w not in held]
        if missing:
            self.log("delta: fetching %d missing chunk(s) for %s"
                     % (len(missing), rid))
        self._fetch_missing(rid, missing, counter, headers)

        # 3) reconstruct the full target package in manifest order and
        #    verify it end to end against the authorized hash
        pieces = []
        for wire_id in order:
            path = self.store.chunk_path_by_wire(rid, wire_id)
            if not path or not os.path.exists(path):
                raise OSError("missing chunk after download: %s" % wire_id)
            with open(path, "rb") as fh:
                pieces.append(fh.read())
        target = b"".join(pieces)
        if sha256_hex(target) != rel["target_sha"]:
            raise OSError("reconstructed package hash mismatch; aborting "
                          "switch, current config untouched")
        target_path = os.path.join(
            self.store.versions_dir, rel["target_sha"] + ".bin")
        common.atomic_write_bytes(target_path, target)

        # 4) exactly-once forward switch, guarded by durable stage
        fresh = self.store.get_release(rid)
        if fresh["stage"] != DEP_DOWNLOADING:
            self.log("stage is %s, skip duplicate switch" % fresh["stage"])
            return
        before = self.store.current()
        self.store.record_switch(rid, before, rel["target_sha"],
                                 rel["target_version"])
        self.log("switched %s: %s -> %s" % (
            self.proxy_id,
            before["version"] if before else "<none>",
            rel["target_version"]))

        # 5) durable receipt (retried across outages; idempotent server side)
        self._send_receipt(rid, rel, counter)

    def _send_receipt(self, rid: str, rel: dict, counter):
        receipt = {
            "release_id": rid, "proxy_id": self.proxy_id,
            "token": rel["token"], "sha256": rel["target_sha"],
            "version": rel["target_version"], "at": time.time()}
        headers = {"Content-Type": "application/json",
                   "X-Release": rid, "X-Proxy": self.proxy_id,
                   "X-Token": rel["token"]}
        while not self._stop.is_set():
            try:
                conn = self._connection(counter)
                conn.request("POST", "/api/v1/receipt",
                             body=json_dumps(receipt), headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                conn.close()
                if resp.status == 200:
                    self.store.mark_receipt_acked(rid)
                    self.log("receipt accepted for %s; total metered "
                             "traffic=%d bytes" % (
                                 rid, self.store.get_release(rid)[
                                     "traffic_bytes"]))
                    return
                raise OSError("receipt HTTP %s" % resp.status)
            except (OSError, http.client.HTTPException) as exc:
                self.log("receipt not deliverable (%s); retry in %.1fs" % (
                    exc, self.backoff))
                self._stop.wait(self.backoff)
                self.backoff = min(self.backoff * 2, CONNECT_BACKOFF[1])


# --------------------------------------------------------------------------- #
# Local administrative commands (work with the publisher offline)
# --------------------------------------------------------------------------- #
def cmd_rollback(store: ProxyStore):
    rid = store.meta_get("active_release")
    if not rid:
        raise SystemExit("no active release on this proxy")
    rel = store.get_release(rid)
    if rel["stage"] != DEP_SWITCHED:
        raise SystemExit(
            "rollback only valid after a forward switch; stage=%s"
            % rel["stage"])
    from_sha = rel["switched_from_sha"]
    if not from_sha:
        raise SystemExit("no pre-switch package recorded; nothing to "
                         "roll back to")
    target_path = os.path.join(store.versions_dir, from_sha + ".bin")
    if not os.path.exists(target_path):
        raise SystemExit("pre-switch package %s is missing on disk" % from_sha)
    target = {"sha256": from_sha,
              "version": rel["switched_from_version"]}
    store.record_rollback(rid, target)
    print(json.dumps({"ok": True, "release": rid,
                      "rolled_back_to": target}, indent=2))


def cmd_status(store: ProxyStore):
    cur = store.current()
    rid = store.meta_get("active_release")
    out = {"proxy_id": store.meta_get("proxy_id"),
           "current": cur, "active_release": rid}
    if rid:
        rel = store.get_release(rid)
        out["release"] = rel
    print(json.dumps(out, indent=2))


def cmd_read_config(store: ProxyStore, out_path: str = None):
    cur = store.current()
    if cur is None:
        raise SystemExit("no configuration loaded")
    if out_path:
        shutil.copyfile(cur["path"], out_path)
        print("wrote %s (%d bytes, sha256=%s, version=%s)" % (
            out_path, os.path.getsize(out_path), cur["sha256"],
            cur["version"]))
    else:
        with open(cur["path"], "rb") as fh:
            shutil.copyfileobj(fh, sys.stdout.buffer)


def main(argv=None):
    ap = argparse.ArgumentParser(prog="releng.proxy")
    sub = ap.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run the proxy agent loop")
    run.add_argument("--data", required=True)
    run.add_argument("--publisher", default="http://127.0.0.1:8080")
    run.add_argument("--proxy-id")

    load = sub.add_parser("load-local",
                          help="load a config package from a local file")
    load.add_argument("--data", required=True)
    load.add_argument("--path", required=True)
    load.add_argument("--version", required=True)

    join = sub.add_parser("join", help="subscribe to a release id")
    join.add_argument("--data", required=True)
    join.add_argument("--release", required=True)

    for name in ("rollback", "status"):
        p = sub.add_parser(name)
        p.add_argument("--data", required=True)

    rd = sub.add_parser("read-config",
                        help="emit the complete current effective config")
    rd.add_argument("--data", required=True)
    rd.add_argument("--out")

    args = ap.parse_args(argv)
    store = ProxyStore(args.data)

    if args.cmd == "run":
        if args.proxy_id:
            store.meta_set("proxy_id", args.proxy_id)
        logf = open(os.path.join(args.data, "proxy.log"), "a")

        def log(line):
            logf.write("[%s] %s\n" % (time.strftime("%H:%M:%S"), line))
            logf.flush()

        agent = ProxyAgent(store, args.publisher, log)
        import signal
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: agent.stop())
        log("proxy %s starting, publisher=%s" % (
            store.meta_get("proxy_id"), args.publisher))
        try:
            agent.run()
        finally:
            log("proxy stopped")
            store.close()
    elif args.cmd == "load-local":
        print(json.dumps(store.import_local_package(
            args.path, args.version), indent=2))
        store.close()
    elif args.cmd == "join":
        store.join_release(args.release)
        print(json.dumps({"ok": True, "joined": args.release}, indent=2))
        store.close()
    elif args.cmd == "rollback":
        cmd_rollback(store)
        store.close()
    elif args.cmd == "status":
        cmd_status(store)
        store.close()
    elif args.cmd == "read-config":
        cmd_read_config(store, args.out)
        store.close()


if __name__ == "__main__":
    main()
