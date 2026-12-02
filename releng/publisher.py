"""Publisher / release controller.

Responsibilities
----------------
* Accept configuration packages (content-addressed, stored on local disk,
  metadata in SQLite) and create releases with an ordered batch plan.
* Authorize one batch at a time: a proxy in batch N+1 only receives a switch
  token after every proxy in batches 0..N has confirmed the new version.
* Pause freezes *new* authorizations only; tokens already issued stay valid.
* Recall (withdraw a release) is durable and immediate: no new token for the
  current or any later batch, and a restart never resumes issuing them.
  Tokens already handed out cannot authorize a switch once recall is
  persistent: the proxy checks the durable withdraw flag before switching,
  and the publisher refuses delta/offer/chunk requests for a recalled
  assignment.
* All state is fsynced to SQLite, so a replacement process started against
  the same data directory takes over the identical release (tokens included).
* A rollback reported by any proxy aborts the release: no new tokens are
  issued, existing tokens remain valid (they are receipts of the past).

Recall reconciliation
--------------------
Each assignment that was already ``AUTHORIZED``/``CONFIRMED`` becomes
``RECALL_PENDING`` at the moment the recall commits. A proxy that had not
switched yet just reports ``recall`` with its unchanged current package; a
proxy that had switched restores the exact package/version it was on before
the switch and reports that too (also when its receipt never arrived).
The state only becomes ``RECALLED`` when that report comes back; a proxy
that stays silent remains ``RECALL_PENDING`` (shown as 等待处理/offline).
Because the pending flag and the rollback target live in the proxy's own
SQLite, this survives restarts on both sides and needs only polling to
converge.

Run ``python -m releng.publisher --help`` for the command line.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sqlite3
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

# allow ``python -I releng/publisher.py ...`` from anywhere
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

try:  # package-style invocation (python -m releng.publisher)
    from . import common, delta
    from .common import (
        REL_PENDING, REL_ACTIVE, REL_PAUSED, REL_ABORTED, REL_DONE,
        REL_RECALLING, REL_RECALLED,
        AS_PENDING, AS_AUTHORIZED, AS_CONFIRMED, AS_ROLLED_BACK,
        AS_RECALL_PENDING, AS_RECALLED,
        json_dumps, json_loads,
    )
    from .delta import chunkify, decode_offer, encode_manifest
except ImportError:  # script-style invocation (python -I releng/publisher.py)
    from releng import common, delta
    from releng.common import (
        REL_PENDING, REL_ACTIVE, REL_PAUSED, REL_ABORTED, REL_DONE,
        REL_RECALLING, REL_RECALLED,
        AS_PENDING, AS_AUTHORIZED, AS_CONFIRMED, AS_ROLLED_BACK,
        AS_RECALL_PENDING, AS_RECALLED,
        json_dumps, json_loads,
    )
    from releng.delta import chunkify, decode_offer, encode_manifest

OFFLINE_AFTER_SECONDS = float(os.environ.get("RELENG_OFFLINE_SECONDS", "15"))
# keep the server-side poll shorter than the client's socket timeout and,
# ideally, shorter than the offline threshold so dead connections are
# detected and stop refreshing last_seen promptly
LONG_POLL_SECONDS = float(os.environ.get("RELENG_LONGPOLL_SECONDS", "12"))

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS packages (
    sha256 TEXT PRIMARY KEY,
    version TEXT NOT NULL,
    size INTEGER NOT NULL,
    relpath TEXT NOT NULL,
    order_relpath TEXT,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS chunks (
    sha256 TEXT PRIMARY KEY,
    relpath TEXT NOT NULL,
    size INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS releases (
    rid TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    package_sha256 TEXT NOT NULL,
    version TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    rollback_note TEXT,
    recalled_at REAL,
    recall_note TEXT
);
CREATE TABLE IF NOT EXISTS assignments (
    rid TEXT NOT NULL,
    proxy_id TEXT NOT NULL,
    batch_index INTEGER NOT NULL,
    state TEXT NOT NULL,
    token TEXT,
    authorized_at REAL,
    confirmed_sha256 TEXT,
    confirmed_version TEXT,
    confirmed_at REAL,
    last_seen REAL,
    rollback_from TEXT,
    rollback_to TEXT,
    rollback_at REAL,
    recall_from TEXT,
    recall_to TEXT,
    recall_acked_at REAL,
    PRIMARY KEY (rid, proxy_id)
);
"""


# --------------------------------------------------------------------------- #
# Persistent store
# --------------------------------------------------------------------------- #
class PublisherStore:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.pkg_dir = os.path.join(self.data_dir, "packages")
        self.chunk_dir = os.path.join(self.data_dir, "chunks")
        os.makedirs(self.pkg_dir, exist_ok=True)
        os.makedirs(self.chunk_dir, exist_ok=True)
        self.db_path = os.path.join(self.data_dir, "publisher.sqlite3")
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        self._migrate()
        self.conn.commit()
        # pinged whenever a mutation happens; long polls wait on it
        self.changed = threading.Event()

    def _migrate(self):
        cols = {r["name"] for r in self.conn.execute(
            "PRAGMA table_info(packages)")}
        if "order_relpath" not in cols:
            self.conn.execute(
                "ALTER TABLE packages ADD COLUMN order_relpath TEXT")
        rcols = {r["name"] for r in self.conn.execute(
            "PRAGMA table_info(releases)")}
        for name, decl in (("recalled_at", "REAL"), ("recall_note", "TEXT")):
            if name not in rcols:
                self.conn.execute(
                    "ALTER TABLE releases ADD COLUMN %s %s" % (name, decl))
        acols = {r["name"] for r in self.conn.execute(
            "PRAGMA table_info(assignments)")}
        for name, decl in (("recall_from", "TEXT"), ("recall_to", "TEXT"),
                           ("recall_acked_at", "REAL")):
            if name not in acols:
                self.conn.execute(
                    "ALTER TABLE assignments ADD COLUMN %s %s" % (name, decl))

    def close(self):
        with self.lock:
            self.conn.close()

    def notify(self):
        self.changed.set()

    # ------------------------------------------------------------------ #
    # Packages
    # ------------------------------------------------------------------ #
    def import_package(self, data: bytes, version: str):
        sha = common.sha256_hex(data)
        with self.lock:
            row = self.conn.execute(
                "SELECT 1 FROM packages WHERE sha256=?", (sha,)).fetchone()
            if row is None:
                rel = os.path.join("packages", sha + ".bin")
                common.atomic_write_bytes(os.path.join(self.data_dir, rel), data)
                order = []
                for chash, payload in chunkify(data):
                    order.append(chash)
                    crow = self.conn.execute(
                        "SELECT 1 FROM chunks WHERE sha256=?", (chash,)).fetchone()
                    if crow is None:
                        crel = os.path.join("chunks", chash + ".bin")
                        common.atomic_write_bytes(
                            os.path.join(self.data_dir, crel), payload)
                        self.conn.execute(
                            "INSERT INTO chunks(sha256,relpath,size) VALUES(?,?,?)",
                            (chash, crel, len(payload)))
                order_rel = os.path.join("packages", sha + ".order")
                delta.write_order_file(
                    os.path.join(self.data_dir, order_rel), order)
                self.conn.execute(
                    "INSERT INTO packages(sha256,version,size,relpath,"
                    "order_relpath,created_at) VALUES(?,?,?,?,?,?)",
                    (sha, version, len(data), rel, order_rel, time.time()))
                self.conn.commit()
                common.fsync_dir(self.data_dir)
                count = len(order)
            else:
                count = self.conn.execute(
                    "SELECT COUNT(*) c FROM chunks c, packages p "
                    "WHERE p.sha256=?", (sha,)).fetchone()["c"]
            return {"sha256": sha, "version": version,
                    "size": len(data), "chunks": count}

    def get_chunk_path(self, chash: str):
        with self.lock:
            row = self.conn.execute(
                "SELECT relpath FROM chunks WHERE sha256=?", (chash,)).fetchone()
            if not row:
                return None
            return os.path.join(self.data_dir, row["relpath"])

    # ------------------------------------------------------------------ #
    # Releases
    # ------------------------------------------------------------------ #
    def create_release(self, name: str, package_sha: str, batches):
        with self.lock:
            pkg = self.conn.execute(
                "SELECT * FROM packages WHERE sha256=?",
                (package_sha,)).fetchone()
            if not pkg:
                raise KeyError("unknown package %s" % package_sha)
            if not batches or any(len(b) == 0 for b in batches):
                raise ValueError("batches must be a non-empty list of "
                                 "non-empty proxy id lists")
            rid = uuid.uuid4().hex
            now = time.time()
            self.conn.execute(
                "INSERT INTO releases(rid,name,package_sha256,version,state,"
                "created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                (rid, name, package_sha, pkg["version"], REL_ACTIVE, now, now))
            for idx, members in enumerate(batches):
                for proxy_id in members:
                    self.conn.execute(
                        "INSERT INTO assignments(rid,proxy_id,batch_index,state)"
                        " VALUES(?,?,?,?)",
                        (rid, proxy_id, idx, AS_PENDING))
            self.conn.commit()
            self.notify()
            return self.get_release(rid)

    def list_releases(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT * FROM releases ORDER BY created_at").fetchall()
            return [dict(r) for r in rows]

    def get_release(self, rid: str):
        with self.lock:
            row = self.conn.execute(
                "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
            return dict(row) if row else None

    def set_release_state(self, rid: str, state: str, note=None):
        with self.lock:
            # A recall is final: pause/resume are operational freezes only
            # and must never overwrite the withdraw marker's release state
            # (that would stall the reconcile flow and look resumable).
            rel = self.conn.execute(
                "SELECT recalled_at FROM releases WHERE rid=?",
                (rid,)).fetchone()
            if rel is not None and rel["recalled_at"] is not None:
                return
            self.conn.execute(
                "UPDATE releases SET state=?, updated_at=?, rollback_note="
                "COALESCE(?, rollback_note) WHERE rid=?",
                (state, time.time(), note, rid))
            self.conn.commit()
            self.notify()

    # ------------------------------------------------------------------ #
    # Recall (withdraw a release)
    #
    # The withdrawal marker is the durable ``recalled_at`` column plus the
    # release state; every gate below reads it on each decision, so a
    # restarted publisher cannot resurrect authorizations for this release
    # (or for later batches), unlike a pause which is resumable by design.
    # ------------------------------------------------------------------ #
    def _recall_blocked_locked(self, rel_row) -> bool:
        return rel_row["recalled_at"] is not None

    def recall_release(self, rid: str, note=None):
        """Withdraw a release: stop the batch in flight and all later batches.

        Tokens already issued are neutralized on the publisher side by the
        recall checks in ``_authorize_if_due``/``validate_token`` and on the
        proxy side by the durable withdrawal flag the proxy pulls while
        polling. Idempotent: recalling a recalled release only refreshes
        in-flight assignments and returns the same result.
        """
        with self.lock:
            rel = self.conn.execute(
                "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
            if rel is None:
                raise KeyError("unknown release %s" % rid)
            if rel["state"] == REL_RECALLED:
                return self.get_release(rid)
            if rel["recalled_at"] is None:
                # Durable marker first, in one transaction with the state:
                # from here on every authorization path sees the withdrawal.
                now = time.time()
                self.conn.execute(
                    "UPDATE releases SET recalled_at=?, recall_note=?, "
                    "state=?, rollback_note=COALESCE(?, rollback_note), "
                    "updated_at=? WHERE rid=?",
                    (now, note, REL_RECALLING, note, now, rid))
                # Every member must be reconciled by the proxy itself; until
                # it reports its actual post-recall state the assignment is
                # RECALL_PENDING (shown as awaiting confirmation, and marked
                # offline if the proxy is unreachable). No member can ever
                # become eligible again, so no further batch is authorized.
                self.conn.execute(
                    "UPDATE assignments SET state=? WHERE rid=? AND state!=?",
                    (AS_RECALL_PENDING, rid, AS_RECALLED))
                self.conn.commit()
                self.notify()
            self._maybe_finish_recall_locked(rid)
            return self.get_release(rid)

    def _maybe_finish_recall_locked(self, rid: str):
        """Promote the withdraw flow once every previously-authorized proxy
        has reported its actual post-recall state.

        The durable ``recalled_at`` marker already blocks every authorization
        path, so the state transition is only informational: while proxies are
        still reconciling the release reads ``RECALLING``; once all have
        confirmed it reads ``RECALLED``. Proxies that never switched simply
        report their unchanged config; switched ones report the restore.
        """
        rel = self.conn.execute(
            "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
        if rel is None or rel["state"] not in (REL_RECALLING, REL_ACTIVE,
                                               REL_PAUSED, REL_PENDING,
                                               REL_DONE):
            return
        outstanding = self.conn.execute(
            "SELECT COUNT(*) c FROM assignments WHERE rid=? AND state IN "
            "(?,?)",
            (rid, AS_AUTHORIZED, AS_RECALL_PENDING)).fetchone()["c"]
        if outstanding == 0:
            self.conn.execute(
                "UPDATE releases SET state=?, updated_at=? WHERE rid=?",
                (REL_RECALLED, time.time(), rid))
            self.conn.commit()
            self.notify()

    def _record_recall_ack_locked(self, rid: str, proxy_id: str, ack: dict):
        """A proxy reported what it actually runs after the recall.

        Trust the proxy's own report (it knows whether it had switched and
        what it restored), but only for a release that is being recalled.
        """
        rel = self.conn.execute(
            "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
        if rel is None or rel["recalled_at"] is None:
            return
        row = self.conn.execute(
            "SELECT * FROM assignments WHERE rid=? AND proxy_id=?",
            (rid, proxy_id)).fetchone()
        if row is None:
            return
        # state REPORTED by the proxy: it is now serving *version*. Note the
        # proxy is the authority here, because only it knows whether it had
        # switched before the recall arrived and which package it restored.
        now = time.time()
        self.conn.execute(
            "UPDATE assignments SET state=?, recall_from=?, recall_to=?, "
            "recall_acked_at=?, last_seen=? WHERE rid=? AND proxy_id=?",
            (AS_RECALLED, ack.get("from_sha"), ack.get("to_sha"), now, now,
             rid, proxy_id))
        self.conn.commit()
        self.notify()
        self._maybe_finish_recall_locked(rid)

    def _recall_flag(self, rid: str) -> bool:
        """Whether the durable withdraw marker says *rid* is withdrawn."""
        with self.lock:
            rel = self.conn.execute(
                "SELECT recalled_at FROM releases WHERE rid=?",
                (rid,)).fetchone()
            return bool(rel and rel["recalled_at"] is not None)

    def recall_state(self, rid: str):
        with self.lock:
            rel = self.conn.execute(
                "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
            return dict(rel) if rel else None

    @staticmethod
    def recall_directive(rel: dict) -> dict:
        """The durable withdrawal directive sent to a proxy."""
        if rel["recalled_at"] is None:
            return {"type": "NOP"}
        return {"type": "RECALL", "release_id": rel["rid"],
                "target_sha256": rel["package_sha256"],
                "version": rel["version"], "release_state": rel["state"]}

    def get_assignment(self, rid: str, proxy_id: str):
        with self.lock:
            row = self.conn.execute(
                "SELECT * FROM assignments WHERE rid=? AND proxy_id=?",
                (rid, proxy_id)).fetchone()
            return dict(row) if row else None

    def touch(self, rid: str, proxy_id: str):
        with self.lock:
            self.conn.execute(
                "UPDATE assignments SET last_seen=? WHERE rid=? AND proxy_id=?",
                (time.time(), rid, proxy_id))
            self.conn.commit()

    # ------------------------------------------------------------------ #
    # Core gate: decide whether *proxy_id* may switch now
    # ------------------------------------------------------------------ #
    def _authorize_if_due(self, rid: str, proxy_id: str):
        """Must be called under self.lock. Returns auth dict or None."""
        rel = self.conn.execute(
            "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
        if rel is None or rel["state"] != REL_ACTIVE:
            return None
        # Durable recall marker: never issue a token for a withdrawn release,
        # regardless of how many restarts happened in between.
        if self._recall_blocked_locked(rel):
            return None
        mine = self.conn.execute(
            "SELECT * FROM assignments WHERE rid=? AND proxy_id=?",
            (rid, proxy_id)).fetchone()
        if mine is None or mine["state"] != AS_PENDING:
            return None

        rows = self.conn.execute(
            "SELECT batch_index, state FROM assignments WHERE rid=? "
            "ORDER BY batch_index", (rid,)).fetchall()
        # The only eligible batch is the smallest one that still has
        # PENDING members; peers inside one batch are authorized together.
        pending_batches = sorted({r["batch_index"] for r in rows
                                  if r["state"] == AS_PENDING})
        if not pending_batches:
            return None
        target_batch = pending_batches[0]
        if mine["batch_index"] != target_batch:
            return None
        # Gate: every proxy in earlier batches must have CONFIRMED.
        for r in rows:
            if r["batch_index"] < target_batch and r["state"] != AS_CONFIRMED:
                return None

        token = secrets.token_hex(16)
        self.conn.execute(
            "UPDATE assignments SET state=?, token=?, authorized_at=?, "
            "last_seen=? WHERE rid=? AND proxy_id=?",
            (AS_AUTHORIZED, token, time.time(), time.time(), rid, proxy_id))
        self.conn.execute(
            "UPDATE releases SET updated_at=? WHERE rid=?", (time.time(), rid))
        self.conn.commit()
        return {
            "type": "AUTH",
            "release_id": rid,
            "token": token,
            "package_sha256": rel["package_sha256"],
            "version": rel["version"],
            "batch_index": target_batch,
        }

    def poll(self, body: dict):
        """Agent long-poll. Returns a response dict."""
        rid = body["release_id"]
        proxy_id = body["proxy_id"]
        with self.lock:
            assignment = self.get_assignment(rid, proxy_id)
            if assignment is None:
                return {"type": "NOP", "reason": "unknown release/proxy"}
            self.touch(rid, proxy_id)

            rb = body.get("rollback")
            if rb:
                self._record_rollback_locked(rid, proxy_id, rb)

            if body.get("receipt"):
                self._record_receipt_locked(rid, body["receipt"])

            # A proxy confirming what it actually serves after a recall (it
            # may have never switched, so this is independent of "rollback").
            if body.get("recall_report"):
                self._record_recall_ack_locked(
                    rid, proxy_id, body["recall_report"])
                self._maybe_finish_recall_locked(rid)

            self._maybe_finish_locked(rid)
            auth = self._authorize_if_due(rid, proxy_id)
            if auth:
                self.notify()
                return auth

            rel = self.conn.execute(
                "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
            # Deliver the durable withdraw directive before any wait, so a
            # proxy that is polling (even just to reconcile after a restart)
            # learns about the recall promptly. Repeated polls are fine: the
            # proxy only acts once, guarded by its own persisted flag.
            if self._recall_blocked_locked(rel):
                self.notify()
                return self.recall_directive(dict(rel))
            state = rel["state"]
            deadline = time.time() + LONG_POLL_SECONDS
            while state == REL_ACTIVE:
                assignment = self.get_assignment(rid, proxy_id)
                if assignment["state"] != AS_PENDING:
                    break
                # heartbeat: a proxy parked in a long poll is still online,
                # so refresh last_seen on every wake cycle (<= 2s)
                self.touch(rid, proxy_id)
                self.changed.clear()
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                # release the RLock while waiting so admin calls can proceed
                self.lock.release()
                try:
                    self.changed.wait(timeout=min(remaining, 2.0))
                finally:
                    self.lock.acquire()
                rel = self.conn.execute(
                    "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
                auth = self._authorize_if_due(rid, proxy_id)
                if auth:
                    self.notify()
                    return auth
                self._maybe_finish_locked(rid)
                rel = self.conn.execute(
                    "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
                if self._recall_blocked_locked(rel):
                    self.notify()
                    return self.recall_directive(dict(rel))
                state = rel["state"]
            return {"type": "NOP", "release_state": state}

    def _record_receipt_locked(self, rid: str, receipt: dict):
        proxy_id = receipt["proxy_id"]
        row = self.conn.execute(
            "SELECT * FROM assignments WHERE rid=? AND proxy_id=?",
            (rid, proxy_id)).fetchone()
        if row is None:
            return
        # A recall withdraws the release: a late/duplicated receipt must not
        # make this release effective again (the proxy may legitimately have
        # switched before it learned of the recall, and reconciled since).
        rel = self.conn.execute(
            "SELECT recalled_at FROM releases WHERE rid=?", (rid,)).fetchone()
        if rel is not None and rel["recalled_at"] is not None:
            return
        # Token must match the one (durable) token we issued. Repeated
        # receipts (lost ACK retries) converge on the same CONFIRMED row.
        if receipt.get("token") != row["token"] or not row["token"]:
            return
        if row["state"] == AS_ROLLED_BACK:
            # A rollback already happened; keep the historical confirmation
            # but do not resurrect the assignment.
            return
        self.conn.execute(
            "UPDATE assignments SET state=?, confirmed_sha256=?, "
            "confirmed_version=?, confirmed_at=?, last_seen=? "
            "WHERE rid=? AND proxy_id=?",
            (AS_CONFIRMED, receipt["sha256"], receipt["version"],
             receipt.get("at", time.time()), time.time(), rid, proxy_id))
        self.conn.commit()
        self.notify()

    def record_receipt(self, receipt: dict):
        with self.lock:
            self._record_receipt_locked(receipt["release_id"], receipt)
            self._maybe_finish_locked(receipt["release_id"])
            self.notify()

    def _record_rollback_locked(self, rid: str, proxy_id: str, rb: dict):
        row = self.conn.execute(
            "SELECT * FROM assignments WHERE rid=? AND proxy_id=?",
            (rid, proxy_id)).fetchone()
        if row is None:
            return
        rel = self.conn.execute(
            "SELECT state, recalled_at FROM releases WHERE rid=?",
            (rid,)).fetchone()
        if rel is None:
            return
        if self._recall_blocked_locked(rel):
            # The recall flow owns the final state: a proxy still finishing
            # its local restore reports the same facts, and its recall_report
            # is what marks it RECALLED.
            return
        if row["state"] == AS_ROLLED_BACK and row["rollback_to"] == rb["to_sha"]:
            return  # idempotent re-report after reconnect
        self.conn.execute(
            "UPDATE assignments SET state=?, rollback_from=?, rollback_to=?, "
            "rollback_at=?, last_seen=? WHERE rid=? AND proxy_id=?",
            (AS_ROLLED_BACK, rb.get("from_sha"), rb["to_sha"],
             rb.get("at", time.time()), time.time(), rid, proxy_id))
        # A rollback invalidates the release even if it had already finished:
        # it must never issue another switch authorization for this release.
        if rel["state"] in (REL_ACTIVE, REL_PAUSED, REL_PENDING, REL_DONE):
            self.conn.execute(
                "UPDATE releases SET state=?, updated_at=?, rollback_note=? "
                "WHERE rid=?",
                (REL_ABORTED, time.time(),
                 "rollback reported by %s" % proxy_id, rid))
        self.conn.commit()
        self.notify()

    def _maybe_finish_locked(self, rid: str):
        rel = self.conn.execute(
            "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
        if rel is None or rel["state"] != REL_ACTIVE:
            return
        pending = self.conn.execute(
            "SELECT COUNT(*) c FROM assignments WHERE rid=? AND state!=?",
            (rid, AS_CONFIRMED)).fetchone()["c"]
        if pending == 0:
            self.conn.execute(
                "UPDATE releases SET state=?, updated_at=? WHERE rid=?",
                (REL_DONE, time.time(), rid))
            self.conn.commit()
            self.notify()

    # ------------------------------------------------------------------ #
    # Delta endpoints
    # ------------------------------------------------------------------ #
    def validate_token(self, rid: str, proxy_id: str, token: str):
        with self.lock:
            row = self.conn.execute(
                "SELECT * FROM assignments WHERE rid=? AND proxy_id=?",
                (rid, proxy_id)).fetchone()
            if row is None or row["token"] != token or not token:
                return False
            rel = self.conn.execute(
                "SELECT recalled_at FROM releases WHERE rid=?",
                (rid,)).fetchone()
            # A withdrawn release never authorizes a new switch: even a
            # previously valid token must not fetch the target package now.
            if rel is not None and rel["recalled_at"] is not None:
                return False
            return row["state"] in (AS_AUTHORIZED, AS_CONFIRMED)

    def build_manifest(self, blob: bytes):
        rid_raw, have = decode_offer(blob)
        rid = rid_raw.hex()
        with self.lock:
            rel = self.conn.execute(
                "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
            if rel is None:
                raise KeyError("unknown release")
            pkg = self.conn.execute(
                "SELECT order_relpath FROM packages WHERE sha256=?",
                (rel["package_sha256"],)).fetchone()
        # Manifest carries the *full ordered* chunk list; the proxy keeps
        # what it already has and only fetches the rest.
        order = delta.read_order_file(
            os.path.join(self.data_dir, pkg["order_relpath"]))
        return encode_manifest(rid_raw, order), len(order)

    # ------------------------------------------------------------------ #
    # Status
    # ------------------------------------------------------------------ #
    def status(self, rid: str = None):
        with self.lock:
            if rid is None:
                rel = self.conn.execute(
                    "SELECT * FROM releases ORDER BY created_at DESC "
                    "LIMIT 1").fetchone()
                if rel is None:
                    return {"releases": []}
                rid = rel["rid"]
            rel = self.conn.execute(
                "SELECT * FROM releases WHERE rid=?", (rid,)).fetchone()
            if rel is None:
                raise KeyError("unknown release %s" % rid)
            rows = self.conn.execute(
                "SELECT * FROM assignments WHERE rid=? ORDER BY batch_index,"
                "proxy_id", (rid,)).fetchall()
            now = time.time()
            proxies = []
            for r in rows:
                d = dict(r)
                d["online"] = (d["last_seen"] is not None
                               and now - d["last_seen"] <= OFFLINE_AFTER_SECONDS)
                d["seconds_since_seen"] = (None if d["last_seen"] is None
                                           else round(now - d["last_seen"], 1))
                proxies.append(d)
            return {"release": dict(rel), "proxies": proxies}


# --------------------------------------------------------------------------- #
# HTTP layer
# --------------------------------------------------------------------------- #
class _Handler(BaseHTTPRequestHandler):
    server_version = "RelengPublisher/1.0"

    # silence default noisy logging; structured lines instead
    def log_message(self, fmt, *args):
        self.server.log(fmt % args)

    @property
    def store(self) -> PublisherStore:
        return self.server.store

    def _send_json(self, code: int, obj):
        body = json_dumps(obj)
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # client gave up first (e.g. its own poll timeout); nothing
            # the server can do, and this thread must not take it down
            self.close_connection = True

    def _send_bytes(self, code: int, blob: bytes, ctype="application/octet-stream"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(blob)))
        self.end_headers()
        try:
            self.wfile.write(blob)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def _error(self, code: int, message: str):
        self._send_json(code, {"error": message})

    def do_GET(self):
        self.parsed = urlparse(self.path)
        self.parsed_query = parse_qs(self.parsed.query)
        try:
            if self.parsed.path == "/health":
                self._send_json(200, {"ok": True})
            elif self.parsed.path == "/admin/releases":
                self._send_json(200, {"releases": self.store.list_releases()})
            elif self.parsed.path == "/admin/status":
                rid = self.parsed_query.get("release", [None])[0]
                self._send_json(200, self.store.status(rid))
            elif self.parsed.path == "/api/v1/recall":
                # Minimal pull-only endpoint: a proxy that has restarted (or
                # recovered from a lost message) can discover the durable
                # withdrawal marker even when it only polls, without the
                # long poll blocking it. No capability token is needed: the
                # response is just a directive, not an authorization.
                rid = self.headers.get("X-Release", "")
                rel = self.store.recall_state(rid) if rid else None
                if rel is None:
                    self._send_json(200, {"type": "NOP"})
                else:
                    self._send_json(200, self.store.recall_directive(rel))
            elif self.parsed.path.startswith("/api/v1/chunk/"):
                self._serve_chunk(self.parsed.path[len("/api/v1/chunk/"):])
            else:
                self._error(404, "not found")
        except Exception as exc:  # pragma: no cover - defensive
            self._error(500, "%s: %s" % (type(exc).__name__, exc))

    def do_POST(self):
        self.parsed = urlparse(self.path)
        self.parsed_query = parse_qs(self.parsed.query)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            if self.parsed.path == "/admin/import-package":
                version = self.headers.get("X-Version", "unknown")
                info = self.store.import_package(raw, version)
                self._send_json(200, info)
            elif self.parsed.path == "/admin/releases":
                req = json_loads(raw)
                info = self.store.create_release(
                    req["name"], req["package_sha256"], req["batches"])
                self._send_json(200, info)
            elif self.parsed.path.endswith("/pause"):
                rid = self.parsed.path.split("/")[-2]
                self.store.set_release_state(rid, REL_PAUSED)
                self._send_json(200, {"rid": rid, "state": REL_PAUSED})
            elif self.parsed.path.endswith("/resume"):
                rid = self.parsed.path.split("/")[-2]
                rel = self.store.get_release(rid)
                # A withdrawn release can never be un-withdrawn by resume:
                # pause/resume only freeze authorizations, recall is final.
                if rel and rel["state"] == REL_PAUSED:
                    self.store.set_release_state(rid, REL_ACTIVE)
                self._send_json(200, self.store.get_release(rid))
            elif self.parsed.path.endswith("/recall"):
                rid = self.parsed.path.split("/")[-2]
                req = json_loads(raw) if raw else {}
                info = self.store.recall_release(rid, req.get("note"))
                self._send_json(200, info)
            elif self.parsed.path == "/api/v1/poll":
                resp = self.store.poll(json_loads(raw))
                self._send_json(200, resp)
            elif self.parsed.path == "/api/v1/receipt":
                self.store.record_receipt(json_loads(raw))
                self._send_json(200, {"ok": True})
            elif self.parsed.path == "/api/v1/delta/offer":
                self._handle_offer(raw)
            else:
                self._error(404, "not found")
        except KeyError as exc:
            self._error(404, str(exc))
        except ValueError as exc:
            self._error(400, str(exc))
        except Exception as exc:  # pragma: no cover - defensive
            self._error(500, "%s: %s" % (type(exc).__name__, exc))

    def _auth_headers(self):
        rid = self.headers.get("X-Release", "")
        proxy_id = self.headers.get("X-Proxy", "")
        token = self.headers.get("X-Token", "")
        if not self.store.validate_token(rid, proxy_id, token):
            self._error(403, "invalid or unknown switch token")
            return None
        return rid, proxy_id, token

    def _handle_offer(self, raw: bytes):
        auth = self._auth_headers()
        if auth is None:
            return
        manifest, needed = self.store.build_manifest(raw)
        self._send_bytes(200, manifest)

    def _serve_chunk(self, chash: str):
        auth = self._auth_headers()
        if auth is None:
            return
        if len(chash) != 64:
            self._error(400, "bad chunk id")
            return
        path = self.store.get_chunk_path(chash)
        if path is None or not os.path.exists(path):
            self._error(404, "unknown chunk")
            return
        with open(path, "rb") as fh:
            self._send_bytes(200, fh.read())


class PublisherServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, store: PublisherStore, logfile):
        try:
            super().__init__(addr, _Handler)
        except OSError as exc:
            raise SystemExit(
                "cannot bind %s:%s (%s); choose another --port or wait "
                "for the port to free" % (addr[0], addr[1], exc))
        self.store = store
        self.logfile = logfile

    def log(self, line: str):
        ts = time.strftime("%H:%M:%S")
        self.logfile.write("[%s] %s\n" % (ts, line))
        self.logfile.flush()


# --------------------------------------------------------------------------- #
# CLI (client side talks HTTP to a running server)
# --------------------------------------------------------------------------- #
def _client_request(method: str, server: str, path: str, body=None,
                    headers=None, raw=False):
    import http.client
    parsed = urlparse(server)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=30)
    headers = dict(headers or {})
    if body is not None and not raw:
        body = json_dumps(body)
        headers.setdefault("Content-Type", "application/json")
    conn.request(method, path, body=body, headers=headers)
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    if resp.status >= 400:
        raise SystemExit("publisher returned %s: %s" %
                         (resp.status, data.decode("utf-8", "replace")))
    ctype = resp.getheader("Content-Type", "")
    return data if "json" not in ctype else json_loads(data)


def _print_status(status: dict):
    if not status.get("release"):
        print("no releases yet")
        return
    rel = status["release"]
    print("release %s  name=%r  target=%s  state=%s" % (
        rel["rid"], rel["name"], rel["version"], rel["state"]))
    if rel.get("rollback_note"):
        print("  rollback note: %s" % rel["rollback_note"])
    print("  %-18s %-5s %-12s %-10s %-18s %s" % (
        "proxy", "batch", "state", "online", "last confirmed", "last seen"))
    for p in status["proxies"]:
        confirmed = p["confirmed_version"] or "-"
        seen = ("%ss ago" % p["seconds_since_seen"]
                if p["seconds_since_seen"] is not None else "never")
        online = "ONLINE" if p["online"] else "OFFLINE"
        rb = ""
        if p["state"] == AS_ROLLED_BACK:
            rb = "  ROLLED_BACK->%s" % (p["rollback_to"] or "?")
        elif p["state"] == AS_RECALL_PENDING:
            rb = "  AWAITING CONFIRMATION"
            if not p["online"]:
                rb += " (offline)"
        elif p["state"] == AS_RECALLED:
            rb = "  RECALLED serving %s" % (p["recall_to"] or "?")
        print("  %-18s %-5d %-12s %-10s %-18s %s%s" % (
            p["proxy_id"], p["batch_index"], p["state"], online,
            confirmed, seen, rb))


def main(argv=None):
    ap = argparse.ArgumentParser(prog="releng.publisher")
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run the publisher HTTP server")
    s.add_argument("--data", required=True)
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=0,
                   help="TCP port; 0 (default) picks a free ephemeral port")

    imp = sub.add_parser("import-package", help="upload a package file")
    imp.add_argument("--server", default="http://127.0.0.1:8080")
    imp.add_argument("--path", required=True)
    imp.add_argument("--version", required=True)

    cr = sub.add_parser("create-release", help="create a batched release")
    cr.add_argument("--server", default="http://127.0.0.1:8080")
    cr.add_argument("--name", required=True)
    cr.add_argument("--package-sha", required=True)
    cr.add_argument("--order", required=True,
                    help='JSON list of lists, e.g. \'[["p1"],["p2","p3"]]\'')

    for cmd in ("pause", "resume", "recall"):
        p = sub.add_parser(cmd)
        p.add_argument("--server", default="http://127.0.0.1:8080")
        p.add_argument("--release", required=True)
        if cmd == "recall":
            p.add_argument("--note", default=None,
                           help="operator note recorded with the recall")

    st = sub.add_parser("status", help="show release/agent status")
    st.add_argument("--server", default="http://127.0.0.1:8080")
    st.add_argument("--release")
    st.add_argument("--json", action="store_true")

    lr = sub.add_parser("list-releases")
    lr.add_argument("--server", default="http://127.0.0.1:8080")

    args = ap.parse_args(argv)

    if args.cmd == "serve":
        store = PublisherStore(args.data)
        server = PublisherServer((args.host, args.port), store,
                                 logfile=open(os.path.join(
                                     args.data, "publisher.log"), "a"))
        actual_host, actual_port = server.server_address[:2]
        # publish the chosen endpoint so clients and tests can discover it
        common.atomic_write_text(
            os.path.join(args.data, "publisher.endpoint"),
            "http://%s:%d" % (actual_host, actual_port))
        server.log("publisher serving on %s:%d, data=%s" % (
            actual_host, actual_port, store.data_dir))

        import signal
        stop = threading.Event()

        def _shutdown(signum, *_):
            server.log("received signal %d, shutting down" % signum)
            stop.set()
        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
        if hasattr(signal, "SIGHUP"):
            signal.signal(signal.SIGHUP, _shutdown)
        if hasattr(signal, "SIGQUIT"):
            signal.signal(signal.SIGQUIT, _shutdown)

        def _thread_excepthook(args):  # pragma: no cover - diagnostics
            server.log("uncaught in thread %s: %r" % (
                args.thread.name, args.exc_value))
        threading.excepthook = _thread_excepthook

        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            stop.wait()
        finally:
            server.shutdown()
            store.close()
        return

    if args.cmd == "import-package":
        with open(args.path, "rb") as fh:
            data = fh.read()
        info = _client_request(
            "POST", args.server, "/admin/import-package", body=data,
            headers={"X-Version": args.version,
                     "Content-Type": "application/octet-stream"}, raw=True)
        print(json.dumps(info, indent=2))
    elif args.cmd == "create-release":
        batches = json.loads(args.order)
        info = _client_request("POST", args.server, "/admin/releases", {
            "name": args.name, "package_sha256": args.package_sha,
            "batches": batches})
        print(json.dumps(info, indent=2))
    elif args.cmd in ("pause", "resume"):
        info = _client_request(
            "POST", args.server,
            "/admin/releases/%s/%s" % (args.release, args.cmd))
        print(json.dumps(info, indent=2))
    elif args.cmd == "recall":
        body = {"note": args.note} if args.note else {}
        info = _client_request(
            "POST", args.server,
            "/admin/releases/%s/recall" % args.release, body=body)
        print(json.dumps(info, indent=2))
    elif args.cmd == "status":
        q = ("?release=" + args.release) if args.release else ""
        info = _client_request("GET", args.server, "/admin/status" + q)
        if args.json:
            print(json.dumps(info, indent=2))
        else:
            _print_status(info)
    elif args.cmd == "list-releases":
        info = _client_request("GET", args.server, "/admin/releases")
        print(json.dumps(info, indent=2))


if __name__ == "__main__":
    main()
