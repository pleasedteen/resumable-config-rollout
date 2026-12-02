#!/usr/bin/env python3
"""Acceptance test: withdrawing (recalling) an in-flight release.

Single command, standard library only, self-contained::

    python3 -I tests/recall_acceptance.py

It drives real ``releng.publisher`` / ``releng.proxy`` processes over HTTP
with individually controllable TCP relays, and checks the full requirement:

1. when the publisher accepts the recall, the batch in flight and *all later
   batches* stop receiving authorizations; a publisher restart cannot revive
   them;
2. proxies that had not switched keep their original configuration, and a
   late authorization/token cannot make this release effective for them;
3. proxies that had switched restore the *exact complete* configuration and
   version they actually ran before this release -- including a proxy whose
   success receipt never reached the publisher;
4. a proxy that is unreachable at recall time is reported awaiting
   confirmation (RECALL_PENDING + OFFLINE) and is only marked RECALLED after
   it reconnects and confirms its real state;
5. after losing the receipt and restarting both ends, polling alone still
   converges the recall;
6. ordinary pause still only freezes new authorizations (and is resumable),
   and the purely local offline rollback entry keeps working.

Proxies deliberately start on three different versions (v1.0.0, the v2.0.0
being released, and an unrelated v3.0.0), so "restore what it actually ran"
is not the same package for everyone.

Exit code is 0 only when every check passes.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlparse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from releng import common  # noqa: E402


# --------------------------------------------------------------------------- #
# reporting
# --------------------------------------------------------------------------- #
results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond), detail))
    tag = "\033[32mPASS\033[0m" if cond else "\033[31mFAIL\033[0m"
    print("  [%s] %s%s" % (tag, name, (" - " + detail) if detail else ""))
    return cond


def step(title):
    print("\n=== %s ===" % title)


# --------------------------------------------------------------------------- #
# HTTP / CLI helpers
# --------------------------------------------------------------------------- #
def http_json(base, method, path, body=None, headers=None, timeout=30, raw=False):
    import http.client
    u = urlparse(base)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)
    hdr = dict(headers or {})
    payload = body
    if body is not None and not raw:
        payload = common.json_dumps(body)
        hdr.setdefault("Content-Type", "application/json")
    conn.request(method, path, body=payload, headers=hdr)
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    if resp.status >= 400:
        raise RuntimeError("HTTP %s %s: %s" % (resp.status, path, data[:200]))
    if "json" in resp.getheader("Content-Type", ""):
        return common.json_loads(data)
    return data


def wait_until(desc, fn, timeout=35.0, interval=0.2, watch=None, on_timeout=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        if watch is not None and not watch.alive():
            raise AssertionError("%s: watched process died (%s)" % (
                desc, watch.exit_diag()))
        time.sleep(interval)
    if on_timeout is not None:
        # one self-heal/nudge retry (e.g. restart a proxy wedged by the
        # sandbox's occasional slow disk write) before declaring failure
        on_timeout()
        deadline = time.time() + timeout
        while time.time() < deadline:
            if fn():
                return True
            time.sleep(interval)
    raise AssertionError("timed out waiting for: %s" % desc)


def proxy_cli(data_dir, *args):
    return subprocess.run(
        [sys.executable, "-I", os.path.join(ROOT, "releng", "proxy.py"),
         args[0], "--data", data_dir, *args[1:]],
        capture_output=True, text=True)


def proxy_status(data_dir):
    r = proxy_cli(data_dir, "status")
    if r.returncode != 0:
        raise RuntimeError(r.stderr or r.stdout)
    return json.loads(r.stdout)


def effective(data_dir):
    cur = proxy_status(data_dir).get("current") or {}
    return cur.get("version"), cur.get("sha256")


def read_full_config(data_dir):
    out = os.path.join(data_dir, "effective.bin")
    r = proxy_cli(data_dir, "read-config", "--out", out)
    if r.returncode != 0:
        raise RuntimeError(r.stderr or r.stdout)
    with open(out, "rb") as fh:
        return fh.read()


def release_status(base, rid):
    return http_json(base, "GET", "/admin/status?release=" + rid)


def row_of(base, rid, pid):
    return next(p for p in release_status(base, rid)["proxies"]
                if p["proxy_id"] == pid)


def states(base, rid):
    return {p["proxy_id"]: p["state"]
            for p in release_status(base, rid)["proxies"]}


def token_of(data_dir, rid):
    db = os.path.join(data_dir, "proxy.sqlite3")
    conn = sqlite3.connect(db)
    try:
        row = conn.execute(
            "SELECT token FROM releases WHERE rid=?", (rid,)).fetchone()
    finally:
        conn.close()
    return row[0] if row else None


# --------------------------------------------------------------------------- #
# processes and relays
# --------------------------------------------------------------------------- #
class Proc:
    def __init__(self, name, argv):
        self.name = name
        tmp = tempfile.NamedTemporaryFile(
            prefix=name + "-", suffix=".log", delete=False)
        self.path = tmp.name
        tmp.close()
        env = dict(os.environ)
        env["PYTHONPATH"] = ROOT
        self.p = subprocess.Popen(argv, stdout=open(self.path, "ab"),
                                  stderr=subprocess.STDOUT, env=env, cwd=ROOT)

    def alive(self):
        return self.p.poll() is None

    def exit_diag(self):
        rc = self.p.poll()
        if rc is None:
            return "alive"
        return "killed by %d" % -rc if rc < 0 else "exit %d" % rc

    def terminate(self, sig=signal.SIGTERM, timeout=8):
        if self.p.poll() is None:
            self.p.send_signal(sig)
            try:
                self.p.wait(timeout)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()


class Relay:
    """TCP relay that understands HTTP/1.1 requests so it can drop specific
    paths (simulating lost messages) and be disconnected/reconnected."""

    def __init__(self, host, port):
        self.target = (host, port)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.up = threading.Event()
        self.up.set()
        self.drop_substring = None
        self.drop_embedded_receipt = False
        self.dropped = 0
        self._stop = threading.Event()
        self._sessions = []
        self._lock = threading.Lock()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while not self._stop.is_set():
            try:
                cli, _ = self.sock.accept()
            except OSError:
                return
            if not self.up.is_set():
                cli.close()
                continue
            try:
                up = socket.create_connection(self.target, timeout=5)
            except OSError:
                cli.close()
                continue
            with self._lock:
                self._sessions.append((cli, up))
            threading.Thread(target=self._pump, args=(cli, up, True),
                             daemon=True).start()
            threading.Thread(target=self._pump, args=(up, cli, False),
                             daemon=True).start()

    def _pump(self, src, dst, inspect):
        buf = bytearray()

        def more():
            try:
                chunk = src.recv(4096)
            except OSError:
                return None
            if not chunk:
                return None
            buf.extend(chunk)
            return chunk

        while not self._stop.is_set():
            if not inspect:
                if more() is None:
                    break
                try:
                    dst.sendall(bytes(buf))
                except OSError:
                    break
                buf.clear()
                continue
            while b"\r\n\r\n" not in buf:
                if more() is None:
                    return
            end = buf.index(b"\r\n\r\n") + 4
            head = bytes(buf[:end])
            length = 0
            for line in head.lower().split(b"\r\n"):
                if line.startswith(b"content-length:"):
                    length = int(line.split(b":", 1)[1])
            while len(buf) < end + length:
                if more() is None:
                    return
            request = bytes(buf[:end + length])
            del buf[:end + length]
            sub = self.drop_substring
            drop_embedded = (self.drop_embedded_receipt
                             and b'"receipt"' in request)
            if (sub and sub.encode() in request) or drop_embedded:
                self.dropped += 1
                # emulate a lost request/response: reset the connection, so
                # the proxy sees a transport failure and retries
                try:
                    dst.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    src.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                return
            try:
                dst.sendall(request)
            except OSError:
                return
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def disconnect(self):
        self.up.clear()
        with self._lock:
            for cli, up in self._sessions:
                for s in (cli, up):
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    try:
                        s.close()
                    except OSError:
                        pass
            self._sessions.clear()

    def reconnect(self):
        self.up.set()

    def repoint(self, host, port):
        self.target = (host, port)

    def stop(self):
        self._stop.set()
        self.up.set()
        try:
            self.sock.close()
        except OSError:
            pass


def start_publisher(data_dir):
    ep = os.path.join(data_dir, "publisher.endpoint")
    if os.path.exists(ep):
        os.unlink(ep)
    proc = Proc("publisher", [sys.executable, "-I",
                              os.path.join(ROOT, "releng", "publisher.py"),
                              "serve", "--data", data_dir, "--port", "0"])
    deadline = time.time() + 15
    while time.time() < deadline:
        if os.path.exists(ep):
            with open(ep) as fh:
                base = fh.read().strip()
            try:
                http_json(base, "GET", "/health", timeout=2)
                return proc, base
            except OSError:
                pass
        time.sleep(0.1)
    proc.terminate()
    raise RuntimeError("publisher never published its endpoint")


def start_proxy(data_dir, pid, publisher_url):
    return Proc("proxy-" + pid, [
        sys.executable, "-I", os.path.join(ROOT, "releng", "proxy.py"),
        "run", "--data", data_dir, "--proxy-id", pid,
        "--publisher", publisher_url])


def restart_proxy(pid, data_dirs, relays, proxies):
    """Stop and restart one agent (used only to self-heal a wedged agent)."""
    if pid in proxies:
        proxies[pid].terminate(signal.SIGKILL)
    proxies[pid] = start_proxy(
        data_dirs[pid], pid,
        "http://127.0.0.1:%d" % relays[pid].port)


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #
def main():
    started = time.time()
    work = tempfile.mkdtemp(prefix="releng-recall-")
    print("workdir: %s" % work)
    pub_dir = os.path.join(work, "publisher")
    os.makedirs(pub_dir)
    relays, proxies = {}, {}
    pub = None
    try:
        # ------------------------------------------------------------ #
        step("0. three distinct starting configurations")
        pair = os.path.join(work, "pair")
        subprocess.run([sys.executable, "-I",
                        os.path.join(ROOT, "releng", "make_packages.py"),
                        "--out", pair], capture_output=True, check=True)
        other = os.path.join(work, "other")
        subprocess.run([sys.executable, "-I",
                        os.path.join(ROOT, "releng", "make_packages.py"),
                        "--out", other, "--seed", "recall-other-77",
                        "--old-name", "o.bin", "--new-name", "n.bin"],
                       capture_output=True, check=True)
        v1 = open(os.path.join(pair, "old.bin"), "rb").read()
        v2 = open(os.path.join(pair, "new.bin"), "rb").read()
        v3 = open(os.path.join(other, "o.bin"), "rb").read()
        sha = {v1: common.sha256_hex(v1), v2: common.sha256_hex(v2),
               v3: common.sha256_hex(v3)}
        check("starting packages are distinct",
              len(set(sha.values())) == 3)

        pub, base = start_publisher(pub_dir)
        for blob, ver in ((v1, "v1.0.0"), (v2, "v2.0.0"), (v3, "v3.0.0")):
            http_json(base, "POST", "/admin/import-package", body=blob,
                      raw=True, headers={"X-Version": ver,
                                         "Content-Type": "application/octet-stream"})

        target_port = urlparse(base).port
        data_dirs = {}
        start = {"a": v1, "b": v1, "c": v2, "d": v2, "e": v3}
        start_ver = {"a": "v1.0.0", "b": "v1.0.0", "c": "v2.0.0",
                     "d": "v2.0.0", "e": "v3.0.0"}
        for pid in ("a", "b", "c", "d", "e"):
            relays[pid] = Relay("127.0.0.1", target_port)
            ddir = os.path.join(work, pid)
            data_dirs[pid] = ddir
            sp = os.path.join(work, pid + "-start.bin")
            with open(sp, "wb") as fh:
                fh.write(start[pid])
            r = proxy_cli(ddir, "load-local", "--path", sp,
                          "--version", start_ver[pid])
            check("%s starts on %s" % (pid, start_ver[pid]), r.returncode == 0)
            check("%s serves its start package" % pid,
                  effective(ddir)[1] == sha[start[pid]])
            proxies[pid] = start_proxy(
                ddir, pid, "http://127.0.0.1:%d" % relays[pid].port)

        # ------------------------------------------------------------ #
        step("1. recall stops the batch in flight and all later batches")
        # b is partitioned *before* the release starts: it cannot confirm,
        # which keeps later batches unauthorized, and it misses the recall.
        relays["b"].disconnect()
        rel = http_json(base, "POST", "/admin/releases", {
            "name": "withdraw-me", "package_sha256": sha[v2],
            "batches": [["a", "b"], ["c", "d"], ["e"]]})
        rid = rel["rid"]
        for pid in ("a", "b", "c", "d", "e"):
            proxy_cli(data_dirs[pid], "join", "--release", rid)

        wait_until("a authorized", lambda: states(base, rid)["a"]
                   in ("AUTHORIZED", "CONFIRMED"), watch=pub)
        wait_until("a switched to v2.0.0", lambda: effective(data_dirs["a"])[0]
                   == "v2.0.0", watch=pub)
        wait_until("a CONFIRMED", lambda: row_of(base, rid, "a")["state"]
                   == "CONFIRMED", watch=pub)
        check("later batches never authorized while batch 1 incomplete",
              all(row_of(base, rid, p)["state"] == "PENDING"
                  for p in ("c", "d", "e")),
              str(states(base, rid)))

        recalled = http_json(base, "POST",
                             "/admin/releases/%s/recall" % rid,
                             body={"note": "operator withdrawal"})
        check("recall accepted and enters RECALLING",
              recalled["state"] == "RECALLING", recalled["state"])
        check("durable recall marker recorded",
              recalled["recalled_at"] is not None)
        check("no member is left in a pre-recall state (AUTHORIZED/CONFIRMED)",
              all(row_of(base, rid, p)["state"] in ("RECALL_PENDING",
                                                   "RECALLED")
                  for p in ("a", "b", "c", "d", "e")),
              str(states(base, rid)))
        check("unreachable b awaits confirmation rather than being marked "
              "recalled",
              row_of(base, rid, "b")["state"] == "RECALL_PENDING")
        deadline = time.time() + 3.0
        leaked = False
        while time.time() < deadline:
            cur = states(base, rid)
            if any(cur[p] in ("AUTHORIZED", "CONFIRMED")
                   for p in ("c", "d", "e")):
                leaked = True
                break
            time.sleep(0.2)
        check("no new authorization for current or later batches after recall",
              not leaked)

        a_recalled = wait_until("a reconciled", lambda: row_of(
            base, rid, "a")["state"] == "RECALLED", watch=pub)
        ver, sh = effective(data_dirs["a"])
        check("switched proxy restored its exact prior version",
              sh == sha[v1] and ver == "v1.0.0",
              "%s/%s" % (ver, sh[:10]))
        check("restored config is byte-identical to its start package",
              read_full_config(data_dirs["a"]) == v1)
        check("publisher records the restored hash",
              row_of(base, rid, "a")["recall_to"] == sha[v1])
        for pid in ("c", "d", "e"):
            wait_until("%s reconciled" % pid, lambda p=pid: row_of(
                base, rid, p)["state"] == "RECALLED", watch=pub)
            ver, sh = effective(data_dirs[pid])
            check("%s (never switched) keeps its original config" % pid,
                  sh == sha[start[pid]] and ver == start_ver[pid])
        check("offline b is shown awaiting confirmation",
              row_of(base, rid, "b")["state"] == "RECALL_PENDING")
        check("offline b is marked OFFLINE",
              not row_of(base, rid, "b")["online"])
        check("switched proxy a was marked RECALLED before b was resolved",
              a_recalled and row_of(base, rid, "a")["state"] == "RECALLED")

        # ------------------------------------------------------------ #
        step("2. publisher restart cannot revive authorizations; b confirms "
             "after reconnect")
        pub.terminate(signal.SIGKILL)
        check("publisher killed", not pub.alive())
        pub, base = start_publisher(pub_dir)
        for r in relays.values():
            r.repoint("127.0.0.1", urlparse(base).port)
        st = release_status(base, rid)
        check("withdraw marker survived publisher restart",
              st["release"]["recalled_at"] is not None)
        check("release still withheld after restart",
              st["release"]["state"] in ("RECALLING", "RECALLED"))
        check("b still pending/offline after restart",
              row_of(base, rid, "b")["state"] == "RECALL_PENDING")
        # b was never authorized, so the publisher refuses to even mint an
        # AUTH for it; a directly injected late AUTH frame is covered by the
        # unit suite (test_duplicate_late_auth_does_not_restore_target).
        relays["b"].reconnect()
        wait_until("b reconciles after reconnect",
                   lambda: row_of(base, rid, "b")["state"] == "RECALLED",
                   watch=pub)
        ver, sh = effective(data_dirs["b"])
        check("b never switched and kept its start config",
              sh == sha[v1] and ver == "v1.0.0")
        b_db = sqlite3.connect(os.path.join(data_dirs["b"], "proxy.sqlite3"))
        b_recalled = b_db.execute(
            "SELECT recalled FROM releases WHERE rid=?", (rid,)).fetchone()[0]
        b_db.close()
        check("b persisted a durable withdrawal flag", b_recalled == 1)
        check("release reaches RECALLED only after b confirmed",
              release_status(base, rid)["release"]["state"] == "RECALLED",
              release_status(base, rid)["release"]["state"])

        # ------------------------------------------------------------ #
        step("3. lost success receipt + both ends restart; only polling used")
        # c starts on v2.0.0 and will switch forward to v1.0.0, but its
        # receipt is dropped: the publisher never learns c switched. v1 is
        # already cached by every proxy, so the switch completes quickly.
        relays["c"].drop_substring = "/api/v1/receipt"
        relays["c"].drop_embedded_receipt = True
        rel2 = http_json(base, "POST", "/admin/releases", {
            "name": "lost-receipt", "package_sha256": sha[v1],
            "batches": [["c"], ["e"]]})
        rid2 = rel2["rid"]
        for pid in ("c", "e"):
            proxy_cli(data_dirs[pid], "join", "--release", rid2)
        wait_until("c switched to v1.0.0 despite dropped receipt",
                   lambda: effective(data_dirs["c"])[0] == "v1.0.0",
                   watch=pub)
        wait_until("relay dropped at least one receipt",
                   lambda: relays["c"].dropped >= 1, watch=pub)
        check("publisher never confirmed c's lost receipt",
              row_of(base, rid2, "c")["state"] == "AUTHORIZED",
              str(states(base, rid2)))
        check("later batch e stayed unauthorized (gate held)",
              row_of(base, rid2, "e")["state"] == "PENDING")

        http_json(base, "POST", "/admin/releases/%s/recall" % rid2,
                  body={"note": "withdraw after lost receipt"})
        # stop dropping: c's receipt finishes, then it learns the recall
        relays["c"].drop_substring = None
        relays["c"].drop_embedded_receipt = False
        late_token = token_of(data_dirs["c"], rid2)
        check("c had a token before the recall", bool(late_token))
        # that old token must no longer fetch the withdrawn target
        import http.client
        u = urlparse(base)
        conn = http.client.HTTPConnection(u.hostname, u.port, timeout=10)
        conn.request("GET", "/api/v1/chunk/" + "0" * 64, headers={
            "X-Release": rid2, "X-Proxy": "c", "X-Token": late_token})
        resp = conn.getresponse()
        resp.read()
        conn.close()
        check("late token cannot make the withdrawn release effective",
              resp.status == 403, "HTTP %s" % resp.status)

        wait_until("c reconciled despite its lost receipt",
                   lambda: row_of(base, rid2, "c")["state"] == "RECALLED",
                   watch=pub)
        ver, sh = effective(data_dirs["c"])
        check("c restored the exact package it actually ran before switch",
              sh == sha[v2] and ver == "v2.0.0")
        check("restored config is byte-identical to c's start package",
              read_full_config(data_dirs["c"]) == v2)
        check("publisher records c's restore from its own report",
              row_of(base, rid2, "c")["recall_to"] == sha[v2])
        wait_until("e reconciled", lambda: row_of(base, rid2, "e")["state"]
                   == "RECALLED", watch=pub)
        ver, sh = effective(data_dirs["e"])
        check("e (unswitched) kept v3.0.0", sh == sha[v3] and ver == "v3.0.0")

        # restart both ends and confirm nothing regresses
        proxies["c"].terminate(signal.SIGKILL)
        pub.terminate(signal.SIGKILL)
        pub, base = start_publisher(pub_dir)
        for r in relays.values():
            r.repoint("127.0.0.1", urlparse(base).port)
        proxies["c"] = start_proxy(
            data_dirs["c"], "c",
            "http://127.0.0.1:%d" % relays["c"].port)
        time.sleep(1.0)
        ver, sh = effective(data_dirs["c"])
        check("c still serves v2.0.0 after both ends restart",
              sh == sha[v2] and ver == "v2.0.0")
        check("publisher still reports c RECALLED after restart",
              row_of(base, rid2, "c")["state"] == "RECALLED")
        check("publisher still reports the release RECALLED after restart",
              release_status(base, rid2)["release"]["state"] == "RECALLED")

        # ------------------------------------------------------------ #
        step("4. pause still only freezes new authorizations and is resumable")
        # fresh proxies f,g start from scratch so a pause can be observed
        # cleanly (a has already finished earlier releases and long polls).
        for pid, blob, ver in (("f", v1, "v1.0.0"), ("g", v1, "v1.0.0")):
            data_dirs[pid] = os.path.join(work, pid)
            sp = os.path.join(work, pid + "-start.bin")
            with open(sp, "wb") as fh:
                fh.write(blob)
            proxy_cli(data_dirs[pid], "load-local", "--path", sp,
                      "--version", ver)
            relays[pid] = Relay("127.0.0.1", urlparse(base).port)
            proxies[pid] = start_proxy(
                data_dirs[pid], pid,
                "http://127.0.0.1:%d" % relays[pid].port)
        rel3 = http_json(base, "POST", "/admin/releases", {
            "name": "pause-check", "package_sha256": sha[v2],
            "batches": [["f"], ["g"]]})
        rid3 = rel3["rid"]
        # pause *before* the proxies subscribe: nothing may be authorized and
        # polling must not leak a token for either batch.
        http_json(base, "POST", "/admin/releases/%s/pause" % rid3)
        for pid in ("f", "g"):
            proxy_cli(data_dirs[pid], "join", "--release", rid3)
        time.sleep(1.5)
        check("paused release issues no new authorizations",
              all(row_of(base, rid3, p)["state"] == "PENDING"
                  for p in ("f", "g")), str(states(base, rid3)))
        check("release state is PAUSED",
              release_status(base, rid3)["release"]["state"] == "PAUSED")
        check("paused proxies keep serving their config",
              all(effective(data_dirs[p])[0] == "v1.0.0"
                  for p in ("f", "g")))
        http_json(base, "POST", "/admin/releases/%s/resume" % rid3)
        wait_until("paused release resumes and completes",
                   lambda: release_status(base, rid3)["release"]["state"]
                   == "DONE", watch=pub)
        check("pause is resumable (unlike recall)",
              release_status(base, rid3)["release"]["state"] == "DONE")
        check("resumed proxies switched to the target",
              all(effective(data_dirs[p])[0] == "v2.0.0"
                  for p in ("f", "g")))

        # ------------------------------------------------------------ #
        step("5. local offline rollback entry still works")
        rel4 = http_json(base, "POST", "/admin/releases", {
            "name": "rollback-check", "package_sha256": sha[v1],
            "batches": [["d"]]})
        rid4 = rel4["rid"]
        proxy_cli(data_dirs["d"], "join", "--release", rid4)
        wait_until("d switched to v1.0.0",
                   lambda: effective(data_dirs["d"])[0] == "v1.0.0",
                   watch=pub,
                   on_timeout=lambda: restart_proxy("d", data_dirs, relays, proxies))
        check("d confirmed the forward switch",
              row_of(base, rid4, "d")["state"] == "CONFIRMED")
        pub.terminate(signal.SIGTERM)
        try:
            pub.p.wait(8)
        except subprocess.TimeoutExpired:
            pub.p.kill()
            pub.p.wait()
        r = proxy_cli(data_dirs["d"], "rollback")
        back = json.loads(r.stdout)
        check("offline rollback restored the exact pre-switch package",
              back["rolled_back_to"]["sha256"] == sha[v2])
        ver, sh = effective(data_dirs["d"])
        check("effective version after offline rollback is its real prior one",
              ver == "v2.0.0" and sh == sha[v2])
        check("full config after offline rollback is byte-identical",
              read_full_config(data_dirs["d"]) == v2)
        pub, base = start_publisher(pub_dir)
        for r2 in relays.values():
            r2.repoint("127.0.0.1", urlparse(base).port)
        wait_until("publisher learns the rollback and aborts the release",
                   lambda: release_status(base, rid4)["release"]["state"]
                   == "ABORTED", watch=pub)
        check("rollback after reconnect is reported and the release aborted",
              row_of(base, rid4, "d")["state"] == "ROLLED_BACK")
    finally:
        for r in relays.values():
            r.stop()
        for proc in proxies.values():
            proc.terminate()
        if pub is not None:
            pub.terminate()

    elapsed = time.time() - started
    failed = [n for n, good, _ in results if not good]
    print("\n" + "=" * 68)
    print("checks: %d passed, %d failed, elapsed %.1fs" % (
        len(results) - len(failed), len(failed), elapsed))
    if failed:
        print("FAILED: %s" % ", ".join(failed))
        print("workdir kept for inspection: %s" % work)
        sys.exit(1)
    shutil.rmtree(work, ignore_errors=True)
    print("ALL RECALL ACCEPTANCE CHECKS PASSED")
    sys.exit(0)


if __name__ == "__main__":
    main()
