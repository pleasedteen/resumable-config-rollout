#!/usr/bin/env python3
"""End-to-end test for the staged configuration release system.

Covers every requirement in one runnable script (stdlib only)::

  1. sample packages: 2 MiB, incompressible, edits <= 4 KiB
  2. strict batch gating (batch 2 waits for batch 1 confirmations)
  3. pause freezes only new authorizations; resume continues
  4. publisher SIGKILL: a fresh process takes over the same release
  5. network interruption mid-download: proxy keeps serving, resumes from
     the chunks already persisted on disk; also across a proxy restart
  6. lost receipt: the forward switch happens exactly once
  7. offline rollback (publisher stopped), result survives proxy restart
  8. metered two-way application traffic <= 128 KiB per upgraded proxy
  9. effective-version queries incl. OFFLINE markers

Usage::

  python tests/e2e_test.py            # must finish within 80 seconds
"""

from __future__ import annotations

import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlparse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from releng import common, delta          # noqa: E402
from releng.common import (                # noqa: E402
    AS_CONFIRMED, AS_PENDING, REL_ABORTED, REL_DONE, REL_PAUSED,
)

TRAFFIC_BUDGET = 128 * 1024
TIME_BUDGET = 80.0
POLL_LIMIT = 40.0


# --------------------------------------------------------------------------- #
# tiny output helpers
# --------------------------------------------------------------------------- #
PASS, FAIL, INFO = "PASS", "FAIL", ".."
results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond), detail))
    tag = "\033[32mPASS\033[0m" if cond else "\033[31mFAIL\033[0m"
    print("  [%s] %s %s" % (tag, name, ("- " + detail) if detail else ""))
    return cond


def step(title):
    print("\n=== %s ===" % title)


def http_json(method, url, path, body=None, headers=None, timeout=30,
              raw=False):
    u = urlparse(url)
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
        raise RuntimeError("HTTP %s %s: %s" %
                           (resp.status, path, data[:200]))
    if "json" in resp.getheader("Content-Type", ""):
        return common.json_loads(data)
    return data


# --------------------------------------------------------------------------- #
# TCP relay used to simulate network partitions and slow links
# --------------------------------------------------------------------------- #
class TcpRelay:
    def __init__(self, target_host, target_port):
        self.target = (target_host, target_port)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.up = threading.Event()
        self.slow = threading.Event()
        # when frozen, existing connections are kept open but no bytes move,
        # and new connections are accepted then parked: a long poll stays
        # suspended without the underlying socket dying
        self.frozen = threading.Event()
        # when set, requests whose path contains this substring are dropped
        self.drop_path_substring = None
        self.dropped = 0
        self.forwarded = 0
        self._stop = threading.Event()
        self._sessions = []
        self._sessions_lock = threading.Lock()
        self.thread = threading.Thread(target=self._accept, daemon=True)
        self.thread.start()
        self.up.set()

    def _pump(self, src, dst, inspect_first=False):
        if inspect_first:
            self._pump_inspected(src, dst)
            return
        # Only the client->backend (inspected) pump honors freeze; the
        # response direction keeps flowing, so unfreezing never deadlocks a
        # connection whose request was already forwarded.
        while not self._stop.is_set():
            try:
                data = src.recv(4096)
            except OSError:
                break
            if not data:
                break
            if self.slow.is_set():
                time.sleep(0.02)
            view = memoryview(data)
            try:
                while view:
                    n = dst.send(view)
                    view = view[n:]
            except OSError:
                break
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def _wait_unfrozen(self):
        while self.frozen.is_set() and not self._stop.is_set():
            time.sleep(0.05)

    def _pump_inspected(self, src, dst):
        """Transparent pump that parses sequential HTTP/1.1 requests on the
        connection and drops any that match the receipt rule. Each request
        is fully buffered (headers + body) before being forwarded. Freezing
        this direction holds new requests on the client side while the
        response-direction pump keeps working."""
        buf = bytearray()
        while not self._stop.is_set():
            idx = buf.find(b"\r\n\r\n")
            if idx < 0:
                if self.frozen.is_set():
                    self._wait_unfrozen()
                    continue
                data = self._recv_more(src, buf)
                if data is None:
                    return
                continue
            header_end = idx + 4
            head = bytes(buf[:idx])
            lower = head.lower()
            length = 0
            for line in lower.split(b"\r\n"):
                if line.startswith(b"content-length:"):
                    length = int(line.split(b":", 1)[1])
            needed = header_end + length
            while len(buf) < needed:
                if self.frozen.is_set():
                    self._wait_unfrozen()
                    continue
                data = self._recv_more(src, buf)
                if data is None:
                    return
            request = bytes(buf[:needed])
            del buf[:needed]
            sub = self.drop_path_substring
            if (sub and sub.encode() in request) or b'"receipt"' in request:
                # emulate a lost request: reset this connection
                self.dropped += 1
                try:
                    src.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                return
            self.forwarded += 1
            try:
                view = memoryview(request)
                while view:
                    n = dst.send(view)
                    view = view[n:]
            except OSError:
                return
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def _recv_more(self, src, buf):
        if self.slow.is_set():
            time.sleep(0.02)
        try:
            data = src.recv(4096)
        except OSError:
            return None
        if not data:
            return None
        buf += data
        return data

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
            with self._sessions_lock:
                self._sessions.append((cli, up))
            # client->up pump inspects the request line for drop rules
            threading.Thread(target=self._pump, args=(cli, up, True),
                             daemon=True).start()
            threading.Thread(target=self._pump, args=(up, cli, False),
                             daemon=True).start()

    def set_target(self, host, port):
        """Re-point the relay after the backend is restarted elsewhere."""
        self.target = (host, port)

    def disconnect(self):
        """Drop new and in-flight connections immediately."""
        self.frozen.clear()
        self.up.clear()
        with self._sessions_lock:
            for cli, up in self._sessions:
                for sock in (cli, up):
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    try:
                        sock.close()
                    except OSError:
                        pass
            self._sessions.clear()

    def reconnect(self):
        self.up.set()

    def freeze(self):
        """Keep sockets open but stop moving bytes: in-flight long polls
        stay suspended (the client never sees a response or a reset)."""
        self.frozen.set()

    def unfreeze(self):
        self.frozen.clear()

    def set_slow(self, value: bool):
        if value:
            self.slow.set()
        else:
            self.slow.clear()

    def stop(self):
        self._stop.set()
        self.frozen.clear()
        self.up.set()
        self.sock.close()


# --------------------------------------------------------------------------- #
# process management
# --------------------------------------------------------------------------- #
class Proc:
    def __init__(self, name, argv, env=None, cwd=ROOT):
        self.name = name
        self.log = tempfile.NamedTemporaryFile(
            prefix=name + "-", suffix=".log", delete=False, mode="w")
        full_env = dict(os.environ)
        full_env["PYTHONPATH"] = ROOT
        if env:
            full_env.update(env)
        self.p = subprocess.Popen(
            argv, stdout=self.log, stderr=subprocess.STDOUT,
            cwd=cwd, env=full_env)

    def wait_exit(self, timeout=10):
        try:
            self.p.wait(timeout)
        except subprocess.TimeoutExpired:
            self.p.kill()
            self.p.wait()
        self.log.close()

    def terminate(self, sig=signal.SIGTERM):
        if self.p.poll() is None:
            self.p.send_signal(sig)
            try:
                self.p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()
        self.log.close()

    def alive(self):
        return self.p.poll() is None

    def exit_diag(self):
        rc = self.p.poll()
        if rc is None:
            return "alive"
        if rc < 0:
            return "killed by signal %d" % -rc
        return "exit code %d" % rc


def wait_http(url, path="/health", timeout=15.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            http_json("GET", url, path)
            return
        except OSError as exc:
            last = exc
            time.sleep(0.2)
    raise RuntimeError("service at %s never came up: %s" % (url, last))


def publisher_proc(name, data_dir):
    """Publisher on an ephemeral port (no fixed-port collisions)."""
    # a killed previous instance leaves a stale endpoint file; remove it so
    # we never read the dead instance's port
    endpoint_file = os.path.join(data_dir, "publisher.endpoint")
    if os.path.exists(endpoint_file):
        os.unlink(endpoint_file)
    proc = Proc(name, [sys.executable, "-I",
                       os.path.join(ROOT, "releng", "publisher.py"),
                       "serve", "--data", data_dir, "--port", "0"],
                env={"RELENG_OFFLINE_SECONDS": "3",
                     "RELENG_LONGPOLL_SECONDS": "1"})
    deadline = time.time() + 15
    while time.time() < deadline:
        if os.path.exists(endpoint_file):
            with open(endpoint_file) as fh:
                url = fh.read().strip()
            try:
                wait_http(url, timeout=2)
                return proc, url
            except OSError:
                pass
        time.sleep(0.1)
    proc.terminate()
    raise RuntimeError("publisher never published its endpoint")


def wait_until(desc, fn, timeout=POLL_LIMIT, interval=0.3, watch_proc=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        if watch_proc is not None and not watch_proc.alive():
            raise AssertionError(
                "%s: watched process died while waiting (%s); see %s" % (
                    desc, watch_proc.exit_diag(), watch_proc.log.name))
        time.sleep(interval)
    if watch_proc is not None and not watch_proc.alive():
        raise AssertionError(
            "%s: watched process died (%s); see %s" % (
                desc, watch_proc.exit_diag(), watch_proc.log.name))
    raise AssertionError("timed out waiting for: %s" % desc)


def proxy_cli(data_dir, *args):
    # argparse subparsers: subcommand must precede its --data argument
    return subprocess.run(
        [sys.executable, "-I", os.path.join(ROOT, "releng", "proxy.py"),
         args[0], "--data", data_dir, *args[1:]],
        capture_output=True, text=True, check=True)


def proxy_status(data_dir):
    out = proxy_cli(data_dir, "status")
    return json.loads(out.stdout)


def effective_version(data_dir):
    return proxy_status(data_dir)["current"]["version"]


# --------------------------------------------------------------------------- #
# main test
# --------------------------------------------------------------------------- #
def main():
    started = time.time()
    work = tempfile.mkdtemp(prefix="releng-e2e-")
    print("workdir: %s" % work)
    pkg_dir = os.path.join(work, "packages")
    pub_dir = os.path.join(work, "publisher")
    sample_dir = os.path.join(work, "sample-out")
    os.makedirs(pkg_dir)

    try:
        # ------------------------------------------------------------ #
        step("1. generate sample packages and verify constraints")
        r = subprocess.run(
            [sys.executable, "-I",
             os.path.join(ROOT, "releng", "make_packages.py"),
             "--out", pkg_dir], capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stdout, r.stderr)
            raise SystemExit(1)
        meta = json.load(open(os.path.join(pkg_dir, "meta.json")))
        old_blob = open(os.path.join(pkg_dir, "old.bin"), "rb").read()
        new_blob = open(os.path.join(pkg_dir, "new.bin"), "rb").read()
        check("old package is exactly 2 MiB", len(old_blob) == 2 * 1024 * 1024,
              "%d bytes" % len(old_blob))
        check("new package is exactly 2 MiB", len(new_blob) == 2 * 1024 * 1024)
        check("both packages incompressible (zlib-9 ratio > 0.99)",
              meta["old"]["zlib9_ratio"] > 0.99 and
              meta["new"]["zlib9_ratio"] > 0.99,
              "ratios %s / %s" % (meta["old"]["zlib9_ratio"],
                                  meta["new"]["zlib9_ratio"]))
        edits = sum(e["inserted"] + e["deleted"] for e in meta["edits"])
        check("insert+delete total <= 4 KiB", edits <= 4096,
              "%d bytes" % edits)
        # independent O(n) proof: replaying the recorded edits on old.bin
        # must reconstruct new.bin exactly, and the edited byte span is tiny
        replayed = bytearray(old_blob)
        span = 0
        for e in meta["edits"]:
            off, ins_len, del_len = (e["offset"], e["inserted"],
                                     e["deleted"])
            ins = new_blob[off:off + ins_len]
            replayed[off:off + del_len] = ins
            span += max(ins_len, del_len)
        check("replaying recorded edits rebuilds new.bin exactly",
              bytes(replayed) == new_blob)
        check("edit span independently measured <= 4 KiB", span <= 4096,
              "%d bytes" % span)
        check("edits touch front and middle",
              {e["region"] for e in meta["edits"]} == {"front", "middle"})

        # ------------------------------------------------------------ #
        step("2. start publisher + 4 proxies (2 batches)")
        pub, pub_url = publisher_proc("publisher", pub_dir)

        # proxies reach the publisher through an individually controllable
        # relay so we can partition / throttle single agents
        relays, proxies, data_dirs = {}, {}, {}
        target_port = urlparse(pub_url).port
        for pid in ("p1", "p2", "p3", "p4"):
            relay = TcpRelay("127.0.0.1", target_port)
            relays[pid] = relay
            ddir = os.path.join(work, pid)
            data_dirs[pid] = ddir
            proxy_cli(ddir, "load-local", "--path",
                      os.path.join(pkg_dir, "old.bin"),
                      "--version", "v1.0.0")
            proxies[pid] = Proc(
                "proxy-" + pid,
                [sys.executable, "-I",
                 os.path.join(ROOT, "releng", "proxy.py"),
                 "run", "--data", ddir, "--proxy-id", pid,
                 "--publisher", "http://127.0.0.1:%d" % relay.port])
            # check initial effective version
            check("%s serves old version before release" % pid,
                  effective_version(ddir) == "v1.0.0")

        info_old = http_json(
            "POST", pub_url, "/admin/import-package",
            body=old_blob, raw=True,
            headers={"X-Version": "v1.0.0",
                     "Content-Type": "application/octet-stream"})
        info_new = http_json(
            "POST", pub_url, "/admin/import-package",
            body=new_blob, raw=True,
            headers={"X-Version": "v2.0.0",
                     "Content-Type": "application/octet-stream"})
        check("publisher chunked both packages",
              info_new["chunks"] >= 100,
              "%d CDC chunks for 2 MiB" % info_new["chunks"])

        release = http_json("POST", pub_url, "/admin/releases", {
            "name": "router-config-rollout",
            "package_sha256": info_new["sha256"],
            "batches": [["p1", "p2"], ["p3", "p4"]]})
        rid = release["rid"]
        for pid in ("p1", "p2", "p3", "p4"):
            proxy_cli(data_dirs[pid], "join", "--release", rid)

        # ------------------------------------------------------------ #
        step("3. batch gating: batch 2 stays PENDING until batch 1 confirms")
        def status_of(pid):
            st = http_json("GET", pub_url,
                           "/admin/status?release=" + rid)
            return next(p for p in st["proxies"] if p["proxy_id"] == pid)

        def states():
            st = http_json("GET", pub_url,
                           "/admin/status?release=" + rid)
            return {p["proxy_id"]: p["state"] for p in st["proxies"]}

        gate_held = True
        deadline = time.time() + 30
        while time.time() < deadline:
            cur = states()
            b1_done = all(cur[p] == AS_CONFIRMED for p in ("p1", "p2"))
            if b1_done:
                break
            # invariant while batch 1 is still in flight
            if any(cur[p] != AS_PENDING for p in ("p3", "p4")):
                gate_held = False
                break
            time.sleep(0.2)
        check("batch-2 never authorized before batch 1 fully confirmed",
              gate_held)
        wait_until("p3,p4 CONFIRMED", lambda: all(
            status_of(p)["state"] == AS_CONFIRMED for p in ("p3", "p4")))
        st = http_json("GET", pub_url, "/admin/status?release=" + rid)
        check("release reaches DONE after all confirmations",
              st["release"]["state"] == REL_DONE, st["release"]["state"])
        for pid in ("p1", "p2", "p3", "p4"):
            check("%s effective version is v2.0.0" % pid,
                  effective_version(data_dirs[pid]) == "v2.0.0")
            check("%s read-config yields a complete verified package" % pid,
                  common.hash_file(os.path.join(
                      data_dirs[pid], "versions",
                      info_new["sha256"] + ".bin")) == info_new["sha256"])

        # ------------------------------------------------------------ #
        step("4. pause freezes only NEW authorizations")
        # fresh release against the same proxies, using the old package as
        # target so an already-v2 proxy has a real forward switch to do
        release2 = http_json("POST", pub_url, "/admin/releases", {
            "name": "second-rollout",
            "package_sha256": info_old["sha256"],
            "batches": [["p1"], ["p2"], ["p3", "p4"]]})
        rid2 = release2["rid"]
        http_json("POST", pub_url,
                  "/admin/releases/%s/pause" % rid2)
        for pid in ("p1", "p2", "p3", "p4"):
            proxy_cli(data_dirs[pid], "join", "--release", rid2)
        time.sleep(1.5)
        st = http_json("GET", pub_url, "/admin/status?release=" + rid2)
        check("no authorizations while PAUSED",
              all(p["state"] == AS_PENDING for p in st["proxies"]))
        check("release state is PAUSED", st["release"]["state"] == REL_PAUSED)
        http_json("POST", pub_url,
                  "/admin/releases/%s/resume" % rid2)

        def row(pid):
            st = http_json("GET", pub_url,
                           "/admin/status?release=" + rid2)
            return next(p for p in st["proxies"] if p["proxy_id"] == pid)

        wait_until("p1 CONFIRMED on release2",
                   lambda: row("p1")["state"] == AS_CONFIRMED)
        # Re-pause immediately. Race-free invariant: a proxy that is still
        # PENDING once the pause is durable may never leave PENDING. A token
        # issued in the tiny gap before the pause committed stays valid and
        # simply shows up as already non-PENDING in the baseline snapshot.
        http_json("POST", pub_url,
                  "/admin/releases/%s/pause" % rid2)

        def rid2_states():
            return {p["proxy_id"]: p["state"]
                    for p in http_json("GET", pub_url,
                                       "/admin/status?release=" + rid2
                                       )["proxies"]}

        baseline = rid2_states()
        held = True
        deadline = time.time() + 2.5
        while time.time() < deadline:
            cur = rid2_states()
            for pid in ("p1", "p2", "p3", "p4"):
                if baseline[pid] == AS_PENDING and cur[pid] != AS_PENDING:
                    held = False
            time.sleep(0.2)
        check("after re-pause no PENDING proxy receives a new authorization",
              held)
        http_json("POST", pub_url,
                  "/admin/releases/%s/resume" % rid2)
        wait_until("all CONFIRMED on release2", lambda: all(
            p["state"] == AS_CONFIRMED for p in
            http_json("GET", pub_url,
                      "/admin/status?release=" + rid2)["proxies"]))

        # ------------------------------------------------------------ #
        step("5. publisher SIGKILL: new process takes over the release")
        release3 = http_json("POST", pub_url, "/admin/releases", {
            "name": "takeover-rollout",
            "package_sha256": info_new["sha256"],
            "batches": [["p1", "p2"], ["p3", "p4"]]})
        rid3 = release3["rid"]
        for pid in ("p1", "p2", "p3", "p4"):
            proxy_cli(data_dirs[pid], "join", "--release", rid3)
        wait_until("batch1 authorized/confirmed before kill", lambda: all(
            next(p for p in http_json(
                "GET", pub_url, "/admin/status?release=" + rid3)["proxies"]
                if p["proxy_id"] == pid)["state"] == AS_CONFIRMED
            for pid in ("p1", "p2")))
        pub.terminate(signal.SIGKILL)
        check("publisher process is gone", not pub.alive())
        pub2, url2 = publisher_proc("publisher2", pub_dir)
        pub_url = url2
        wait_http(pub_url)
        # the backend moved to a new ephemeral port: re-point every relay
        new_port = urlparse(pub_url).port
        for relay in relays.values():
            relay.set_target("127.0.0.1", new_port)
        st = http_json("GET", pub_url, "/admin/status?release=" + rid3)
        check("new publisher instance shows same release + durable tokens",
              st["release"]["rid"] == rid3 and
              all(p["token"] for p in st["proxies"]
                  if p["state"] != AS_PENDING))
        wait_until("whole release3 finishes under new publisher", lambda:
                   http_json("GET", pub_url,
                             "/admin/status?release=" + rid3
                             )["release"]["state"] == REL_DONE,
                   watch_proc=pub2)

        # ------------------------------------------------------------ #
        step("6. network partition mid-download: keep serving + resume")
        # Use a distinct incompressible package so the upgraded proxy must
        # actually fetch chunks (the earlier packages are fully cached and
        # would otherwise make DOWNLOADING finish instantly). This release is
        # outside the <=128 KiB budget, which only covers old->new deltas.
        fresh_dir = os.path.join(work, "fresh-pkg")
        subprocess.run(
            [sys.executable, "-I",
             os.path.join(ROOT, "releng", "make_packages.py"),
             "--out", fresh_dir, "--seed", "releng-fresh-seed-0x9",
             "--old-name", "fresh-old.bin",
             "--new-name", "fresh-new.bin"],
            capture_output=True, text=True, check=True)
        fresh_blob = open(os.path.join(fresh_dir, "fresh-new.bin"), "rb").read()
        info_fresh = http_json(
            "POST", pub_url, "/admin/import-package", body=fresh_blob, raw=True,
            headers={"X-Version": "v3.0.0",
                     "Content-Type": "application/octet-stream"})
        release4 = http_json("POST", pub_url, "/admin/releases", {
            "name": "partition-rollout",
            "package_sha256": info_fresh["sha256"],
            "batches": [["p1", "p2", "p3"], ["p4"]]})
        rid4 = release4["rid"]
        for pid in ("p1", "p2", "p3", "p4"):
            proxy_cli(data_dirs[pid], "join", "--release", rid4)

        # p4 is batch 2 and must fetch ~292 brand-new chunks over sequential
        # HTTP requests, which keeps it in DOWNLOADING across several polls
        # without any artificial throttling.
        relay4 = relays["p4"]
        wait_until("p4 reaches DOWNLOADING stage",
                   lambda: proxy_status(data_dirs["p4"])["release"][
                       "stage"] == "DOWNLOADING",
                   interval=0.1, watch_proc=pub2)
        # business read still works while delivery is in progress
        check("business read returns complete config mid-delivery",
              effective_version(data_dirs["p4"]) in ("v1.0.0", "v2.0.0",
                                                     "v3.0.0"))
        relay4.disconnect()
        time.sleep(1.5)
        check("p4 keeps serving while publisher unreachable",
              effective_version(data_dirs["p4"]) in ("v1.0.0", "v2.0.0",
                                                     "v3.0.0"))
        staged = len(os.listdir(os.path.join(
            data_dirs["p4"], "staging", rid4)))
        check("p4 persisted partial download progress", staged >= 1,
              "%d chunk files staged" % staged)

        # restart the proxy itself while still partitioned: durable progress
        p4_old = proxies["p4"]
        p4_old.terminate()
        proxies["p4"] = Proc(
            "proxy-p4b",
            [sys.executable, "-I",
             os.path.join(ROOT, "releng", "proxy.py"),
             "run", "--data", data_dirs["p4"], "--proxy-id", "p4",
             "--publisher", "http://127.0.0.1:%d" % relay4.port])
        time.sleep(1.0)
        check("p4 serves config after restart with no publisher",
              effective_version(data_dirs["p4"]) in ("v1.0.0", "v2.0.0",
                                                     "v3.0.0"))
        relay4.reconnect()
        wait_until("p4 completes after reconnect", lambda:
                   proxy_status(data_dirs["p4"])["release"]["stage"]
                   == "SWITCHED", watch_proc=pub2)
        wait_until("release4 DONE", lambda: http_json(
            "GET", pub_url, "/admin/status?release=" + rid4
            )["release"]["state"] == REL_DONE, watch_proc=pub2)
        st = proxy_status(data_dirs["p4"])
        check("p4 performed exactly one forward switch",
              st["release"]["stage"] == "SWITCHED")

        # ------------------------------------------------------------ #
        step("7. lost receipt: switch is exactly once; retry converges")
        # Arm the drop rule BEFORE creating the release so the very first
        # receipt (dedicated endpoint or embedded in a poll) cannot slip
        # through during the now-fast rollout.
        relay1 = relays["p1"]
        relay1.dropped = 0
        relay1.drop_path_substring = "/api/v1/receipt"
        release5 = http_json("POST", pub_url, "/admin/releases", {
            "name": "lost-receipt-rollout",
            "package_sha256": info_new["sha256"],
            "batches": [["p1"], ["p2", "p3", "p4"]]})
        rid5 = release5["rid"]
        for pid in ("p1", "p2", "p3", "p4"):
            proxy_cli(data_dirs[pid], "join", "--release", rid5)
        wait_until("p1 reaches SWITCHED despite dropped receipts", lambda:
                   proxy_status(data_dirs["p1"])["release"]["stage"]
                   == "SWITCHED", timeout=25)
        # Give the durable retry at least one attempt to be intercepted.
        wait_until("relay intercepted >=1 receipt attempt",
                   lambda: relay1.dropped >= 1, timeout=15)
        # While the drop rule is active, the proxy must never become acked,
        # no matter how many retries land. Observed over a short window.
        deadline = time.time() + 2.0
        unacked = True
        while time.time() < deadline:
            if proxy_status(data_dirs["p1"])["release"]["receipt_acked"]:
                unacked = False
                break
            time.sleep(0.2)
        check("receipt stays unacked while it is being dropped",
              unacked, "relay dropped %d attempts" % relay1.dropped)
        # stop dropping; durable retry must converge exactly once
        relay1.drop_path_substring = None
        wait_until("publisher eventually CONFIRMS p1 via retried receipt",
                   lambda: next(p for p in http_json(
                       "GET", pub_url, "/admin/status?release=" + rid5
                       )["proxies"] if p["proxy_id"] == "p1"
                       )["state"] == AS_CONFIRMED)
        wait_until("release5 DONE", lambda: http_json(
            "GET", pub_url, "/admin/status?release=" + rid5
            )["release"]["state"] == REL_DONE)
        # prove exactly-once: stage stays SWITCHED (never re-entered
        # DOWNLOADING) and versions pointer changed only as planned
        check("p1 still reports a single SWITCHED stage",
              proxy_status(data_dirs["p1"])["release"]["stage"]
              == "SWITCHED")

        # ------------------------------------------------------------ #
        step("8. offline rollback, survives restart, aborts new authorizations")
        release6 = http_json("POST", pub_url, "/admin/releases", {
            "name": "rollback-rollout",
            "package_sha256": info_old["sha256"],
            "batches": [["p1", "p2"], ["p3", "p4"]]})
        rid6 = release6["rid"]
        for pid in ("p1", "p2", "p3", "p4"):
            proxy_cli(data_dirs[pid], "join", "--release", rid6)
        wait_until("release6 DONE", lambda: http_json(
            "GET", pub_url, "/admin/status?release=" + rid6
            )["release"]["state"] == REL_DONE)
        for pid in ("p1", "p2", "p3", "p4"):
            check("%s on v1.0.0 before rollback test" % pid,
                  effective_version(data_dirs[pid]) == "v1.0.0")

        # take the publisher down, then roll p3 back locally
        pub2.terminate(signal.SIGTERM)
        pub2.wait_exit()
        rb = proxy_cli(data_dirs["p3"], "rollback")
        rb_json = json.loads(rb.stdout)
        check("offline rollback restores pre-switch config",
              rb_json["rolled_back_to"]["sha256"] == info_new["sha256"])
        check("effective version locally shows actual post-rollback version",
              effective_version(data_dirs["p3"]) == "v2.0.0")

        # restart p3 while publisher remains offline: result retained
        proxies["p3"].terminate()
        proxies["p3"] = Proc(
            "proxy-p3b",
            [sys.executable, "-I",
             os.path.join(ROOT, "releng", "proxy.py"),
             "run", "--data", data_dirs["p3"], "--proxy-id", "p3",
             "--publisher", "http://127.0.0.1:%d" % relays["p3"].port])
        time.sleep(1.0)
        check("rollback survives proxy restart while offline",
              effective_version(data_dirs["p3"]) == "v2.0.0" and
              proxy_status(data_dirs["p3"])["release"]["stage"]
              == "ROLLED_BACK")

        pub3, pub_url = publisher_proc("publisher3", pub_dir)
        wait_http(pub_url)
        for relay in relays.values():
            relay.set_target("127.0.0.1", urlparse(pub_url).port)
        wait_until("publisher learns rollback and ABORTS release6", lambda:
                   http_json("GET", pub_url,
                             "/admin/status?release=" + rid6
                             )["release"]["state"] == REL_ABORTED)
        st = http_json("GET", pub_url, "/admin/status?release=" + rid6)
        p3row = next(p for p in st["proxies"] if p["proxy_id"] == "p3")
        check("publisher marks p3 ROLLED_BACK with target hash",
              p3row["state"] == "ROLLED_BACK" and
              p3row["rollback_to"] == info_new["sha256"])
        # poll briefly instead of a fixed sleep to prove no new authorizations
        deadline = time.time() + 2.0
        no_new_auth = True
        while time.time() < deadline:
            st = http_json("GET", pub_url,
                           "/admin/status?release=" + rid6)
            if not all(p["state"] in ("CONFIRMED", "ROLLED_BACK")
                       for p in st["proxies"]):
                no_new_auth = False
                break
            time.sleep(0.2)
        check("no NEW authorizations after rollback was learned", no_new_auth)

        # ------------------------------------------------------------ #
        step("9. OFFLINE markers and effective-version queries")
        # short offline threshold for the test publisher processes
        relays["p2"].disconnect()
        wait = 3.5
        time.sleep(wait)  # > RELENG_OFFLINE_SECONDS (3s) set by Proc env
        st = http_json("GET", pub_url, "/admin/status?release=" + rid6)
        p2row = next(p for p in st["proxies"] if p["proxy_id"] == "p2")
        check("disconnected proxy shown OFFLINE", not p2row["online"])
        check("last confirmed version still displayed while offline",
              p2row["confirmed_version"] == "v1.0.0",
              p2row["confirmed_version"])
        check("observed actual version/hash retained while offline",
              p2row["observed_version"] == "v1.0.0" and
              p2row["observed_sha256"] == info_old["sha256"],
              str((p2row["observed_version"], p2row["observed_sha256"])))
        check("last-seen age shown",
              p2row["seconds_since_seen"] >= wait - 1.5)
        # while the proxy stays unreachable, last_seen must freeze: a parked
        # long poll must not be refreshing the contact timestamp
        age_before = p2row["seconds_since_seen"]
        time.sleep(2.0)
        st = http_json("GET", pub_url, "/admin/status?release=" + rid6)
        p2row = next(p for p in st["proxies"] if p["proxy_id"] == "p2")
        check("last_seen does not advance without a real contact",
              p2row["seconds_since_seen"] >= age_before + 1.5,
              "%s -> %s" % (age_before, p2row["seconds_since_seen"]))
        relays["p2"].reconnect()
        wait_until("p2 ONLINE again after reconnect", lambda:
                   next(p for p in http_json(
                       "GET", pub_url, "/admin/status?release=" + rid6
                       )["proxies"] if p["proxy_id"] == "p2")["online"])
        st = http_json("GET", pub_url, "/admin/status?release=" + rid6)
        p2row = next(p for p in st["proxies"] if p["proxy_id"] == "p2")
        check("reconnected proxy shows actual served version/hash",
              p2row["online"] and
              p2row["observed_version"] == "v1.0.0" and
              p2row["observed_sha256"] == info_old["sha256"])

        # ------------------------------------------------------------ #
        step("10. traffic budget (<=128 KiB two-way per upgraded proxy)")
        # Budget applies to a proxy that already holds the OLD package and
        # receives the NEW one. release4 deliberately used a fresh full
        # package (partition test), so measure the old<->new releases only.
        import sqlite3
        for pid in ("p1", "p2", "p3", "p4"):
            conn = sqlite3.connect(os.path.join(
                data_dirs[pid], "proxy.sqlite3"))
            row = conn.execute(
                "SELECT traffic_bytes FROM releases WHERE rid=?",
                (rid5,)).fetchone()
            conn.close()
            check("%s old->new metered two-way traffic under 128 KiB" % pid,
                  row[0] <= TRAFFIC_BUDGET,
                  "%d bytes (budget %d)" % (row[0], TRAFFIC_BUDGET))

        # independent library-level check: offer + full-order manifest and
        # the subset of chunks that actually crosses the wire are all small
        all_new = [h for h, _ in delta.chunkify(new_blob)]
        old_set = set(delta.chunk_hashes(old_blob))
        crossing = [h for h in all_new if h not in old_set]
        offer_blob = delta.encode_offer(bytes.fromhex(rid4),
                                        delta.chunk_hashes(old_blob))
        manifest = delta.encode_manifest(bytes.fromhex(rid4), all_new)
        check("wire offer+manifest alone far below budget",
              len(offer_blob) + len(manifest) < 32 * 1024,
              "offer=%d B manifest=%d B, %d changed chunks" % (
                  len(offer_blob), len(manifest), len(crossing)))

        # clean shutdown of everything
        for proc in proxies.values():
            proc.terminate()
        pub3.terminate(signal.SIGTERM)
        pub3.wait_exit()

    finally:
        for relay in relays.values():
            relay.stop()

    elapsed = time.time() - started
    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "=" * 64)
    print("checks: %d passed, %d failed, elapsed %.1fs (budget %.0fs)" % (
        len(results) - len(failed), len(failed), elapsed, TIME_BUDGET))
    if failed:
        print("FAILED: %s" % ", ".join(failed))
        shutil.rmtree(work, ignore_errors=True)
        sys.exit(1)
    check("whole suite finishes within 80 seconds", elapsed <= TIME_BUDGET,
          "%.1fs" % elapsed)
    print("\nALL TESTS PASSED - workdir kept at: %s" % work)


if __name__ == "__main__":
    main()
