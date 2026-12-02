#!/usr/bin/env python3
"""Local-relay acceptance test for the differential configuration release.

One command runs the whole scenario (standard library only)::

    python3 -I tests/acceptance_test.py        # or: ./run_acceptance.sh

A single release delivers one ~2 MiB incompressible target package to three
agents, each reached through its own controllable local TCP relay:

* agent ``a`` (old package A) and agent ``b`` (old package B) -- two
  *different* old packages, each pre-installed only on its own agent.  Both
  receive a differential delivery whose metered two-way HTTP traffic, from
  the authorization-triggering poll to the activation-confirmation response,
  must stay within 32 KiB.
* agent ``c`` (old package C) -- a baseline that shares no chunks with the
  target, so it falls back to a full delivery, metered separately.  Its relay
  is throttled and then dropped mid-delivery; after a restart it resumes from
  the chunks already verified on disk and confirms.

Checks, all against the same release:

  1. sample packages: 2 MiB, incompressible, two distinct old packages, each
     one front-insertion + one middle-deletion (<= 4 KiB) away from the target
  2. differential delivery <= 32 KiB per agent (a and b), metered over the
     poll->confirm window, HTTP headers and bodies in both directions
  3. read-config serves the complete old package during delivery and the
     complete target after the switch
  4. disconnect + agent restart mid-delivery: verified on-disk chunks are
     reused and the agent still confirms
  5. no usable baseline -> full delivery, confirmed, metered separately
  6. publisher offline -> every agent rolls back to the exact old package it
     was running before the switch
"""

from __future__ import annotations

import http.client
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

from releng import common, delta          # noqa: E402

TRAFFIC_BUDGET = 32 * 1024                 # 32 KiB, per delta agent
FULL_DELIVERY_MIN = int(1.9 * 1024 * 1024)  # agent c must move ~the whole 2 MiB
TIME_BUDGET = 120.0
POLL_LIMIT = 45.0
SIZE = 2 * 1024 * 1024


# --------------------------------------------------------------------------- #
# tiny output helpers
# --------------------------------------------------------------------------- #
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
# TCP relay: per-agent controllable link (throttle / partition), local only
# --------------------------------------------------------------------------- #
class TcpRelay:
    def __init__(self, target_host, target_port, slow_rate=0):
        self.target = (target_host, target_port)
        # when throttled, forward at most ``slow_rate`` bytes per second
        self.slow_rate = slow_rate
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.up = threading.Event()
        self.slow = threading.Event()
        self.bytes_up = 0        # client -> publisher
        self.bytes_down = 0      # publisher -> client
        self._stop = threading.Event()
        self._sessions = []
        self._lock = threading.Lock()
        self.up.set()
        if slow_rate:
            self.slow.set()
        threading.Thread(target=self._accept, daemon=True).start()

    def _pump(self, src, dst, count_up):
        while not self._stop.is_set():
            try:
                data = src.recv(65536)
            except OSError:
                break
            if not data:
                break
            if self.slow.is_set() and self.slow_rate:
                time.sleep(len(data) / self.slow_rate)
            if count_up:
                self.bytes_up += len(data)
            else:
                self.bytes_down += len(data)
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

    def disconnect(self):
        """Drop new and in-flight connections immediately."""
        self.up.clear()
        with self._lock:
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

    def stop(self):
        self._stop.set()
        self.up.set()
        self.sock.close()


# --------------------------------------------------------------------------- #
# process management
# --------------------------------------------------------------------------- #
class Proc:
    def __init__(self, name, argv, env=None):
        self.name = name
        self.log = tempfile.NamedTemporaryFile(
            prefix=name + "-", suffix=".log", delete=False, mode="w")
        full_env = dict(os.environ)
        full_env["PYTHONPATH"] = ROOT
        if env:
            full_env.update(env)
        self.p = subprocess.Popen(
            argv, stdout=self.log, stderr=subprocess.STDOUT,
            cwd=ROOT, env=full_env)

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
        return "killed by signal %d" % -rc if rc < 0 else "exit code %d" % rc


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
    endpoint_file = os.path.join(data_dir, "publisher.endpoint")
    if os.path.exists(endpoint_file):
        os.unlink(endpoint_file)
    proc = Proc(name, [sys.executable, "-I",
                       os.path.join(ROOT, "releng", "publisher.py"),
                       "serve", "--data", data_dir, "--port", "0"],
                env={"RELENG_OFFLINE_SECONDS": "3",
                     "RELENG_LONGPOLL_SECONDS": "2"})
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


def wait_until(desc, fn, timeout=POLL_LIMIT, interval=0.2, watch_proc=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        if watch_proc is not None and not watch_proc.alive():
            raise AssertionError(
                "%s: watched process died (%s); see %s" % (
                    desc, watch_proc.exit_diag(), watch_proc.log.name))
        time.sleep(interval)
    raise AssertionError("timed out waiting for: %s" % desc)


def proxy_cli(data_dir, *args):
    return subprocess.run(
        [sys.executable, "-I", os.path.join(ROOT, "releng", "proxy.py"),
         args[0], "--data", data_dir, *args[1:]],
        capture_output=True, text=True, check=True)


def proxy_status(data_dir):
    return json.loads(proxy_cli(data_dir, "status").stdout)


def proxy_traffic(data_dir, rid):
    conn = sqlite3.connect(os.path.join(data_dir, "proxy.sqlite3"))
    row = conn.execute(
        "SELECT traffic_bytes FROM releases WHERE rid=?", (rid,)).fetchone()
    conn.close()
    return row[0] if row else 0


def read_config_sha(data_dir, work):
    """Hash of the complete package read-config currently serves."""
    out = os.path.join(work, "read-config-%s.bin" % os.path.basename(data_dir))
    proxy_cli(data_dir, "read-config", "--out", out)
    return common.hash_file(out)


def start_agent(pid, data_dir, relay):
    return Proc("proxy-" + pid,
                [sys.executable, "-I", os.path.join(ROOT, "releng",
                                                    "proxy.py"),
                 "run", "--data", data_dir, "--proxy-id", pid,
                 "--publisher", "http://127.0.0.1:%d" % relay.port])


# --------------------------------------------------------------------------- #
# main acceptance scenario
# --------------------------------------------------------------------------- #
def main():
    started = time.time()
    work = tempfile.mkdtemp(prefix="releng-accept-")
    print("workdir: %s" % work)
    pkg_dir = os.path.join(work, "packages")
    pub_dir = os.path.join(work, "publisher")
    relays, agents, data_dirs = {}, {}, {}
    pub = None

    try:
        # ------------------------------------------------------------ #
        step("1. generate packages and verify the sample constraints")
        r = subprocess.run(
            [sys.executable, "-I",
             os.path.join(ROOT, "releng", "make_packages.py"),
             "--out", pkg_dir], capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stdout, r.stderr)
            raise SystemExit(1)
        meta = json.load(open(os.path.join(pkg_dir, "meta.json")))
        blobs = {n: open(os.path.join(pkg_dir, n + ".bin"), "rb").read()
                 for n in ("target", "old_a", "old_b", "old_c")}
        tmeta = meta["target"]

        check("all packages exactly 2 MiB",
              all(len(b) == SIZE for b in blobs.values()))
        check("all packages incompressible (zlib-9 ratio > 0.99)",
              tmeta["zlib9_ratio"] > 0.99 and all(
                  meta["olds"][o]["zlib9_ratio"] > 0.99
                  for o in ("old_a", "old_b", "old_c")),
              "ratios target=%s a=%s b=%s c=%s" % (
                  tmeta["zlib9_ratio"], meta["olds"]["old_a"]["zlib9_ratio"],
                  meta["olds"]["old_b"]["zlib9_ratio"],
                  meta["olds"]["old_c"]["zlib9_ratio"]))
        check("two distinct old packages",
              meta["olds"]["old_a"]["sha256"] != meta["olds"]["old_b"]["sha256"])

        # independently replay each old -> target edit script
        for name in ("old_a", "old_b"):
            om = meta["olds"][name]
            buf = blobs[name]
            span = 0
            regions = set()
            for e in om["edits"]:
                regions.add((e["region"], e["op"]))
                span += e["length"]
                if e["op"] == "delete":
                    buf = buf[:e["offset"]] + buf[e["offset"] + e["length"]:]
                else:  # insert: bytes come from the target at that offset
                    ins = blobs["target"][e["offset"]:e["offset"] + e["length"]]
                    buf = buf[:e["offset"]] + ins + buf[e["offset"]:]
            check("%s -> target is one front insertion + one middle deletion"
                  % name,
                  regions == {("front", "insert"), ("middle", "delete")},
                  str(om["edits"]))
            check("%s insert+delete <= 4 KiB" % name,
                  om["insert_plus_delete"] <= 4096 and span <= 4096,
                  "%d bytes" % om["insert_plus_delete"])
            check("replaying %s edits rebuilds the target exactly" % name,
                  buf == blobs["target"])

        # agent c's baseline shares no content-defined chunks with the target
        target_ids = {delta.wire_id_of(h)
                      for h in delta.chunk_hashes(blobs["target"])}
        c_ids = {delta.wire_id_of(h)
                 for h in delta.chunk_hashes(blobs["old_c"])}
        shared = target_ids & c_ids
        check("old_c has no usable baseline (0 shared chunks with target)",
              len(shared) == 0, "%d shared of %d" % (len(shared),
                                                     len(target_ids)))

        # ------------------------------------------------------------ #
        step("2. publisher + 3 relayed agents, one release, preloaded olds")
        pub, pub_url = publisher_proc("publisher", pub_dir)
        target_port = urlparse(pub_url).port
        # agent c gets a throttled link (~256 KiB/s) so its 2 MiB delivery
        # spans several seconds and can be cut mid-flight
        for pid, rate in (("a", 0), ("b", 0), ("c", 256 * 1024)):
            relay = TcpRelay("127.0.0.1", target_port, slow_rate=rate)
            relays[pid] = relay
            ddir = os.path.join(work, pid)
            data_dirs[pid] = ddir
            proxy_cli(ddir, "load-local", "--path",
                      os.path.join(pkg_dir, "old_%s.bin" % pid),
                      "--version", meta["olds"]["old_" + pid]["version"])

        info_new = http_json(
            "POST", pub_url, "/admin/import-package",
            body=blobs["target"], raw=True,
            headers={"X-Version": tmeta["version"],
                     "Content-Type": "application/octet-stream"})
        check("publisher chunked the target", info_new["chunks"] >= 500,
              "%d CDC chunks" % info_new["chunks"])
        release = http_json("POST", pub_url, "/admin/releases", {
            "name": "rollout", "package_sha256": info_new["sha256"],
            "batches": [["a", "b", "c"]]})
        rid = release["rid"]
        for pid in ("a", "b", "c"):
            proxy_cli(data_dirs[pid], "join", "--release", rid)
        for pid in ("a", "b", "c"):
            agents[pid] = start_agent(pid, data_dirs[pid], relays[pid])

        def confirmed(pid):
            st = http_json("GET", pub_url, "/admin/status?release=" + rid)
            return next(p for p in st["proxies"]
                        if p["proxy_id"] == pid)["state"] == "CONFIRMED"

        # ------------------------------------------------------------ #
        step("3. read-config serves the complete OLD package during delivery")
        # wait until agent c has begun staging verified chunks mid-delivery
        wait_until("agent c staging chunks",
                   lambda: os.path.isdir(os.path.join(
                       data_dirs["c"], "staging", rid)) and
                   len(os.listdir(os.path.join(
                       data_dirs["c"], "staging", rid))) > 1,
                   interval=0.05)
        check("c serves complete old package mid-delivery",
              read_config_sha(data_dirs["c"], work)
              == meta["olds"]["old_c"]["sha256"])

        # ------------------------------------------------------------ #
        step("4. disconnect + restart mid-delivery: reuse disk, still confirm")
        relays["c"].disconnect()
        time.sleep(0.5)
        check("c keeps serving old package while partitioned",
              read_config_sha(data_dirs["c"], work)
              == meta["olds"]["old_c"]["sha256"])
        staged_before = len(os.listdir(os.path.join(
            data_dirs["c"], "staging", rid)))
        check("c persisted verified chunks before the cut",
              staged_before >= 1, "%d staged" % staged_before)
        # restart the agent itself while still partitioned (same proxy id:
        # the release assignment and the durable token are bound to it)
        agents["c"].terminate()
        agents["c"] = start_agent("c", data_dirs["c"], relays["c"])
        time.sleep(1.0)
        check("c serves old package after restart with no link",
              read_config_sha(data_dirs["c"], work)
              == meta["olds"]["old_c"]["sha256"])

        # a and b run their clean differential deliveries in the meantime
        wait_until("a confirmed", lambda: confirmed("a"))
        wait_until("b confirmed", lambda: confirmed("b"))

        # resume c: verified on-disk chunks must be reused, not re-fetched
        relays["c"].reconnect()
        wait_until("c confirmed after resume", lambda: confirmed("c"),
                   watch_proc=agents["c"])
        check("c serves the complete target package after the switch",
              read_config_sha(data_dirs["c"], work)
              == meta["target"]["sha256"])
        st = http_json("GET", pub_url, "/admin/status?release=" + rid)
        check("release reaches DONE", st["release"]["state"] == "DONE",
              st["release"]["state"])

        # ------------------------------------------------------------ #
        step("5. traffic: 32 KiB delta budget; full delivery metered apart")
        # essential bodies each delta agent had to receive (sanity floor)
        manifest_len = 8 + 16 + 32 + 4 + len(target_ids) * 8
        for pid in ("a", "b"):
            old_ids = {delta.wire_id_of(h)
                       for h in delta.chunk_hashes(blobs["old_" + pid])}
            missing = [w for w in
                       (delta.wire_id_of(h)
                        for h in delta.chunk_hashes(blobs["target"]))
                       if w not in old_ids]
            tsizes = {delta.wire_id_of(h): len(p)
                      for h, p in delta.chunkify(blobs["target"])}
            floor = manifest_len + sum(tsizes[w] for w in missing)
            got = proxy_traffic(data_dirs[pid], rid)
            check("%s delta traffic within 32 KiB" % pid,
                  got <= TRAFFIC_BUDGET,
                  "%d bytes (%.1f KiB), budget %d" % (
                      got, got / 1024, TRAFFIC_BUDGET))
            check("%s metering captured at least the essential bodies" % pid,
                  got >= floor,
                  "metered %d, essential bodies %d" % (got, floor))
        c_traffic = proxy_traffic(data_dirs["c"], rid)
        check("c full delivery metered separately (~2 MiB, not 32 KiB)",
              c_traffic >= FULL_DELIVERY_MIN,
              "%d bytes (%.1f KiB)" % (c_traffic, c_traffic / 1024))
        # 2 MiB of chunks cross once; the chunks staged before the cut are
        # reused after the restart, so the total stays far below 2x 2 MiB
        check("c reused on-disk chunks after restart (no full re-download)",
              c_traffic <= int(2.4 * 1024 * 1024),
              "%d bytes (%.1f KiB)" % (c_traffic, c_traffic / 1024))
        print("  .. relay byte totals (informational): " +
              ", ".join("%s up=%d down=%d" % (
                  p, relays[p].bytes_up, relays[p].bytes_down)
                  for p in ("a", "b", "c")))

        # ------------------------------------------------------------ #
        step("6. publisher offline: every agent rolls back to its old package")
        for pid in ("a", "b", "c"):
            agents[pid].terminate()
        pub.terminate(signal.SIGTERM)
        for pid in ("a", "b", "c"):
            rb = json.loads(proxy_cli(data_dirs[pid], "rollback").stdout)
            want = meta["olds"]["old_" + pid]
            check("%s rolled back to its actual pre-switch package" % pid,
                  rb["rolled_back_to"]["sha256"] == want["sha256"],
                  want["version"])
            check("%s read-config serves its complete old package again"
                  % pid,
                  read_config_sha(data_dirs[pid], work) == want["sha256"])

    finally:
        for proc in agents.values():
            if proc.alive():
                proc.terminate()
        if pub is not None and pub.alive():
            pub.terminate()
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
    check("whole acceptance finishes within the time budget",
          elapsed <= TIME_BUDGET, "%.1fs" % elapsed)
    print("\nACCEPTANCE PASSED - workdir kept at: %s" % work)


if __name__ == "__main__":
    main()
