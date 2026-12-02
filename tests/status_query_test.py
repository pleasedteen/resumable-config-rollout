#!/usr/bin/env python3
"""Acceptance test for release-status query semantics.

Reproduces, with a local TCP relay and real publisher/proxy processes, every
status-query requirement::

  A. PENDING (and DOWNLOADING) proxies report the version/hash they actually
     serve ("observed"), distinct from receipt-based "confirmed" data;
     observing the target version is NOT a confirmation — the next batch is
     released only by a valid switch receipt.
  B. A proxy in continuous long-poll contact stays ONLINE; once the link is
     frozen, its suspended long poll does NOT refresh last_seen, and after
     the offline threshold it is shown OFFLINE while the last observed
     version/hash are retained. Reconnect restores ONLINE status.
  C. A proxy mid-download keeps showing the package it still serves and
     stays ONLINE because real delta traffic counts as contact.
  D. An offline rollback followed by reconnect shows the rollback package's
     actual version/hash; a late stale poll (old sequence) and an old success
     receipt can neither resurrect the assignment nor overwrite the result.

Runs in well under 80 seconds using only the standard library::

  python3 -I tests/status_query_test.py
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, ROOT)

import e2e_test as e2e                      # noqa: E402  (relay, procs, helpers)
from releng import common                  # noqa: E402

TIME_BUDGET = 80.0
check, step = e2e.check, e2e.step
http_json, wait_until = e2e.http_json, e2e.wait_until
TcpRelay, Proc = e2e.TcpRelay, e2e.Proc
publisher_proc, proxy_cli = e2e.publisher_proc, e2e.proxy_cli


def proxy_status(data_dir):
    return json.loads(proxy_cli(data_dir, "status").stdout)


def status_row(pub_url, rid, proxy_id):
    st = http_json("GET", pub_url, "/admin/status?release=" + rid)
    return next(p for p in st["proxies"] if p["proxy_id"] == proxy_id), st


def main():
    started = time.time()
    work = tempfile.mkdtemp(prefix="releng-status-")
    print("workdir: %s" % work)
    pkg_dir = os.path.join(work, "packages")
    pub_dir = os.path.join(work, "publisher")
    os.makedirs(pkg_dir)
    relays, proxies, data_dirs = {}, {}, {}

    try:
        # ------------------------------------------------------------ #
        step("0. packages, publisher (offline=3s, long-poll=1s), 2 proxies")
        e2e.subprocess.run(
            [sys.executable, "-I",
             os.path.join(ROOT, "releng", "make_packages.py"),
             "--out", pkg_dir], capture_output=True, text=True, check=True)
        old_blob = open(os.path.join(pkg_dir, "old.bin"), "rb").read()
        new_blob = open(os.path.join(pkg_dir, "new.bin"), "rb").read()
        old_sha = common.sha256_hex(old_blob)
        new_sha = common.sha256_hex(new_blob)

        pub, pub_url = publisher_proc("publisher", pub_dir)
        target_port = e2e.urlparse(pub_url).port
        for pid in ("p1", "p2"):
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

        info_old = http_json(
            "POST", pub_url, "/admin/import-package", body=old_blob,
            raw=True, headers={"X-Version": "v1.0.0",
                               "Content-Type": "application/octet-stream"})
        info_new = http_json(
            "POST", pub_url, "/admin/import-package", body=new_blob,
            raw=True, headers={"X-Version": "v2.0.0",
                               "Content-Type": "application/octet-stream"})

        # ------------------------------------------------------------ #
        step("A. observed version/hash while PENDING; observation != confirm")
        r1 = http_json("POST", pub_url, "/admin/releases", {
            "name": "r1", "package_sha256": new_sha,
            "batches": [["p1"], ["p2"]]})
        rid1 = r1["rid"]
        # hold the release before joins so every proxy is observably PENDING
        # instead of racing through an instant cached-delta switch
        http_json("POST", pub_url,
                  "/admin/releases/%s/pause" % rid1)
        for pid in ("p1", "p2"):
            proxy_cli(data_dirs[pid], "join", "--release", rid1)

        def wait_observed(pid):
            wait_until("%s appears online with an observation" % pid, lambda:
                       status_row(pub_url, rid1, pid)[0]["observed_sha256"])

        wait_observed("p2")
        p2row, _ = status_row(pub_url, rid1, "p2")
        check("PENDING p2 stays PENDING (no implicit confirmation)",
              p2row["state"] == "PENDING", p2row["state"])
        check("PENDING p2 shows actual served version v1.0.0",
              p2row["observed_version"] == "v1.0.0",
              p2row["observed_version"])
        check("PENDING p2 shows actual served hash (old sha)",
              p2row["observed_sha256"] == old_sha,
              p2row["observed_sha256"])
        check("PENDING p2 has no confirmed version yet",
              p2row["confirmed_version"] is None)
        check("long-polling p2 is ONLINE", p2row["online"] is True)
        http_json("POST", pub_url,
                  "/admin/releases/%s/resume" % rid1)
        wait_until("r1 DONE", lambda: http_json(
            "GET", pub_url, "/admin/status?release=" + rid1
            )["release"]["state"] == "DONE")
        p2row, _ = status_row(pub_url, rid1, "p2")
        check("p2 observation follows real switch to v2.0.0",
              p2row["observed_version"] == "v2.0.0"
              and p2row["observed_sha256"] == new_sha)
        check("p2 confirmation comes only from the receipt",
              p2row["confirmed_version"] == "v2.0.0"
              and p2row["confirmed_sha256"] == new_sha)

        # A fake batch-2 member driven by raw polls: it *claims* to already
        # serve the target package (v1). The claim must never confirm it.
        r2 = http_json("POST", pub_url, "/admin/releases", {
            "name": "r2-observation-gate", "package_sha256": old_sha,
            "batches": [["p1"], ["p_obs"]]})
        rid2 = r2["rid"]
        http_json("POST", pub_url,
                  "/admin/releases/%s/pause" % rid2)
        proxy_cli(data_dirs["p1"], "join", "--release", rid2)
        stop_obs = threading.Event()
        obs_seqs = iter(range(1, 1000))

        def fake_obs_poller():
            while not stop_obs.is_set():
                try:
                    http_json("POST", pub_url, "/api/v1/poll", {
                        "release_id": rid2, "proxy_id": "p_obs",
                        "seq": next(obs_seqs),
                        # claims it already runs the TARGET package v1
                        "current": {"sha256": old_sha, "version": "v1.0.0"}},
                        timeout=10)
                except Exception:
                    pass
                stop_obs.wait(0.8)

        threading.Thread(target=fake_obs_poller, daemon=True).start()
        wait_until("p_obs registers an observation", lambda:
                   status_row(pub_url, rid2, "p_obs")[0]["observed_sha256"])
        time.sleep(1.2)  # paused: nothing can be authorized at all
        obs_row, _ = status_row(pub_url, rid2, "p_obs")
        check("proxy claiming target version stays PENDING (gate closed)",
              obs_row["state"] == "PENDING", obs_row["state"])
        check("claim is stored as observation only, never confirmed",
              obs_row["observed_sha256"] == old_sha
              and obs_row["confirmed_version"] is None)
        http_json("POST", pub_url,
                  "/admin/releases/%s/resume" % rid2)

        # real receipt from p1 (batch 1) is what moves the gate
        wait_until("p1 CONFIRMED on r2", lambda:
                   status_row(pub_url, rid2, "p1")[0]["state"]
                   == "CONFIRMED")
        wait_until("p_obs only becomes AUTHORIZED once gate opens", lambda:
                   status_row(pub_url, rid2, "p_obs")[0]["state"]
                   == "AUTHORIZED")
        obs_row, _ = status_row(pub_url, rid2, "p_obs")
        check("p_obs is still not CONFIRMED without a real receipt",
              obs_row["state"] == "AUTHORIZED"
              and obs_row["confirmed_version"] is None)
        stop_obs.set()

        # ------------------------------------------------------------ #
        step("B. frozen long poll does not refresh contact; OFFLINE + retain")
        relay1 = relays["p1"]
        row_before, _ = status_row(pub_url, rid2, "p1")
        served_sha = row_before["observed_sha256"]
        served_ver = row_before["observed_version"]
        check("p1 ONLINE while in continuous contact",
              row_before["online"] is True)
        relay1.freeze()  # request direction held, sockets stay open
        try:
            time.sleep(1.0)
            age1 = status_row(pub_url, rid2, "p1")[0]["seconds_since_seen"]
            time.sleep(3.5)  # beyond the 3s offline threshold
            row_off, _ = status_row(pub_url, rid2, "p1")
            age2 = row_off["seconds_since_seen"]
            check("p1 OFFLINE after threshold with suspended long poll",
                  row_off["online"] is False)
            check("last_seen kept aging (no parked-poll heartbeat)",
                  age2 >= age1 + 2.5, "%s -> %s" % (age1, age2))
            check("last observed version/hash retained while OFFLINE",
                  row_off["observed_version"] == served_ver
                  and row_off["observed_sha256"] == served_sha,
                  "%s %s" % (row_off["observed_version"],
                             row_off["observed_sha256"]))
        finally:
            relay1.unfreeze()
        wait_until("p1 ONLINE again after reconnect", lambda:
                   status_row(pub_url, rid2, "p1")[0]["online"] is True,
                   timeout=15)
        row_back, _ = status_row(pub_url, rid2, "p1")
        check("reconnected p1 still reports the same actual version/hash",
              row_back["observed_sha256"] == served_sha
              and row_back["observed_version"] == served_ver)

        # ------------------------------------------------------------ #
        step("C. DOWNLOADING proxy shows the package it still serves")
        fresh_dir = os.path.join(work, "fresh-pkg")
        e2e.subprocess.run(
            [sys.executable, "-I",
             os.path.join(ROOT, "releng", "make_packages.py"),
             "--out", fresh_dir, "--seed", "releng-fresh-seed-0x9",
             "--old-name", "fresh-old.bin",
             "--new-name", "fresh-new.bin"],
            capture_output=True, text=True, check=True)
        fresh_blob = open(os.path.join(fresh_dir, "fresh-new.bin"), "rb").read()
        fresh_sha = common.sha256_hex(fresh_blob)
        http_json("POST", pub_url, "/admin/import-package",
                  body=fresh_blob, raw=True,
                  headers={"X-Version": "v3.0.0",
                           "Content-Type": "application/octet-stream"})
        r3 = http_json("POST", pub_url, "/admin/releases", {
            "name": "r3-download", "package_sha256": fresh_sha,
            "batches": [["p1"], ["p2"]]})
        rid3 = r3["rid"]
        for pid in ("p1", "p2"):
            proxy_cli(data_dirs[pid], "join", "--release", rid3)

        saw_downloading_observation = False
        deadline = time.time() + 20
        while time.time() < deadline:
            local = proxy_status(data_dirs["p1"])
            if local["release"]["stage"] == "DOWNLOADING":
                row_dl, _ = status_row(pub_url, rid3, "p1")
                saw_downloading_observation = (
                    row_dl["observed_version"] == served_ver
                    and row_dl["observed_sha256"] == served_sha
                    and row_dl["online"] is True)
                break
            time.sleep(0.1)
        check("mid-download p1 shows the package it still serves and stays "
              "ONLINE (delta traffic is real contact)",
              saw_downloading_observation)
        wait_until("r3 DONE", lambda: http_json(
            "GET", pub_url, "/admin/status?release=" + rid3
            )["release"]["state"] == "DONE")
        row_done, _ = status_row(pub_url, rid3, "p1")
        check("after switch p1 observation is the v3 rollback-base package",
              row_done["observed_sha256"] == fresh_sha
              and row_done["observed_version"] == "v3.0.0")
        r3_token = row_done["token"]
        confirmed_at_before = row_done["confirmed_at"]

        # ------------------------------------------------------------ #
        step("D. offline rollback; stale poll / stale receipt cannot override")
        relays["p1"].disconnect()
        time.sleep(3.5)  # let the publisher mark p1 OFFLINE
        row_cut, _ = status_row(pub_url, rid3, "p1")
        check("p1 OFFLINE before local rollback", row_cut["online"] is False)
        rb = json.loads(proxy_cli(data_dirs["p1"], "rollback").stdout)
        check("local rollback targets the pre-switch package",
              rb["rolled_back_to"]["sha256"] == served_sha)
        check("local effective version is the rollback package %s"
              % served_ver,
              proxy_status(data_dirs["p1"])["current"]["version"]
              == served_ver)

        relays["p1"].reconnect()
        wait_until("publisher learns rollback and ABORTS r3", lambda:
                   http_json("GET", pub_url,
                             "/admin/status?release=" + rid3
                             )["release"]["state"] == "ABORTED")
        row_rb, _ = status_row(pub_url, rid3, "p1")
        check("assignment marked ROLLED_BACK", row_rb["state"] == "ROLLED_BACK")
        check("query shows rollback package actual version/hash",
              row_rb["observed_version"] == served_ver
              and row_rb["observed_sha256"] == served_sha
              and row_rb["rollback_to"] == served_sha)
        last_seq = row_rb["last_poll_seq"]

        # D1. a late poll from an old sequence carrying the OLD (v3) package
        resp = http_json("POST", pub_url, "/api/v1/poll", {
            "release_id": rid3, "proxy_id": "p1", "seq": 1,
            "current": {"sha256": fresh_sha, "version": "v3.0.0"}},
            timeout=10)
        check("publisher rejects the stale poll",
              resp.get("reason") == "stale poll", str(resp))
        row_stale, _ = status_row(pub_url, rid3, "p1")
        check("stale poll does not overwrite rollback observation",
              row_stale["observed_sha256"] == served_sha
              and row_stale["observed_version"] == served_ver)
        check("stale poll does not bump last_poll_seq",
              row_stale["last_poll_seq"] == last_seq)
        check("stale poll does not resurrect the assignment",
              row_stale["state"] == "ROLLED_BACK"
              and row_stale["online"] is True)  # real proxy is polling again

        # D2. an old success receipt for the pre-rollback switch
        http_json("POST", pub_url, "/api/v1/receipt", {
            "release_id": rid3, "proxy_id": "p1", "token": r3_token,
            "sha256": fresh_sha, "version": "v3.0.0", "at": time.time()})
        row_rec, _ = status_row(pub_url, rid3, "p1")
        check("old receipt cannot resurrect ROLLED_BACK assignment",
              row_rec["state"] == "ROLLED_BACK")
        check("old receipt cannot overwrite rollback observation",
              row_rec["observed_sha256"] == served_sha
              and row_rec["observed_version"] == served_ver)
        check("historical confirmation row left untouched",
              row_rec["confirmed_sha256"] == fresh_sha
              and row_rec["confirmed_at"] == confirmed_at_before)
        check("release remains ABORTED (no new authorizations)",
              http_json("GET", pub_url,
                        "/admin/status?release=" + rid3
                        )["release"]["state"] == "ABORTED")

        # D3. idempotent genuine re-report after reconnect keeps the result
        time.sleep(2.5)  # let the real proxy re-poll with its rollback report
        row_final, _ = status_row(pub_url, rid3, "p1")
        check("genuine reconnect polls retain rollback version/hash",
              row_final["state"] == "ROLLED_BACK"
              and row_final["observed_sha256"] == served_sha
              and row_final["observed_version"] == served_ver
              and row_final["online"] is True)

        for proc in proxies.values():
            proc.terminate()
        pub.terminate(e2e.signal.SIGTERM)
        pub.wait_exit()

    finally:
        for relay in relays.values():
            relay.stop()

    elapsed = time.time() - started
    failed = [n for n, ok, _ in e2e.results if not ok]
    print("\n" + "=" * 64)
    print("checks: %d passed, %d failed, elapsed %.1fs (budget %.0fs)" % (
        len(e2e.results) - len(failed), len(failed), elapsed, TIME_BUDGET))
    if failed:
        print("FAILED: %s" % ", ".join(failed))
        sys.exit(1)
    check("whole suite finishes within 80 seconds", elapsed <= TIME_BUDGET,
          "%.1fs" % elapsed)
    print("\nALL STATUS-QUERY CHECKS PASSED - workdir kept at: %s" % work)


if __name__ == "__main__":
    main()
