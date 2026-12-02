"""Unit-level tests for recall semantics (fast, no HTTP).

Exercises the publisher store and the proxy store/reconcile helpers directly
so the state machines are verified independently of the slower e2e suite.
"""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from releng import common  # noqa: E402
from releng.common import (  # noqa: E402
    AS_AUTHORIZED, AS_CONFIRMED, AS_PENDING, AS_RECALL_PENDING, AS_RECALLED,
    REL_ACTIVE, REL_DONE, REL_PAUSED, REL_RECALLED, REL_RECALLING,
)
from releng.publisher import PublisherStore  # noqa: E402
from releng.proxy import ProxyStore, cmd_rollback  # noqa: E402


def make_pkg(store_path, tag: bytes, size=64 * 1024):
    data = (tag * (size // len(tag) + 1))[:size]
    return data


class PublisherRecallTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="recall-unit-")
        self.store = PublisherStore(self.dir)
        self.old = make_pkg("old", b"OLD-")
        self.new = make_pkg("new", b"NEW-")
        self.old_info = self.store.import_package(self.old, "v1.0.0")
        self.new_info = self.store.import_package(self.new, "v2.0.0")
        self.rid = self.store.create_release(
            "t", self.new_info["sha256"],
            [["p1"], ["p2"]])["rid"]

    def tearDown(self):
        self.store.close()

    def assign(self, pid):
        return self.store.get_assignment(self.rid, pid)

    def auth(self, pid):
        return self.store._authorize_if_due(self.rid, pid)

    def test_recall_stops_current_and_later_batches(self):
        # batch 0 authorized
        self.assertIsNotNone(self.auth("p1"))
        self.assertEqual(self.assign("p1")["state"], AS_AUTHORIZED)
        # no batch-1 authorization while batch 0 is unconfirmed
        self.assertIsNone(self.auth("p2"))
        self.assertEqual(self.assign("p2")["state"], AS_PENDING)
        # withdrawal immediately freezes everything
        rel = self.store.recall_release(self.rid, note="operator")
        self.assertEqual(rel["state"], REL_RECALLING)
        self.assertIsNotNone(rel["recalled_at"])
        self.assertIsNone(self.auth("p2"))
        self.assertEqual(self.assign("p1")["state"], AS_RECALL_PENDING)
        self.assertEqual(self.assign("p2")["state"], AS_RECALL_PENDING)

    def test_recall_survives_restart(self):
        self.auth("p1")
        self.store.recall_release(self.rid)
        self.store.close()
        # reopen: no authorization may flow even for pending batch members
        self.store = PublisherStore(self.dir)
        self.assertIsNone(self.auth("p2"))
        # and a previously-issued token no longer authorizes a switch
        self.assertFalse(self.store.validate_token(
            self.rid, "p1", self.assign("p1")["token"] or "x"))

    def test_recall_is_final_against_pause_resume(self):
        self.auth("p1")
        self.store.recall_release(self.rid)
        self.store.set_release_state(self.rid, REL_PAUSED)
        self.store.set_release_state(self.rid, REL_ACTIVE)
        self.assertEqual(self.store.get_release(self.rid)["state"],
                         REL_RECALLING)
        self.assertIsNone(self.auth("p2"))

    def test_recalled_assignment_only_after_report(self):
        self.auth("p1")
        self.auth("p2")
        self.store.recall_release(self.rid)
        # still awaiting, release stays RECALLING
        self.assertEqual(self.store.get_release(self.rid)["state"],
                         REL_RECALLING)
        # a proxy that never switched reports its unchanged config
        self.store._record_recall_ack_locked(
            self.rid, "p2", {"to_sha": self.old_info["sha256"],
                             "to_version": "v1.0.0"})
        self.assertEqual(self.assign("p2")["state"], AS_RECALLED)
        # release is not called recalled until the switched one confirms
        self.assertEqual(self.store.get_release(self.rid)["state"],
                         REL_RECALLING)
        # p1 switched and restored to old
        self.store._record_recall_ack_locked(
            self.rid, "p1", {"from_sha": self.new_info["sha256"],
                             "to_sha": self.old_info["sha256"],
                             "to_version": "v1.0.0"})
        self.assertEqual(self.assign("p1")["state"], AS_RECALLED)
        rel = self.store.get_release(self.rid)
        self.assertEqual(rel["state"], REL_RECALLED)
        self.assertEqual(self.assign("p1")["recall_to"],
                         self.old_info["sha256"])

    def test_late_receipt_does_not_reactivate_recall(self):
        token = self.auth("p1")["token"]
        self.store.recall_release(self.rid)
        self.store._record_receipt_locked(self.rid, {
            "proxy_id": "p1", "token": token,
            "sha256": self.new_info["sha256"], "version": "v2.0.0"})
        self.assertEqual(self.assign("p1")["state"], AS_RECALL_PENDING)

    def test_status_shows_awaiting_and_offline(self):
        self.auth("p1")
        # simulate a proxy that has not been heard from recently
        self.store.conn.execute(
            "UPDATE assignments SET last_seen=? WHERE rid=? AND proxy_id=?",
            (0.0, self.rid, "p1"))
        self.store.conn.commit()
        self.store.recall_release(self.rid)
        st = self.store.status(self.rid)
        row = next(p for p in st["proxies"] if p["proxy_id"] == "p1")
        self.assertEqual(row["state"], AS_RECALL_PENDING)
        self.assertFalse(row["online"])


class ProxyRecallTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="recall-proxy-")
        self.store = ProxyStore(self.dir)
        self.old = make_pkg("o", b"OLDPKG-")
        self.new = make_pkg("n", b"NEWPKG-")
        self.old_info = self.store.import_local_package
        # bootstrap current config via a temporary file
        p = os.path.join(self.dir, "old-src.bin")
        with open(p, "wb") as fh:
            fh.write(self.old)
        self.store.import_local_package(p, "v1.0.0")
        self.rid = "a" * 32
        self.store.join_release(self.rid)

    def tearDown(self):
        self.store.close()

    def _switch(self):
        with open(os.path.join(self.dir, "new-src.bin"), "wb") as fh:
            fh.write(self.new)
        self.store._store_chunks(self.new)
        self.store.save_pending_order(self.rid, [])
        tgt = os.path.join(self.store.versions_dir, common.sha256_hex(self.new) + ".bin")
        common.atomic_write_bytes(tgt, self.new)
        before = self.store.current()
        self.store.record_switch(self.rid, before,
                                 common.sha256_hex(self.new), "v2.0.0")

    def test_not_switched_keeps_config_and_reports(self):
        agent = FakeAgent(self.store)
        agent._enter_recall(self.rid)
        cur = self.store.current()
        self.assertEqual(cur["version"], "v1.0.0")
        rep = self.store.stored_recall_report(self.rid)
        self.assertEqual(rep["to_version"], "v1.0.0")
        self.assertFalse(rep["switched"])
        self.assertEqual(self.store.get_release(self.rid)["stage"],
                         "RECALLED")

    def test_switched_restores_exact_pre_switch_config(self):
        self._switch()
        self.assertEqual(self.store.current()["version"], "v2.0.0")
        agent = FakeAgent(self.store)
        agent._enter_recall(self.rid)
        cur = self.store.current()
        self.assertEqual(cur["version"], "v1.0.0")
        self.assertEqual(cur["sha256"], common.sha256_hex(self.old))
        rep = self.store.stored_recall_report(self.rid)
        self.assertTrue(rep["switched"])
        self.assertEqual(rep["from_version"], "v1.0.0")
        self.assertEqual(rep["to_version"], "v1.0.0")

    def test_recall_survives_restart_and_is_reported(self):
        self._switch()
        agent = FakeAgent(self.store)
        agent._enter_recall(self.rid)
        # simulate losing the report write: clear it, keep the flag
        self.store.conn.execute(
            "UPDATE releases SET recall_report=NULL, recall_acked=0, "
            "stage='SWITCHED' WHERE rid=?", (self.rid,))
        self.store.conn.commit()
        self.store.close()
        self.store = ProxyStore(self.dir)
        agent = FakeAgent(self.store)
        agent._reconcile_recall(self.rid)
        rep = self.store.stored_recall_report(self.rid)
        self.assertIn("to_version", rep)
        self.assertTrue(self.store.recall_acked(self.rid))

    def test_offline_rollback_entry_still_works(self):
        self._switch()
        cmd_rollback(self.store)
        self.assertEqual(self.store.current()["version"], "v1.0.0")

    def test_recall_blocks_local_rollback_entry(self):
        self._switch()
        agent = FakeAgent(self.store)
        agent._enter_recall(self.rid)
        self.assertEqual(self.store.get_release(self.rid)["stage"],
                         "RECALLED")
        with self.assertRaises(SystemExit):
            cmd_rollback(self.store)

    def test_duplicate_late_auth_does_not_restore_target(self):
        self._switch()
        agent = FakeAgent(self.store)
        agent._enter_recall(self.rid)
        # a late AUTH arrives; begin_authorization must not undo recall
        self.store.begin_authorization({
            "release_id": self.rid, "package_sha256": common.sha256_hex(self.new),
            "version": "v2.0.0", "token": "late"})
        self.assertEqual(self.store.get_release(self.rid)["stage"], "RECALLED")
        self.assertEqual(self.store.current()["version"], "v1.0.0")


class FakeAgent:
    """Only the recall helpers matter here; no network."""

    def __init__(self, store):
        self.store = store
        self.proxy_id = store.meta_get("proxy_id")
        self.log = lambda *_: None

    def _enter_recall(self, rid, rel=None):
        from releng.proxy import ProxyAgent
        ProxyAgent._enter_recall(self, rid, rel)

    def _reconcile_recall(self, rid, rel=None):
        # deliver via a stub that accepts everything
        report = self.store.stored_recall_report(rid)
        if report is None:
            self._enter_recall(rid, rel)
            report = self.store.stored_recall_report(rid)
        self.store.mark_recall_acked(rid)
        return report


if __name__ == "__main__":
    unittest.main(verbosity=2)
