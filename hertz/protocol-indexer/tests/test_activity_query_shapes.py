"""Execute the owning retention/native SQL against a disposable real PostgreSQL.

Sparse unhandled state must not turn a bounded batch into a full partial-index
scan. These tests extract the actual production statements, rather than keeping
a second implementation of their eligibility or locking predicates.
"""

import ast
from concurrent.futures import ThreadPoolExecutor
import inspect
import json
import os
from pathlib import Path
import time

from test_postgres import PostgresHarness
from protocol_indexer.journal import connect, prune_source


def native_quiet_sql():
    source = (Path(__file__).parents[2] / "kasia-indexer-dev/history/shared_activity.rs").read_text()
    sql = source.split('let quiet = sql.execute("', 1)[1].split('",\n            &[&epoch,&addresses])?', 1)[0]
    return sql.replace("$1", "%(epoch)s").replace("$2", "%(addresses)s")


def retention_sql():
    for node in ast.walk(ast.parse(inspect.getsource(prune_source))):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if node.value.lstrip().startswith("SELECT t.transaction_id FROM public.transactions t"):
                return node.value
    raise AssertionError("owning prune_source selection not found")


def plan_nodes(node):
    yield node
    for child in node.get("Plans", []):
        yield from plan_nodes(child)


class ActivityQueryShapeTests(PostgresHarness):
    def ack(self, conn=None, *, epoch=1000, addresses=()):
        return (conn or self.db).execute(native_quiet_sql(), {"epoch": epoch, "addresses": list(addresses)}).rowcount

    def explain(self, name, sql, params):
        result = self.scalar("EXPLAIN (FORMAT JSON) " + sql, params)
        destination = os.environ.get("PROTOCOL_TEST_PLAN_DIR")
        if destination:
            Path(destination).mkdir(parents=True, exist_ok=True)
            (Path(destination) / (name + ".json")).write_text(json.dumps(result, indent=2) + "\n")
        return result[0]["Plan"]

    def sparse_state(self):
        # Reproduce the existing live index and sparse statistics. Building it
        # before ACK leaves dead index entries, as ordinary activity processing
        # does between maintenance cycles. ANALYZE is local fixture setup only.
        self.db.execute("CREATE INDEX activity_transactions_unhandled_by_transaction ON protocol_indexer.activity_transactions(transaction_id) WHERE NOT handled")
        self.db.execute("""INSERT INTO public.transactions(transaction_id,block_time)
            SELECT decode(md5(i::text)||md5(i::text),'hex'),2000 FROM generate_series(1,8000) i""")
        self.db.execute("""UPDATE protocol_indexer.activity_transactions SET handled=true
            WHERE transaction_id<>decode(md5('1')||md5('1'),'hex')""")
        self.db.execute("DELETE FROM protocol_indexer.activity_pending")
        self.db.execute("""INSERT INTO protocol_indexer.activity_pending(transaction_id)
            SELECT transaction_id FROM public.transactions ORDER BY transaction_id LIMIT 100""")
        for table in ["public.transactions", "protocol_indexer.activity_transactions", "protocol_indexer.activity_pending", "protocol_indexer.pending", "protocol_indexer.canonical"]:
            self.db.execute("ANALYZE " + table)

    def assert_keyed_state_access(self, plan):
        scans = [n for n in plan_nodes(plan) if n.get("Relation Name") == "activity_transactions"
                 and "Scan" in n["Node Type"]]
        self.assertTrue(scans, "actual statement must inspect activity state")
        for scan in scans:
            bounded = scan.get("Index Cond") or scan.get("TID Cond")
            if scan["Node Type"] == "Bitmap Heap Scan":
                bounded = scan.get("Recheck Cond") and any(
                    child["Node Type"] == "Bitmap Index Scan" and child.get("Index Cond")
                    for child in plan_nodes(scan))
            self.assertTrue(bounded,
                            "activity state access is unbounded: " + json.dumps(scan, sort_keys=True))

    def test_retention_sparse_state_uses_keyed_state_lookup(self):
        self.sparse_state()
        self.assert_keyed_state_access(self.explain("retention", retention_sql(), (3000, 10000)))

    def test_native_sparse_state_updates_only_locked_batch_keys(self):
        self.sparse_state()
        for size in (2, 64):
            with self.subTest(address_count=size):
                plan = self.explain("native-quiet-ack-" + str(size), native_quiet_sql(),
                                    {"epoch": 1000, "addresses": ["watched-" + str(i) for i in range(size)]})
                self.assert_keyed_state_access(plan)

    def test_native_ack_preserves_handled_tuple_and_deletes_complete_batch(self):
        handled, fresh = self.txid(), self.txid()
        self.body(handled, None)
        self.body(fresh, None)
        self.db.execute("UPDATE protocol_indexer.activity_transactions SET handled=true WHERE transaction_id=%s", (handled,))
        before = self.db.execute("SELECT ctid::text,xmin::text FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (handled,)).fetchone()
        self.assertEqual(self.ack(), 2)
        self.assertEqual(self.db.execute("SELECT ctid::text,xmin::text FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (handled,)).fetchone(), before)
        self.assertTrue(self.scalar("SELECT handled FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (fresh,)))
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 0)

    def test_native_locked_state_body_or_pending_is_skipped_then_drained(self):
        for table in ["public.transactions", "protocol_indexer.activity_transactions", "protocol_indexer.activity_pending"]:
            with self.subTest(table=table):
                txid = self.txid()
                self.body(txid, None)
                with connect(self.db.info.dsn) as locker, locker.transaction():
                    locker.execute("SELECT transaction_id FROM " + table + " WHERE transaction_id=%s FOR UPDATE", (txid,))
                    self.assertEqual(self.ack(), 0)
                    self.assertFalse(self.scalar("SELECT handled FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (txid,)))
                self.assertEqual(self.ack(), 1)

    def test_native_ack_keeps_producer_wakeup_after_delete(self):
        txid = self.txid()
        self.body(txid, None)
        with connect(self.db.info.dsn) as producer, ThreadPoolExecutor(max_workers=1) as pool:
            with self.db.transaction():
                self.assertEqual(self.ack(), 1)
                task = pool.submit(producer.execute, "INSERT INTO public.transactions_acceptances VALUES(%s,%s)", (txid, b"a" * 32))
                deadline = time.monotonic() + 3
                while self.db.info.backend_pid not in self.scalar("SELECT pg_blocking_pids(%s)", (producer.info.backend_pid,)):
                    self.assertFalse(task.done(), "producer failed to wait on the ACK transaction")
                    self.assertLess(time.monotonic(), deadline, "expected producer blocker was not observed")
                    time.sleep(0.01)
            task.result(timeout=3)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending WHERE transaction_id=%s", (txid,)), 1)
        self.assertEqual(self.ack(), 1)

    def epq_change_before_quiet_lock(self, change):
        txid = self.txid()
        self.body(txid, None)
        if change == "reopen_watched":
            self.db.execute("UPDATE public.transactions SET outputs=ARRAY[ROW(0,1,NULL,'kaspatest:watched',NULL,NULL)::transactions_outputs] WHERE transaction_id=%s", (txid,))
            self.db.execute("UPDATE protocol_indexer.activity_transactions SET handled=true WHERE transaction_id=%s", (txid,))
        before = self.db.execute("SELECT ctid::text,xmin::text FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (txid,)).fetchone()

        # Deterministic fault injection: a 1:1 view pauses the owning statement
        # after its snapshot is established, before the outer quiet row locks.
        # The actual activity heap, production SQL and its LockRows are intact.
        # No production helper/predicate or scheduling sleep is substituted.
        self.db.execute("ALTER TABLE public.transactions RENAME TO fixture_transactions")
        self.db.execute("""CREATE FUNCTION protocol_indexer.fixture_quiet_pause(bytea)
            RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
            BEGIN PERFORM pg_advisory_xact_lock(736124,938); RETURN true; END $$""")
        self.db.execute("""CREATE VIEW public.transactions WITH(security_barrier=true) AS
            SELECT transaction_id,block_time,outputs FROM public.fixture_transactions
            WHERE protocol_indexer.fixture_quiet_pause(transaction_id)""")
        with connect(self.db.info.dsn) as gate, connect(self.db.info.dsn) as worker, connect(self.db.info.dsn) as writer, ThreadPoolExecutor(max_workers=1) as pool:
            gate.execute("SELECT pg_advisory_lock(736124,938)")
            task = pool.submit(self.ack, worker, addresses=["kaspatest:watched", "watched"])
            try:
                deadline = time.monotonic() + 3
                while gate.info.backend_pid not in self.scalar("SELECT pg_blocking_pids(%s)", (worker.info.backend_pid,)):
                    self.assertFalse(task.done(), "quiet statement did not reach the snapshot gate")
                    self.assertLess(time.monotonic(), deadline, "expected snapshot gate was not observed")
                    time.sleep(0.01)
                writer.execute("SET lock_timeout='500ms'")
                writer.execute("UPDATE protocol_indexer.activity_transactions SET handled=%s WHERE transaction_id=%s",
                               (change == "handled", txid))
                changed = self.db.execute("SELECT ctid::text,xmin::text FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (txid,)).fetchone()
                self.assertNotEqual(before, changed, "concurrent commit must create a new activity tuple")
            finally:
                gate.execute("SELECT pg_advisory_unlock(736124,938)")
            acknowledged = task.result(timeout=3)
        after = self.db.execute("SELECT ctid::text,xmin::text,handled FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (txid,)).fetchone()
        pending = self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending")
        destination = os.environ.get("PROTOCOL_TEST_PLAN_DIR")
        if destination:
            Path(destination).mkdir(parents=True, exist_ok=True)
            (Path(destination) / ("epq-" + change + ".json")).write_text(json.dumps({
                "snapshot_gate_blocker_observed": True, "concurrent_writer_committed_before_gate_release": True,
                "before": before, "concurrent_commit": changed, "after_ack": after,
                "acknowledged": acknowledged, "pending": pending,
                "fixture": "actual source SQL; local1:1 raw-body view pauses before quiet LockRows; activity heap unchanged"
            }, indent=2) + "\n")
        if change == "refresh_unhandled":
            self.assertEqual(acknowledged, 1)
            self.assertTrue(after["handled"], "EPQ must capture the current ctid before acknowledging")
            self.assertNotEqual(after["ctid"], changed["ctid"])
        elif change == "handled":
            self.assertEqual(acknowledged, 1)
            self.assertTrue(after["handled"])
            self.assertEqual({key: after[key] for key in changed}, changed,
                             "already-handled EPQ tuple must not be rewritten")
        else:
            self.assertEqual(acknowledged, 0)
            self.assertFalse(after["handled"])
            self.assertEqual({key: after[key] for key in changed}, changed,
                             "reopened watched work must fail quiet eligibility after EPQ")
        self.assertEqual(pending, 1 if change == "reopen_watched" else 0)

    def test_native_epq_refreshes_ctid_before_acknowledging_unhandled_work(self):
        self.epq_change_before_quiet_lock("refresh_unhandled")

    def test_native_epq_does_not_rewrite_concurrently_handled_work(self):
        self.epq_change_before_quiet_lock("handled")

    def test_native_epq_preserves_concurrently_reopened_watched_work(self):
        self.epq_change_before_quiet_lock("reopen_watched")

    def test_native_protected_prefix_does_not_starve_quiet_tail_or_ignore_epoch(self):
        # More protected rows than the batch limit catch an unsafe pre-limit
        # rewrite. Eligibility must be evaluated before LIMIT, on the full row.
        self.db.execute("""INSERT INTO public.transactions(transaction_id,block_time,outputs)
            SELECT decode(md5(i::text)||md5(i::text),'hex'),2000,
                ARRAY[ROW(0,1,NULL,'kaspatest:watched',NULL,NULL)::transactions_outputs]
            FROM generate_series(1,5001) i""")
        self.db.execute("UPDATE protocol_indexer.activity_pending SET available_at=clock_timestamp()-interval '1 day'")
        quiet, before_epoch = self.txid(), self.txid()
        self.body(quiet, None)
        self.body(before_epoch, None, timestamp=999)
        self.db.execute("UPDATE public.transactions SET outputs=ARRAY[ROW(0,1,NULL,'kaspatest:watched',NULL,NULL)::transactions_outputs] WHERE transaction_id=%s", (before_epoch,))
        self.assertEqual(self.ack(addresses=["kaspatest:watched", "watched"]), 2)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 5001)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_transactions WHERE handled"), 2)

    def test_native_absent_body_and_deferred_pending_remain_queued(self):
        absent, deferred = self.txid(), self.txid()
        self.accept(absent)
        self.body(deferred, None)
        self.db.execute("UPDATE protocol_indexer.activity_pending SET available_at=clock_timestamp()+interval '1 day' WHERE transaction_id=%s", (deferred,))
        self.assertEqual(self.ack(), 0)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 2)

    def test_native_ack_retains_the_5000_row_batch_bound(self):
        self.db.execute("""INSERT INTO public.transactions(transaction_id,block_time)
            SELECT decode(md5(i::text)||md5(i::text),'hex'),2000 FROM generate_series(1,5001) i""")
        self.assertEqual(self.ack(), 5000)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_transactions WHERE handled"), 5000)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 1)
        self.assertEqual(self.ack(), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 0)

    def test_native_observation_and_queue_epochs_each_protect_current_watched_work(self):
        observed, queued, current = self.txid(), self.txid(), self.txid()
        for txid in (observed, queued, current):
            self.body(txid, None)
            self.db.execute("UPDATE public.transactions SET outputs=ARRAY[ROW(0,1,NULL,'kaspatest:watched',NULL,NULL)::transactions_outputs] WHERE transaction_id=%s", (txid,))
        self.db.execute("UPDATE protocol_indexer.activity_transactions SET observed_at=to_timestamp(0) WHERE transaction_id=%s", (observed,))
        self.db.execute("UPDATE protocol_indexer.activity_pending SET queued_at=to_timestamp(0) WHERE transaction_id=%s", (queued,))
        self.assertEqual(self.ack(addresses=["kaspatest:watched", "watched"]), 2)
        self.assertEqual(self.scalar("SELECT transaction_id FROM protocol_indexer.activity_pending"), current)
        self.assertFalse(self.scalar("SELECT handled FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (current,)))

    def test_retention_protected_prefix_does_not_starve_handled_or_absent_state(self):
        protected, handled, absent = self.txid(), self.txid(), self.txid()
        self.body(protected, None, timestamp=1000)
        self.body(handled, None, timestamp=1500)
        self.body(absent, None, timestamp=2000)
        self.db.execute("DELETE FROM protocol_indexer.activity_pending")
        self.db.execute("UPDATE protocol_indexer.activity_transactions SET handled=true WHERE transaction_id=%s", (handled,))
        self.db.execute("DELETE FROM protocol_indexer.activity_transactions WHERE transaction_id=%s", (absent,))
        self.assertEqual(prune_source(self.db, 3000, limit=1), 1)
        self.assertIsNone(self.db.execute("SELECT 1 FROM public.transactions WHERE transaction_id=%s", (handled,)).fetchone())
        self.assertEqual(prune_source(self.db, 3000, limit=1), 1)
        self.assertEqual(self.scalar("SELECT transaction_id FROM public.transactions"), protected)

    def test_retention_skips_locked_body_and_prunes_it_after_release(self):
        locked, ready = self.txid(), self.txid()
        self.body(locked, None, timestamp=1000)
        self.body(ready, None, timestamp=1500)
        self.activity_handled()
        with connect(self.db.info.dsn) as locker, locker.transaction():
            locker.execute("SELECT transaction_id FROM public.transactions WHERE transaction_id=%s FOR UPDATE", (locked,))
            self.assertEqual(prune_source(self.db, 3000, limit=1), 1)
            self.assertEqual(self.scalar("SELECT transaction_id FROM public.transactions"), locked)
        self.assertEqual(prune_source(self.db, 3000, limit=1), 1)
