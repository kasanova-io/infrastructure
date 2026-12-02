"""Real PostgreSQL cleanup bounds, wakeup ownership and planner regressions."""
from concurrent.futures import ThreadPoolExecutor
import time
from types import SimpleNamespace

from test_postgres import PostgresHarness
from protocol_indexer.journal import _DISCARD_UNRELATED_SQL, capture_one, connect, discard_unrelated


class CleanupTests(PostgresHarness):
    def ordinary(self):
        txid = self.txid()
        self.accept(txid)
        self.body(txid, None)
        return txid

    def test_capture_queue_uses_ordered_index_and_skips_locked_head(self):
        self.db.execute("""INSERT INTO transactions_acceptances
            SELECT decode(lpad(to_hex(i),64,'0'),'hex'),decode(repeat('ab',32),'hex')
            FROM generate_series(1,10000) i""")
        self.db.execute("""INSERT INTO transactions(transaction_id,payload,block_time)
            SELECT decode(lpad(to_hex(i),64,'0'),'hex'),NULL,2000
            FROM generate_series(1,10000) i""")
        self.db.execute("ANALYZE protocol_indexer.pending; ANALYZE public.transactions")
        head = [r["transaction_id"] for r in self.db.execute(
            "SELECT transaction_id FROM protocol_indexer.pending ORDER BY queued_at,transaction_id LIMIT 2")]
        queries = []

        def execute(query, params=None):
            queries.append(query)
            return self.db.execute(query, params)

        # Record the production selector while every operation still executes
        # against the real database and its normal transaction context.
        observed = SimpleNamespace(transaction=self.db.transaction, execute=execute)
        with connect(self.db.info.dsn) as other, other.transaction():
            other.execute("SELECT transaction_id FROM protocol_indexer.pending WHERE transaction_id=%s FOR UPDATE", (head[0],))
            self.assertTrue(capture_one(observed))
        self.assertEqual(self.scalar("SELECT transaction_id FROM protocol_indexer.pending WHERE transaction_id=%s", (head[0],)), head[0])
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.pending WHERE transaction_id=%s", (head[1],)), 0)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.pending"), 9999)
        plan = self.db.execute("EXPLAIN (FORMAT JSON, ANALYZE FALSE) " + queries[0]).fetchone()["QUERY PLAN"][0]["Plan"]

        def nodes(value):
            yield value
            for child in value.get("Plans", []):
                yield from nodes(child)

        rows = list(nodes(plan))
        self.assertNotIn("Sort", [n["Node Type"] for n in rows])
        self.assertEqual([n["Node Type"] for n in rows if n.get("Relation Name") == "pending"], ["Index Scan"])

    def test_batch_keeps_locked_missing_protocol_and_canonical_wakeups(self):
        protected = self.ingest()
        missing, protocol = self.txid(), self.txid()
        self.accept(missing)
        self.body(protocol, b"ciph_msg:1:comm:a:b")
        # Even a conflicting raw body cannot authorize cleanup of canonical work.
        self.db.execute("UPDATE transactions SET payload=NULL WHERE transaction_id=%s", (protected,))
        self.db.execute("INSERT INTO protocol_indexer.pending(transaction_id) VALUES (%s) ON CONFLICT DO NOTHING", (protected,))
        ordinary = {self.ordinary() for _ in range(3)}
        locked = next(iter(ordinary))
        with connect(self.db.info.dsn) as other:
            with other.transaction():
                other.execute("SELECT transaction_id FROM protocol_indexer.pending WHERE transaction_id=%s FOR UPDATE", (locked,))
                self.assertEqual(discard_unrelated(self.db, limit=2), 2)
                remaining = {r["transaction_id"] for r in self.db.execute("SELECT transaction_id FROM protocol_indexer.pending")}
                self.assertEqual(remaining, {locked, missing, protocol, protected})
                self.assertEqual(discard_unrelated(self.db, limit=2), 0)
        self.assertEqual(discard_unrelated(self.db, limit=2), 1)
        self.body(missing, b"kchat:1:post:a:b:c")
        # Retire the deliberately conflicting test wakeup before normal capture.
        self.db.execute("DELETE FROM protocol_indexer.pending WHERE transaction_id=%s", (protected,))
        self.assertTrue(capture_one(self.db))
        self.assertTrue(capture_one(self.db))
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.canonical"), 3)

    def test_outer_transaction_rollback_restores_the_cleanup_batch(self):
        txid = self.ordinary()
        with self.assertRaisesRegex(RuntimeError, "rollback cleanup"):
            with self.db.transaction():
                self.assertEqual(discard_unrelated(self.db, 1), 1)
                raise RuntimeError("rollback cleanup")
        self.assertEqual(self.scalar("SELECT transaction_id FROM protocol_indexer.pending"), txid)

    def test_producer_waiting_for_deleted_tuple_recreates_wakeup_after_commit(self):
        txid = self.ordinary()
        with connect(self.db.info.dsn) as producer, ThreadPoolExecutor(max_workers=1) as pool:
            with self.db.transaction():
                self.assertEqual(discard_unrelated(self.db, 1), 1)
                task = pool.submit(producer.execute, "UPDATE transactions_acceptances SET block_hash=%s WHERE transaction_id=%s", (b"c" * 32, txid))
                deadline = time.monotonic() + 3
                while self.db.info.backend_pid not in self.scalar("SELECT pg_blocking_pids(%s)", (producer.info.backend_pid,)):
                    self.assertFalse(task.done(), "Producer must wait for the owned cleanup transaction")
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.01)
            task.result(timeout=3)
        self.assertEqual(self.scalar("SELECT transaction_id FROM protocol_indexer.pending"), txid)
        self.assertEqual(self.scalar("SELECT accepting_block FROM protocol_indexer.pending"), b"c" * 32)

    def test_custom_and_generic_plans_target_only_the_locked_heap_tuples(self):
        self.db.execute("""INSERT INTO transactions_acceptances
            SELECT decode(lpad(to_hex(i),64,'0'),'hex'),decode(repeat('ab',32),'hex')
            FROM generate_series(1,10000) i""")
        self.db.execute("""INSERT INTO transactions(transaction_id,payload,block_time)
            SELECT decode(lpad(to_hex(i),64,'0'),'hex'),NULL,2000
            FROM generate_series(1,10000) i""")
        self.db.execute("ANALYZE protocol_indexer.pending; ANALYZE public.transactions")
        self.db.execute("PREPARE cleanup_plan(integer) AS " + _DISCARD_UNRELATED_SQL.replace("%s", "$1"))

        def nodes(plan):
            yield plan
            for child in plan.get("Plans", []):
                yield from nodes(child)

        for mode in ["force_custom_plan", "force_generic_plan"]:
            with self.subTest(mode=mode), self.db.transaction():
                self.db.execute("SELECT set_config('plan_cache_mode',%s,true)", (mode,))
                plan = self.db.execute("EXPLAIN (FORMAT JSON, ANALYZE FALSE) EXECUTE cleanup_plan(5000)").fetchone()["QUERY PLAN"][0]["Plan"]
                target = [n for n in nodes(plan) if n.get("Alias") == "p" and n.get("Node Type") != "ModifyTable"]
                self.assertEqual([n["Node Type"] for n in target], ["Tid Scan"])
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.pending"), 10000)
