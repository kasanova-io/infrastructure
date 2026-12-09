"""Real source-trigger/retention boundaries for ordinary Funds received."""
from test_postgres import PostgresHarness
from protocol_indexer.journal import install, prune_source
from protocol_indexer.journal import connect
from concurrent.futures import ThreadPoolExecutor
import time


class ActivityTests(PostgresHarness):
    def pending(self, txid):
        return self.db.execute("""SELECT ctid::text, xmin::text, queued_at, available_at
            FROM protocol_indexer.activity_pending WHERE transaction_id=%s""", (txid,)).fetchone()

    def test_due_body_and_acceptance_wakeups_keep_the_same_pending_tuple(self):
        txid = self.txid()
        self.body(txid, None)
        before = self.pending(txid)
        self.db.execute("UPDATE transactions SET block_time=2001 WHERE transaction_id=%s", (txid,))
        self.assertEqual(self.pending(txid), before)
        self.accept(txid)
        self.assertEqual(self.pending(txid), before)
        self.db.execute("UPDATE transactions_acceptances SET block_hash=%s WHERE transaction_id=%s", (b"c" * 32, txid))
        self.assertEqual(self.pending(txid), before)
        self.db.execute("DELETE FROM transactions_acceptances WHERE transaction_id=%s", (txid,))
        self.assertEqual(self.pending(txid), before)

    def test_body_and_acceptance_wake_deferred_retries_without_resetting_queued_at(self):
        txid = self.txid()
        self.body(txid, None)
        queued = self.pending(txid)["queued_at"]
        for producer in [lambda: self.db.execute("UPDATE transactions SET block_time=2001 WHERE transaction_id=%s", (txid,)),
                         lambda: self.accept(txid)]:
            self.db.execute("""UPDATE protocol_indexer.activity_pending
                SET available_at=clock_timestamp()+interval '1 day' WHERE transaction_id=%s""", (txid,))
            future = self.pending(txid)["available_at"]
            producer()
            after = self.pending(txid)
            self.assertEqual(after["queued_at"], queued)
            self.assertLess(after["available_at"], future)
            self.assertTrue(self.scalar("SELECT available_at<=clock_timestamp() FROM protocol_indexer.activity_pending"))

    def test_coalesced_producer_still_holds_the_pending_row_until_commit(self):
        txid = self.txid()
        self.body(txid, None)
        with connect(self.db.info.dsn) as producer:
            with producer.transaction():
                producer.execute("UPDATE transactions SET block_time=2001 WHERE transaction_id=%s", (txid,))
                # This is the native consumer's SKIP LOCKED boundary. A false
                # conflict-update predicate must not release the producer lock.
                with self.db.transaction():
                    row = self.db.execute("""SELECT transaction_id FROM protocol_indexer.activity_pending
                        WHERE transaction_id=%s FOR UPDATE SKIP LOCKED""", (txid,)).fetchone()
                    self.assertIsNone(row)
            self.assertIsNotNone(self.pending(txid))
        with self.db.transaction():
            self.assertIsNotNone(self.db.execute("""SELECT transaction_id FROM protocol_indexer.activity_pending
                WHERE transaction_id=%s FOR UPDATE SKIP LOCKED""", (txid,)).fetchone())

    def test_producer_after_locked_ack_recreates_a_wakeup_after_delete(self):
        txid = self.txid()
        self.body(txid, None)
        with connect(self.db.info.dsn) as producer, ThreadPoolExecutor(max_workers=1) as pool:
            worker_pid = producer.info.backend_pid
            with self.db.transaction():
                self.db.execute("SELECT transaction_id FROM protocol_indexer.activity_pending WHERE transaction_id=%s FOR UPDATE", (txid,))
                task = pool.submit(producer.execute, "INSERT INTO transactions_acceptances VALUES (%s,%s)", (txid, b"a" * 32))
                # Wait for the observed database blocker, rather than assuming
                # a thread-start signal or a fixed sleep means it reached SQL.
                deadline = time.monotonic() + 3
                while self.db.info.backend_pid not in self.scalar("SELECT pg_blocking_pids(%s)", (worker_pid,)):
                    self.assertFalse(task.done(), "Producer did not block at the owned pending row")
                    self.assertLess(time.monotonic(), deadline, "Expected producer blocker was not observed")
                    time.sleep(0.01)
                self.db.execute("UPDATE protocol_indexer.activity_transactions SET handled=true WHERE transaction_id=%s", (txid,))
                self.db.execute("DELETE FROM protocol_indexer.activity_pending WHERE transaction_id=%s", (txid,))
            task.result(timeout=3)
            self.assertIsNotNone(self.pending(txid))
            self.assertEqual(self.scalar("SELECT block_hash FROM transactions_acceptances WHERE transaction_id=%s", (txid,)), b"a" * 32)

    def test_hot_due_row_keeps_position_and_a_claimed_hot_row_does_not_starve_another(self):
        hot, other = self.txid(), self.txid()
        self.body(hot, None)
        self.body(other, None)
        self.db.execute("""UPDATE protocol_indexer.activity_pending SET available_at=clock_timestamp()-
            CASE WHEN transaction_id=%s THEN interval '2 seconds' ELSE interval '1 second' END""", (hot,))
        before = self.pending(hot)
        for timestamp in range(2001, 2011):
            self.db.execute("UPDATE transactions SET block_time=%s WHERE transaction_id=%s", (timestamp, hot))
        self.assertEqual(self.pending(hot), before)
        first = self.scalar("""SELECT transaction_id FROM protocol_indexer.activity_pending
            WHERE available_at<=clock_timestamp() ORDER BY available_at,transaction_id LIMIT 1""")
        self.assertEqual(first, hot)
        self.db.execute("""UPDATE protocol_indexer.activity_pending SET available_at=clock_timestamp()+interval '1 second'
            WHERE transaction_id=%s""", (hot,))
        self.db.execute("UPDATE transactions SET block_time=2011 WHERE transaction_id=%s", (hot,))
        second = self.scalar("""SELECT transaction_id FROM protocol_indexer.activity_pending
            WHERE available_at<=clock_timestamp() ORDER BY available_at,transaction_id LIMIT 1""")
        self.assertEqual(second, other)

    def test_plain_body_acceptance_and_revisions_keep_first_observation(self):
        txid = self.txid()
        self.body(txid, None)
        before = self.db.execute("SELECT * FROM protocol_indexer.activity_transactions").fetchone()
        queued = self.scalar("SELECT queued_at FROM protocol_indexer.activity_pending")
        self.accept(txid)
        self.db.execute("UPDATE transactions SET block_time=2001 WHERE transaction_id=%s", (txid,))
        self.assertEqual(self.db.execute("SELECT * FROM protocol_indexer.activity_transactions").fetchone(), before)
        self.assertEqual(self.scalar("SELECT queued_at FROM protocol_indexer.activity_pending"), queued)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.canonical"), 0)

    def test_acceptance_can_commit_before_body_without_foreign_key_loss(self):
        txid = self.txid()
        self.accept(txid)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_transactions"), 0)
        self.body(txid, None)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_transactions"), 1)

    def test_install_does_not_enqueue_retained_plain_history_or_reset_state(self):
        self.db.execute("DROP TRIGGER protocol_activity_body ON transactions; DROP TRIGGER protocol_activity_acceptance ON transactions_acceptances")
        old = self.txid()
        self.body(old, None)
        self.accept(old)
        install(self.db, "testnet-10")
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 0)
        fresh = self.txid()
        self.body(fresh, None)
        before = self.db.execute("SELECT * FROM protocol_indexer.activity_transactions").fetchone()
        install(self.db, "testnet-10")
        self.assertEqual(self.db.execute("SELECT * FROM protocol_indexer.activity_transactions").fetchone(), before)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.notification_consumers WHERE consumer='native-address-push-v1'"), 0)

    def test_unhandled_body_stays_protected_even_if_pending_was_removed(self):
        txid = self.txid()
        self.body(txid, None)
        self.accept(txid)
        self.db.execute("DELETE FROM protocol_indexer.activity_pending")
        self.assertEqual(prune_source(self.db, 3000), 0)
        self.db.execute("UPDATE protocol_indexer.activity_transactions SET handled=true")
        self.assertEqual(prune_source(self.db, 3000), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 0)

    def test_prune_wakeup_suppression_does_not_escape_its_call_or_hide_vcp(self):
        old, live = self.txid(), self.txid()
        self.body(old, None)
        self.accept(old)
        self.body(live, None, timestamp=4000)
        self.accept(live)
        self.activity_handled()
        with self.db.transaction():
            self.assertEqual(prune_source(self.db, 3000), 1)
            self.assertNotEqual(self.scalar("SELECT current_setting('protocol_indexer.activity_pruning',true)"), "true")
            self.db.execute("DELETE FROM transactions_acceptances WHERE transaction_id=%s", (live,))
            self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 1)

    def test_archive_acceptance_seed_is_quiet_but_real_vcp_still_wakes(self):
        txid = self.txid()
        self.body(txid, None)
        self.activity_handled()
        with self.db.transaction():
            self.db.execute("SELECT set_config('protocol_indexer.archive_seed',%s,true)", (txid.hex(),))
            self.accept(txid)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 0)
        self.db.execute("DELETE FROM transactions_acceptances WHERE transaction_id=%s", (txid,))
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.activity_pending"), 1)

    def test_outstanding_chats_delivery_keeps_its_funding_body_until_acknowledged(self):
        # Native Chats source proof rereads the input0 funding body from the
        # retained source; the fixture spends outpoint b"p"*32 index 0.
        parent = b"p" * 32
        self.body(parent, None, timestamp=1000)
        self.accept(parent)
        message = self.ingest(b"ciph_msg:1:comm:retained-parent", timestamp=4000)
        self.activity_handled()
        self.assertEqual(self.scalar("""SELECT count(*) FROM protocol_indexer.consumer_jobs
            WHERE consumer='native-chats-v1' AND transaction_id=%s""", (message,)), 1)
        self.assertEqual(prune_source(self.db, 3000), 0)
        self.assertIsNotNone(self.db.execute("SELECT 1 FROM transactions WHERE transaction_id=%s", (parent,)).fetchone())
        # Other consumers' jobs never pin the funding body.
        self.db.execute("DELETE FROM protocol_indexer.consumer_jobs WHERE consumer='native-chats-v1'")
        self.db.execute("""INSERT INTO protocol_indexer.consumer_jobs(consumer,transaction_id)
            VALUES ('native-social-v1',%s) ON CONFLICT DO NOTHING""", (message,))
        self.assertEqual(prune_source(self.db, 3000), 1)
        self.assertIsNone(self.db.execute("SELECT 1 FROM transactions WHERE transaction_id=%s", (parent,)).fetchone())

    def test_malformed_canonical_inputs_do_not_block_retention(self):
        old = self.txid()
        self.body(old, None, timestamp=1000)
        message = self.ingest(b"ciph_msg:1:comm:malformed-inputs", timestamp=4000)
        self.activity_handled()
        self.db.execute("""UPDATE protocol_indexer.canonical SET source_transaction=jsonb_set(source_transaction,'{inputs}',
            '[{"index":0,"previous_outpoint_hash":null},{"index":0,"previous_outpoint_hash":"zz"}]') WHERE transaction_id=%s""", (message,))
        self.assertEqual(prune_source(self.db, 3000), 1)
        self.db.execute("""UPDATE protocol_indexer.canonical SET source_transaction=jsonb_set(source_transaction,'{inputs}','{}')
            WHERE transaction_id=%s""", (message,))
        self.body(old, None, timestamp=1000)
        self.activity_handled()
        self.assertEqual(prune_source(self.db, 3000), 1)
