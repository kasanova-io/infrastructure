"""Real process/SQL contention and source-progress health for live Chats delivery."""
import multiprocessing
import json
import os
from pathlib import Path
import signal
import tempfile
import time
import unittest
import sys
from unittest.mock import patch

import chats_worker
from protocol_indexer.chats import ChatsConsumer
from protocol_indexer.chats_health import snapshot
from protocol_indexer.journal import connect
from test_chats_consumer import Transport, resolved
from test_postgres import DSN, PostgresHarness


def held_job(dsn, blocked, release):
    def resolve(conn, row):
        blocked.set()
        if not release.wait(8):
            raise RuntimeError('test release missing')
        return resolved(conn, row)
    with connect(dsn) as conn:
        ChatsConsumer('testnet-10', resolve, Transport()).run_one(conn)


def run_pool(dsn, root):
    supervise = chats_worker.supervise
    def observed(children, stopped):
        (Path(root)/'children.json').write_text(json.dumps([child.pid for child in children]))
        return supervise(children, stopped)
    argv = ['chats_worker.py', '--network', 'testnet-10', '--archive', 'https://archive',
            '--endpoint', 'http://chats/history-import', '--cache', str(Path(root)/'cache'), '--workers', '4']
    with patch.object(sys, 'argv', argv), patch.dict(os.environ, {'PROTOCOL_DATABASE_URL':dsn, 'KASANOVA_SHARED_INGEST_TOKEN':'x'*32}), \
            patch.object(chats_worker, 'check_source'), patch.object(chats_worker.BoundedResolver, 'refresh_network'), \
            patch.object(chats_worker.BoundedResolver, 'resolve', side_effect=resolved), \
            patch.object(chats_worker, 'NativeTransport', side_effect=lambda *_: Transport()), \
            patch.object(chats_worker, 'supervise', side_effect=observed):
        chats_worker.main()


class DeliveryCapacityTests(PostgresHarness):
    def test_four_worker_entrypoint_drains_real_queue_and_reaps_every_owned_process(self):
        for _ in range(20):
            self.ingest(b'ciph_msg:1:comm:burst')
        with tempfile.TemporaryDirectory() as root:
            parent = multiprocessing.get_context('fork').Process(target=run_pool, args=(DSN, root))
            parent.start()
            try:
                deadline = time.monotonic()+10
                while self.scalar("SELECT count(*) FROM protocol_indexer.consumer_jobs WHERE consumer='native-chats-v1'"):
                    self.assertTrue(parent.is_alive())
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(.05)
                owned = json.loads((Path(root)/'children.json').read_text())
                self.assertEqual(len(owned), 4)
                os.kill(parent.pid, signal.SIGTERM)
                parent.join(5)
                self.assertEqual(parent.exitcode, 0)
                for pid in owned:
                    with self.assertRaises(ProcessLookupError):
                        os.kill(pid, 0)
            finally:
                if parent.is_alive():
                    os.kill(parent.pid, signal.SIGTERM)
                    parent.join(5)
                if parent.is_alive():
                    parent.kill(); parent.join()

    def test_slow_proof_cannot_block_other_live_jobs_or_duplicate_the_locked_job(self):
        first = self.ingest(b'ciph_msg:1:comm:slow')
        second = self.ingest(b'ciph_msg:1:comm:ready')
        context = multiprocessing.get_context('fork')
        blocked, release = context.Event(), context.Event()
        child = context.Process(target=held_job, args=(DSN, blocked, release))
        child.start()
        try:
            self.assertTrue(blocked.wait(5))
            transport = Transport()
            start = time.monotonic()
            self.assertEqual(ChatsConsumer('testnet-10', resolved, transport).run_one(self.db), 'delivered')
            self.assertLess(time.monotonic() - start, 2)
            self.assertEqual(transport.batches[0]['transactions'][0]['transaction']['tx_id'], second.hex())
            self.assertEqual(self.scalar("SELECT transaction_id FROM protocol_indexer.consumer_jobs WHERE consumer='native-chats-v1'"), first)
        finally:
            release.set()
            child.join(5)
            if child.is_alive():
                child.kill(); child.join()
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.consumer_jobs WHERE consumer='native-chats-v1'"), 0)


class ChatsHealthTests(PostgresHarness):
    def setUp(self):
        super().setUp()
        self.db.execute("INSERT INTO vars(key,value) VALUES ('block_checkpoint',%s)", ('a'*64,))

    def test_health_requires_observed_progress_then_detects_a_stalled_cursor_without_chat_traffic(self):
        first, state = snapshot(self.db, 120, None, 1000)
        self.assertFalse(first['healthy'])
        self.db.execute("UPDATE vars SET value=%s WHERE key='block_checkpoint'", ('b'*64,))
        moving, state = snapshot(self.db, 120, state, 1001)
        self.assertTrue(moving['healthy'])
        recent, state = snapshot(self.db, 120, state, 1100)
        self.assertTrue(recent['healthy'])
        stalled, _ = snapshot(self.db, 120, state, 1122)
        self.assertFalse(stalled['healthy'])
        self.assertEqual(stalled['source_progress_age'], 121)

    def state(self):
        return {'checkpoint':'a'*64, 'changed_at':1000, 'advanced':True}

    def test_backoff_cannot_hide_live_delivery_age(self):
        self.ingest(b'ciph_msg:1:comm:queued')
        self.db.execute("UPDATE protocol_indexer.events SET recorded_at=clock_timestamp()-interval '10 minutes'")
        self.db.execute("UPDATE protocol_indexer.consumer_jobs SET available_at=clock_timestamp()+interval '5 seconds'")
        result, _ = snapshot(self.db, 120, self.state(), 1001)
        self.assertFalse(result['healthy'])
        self.assertEqual(result['queued'], 1)
        self.assertGreater(result['delivery_age'], 590)

    def test_historical_work_does_not_create_a_live_delivery_alarm(self):
        self.ingest(b'ciph_msg:1:comm:history', timestamp=999)
        self.db.execute("UPDATE protocol_indexer.events SET recorded_at=clock_timestamp()-interval '1 day'")
        result, _ = snapshot(self.db, 120, self.state(), 1001)
        self.assertTrue(result['healthy'])
        self.assertEqual(result['queued'], 0)

    def test_current_revocation_age_uses_its_new_event_instead_of_the_old_transaction(self):
        txid = self.ingest(b'ciph_msg:1:comm:reorg', timestamp=999)
        self.db.execute("UPDATE protocol_indexer.canonical SET first_observed_at=clock_timestamp()-interval '1 day',accepting_block=NULL")
        result, _ = snapshot(self.db, 120, self.state(), 1001)
        self.assertTrue(result['healthy'])
        self.assertEqual(result['queued'], 1)

    def test_missing_cursor_and_capture_stall_are_unhealthy(self):
        self.ingest(b'ciph_msg:1:comm:capture')
        self.db.execute("INSERT INTO protocol_indexer.pending(transaction_id,queued_at) VALUES (%s,clock_timestamp()-interval '10 minutes')", (b'z'*32,))
        result, _ = snapshot(self.db, 120, self.state(), 1001)
        self.assertFalse(result['healthy'])
        self.db.execute("DELETE FROM vars WHERE key='block_checkpoint'")
        with self.assertRaisesRegex(ValueError, 'cursor'):
            snapshot(self.db, 120, self.state(), 1001)


class PoolLifecycleTests(unittest.TestCase):
    def test_failed_child_stops_siblings_and_propagates_failure(self):
        context = multiprocessing.get_context('fork')
        stopped = context.Event()
        sibling = context.Process(target=stopped.wait)
        failed = context.Process(target=lambda: None)
        sibling.start(); failed.start()
        with self.assertRaisesRegex(RuntimeError, 'worker exited'):
            chats_worker.supervise([sibling, failed], stopped)
        self.assertTrue(stopped.is_set())
        self.assertFalse(sibling.is_alive())
        self.assertEqual(sibling.exitcode, 0)

    def test_parent_shutdown_waits_for_owned_children(self):
        context = multiprocessing.get_context('fork')
        stopped = context.Event()
        child = context.Process(target=stopped.wait)
        child.start(); stopped.set()
        chats_worker.supervise([child], stopped)
        self.assertFalse(child.is_alive())
        self.assertEqual(child.exitcode, 0)
