"""Real SQL retention, native parent lookup, isolation and replay contracts."""
from pathlib import Path

from protocol_indexer.chats import ChatsConsumer, DeliveryPending, FUNDING_ATTEMPTS
from protocol_indexer.chats_health import snapshot
from protocol_indexer.journal import capture_one, install, prune_source
from test_chats_consumer import Transport, resolved
from test_postgres import PostgresHarness


class FundingTests(PostgresHarness):
    def setUp(self):
        super().setUp()
        self.db.execute("INSERT INTO vars(key,value) VALUES ('block_checkpoint',%s)", ('a'*64,))
        self.db.execute("UPDATE protocol_indexer.notification_consumers SET activated_at_ms=1000")

    def health(self):
        return snapshot(self.db, 120, dict(checkpoint='a'*64, changed_at=1000, advanced=True), 1001)[0]

    def lookup(self, parent):
        # Exercise the real bounded source query, including the fallback.
        src = (Path(__file__).parents[2] / 'kasia-indexer-dev/history/shared_source_proof.rs').read_text()
        query = src.split('fn parent_row(', 1)[1].split('sql.query_opt("', 1)[1].split('",&[&id,&limit]', 1)[0]
        return self.db.execute(query.replace('$1','%(id)s').replace('$2','%(cap)s'),
                               dict(id=parent, cap=1048576)).fetchone()

    def spend(self, parent, index, payload=None, stamp=2000, accepted=True, txid=None):
        txid = txid or self.txid()
        self.body(txid, payload, stamp)
        self.db.execute("""UPDATE transactions SET inputs=ARRAY[
            ROW(0,%s,%s,NULL,1,NULL,NULL,NULL,NULL)::transactions_inputs] WHERE transaction_id=%s""",
            (parent, index, txid))
        if accepted:
            self.accept(txid)
        if payload:
            self.assertTrue(capture_one(self.db))
        self.activity_handled()
        return txid

    def test_both_incident_shapes_spend_after_expiry(self):
        # Both handshake formats can spend a previously pruned transfer.
        for payload in (b'ciph_msg:1:handshake:a', b'kchat:1:handshake:b'):
            parent, child = self.txid(), self.txid()
            self.body(parent, None, timestamp=1000)
            self.accept(parent)
            self.activity_handled()
            before = self.lookup(parent)
            self.assertTrue(next(iter(before.values())))
            self.assertEqual(prune_source(self.db, 86401001), 1)
            self.assertIsNone(self.db.execute('SELECT 1 FROM transactions WHERE transaction_id=%s',(parent,)).fetchone())
            install(self.db,'testnet-10')
            self.assertEqual(self.lookup(parent), before)
            self.spend(parent, 0, payload, stamp=172800000, txid=child)
            self.assertEqual(prune_source(self.db, 259200001), 1)
            self.assertEqual(self.lookup(parent), before)
            self.assertEqual(ChatsConsumer('testnet-10',resolved,Transport()).run_one(self.db),'delivered')
            self.assertEqual(prune_source(self.db, 259200001), 0)
            self.assertIsNone(self.lookup(parent))

    def test_multiple_outputs_child_first_revocation_and_rollback(self):
        parent = self.txid()
        self.body(parent, None, timestamp=5000)
        self.db.execute("""UPDATE transactions SET outputs=array_append(outputs,
            ROW(1,100,decode('abcd','hex'),NULL,NULL,NULL)::transactions_outputs)""")
        self.accept(parent)
        self.spend(parent, 0)
        with self.assertRaisesRegex(RuntimeError,'abort'):
            with self.db.transaction():
                prune_source(self.db, 3000)
                raise RuntimeError('abort')
        self.assertEqual(self.scalar("SELECT count(*) FROM protocol_indexer.chat_funding"),0)
        self.assertEqual(prune_source(self.db, 3000),1)
        self.assertEqual(self.scalar("SELECT remaining FROM protocol_indexer.chat_funding WHERE transaction_id=%s",(parent,)),[1])
        self.spend(parent, 1, accepted=False)
        revoked = self.spend(parent, 1)
        self.db.execute("DELETE FROM transactions_acceptances WHERE transaction_id=%s",(revoked,))
        self.activity_handled()
        prune_source(self.db, 6000)
        self.assertIsNotNone(self.lookup(parent))
        self.spend(parent, 1)
        prune_source(self.db, 6000)
        self.assertIsNone(self.lookup(parent))

    def park(self):
        txid = self.ingest(b'kchat:1:handshake:missing')
        def missing(batch):
            raise DeliveryPending('native_source_proof_pending_funding_source_missing')
        consumer = ChatsConsumer('testnet-10',resolved,Transport(missing))
        for i in range(FUNDING_ATTEMPTS):
            self.ready()
            self.assertEqual(consumer.run_one(self.db),'quarantined' if i+1==FUNDING_ATTEMPTS else 'deferred')
        self.assertIsNone(consumer.run_one(self.db))
        self.db.execute("UPDATE protocol_indexer.events SET recorded_at=clock_timestamp()-interval '1 day'")
        return txid

    def ready(self):
        self.db.execute("UPDATE protocol_indexer.consumer_jobs SET available_at=clock_timestamp()")

    def test_dead_letter_health_replay_and_notification(self):
        txid = self.park()
        health = self.health()
        self.assertTrue(health['healthy'] and health['delivery_degraded'])
        self.assertEqual((health['quarantined'],health['queued']),(1,0))
        self.assertEqual(self.scalar('SELECT count(*) FROM protocol_indexer.deliveries'),0)
        second = self.ingest(b'ciph_msg:1:comm:ok')
        transport = Transport()
        consumer = ChatsConsumer('testnet-10',resolved,transport)
        self.assertEqual(consumer.run_one(self.db),'delivered')
        self.assertEqual(transport.batches[0]['transactions'][0]['transaction']['tx_id'],second.hex())
        self.db.execute("UPDATE protocol_indexer.consumer_jobs SET available_at=clock_timestamp()-interval '5 minutes'")
        self.assertFalse(self.health()['healthy'])
        self.assertEqual(consumer.run_one(self.db),'delivered')
        self.assertEqual(transport.batches[-1]['transactions'][0]['transaction']['tx_id'],txid.hex())
        self.assertIsNone(consumer.run_one(self.db))
        self.assertEqual(len(transport.notifications),2)
        self.assertFalse(self.health()['delivery_degraded'])

    def test_new_revision_bypasses_quarantine(self):
        txid = self.park()
        self.db.execute("DELETE FROM transactions_acceptances WHERE transaction_id=%s",(txid,))
        self.assertTrue(capture_one(self.db))
        self.assertEqual(self.health()['quarantined'],0)
        transport = Transport()
        self.assertEqual(ChatsConsumer('testnet-10',resolved,transport).run_one(self.db),'delivered')
        self.assertIsNone(transport.batches[0]['transactions'][0]['transaction']['accepting_block'])
        self.assertFalse(transport.notifications)

    def test_historical_quarantine_reports_degradation_without_live_alarm(self):
        self.park()
        self.db.execute("UPDATE protocol_indexer.config SET activated_at_ms=3000")
        self.db.execute("UPDATE protocol_indexer.consumer_jobs SET available_at=clock_timestamp()-interval '1 hour'")
        health = self.health()
        self.assertTrue(health['healthy'] and health['delivery_degraded'])
        self.assertEqual(health['quarantined'], 1)

    def test_pending_job_keeps_funding_after_its_raw_spender_expires(self):
        parent = self.txid()
        self.body(parent, None)
        self.accept(parent)
        self.activity_handled()
        prune_source(self.db, 3000)
        self.spend(parent, 0, b'ciph_msg:1:comm:late')
        def missing(batch):
            raise DeliveryPending('native_source_proof_pending_funding_source_missing')
        consumer = ChatsConsumer('testnet-10', resolved, Transport(missing))
        for _ in range(FUNDING_ATTEMPTS):
            self.ready()
            consumer.run_one(self.db)
        self.assertEqual(prune_source(self.db, 3000), 1)
        self.assertIsNotNone(self.lookup(parent))
        self.assertEqual(self.health()['quarantined'], 1)
        self.ready()
        self.assertEqual(ChatsConsumer('testnet-10', resolved, Transport()).run_one(self.db), 'delivered')
        prune_source(self.db, 3000)
        self.assertIsNone(self.lookup(parent))

    def test_nonfunding_failure_is_visible(self):
        self.park()
        self.ready()
        def offline(batch):
            raise DeliveryPending('native_transport')
        self.assertEqual(ChatsConsumer('testnet-10',resolved,Transport(offline)).run_one(self.db),'deferred')
        self.assertEqual(self.health()['quarantined'],0)
        self.assertFalse(self.health()['healthy'])
