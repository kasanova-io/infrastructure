"""Source references retain durable jobs and cannot accept legacy count-only ACKs."""
import contextlib
import io
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import chats_worker
from protocol_indexer.chats import (ChatsConsumer, DeliveryPending, EvidencePending, NativeTransport,
                                    SourceProofRequired, SOURCE_PROOF_KIND, pending_reason)
from test_postgres import DSN, PostgresHarness
from protocol_indexer.journal import connect


class SourceConsumerTests(PostgresHarness):
    def setUp(self):
        super().setUp()
        self.db.execute("UPDATE protocol_indexer.notification_consumers SET activated_at_ms=1000")

    def consumer(self, send=None):
        def resolve(*_): raise SourceProofRequired('archive_request_exhausted')
        transport=Mock()
        transport.send.side_effect=send
        def notify(batch):
            with connect(DSN) as native:
                native.execute("""INSERT INTO protocol_indexer.deliveries(consumer,event_id)
                    SELECT 'native-chat-push-v1',event_id FROM protocol_indexer.events
                    WHERE transaction_id=decode(%s,'hex') AND notify_allowed ON CONFLICT DO NOTHING""",
                    (batch['transactions'][0]['tx_id'],))
        transport.notify.side_effect=notify
        return ChatsConsumer('testnet-10',resolve,transport),transport

    def test_metadata_only_reference_has_normal_quiet_import_and_separate_live_receipt(self):
        txid=self.ingest(b'ciph_msg:1:handshake:sealed')
        consumer,transport=self.consumer()
        self.assertEqual(consumer.run_one(self.db),'delivered')
        batch=transport.send.call_args.args[0]
        self.assertEqual(batch,{'schema_version':2,'proof_kind':SOURCE_PROOF_KIND,
            'source_id':str(self.scalar('SELECT journal_id FROM protocol_indexer.config')),
            'network':'testnet-10','transactions':[{'revision':1,'tx_id':txid.hex()}]})
        self.assertNotIn('payload',json.dumps(batch))
        self.assertEqual(transport.notify.call_args.args[0],batch)
        self.assertEqual(self.scalar('SELECT count(*) FROM protocol_indexer.consumer_jobs'),0)

    def test_unsupported_native_and_operational_resolver_cannot_ack(self):
        self.ingest(b'ciph_msg:1:handshake:sealed')
        consumer,transport=self.consumer(lambda _:(_ for _ in ()).throw(DeliveryPending('native_source_proof_unsupported')))
        self.assertEqual(consumer.run_one(self.db),'deferred')
        self.assertEqual(self.scalar('SELECT last_error FROM protocol_indexer.consumer_jobs'),
                         'DeliveryPending:native_source_proof_unsupported')
        transport.notify.assert_not_called()
        self.db.execute('UPDATE protocol_indexer.consumer_jobs SET available_at=clock_timestamp()')
        def hard(*_):raise PermissionError('fixture storage failure')
        consumer.resolve=hard
        with self.assertRaises(PermissionError):consumer.run_one(self.db)
        self.assertEqual(self.scalar('SELECT count(*) FROM protocol_indexer.consumer_jobs'),1)

    def test_history_source_reference_stays_quiet_and_revision_race_keeps_new_job(self):
        txid=self.ingest(b'ciph_msg:1:handshake:sealed',timestamp=999)
        consumer,transport=self.consumer()
        self.assertEqual(consumer.run_one(self.db),'delivered')
        transport.notify.assert_not_called()
        self.db.execute("INSERT INTO protocol_indexer.consumer_jobs(consumer,transaction_id) VALUES('native-chats-v1',%s)",(txid,))
        def newer(_):
            with connect(DSN) as writer:
                writer.execute('UPDATE protocol_indexer.canonical SET revision=revision+1 WHERE transaction_id=%s',(txid,))
        transport.send.side_effect=newer
        self.assertEqual(consumer.run_one(self.db),'delivered')
        self.assertEqual(self.scalar('SELECT count(*) FROM protocol_indexer.consumer_jobs'),1)
        transport.send.side_effect=None
        self.assertEqual(consumer.run_one(self.db),'delivered')
        self.assertEqual(transport.send.call_args.args[0]['transactions'][0]['revision'],2)


class SourceTransportTests(unittest.TestCase):
    def test_exact_source_ack_and_hard_authority_storage_errors(self):
        batch={'schema_version':2,'proof_kind':SOURCE_PROOF_KIND,'source_id':'fixture-source',
               'network':'mainnet','transactions':[{'revision':2,'tx_id':'ab'*32}]}
        ack={'applied':1,'duplicates':0,'stale':0}
        expected={k:batch[k] for k in ('proof_kind','source_id','network','transactions')}
        responses=[(200,ack),(200,{**ack,'source_proof':expected}),
                   (200,{**ack,'source_proof':{**expected,'network':'testnet-10'}}),
                   (200,{**ack,'source_proof':{**expected,'transactions':[{'revision':2.0,'tx_id':'ab'*32}]}}),
                   (403,{'error':'source_authority_conflict'}),(500,{'error':'source_proof_operational_failure'}),
                   (503,{'error':'source_proof_pending'}),(503,{'error':'source_proof_pending','reason':'funding_source_missing'}),
                   (422,{'error':'legacy request schema'})]
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers['Content-Length']))
                status,body=responses.pop(0);self.send_response(status);self.end_headers();self.wfile.write(json.dumps(body).encode())
            def log_message(self,*_):pass
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            transport=NativeTransport(f'http://127.0.0.1:{server.server_port}/history-import','fixture-'*8)
            with self.assertRaisesRegex(DeliveryPending,'unsupported'):transport.send(batch)
            self.assertEqual(transport.send(batch)['source_proof'],expected)
            for error,reason in [(DeliveryPending,'unsupported'),(DeliveryPending,'unsupported'),(ValueError,'authority'),(RuntimeError,'operational'),
                                 (DeliveryPending,'native_source_proof_pending'),(DeliveryPending,'funding_source_missing'),
                                 (DeliveryPending,'unsupported')]:
                with self.assertRaisesRegex(error,reason):transport.send(batch)
        finally:server.shutdown();server.server_close();thread.join()

    def test_archive_info_outage_can_reach_native_source_authority_but_wrong_network_is_fatal(self):
        for error in [EvidencePending('archive_request_exhausted'),ValueError('wrong network'),PermissionError('storage')]:
            args=SimpleNamespace(endpoint='http://native/history-import',network='testnet-10',metrics_url='http://metrics',source_binding='fixture',once=True)
            resolver=Mock();resolver.refresh_network.side_effect=error
            consumer=Mock();consumer.run_one.return_value='delivered'
            stopped=Mock();stopped.is_set.return_value=False
            with patch.object(chats_worker,'connect',return_value=contextlib.nullcontext(Mock())), \
                 patch.object(chats_worker,'check_source'),patch.object(chats_worker,'ChatsConsumer',return_value=consumer), \
                 contextlib.redirect_stdout(io.StringIO()):
                if isinstance(error,EvidencePending):
                    chats_worker.consume(args,'fixture','fixture-'*8,stopped,resolver)
                    consumer.run_one.assert_called_once();self.assertIs(resolver.archive_network_pending,True)
                else:
                    with self.assertRaises(type(error)):chats_worker.consume(args,'fixture','fixture-'*8,stopped,resolver)
                    consumer.run_one.assert_not_called()

    def test_pending_metadata_never_persists_untrusted_exception_text(self):
        self.assertEqual(pending_reason(EvidencePending('token=fixture-secret')),'EvidencePending')
        self.assertEqual(pending_reason(DeliveryPending('native_source_proof_pending')),'DeliveryPending:native_source_proof_pending')


if __name__=='__main__':unittest.main()
