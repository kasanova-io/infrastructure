"""Durable shared-journal delivery to the existing native Chats consumer."""

from datetime import timedelta
import json
import urllib.error
import urllib.parse
import urllib.request

from .archive import integer, raw_hex, require
from .routing import native_chat, route
from .jobs import claim_ready

CONSUMER = "native-chats-v1"
NOTIFICATIONS = "native-chat-push-v1"


class EvidencePending(Exception):
    pass


class SourceProofRequired(EvidencePending):
    """Expected archive availability failure; native must prove its own source."""


class DeliveryPending(Exception):
    pass


SOURCE_PROOF_KIND = "retained-source-id-v1"
SOURCE_PROOF_PENDING_REASONS = frozenset({"funding_source_missing", "funding_identity_mismatch", "current_body_missing",
    "source_size_unsupported", "source_revision_pending", "node_unsynchronized", "rpc_deadline", "rpc_closure_pending",
    "rpc_busy", "source_version_unsupported", "validation_pending"})


def pending_reason(error):
    # Persist only fixed operational codes, never exception bodies or URLs.
    allowed = {"archive_request_exhausted", "archive_request_deferred", "archive_network_pending", "archive_body_missing",
               "native_source_proof_unsupported", "native_source_proof_pending", "native_transport",
               "native_response", "native_acknowledgement", "native_revision_ahead"}
    allowed.update('native_source_proof_pending_' + reason for reason in SOURCE_PROOF_PENDING_REASONS)
    reason = error.args[0] if error.args else None
    return type(error).__name__ + (":" + reason if isinstance(reason,str) and reason in allowed else "")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class NativeTransport:
    def __init__(self, endpoint, secret):
        parsed = urllib.parse.urlsplit(endpoint)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username
                or parsed.password or parsed.query or parsed.fragment or len(secret) < 32):
            raise ValueError("configured native endpoint and private bearer secret required")
        self.endpoint, self.secret = endpoint, secret
        self.opener = urllib.request.build_opener(NoRedirect())

    def send(self, batch):
        request = urllib.request.Request(self.endpoint, data=json.dumps(batch, allow_nan=False).encode(),
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + self.secret}, method="POST")
        try:
            with self.opener.open(request, timeout=15) as response:
                data = response.read(65537)
                if response.status != 200 or len(data) > 65536:
                    raise DeliveryPending("native_response")
                result = json.loads(data)
        except urllib.error.HTTPError as exc:
            code = None
            reason = None
            if batch.get('schema_version') == 2:
                try:
                    body = exc.read(4097)
                    if len(body) <= 4096:
                        value = json.loads(body)
                        code = value.get('error') if isinstance(value, dict) else None
                        candidate = value.get('reason') if isinstance(value, dict) else None
                        if isinstance(candidate,str) and candidate in SOURCE_PROOF_PENDING_REASONS:
                            reason = candidate
                except (OSError, ValueError):
                    pass
            exc.close()
            if code == 'source_authority_conflict':
                raise ValueError('native source proof authority conflict') from exc
            if code == 'source_proof_operational_failure':
                raise RuntimeError('native source proof operational failure') from exc
            if code == 'source_proof_pending':
                raise DeliveryPending('native_source_proof_pending' + ('_' + reason if reason else '')) from exc
            if batch.get('schema_version') == 2 and exc.code in (400, 404, 405, 422):
                raise DeliveryPending('native_source_proof_unsupported') from exc
            raise DeliveryPending("native_transport") from exc
        except (OSError, ValueError) as exc:
            # Never log a request, secret or unbounded server error body.
            raise DeliveryPending("native_transport") from exc
        if not isinstance(result, dict):
            raise DeliveryPending("native_acknowledgement")
        counts = [result.get(k) for k in ("applied", "duplicates", "stale")]
        if any(type(n) is not int or n < 0 for n in counts) or sum(counts) != len(batch["transactions"]):
            raise DeliveryPending("native_acknowledgement")
        if result["stale"]:
            raise DeliveryPending("native_revision_ahead")
        if batch.get('schema_version') == 2:
            expected = {key: batch[key] for key in ('proof_kind', 'source_id', 'network', 'transactions')}
            proof = result.get('source_proof')
            references = proof.get('transactions') if isinstance(proof,dict) else None
            typed_reference = (isinstance(references,list) and len(references) == 1
                and isinstance(references[0],dict) and set(references[0]) == {'revision','tx_id'}
                and type(references[0].get('revision')) is int and isinstance(references[0].get('tx_id'),str))
            if not typed_reference or proof != expected:
                # A legacy receiver or generic count-only response cannot ACK
                # a source reference it did not independently resolve.
                raise DeliveryPending('native_source_proof_unsupported')
        return result

    def notify(self, batch):
        # Same private authenticated route, but never confuse importing history
        # with authorizing a live notification.
        return self.send({**batch, "notification": True})


def native_transaction(row, evidence, accepting_header):
    """Resolve only from a full body/outpoint receipt matching the live journal."""
    body = row["source_transaction"]
    payload = bytes.fromhex(body["payload"][2:])
    require(native_chat(route(payload)), "not supported by current native Chats projection")
    require(payload.hex() == evidence["payload"] and row["transaction_id"].hex() == evidence["transaction_id"],
            "archive evidence differs from journal payload/ID")
    raw = evidence["rpc_transaction"]
    inputs = sorted(body.get("inputs") or [], key=lambda r: r["index"])
    outputs = sorted(body.get("outputs") or [], key=lambda r: r["index"])
    if not inputs or not outputs or "input0" not in evidence:
        raise EvidencePending("input_output_evidence")
    source_input = inputs[0]
    rpc_input = raw["inputs"][0]["previousOutpoint"]
    require(source_input["previous_outpoint_hash"][2:] == rpc_input["transactionId"]
            and source_input["previous_outpoint_index"] == rpc_input["index"], "input outpoint differs from journal")
    if source_input.get("previous_outpoint_script"):
        require(source_input["previous_outpoint_script"][2:] == evidence["input0"]["script"], "resolved input script conflict")
    if source_input.get("previous_outpoint_amount") is not None:
        require(source_input["previous_outpoint_amount"] == evidence["input0"]["amount"], "resolved input amount conflict")
    require(len(outputs) == len(raw["outputs"]), "output count differs from journal")
    sender = evidence["input0"]["address"]
    standard = []
    for source, output in zip(outputs, raw["outputs"]):
        require(source["amount"] == integer(output["amount"])
                and source["script_public_key"][2:] == raw_hex(output["scriptPublicKey"]["scriptPublicKey"]).hex(),
                "output payment evidence differs from journal")
        address = (output.get("verboseData") or {}).get("scriptPublicKeyAddress")
        claimed = source.get("script_public_key_address")
        if claimed and address:
            prefix = "kaspa:" if evidence["network"] == "mainnet" else "kaspatest:"
            source_address = claimed if ":" in claimed else prefix + claimed
            require(source_address == address, "output address differs from the source node")
        elif address:
            raise EvidencePending("source_output_address")
        if address and output["scriptPublicKey"]["version"] == 0:
            standard.append((integer(output["amount"]), address))
    if not standard:
        raise EvidencePending("standard_recipient")
    amount, receiver = next((out for out in standard if out[1] != sender), standard[0])
    block = row["accepting_block"]
    if block is not None:
        if accepting_header is None:
            raise EvidencePending("accepting_header")
        require(accepting_header["verboseData"]["hash"] == block.hex(), "accepting block differs from journal")
        daa = integer(accepting_header["header"]["daaScore"])
    else:
        daa = None
    return {"tx_id": row["transaction_id"].hex(), "payload": payload.hex(), "sender": sender,
            "receiver": receiver, "amount": amount, "block_hash": body["block_hash"][2:],
            "block_time": integer(body["block_time"]), "accepting_block": block.hex() if block is not None else None,
            "accepting_daa_score": daa}


# Only a missing parent is isolated. Authority, transport and notification
# errors stay visible to the existing live backlog health check.
MISSING_FUNDING = "DeliveryPending:native_source_proof_pending_funding_source_missing"
FUNDING_ATTEMPTS = 5
REPLAY_DELAY = timedelta(minutes=15)


def defer_delivery(conn, job, revision, error):
    reason = pending_reason(error)
    failures = 0
    if reason == MISSING_FUNDING:
        previous = job["funding_failures"] if job["funding_revision"] == revision else 0
        failures = min(previous + 1, FUNDING_ATTEMPTS)
    parked = failures == FUNDING_ATTEMPTS
    # Spread archive retries without changing the order of fresh deliveries.
    delay = (REPLAY_DELAY + timedelta(seconds=job["transaction_id"][0] % 60)
             if parked else timedelta(seconds=5))
    conn.execute("""UPDATE protocol_indexer.consumer_jobs
        SET available_at=clock_timestamp()+%s, last_error=%s,
            funding_failures=%s, funding_revision=%s,
            quarantined_at=CASE WHEN %s THEN
                CASE WHEN funding_revision=%s THEN coalesce(quarantined_at,clock_timestamp())
                     ELSE clock_timestamp() END END
        WHERE consumer=%s AND transaction_id=%s""",
        (delay, reason, failures, revision if failures else None, parked, revision,
         CONSUMER, job["transaction_id"]))
    return "quarantined" if parked else "deferred"


class ChatsConsumer:
    def __init__(self, network, resolve, transport):
        self.network, self.resolve, self.transport = network, resolve, transport

    def run_one(self, conn):
        with conn.transaction():
            config = conn.execute("SELECT network, journal_id::text AS source_id FROM protocol_indexer.config").fetchone()
            if not config or config["network"] != self.network:
                raise ValueError("Chats consumer journal network mismatch")
            job = claim_ready(conn, CONSUMER)
            if job is None:
                return None
            row = conn.execute("SELECT * FROM protocol_indexer.canonical WHERE transaction_id=%s",
                               (job["transaction_id"],)).fetchone()
            revision = row["revision"]
            try:
                try:
                    transaction = self.resolve(conn, row)
                    batch = {"schema_version": 1, "source_id": config["source_id"], "network": self.network,
                             "transactions": [{"revision": revision, "transaction": transaction}]}
                except SourceProofRequired:
                    # Metadata only: native rereads the bound source and proves
                    # inclusion/output identity. No archive-shaped receipt or
                    # caller-supplied sender/amount is passed or stored.
                    batch = {"schema_version": 2, "proof_kind": SOURCE_PROOF_KIND,
                             "source_id": config["source_id"], "network": self.network,
                             "transactions": [{"revision": revision, "tx_id": row['transaction_id'].hex()}]}
                self.transport.send(batch)
            except (EvidencePending, DeliveryPending) as exc:
                return defer_delivery(conn, job, revision, exc)
            # Native notification admission owns its own source SQL fence.
            # Do not take our canonical acknowledgement lock across HTTP: a
            # timed-out handler may continue and must recheck current authority.
            eligible = conn.execute("""SELECT e.event_id FROM protocol_indexer.events e
                JOIN protocol_indexer.notification_consumers n ON n.consumer=%s
                WHERE e.transaction_id=%s AND e.notify_allowed
                  AND e.recorded_at >= to_timestamp(n.activated_at_ms / 1000.0)
                  AND (e.source_transaction->>'block_time')::bigint >= n.activated_at_ms
                  AND NOT EXISTS (SELECT 1 FROM protocol_indexer.deliveries d
                      WHERE d.consumer=n.consumer AND d.event_id=e.event_id)
                ORDER BY e.event_id LIMIT 1""", (NOTIFICATIONS, job["transaction_id"])).fetchone()
            if eligible and row["accepting_block"] is not None:
                try:
                    self.transport.notify(batch)
                    if conn.execute("SELECT 1 FROM protocol_indexer.deliveries WHERE consumer=%s AND event_id=%s",
                                    (NOTIFICATIONS, eligible["event_id"])).fetchone() is None:
                        raise DeliveryPending("native_notification_receipt_pending")
                except DeliveryPending as exc:
                    return defer_delivery(conn, job, revision, exc)
            # Fence only after HTTP, keeping live capture unblocked during I/O.
            # The native notifier itself commits the durable delivery receipt;
            # a transport acknowledgement alone never invents one here.
            latest = conn.execute("SELECT revision FROM protocol_indexer.canonical WHERE transaction_id=%s FOR UPDATE",
                                  (job["transaction_id"],)).fetchone()
            if latest["revision"] == revision:
                conn.execute("DELETE FROM protocol_indexer.consumer_jobs WHERE consumer=%s AND transaction_id=%s",
                             (CONSUMER, job["transaction_id"]))
            else:
                conn.execute("""UPDATE protocol_indexer.consumer_jobs SET available_at=clock_timestamp(),last_error=NULL,
                    funding_failures=0,funding_revision=NULL,quarantined_at=NULL
                    WHERE consumer=%s AND transaction_id=%s""",
                             (CONSUMER, job["transaction_id"]))
            return "delivered"
