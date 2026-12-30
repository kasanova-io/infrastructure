"""Durable handoff from Simply Kaspa to all six protocol adapter families."""

from importlib.resources import files
import time

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .routing import Family, native_chat, native_social, output_evidence, route
from .source import SIMPLY_REVISION


_DISCARD_UNRELATED_SQL = """WITH doomed AS MATERIALIZED (
    SELECT q.ctid FROM protocol_indexer.pending q
    JOIN public.transactions t USING (transaction_id)
    WHERE NOT protocol_indexer.is_candidate(t.payload)
      AND NOT EXISTS (SELECT 1 FROM protocol_indexer.canonical c
                      WHERE c.transaction_id = q.transaction_id)
    LIMIT %s FOR UPDATE OF q SKIP LOCKED)
DELETE FROM protocol_indexer.pending p
WHERE p.ctid = ANY(ARRAY(SELECT ctid FROM doomed))"""


def connect(dsn):
    return psycopg.connect(dsn, row_factory=dict_row, autocommit=True)


def install(conn, network, activated_at_ms=None):
    """Bind this database to one configured network; seed existing rows quietly."""
    if network != "mainnet" and not (network.startswith("testnet-") and network[8:].isdigit()):
        raise ValueError("network must be an explicit Kaspa network identifier")
    with conn.transaction():
        # Serialize installation as well as live startup. Never infer a network
        # from address prefixes, a caller's backfill file, or a Docker name.
        conn.execute("SELECT pg_advisory_xact_lock(736124, 1)")
        row = conn.execute("SELECT value FROM public.vars WHERE key = 'schema_version'").fetchone()
        if not row or row["value"] != "23":
            raise ValueError("review adapter against Simply Kaspa schema; expected version 23")
        conn.execute(files(__package__).joinpath("schema.sql").read_text())
        conn.execute(files(__package__).joinpath("source_fence.sql").read_text())
        current = conn.execute("SELECT * FROM protocol_indexer.config").fetchone()
        if current and (current["network"] != network or current["source_revision"] != SIMPLY_REVISION):
            raise ValueError("database is bound to another network/source revision")
        conn.execute(
            """INSERT INTO protocol_indexer.config (network, source_revision, activated_at_ms)
               VALUES (%s, %s, %s) ON CONFLICT DO NOTHING""",
            (network, SIMPLY_REVISION, activated_at_ms if activated_at_ms is not None else time.time_ns() // 1_000_000),
        )
        conn.execute(files(__package__).joinpath("activity.sql").read_text())
        # Insert triggers before inventorying so concurrent writes are queued.
        # Reinstallation only queues rows not already durably captured.
        conn.execute("""
            INSERT INTO protocol_indexer.pending (transaction_id)
            SELECT t.transaction_id FROM public.transactions t
            WHERE protocol_indexer.is_candidate(t.payload)
              AND NOT EXISTS (SELECT 1 FROM protocol_indexer.canonical c
                              WHERE c.transaction_id = t.transaction_id)
            ON CONFLICT DO NOTHING
        """)


def capture_one(conn):
    """Atomically capture the latest raw body/acceptance and acknowledge its queue.

    Simply inserts transaction bodies and acceptances concurrently. Triggers
    enqueue both orders; the worker reads after commit, rather than doing a
    snapshot-dependent join inside an upstream insertion trigger.
    """
    with conn.transaction():
        pending = conn.execute("""
            SELECT p.* FROM protocol_indexer.pending p
            WHERE EXISTS (SELECT 1 FROM public.transactions t WHERE t.transaction_id = p.transaction_id)
               OR EXISTS (SELECT 1 FROM protocol_indexer.canonical c WHERE c.transaction_id = p.transaction_id)
            ORDER BY p.queued_at, p.transaction_id LIMIT 1 FOR UPDATE OF p SKIP LOCKED
        """).fetchone()
        if pending is None:
            return False
        txid = pending["transaction_id"]
        old = conn.execute("SELECT * FROM protocol_indexer.canonical WHERE transaction_id = %s", (txid,)).fetchone()
        source = conn.execute("SELECT to_jsonb(t) AS body FROM public.transactions t WHERE transaction_id = %s", (txid,)).fetchone()
        acceptance = conn.execute("SELECT block_hash FROM public.transactions_acceptances WHERE transaction_id = %s", (txid,)).fetchone()
        if source is None and old is None:
            # The acceptance can commit before the body. Keep pending until the
            # body arrives; do not fabricate an empty transaction or lose it.
            conn.execute("UPDATE protocol_indexer.pending SET queued_at = clock_timestamp() WHERE transaction_id = %s", (txid,))
            return False
        body = source["body"] if source else old["source_transaction"]
        payload = bytes.fromhex(body["payload"][2:]) if body["payload"] else b""
        if old is None and not payload.startswith((b"kchat:", b"ciph_msg:", b"k:")):
            # An acceptance can arrive before its body and needs a durable wakeup
            # even when the body later proves unrelated to these protocols.
            conn.execute("DELETE FROM protocol_indexer.pending WHERE transaction_id = %s", (txid,))
            return True
        if old and old["source_transaction"]["payload"] != body["payload"]:
            raise ValueError("conflicting payload for an existing transaction")
        block = acceptance["block_hash"] if acceptance else (
            pending["accepting_block"] if pending["acceptance_changed"] else old["accepting_block"] if old else None
        )
        if old and old["source_transaction"] == body and old["accepting_block"] == block:
            conn.execute("DELETE FROM protocol_indexer.pending WHERE transaction_id = %s", (txid,))
            return True
        write_revision(conn, txid, body, block, old)
        conn.execute("DELETE FROM protocol_indexer.pending WHERE transaction_id = %s", (txid,))
        return True


def enqueue_consumers(conn, txid, classified):
    for consumer, accepts in (('native-chats-v1', native_chat), ('native-social-v1', native_social),
                             ('output-evidence-v1', output_evidence)):
        if accepts(classified):
            conn.execute("""INSERT INTO protocol_indexer.consumer_jobs (consumer, transaction_id)
                VALUES (%s, %s) ON CONFLICT DO NOTHING""", (consumer, txid))


def write_revision(conn, txid, body, block, old, *, quiet=False, historically_accepted=False):
    """Shared live/archive persistence; caller owns the transaction and pending lock."""
    revision = old["revision"] + 1 if old else 1
    ever_accepted = bool(block is not None or historically_accepted or (old and old["ever_accepted"]))
    if block is not None:
        kind = "updated" if old and old["accepting_block"] == block else "accepted"
    else:
        kind = "revoked" if old and old["accepting_block"] is not None else "observed"
    payload = bytes.fromhex(body["payload"][2:])
    classified = route(payload)
    config = conn.execute("SELECT * FROM protocol_indexer.config").fetchone()
    notify = bool(not quiet and kind == "accepted" and not (old and old["ever_accepted"])
                  and body["block_time"] is not None and body["block_time"] >= config["activated_at_ms"])
    conn.execute("""
        INSERT INTO protocol_indexer.canonical
            (transaction_id, revision, family, source_transaction, accepting_block, ever_accepted)
        VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (transaction_id) DO UPDATE
            SET revision = EXCLUDED.revision, source_transaction = EXCLUDED.source_transaction,
                accepting_block = EXCLUDED.accepting_block, ever_accepted = EXCLUDED.ever_accepted,
                family = EXCLUDED.family
    """, (txid, revision, classified.family.value if classified else None, Jsonb(body), block, ever_accepted))
    event = conn.execute("""
        INSERT INTO protocol_indexer.events
            (transaction_id, revision, family, kind, source_transaction, accepting_block, notify_allowed)
        VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING event_id
    """, (txid, revision, classified.family.value if classified else None, kind, Jsonb(body), block, notify)).fetchone()
    if classified:
        conn.execute("INSERT INTO protocol_indexer.delivery_pending VALUES (%s, %s, %s, %s)",
                     ("scan-v1:" + classified.family.value, event["event_id"], txid, revision))
    enqueue_consumers(conn, txid, classified)
    return revision


def discard_unrelated(conn, limit=5000):
    """Bulk-ack early acceptance wakeups once their bodies are known unrelated."""
    if not 1 <= limit <= 100000:
        raise ValueError("cleanup batch size must be 1..100000")
    with conn.transaction():
        # Keep the locked batch materialized and delete its exact heap tuples.
        # An IN semi-join can scan the entire pending queue a second time even
        # for a small batch. Row locks keep these ctids stable in this statement.
        result = conn.execute(_DISCARD_UNRELATED_SQL, (limit,))
        return result.rowcount


def project(conn, family, row, mode):
    """Common scan/backfill decoder. Revision guards reject stale replay writes."""
    classified = route(bytes.fromhex(row["source_transaction"]["payload"][2:]))
    if classified is None or classified.family != family:
        return False
    conn.execute("""
        INSERT INTO protocol_indexer.records
            (family, transaction_id, revision, root, version, action, tail, source_transaction, accepting_block, mode)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (family, transaction_id) DO UPDATE
            SET revision = EXCLUDED.revision, root = EXCLUDED.root, version = EXCLUDED.version,
                action = EXCLUDED.action, tail = EXCLUDED.tail, source_transaction = EXCLUDED.source_transaction,
                accepting_block = EXCLUDED.accepting_block, mode = EXCLUDED.mode
        WHERE protocol_indexer.records.revision < EXCLUDED.revision
    """, (family.value, row["transaction_id"], row["revision"], classified.root, classified.version,
          classified.action, classified.tail, Jsonb(row["source_transaction"]), row["accepting_block"], mode))
    return True


class ScanAdapter:
    def __init__(self, family: Family):
        self.family = Family(family)
        self.consumer = "scan-v1:" + self.family.value

    def run_one(self, conn):
        with conn.transaction():
            event = conn.execute("""
                SELECT e.* FROM protocol_indexer.delivery_pending p
                JOIN protocol_indexer.events e USING (event_id)
                WHERE p.consumer = %s
                  AND NOT EXISTS (
                      SELECT 1 FROM protocol_indexer.delivery_pending earlier
                      WHERE earlier.consumer = p.consumer
                        AND earlier.transaction_id = p.transaction_id AND earlier.revision < p.revision)
                ORDER BY p.event_id LIMIT 1 FOR UPDATE OF p SKIP LOCKED
            """, (self.consumer,)).fetchone()
            if event is None:
                return None
            project(conn, self.family, event, "scan")
            conn.execute("INSERT INTO protocol_indexer.deliveries VALUES (%s, %s)", (self.consumer, event["event_id"]))
            conn.execute("DELETE FROM protocol_indexer.delivery_pending WHERE consumer = %s AND event_id = %s",
                         (self.consumer, event["event_id"]))
            return event


class BackfillAdapter:
    def __init__(self, family: Family):
        self.family = Family(family)

    def run_page(self, conn, after=b"", limit=500):
        if not 1 <= limit <= 2000:
            raise ValueError("backfill page size must be 1..2000")
        with conn.transaction():
            rows = conn.execute("""
                SELECT * FROM protocol_indexer.canonical WHERE family = %s AND transaction_id > %s
                ORDER BY transaction_id LIMIT %s
            """, (self.family.value, after, limit)).fetchall()
            for row in rows:
                project(conn, self.family, row, "backfill")
                enqueue_consumers(conn, row["transaction_id"], route(bytes.fromhex(row["source_transaction"]["payload"][2:])))
            # This cursor bounds an inventory, not live delivery. New/later
            # commits below it are covered by ScanAdapter, with no MAX(id) gap.
            return rows[-1]["transaction_id"] if rows else None


def _retain_funding(conn, ids):
    """Fold a bounded, locked raw batch into the unspent funding inventory.

    Only a live accepted spender old enough to prune can retire an output.
    Seed both ends first: a child may expire before its parent (block order,
    pending activity, or SKIP LOCKED). An empty inventory is a tombstone
    until that parent's raw row is removed, preventing accidental reseeding.
    """
    # Lock current live acceptances through removal. A concurrent VCP
    # removal that wins the lock must not be counted as a confirmed spend.
    conn.execute("""SELECT transaction_id FROM public.transactions_acceptances
        WHERE transaction_id=ANY(%s) ORDER BY transaction_id FOR SHARE""", (ids,))
    conn.execute("""WITH affected AS (
        SELECT unnest(%s::bytea[]) AS id
        UNION
        SELECT i.previous_outpoint_hash
        FROM public.transactions t
        JOIN public.transactions_acceptances a USING (transaction_id)
        CROSS JOIN LATERAL unnest(t.inputs) i
        WHERE t.transaction_id=ANY(%s) AND NOT a.is_archive_seed AND a.block_hash IS NOT NULL
    )
    INSERT INTO protocol_indexer.chat_funding (transaction_id, body, remaining)
    SELECT t.transaction_id, t, ARRAY(SELECT o.index FROM unnest(t.outputs) o)
    FROM affected k JOIN public.transactions t ON t.transaction_id=k.id
    JOIN public.transactions_acceptances a ON a.transaction_id=k.id
    WHERE NOT a.is_archive_seed AND a.block_hash IS NOT NULL
      AND cardinality(t.inputs)>0 AND cardinality(t.outputs)>0
    ON CONFLICT (transaction_id) DO NOTHING""", (ids, ids))
    # Spend against earlier batches as well. The pruner advisory lock
    # serializes this with all inventory changes. Never count one index twice.
    conn.execute("""WITH spent AS (
        SELECT i.previous_outpoint_hash AS parent, array_agg(DISTINCT i.previous_outpoint_index)
            FILTER (WHERE i.previous_outpoint_index IS NOT NULL) AS indices
        FROM public.transactions t
        JOIN public.transactions_acceptances a USING (transaction_id)
        CROSS JOIN LATERAL unnest(t.inputs) i
        WHERE t.transaction_id=ANY(%s) AND NOT a.is_archive_seed AND a.block_hash IS NOT NULL
        GROUP BY i.previous_outpoint_hash
    )
    UPDATE protocol_indexer.chat_funding f
    SET remaining=ARRAY(SELECT n FROM unnest(f.remaining) n WHERE NOT n=ANY(s.indices))
    FROM spent s WHERE f.transaction_id=s.parent AND f.remaining && s.indices""", (ids,))


def prune_source(conn, before_ms, limit=10000):
    """Retain canonical protocol bodies while pruning raw chain working tables.

    Simply's own pruner must remain disabled. Protocol acceptance rows remain
    present so a later VCP deletion still emits a revocation even after the raw
    body has expired. Never remove a body waiting for durable capture.
    """
    if not 1 <= limit <= 100000:
        raise ValueError("prune batch size must be 1..100000")
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(736124, 2)")
        # The unique-id scalar lookup preserves absent/handled eligibility
        # without materializing the entire sparse unhandled partial index.
        ids = [r["transaction_id"] for r in conn.execute("""
            SELECT t.transaction_id FROM public.transactions t
            WHERE t.block_time < %s
              AND NOT EXISTS (SELECT 1 FROM protocol_indexer.pending p WHERE p.transaction_id = t.transaction_id)
              AND NOT EXISTS (SELECT 1 FROM protocol_indexer.activity_pending p WHERE p.transaction_id = t.transaction_id)
              AND NOT COALESCE((SELECT NOT s.handled FROM protocol_indexer.activity_transactions s
                                WHERE s.transaction_id = t.transaction_id), false)
              AND (NOT protocol_indexer.is_candidate(t.payload)
                   OR EXISTS (SELECT 1 FROM protocol_indexer.canonical c WHERE c.transaction_id = t.transaction_id))
              AND NOT EXISTS (SELECT 1 FROM protocol_indexer.chat_funding_pins p
                              WHERE p.transaction_id=t.transaction_id)
            ORDER BY t.block_time LIMIT %s FOR UPDATE OF t SKIP LOCKED
        """, (before_ms, limit)).fetchall()]
        if ids:
            _retain_funding(conn, ids)
            # Only this connection's retention DELETE is quiet. Real VCP
            # removals on independent collector connections still wake activity.
            previous = conn.execute("SELECT current_setting('protocol_indexer.activity_pruning',true) AS value").fetchone()["value"]
            conn.execute("SELECT set_config('protocol_indexer.activity_pruning','true',true)")
            conn.execute("""DELETE FROM public.transactions_acceptances a
                WHERE transaction_id = ANY(%s)
                  AND NOT EXISTS (SELECT 1 FROM protocol_indexer.canonical c
                                  WHERE c.transaction_id = a.transaction_id)""", (ids,))
            conn.execute("DELETE FROM public.transactions WHERE transaction_id = ANY(%s)", (ids,))
            conn.execute("SELECT set_config('protocol_indexer.activity_pruning',%s,true)", (previous or "",))
        # The spender's own raw row may expire. Its canonical input0 pins
        # the saved parent through retries, including the dead-letter queue.
        # Run on empty batches too so the last acknowledgement releases it.
        conn.execute("""DELETE FROM protocol_indexer.chat_funding f
            WHERE cardinality(f.remaining)=0
              AND NOT EXISTS (SELECT 1 FROM public.transactions t WHERE t.transaction_id=f.transaction_id)
              AND NOT EXISTS (SELECT 1 FROM protocol_indexer.chat_funding_pins p
                              WHERE p.transaction_id=f.transaction_id)""")
        return len(ids)
