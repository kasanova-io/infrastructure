#!/usr/bin/env python3
"""Run the private journal-to-Chats connector using existing history HTTP tools."""

import argparse
from contextlib import closing, contextmanager
import gzip
import importlib.util
import json
import multiprocessing
import os
from pathlib import Path
import signal
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import zlib

from psycopg.types.json import Jsonb

from protocol_indexer.archive import HEX64, bind_output_evidence, bind_sender_evidence, checked_receipt, input0_evidence, integer, verify_transaction_evidence
from protocol_indexer.chats import ChatsConsumer, EvidencePending, NativeTransport, SourceProofRequired, native_transaction
from protocol_indexer.cli import check_source
from protocol_indexer.evidence import ReproducedRejection
from protocol_indexer.journal import connect

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("connector_history", HERE.parent / "social-indexer-history/history.py")
history = importlib.util.module_from_spec(spec)
spec.loader.exec_module(history)


@contextmanager
def defer_busy_inventory():
    try:
        yield
    except (history.PacingProfileError, sqlite3.OperationalError) as exc:
        cause = exc.__cause__ if isinstance(exc, history.PacingProfileError) else exc
        if isinstance(cause, sqlite3.OperationalError):
            code = getattr(cause, "sqlite_errorcode", 0)
            if (code & 0xff) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise EvidencePending("archive_inventory_busy") from exc
        raise


def open_worker_resolver(resolver_type, args, stopped):
    archive = args.archive.rstrip("/")
    while True:
        try:
            with defer_busy_inventory():
                return resolver_type(args.cache, archive, archive, args.network,
                                     history_cache=args.history_cache, shared_rate_root=args.shared_rate_root)
        except EvidencePending:
            print(json.dumps({"status": "archive_inventory_pending"}), flush=True)
            if args.once:
                raise SystemExit(2)
            if stopped.wait(5):
                return None


class Resolver(history.History):
    scope = "shared-chat-delivery-evidence-v1"

    def __init__(self, root, source, archive, network, *, history_cache=None, shared_rate_root=None):
        self.archive_network_pending = False
        self.history_cache = Path(history_cache) if history_cache else None
        if self.history_cache is not None:
            # Check the optional source before opening or changing our own cache.
            with closing(self.checked_history_db(self.history_cache, archive.rstrip('/'), network)):
                pass
        super().__init__(root, source, archive, network, shared_rate_root=shared_rate_root)

    @staticmethod
    def checked_history_db(folder, archive, network):
        file = folder / 'inventory.sqlite'
        if not folder.is_dir() or folder.is_symlink() or not file.is_file() or file.is_symlink():
            raise ValueError('shared history cache must be an existing ordinary inventory')
        db = sqlite3.connect(file.absolute().as_uri() + '?mode=ro', uri=True, timeout=10)
        try:
            row = db.execute('SELECT value FROM config WHERE id=1').fetchone()
            if row is None:
                raise ValueError('shared history cache profile missing')
            profile = json.loads(row[0])
            scope = db.execute('SELECT value FROM config WHERE id=3').fetchone()
            if (not isinstance(profile, dict) or profile.get('archive') != archive or profile.get('network') != network
                    or scope != ('six-protocol-archive-evidence-v1',)):
                raise ValueError('shared history cache archive/network/scope mismatch')
            return db
        except BaseException:
            db.close()
            raise

    @defer_busy_inventory()
    def history_value(self, directory, key):
        folder = getattr(self, 'history_cache', None)
        if folder is None:
            return None
        if directory not in {'blocks', 'verified'} or not isinstance(key, str) or not HEX64.fullmatch(key):
            raise ValueError('invalid shared history cache lookup')
        # Recheck the profile and status on every miss; a changed inventory cannot
        # become an alternative authority. Neither its rows nor files are changed.
        with closing(self.checked_history_db(folder, self.archive, self.network)) as db:
            if directory == 'verified' and db.execute(
                    'SELECT status FROM records WHERE txid=?', (key,)).fetchone() != ('verified',):
                return None
        file = folder / directory / (key + '.json.gz')
        if not file.is_file() or file.is_symlink() or file.parent.is_symlink():
            return None
        try:
            with gzip.open(file, 'rb') as stream:
                raw = stream.read(8 * 1024**2 + 1)
            if len(raw) > 8 * 1024**2:
                return None
            return json.loads(raw)
        except (FileNotFoundError, EOFError, gzip.BadGzipFile, zlib.error, ValueError, RecursionError):
            return None

    @defer_busy_inventory()
    def request(self, url, *, data=None):
        try:
            if data is None:
                return super().request(url)
            return super().request(url, data=data)
        except urllib.error.HTTPError as exc:
            if (data is None and exc.code == 404 and
                    (url.startswith(self.archive + '/transactions/') or url.startswith(self.archive + '/blocks/'))):
                raise SourceProofRequired('archive_body_missing') from exc
            raise
        except RuntimeError as exc:
            # Existing HTTP helper's terminal transient failure is per job.
            # Keep capacity, storage and unrelated programmer failures visible.
            if str(exc) != "request retries exhausted":
                raise
            raise SourceProofRequired("archive_request_exhausted") from exc

    def save(self, path, value):
        self.guard_capacity()
        try:
            history.atomic_json(path, value)
        except OSError as exc:
            raise RuntimeError('archive cache storage failure') from exc

    def quarantine(self, path, txid):
        self.guard_capacity()
        try:
            path.rename(self.root / "quarantine" / (txid + "-cached-" + str(time.time_ns()) + ".json.gz"))
        except FileNotFoundError:
            # Another consumer sharing this cache already quarantined the file.
            pass
        except OSError as exc:
            raise RuntimeError('archive cache quarantine storage failure') from exc

    def refresh_network(self):
        from protocol_indexer.archive import check_network
        self.network_info = self.request(self.archive + "/info/network")
        check_network(self.network, self.network_info)

    def collect_body(self, txid, *, use_cache=True):
        try:
            return self._collect_body(txid, use_cache=use_cache)
        except (OSError, EOFError, ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
            raise EvidencePending("archive_evidence_shape_or_lag") from exc

    def _collect_body(self, txid, *, use_cache=True):
        verified = self.root / "verified" / (txid + ".json.gz")
        if use_cache and verified.exists():
            try:
                # This file is an immutable body receipt. Funding-input
                # enrichment is separately checked by the private consumer.
                return checked_receipt(history.load(verified), txid, self.network, with_input=False)
            except (OSError, EOFError, ValueError, TypeError, KeyError, IndexError, AttributeError):
                self.quarantine(verified, txid)
        if use_cache:
            value = self.history_value('verified', txid)
            if value is not None:
                try:
                    if value.get('archive') != self.archive or value.get('notify_allowed') is not False:
                        raise ValueError('shared history receipt source mismatch')
                    return checked_receipt(value, txid, self.network, with_input=False)
                except (ValueError, TypeError, KeyError, IndexError, AttributeError):
                    pass
        # Do not cache a lagging detail or incomplete containing block. Only a
        # fully checked immutable transaction receipt is reusable on retries.
        self.guard_capacity()
        detail = self.request(self.archive + "/transactions/" + txid + "?resolve_previous_outpoints=light")
        accepted = detail.get("accepting_block_hash")
        hashes = detail.get("block_hash") or []
        if (not isinstance(accepted, str) or not HEX64.fullmatch(accepted)
            or not isinstance(hashes, list) or not hashes
            or any(not isinstance(h, str) or not HEX64.fullmatch(h) for h in hashes)):
            raise EvidencePending("archive_acceptance_lag")
        header = self.verified_header(accepted)
        containing = min(hashes)
        block = self.request(self.archive + "/blocks/" + containing + "?includeTransactions=true")
        receipt = verify_transaction_evidence(txid, self.network, self.network_info, detail, header, block,
                                              require_protocol=False, require_accepted=False)
        if use_cache:
            self.save(verified, receipt)
        return receipt

    def verified_header(self, block):
        if not isinstance(block, str) or not HEX64.fullmatch(block):
            raise EvidencePending("invalid_header_id")

        def checked(value):
            if value.get("verboseData", {}).get("hash") != block:
                raise ValueError("archive header mismatch")
            integer(value.get("header", {}).get("daaScore"))
            integer(value.get("header", {}).get("timestamp"))
            return value

        saved = self.root / "blocks" / (block + ".json.gz")
        if saved.exists():
            try:
                return checked(history.load(saved))
            except (OSError, EOFError, ValueError, TypeError, KeyError, AttributeError):
                self.quarantine(saved, block)
        shared = self.history_value('blocks', block)
        if shared is not None:
            try:
                return checked(shared)
            except (ValueError, TypeError, KeyError, AttributeError):
                pass
        self.guard_capacity()
        try:
            value = checked(self.request(self.archive + "/blocks/" + block + "?includeTransactions=false"))
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise EvidencePending("archive_header_lag") from exc
        self.save(saved, value)
        return value

    def resolve(self, conn, row):
        if self.archive_network_pending:
            # Native source-reference validation has its own exact configured
            # network authority. Never reuse an expired archive network claim.
            raise SourceProofRequired('archive_network_pending')
        if not row["ever_accepted"]:
            raise EvidencePending("not_yet_accepted")
        saved = conn.execute("SELECT receipt FROM protocol_indexer.evidence WHERE transaction_id=%s",
                             (row["transaction_id"],)).fetchone()
        try:
            receipt = None
            if saved:
                try:
                    receipt = checked_receipt(saved["receipt"], row["transaction_id"].hex(), self.network)
                except (ValueError, TypeError, KeyError, IndexError, AttributeError):
                    self.save(self.root / "quarantine" / (row["transaction_id"].hex() + "-db-" + str(time.time_ns()) + ".json.gz"), saved["receipt"])
            if receipt is None:
                receipt = self.collect_body(row["transaction_id"].hex())
            if "input0" not in receipt:
                first = min(receipt["archive_transaction"]["inputs"], key=lambda v: v["index"])
                previous = self.collect_body(first["previous_outpoint_hash"])
                receipt["input0"] = input0_evidence(receipt, previous)
            block = row["accepting_block"]
            header = self.verified_header(block.hex()) if block is not None else None
            # The canonical journal, never an archive accepted flag, decides
            # the latest acceptance/revocation delivered to native storage.
            transaction = native_transaction(row, receipt, header)
        except (OSError, EOFError, ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
            raise EvidencePending("archive_evidence_unavailable_or_conflicting") from exc
        # SQL/storage failures remain operational failures; never disguise them
        # as a bad public transaction or silently acknowledge the source job.
        self.store_receipt(conn, row, receipt)
        return transaction

    def resolve_outputs(self, conn, row, rejected_fingerprint=None):
        self._resolve_public(conn, row, False, rejected_fingerprint)

    def resolve_sender(self, conn, row, rejected_fingerprint=None):
        # Preserve the checked current transaction even when its old funding
        # body has been pruned. The native public-room verifier can independently
        # validate its canonical author signature; this never invents input0 or
        # acknowledges an incomplete parent proof. JSONB merging preserves any
        # existing funding proof, including malformed proofs that need repair.
        # Existing/rejected proofs keep their original refresh fingerprint and
        # CAS path; priming them would change that fingerprint before repair.
        exists = conn.execute(
            'SELECT 1 FROM protocol_indexer.evidence WHERE transaction_id=%s',
            (row['transaction_id'],),
        ).fetchone()
        if exists is None:
            self._resolve_public(conn, row, False, rejected_fingerprint)
        self._resolve_public(conn, row, True, rejected_fingerprint)

    def _resolve_public(self, conn, row, with_input, rejected_fingerprint):
        saved = conn.execute("""SELECT receipt,encode(sha256(convert_to(receipt::text,'UTF8')),'hex') AS fingerprint
            FROM protocol_indexer.evidence WHERE transaction_id=%s""", (row['transaction_id'],)).fetchone()
        if rejected_fingerprint is not None and (not isinstance(rejected_fingerprint, str) or not HEX64.fullmatch(rejected_fingerprint)):
            raise ValueError('invalid rejected proof fingerprint')
        refresh = bool(saved and rejected_fingerprint is not None and saved['fingerprint'] == rejected_fingerprint)
        bind = bind_sender_evidence if with_input else bind_output_evidence
        txid = row['transaction_id'].hex()
        try:
            receipt = None
            if saved:
                if refresh:
                    # Keep adverse evidence once per rejected SQL receipt. Bypass
                    # both immutable body files on this refresh, without racing
                    # any newer cache writer.
                    adverse = self.root / 'quarantine' / (txid + '-native-rejected-' + rejected_fingerprint + '.json.gz')
                    if not adverse.exists():
                        self.save(adverse, saved['receipt'])
                else:
                    try:
                        receipt = checked_receipt(saved['receipt'], txid, self.network,
                                                  with_input=with_input, require_input_address=False)
                    except (ValueError, TypeError, KeyError, IndexError, AttributeError):
                        if rejected_fingerprint is not None:
                            # A newer receipt won after native's rejection.
                            # Never replace it on the authority of an old hash.
                            raise EvidencePending('newer_archive_proof_pending')
                        self.save(self.root / 'quarantine' / (txid + '-db-' + str(time.time_ns()) + '.json.gz'), saved['receipt'])
            if receipt is None:
                receipt = self.collect_body(txid, use_cache=not refresh)
            if with_input and 'input0' not in receipt:
                if saved and rejected_fingerprint is not None and not refresh:
                    raise EvidencePending('newer_archive_proof_pending')
                # The authoritative outpoint chooses the previous-body fetch,
                # never an untrusted rejected receipt's metadata.
                first = min(row['source_transaction']['inputs'], key=lambda i: integer(i['index']))
                previous_id = first['previous_outpoint_hash']
                if not isinstance(previous_id, str) or not previous_id.startswith('\\x') or not HEX64.fullmatch(previous_id[2:]):
                    raise ValueError('invalid canonical previous outpoint')
                previous = self.collect_body(previous_id[2:], use_cache=not refresh)
                receipt['input0'] = input0_evidence(receipt, previous, require_address=False)
            bind(row, receipt)
        except (OSError, EOFError, ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
            raise EvidencePending('archive_public_evidence_unavailable_or_conflicting') from exc
        if refresh:
            stored = conn.execute("""INSERT INTO protocol_indexer.evidence (transaction_id,receipt) VALUES (%s,%s)
                ON CONFLICT (transaction_id) DO UPDATE SET receipt = CASE
                  WHEN jsonb_typeof(protocol_indexer.evidence.receipt)='object'
                  THEN protocol_indexer.evidence.receipt || EXCLUDED.receipt ELSE EXCLUDED.receipt END
                WHERE encode(sha256(convert_to(protocol_indexer.evidence.receipt::text,'UTF8')),'hex')=%s
                RETURNING receipt,encode(sha256(convert_to(receipt::text,'UTF8')),'hex') AS fingerprint""",
                (row['transaction_id'], Jsonb(receipt), rejected_fingerprint)).fetchone()
            if stored is not None and stored['fingerprint'] == rejected_fingerprint:
                # The archive reproduced the rejected proof byte for byte. Waking
                # native would only reject it again and restart this refresh.
                raise ReproducedRejection('archive_reproduced_rejected_proof')
            if stored is None:
                # A second writer published while HTTP was running. SQL CAS
                # preserves that proof; only acknowledge if usable for this job.
                latest = conn.execute('SELECT receipt FROM protocol_indexer.evidence WHERE transaction_id=%s',
                                      (row['transaction_id'],)).fetchone()
                try:
                    if latest is None:
                        raise ValueError('newer proof missing')
                    receipt = checked_receipt(latest['receipt'], txid, self.network,
                                              with_input=with_input, require_input_address=False)
                    bind(row, receipt)
                except (ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
                    raise EvidencePending('newer_archive_proof_pending') from exc
        elif rejected_fingerprint is None or saved is None:
            self.store_receipt(conn, row, receipt)
        # With a different SQL fingerprint, reuse the newer checked proof
        # without rewriting it. Native SDK remains the authorization authority.

    @staticmethod
    def store_receipt(conn, row, receipt):
        conn.execute("""INSERT INTO protocol_indexer.evidence (transaction_id,receipt) VALUES (%s,%s)
            ON CONFLICT (transaction_id) DO UPDATE SET receipt = CASE
              WHEN jsonb_typeof(protocol_indexer.evidence.receipt)='object'
              THEN protocol_indexer.evidence.receipt || EXCLUDED.receipt ELSE EXCLUDED.receipt END""",
            (row["transaction_id"], Jsonb(receipt)))


class BoundedResolver(Resolver):
    # Reuse the importer policy. A slow archive or shared cooldown must yield
    # its durable job instead of monopolizing a live delivery worker.
    request_max_wait = 2
    request_options = {'attempts': 1, 'timeout': 10, 'max_wait': 2, 'rate_all_hosts': True, 'max_bytes': 8 * 1024**2}
    request_deadline_seconds = 12

    def refresh_network(self):
        try:
            return super().refresh_network()
        except SourceProofRequired as exc:
            raise EvidencePending('archive_network_deferred') from exc
        except (history._chats.RatePending, BlockingIOError, TimeoutError) as exc:
            # A shared cooldown/busy rate bucket is outstanding work. Do not
            # confuse it with a network mismatch or a cache/storage failure.
            raise EvidencePending('archive_network_deferred') from exc

    def request(self, url, *, data=None):
        # Socket timeouts do not bound a slow stream or a redirect chain. This
        # standalone POSIX worker owns its alarm; expiry unwinds the whole read.
        if threading.current_thread() is not threading.main_thread() or signal.getitimer(signal.ITIMER_REAL) != (0.0, 0.0):
            raise RuntimeError('archive worker requires an exclusive request deadline')
        previous = signal.getsignal(signal.SIGALRM)
        def expired(*_): raise TimeoutError('archive request deadline')
        signal.signal(signal.SIGALRM, expired)
        try:
            signal.setitimer(signal.ITIMER_REAL, self.request_deadline_seconds)
            try:
                if data is None:
                    return super().request(url)
                return super().request(url, data=data)
            except (history._chats.RatePending, BlockingIOError, TimeoutError) as exc:
                raise SourceProofRequired('archive_request_deferred') from exc
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous)


class StopEvent:
    """Signal handlers only set a local flag, never acquire an Event's lock."""
    def __init__(self, shared):
        self.shared = shared
        self.requested = False

    def request(self, *_):
        self.requested = True

    def is_set(self):
        return self.requested or self.shared.is_set()

    def wait(self, timeout):
        return self.is_set() or self.shared.wait(timeout)

    def set(self):
        self.shared.set()


def consume(args, dsn, secret, stopped, resolver):
    transport = NativeTransport(args.endpoint, secret)
    with connect(dsn) as conn:
        consumer = ChatsConsumer(args.network, resolver.resolve, transport)
        checked = None
        archive_checked = None
        archive_interval = 60
        while not stopped.is_set():
            if checked is None or time.monotonic() - checked >= 60:
                check_source(conn, args.metrics_url, args.network, args.source_binding)
                checked = time.monotonic()
            if archive_checked is None or time.monotonic() - archive_checked >= archive_interval:
                try:
                    resolver.refresh_network()
                except EvidencePending:
                    resolver.archive_network_pending = True
                    archive_interval = 5
                    print(json.dumps({"consumer": "native-chats-v1", "status": "archive_network_pending"}), flush=True)
                else:
                    resolver.archive_network_pending = False
                    archive_interval = 60
                archive_checked = time.monotonic()
            if stopped.is_set():
                break
            result = consumer.run_one(conn)
            if result:
                print(json.dumps({"consumer": "native-chats-v1", "status": result}), flush=True)
            if args.once:
                break
            if result is None:
                stopped.wait(0.25)


def pooled_worker(args, dsn, secret, stopped):
    # Every process owns its SQL connection, SQLite handle and deadline alarm.
    # Immutable receipts and the file-locked provider rate bucket stay shared.
    signal.signal(signal.SIGTERM, stopped.request)
    signal.signal(signal.SIGINT, stopped.request)
    resolver = open_worker_resolver(BoundedResolver, args, stopped)
    if resolver is not None:
        try:
            consume(args, dsn, secret, stopped, resolver)
        finally:
            resolver.db.close()


def supervise(children, stopped):
    failed = False
    try:
        while not stopped.is_set():
            if any(child.exitcode is not None for child in children):
                failed = True
                break
            stopped.wait(0.25)
    finally:
        stopped.set()
        deadline = time.monotonic() + 35
        for child in children:
            child.join(max(0, deadline - time.monotonic()))
        for child in children:
            if child.is_alive():
                child.kill()
                child.join()
        failed = failed or any(child.exitcode != 0 for child in children)
    if failed:
        raise RuntimeError('Chats delivery worker exited')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--network", required=True)
    parser.add_argument("--archive", required=True)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--history-cache", type=Path,
                        default=os.environ.get('PROTOCOL_HISTORY_CACHE_DIRECTORY') or None)
    parser.add_argument("--shared-rate-root", type=Path,
                        default=os.environ.get('PROTOCOL_SHARED_RATE_DIRECTORY') or None)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--metrics-url", default=os.environ.get("SIMPLY_METRICS_URL", "http://indexer:8501/api/metrics"))
    parser.add_argument("--source-binding", default=os.environ.get("PROTOCOL_SOURCE_BINDING_FILE", "/run/protocol-indexer/source-binding.json"))
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--workers", type=int, choices=range(1, 5), default=1)
    args = parser.parse_args()
    if args.once and args.workers != 1:
        parser.error('--once requires one worker')
    parsed = urllib.parse.urlsplit(args.archive)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        parser.error("explicit HTTPS archive origin required")
    dsn, secret = os.environ.get("PROTOCOL_DATABASE_URL"), os.environ.get("KASANOVA_SHARED_INGEST_TOKEN", "")
    if not dsn:
        parser.error("PROTOCOL_DATABASE_URL required")
    os.umask(0o077)
    # Validate endpoint and secret before creating children or opening SQL.
    NativeTransport(args.endpoint, secret)
    context = multiprocessing.get_context('fork') if args.workers > 1 else None
    stopped = StopEvent(context.Event() if context is not None else threading.Event())
    signal.signal(signal.SIGINT, stopped.request)
    signal.signal(signal.SIGTERM, stopped.request)
    resolver = open_worker_resolver(BoundedResolver, args, stopped)
    if resolver is None:
        return
    try:
        # Reuse the collector's exclusive phase lock, immutable source binding,
        # cross-process rate buckets and capacity guard, rather than another scanner.
        import fcntl
        with (args.cache / "connector.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if context is None:
                consume(args, dsn, secret, stopped, resolver)
            else:
                # No open database connection crosses fork. The initialized
                # inventory/profile remains the same and retains old receipts.
                resolver.db.close()
                resolver = None
                children = []
                try:
                    for _ in range(args.workers):
                        child = context.Process(target=pooled_worker, args=(args, dsn, secret, stopped))
                        child.start()
                        children.append(child)
                finally:
                    if len(children) != args.workers:
                        stopped.set()
                    supervise(children, stopped)
    finally:
        if resolver is not None:
            resolver.db.close()


if __name__ == "__main__":
    main()
