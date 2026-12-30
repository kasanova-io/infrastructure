# Shared protocol ingestion

The unified service keeps the existing indexer origins selected by Ren:

| Environment | Canonical origin | Existing route owner |
| --- | --- | --- |
| DEV | `https://dev-indexer.kasanova.io` | [DEV Chats Caddy block](../kasia-indexer-dev/Caddyfile) |
| PROD | `https://indexer.kasanova.io` | [PROD Chats Caddy block](../kasia-indexer-prod/Caddyfile) |

These origins already serve the Chats API. Shared-service cutover must extend
that existing entry point, preserve its routes and maintenance exclusions, and
point Social's existing vendor configuration to the compatible shared API.
Do not create a second Caddy site for the same host or switch public traffic
before history/API compatibility and full protocol acceptance are verified.
The private candidate below remains separate until that cutover.

This candidate extends the Simply Kaspa ingestion approach already used by Social.
One configured Kaspa node feeds one Simply/PostgreSQL collector per network. Six
adapter families share the collector's durable journal, rather than opening a
chain scanner for every wallet application.

```mermaid
flowchart LR
    Node[Configured Kaspa node] --> Simply[Simply Kaspa Indexer]
    Simply --> Raw[Raw transactions and acceptance changes]
    Raw --> Journal[Durable protocol journal]
    Journal --> Scan[Live adapters]
    Journal --> Backfill[Backfill adapters]
    Scan --> Inbox[Protocol ingestion records]
    Backfill --> Inbox
    Inbox --> Consumers[Existing Chats and Social consumers]
```

The earlier private DEV producer used the reviewed 22-input `1594b0d86405`
snapshot (adapter `40748e8`) and replayed all six families. That collector and
adapter are now stopped while the adopted retained copy catches up through the
same Simply collector image, using its normal saved checkpoint. The current
27-input `c504f25c287a` producer images have been built from feature revision
`2d83a3c`; the adapter now runs against a fresh binding to the healthy retained
source. The connector and native consumers remain stopped. The private
collector has demonstrated durable checkpoint and all four pipeline-stage
advancement, while preserving the native Social rows. This is catch-up, not
public readiness. The earlier readiness failure and preflight refusal remain
adverse evidence. No public route or native consumer has switched.

The reviewed Social extension/room upgrade
passed bounded preservation on the existing private journal, retaining old rows,
IDs, timestamps and notification state. All three retained real tips are now
SDK/payment-verified in its current-tip view. The consumer stopped cleanly after
the check. The paired native DM image/connector also processed the three retained
tip jobs against the original native store. A separate copy-only audit verified
durable source/revisions/payload/acceptance, old API rows and the original cursor.
Both earlier verifier failures remain retained; the corrected follow-up passed.
Seven naturally captured Kasia records also passed actual original-store native
delivery and copy-only durability/API checks: two comm, two handshake and three
self-stash. A subsequent real TN10 campaign passed 13 fixtures: KaChat posts,
edits, polls/votes, quotes/unquotes, deletion, a public room, tagged DM and follow-up
comm, plus K-Social reply/vote. The retry reused eleven confirmed transactions
and broadcast only the two messages. A cold-copy check verified all twelve
durable native acknowledgements, thirty exported records, the old payment/cursor
and both new messages' exact ciphertext/acceptance through sender APIs, plus
the DM inbox and exclusive cursor.
All bounded consumers stopped cleanly. These checks do not establish plaintext
decryption, notification delivery or UI acceptance. Public services keep their
existing contracts. Full six-family backfill and history/API reconciliation
precede public cutover.
Raw recognition is separate from SDK signature/payment verification and delivery.

The complete legacy DEV Chats snapshot has also passed shared-runtime API and
restart preservation on a separate writable copy. All 27 partition fingerprints
remain identical, covering 7,615,542 records and 14,183 messages. The exact
registration partition has 71 live keys; historical metrics of 91/94 are
approximate counts and cannot prove a delta. A 60-request client corpus matches
the existing live API and the restarted shared copy. Source-connected replay,
current-source reconciliation, live notification continuity and public cutover
remain pending; the original service and immutable backup stay untouched.

## Retained post protocol recovery

Original retained signing fields do not prove the `k` versus `kchat` prefix.
The existing offline audit can check complete archived RPC bodies against SDK
transaction IDs and those fields. To make that result usable by the feed,
`--recover-retained-roots <material.json>` is an explicit mode of the same native
processor and requires its existing `--shared-source-id` and configured network.
It cannot run together with adoption, offline audit, initialization or upgrade.

Material has schema `kasanova-retained-root-evidence-v1`, the configured
`network` and `source_id`, an existing `retained_import_id`, and a `transactions`
object mapping original lowercase transaction IDs to complete RPC bodies. A
batch contains 1–256 records, capped at 64 MiB. The writer derives the root with
the existing SDK; no caller-supplied root or acceptance claim is accepted.

Recovery stores separate root metadata bound to the retained import, revision,
original time and signing payload. Existing source/subject fences protect the
whole atomic batch. No canonical receipt, native row, queue or notification is
changed. Current eligibility and proof binding are checked by every read; a
revocation, canonical arrival or changed signing payload cannot use stale root
metadata. Harmless projection diagnostics do not erase an original payload
proof. Verified KaChat roots leave the old K-only contract even if the import
hint was K. An existing stale proof cannot revert to that hint. Posts without
sufficient material remain explicit unknown on mixed reads.

This source is not evidence that real archived bodies have been recovered or
that the private/public runtime has been upgraded; those acceptance steps stay
in the task handoff.

## Social feed compatibility

The two Social API services in `compose.social.yaml` share the same bound
journal, native projection and read-only database role; neither scans the chain.
`social-api --shared-read-contract legacy-k` retains the existing K-only read
contract, including legacy import membership, without claiming a proven wire
root. `social-api-unified --shared-read-contract unified` includes both roots,
verified tip counts and current poll metadata. Explicit read-contract arguments
require the existing source/network binding. Neither service publishes a port.

Social has one public address: `/social-api` on the indexer origin, configured as
`clients.social_indexer`, and it returns everything. `/social-api/v2` is only an
alias of it, kept with Public's `clients.social_indexer_unified` for installed
apps. Those apps match saved poll votes and private channels against its exact
text, so neither may change or disappear while they are in use. The miniapps host
answers the same way for cached pages. The K-only reader has no public route.
The existing read-only role also needs access to `social_shared_legacy_api`,
`social_shared_api.current_polls`, `social_shared.current_retained_wire_roots`
and SELECT on `social_shared.retained_wire_roots` before activation. The legacy
membership function reads the proof table as the caller; granting only the
current-proof view leaves real legacy reads failing with a permission error.
These are read grants only; the API role must retain no projection write rights.

### Prepared ingress

The DEV and PROD indexer Caddy site blocks route `/social-api/*` to the unified
reader. The block strips that prefix, then the `/v2` alias, and reuses the
existing maintenance matcher after stripping; Chats paths and `/healthz` keep
their existing upstreams.

After the corresponding network's history, source binding, read grants and
actual API contracts pass, include `compose.social-ingress.yaml` with the normal
candidate and Social overlays. It adds the existing proxy network to the two
stateless readers without changing any other service or publishing ports.
`PROTOCOL_INGRESS_NETWORK` must name the deployment's existing Caddy network.
The explicit aliases must match that site's upstreams:

| Site | `PROTOCOL_SOCIAL_LEGACY_ALIAS` | `PROTOCOL_SOCIAL_UNIFIED_ALIAS` |
| --- | --- | --- |
| DEV | `protocol_social_legacy_dev` | `protocol_social_unified_dev` |
| PROD | `protocol_social_legacy_prod` | `protocol_social_unified_prod` |

Activate only the ready reader services with `--no-deps`; verify unique aliases
and source-bound reads from the proxy network before routing traffic. Then
verify actual requests through the existing indexer origin before Public's owner
advertises the new client key. Preserve the old client's K-only contract. DEV fixture
acceptance and localhost routing tests do not establish MAINNET readiness.
Public configuration, shared QA leases and coordinated release ownership remain
with their respective owners. After mixed-root projection starts, rollback must
retain a working shared K-only reader and its cached miniapps route. Stop the
affected writer and recover that reader/route before resuming it. Do not restore
the old unfiltered webserver unless its database is proven unmixed or isolated.
Before any mixed-root writes, rollback may restore prior routes and reader
network attachment. Neither path deletes journal/native history or automatically
restarts source consumers.

## Protocol adapters

Each family has a `ScanAdapter` and `BackfillAdapter`, using the same byte parser.

| Family | Wire actions routed to its protocol parser |
| --- | --- |
| KaChat posts | `kchat:1:post`, `reply`, `quote`, `edit`, `delete`, `poll` |
| KaChat messages | `kchat:1:comm`, `dm`, `handshake`, `self_stash`, `gcomm`, `gctl`, `pay`, `payment`, `bcast`; legacy sealed `kchat` envelopes and `ciph_msg:1:bcast` |
| KaChat tips & co | `kchat:1:tip`, `vote`, `follow`, `block`, `broadcast`, `unquote`, `pollvote` |
| Kasia messages | `ciph_msg:1:comm`, `handshake`, `self_stash`, `gcomm`, `gctl`, `pay`, `payment`; legacy sealed envelopes |
| K-Social posts | `k:1:post`, `reply`, `quote` |
| K-Social co | `k:1:vote`, `follow`, `block`, `broadcast` |

`unvote`/`unfollow` are values inside their parent actions. `bcast` is a public
room; `broadcast` is a Social profile. An unknown action/version is retained for
future recovery but does not fall through to a generic Chat notification.
Recognition does not enable new room/group/poll/edit UI or bypass protocol
validation. Historical KaPosts using `k` keep that original wire root.

## Capture, replay and retention

Simply source is pinned to
`7b01229d8960f8f53f909ee0e69fb628053ac8ae` (the already-deployed v2.3.0), schema 23. The CLI checks its private
metrics for source revision and configured network, plus
required input/output/payload fields. It rejects self-send filtering, upstream
pruning, and enabled unused chain-wide tables. Database network binding is
immutable; DEV and PROD use separate databases and configured node endpoints.
Upstream emits a seven-character commit ID; `SOURCE.lock` records the full Git
revision and the tested immutable image behind that short metadata.
Upstream censors its database/RPC URLs. `bind-source.py` verifies the running
collector image, command, project, private network and SQL container, then records
the actual PostgreSQL system identifier and database OID in a read-only binding.
The adapter checks that binding against its real SQL connection before any work.
This prevents another database with the same logical name from passing as the
configured source. The receipt contains no credentials; the adapter receives its SQL credential
through `PROTOCOL_DATABASE_URL` and has no Docker socket. Regenerate the binding and recreate adapter containers after changing
source containers. Do not log unredacted Docker inspection/configuration.

Source triggers queue raw-body and acceptance changes in their originating
transactions. Unknown-body acceptance wakeups are necessary: Simply writes
bodies and acceptances concurrently. The worker bulk-cleans ordinary chain
wakeups once their non-protocol bodies arrive. It retains raw bytes, outputs,
input outpoints/resolved scripts, block metadata and acceptance changes for
protocol transactions. Binary encrypted tails are never coerced into UTF-8.

Scan delivery uses transactional acknowledgements, not `MAX(event_id)`: sequence
numbers can commit out of order. Per-transaction revision guards prevent stale
backfill from resurrecting rejected content. Scan and backfill write the same
ingestion record. Backfill never acknowledges live events or creates pushes.
The activation timestamp suppresses historical notification eligibility; a
transaction's reacceptance never creates a second first-acceptance eligibility.
Downstream consumers must retain eligible events while sender resolution or
signature/payment validation is pending, and re-read the latest canonical
acceptance before emitting a notification.

Use the owned `prune` command for raw working-set retention. It retains protocol
acceptance rows after deleting raw bodies, so later VCP revocation still reaches
the journal. Uncaptured protocol bodies are never pruned. Plain transfers
expire from the raw table without entering the protocol journal.

Before raw deletion the same transaction stores accepted funding bodies and
their outstanding output indexes in `protocol_indexer.chat_funding`. An
accepted spend retires its output at pruning time. A pending native Chats job
holds its input-zero parent through acknowledgement, even after the spender
expires. Native proof prefers raw data, then checks the saved body under the
same size and transaction identity rules. Coinbase parents have no inputs and
remain unsupported by this proof format. This inventory cannot reconstruct
previously lost bodies or reverse spends reorganized after their raw history
expires. Missing evidence still requires an authentic parent from the source
or archive. A skipped job is never recreated by this migration.

For each network, pause retention, run the existing bound `init` command
below, and verify `SELECT` on `protocol_indexer.chat_funding` as the native
reader. Update native Chats and the connector with the matching revision
before resuming the updated pruner. Verify the source cursor and queue ages.
On rollback stop the new pruner first and keep the added schema and data.
The saved body uses Simply 23's `public.transactions` row type. Include it
in migration checks before changing that table. Budget space for unspent
outputs and pending deliveries on each network. Check actual bytes with
`SELECT pg_total_relation_size('protocol_indexer.chat_funding')`.

Simply schema 23 does not preserve the script public key **version** separately.
It preserves the raw script and decoded address. A consumer needing an explicit
version must obtain/retain transaction proof from the node/archive before
claiming verified payment; routing or signed memo text is not payment evidence.

## Local checks

```sh
uv sync --locked
uv run python -m unittest discover -s tests -v
```

The PostgreSQL suite requires `PROTOCOL_TEST_DATABASE_URL` pointing to an empty
disposable database whose name starts with `protocol_test_`. It recreates that
test database's schemas. Without it, only pure routing/source-contract checks
run; skipped database tests are not acceptance evidence.

The copied schema fixture is from the pinned Simply source, under the adjacent
`tests/SIMPLY-LICENSE`. Protocol references are the existing K-Social pin
`917863f49623aa6802e5ad4c0e246581470d93cb` and KaChat indexer
`e2f462171bee80ff26c6fe14ddafe06614f05efa`. No upstream protocol implementation
has been copied into this routing layer.

## Private candidate

`compose.candidate.yaml` has no public ports or API routes and uses an isolated
candidate volume. Supply `PROTOCOL_ENV`, `PROTOCOL_NETWORK`, `KASPA_NODE_URL`,
`PROTOCOL_DB_PASSWORD` and tested immutable `PROTOCOL_CHAIN_IMAGE` and
`PROTOCOL_ADAPTER_IMAGE` in a private environment file. The Simply image must
report the reviewed source pin; a moving tag is not a release identity.

Build the adapter using `Dockerfile`, supplying an approved immutable Python
image through `PYTHON_IMAGE`. Dependencies are hash-locked in `requirements.txt`
and `uv.lock`. The runtime runs as UID 10001.

Start the private `database` and `indexer` services first. Then, from this
candidate's directory on the Docker host, generate its binding:

```sh
python3 bind-source.py --project "protocol_indexer_${PROTOCOL_ENV}" --network "$PROTOCOL_NETWORK"
```

The resulting `source-binding.json` contains no credentials, stays ignored by
Git, and is mounted read-only for `init` and `adapters`. Its parent task directory
must stay private. The source's PostgreSQL role needs permission to read
`pg_control_system()`; the candidate's existing database-owner role has it.

Commands inside the private adapter container:

```sh
python -m protocol_indexer.cli --network "$PROTOCOL_NETWORK" init
python -m protocol_indexer.cli --network "$PROTOCOL_NETWORK" worker
python -m protocol_indexer.cli --network "$PROTOCOL_NETWORK" backfill --family kachat_posts
python -m protocol_indexer.cli --network "$PROTOCOL_NETWORK" prune --retention-hours 24
```

Schedule that same pruner with `compose.retention.yaml` and its `retention`
profile after real native Activity consumption is active. It reuses the tested
adapter image, private source configuration and read-only binding. The reviewed
`retention_loop.py` is mounted read-only; no image rebuild, Docker socket, host
timer or additional scanner is required. `PROTOCOL_RAW_RETENTION_HOURS` defaults
to 24 hours. The loop drains up to `PROTOCOL_RETENTION_MAX_BATCHES` (default 12)
10,000-row batches, then waits `PROTOCOL_RETENTION_INTERVAL_SECONDS` (default 300),
with SQL deadlines and cleanup of its own child on shutdown. Each batch takes about
one millisecond per row and the pruner serializes on one advisory lock, so raise
throughput for a backlog by lowering the interval and raising the batch count, not
by running a second pruner. DEV's values are tracked in `retention.dev.env`
(pass it with `--env-file`); PROD sets neither variable. It never enables Simply
pruning or acknowledges a consumer. Pending capture, unhandled Activity and
canonical acceptance/evidence remain governed by the existing pruner's guards.
Bind actual retained deployments to their existing database/account/network,
start only this service, and verify its first real pruning receipt plus health
and native counts. A source mismatch defers maintenance; it never resets data.

`backfill --after` resumes the raw inventory by transaction ID. Late commits
below that cursor are handled by live delivery. This inventory replay does not
discover external archives; the archival adapter below supplies those receipts
through the same journal. Full historical coverage, remaining consumers and
live acceptance remain required before replacing either public scanner.

### Native Social consumers on the same source

Add `compose.social.yaml` to the existing candidate/Chats/evidence Compose files
and enable its `social` profile. Supply the tested immutable native processor
and reader images as `PROTOCOL_SOCIAL_IMAGE` and `PROTOCOL_SOCIAL_WEB_IMAGE`.
`PROTOCOL_JOURNAL_ID` must be the actual `protocol_indexer.config.journal_id`,
with the same configured `PROTOCOL_NETWORK`. Preserve the existing native
history and its approved read-only database role; set that role's credentials
as `PROTOCOL_SOCIAL_API_DB_USER` / `PROTOCOL_SOCIAL_API_DB_PASSWORD`. The API does
not create roles, install schema or repair ownership.

Start the `social` consumer against the preserved native tables, then start
`social-api` after its normal source bind has installed the native views. Run
the existing six-family `backfill` commands once when attaching preserved
stores: jobs acknowledged by an earlier consumer store are not automatically
replayed on startup. Existing notification epochs and quiet replay guards stay
in force. The shared `output-evidence` consumer supplies the normal checked
payment/sender receipts needed by public actions and tips.

The overlay starts no chain scanner and exposes no public port or Caddy route.
Source-bound private DEV replay has drained the Chats, Social and evidence
queues, with retained-parent detail, feed and room API reads verified. A fresh
0.1 KAS TN10 `kchat:1:tip` was confirmed and projected as a verified payment to a
genuine retained-only post, with its parent still absent from the raw/canonical
journal. Public DEV cutover and provider delivery remain pending; private
readiness does not establish either.

## External archival inventory

`archive_backfill.py` reuses the existing Social history collector's file-locked
rate buckets, retries, atomic gzip caches, SQLite progress, quarantines and bounded
workers. Its new inventory scope cannot reuse a K-only prepared verdict. Both
public Social discovery routes and explicit candidate IDs from existing Chats or
Social inventories lead through the same six-family byte dispatcher:

```sh
python3 archive_backfill.py verify "$ARCHIVE_INVENTORY" \
  --source "$DISCOVERY_SOURCE" --archive "$ARCHIVE_SOURCE" \
  --network "$PROTOCOL_NETWORK" --txid "$TRANSACTION_ID" --limit 1
python3 archive_backfill.py export "$ARCHIVE_INVENTORY" \
  --source "$DISCOVERY_SOURCE" --archive "$ARCHIVE_SOURCE" \
  --network "$PROTOCOL_NETWORK" --output "$NEW_BATCH_FILE"
```

Run it from the infrastructure tree, keeping the existing sibling history tools
present. No new dependencies or archive endpoint/network defaults are introduced.
`discover` uses the established public Social inventory traversal and its public
`get-notifications` read API to find historical action IDs for observed authors.
Resuming an older completed content inventory adds action jobs without resetting
its saved pages or cursors. Votes are candidates for the same archive and native
verification, never posts or newly dispatched notifications. Referenced content
IDs are collected too; private Chats history still requires the existing
address/indexer inventories to supply IDs.
This does not claim exhaustive discovery of messages or deleted Social actions.

Use `discover-txids` to add IDs from an existing native inventory while the
shared verifier continues running:

```sh
python3 archive_backfill.py discover-txids "$ARCHIVE_INVENTORY" \
  --source "$DISCOVERY_SOURCE" --archive "$ARCHIVE_SOURCE" \
  --network "$PROTOCOL_NETWORK" --txid "$TRANSACTION_ID"
```

Repeat `--txid` for at most 4,096 IDs per invocation. This command takes the
existing discovery lock and checks the current archive network. It only adds
missing candidates as `discovered`; it preserves verified and quarantined rows,
performs no verification or canonical import, and does not take or release the
verifier's lock. The existing verifier supplies the normal proofs afterward.

`discover-actions` extends that same inventory with the source client's per-post
engagement and tippers routes and the existing Chats address-history scanner:

```sh
python3 archive_backfill.py discover-actions "$ARCHIVE_INVENTORY" \
  --source "$DISCOVERY_SOURCE" --archive "$ARCHIVE_SOURCE" \
  --network "$PROTOCOL_NETWORK" --limit 100
```

It seeds actual input/output addresses from already verified six-family receipts;
`--address` can add explicit public participant addresses. Address scans use the
configured archive, shared pacing/429 handling and the common byte router, with
network/archive/filter-bound checkpoints separate from old chat-only scans.
One page per job keeps long address histories from monopolizing discovery.
Engagement action IDs and tip IDs are unverified candidates, never post bodies,
payment counts or notifications. Their opaque cursors have durable cycle checks.
Address checkpoints replay accumulated IDs after an interrupted SQLite commit.
Both discovery modes take the same lock and preserve existing content cursors.

`discover-range` finds all six routed families in explicit accepting-blue-score
ranges, including authors absent from the public Social/address frontier:

```sh
python3 archive_backfill.py discover-range "$ARCHIVE_INVENTORY" \
  --source "$DISCOVERY_SOURCE" --archive "$ARCHIVE_SOURCE" \
  --network "$PROTOCOL_NETWORK" --blue-from "$FIRST_BLUE_SCORE" \
  --blue-to "$EXCLUSIVE_LAST_BLUE_SCORE" --blue-step 100 --limit 100
```

The existing archive's read-only `POST /transactions/search` accepts intervals
of at most 100 blue scores. Start above zero; the archive treats zero as a
different lookup. Each bounded response must contain unique transaction IDs,
explicit acceptance, payloads and scores inside that interval. Network/archive/
range/filter bindings protect cached pages; empty intervals still advance.
Only that range job runs, under the same discovery lock and shared HTTP pacing.
Existing source jobs, candidates and proof states are preserved on resume or an
interrupted SQLite commit. This supplies candidate IDs only. Every candidate
still requires the existing archive proofs, current source fences and native
signature/payment checks before projection; a completed range is not a claim
about history outside its bounds or the archive's consensus correctness.
An older discovery wrapper does not understand this new internal job route. Use
an isolated range work area while an older collector owns the shared inventory,
or upgrade that discovery owner before adding range jobs there. Exported IDs
and receipts still use the existing verification/import pipeline; no parallel
live indexer or alternate admission store is created.

When historical verification and live proof consumers use separate caches, give
all callers for that network and archive the same existing writable pacing
inventory with `--shared-rate-root` or `PROTOCOL_SHARED_RATE_DIRECTORY`. The Chats,
output-evidence and archive-import CLIs accept the same option. Its SQLite
profile is opened read-only and must match the configured archive and network;
Social discovery sources may differ. Missing, symlinked or rebound inventories
fail closed. Only pacing files are written there; receipt caches and admission
remain separate. This does not make a read-only history-cache mount writable:
choose a separate writable pacing root when needed.

Archive requests honor that directory's `archive-interval.txt`, including callers
whose source and archive URL are the same. Configured DEV archives use the same
Retry-After policy as Mainnet. Each request passes its own directory to the
existing locked helper, so another resolver cannot redirect its cooldown through
process-global environment state. A 429 shared by the history scanner therefore
also defers live archive lookups. Current-acceptance callbacks keep their existing
wait and wall-deadline limits; this option grants no signature, payment, source
or notification authority. Pacing configuration/storage errors are operational
pauses; they never quarantine a transaction. Profile bindings are rechecked on
each retry and after waiting, outside the pacing file's short critical section.
Waiters release that lock before sleeping, so another caller can persist a429
without waiting through the provider's cooldown. HTTP errors are closed even
when saving a cooldown fails.

The unified archive bucket replaces the old separate archive/details cadence.
Before starting upgraded callers, deliberately quiesce the owning actors and
carry the maximum outstanding timestamp from every old archive/details bucket
into the selected shared archive-rate.txt; never shorten a provider cooldown.
This migration applies to default own-cache callers too. Upgrade all active
archive callers together; an older sleeper still holding its lock cannot satisfy
the new bounded-writer contract. Preserve the original counters and evidence.
Do not roll a new image under a running owner's
protected actor identities; use a reviewed handoff preserving cached evidence,
SQLite progress, source binding and activation epochs.

Alternate `discover-actions` and `verify` passes until the known address frontier
and pending proof queue drain: newly verified transactions can reveal additional
participants. A drained known-address inventory still does not prove exhaustive
chain-wide history, particularly for unobserved authors or unrelated funding
addresses. Do not infer a deletion from an API 404 or a missing current-feed row.
Recover verified edit/delete/unquote and vote/follow controls before importing
more old bodies; the native consumer retains its order-independent mutation
guards. Old public-content traversal alone cannot establish current state.
Selected IDs resume quietly if already verified. Quarantines require explicit
`--retry-quarantine`; original failure evidence remains. Export refuses overwrite.
An HTTP404 for a transaction or required accepting/containing block records an
unavailable-evidence quarantine and permits other IDs to continue. This is a
coverage gap, not proof that the transaction is invalid. Missing proofs never
produce a verified receipt. Network binding, auth errors,429, server outages and
other operational failures still pause collection without quarantining the rest.

Every verification invocation checks the archive's **current** `/info/network`
`networkName`, distinguishing TN10 from TN11 even though their address prefixes
match. The verifier checks reported acceptance, exact full containing-block
membership/payload, every output amount/script/address, every input outpoint and
signature script. Receipts retain the full RPC transaction including output
script **versions**, plus the archive detail and acceptance identities. Binary
message tails remain raw hex. Archive consistency is not independent consensus,
Social signature validity, verified tipping or current acceptance reconciliation.

Export alone never mutates a service. Canonical import below reconciles latest
live acceptance/revocation; consumers must still validate signatures/payments.
Historical receipt `notify_allowed` is always false. Neither collector nor
importer broadcasts a transaction or emits a push. Routing alone does not
authorize a payment claim.

The journal config also has a persistent UUID `journal_id`, created once during
installation and retained across reinstalls and process/container restarts. Native
consumer batches carry it as `source_id`. A recreated journal gets a different
identity, so a receiver cannot silently treat reset revision numbers as old work.
The additive upgrade preserves existing config activation and captured history;
consumer migration must reconcile identity changes instead of overriding them.

## External history into the shared journal

`import_archive.py` requires the reviewed opt-in Simply source variant. Baseline
bindings and forged capabilities are rejected before opening the cache or
requesting archive data. The host binder checks the exact image, revision/patch
labels, source lock and active opt-in environment. Both live block-removal and
live-over-archive insertion capabilities are required.

`simply-journal.patch` preserves default upstream SQL. With
`KASANOVA_ACCEPTED_CHAIN_JOURNAL=true`, the same scanner calls owned SQL functions
for its existing insertion/removal operations. Removal records survive even
when no transaction existed. Import and removal lock the same block record;
import checks fresh archive acceptance after locking its sentinel, so later
live removals queue a revocation. A tuple flag marks archive sentinels: the first
genuine live insertion replaces one after waiting; ordinary live conflicts
retain upstream DO NOTHING behavior. Existing source bodies, canonical revisions
and pending revocations take precedence. Imports never create raw transaction
rows or reset source checkpoints.

Initialize the additive schema using the baseline source before activating the
hooked image. Then regenerate the read-only binding and recreate adapter mounts.
Never import against a baseline or unreviewed image. The base revision remains
in SOURCE.lock; the reviewed variant has its own exact patch/image identity.
Run from the infrastructure tree, or use the connector image with this script
as its Python entrypoint:

```sh
python3 import_archive.py --network "$PROTOCOL_NETWORK" \
  --archive "$ARCHIVE_SOURCE" --cache "$ARCHIVE_DELIVERY_CACHE" \
  --batch "$IMMUTABLE_EXPORTED_BATCH" --limit 500 --after-line 0
```

`next_after_line` acknowledges durable staging, including deferred records.
Reuse it for the next page of the same batch. PostgreSQL retains the receipt,
batch hash, line and retry time. Each invocation also drains ready jobs for that
batch, even at EOF. Exit2 and `pending>0` require retries; `end_of_batch=true`
alone does not mean delivery completed. Canonical writes, queue acknowledgement
and historical notification suppression share one transaction. Storage failures
remain operational failures.

The importer reuses existing HTTP tools with one attempt, a 10s socket timeout,
nonblocking rate locks, at most2s pacing wait, an8MiB response bound and a **12s
total POSIX request deadline**, including slow streams and redirects. Its
standalone worker owns/disarms/restores the alarm. Other collectors retain their
default retry policy. Pre-activation history still depends on trusted archive
evidence; this is not independent consensus or Social signature verification.
Full signature/payment consumer coverage and six-family live/backfill acceptance
remain required before replacing any public scanner.

`--workers 1` preserves individual GET lookups. With `--workers 2..8`, the
configured archive must support the read-only `POST /transactions/search` API.
The main thread coalesces queued lookups by exact transaction ID; each worker
keeps its own unchanged import transaction and block lock. A post-lock recheck
always queues a new lookup and can never reuse an earlier response. Each
callback's 12s budget includes queueing, pacing and HTTP; missing IDs defer,
without being interpreted as rejections. Every SQL connection passes the same
source binding check. Network/source refreshes occur between completed waves.

## Private native Chats connector

When the same evidence volume already holds a six-protocol archive inventory,
set `PROTOCOL_HISTORY_CACHE_DIRECTORY` (or `--history-cache`) to that directory.
Chats and output-evidence reuse its existing headers and verified immutable
transaction bodies on local cache misses. The inventory must match the configured
archive and network; its discovery source may differ. It is opened read-only and
its files are never copied, overwritten or quarantined by the consumers. Missing,
unverified or malformed files use the existing archive acquisition path. A native
body refresh bypasses both body caches. Current source/acceptance fences and the
native SDK still decide admission; cached history never grants notification or
payment authority. Leaving this optional path unset preserves ordinary operation.

The canonical journal now queues one durable `native-chats-v1` wakeup per
transaction. The live writer and inventory backfill enqueue identically. This
projection covers established Kasia/KaChat private actions, KaChat tips and
canonical KaChat `dm` through the paired shared-native inbox adapter. The independent
Social consumer handles supported signed public actions, verified tips and both
public room roots. The real room fixture passed source-connected SDK/sender
verification. Public API cutover remains pending.

DM uses the existing native contextual-message storage plus the upstream
recipient-derived inbox-tag index, atomically with acceptance and the native
journal. The tag is a discovery hint, not recipient ownership or payment proof.
The native `/contextual-messages/by-inbox` reader preserves the old timestamp
query and the existing route/tag-bound exclusive cursor/header contract.
Standalone mode keeps its original parser and returns404 on the inbox probe.
Shared mode rejects legacy message import/purge routes before reading bodies;
the authenticated, source/network/revision-bound journal remains its writer.
After upgrading both private consumers, explicitly replay retained
`kachat_messages` inventory through the normal backfill adapter; enabling live
dispatch alone does not enqueue an already captured DM backlog. This private
implementation's later real DM/comm campaign establishes opaque native delivery
and cold-restart durability. Plaintext decryption and public history/cutover
acceptance remain separate checks.

The reviewed native image and connector passed bounded retained-tip delivery on
the existing private store. Three actual queued revisions were delivered; a
copy-only follow-up checked the durable journal and all three payment API
responses, retaining every old exported record and the original payment cursor.
The original-store inventory/ownership, Social SQL, source and public services
remain unchanged across that follow-up. The original source run failed because
the fixed-list `/export` API omits journal partitions; the first follow-up failed
on a read-only inventory permission error. Neither run was relabeled PASS.
The fresh corrected follow-up passed with all consumers stopped afterwards.
That tip-only run did not establish new message delivery.

Subsequently, seven naturally captured accepted Kasia records passed 44 operational
checks through that same native/connector pair, with no new chain broadcast.
The original store retained all nine previous exported key/value hashes and the
original payment response/cursor; its final 25 exported key/value records survived close/cold-copy/
restart. A typed diagnostic opened only a fresh marked copy and verified all ten
durable acknowledgements (seven new Kasia plus three retained tips). Actual
native REST responses matched ciphertext, source acceptance and sender/owner for
nine route/record pairs, including both handshake directions and exclusive
cursors. This proves native opaque-data delivery, not plaintext decryption or
notification routing. The first run's malformed image literal failed before any
resource/native open and remains FAIL; the corrected run passed. All nine owned
services stopped with exit 0 and the exclusive egress bridge was removed. The original
post-Kasia inventory was 3bc30fe0e073; that and the earlier 2be62069 cold backup
remain preserved predecessors. After the later 13-fixture campaign, the current
original inventory is 63470b5dad44. Its copy-only check verified twelve durable
acknowledgements and thirty exported records, including every prior value.
The real KaChat DM/inbox, room and extension fixtures passed. External backfill
and broad public history/cutover acceptance remain required.

`chats_worker.py` reuses the history HTTP/cache tooling. Missing evidence is
retried per job without acknowledging it. Verified immutable receipts and headers
are revalidated on reuse; incomplete/malformed responses are never cached as
successful proofs. Malformed cached entries are retained in quarantine and
refetched. All new cache writes obey the existing 2 GiB free-space pause.
The resolver checks exact network, every output, the precise input0 prior output
and source-node script/amount/address, then sends the latest canonical acceptance
to the existing private native `/history-import` route. Archive acceptance never
overwrites a current journal revocation. SQL/storage failures remain visible.

The native consumer binds persistent journal UUID + network and acknowledges
only after durable native storage. The connector deletes a job only after a
valid full acknowledgement and a final locked revision comparison. A source
revision changing during HTTP remains queued; no canonical lock spans HTTP I/O.
Stale/malformed/error/redirect responses retain the job. Historical delivery does
not emit push notifications.

Build `Dockerfile.chats` from the **hertz** context and freeze both image IDs.
`compose.chats.yaml` is an opt-in private overlay for `compose.candidate.yaml`;
it creates separate Chats and evidence volumes and publishes no ports/routes.
Supply the same configured node/full network, compatible native `CHATS_NETWORK_TYPE`,
HTTPS archive origin and a private bearer secret in the server's mode-0600 env.
Never print `compose config` with those values or reuse synthetic acceptance
volumes. Initialize the additive SQL schema and replay the supported raw
families before starting the connector. Existing public services keep their
writers and volumes until full six-family live/backfill acceptance and cutover.

A deployment whose connector is defined outside `compose.chats.yaml` (the shared
production cutover bundle) adds the same delivery healthcheck with
`compose.chats-connector-health.yaml` as an extra `-f` after its own compose file,
recreating only `chats-connector` (`up -d --no-deps chats-connector`). The check
fails if source progress, capture, active live delivery or a due live replay
is more than 120 seconds late.

After five consecutive missing-funding errors on the same revision, the
connector keeps the job in `consumer_jobs` with `quarantined_at` set and
retries every 15 minutes plus 0–59 seconds. New revisions bypass this delay.
No delivery receipt is created by quarantine. Other failures remain in the
normal queue. Health reports `queued` for active live work, `quarantined`
and `quarantine_age` for all parked jobs, and `delivery_degraded` while any
remain. Check `replay_overdue` for live retries. To investigate, inspect
the affected revision and input-zero parent. Restore authentic evidence
through the existing source or archive and let the connector retry.

## Public Chats provider handoff

When replacing a public Chats scanner, include `compose.chats-provider.yaml`
after `compose.chats.yaml`. Copy the provider environment values and secret
host paths from that environment's existing deployment, preserving its Firebase
project, APNs team/key/topic and sandbox or production selection. The overlay
mounts only those existing files read-only and refuses absent paths. It does not
create keys, copy registration data, switch an alias or fence a scanner.

Reconcile the current native registration/subscription store after quiescing its
old writer; a historical clone is insufficient. Verify provider initialization,
registration continuity and the shared connector's live catch-up before changing
the existing public upstream. Retain the original store and deployment for
rollback. Only one scanner may own the network after handoff.

Before the first legacy-to-shared Chats activation in either environment, run
`../kasia-indexer-dev/history/first_shared_activation.sql` against the bound
source with the expected network, journal, existing chat epoch and hash of the
current-store proof. Fence the old writer cleanly first. Confirm its image and
shared-mode-disabled configuration are unchanged, its original volume has no
remaining read/write owner, and a read-only directory audit of that current
store exactly matches its preserved baseline without either native shared
ledger/binding partition. Do not open the original Fjall store for that audit.
Zero SQL delivery receipts alone is insufficient: dispatch may precede commit.

The one-time migration advances the schema-install chat cutoff to the actual
handoff and records it atomically. It refuses a changed source/epoch, prior
native address activation, existing chat deliveries or an existing handoff.
Queued jobs and events are preserved; older imports remain quiet through the
existing eligibility guards. Never rerun this migration on deployment/restart,
remove its receipt, or move the boundary after native activation. Preserve that
receipt and cutoff in the Notifications handoff. After the cutoff commits, keep
the legacy scanner/providers fenced even if native startup fails: resuming it
would produce legacy alerts after the new boundary and duplicate them on replay.
Fix forward. An ambiguous commit requires synchronizing the migration advisory
lock and freshly reading the audit row/epoch, never a blind retry or legacy
restart. Keep legacy fenced while the commit outcome remains unknown.

## Private KaPosts projection

The native Social consumer handles `kchat:1:` edits, deletes, unquotes, polls
and poll votes through the same journal and original Kaspa SDK verifier. These
forms extend the existing content tables; they do not start another scanner.
Edits require the literal target's author and original two-hour window; polls
are immutable. Signed delete intent can precede its parent, but removes content
only after parent verification. Unquotes withdraw the author's earlier quotes
of that target. Polls retain the upstream option and closing-time rules.

Canonical revision fences and shared content locks serialize mutations and
ordinary votes. Reorgs restore the effective prior state and stable native
cursor IDs. Edit overlays update the effective body without replaying prior
edits. Added-recipient receipts retain first evaluation, including quiet replay,
so restoration cannot duplicate notification eligibility. Existing post/tip
projections and independent ordinary Social access remain in the same path.

`social_shared.current_poll_votes` and `social_shared.current_tips` are internal
verified-state views. They do not establish public API compatibility, a visible
counter, notification delivery, or complete six-family cutover. Nonempty
extension history without owning metadata requires explicit reconciliation.
Real extension fixtures passed the production SDK and materialization checks.
Public history/API migration remains a separate delivery gate before switching
the existing indexer origins.

## Public tip and room evidence

Both live capture and inventory replay also enqueue `output-evidence-v1` for
`kchat:1:tip` and both public `bcast` roots. `evidence_worker.py` acquires
immutable full output or input0 sender receipts using
the existing archive resolver and importer bounds (one attempt, 10s socket,
12s wall-clock deadline per HTTP request, 8MiB, shared nonblocking rate buckets and capacity pause).
It validates the configured source before cache/HTTP access, binds the journal
UUID and network, and rechecks them before each job. It does not scan the chain,
write canonical acceptance, decrypt tips or emit notifications.

Archive work requires the existing native SDK consumer's exact-revision
`verified_tip_output_pending:<revision>` queue state. Native publishes that
state only after verifying the tip signature and its accepted parent/author,
then rolls back incomplete projection work. Unknown or stale admission defers;
exact terminal native decisions (including wrong targets/authors) acknowledge
without HTTP. Prefix routing alone never admits an archive lookup. Native can
requeue proof work after parent reacceptance through the same durable queue.
Room work instead requires `parsed_room_sender_pending:<revision>` after the
native envelope parser; it uses a distinct full-input resolver, never tip-only
output proof. Exact current native source/network binding applies to both.

Output proofs bind the exact transaction/payload and every indexed output's
amount/script to the canonical source, preserving full RPC script versions.
They do not require funding-input address resolution or equality between the
fee payer and tip signer. Signature validity, target authorization and payment
sum are still checked by the existing native SDK consumer. Room sender proof
also binds every canonical input/outpoint and the spent previous transaction.
The SDK recomputes current/prior IDs and derives the self-send addresses from
scripts; absent verbose addresses are allowed without relaxing private Chats.

When native rejects an existing receipt, admission includes its exact PG
`receipt::text` SHA256. The worker bypasses current/prior body cache reads and
writes for that refresh, retaining adverse files and a rejected-SQL audit copy.
A final atomic SQL fingerprint comparison preserves any newer concurrent proof;
that newer proof is revalidated/reused or the job defers. Original no-hash
markers still support missing proof. No source/history/native fact is deleted.
Adverse receipts are quarantined once per rejected fingerprint. A refresh that
rebuilds the exact rejected proof does not wake native; the job keeps its
admission and retries hourly (`ReproducedRejection`) instead of looping on
uncached archive HTTP.

Archive I/O holds only the evidence job, allowing source revisions to advance.
The final canonical revision fence retains changed work; missing evidence defers
only that job for five seconds. Revoked/observed rows are acknowledged without
HTTP. Proof storage and its acknowledgement commit before waking the independent
Social job, preserving the native consumer's job-before-canonical lock order.
A crash between commit and wake leaves the existing native retry intact.

`compose.evidence.yaml` is an opt-in overlay on the candidate and Chats overlays.
It reuses the same immutable connector image and private bound evidence volume,
with its own exclusive worker lock, shared cache/rate/cooldown and no endpoint or
bearer token. Replay the supported inventory once when adding this consumer to
an existing journal; historical rows are not silently marked as new acceptance.
No public service or scanner is replaced by starting this private worker.

Both archive connectors use the internal protocol network plus the project's
own `protocol_egress` bridge. Configure an unused private CIDR through
`PROTOCOL_EGRESS_SUBNET`. Do not attach them to shared Caddy: its cross-project
`indexer`/`database` aliases can resolve another service, which the source binding
correctly rejects. The isolated outbound bridge gives archive access without
introducing competing source aliases or weakening SQL/metrics identity checks.

## Private shared room API

[`social-web`](social-web/README.md) reuses the pinned existing K-webserver and
all three deployed compatibility patches. Its opt-in, source-bound room reader
uses the verified current view and upstream-compatible response fields, with
additive exclusive cursors and bounded observed-channel discovery. Legacy mode
keeps room routes absent. Existing Social database methods also reuse their SQL,
DTOs and cursors through source-bound canonical native views; no raw public-table
fallback is allowed in shared mode. The frozen reader passes 9 unit and 20 actual
PostgreSQL/router contracts, including the original search regression, unchanged
legacy JSON/cursors and bounded actual feed cost over 10,000 materialized posts.
The paired native candidate passes 47 unit and 39 PostgreSQL contracts. Bounded
source-connected acceptance also passes 24 checks: retained native/notification
rows unchanged, eight legacy/current API responses and original cursors identical,
wrong-source startup denied. Test services are stopped; public routing is unchanged.
Broader history/cursors, six-family backfill acceptance and query cost at
representative history remain prerequisites to shared public cutover.

## Native chat notification admission

Shared Chat imports do not emit notifications. The connector separately requests
live admission only for the new consumer's eligible events and checks the native
SQL delivery receipt before acknowledging its durable job. The new activation
epoch is inserted once by normal schema initialization; upgrading or replaying
old inventory cannot manufacture live notification eligibility.

The native consumer uses the same configured private database and read-only
source binding. It independently locks current canonical and real acceptance
rows before passing an event to the existing dispatcher. The connector takes
its final canonical acknowledgement fence after HTTP, avoiding lock inversion
and leaving a delayed native handler responsible for rechecking current source
authority. Recreate native Chats as well as adapters after replacing a mounted
source-binding inode. The overlay supplies the existing database configuration;
no new chain scanner, public route or wallet connection flow is introduced.

The frozen common source passes 125 Python/PostgreSQL cases. The paired native
candidate passes all 86 cases across ordinary and explicit PostgreSQL phases,
including delayed timeout/revocation, real dispatch-boundary locks, separate
epoch cutoffs, configured private HTTP admission and retry/store-reopen deduplication.
These checks use disposable sources. Real chat/funds notification continuity,
native process restart with live notifications, live catch-up, full current-source
deltas and the DEV existing-host cutover remain
pending. PROD and public route ownership are unchanged.


The output-evidence worker defers transient archive network checks in the same
process, with an interruptible five-second wait. It rechecks source identity and
the configured archive network before consuming any work, including after the
periodic check expires. It does not authorize work using cached network metadata.
`--once` exits with status2 when that check is pending; network mismatches and
storage failures remain operational errors. Queue/notification epochs are unchanged.
