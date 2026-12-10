# Private shared Social API overlay

## Public Social translation

The unified indexer supports on-demand translation of current public posts,
replies, quotes, poll questions and channel messages through Gemini 3.5 Flash-Lite
on an unbilled Free tier Google project. The provider detects the source language; the only
accepted targets match notification locales: `en`, `es`, `ru`, `de` and `zh-Hans`. Clients request indexed IDs, never arbitrary
text:

```text
GET /social-api/v2/get-translation?id=<transaction-id>&target=en
GET /social-api/v2/get-translation?id=<transaction-id>&target=es
GET /social-api/v2/get-translation?id=<transaction-id>&kind=broadcast&target=en
GET /social-api/v2/get-translation?id=<transaction-id>&kind=broadcast&target=es
```

`kind` defaults to `post`. Responses contain `id`, `kind`, `originalText`,
`translatedText`, `sourceLanguage`, `targetLanguage`, `contentHash`, `provider`,
`translated` and `cached`; `provider` is `gemini`. Both text fields are plain text and must be rendered
as text. `translated=false` means the result equals the original. Source language
can be `null` for content containing only protected tokens, or `mul` when a large
message contains multiple detected languages. Poll options remain unchanged.

The reader uses the existing source-bound canonical views. Post edits use the
native effective body; channel replies expose their text, and same-author channel
edits follow the existing `(blockTime, transactionId)` timeline order. Raw files,
reactions, payments, private messages and control envelopes are not translated.
Readable text replacing an attachment through a valid author edit is supported.
The reader checks eligibility and current text again after the cache/provider
operation, so a cached result cannot bypass a revocation, removal or edit.

An independent persistent SQLite cache is keyed by provider version, source,
network, current text and target. It survives reader restarts and coalesces
concurrent misses without writing to the native projection. Translation uses
complete sentences with escaped HTML and protected placeholders; URLs, addresses,
amounts, mentions, hashtags, known tickers and code are restored byte for byte.
Missing, repeated or changed placeholders reject the result. Large messages use
bounded batches. Input instructions are treated as text to translate, and the
provider must return the exact structured translation schema and a completed
generation. Blocked, truncated or malformed generations are not cached.
Provider generation has a twelve-second total deadline. The endpoint uses the
existing rate limiter, a fifteen-second cache/provider budget, and a
seventeen-second route deadline. Concurrent requests share the result within
that budget instead of starting another generation.

Include `compose.translations.yaml` with the existing candidate, Social and
ingress overlays to enable translation. Set `PROTOCOL_TRANSLATION_API_KEY_PATH`
to a dedicated Gemini key from an unbilled Free tier project. The overlay sets
`SOCIAL_TRANSLATION_PROVIDER=gemini-free`; without that explicit opt-in the
provider stays disabled. The file must be readable by
container UID/GID `10001:10001` while remaining private; file-backed Compose
secrets preserve host permissions, so do not assume UID remapping. The overlay
adds outbound access and an owned cache volume to the unified reader only. The
read-only PostgreSQL role and canonical data remain unchanged. Without this
overlay/configuration the endpoint returns `503 TRANSLATION_UNAVAILABLE`, and
ordinary Social reads continue. Invalid targets/IDs return `400`, absent public
text `404`, changed text during translation `409`, and provider/cache failures
`503`. Responses use `Cache-Control: no-store`; the server owns translation reuse.

Keep that project unbilled: Free tier quotas stop requests when exhausted;
the implementation has no fallback to Cloud Translation, a different model,
grounding, tools or other paid APIs. Cached translations remain available when
the provider quota is exhausted, while uncached requests return `503`.
Linking a billing account changes Google's tier and is outside this configuration.
Google may use Free tier inputs/outputs to improve its products; only the public
content selected above is submitted. Pricing and Free tier eligibility:
https://aistudio.google.com/docs/models/gemini-3.5-flash-lite#pricing
https://aistudio.google.com/docs/billing

This is source implementation, not a DEV/PROD activation receipt. Real provider
quality/credential acceptance and client Translate/Show original controls require
separate verification. API reference:
https://ai.google.dev/api/generate-content

This reuses pinned K-webserver917863 and the existing historical-author-key,
exact-vote and literal-content-search patches. It adds the upstream KaChat room
reader to the same Axum server, rate limits, pool and middleware. It does not
replace the full webserver with KaChat's application-specific services. The
original ISC notice is retained in both images. Exact input/provenance/image
hashes and the dependency lock are recorded in `SOURCE.lock`.

## Verified tip metadata

The `tip_counts_candidate` extends existing shared post/reply reads with optional
`tipsCount`. One batch query per page uses the same source-bound, repeatable-read
transaction as the posts. Native `social_shared.current_tips` owns signature
deduplication, visible parent aliases, payment verification and current source
eligibility. Shared reads report verified zero; legacy mode omits the field.
Feed, detail, reply, author, following, mention, hashtag and search reads retain
their existing fields and cursors.

`GET /get-tip-details?id=<transaction ID>` reads an exact current native receipt:
`tip.id`, `parentPostId` (the visible parent), `userPublicKey`, `authorPublicKey`
and lossless decimal-string `amountSompi`. The existing shared router, rate
budget, pool and ownership checks apply. Invalid IDs return 400, absent/ineligible
tips 404 and unavailable source ownership 503. Legacy mode keeps 404. Sealed
payment content is excluded.

The frozen candidate passed nine native units and all 22 PostgreSQL/router
contracts, retaining the previous 20 cases. Private DEV acceptance also read the
genuine retained-parent tip `5ac436e4…5e7d91`, exact receipt and count `1`. Original
fields/status/cursors across 17 responses match the prior reader, with 25 count
fields checked against native facts. This comparison retains one pre-existing
poll detail 500; poll UI/read integration remains unfinished. Public DEV routing,
production and device acceptance are unchanged/pending.

This private candidate passed bounded acceptance against the retained DEV source;
all temporary readers are stopped. The configured origins remain
`dev-indexer.kasanova.io` and `indexer.kasanova.io`. Public routing, Caddy,
deployment and rollout settings are unchanged. Existing Social routes now use
canonical-filtered native views in shared mode, preserving their SQL, DTOs and
cursors. Source-connected history reconciliation and six-family acceptance
remain required before those origins can switch to this candidate.

## Shared binding and room reads

The existing database/server CLI arguments are preserved. Opt-in room mode also
requires BOTH `--shared-source-id <journal UUID>` and `--shared-network <full
configured network>`. A half-specified binding fails CLI parsing. Startup checks
the source journal, native projection ownership, native network and all required
native read views. Each reader repeats its binding and required-view checks on
the same connection and repeatable-read, read-only transaction as its data query. Wrong or absent ownership/view
fails503 without leaking database details. The existing server request budget
also sets a transaction-local PostgreSQL statement timeout; it does not leak
into later pooled sessions. HTTP timeout alone is not relied on to cancel SQL.
Without opt-in mode neither room route is attached, preserving legacy404 even
for malformed room query parameters.

`GET /get-broadcasts?channel=&limit=&before=` preserves upstream field names and
behavior: `messages`, `hasMore`, `txId`, `channel`, `senderAddress`, `content`,
`blockTime`; default200/clamp1–500; trimmed/lowercase channel; missing/unknown
channel yields an empty page; legacy `before` is a strictly older timestamp.
Reads use the native `social_shared.current_broadcasts` view, which excludes
unaccepted, stale-revision and pending-removal rows. Content bytes remain intact.

An additive `nextCursor` is returned only when lookahead finds another row.
Return it as `cursor` for exclusive `(block_time DESC,id DESC)` pagination when
timestamps tie. Cursor version, route, normalized channel, source UUID and full
network must match. `before` plus `cursor` is invalid. The cursor represents the
last returned row, never the lookahead row. Like existing native pagination,
it is a continuation key, not an authorization token or frozen multi-page
snapshot: intervening acceptance/reorgs may change page membership.

`GET /broadcast-channels?limit=&cursor=` reports **observed current channels**,
with `channels`, `hasMore`, and optional `nextCursor`. It uses the same default200
and cap500 and a separately bound continuation token. Revoking the last current
row may remove a channel. It is not an operator allowlist or a promise of
retention/push. No default rooms are invented. Response size and query duration
are bounded, but the DISTINCT view query still requires representative history
query-plan/cost acceptance before public cutover.

## Retained-history page bounds

The current `bounded_read_candidate` also binds the retained-history native
schemas. Per-transaction action and source lookups run before the subject
selector, preserving the same eligibility, revision and pending-removal checks.
Shared read transactions disable JIT locally: compiling the expanded view plan
exceeded the request budget even when one page read little data. Legacy sessions
keep their settings; timeout rollback restores the pooled connection's setting.

The current frozen reader passed nine units and all twenty PostgreSQL/router
contracts. The unchanged 10,000-row regression used 601 view buffers and 760 feed
DAO buffers, below its original 5,000/10,000 limits and 10-second SQL timeout.
The earlier retained-schema and first lookup candidates each failed that case;
their distinct provenance remains in `SOURCE.lock`. These are synthetic query
cost checks. The current native/reader images also passed the real-history
corpus of 51 requests before and after reader and database restarts. All responses and
protected rows match the preceding accepted image. The normal source-bound
native bind installed these views on the adopted copy, with no native or
notification row changes. Public cutover remains pending.

## Reproducible private build

From this directory, prepare a new context containing only the eighteen reviewed
inputs (including unchanged compatibility patches, native schemas and shared
read authorization predicates):

```sh
python3 prepare_context.py --output /tmp/new-shared-social-web-context
```

The preparer refuses an existing directory or changed input hash; it does not
copy environment files, data, unrelated source or credentials. Build `Dockerfile`
in that context using the immutable `RUST_IMAGE`, `RUNTIME_IMAGE` and
`UPSTREAM_ARCHIVE_SHA256` values from `SOURCE.lock`. Cargo uses the committed
lock. The `lock-export` stage is preparation, not acceptance. Both test and
runtime builds refresh own source/manifest mtimes inside their locked target
cache before compiling, then copy artifacts out of that same build step.

The `contract` image packages native tests. Shared room PostgreSQL tests require
an explicit `SOCIAL_SHARED_WEB_TEST_DATABASE_URL` whose database name starts with
`protocol_test_social_web`; they reset only that owning disposable database. The
unchanged search contract separately requires `SOCIAL_SEARCH_TEST_DATABASE_URL`
pointing to `social_search_contract` and uses connection-local temporary tables.
Each router contract must run in its own process: the unchanged upstream
Prometheus recorder is global. Default Rust unit tests do not need either DB.
The owner runner inventories twenty exact cases and requires every individual
PASS result plus exit0 and complete owned-process/network cleanup.

Nine native unit and twenty actual PostgreSQL/router contracts passed on the
recorded frozen image. Cases include523 equal-time rows, cross-route/channel/
network cursors, pending removals/revision mismatch, source/view failure, SQL
cancellation/pool hygiene, legacy404, MAINNET configuration and the original
search regression. Fixtures are explicit isolated materialization records,
not chain transactions or SDK sender proofs. Previous combined-process tests
failed on the global recorder and remain adverse evidence.

Twelve of the database contracts exercise existing Social reads: source/view
failures even on empty results, current revisions and pending removals, native
profile/relationship selection, literal edit/unquote/delete targets, cumulative
mentions, exact legacy feed/search JSON and tied cursors, ordinary vote lookup,
notification pagination, hashtags, both configured networks and snapshot/pool
hygiene. The legacy notification DTO has no tip variant, so its mention view
excludes tips before LIMIT and counting; tip notifications belong to the owning
notification implementation.

One repeatable-read/read-only transaction covers binding and all queries in a
method, including fallbacks. All eight views are resolved and locked before
setting a transaction-local search path with no public fallback. Legacy mode
still uses a plain pool checkout. The source-bound native writer installs these
views; API reads never create or repair a schema.

On 10,000 explicit materialized posts, the ordered view page uses 409 shared
buffers (4.361 ms execution); the ACTUAL feed DAO uses 561 buffers and returns 21
rows for legacy 20+lookahead pagination. Both bounded-cost assertions pass. The
first candidate failed these gates and two native concurrency regressions; those
results remain retained. Synthetic cost coverage does not establish production
history/query-plan acceptance or live protocol delivery.

Source-connected preservation passed 24 checks: the original post, native rows,
three retained tip facts, notification state and journal ownership were preserved.
Eight legacy/current API responses, including both original cursor directions,
were byte-identical. This single retained-post sample does not prove broader
public history reconciliation. The notification viewer is an unrelated read key;
empty-equivalence is not recipient or tip-notification delivery acceptance.

Supervised test containers use Docker init to forward signals. Native exits 0,
readers 143 and wrong-source startup 1 were verified; the first unsupervised reader
ignored SIGTERM at PID 1 and was forcibly killed 137. That failed run and its
cleanup failure remain retained. Public deployment lifecycle is unverified.

Genuine new DEV/TN10 protocol acceptance, broader historical Social/API
reconciliation, representative-history query-plan acceptance and complete
six-family cutover remain required. These tests do not establish public route
activation, a visible tip counter, notification delivery or native-wallet QA.

The action-protocol candidate adds optional `protocol` metadata on the same read
snapshot as post bodies and verified tip counts. Canonical payload bytes establish
`k` or `kchat`; presentation markers and signature aliases do not establish roots.
Retained SDK snapshots reconstructed from an import hint report `unknown` until
their actual payload is recovered. Counts and read-only history remain available.
Legacy readers omit the additive field. This metadata alone is not write or
public-cutover acceptance; the current candidate's verdict is in `SOURCE.lock`.


Unified reads expose `legacyKCompatible` separately from `protocol`: an unknown-wire retained item may keep the established K-only action contract only while `social_shared_legacy_api.is_k_member` permits it. This is dataset compatibility, never original-wire proof. Known roots always win. Visible quote references carry their own `referencedLegacyKCompatible`; hidden references reveal neither field. Both are evaluated on the same bounded repeatable-read snapshot, with current source/pending/revocation/stale-proof fences. Legacy API DTOs omit these additive fields.


## Poll results

The poll-results candidate adds `counts`, `total` and nullable `myVote` to the
existing poll object. Enrichment receives the requester's existing public key;
there is no cross-request viewer state. A single additional query for a page
containing polls uses `social_shared.current_poll_votes` on the same read
snapshot. Latest `(block_time, transaction_id)` wins per voter and resolved
visible poll; counts never come from the public KaChat API. Native signatures,
close-time/option validation, accepted revision and pending-removal fences stay
with the existing native projection.

Before switching a reader, grant SELECT on `social_shared.current_poll_votes`
to its existing read-only role. The unvote-aware selector also requires SELECT
on `social_shared.ordinary_vote_targets` and `social_shared.current_vote_withdrawals`.
These are read dependencies, not projection write or role-provisioning grants.
The frozen candidate passed compilation, existing pure checks and all32
PostgreSQL/router contracts, including current tally, requester, alias, snapshot
and actual restricted-role cases. Independent source review found no P1/P2.
Actual DEV/PROD acceptance remains pending.

Accepted duplicate post links use the existing unified `/get-post-details` route: a temporary query-relative redirect selects the already visible native representative. The literal must remain currently accepted and independently pass its own withdrawal/poll policy; original identity, message, reference, mentions and poll metadata must match. Legacy K reads and feed membership are unchanged. The redirect is `private, no-store`; its decision is bound to its source snapshot, while the following ordinary GET checks the representative anew. It conveys no transaction authorization.
