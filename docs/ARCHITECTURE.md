# Architecture

## Mapping to public ByteDance systems

Only public material is used: open-source projects, papers and BytePlus/Volcengine product
documentation. Internal ByteDance systems are closed; the right-hand column says what stands in.

| Concern | Published by ByteDance | Here |
| --- | --- | --- |
| RPC framework | CloudWeGo **Kitex** (Thrift, TTHeader; open source) | Kitex, Thrift IDL in `idl/` |
| HTTP framework | CloudWeGo **Hertz** (open source) | Hertz gateway |
| JSON | **Sonic** (open source, used by Hertz) | Hertz default codec; gateway bodies decoded with Sonic |
| Ranking model infra | **Monolith** (RecSys ORSUM 2022): collisionless embedding table, frequency filter, expirable embeddings, online training | `internal/recsys/model`: FTRL multi-task learner on the same table mechanics; streaming training; snapshot sync |
| Graph store (follows) | **ByteGraph** (VLDB 2022), closed | MySQL `follows` + Redis inbox/outbox ZSETs |
| KV store | ABase (Redis protocol), closed | Redis (Kvrocks-compatible commands only) |
| Message queue | Kafka-compatible internal queue | Apache Kafka (KRaft) |
| OLAP | ByteHouse (ClickHouse-based), closed | ClickHouse with Kafka engine tables |
| Video delivery | BytePlus VOD player docs: MP4 preloading of the next item's head, multiple definitions per video | Signed MP4 ladder inlined in feed responses; next clip preloaded |
| Cross-platform client | **Lynx** (open source, 2025) | Out of scope; the web client lives in COAN (Next.js) |

## Request paths

**Feed (recommend).** Gateway → `feed.GetFeed`:

1. Experiment bucket from `hash(layer, viewer)`; viewer key is `u:<id>` or `d:<device>`.
2. Recall channels run concurrently with an 80 ms budget each; a slow channel is dropped, never
   fatal: follow (inbox ∪ big-creator outboxes), itemCF (co-visitation of recent positives),
   interest (top topics → topic hot lists), hot, boost/fresh traffic pools, latest.
3. Merge by source priority; filter by Redis video meta and the seen Bloom filter; drop own
   videos. If fewer unseen candidates than a page, backfill with seen ones ranked last.
4. Features from meta, stats, profile and follow set → snapshot model → score =
   `wF·p(finish) + wL·p(like) + wW·p(follow)` with weights from the experiment variant.
5. Rerank: no creator twice within 3, ≤ half a page per topic, exploration slots for pools.
6. Hydrate from `video.MGetVideos(published_only, with_playback)` and `interaction.MGetStats`
   in parallel. Anything unpublished since indexing disappears here.
7. Mark seen; log impressions (with feature IDs) to Kafka asynchronously.

**Upload.** `StartUpload` (idempotency key + body fingerprint; per-creator admission under a
row lock) → browser PUTs parts to signed URLs → `CompleteUpload`: an operation lease brackets
the storage call; HEAD first so a completion that succeeded in storage but lost its response
is recovered; one transaction moves the video to `queued`, inserts the job (unique per
generation) and its outbox event.

**Processing.** Worker consumes `sl.video.jobs.v1` → `ClaimJob` (row locks; increments
`lease_version`) → heartbeat every lease/3 → encode under `processed/{video}/{job}/{version}/`
→ `CompleteJob` verifies artifacts with HEAD before locking, then checks the lease inside the
transaction. A stale worker's writes land in its own versioned prefix and its completion is
rejected. The recovery sweep fails expired leases and re-enqueues stuck jobs with
`SKIP LOCKED`, so it can run on every replica.

**Engagement.** `SetLike` writes the like row and an outbox event in one transaction. The
counters consumer runs a Lua script that sets `evt:<id>` NX and increments in one step, so
redelivery cannot double count. The reconciler pops touched videos and rewrites exact counts
from MySQL; drift from any cause converges.

**Training.** Impressions and client events are keyed by viewer and read by one consumer
group with the range balancer, so an impression and its events land on the same member. The
joiner holds impressions for a window; samples are emitted only if the client played the
video (unexposed impressions are not negatives). The learner trains online, evicts and
checkpoints; snapshots go to Redis and servers swap them atomically.

## Decisions

| Decision | Why | Cost |
| --- | --- | --- |
| Database per service, outbox, no distributed transactions | Each service owns its schema; outbox gives atomic "state change + event" without 2PC | At-least-once delivery; consumers must be idempotent |
| Fencing tokens instead of distributed locks for jobs | A lock with a TTL cannot stop a paused holder from writing; a version checked at commit can | Orphan artifacts from stale attempts (bucket lifecycle cleans them) |
| Counters off the write path | A hot video's likes would serialize on one row lock | Counts are eventually exact (seconds) |
| Push/pull following feed | Push makes reads cheap; pulling for big creators bounds write fan-out | Read merges a few outboxes for followers of big creators |
| MP4 ladder, not HLS, for ≤3-minute clips | One range request starts playback; the next clip's head can be preloaded; no manifest round trips | Mid-stream bitrate switching is lost (HLS kept for long video) |
| FTRL wide model, not a deep model | Trains online on a CPU at stream rate, sparse and interpretable; demonstrates the Monolith table mechanics | Less expressive than DNN towers |
| Python/Flink not on the hot path | The joiner is small, explicit Go state; ClickHouse consumes Kafka directly | Join state is lost on crash (minutes of samples), where Flink would checkpoint it |

## Failure modes

| Failure | Behaviour |
| --- | --- |
| Kafka down | Writes still commit; outbox backs up (`outbox_oldest_pending_seconds`); event ingest returns 503; feed keeps serving from Redis |
| Redis down | Feed returns 503 (indexes live there); likes still commit and counters reconcile later; read rate limits fail open, write limits fail closed |
| Worker crash mid-encode | Lease expires → sweep requeues with backoff → another worker claims a new version |
| Worker paused, then resumes | Heartbeat/complete rejected as `stale_lease`; its output prefix is never referenced |
| Duplicate delivery anywhere | Event IDs (counters, client events), unique keys (jobs, likes), idempotency keys (uploads, comments) |
| Video removed by a moderator | Lifecycle event removes it from indexes; hydration filters it immediately even before the event lands; playback URLs are only issued for published videos |
| Recall channel slow | Dropped after 80 ms; page served from the rest |
| Model snapshot missing | Scores default to 0.5; ranking falls back to recall order and exploration |
