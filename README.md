# Shortloop

A short-video platform (vertical feed, uploads, transcoding, moderation, engagement and a
real-time recommender) built on ByteDance's open-source service stack: **CloudWeGo Kitex**
(Thrift RPC) and **Hertz** (HTTP), with MySQL, Redis, Kafka, ClickHouse and S3-compatible
storage. It powers the community video section of [COAN](https://github.com/Yanyi-He/coan).

The design follows what ByteDance has published: Kitex/Hertz microservices, a Monolith-style
online ranker (collisionless embedding table, frequency filtering, parameter expiry, streaming
training), tiered traffic pools for new videos, and multi-bitrate MP4 delivery with
preloading. Where ByteDance's internal systems are closed (ByteGraph, ABase, BMQ, ByteHouse),
open-source equivalents stand in; see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#mapping-to-public-bytedance-systems).

```mermaid
flowchart LR
  Client[Web / app] -->|HTTPS| GW[gateway · Hertz]
  GW -->|Kitex/Thrift| V[video svc]
  GW --> I[interaction svc]
  GW --> F[feed svc]
  GW -->|client events| K[(Kafka)]
  F --> I
  F --> V
  F --> R[(Redis: indexes, pools, profiles, model)]
  V --> MV[(MySQL sl_video)]
  I --> MI[(MySQL sl_interaction)]
  V -. outbox .-> K
  I -. outbox .-> K
  K --> W[worker · FFmpeg]
  W -->|claim / heartbeat / complete| V
  W --> S3[(Object storage)]
  K --> ST[streamer: counters · indexer · joiner/trainer]
  ST --> R
  K --> CH[(ClickHouse)]
  Client -->|signed URLs: multipart upload, MP4 range reads| S3
```

## What it does

| Area | Implementation |
| --- | --- |
| Services | `gateway` (Hertz: JWT, token-bucket limits, validation) → `video`, `interaction`, `feed` (Kitex over TTHeader, Thrift IDL in [`idl/`](idl)) |
| Upload | Resumable S3 multipart straight from the browser; idempotency keys with body fingerprints; operation leases so storage calls never run inside DB transactions; lost-response recovery via HEAD |
| Transcoding | Kafka-driven Go workers; durable job table is the source of truth; **fenced leases** (monotonic `lease_version`) so a paused worker can never commit over its successor; bounded retries → dead letter; recovery sweep independent of Kafka offsets; single-decode FFmpeg pass to an MP4 ladder (+HEVC), `+faststart`, 2 s GOP |
| Delivery | Feed responses inline signed MP4 URLs per rendition (like a feed's `play_addr`); client picks a rendition by screen and network, preloads the next clip, reports time-to-first-frame and stalls |
| Events | Transactional outbox per service; relays share work with `FOR UPDATE SKIP LOCKED` and keep **per-key order** across retries; consumers dedupe by event ID |
| Engagement | Desired-state likes/follows; idempotent comments; counters in Redis written by a deduplicating consumer and **reconciled to exact counts** from MySQL |
| Following feed | Push to inboxes for ordinary creators, pull from outboxes for creators above a fan-out threshold |
| Recommendation | Parallel multi-channel recall (follow, itemCF co-visitation, interest, hot, boost/fresh pools, latest) → online multi-task ranker (finish/like/follow) → rerank (creator spacing, topic cap, exploration slots) → hydration. Seen-filter Bloom bitmaps; layered A/B bucketing |
| Online learning | Impressions log the exact features used at serving; a co-partitioned stream join with client events builds labels; FTRL learner with a collisionless table, frequency admission, TTL eviction; snapshots published every 30 s and hot-swapped by servers |
| Ops | OpenTelemetry tracing across Hertz→Kitex, Prometheus metrics per service (RPC, recall/stage latency, outbox lag, online AUC), health probes, Kubernetes manifests with HPA, PDB, NetworkPolicy and KEDA |

## Quick start

```bash
make up          # MySQL, Redis, Kafka, S3 (SeaweedFS) and all services
make smoke       # end-to-end: upload → transcode → review → recommend → play → engage
go run ./cmd/seed  # publish the sample clips (make samples first)
```

Gateway: `http://localhost:18080/v1`. Tokens are delegated by the identity provider (COAN);
see [docs/DEPLOY.md](docs/DEPLOY.md#identity).

## Tests

```bash
make test              # unit tests, race detector
make test-integration  # against real MySQL/Redis: concurrency invariants
go run ./cmd/replay -log … -videos …   # offline ranker evaluation on KuaiRand
./bin/loadgen run -users 2000 -concurrency 100 -duration 10m
```

Results and method: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Layout

```
idl/            Thrift contracts          cmd/        one binary per service + tools
internal/video  uploads, jobs, catalog    internal/feed      recall, rank, rerank
internal/interaction likes, follows, counters  internal/recsys  model, store, experiments
internal/media  transcoding pipeline      internal/streamer  stream processing + training
internal/gateway HTTP edge                internal/platform  db, outbox, mq, obs, objstore
deploy/         compose, k8s, ClickHouse  docs/       architecture, deploy, benchmarks
```
