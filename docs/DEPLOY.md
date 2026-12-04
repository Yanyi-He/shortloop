# Deployment

## Local (Docker Compose)

Requirements: Docker with ~4 GB for containers, Go 1.26.

```bash
make up                      # builds images, starts MySQL, Redis, Kafka, SeaweedFS (S3) and all services
make samples && go run ./cmd/seed   # optional: publish 8 synthetic sample clips through the real pipeline
make smoke                   # end-to-end check through the public API
docker compose -f deploy/compose.yaml --profile analytics --profile observability up -d   # ClickHouse, Jaeger, Prometheus
```

| Endpoint | Address |
| --- | --- |
| Gateway API | `http://localhost:18080/v1` |
| S3 (signed URLs) | `http://localhost:19000` |
| Metrics | gateway `:19100`, feed `:19103`, streamer `:19104` (`/metrics`) |
| Jaeger / Prometheus / ClickHouse | `:16686` / `:19090` / `:18123` |

Set `OTEL_EXPORTER_OTLP_ENDPOINT=jaeger:4317` before `make up` to export traces.

## Identity

Shortloop has no user database. An identity provider (COAN) issues short-lived delegated
tokens and the gateway verifies them:

| Claim | Meaning |
| --- | --- |
| `iss` = `coan`, `aud` = `shortloop` | checked; tokens for other audiences are rejected |
| `sub` | numeric user id |
| `exp` | required, at most 30 minutes ahead |
| `name`, `display_name`, `avatar` | creator profile, projected into `sl_video.users` |
| `mod` | moderator rights (review queue, approve/reject/remove) |

HS256 with a dedicated 32-byte secret (`AUTH_HS256_SECRET`) or RS256 with a public key
(`AUTH_RS256_PUBLIC_KEY`, PEM). Prefer RS256 in production so the gateway holds no signing key.

### COAN integration

1. COAN backend: set `SHORTLOOP_TOKEN_SECRET` (same value as the gateway's `AUTH_HS256_SECRET`).
   `POST /api/v1/media/token` then issues 10-minute tokens to signed-in members.
2. COAN frontend: set `SHORTLOOP_API_URL` to the gateway (server-side only). The same-origin
   proxy `/api/media/*` attaches the token; the browser never sees it.
3. Object storage CORS must allow the COAN origin for `PUT` (part uploads, expose `ETag`) and
   `GET`/`HEAD` (playback): `CORS_ORIGINS=https://coan.example` for the local stack.

## Local Kubernetes (kind)

The production manifests on a three-node kind cluster (two worker nodes in different zones),
with in-cluster dependencies: Kafka through the Strimzi operator (`deploy/k8s/local/kafka`,
topics as `KafkaTopic` resources), MySQL, Redis and SeaweedFS as StatefulSets
(`deploy/k8s/local/infra`), plus KEDA and metrics-server. The overlay
`deploy/k8s/overlays/local` changes only sizing, endpoints, images and local-only secrets;
probes, security contexts, NetworkPolicies (enforced by kind's CNI), HPAs, PDBs and the KEDA
scaler are the production ones. CI runs this on every push (`e2e-k8s`).

```bash
make kind         # cluster, operators, dependencies, images, app (needs ~4 cores / 16 GB)
make kind-smoke   # the end-to-end smoke test through port-forwards
make kind-down
```

`.devcontainer/` sets up a GitHub Codespace (pick the 4-core machine) with Go, Docker,
kubectl and kind.

## Production (Kubernetes)

Manifests: `deploy/k8s/base` (Kustomize), overlay `deploy/k8s/overlays/production`.

```bash
docker build --target service -t ghcr.io/<you>/shortloop-service:v0.1.0 .
docker build --target worker  -t ghcr.io/<you>/shortloop-worker:v0.1.0 .
kubectl create namespace shortloop
kubectl -n shortloop create secret generic shortloop-secrets --from-env-file=prod.env   # from your secret manager
kubectl apply -k deploy/k8s/overlays/production
```

Stateful dependencies are managed services, not pods in this namespace:

| Dependency | AWS | Self-hosted |
| --- | --- | --- |
| MySQL 8 (two schemas, or two instances) | RDS / Aurora MySQL | Percona Operator |
| Redis | ElastiCache (cluster mode) | Redis Cluster or Apache Kvrocks |
| Kafka | MSK | Strimzi |
| Object storage + CDN | S3 + CloudFront (signed URLs) | MinIO/SeaweedFS + a CDN |
| ClickHouse | ClickHouse Cloud | Altinity Operator |

Point `MYSQL_ADDR`, `REDIS_ADDRS`, `KAFKA_BROKERS`, `S3_ENDPOINT`/`S3_PUBLIC_ENDPOINT` at them
in the ConfigMap. Create Kafka topics with replication factor 3 and 12 partitions
(`sl.video.jobs.v1`, `sl.video.lifecycle.v1`, `sl.video.deadletter.v1`, `sl.interaction.v1`,
`sl.client.events.v1`, `sl.feed.impressions.v1`); `sl.client.events.v1` and
`sl.feed.impressions.v1` must have the same partition count (the joiner relies on it).

Bucket rules: private bucket; lifecycle rules to abort incomplete multipart uploads after 2
days and delete `sources/` after 30 days; serve `processed/` through the CDN (paths are
immutable per job and lease version, so cache forever).

### Scaling

| Component | Scales on | Notes |
| --- | --- | --- |
| gateway, feed | CPU (HPA) | stateless; feed is the hot path |
| video, interaction | CPU (HPA) | bounded by MySQL; add read replicas for `MGetVideos` |
| worker | Kafka lag (KEDA) | ≤ partitions; CPU-bound, 2 cores per worker |
| streamer-core | partitions | counters + indexer; idempotent, any replica count ≤ partitions |
| trainer | single replica | owns the learner; checkpoint to Redis every 5 min |

### Runbook

| Symptom | Check | Action |
| --- | --- | --- |
| Uploads stuck in `queued` | `shortloop_outbox_oldest_pending_seconds`, worker lag | Kafka reachable? Recovery sweep re-enqueues every 15 s |
| Jobs failing | `shortloop_jobs_total{outcome}`; `sl.video.deadletter.v1` | Inspect `processing_jobs.error_code`; re-run by bumping `generation` |
| Counts look wrong | `cnt:dirty` size | Reconciler runs every 5 s; `SADD cnt:dirty <video>` forces a recount |
| Feed slow | `shortloop_recall_seconds{channel}`, `shortloop_feed_stage_seconds{stage}` | Slow channels are cut at 80 ms; check Redis latency |
| Ranking stale | `shortloop_online_auc{task}`, `shortloop_training_samples_total` | Trainer running? Events and impressions flowing? |
