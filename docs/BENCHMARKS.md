# Benchmarks

Every number here was measured on the hardware listed, with the commands shown. Nothing is
extrapolated. Single-node Docker Compose on a laptop is a correctness-and-shape test, not a
capacity claim for a cluster.

## Environment

See `bench/hardware.txt` (recorded at run time). All services, MySQL, Redis, Kafka and
SeaweedFS share the Docker Desktop VM.

## 1. Correctness under concurrency (integration tests, real MySQL 8.4 + Redis 7.4)

`make test-integration`

| Scenario | Result |
| --- | --- |
| 20 clients complete the same upload at once | 1 job, 1 job event, storage finalized once; 19 told to retry |
| 16 workers claim one job at once | exactly 1 lease |
| Worker paused past its lease; successor completes | stale heartbeat and completion rejected; retried completion idempotent |
| Job fails 3 times | video `failed`, exactly 1 dead letter |
| 23 videos paged 5 at a time, 4 published mid-paging, ties on timestamp | no repeats, no skips, snapshot respected |
| 4 outbox relays, 400 events, 8 keys, publishes failing for 2 keys | 400 delivered exactly once, every key in order |
| 30 concurrent likes by one user + 200 users | 201 rows, 201 events; counter 201 after double redelivery |
| Counter drift injected | reconciliation restores the exact count |
| 10 concurrent retries of one comment | 1 row |

## 2. End-to-end (`make smoke`)

Upload → transcode (360p/540p/720p) → review → publish → recommend → range read of the
fast-start MP4 → likes/comments counted once → partial event acceptance → removal disappears
from feeds. All checks pass.

## 3. Feed under load with simulated viewers

```bash
go run ./cmd/loadgen catalog -n 5000          # 5,000-video synthetic catalogue, 300 creators
JOIN_WINDOW=30s docker compose -f deploy/compose.yaml up -d streamer
go build -o bin/loadgen ./cmd/loadgen
./bin/loadgen run -users 2000 -concurrency 100 -duration 10m > bench/run-engage-10m.txt
```

Each simulated viewer has one favourite topic (of 4) and 5 favourite creators (of 300).
Completion probability is 0.65 for the favourite topic and 0.12 otherwise, and favourite
creators add to completion, like and follow rates. A viewer that ignores
personalisation would see its favourite topic about 25% of the time.

Results: see `bench/run-engage-10m.txt` and the summary below.

RESULTS_PLACEHOLDER

## 4. Offline ranker evaluation (KuaiRand)

`go run ./cmd/replay -log <log_standard…_1k.csv> -videos <video_features_basic_1k.csv>`

Progressive validation over the time-ordered log after a 20% warm-up, compared with a
popularity-only baseline using the same learner. Download the dataset from
https://kuairand.com and record the output here; no numbers are published until it has
been run on the real data.
