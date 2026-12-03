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

### Run 1: before optimisation (closed loop, 100 workers, no think time)

```
min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%
  1     217  316.2ms  823.4ms  1.3657s   0.00       24.9       25.6    2.8
  2     142  440.2ms  1.2665s  2.3361s   0.61       25.1       25.7    2.9
  3      69  652.4ms  1.9368s  3.5441s   8.61       26.3       25.9    3.0
  4      58  886.5ms  2.6884s  3.1016s  15.16       25.9       26.0    2.9
  5      88  569.8ms  1.7976s  2.6686s   7.25       25.3       26.2    2.9
  6      36  988.5ms  2.7546s  3.5375s  17.68       24.9       25.3    3.2
  7      37  1.4393s  3.0479s  3.7579s  30.28       25.6       25.7    3.3
  8      25  2.0339s  3.9966s  4.1896s  75.73       25.8       26.4    2.5
done: 42665 sessions
```

Throughput fell and errors reached 75% by minute 8. No personalisation was learned (favourite
topic stayed at ~25%). Diagnosis from service metrics and the Redis slow log:

| Bottleneck | Evidence | Fix | After |
| --- | --- | --- | --- |
| Stream processor: one Kafka commit and several sequential Redis calls per message | joiner 4,213 messages in ~6 min (~12/s) at 7% CPU; Kafka 229% CPU; 313 training samples | micro-batches of ≤500 messages / 200 ms, constant number of pipelined Redis round trips, one commit per batch | ~7,100 msg/s; 20.9k samples in 2 min |
| Reconnect storm | `dial tcp: lookup redis: i/o timeout` in gateway/feed logs; 300 ms Redis read timeout closed connections under load | 1 s read timeout, pool sized for pipelines; recall budget enforced in the app instead of via Redis deadlines | no dial errors |
| `ZRANDMEMBER key 30` on 5,000-member pools | slow log: 10–16 ms per call, twice per request, blocking single-threaded Redis | random-offset `ZRANGE` slice | not in slow log |
| Seen filter: ~1,600 `BITFIELD` sub-commands per request | `cmdstat_bitfield` 600 µs/call, largest Redis CPU consumer | `GET` the day bitmaps (16 KB) and test bits in Go | 3 `GET`s per request |
| Docker VM disk full | Kafka `Error processing append operation`; all event writes 503 | trimmed build cache; local retention caps on high-volume topics | — |

Idle feed latency after the Redis fixes: p50 16 ms, p90 40 ms (30 sequential requests).

RESULTS_AFTER

## 4. Offline ranker evaluation (KuaiRand)

`go run ./cmd/replay -log <log_standard…_1k.csv> -videos <video_features_basic_1k.csv>`

Progressive validation over the time-ordered log after a 20% warm-up, compared with a
popularity-only baseline using the same learner. Download the dataset from
https://kuairand.com and record the output here; no numbers are published until it has
been run on the real data.
