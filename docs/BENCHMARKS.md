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

Raw output of every run is in `bench/`.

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

### Run 2: after the stream and Redis fixes (open loop, 2 min per rate)

```
== 50 rps (open loop, 2 min)
min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%
  1      50  15.5ms  211.9ms  562.9ms   0.00       24.9       26.0    2.9
  2      50  8.7ms   39.9ms  154.5ms   0.00       28.2       27.4    3.3
== 100 rps (open loop, 2 min)
min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%
  1     100  14.2ms  173.7ms  539.5ms   0.00       29.1       27.7    3.3
  2     100  95.9ms  1.048s  1.9875s   0.00       34.1       30.4    3.6
== 150 rps (open loop, 2 min)
min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%
  1     149  376.8ms  760.7ms  1.0197s   0.00       25.8       25.6    2.9
  2     150  389.7ms  1.9422s  3.522s   2.04       26.7       26.4    3.1
```

### Run 3: 10 minutes at 50 sessions/s

```
min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%
  1      50  2.1915s  7.649s  8.8466s  17.47       25.7       25.8    3.1
  2      50  608.1ms  5.7739s  7.5005s   4.64       24.7       26.0    3.0
  3      50  396.9ms  1.4279s  2.3998s   0.00       27.4       26.7    2.9
  4      50  470.1ms  1.8949s  3.056s   2.12       30.5       28.7    3.1
  5      50  570.6ms  4.6703s  5.7316s   3.95       29.7       28.5    3.2
  6      50  295.8ms  1.8189s  2.8482s   0.43       33.5       30.2    3.6
  7      50  536.9ms  2.8774s  4.121s   1.01       34.2       30.5    3.7
  8      47  512.6ms  2.6307s  3.394s   1.27       35.3       31.0    3.9
  9      52  6.2849s  8.6238s  14.1877s  74.61       36.8       31.6    5.3
 10      51  663.9ms  6.6051s  7.4489s   6.31       36.3       32.2    3.8
done: 29677 sessions
shortloop_online_auc{task="finish"} 0.6067583869706542
shortloop_online_auc{task="follow"} 0.5807796957937463
shortloop_online_auc{task="like"} 0.5578707844507578
shortloop_training_samples_total 72886
shortloop_requests_shed_total 0
```

Personalisation is learned online: the favourite-topic share rose from 25.7% to 36.8% and
completion from 25.8% to 32.2%. Latency still spiked. Service logs showed Kitex clients
re-dialing (`get connection error: dial … lookup`) on most calls: the default long-connection
pool keeps 10 idle connections per address, below the feed's concurrent RPC fan-out, so
connections were closed after use and re-dialed (with a DNS lookup) under load. The host was
also swapping (13 GB swap in use on 8 GB RAM).

### Run 4: after sizing the Kitex connection pool (open loop, 3 min per rate)

```
== 50 rps (open loop, 3 min)
min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%
  1      50  14.2ms  218.9ms  602ms    0.00       28.3       27.3    3.4
  2      50  26.5ms  241.1ms  358.8ms   0.00       31.4       28.9    3.3
  3      50  10.4ms  93.5ms  279.1ms   0.00       35.4       31.1    3.6
== 80 rps (open loop, 3 min)
min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%
  1      80  167.3ms  592.1ms  795.6ms   0.00       28.6       27.7    3.2
  2      80  144.1ms  566.3ms  865.1ms   0.00       33.6       30.4    3.6
  3      80  205ms   561ms   733.1ms   0.00       36.9       32.1    3.8
```

| Rate (sessions/s) | Feed p50 | p95 | p99 | Errors |
| --- | --- | --- | --- | --- |
| 50 | 10–27 ms | 94–241 ms | 279–602 ms | 0% |
| 80 | 144–205 ms | 561–592 ms | 733–865 ms | 0% |

A session is one recommend request, one batch of ~10 client events, and likes/follows at the
simulated rates: about 2.3 HTTP requests and ~18 Kafka records (events + impressions) per
session. 80 sessions/s saturates this laptop: every container, Kafka, MySQL and the load
generator share 8 cores and 8 GB RAM. Capacity on real hardware has not been measured.

Across consecutive runs with the same simulated population, the favourite-topic share of
served videos rose from 24.9% (first minute, no learning) to 36.9%, and the completion rate
from 25.6% to 32.1%. The online AUC for finish was 0.61 at the end of run 3. These are
simulation results: they show the learning loop works end to end, not real-user lift.

## 4. Offline ranker evaluation (KuaiRand)

`go run ./cmd/replay -log <log_standard…_1k.csv> -videos <video_features_basic_1k.csv>`

Progressive validation over the time-ordered log after a 20% warm-up, compared with a
popularity-only baseline using the same learner. Download the dataset from
https://kuairand.com and record the output here; no numbers are published until it has
been run on the real data.
