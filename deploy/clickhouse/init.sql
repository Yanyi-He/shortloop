-- Real-time analytics: ClickHouse consumes the client-event and impression topics directly.
-- ReplacingMergeTree on event_id absorbs Kafka redelivery.
CREATE DATABASE IF NOT EXISTS shortloop;

CREATE TABLE IF NOT EXISTS shortloop.events_queue (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'sl.client.events.v1',
  kafka_group_name = 'ch-events', kafka_format = 'JSONAsString', kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS shortloop.events (
  event_id String, viewer_key String, user_id Int64, request_id String, video_id String, kind LowCardinality(String),
  watched_ms Int64, duration_ms Int64, ttff_ms Int64, stall_ms Int64, rendition LowCardinality(String),
  occurred_at DateTime64(3), received_at DateTime64(3)
) ENGINE = ReplacingMergeTree ORDER BY (toDate(received_at), video_id, event_id) TTL toDateTime(received_at) + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS shortloop.events_mv TO shortloop.events AS
SELECT JSONExtractString(raw, 'event_id') AS event_id, JSONExtractString(raw, 'viewer_key') AS viewer_key,
  JSONExtractInt(raw, 'user_id') AS user_id, JSONExtractString(raw, 'request_id') AS request_id,
  JSONExtractString(raw, 'video_id') AS video_id, JSONExtractString(raw, 'kind') AS kind,
  JSONExtractInt(raw, 'watched_ms') AS watched_ms, JSONExtractInt(raw, 'duration_ms') AS duration_ms,
  JSONExtractInt(raw, 'ttff_ms') AS ttff_ms, JSONExtractInt(raw, 'stall_ms') AS stall_ms,
  JSONExtractString(raw, 'rendition') AS rendition,
  fromUnixTimestamp64Milli(JSONExtractInt(raw, 'occurred_at_ms')) AS occurred_at,
  fromUnixTimestamp64Milli(JSONExtractInt(raw, 'received_at_ms')) AS received_at
FROM shortloop.events_queue;

CREATE TABLE IF NOT EXISTS shortloop.impressions_queue (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'sl.feed.impressions.v1',
  kafka_group_name = 'ch-impressions', kafka_format = 'JSONAsString', kafka_num_consumers = 1;

CREATE TABLE IF NOT EXISTS shortloop.impressions (
  request_id String, viewer_key String, video_id String, position UInt8, source LowCardinality(String),
  score Float64, experiment LowCardinality(String), served_at DateTime64(3)
) ENGINE = ReplacingMergeTree ORDER BY (toDate(served_at), request_id, video_id) TTL toDateTime(served_at) + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS shortloop.impressions_mv TO shortloop.impressions AS
SELECT JSONExtractString(raw, 'request_id') AS request_id, JSONExtractString(raw, 'viewer_key') AS viewer_key,
  JSONExtractString(raw, 'video_id') AS video_id, toUInt8(JSONExtractInt(raw, 'position')) AS position,
  JSONExtractString(raw, 'source') AS source, JSONExtractFloat(raw, 'score') AS score,
  JSONExtractString(raw, 'experiment') AS experiment,
  fromUnixTimestamp64Milli(JSONExtractInt(raw, 'served_at_ms')) AS served_at
FROM shortloop.impressions_queue;
