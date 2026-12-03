CREATE TABLE IF NOT EXISTS users (
  id BIGINT PRIMARY KEY,
  username VARCHAR(150) NOT NULL,
  display_name VARCHAR(150) NOT NULL DEFAULT '',
  avatar VARCHAR(500) NOT NULL DEFAULT '',
  updated_at DATETIME(6) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS videos (
  id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  creator_id BIGINT NOT NULL,
  title VARCHAR(160) NOT NULL,
  description VARCHAR(2000) NOT NULL DEFAULT '',
  category VARCHAR(16) NOT NULL,
  language VARCHAR(12) NOT NULL,
  state VARCHAR(20) NOT NULL,
  generation INT UNSIGNED NOT NULL DEFAULT 1,
  source_key VARCHAR(240) NOT NULL,
  source_etag VARCHAR(128) NOT NULL DEFAULT '',
  source_bytes BIGINT NOT NULL,
  duration_ms INT NOT NULL DEFAULT 0,
  width INT NOT NULL DEFAULT 0,
  height INT NOT NULL DEFAULT 0,
  output_prefix VARCHAR(300) NOT NULL DEFAULT '',
  renditions JSON NULL,
  quality JSON NULL,
  published_at DATETIME(6) NULL,
  reviewed_by BIGINT NULL,
  review_note VARCHAR(500) NOT NULL DEFAULT '',
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  -- MySQL has no partial indexes: a stored generated column is NULL unless published,
  -- so the feed indexes only contain live videos.
  live_at DATETIME(6) AS (IF(state = 'published', published_at, NULL)) STORED,
  UNIQUE KEY videos_source_key (source_key),
  KEY videos_live (live_at, id),
  KEY videos_category_live (category, live_at, id),
  KEY videos_creator (creator_id, created_at, id),
  KEY videos_review (state, updated_at, id),
  CONSTRAINT videos_source_positive CHECK (source_bytes > 0),
  CONSTRAINT videos_published_dated CHECK (state <> 'published' OR published_at IS NOT NULL)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS upload_sessions (
  video_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  creator_id BIGINT NOT NULL,
  idempotency_key VARCHAR(80) NOT NULL,
  fingerprint CHAR(64) CHARACTER SET ascii NOT NULL,
  upload_id VARCHAR(1024) NOT NULL DEFAULT '',
  content_type VARCHAR(64) NOT NULL,
  part_size INT NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  operation_token CHAR(36) CHARACTER SET ascii NULL,
  operation_expires_at DATETIME(6) NULL,
  completed_at DATETIME(6) NULL,
  aborted_at DATETIME(6) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  UNIQUE KEY upload_idempotency (creator_id, idempotency_key),
  KEY upload_expiry (expires_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS processing_jobs (
  id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  video_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  generation INT UNSIGNED NOT NULL,
  state VARCHAR(16) NOT NULL,
  attempts INT UNSIGNED NOT NULL DEFAULT 0,
  lease_version BIGINT UNSIGNED NOT NULL DEFAULT 0,
  lease_expires_at DATETIME(6) NULL,
  available_at DATETIME(6) NOT NULL,
  last_enqueued_at DATETIME(6) NOT NULL,
  error_code VARCHAR(80) NOT NULL DEFAULT '',
  finished_at DATETIME(6) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  UNIQUE KEY job_generation (video_id, generation),
  KEY job_schedule (state, available_at),
  KEY job_leases (state, lease_expires_at)
) ENGINE=InnoDB;
