CREATE TABLE IF NOT EXISTS likes (
  video_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  user_id BIGINT NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (video_id, user_id),
  KEY likes_by_user (user_id, created_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS follows (
  user_id BIGINT NOT NULL,
  creator_id BIGINT NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (user_id, creator_id),
  KEY follows_by_creator (creator_id, user_id),
  KEY follows_recent (user_id, created_at),
  CONSTRAINT follows_not_self CHECK (user_id <> creator_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS comments (
  id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  video_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  author_id BIGINT NOT NULL,
  author_username VARCHAR(150) NOT NULL DEFAULT '',
  author_display_name VARCHAR(150) NOT NULL DEFAULT '',
  author_avatar VARCHAR(500) NOT NULL DEFAULT '',
  body VARCHAR(1200) NOT NULL,
  idempotency_key VARCHAR(80) NOT NULL,
  fingerprint CHAR(64) CHARACTER SET ascii NOT NULL,
  created_at DATETIME(6) NOT NULL,
  removed_at DATETIME(6) NULL,
  UNIQUE KEY comments_idempotency (author_id, idempotency_key),
  KEY comments_by_video (video_id, created_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS reports (
  video_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  reporter_id BIGINT NOT NULL,
  reason VARCHAR(500) NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (video_id, reporter_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Exact counts, recomputed from the rows above by the reconciler. Redis holds the hot copy.
CREATE TABLE IF NOT EXISTS video_stats (
  video_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  likes BIGINT NOT NULL DEFAULT 0,
  comments BIGINT NOT NULL DEFAULT 0,
  reconciled_at DATETIME(6) NOT NULL
) ENGINE=InnoDB;
