CREATE TABLE IF NOT EXISTS outbox (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  event_id CHAR(36) CHARACTER SET ascii NOT NULL,
  topic VARCHAR(80) NOT NULL,
  msg_key VARCHAR(80) NOT NULL,
  payload JSON NOT NULL,
  created_at DATETIME(6) NOT NULL,
  available_at DATETIME(6) NOT NULL,
  claim_token CHAR(36) CHARACTER SET ascii NULL,
  claim_expires_at DATETIME(6) NULL,
  attempts INT UNSIGNED NOT NULL DEFAULT 0,
  delivered_at DATETIME(6) NULL,
  UNIQUE KEY outbox_event_id (event_id),
  KEY outbox_pending (delivered_at, available_at, id),
  KEY outbox_key_order (msg_key, delivered_at, id)
) ENGINE=InnoDB
