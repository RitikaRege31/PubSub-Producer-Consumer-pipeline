CREATE DATABASE IF NOT EXISTS pubsub_app;
USE pubsub_app;

-- Stores processed message IDs (idempotency)
CREATE TABLE IF NOT EXISTS processed_messages (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  item_id VARCHAR(128) NOT NULL,
  message_id VARCHAR(128) NOT NULL,
  ordering_key VARCHAR(128) NULL,
  producer_id VARCHAR(64) NULL,
  trace_id VARCHAR(128) NULL,
  processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uq_item_id (item_id),
  UNIQUE KEY uq_message_id (message_id)
);

-- Stores the actual payload (business table)
CREATE TABLE IF NOT EXISTS items (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  item_id VARCHAR(128) NOT NULL,
  payload_json JSON NOT NULL,
  schema_version VARCHAR(16) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE KEY uq_items_item_id (item_id)
);

-- Stores failures (DLQ-like persistence)
CREATE TABLE IF NOT EXISTS failed_messages (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  item_id VARCHAR(128) NULL,
  message_id VARCHAR(128) NULL,
  error_type VARCHAR(64) NOT NULL,
  error_message TEXT NOT NULL,
  payload_json JSON NULL,
  delivery_attempt INT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

