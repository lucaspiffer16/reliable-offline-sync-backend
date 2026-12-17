-- +goose Up
CREATE TABLE orders (
  uid             text PRIMARY KEY,
  version         bigint NOT NULL CHECK (version >= 1),
  status          text NOT NULL DEFAULT 'confirmed',
  payload         jsonb NOT NULL,
  last_request_id text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX orders_updated_at_uid_idx ON orders (updated_at, uid);

CREATE TABLE tombstones (
  uid        text PRIMARY KEY,
  deleted_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX tombstones_deleted_at_uid_idx ON tombstones (deleted_at, uid);

CREATE TABLE sync_requests (
  request_id      text PRIMARY KEY,
  payload_hash    text NOT NULL,
  committed_uids  jsonb NOT NULL,
  response_status text NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sync_requests_created_at_idx ON sync_requests (created_at);

CREATE TABLE media_assets (
  file_key                 text PRIMARY KEY,
  record_uid               text NOT NULL,
  original_name            text NOT NULL,
  content_type             text NOT NULL,
  size_bytes               bigint NOT NULL CHECK (size_bytes > 0),
  checksum                 text,
  processing_status        text NOT NULL CHECK (processing_status IN
                            ('authorized','validated','processing','ready','failed')),
  processing_failure_reason text,
  derived_keys             jsonb NOT NULL DEFAULT '{}'::jsonb,
  authorization_expires_at timestamptz NOT NULL,
  confirmed_at             timestamptz,
  queued_at                timestamptz,
  created_at               timestamptz NOT NULL DEFAULT now(),
  updated_at               timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX media_assets_record_uid_idx ON media_assets (record_uid);
CREATE INDEX media_assets_status_updated_idx ON media_assets (processing_status, updated_at);

-- +goose Down
DROP TABLE media_assets;
DROP TABLE sync_requests;
DROP TABLE tombstones;
DROP TABLE orders;
