-- Run as the VPS database owner after creating traffic_yolo with a fresh password.
-- Set the password interactively with psql \password; never put it in this file.
-- The worker only reads dedup receipts and enqueues counts/dead letters.
GRANT CONNECT ON DATABASE traffic_platform TO traffic_yolo;
GRANT USAGE ON SCHEMA public TO traffic_yolo;
GRANT SELECT ON image_count_records TO traffic_yolo;
GRANT INSERT, SELECT ON outbox, dead_letters TO traffic_yolo;
