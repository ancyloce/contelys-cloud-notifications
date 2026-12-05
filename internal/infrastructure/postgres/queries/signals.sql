-- name: NotificationDeliveriesByState :many
-- The notification deliveries by state, which the signals report at each scrape.
SELECT state, count(*) AS notification_deliveries FROM notification_delivery GROUP BY state;

-- name: OldestWaits :one
-- How long the oldest READY notification delivery has waited since its notification was accepted,
-- and how long the oldest UNCERTAIN one has been uncertain, in seconds, or 0 without one. Each age
-- is read on the clock that stamped its start: accepted_at on an instance's clock, which
-- instance_now reads, and final_at on the database's, whose trigger stamps it.
SELECT
    coalesce(extract(epoch FROM sqlc.arg(instance_now)::timestamptz - (
        SELECT min(n.accepted_at) FROM notification_delivery d JOIN notification n ON n.id = d.notification_id
        WHERE d.state = 'READY')), 0)::float8 AS oldest_ready,
    coalesce(extract(epoch FROM now() - (
        SELECT min(final_at) FROM notification_delivery WHERE state = 'UNCERTAIN')), 0)::float8 AS oldest_uncertain;
