-- name: NotificationExists :one
-- Whether a notification exists for the producer and the event identifier, which recognizes a
-- repeated event after the inbox has forgotten it.
SELECT EXISTS (SELECT 1 FROM notification WHERE producer = $1 AND event_id = $2);

-- name: InsertNotification :execrows
-- Inserts a notification, unless one exists for its producer and event identifier: a concurrent
-- consumer that loses the race treats the event as a repeat.
INSERT INTO notification (id, producer, event_id, event_type, template_key, template_version, template_locale,
                          template_digest, variables, accepted_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (producer, event_id) DO NOTHING;

-- name: InsertNotificationDelivery :exec
INSERT INTO notification_delivery (id, notification_id, recipient_kind, recipient_id, address, channel, state,
                                   next_attempt_at, expires_at)
VALUES ($1, $2, $3, $4, $5, 'EMAIL', $6, $7, $8);
