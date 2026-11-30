-- name: PendingNotificationDelivery :one
-- A notification delivery with what its notification froze for it.
SELECT d.id, d.recipient_kind, d.recipient_id, d.address, d.state, d.revision, d.next_attempt_at, d.expires_at,
       n.template_key, n.template_version, n.template_locale, n.template_digest, n.variables
FROM notification_delivery d
JOIN notification n ON n.id = d.notification_id
WHERE d.id = $1;

-- name: SettleReadyNotificationDelivery :execrows
-- Moves a READY notification delivery at its revision to a final state.
UPDATE notification_delivery
SET state = sqlc.arg(state), revision = revision + 1
WHERE id = sqlc.arg(id) AND revision = sqlc.arg(revision) AND state = 'READY';

-- name: ClaimNotificationDelivery :execrows
-- Moves a READY notification delivery at its revision to SENDING.
UPDATE notification_delivery
SET state = 'SENDING', revision = revision + 1
WHERE id = sqlc.arg(id) AND revision = sqlc.arg(revision) AND state = 'READY';

-- name: OpenAttempt :one
-- Opens the next send attempt of a notification delivery, without an outcome.
INSERT INTO send_attempt (notification_delivery_id, attempt, started_at)
SELECT sqlc.arg(notification_delivery)::uuid, coalesce(max(attempt), 0) + 1, sqlc.arg(started_at)::timestamptz
FROM send_attempt
WHERE notification_delivery_id = sqlc.arg(notification_delivery)::uuid
RETURNING attempt;

-- name: CloseAttempt :execrows
-- Writes the outcome of an open send attempt.
UPDATE send_attempt
SET ended_at = sqlc.arg(ended_at), smtp_phase = sqlc.arg(smtp_phase), reply_code = sqlc.arg(reply_code),
    reply_text = sqlc.arg(reply_text), outcome = sqlc.arg(outcome), message_id = sqlc.arg(message_id)
WHERE notification_delivery_id = sqlc.arg(notification_delivery) AND attempt = sqlc.arg(attempt) AND outcome IS NULL;

-- name: SettleSendingNotificationDelivery :execrows
-- Moves a SENDING notification delivery to the state that its send attempt's outcome gives.
UPDATE notification_delivery
SET state = sqlc.arg(state), revision = revision + 1, next_attempt_at = sqlc.arg(next_attempt_at)
WHERE id = sqlc.arg(id) AND state = 'SENDING';
