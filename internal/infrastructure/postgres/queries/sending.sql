-- name: PendingNotificationDelivery :one
-- A notification delivery with what its notification froze for it.
SELECT d.id, d.recipient_kind, d.recipient_id, d.address, d.state, d.revision, d.next_attempt_at, d.expires_at,
       n.template_key, n.template_version, n.template_locale, n.template_digest, n.variables,
       a.attempt, a.started_at, a.message_id
FROM notification_delivery d
JOIN notification n ON n.id = d.notification_id
LEFT JOIN send_attempt a ON a.notification_delivery_id = d.id AND a.outcome IS NULL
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
-- Opens the next send attempt of a notification delivery, without an outcome, with the Message-ID of
-- the message it submits, so that an attempt that a rescued job records uncertain keeps it.
INSERT INTO send_attempt (notification_delivery_id, attempt, started_at, message_id)
SELECT sqlc.arg(notification_delivery)::uuid, coalesce(max(attempt), 0) + 1, sqlc.arg(started_at)::timestamptz,
       sqlc.arg(message_id)::text
FROM send_attempt
WHERE notification_delivery_id = sqlc.arg(notification_delivery)::uuid
RETURNING attempt;

-- name: HoldSendAttempt :one
-- Reads the outcome of a send attempt and the state of its notification delivery, and holds both rows
-- until the transaction ends.
SELECT a.outcome, d.state
FROM send_attempt a
JOIN notification_delivery d ON d.id = a.notification_delivery_id
WHERE a.notification_delivery_id = sqlc.arg(notification_delivery) AND a.attempt = sqlc.arg(attempt)
FOR UPDATE;

-- name: CloseAttempt :exec
-- Writes the outcome of a send attempt, keeping the Message-ID that its claim stored.
UPDATE send_attempt
SET ended_at = sqlc.arg(ended_at), smtp_phase = sqlc.arg(smtp_phase), reply_code = sqlc.arg(reply_code),
    reply_text = sqlc.arg(reply_text), outcome = sqlc.arg(outcome),
    message_id = coalesce(sqlc.narg(message_id), message_id)
WHERE notification_delivery_id = sqlc.arg(notification_delivery) AND attempt = sqlc.arg(attempt);

-- name: RecordNotificationDeliveryState :exec
-- Writes the state that a recorded outcome gives a notification delivery, and its next due time.
UPDATE notification_delivery
SET state = sqlc.arg(state), revision = revision + 1, next_attempt_at = sqlc.arg(next_attempt_at)
WHERE id = sqlc.arg(id);
