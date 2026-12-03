-- name: RecoverNotificationDeliveries :many
-- Records every notification delivery in one of the states in the state given, at a new revision
-- so that no run claims it on the one it read, and returns each with the state that it had.
WITH held AS (
    SELECT id, state FROM notification_delivery WHERE state = ANY(sqlc.arg(states)::text[]) FOR UPDATE
)
UPDATE notification_delivery d
SET state = sqlc.arg(state), revision = d.revision + 1
FROM held
WHERE d.id = held.id
RETURNING d.id, held.state AS was;

-- name: CloseOpenAttempts :exec
-- Writes the outcome of the open send attempt of each notification delivery, keeping its
-- Message-ID and leaving its SMTP phase unknown.
UPDATE send_attempt
SET outcome = sqlc.arg(outcome), ended_at = sqlc.arg(ended_at)
WHERE notification_delivery_id = ANY(sqlc.arg(notification_deliveries)::uuid[]) AND outcome IS NULL;

-- name: InsertAudit :one
-- Records the audit of an operator command that writes.
INSERT INTO audit (operator, command, arguments, reason, recorded_at)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, recorded_at;
