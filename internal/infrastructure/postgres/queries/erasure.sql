-- name: EraseReplyTexts :exec
-- Deletes the reply texts of the send attempts of every notification delivery of the recipient,
-- since a mail server may repeat the address in them.
UPDATE send_attempt a SET reply_text = NULL
FROM notification_delivery d
WHERE a.notification_delivery_id = d.id AND a.reply_text IS NOT NULL
  AND d.recipient_kind = sqlc.arg(recipient_kind) AND d.recipient_id = sqlc.arg(recipient_id);

-- name: EraseAddresses :exec
-- Deletes the address of every notification delivery of the recipient, and gives each one in the
-- state from_state the state to_state, at a new revision, as the domain's erasure names them. Each
-- expression reads the row as it was.
UPDATE notification_delivery
SET address  = NULL,
    state    = CASE WHEN state = sqlc.arg(from_state)::text THEN sqlc.arg(to_state)::text ELSE state END,
    revision = CASE WHEN state = sqlc.arg(from_state)::text THEN revision + 1 ELSE revision END
WHERE recipient_kind = sqlc.arg(recipient_kind) AND recipient_id = sqlc.arg(recipient_id)
  AND (address IS NOT NULL OR state = sqlc.arg(from_state)::text);
