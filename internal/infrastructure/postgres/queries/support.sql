-- name: SupportNotification :one
-- A notification as the operator commands show it: whether it still holds its variables, never what
-- they are.
SELECT id, producer, event_id, event_type, template_key, template_version, template_locale, template_digest,
       accepted_at, (variables IS NOT NULL)::boolean AS variables_held
FROM notification
WHERE id = $1;

-- name: SupportNotificationOfEvent :one
-- The notification of the producer's event.
SELECT id FROM notification WHERE producer = $1 AND event_id = $2;

-- name: SupportNotificationDeliveries :many
-- The notification deliveries of a notification: whether each still holds its address, never what
-- it is.
SELECT id, recipient_kind, recipient_id, channel, state, next_attempt_at, expires_at, final_at,
       (address IS NOT NULL)::boolean AS address_held
FROM notification_delivery
WHERE notification_id = $1
ORDER BY recipient_kind, recipient_id;

-- name: SupportSendAttempts :many
-- The send attempts of a notification's notification deliveries: whether each still holds its reply
-- text, in which a mail server may repeat the recipient's address, never what it is.
SELECT a.notification_delivery_id, a.attempt, a.started_at, a.ended_at, a.outcome, a.smtp_phase, a.reply_code,
       a.message_id, (a.reply_text IS NOT NULL)::boolean AS reply_text_held
FROM send_attempt a
JOIN notification_delivery d ON d.id = a.notification_delivery_id
WHERE d.notification_id = $1
ORDER BY a.notification_delivery_id, a.attempt;

-- name: SupportRecipientNotifications :many
-- The notification deliveries of a recipient, a principal or an invitation, newest notification
-- first.
SELECT n.id AS notification, n.accepted_at, n.template_key, d.id AS notification_delivery, d.state
FROM notification_delivery d
JOIN notification n ON n.id = d.notification_id
WHERE d.recipient_id = $1
ORDER BY n.accepted_at DESC, n.id;
