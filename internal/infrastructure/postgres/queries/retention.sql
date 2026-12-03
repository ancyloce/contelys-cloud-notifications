-- name: DeleteExpiredReplyTexts :exec
-- Deletes the reply texts of the send attempts of each notification delivery that reached its final
-- state before the time that the retention of personal data gives, since a mail server may repeat
-- the address in them. A notification delivery whose address is gone already can still hold one: a
-- late reply that settles an uncertain send records its text after its address was deleted.
UPDATE send_attempt a SET reply_text = NULL
FROM notification_delivery d
WHERE a.notification_delivery_id = d.id AND a.reply_text IS NOT NULL
  AND d.final_at <= sqlc.arg(personal_data_before)::timestamptz;

-- name: DeleteExpiredAddresses :execrows
-- Deletes the address of each notification delivery that reached its final state before the time
-- that the retention of personal data gives.
UPDATE notification_delivery SET address = NULL
WHERE address IS NOT NULL AND final_at <= sqlc.arg(personal_data_before)::timestamptz;

-- name: DeleteExpiredVariables :execrows
-- Deletes the variables of each notification whose notification deliveries all reached their final
-- state before the time that the retention of personal data gives. Each reached it after the
-- notification's acceptance, so only a notification accepted before then is read.
UPDATE notification n SET variables = NULL
WHERE n.variables IS NOT NULL AND n.accepted_at <= sqlc.arg(personal_data_before)::timestamptz
  AND NOT EXISTS (
      SELECT 1 FROM notification_delivery d
      WHERE d.notification_id = n.id AND (d.final_at IS NULL OR d.final_at > sqlc.arg(personal_data_before)::timestamptz)
  );

-- name: DeleteExpiredNotifications :execrows
-- Deletes, with their notification deliveries and send attempts, the notifications accepted before
-- the time that the retention of identities gives, whose notification deliveries all reached their
-- final state before the time that the retention of personal data gives.
DELETE FROM notification n
WHERE n.accepted_at <= sqlc.arg(identities_before)::timestamptz AND n.accepted_at <= sqlc.arg(personal_data_before)::timestamptz
  AND NOT EXISTS (
      SELECT 1 FROM notification_delivery d
      WHERE d.notification_id = n.id AND (d.final_at IS NULL OR d.final_at > sqlc.arg(personal_data_before)::timestamptz)
  );
