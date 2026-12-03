-- The erasure (Notifications' detailed design, section 03) finds every notification delivery of
-- the erased principal in the transaction of its inbox marker, and support lists a recipient's
-- notifications, both by the recipient's identifier. The index adds nothing that an older instance
-- would have to know, so it holds during a rolling upgrade (ADR 0032).

-- +goose Up
CREATE INDEX notification_delivery_recipient ON notification_delivery (recipient_id);

-- +goose Down
DROP INDEX notification_delivery_recipient;
