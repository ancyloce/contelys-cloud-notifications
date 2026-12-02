-- The retention periods (Notifications' detailed design, section 04): the time at which each
-- notification delivery reached its final state, from which the retention of personal data counts,
-- and the indexes of the periodic job that applies both periods. A trigger keeps that time, so that
-- every write of a state keeps it, also one that an older instance makes during a rolling upgrade
-- (ADR 0032), and also the erasure and the recovery after a restore. UNCERTAIN counts as final: it
-- is never sent again. A late reply that settles it as ACCEPTED or REFUSED sets the time again, so
-- that the retention of personal data counts from the later state.

-- +goose Up
ALTER TABLE notification_delivery ADD COLUMN final_at timestamptz;

-- A notification delivery that reached its final state before this migration counts from now.
UPDATE notification_delivery SET final_at = now() WHERE state NOT IN ('READY', 'SENDING');

-- +goose StatementBegin
CREATE FUNCTION notification_delivery_final_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('READY', 'SENDING') THEN
        NEW.final_at := NULL;
    ELSIF TG_OP = 'INSERT' OR NEW.state IS DISTINCT FROM OLD.state THEN
        NEW.final_at := now();
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd

CREATE TRIGGER notification_delivery_final_at BEFORE INSERT OR UPDATE OF state ON notification_delivery
    FOR EACH ROW EXECUTE FUNCTION notification_delivery_final_at();

-- The periodic job reads the addresses still held by the time of the final state, and the
-- notifications by the time of their acceptance.
CREATE INDEX notification_delivery_held_address ON notification_delivery (final_at) WHERE address IS NOT NULL;
CREATE INDEX notification_accepted_at ON notification (accepted_at);

-- +goose Down
DROP INDEX notification_accepted_at;
DROP INDEX notification_delivery_held_address;
DROP TRIGGER notification_delivery_final_at ON notification_delivery;
DROP FUNCTION notification_delivery_final_at();
ALTER TABLE notification_delivery DROP COLUMN final_at;
