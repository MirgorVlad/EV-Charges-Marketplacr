CREATE TABLE IF NOT EXISTS bookings (
    id            uuid PRIMARY KEY,
    charger_id    text          NOT NULL,
    driver_id     text          NOT NULL,
    start_at      timestamptz   NOT NULL,
    end_at        timestamptz   NOT NULL,
    status        text          NOT NULL,
    quote_total   numeric(10,2) NOT NULL,
    currency      text          NOT NULL,
    cancel_reason text,
    created_at    timestamptz   NOT NULL DEFAULT now(),
    updated_at    timestamptz   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS bookings_pending ON bookings (created_at) WHERE status = 'Pending';

CREATE TABLE IF NOT EXISTS saga_log (
    id         bigserial   PRIMARY KEY,
    booking_id uuid        NOT NULL,
    at         timestamptz NOT NULL DEFAULT clock_timestamp(),
    step       text        NOT NULL,
    detail     text
);
CREATE INDEX IF NOT EXISTS saga_log_booking ON saga_log (booking_id, id);
