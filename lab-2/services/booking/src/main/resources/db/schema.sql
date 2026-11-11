CREATE TABLE IF NOT EXISTS bookings (
    id          uuid PRIMARY KEY,
    charger_id  text          NOT NULL,
    driver_id   text          NOT NULL,
    start_at    timestamptz   NOT NULL,
    end_at      timestamptz   NOT NULL,
    status      text          NOT NULL,
    quote_total numeric(10,2) NOT NULL,
    currency    text          NOT NULL,
    created_at  timestamptz   NOT NULL DEFAULT now(),
    updated_at  timestamptz   NOT NULL DEFAULT now()
);
