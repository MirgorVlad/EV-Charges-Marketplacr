CREATE TABLE IF NOT EXISTS payments (
    id         uuid PRIMARY KEY,
    booking_id uuid          NOT NULL UNIQUE,
    driver_id  text          NOT NULL,
    amount     numeric(10,2) NOT NULL,
    currency   text          NOT NULL,
    status     text          NOT NULL,
    reason     text,
    created_at timestamptz   NOT NULL DEFAULT now(),
    updated_at timestamptz   NOT NULL DEFAULT now()
);
