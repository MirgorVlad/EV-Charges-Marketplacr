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

-- Fault injection: a hold for a driver whose id starts with 'fault-' cannot be written, so the
-- consumer's transaction fails. Voided rows (compensation) are still allowed.
CREATE OR REPLACE FUNCTION payments_fault_injection() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.driver_id LIKE 'fault-%' AND NEW.status <> 'Voided' THEN
    RAISE EXCEPTION 'simulated write failure: payment account % is unavailable', NEW.driver_id;
  END IF;
  RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER payments_fault_injection BEFORE INSERT ON payments
    FOR EACH ROW EXECUTE FUNCTION payments_fault_injection();
