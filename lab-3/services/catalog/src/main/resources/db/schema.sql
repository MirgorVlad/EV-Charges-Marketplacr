CREATE TABLE IF NOT EXISTS chargers (
    id             text PRIMARY KEY,
    host_id        text          NOT NULL,
    title          text          NOT NULL,
    address        text          NOT NULL,
    connector_type text          NOT NULL,
    power_kw       numeric(6,1)  NOT NULL,
    tariff_per_kwh numeric(8,2)  NOT NULL,
    status         text          NOT NULL DEFAULT 'Available',
    updated_at     timestamptz   NOT NULL DEFAULT now()
);
