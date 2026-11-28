-- Watermark table used by the producer (database mystore, schema app).
-- It records how far the producer has read app.orders, so each poll pulls only
-- orders created after the last batch that Kafka acknowledged.
-- Run once, after eCommerce Orders/db/eCommerce.sql has created the app tables.

CREATE TABLE IF NOT EXISTS app.etl_watermark (
    source_table      VARCHAR(100)  PRIMARY KEY,
    watermark_column  VARCHAR(100)  NOT NULL,
    last_watermark    TIMESTAMPTZ   NOT NULL DEFAULT '1900-01-01 00:00:00+00',
    last_run_at       TIMESTAMPTZ,
    rows_pulled       INT,
    updated_at        TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- The producer reads the row for source_table 'orders' and expects watermark_column = 'created_at'.
-- Starting at 1900-01-01 means the first run sends every order already in the table.
INSERT INTO app.etl_watermark (source_table, watermark_column)
VALUES ('orders', 'created_at')
ON CONFLICT (source_table) DO NOTHING;

-- To send every order again from the beginning:
-- UPDATE app.etl_watermark SET last_watermark = '1900-01-01 00:00:00+00' WHERE source_table = 'orders';
