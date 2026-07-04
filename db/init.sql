CREATE TABLE IF NOT EXISTS events (
    id               UUID PRIMARY KEY,
    user_id          TEXT NOT NULL,
    amount_original  NUMERIC(20, 4) NOT NULL,
    currency         TEXT NOT NULL,
    amount_usd       NUMERIC(20, 4) NOT NULL,
    fx_rate          NUMERIC(20, 8) NOT NULL,
    fx_rate_is_stale BOOLEAN NOT NULL DEFAULT false,
    timestamp        TIMESTAMPTZ NOT NULL,
    processed_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_events_user_ts ON events (user_id, timestamp);
