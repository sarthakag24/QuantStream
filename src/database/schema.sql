CREATE TABLE IF NOT EXISTS market_events (
    event_id   UUID PRIMARY KEY,
    symbol     TEXT NOT NULL,
    price      NUMERIC(12, 2) NOT NULL CHECK (price > 0),
    volume     INTEGER NOT NULL CHECK (volume > 0),
    event_time TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS stock_analytics (
    event_id       UUID PRIMARY KEY,
    symbol         TEXT NOT NULL,
    simple_return  DOUBLE PRECISION,
    log_return     DOUBLE PRECISION,
    moving_average DOUBLE PRECISION,
    volatility     DOUBLE PRECISION,
    event_time     TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS alerts (
    event_id   UUID PRIMARY KEY,
    symbol     TEXT NOT NULL,
    price      NUMERIC(12, 2) NOT NULL,
    reasons    TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS risk_metrics (
    id              BIGSERIAL PRIMARY KEY,
    portfolio_value DOUBLE PRECISION NOT NULL,
    pnl             DOUBLE PRECISION NOT NULL,
    max_drawdown    DOUBLE PRECISION,
    var_95          DOUBLE PRECISION,
    volatility      DOUBLE PRECISION,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_events_symbol_time ON market_events (symbol, event_time);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts (event_time);