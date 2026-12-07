CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS articles (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    url TEXT NOT NULL,
    published_at TIMESTAMP NOT NULL,
    mentioned_assets TEXT[] NOT NULL DEFAULT '{}',
    embedding vector(1536),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_articles_embedding
    ON articles USING hnsw (embedding vector_cosine_ops);

CREATE TABLE IF NOT EXISTS users (
    user_id TEXT PRIMARY KEY,
    held_assets TEXT[] NOT NULL,
    watchlist_assets TEXT[] NOT NULL,
    risk_profile TEXT NOT NULL,
    interest_embedding vector(1536),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS feed_impressions (
    id SERIAL PRIMARY KEY,
    user_id TEXT NOT NULL,
    article_id TEXT NOT NULL,
    experiment_variant TEXT NOT NULL,
    rank_position INT NOT NULL,
    clicked BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO users (user_id, held_assets, watchlist_assets, risk_profile)
VALUES
    ('user_btc_hodler', ARRAY['BTC', 'ETH'], ARRAY['SOL'], 'conservative'),
    ('user_defi_degen', ARRAY['SOL', 'AVAX', 'LINK'], ARRAY['ETH', 'AAVE'], 'active_trader')
ON CONFLICT (user_id) DO NOTHING;

