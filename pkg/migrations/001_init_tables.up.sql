CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT UNIQUE NOT NULL,
    role INT NOT NULL,
    block_status BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now()
    );

CREATE TABLE IF NOT EXISTS plans (
    id BIGSERIAL PRIMARY KEY,
    title VARCHAR(255) UNIQUE NOT NULL,
    description TEXT,
    period_days INT NOT NULL,
    role INT NOT NULL,
    price NUMERIC(12,2) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now()
    );

CREATE TABLE IF NOT EXISTS subscriptions (
                                             id BIGSERIAL PRIMARY KEY,
                                             user_id BIGINT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    plan_id BIGINT NOT NULL REFERENCES plans(id),
    end_date TIMESTAMP WITH TIME ZONE NOT NULL,
    subscribe_at TIMESTAMP WITH TIME ZONE DEFAULT now(),
    active BOOLEAN DEFAULT TRUE,
    unactivate_by_surprise BOOLEAN DEFAULT FALSE,
    surprise_description VARCHAR(1024),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now()
    );

CREATE UNIQUE INDEX IF NOT EXISTS ux_subscriptions_user_plan_active ON subscriptions(user_id, plan_id) WHERE active = true;

CREATE TABLE IF NOT EXISTS to_send_events (
                                              id BIGSERIAL PRIMARY KEY,
                                              create_at TIMESTAMP WITH TIME ZONE DEFAULT now(),
    entity_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'waiting_for_send',
    attempts INT NOT NULL DEFAULT 0,
    last_error TEXT,
    message JSONB NOT NULL
    );
CREATE INDEX IF NOT EXISTS idx_to_send_status_entity ON to_send_events(status, entity_type);
