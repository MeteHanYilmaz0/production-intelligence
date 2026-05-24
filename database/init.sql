CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS transactions (
    id UUID PRIMARY KEY,
    user_id TEXT NOT NULL,
    amount NUMERIC(18, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED')),
    provider_reference TEXT,
    error_message TEXT,
    correlation_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_transactions_status_created ON transactions(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_transactions_correlation_id ON transactions(correlation_id);

CREATE TABLE IF NOT EXISTS transaction_events (
    id BIGSERIAL PRIMARY KEY,
    transaction_id UUID REFERENCES transactions(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    service_name TEXT NOT NULL,
    dependency TEXT,
    status TEXT NOT NULL DEFAULT 'OK',
    latency_ms DOUBLE PRECISION,
    trace_id TEXT,
    span_id TEXT,
    correlation_id TEXT,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_transaction_events_tx_created ON transaction_events(transaction_id, created_at);
CREATE INDEX IF NOT EXISTS idx_transaction_events_type ON transaction_events(event_type);
CREATE INDEX IF NOT EXISTS idx_transaction_events_service ON transaction_events(service_name, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_transaction_events_trace ON transaction_events(trace_id);

CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type TEXT NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    exchange TEXT NOT NULL,
    routing_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    correlation_id TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'published', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_outbox_events_status_created ON outbox_events(status, created_at);
CREATE INDEX IF NOT EXISTS idx_outbox_events_aggregate ON outbox_events(aggregate_type, aggregate_id);

CREATE TABLE IF NOT EXISTS telemetry_events (
    id BIGSERIAL PRIMARY KEY,
    event_type TEXT NOT NULL CHECK (event_type IN ('log', 'metric', 'trace', 'queue', 'infra', 'deployment')),
    service_name TEXT,
    severity TEXT,
    trace_id TEXT,
    span_id TEXT,
    transaction_id UUID,
    correlation_id TEXT,
    metric_name TEXT,
    metric_value DOUBLE PRECISION,
    attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_telemetry_events_observed ON telemetry_events(observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_events_service_type ON telemetry_events(service_name, event_type, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_events_transaction ON telemetry_events(transaction_id);
CREATE INDEX IF NOT EXISTS idx_telemetry_events_correlation ON telemetry_events(correlation_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_telemetry_events_trace ON telemetry_events(trace_id, observed_at DESC);

CREATE TABLE IF NOT EXISTS deployments (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_name TEXT NOT NULL,
    version TEXT NOT NULL,
    environment TEXT NOT NULL DEFAULT 'local',
    status TEXT NOT NULL CHECK (status IN ('started', 'succeeded', 'failed', 'rolled_back')),
    deployed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_deployments_service_time ON deployments(service_name, deployed_at DESC);

CREATE TABLE IF NOT EXISTS infra_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    resource_type TEXT NOT NULL,
    resource_name TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    event_name TEXT NOT NULL,
    status TEXT NOT NULL,
    attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_infra_events_time ON infra_events(observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_infra_events_resource ON infra_events(resource_type, resource_name, observed_at DESC);

CREATE TABLE IF NOT EXISTS baseline_models (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    model_name TEXT NOT NULL,
    feature_set TEXT NOT NULL,
    service_name TEXT,
    model_state JSONB NOT NULL,
    trained_from TIMESTAMPTZ NOT NULL,
    trained_to TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_baseline_models_name_created ON baseline_models(model_name, created_at DESC);

CREATE TABLE IF NOT EXISTS anomalies (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id UUID REFERENCES transactions(id) ON DELETE SET NULL,
    anomaly_type TEXT NOT NULL CHECK (anomaly_type IN (
        'latency_anomaly',
        'dependency_flow_anomaly',
        'queue_backlog_anomaly',
        'deployment_regression',
        'infrastructure_anomaly'
    )),
    score DOUBLE PRECISION NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    root_cause_category TEXT NOT NULL CHECK (root_cause_category IN (
        'external_dependency_issue',
        'queue_consumer_failure',
        'deployment_regression',
        'internal_service_degradation',
        'traffic_spike',
        'infrastructure_failure'
    )),
    evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'open',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_anomalies_created ON anomalies(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_anomalies_transaction ON anomalies(transaction_id);

CREATE TABLE IF NOT EXISTS incidents (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    anomaly_ids UUID[] NOT NULL DEFAULT '{}',
    title TEXT NOT NULL,
    summary TEXT,
    status TEXT NOT NULL DEFAULT 'open',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO telemetry_events (event_type, service_name, severity, attributes)
VALUES ('deployment', 'bootstrap', 'info', '{"message": "database initialized"}')
ON CONFLICT DO NOTHING;
