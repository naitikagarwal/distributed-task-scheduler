CREATE TABLE IF NOT EXISTS task_definitions (
  id UUID PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  payload JSONB NOT NULL,
  schedule_type TEXT NOT NULL CHECK (schedule_type IN ('one_off', 'cron')),
  cron_expr TEXT,
  retry_policy JSONB NOT NULL DEFAULT '{"max_retries": 3}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS task_executions (
  id UUID PRIMARY KEY,
  task_id UUID NOT NULL REFERENCES task_definitions(id) ON DELETE CASCADE,
  tenant_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'queued', 'running', 'completed', 'failed', 'canceled')),
  scheduled_at TIMESTAMPTZ NOT NULL,
  version INT NOT NULL DEFAULT 1,
  idempotency_key TEXT NOT NULL,
  retry_count INT NOT NULL DEFAULT 0,
  picked_up_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_executions_status_scheduled
  ON task_executions (status, scheduled_at);