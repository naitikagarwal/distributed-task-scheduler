CREATE KEYSPACE IF NOT EXISTS scheduler_logs
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS scheduler_logs.execution_logs (
  task_id uuid,
  executed_at timestamp,
  execution_id uuid,
  status text,
  http_status int,
  response_body text,
  error_message text,
  PRIMARY KEY (task_id, executed_at)
) WITH CLUSTERING ORDER BY (executed_at DESC);